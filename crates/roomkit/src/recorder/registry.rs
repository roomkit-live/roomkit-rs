//! Consent and recording ownership, including a room removed from the store.
use super::{
    MediaRecordingHandle, MediaRecordingResult, RecordingTrack, RoomRecorderBinding,
    RoomRecordingFeed,
    worker::{self, Provider, Writer},
};
use crate::{
    RoomKitError,
    model::{Room, RoomId, Timestamp},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, Weak},
};

pub(super) fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Debug, Default)]
pub(crate) struct Registry(Mutex<Directory>);

#[derive(Debug, Default)]
struct Directory {
    closed: bool,
    rooms: HashMap<RoomId, Arc<RoomTracks>>,
    // Pending consent and detached finalizations also use the provider.
    providers: Vec<Weak<Provider>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Identity held across a transport handshake (RFC §12.11).
#[doc(hidden)]
pub struct RoomKey {
    pub(crate) id: RoomId,
    pub(super) owner: Option<String>,
    created: Timestamp,
}
impl From<&Room> for RoomKey {
    fn from(room: &Room) -> Self {
        Self {
            id: room.id.clone(),
            owner: room.organization_id.clone(),
            created: room.created_at,
        }
    }
}
impl RoomKey {
    pub(crate) fn matches(&self, room: &Room) -> bool {
        self.id == room.id && self.created == room.created_at && self.owner == room.organization_id
    }
}
#[derive(Debug)]
pub(crate) struct RoomTracks {
    pub key: RoomKey,
    registration: tokio::sync::Mutex<()>,
    pub(super) state: Mutex<State>,
}
#[derive(Debug, Default)]
pub(super) struct State {
    ended: bool,
    pub epoch: u64,
    pub live: Vec<Writer>,
    pub tracks: Vec<Arc<RecordingTrack>>,
}

/// Until consent returns, rollback owns every handle in this attempt.
#[derive(Debug, Default)]
pub(crate) struct Batch(Vec<Writer>);
impl Drop for Batch {
    fn drop(&mut self) {
        worker::stop(std::mem::take(&mut self.0));
    }
}
impl Batch {
    pub(crate) fn handles(&self) -> Vec<MediaRecordingHandle> {
        self.0.iter().map(|a| a.handle.clone()).collect()
    }
}

impl Registry {
    fn reserve(&self, b: &RoomRecorderBinding) -> Result<Arc<Provider>, RoomKitError> {
        let mut rooms = lock(&self.0);
        if rooms.closed {
            return Err(RoomKitError::KitClosed);
        }
        rooms.providers.retain(|p| p.strong_count() > 0);
        if let Some(provider) = rooms
            .providers
            .iter()
            .filter_map(Weak::upgrade)
            .find(|p| Arc::ptr_eq(&p.recorder, &b.recorder))
        {
            return Ok(provider);
        }
        let provider = Arc::new(Provider::new(Arc::clone(&b.recorder)));
        rooms.providers.push(Arc::downgrade(&provider));
        Ok(provider)
    }
    pub(crate) fn open(
        &self,
        id: &RoomId,
        recorders: Vec<RoomRecorderBinding>,
    ) -> Result<Batch, RoomKitError> {
        let mut batch = Batch::default();
        for b in recorders.into_iter().filter(|b| b.enabled) {
            batch.0.push(Writer::open(self.reserve(&b)?, id, b.config)?);
        }
        Ok(batch)
    }
    pub(crate) fn find(&self, id: &RoomId) -> Option<Arc<RoomTracks>> {
        lock(&self.0).rooms.get(id).cloned()
    }
    pub(crate) fn prepare(&self, room: &Room) -> Result<Arc<RoomTracks>, RoomKitError> {
        let mut rooms = lock(&self.0);
        if rooms.closed {
            return Err(RoomKitError::KitClosed);
        }
        let tracks = rooms.rooms.entry(room.id.clone()).or_insert_with(|| {
            Arc::new(RoomTracks {
                key: room.into(),
                registration: tokio::sync::Mutex::default(),
                state: Mutex::default(),
            })
        });
        if !tracks.key.matches(room) {
            return Err(RoomKitError::RoomNotFound(room.id.clone()));
        }
        Ok(Arc::clone(tracks))
    }
    pub(crate) fn end(&self, id: &RoomId) -> Option<(RoomKey, Vec<MediaRecordingResult>)> {
        let tracks = lock(&self.0).rooms.remove(id)?;
        Some((tracks.key.clone(), tracks.finish(true)))
    }
    pub(crate) fn shutdown(&self) -> Vec<(RoomKey, Vec<MediaRecordingResult>)> {
        let (rooms, providers) = {
            let mut held = lock(&self.0);
            held.closed = true;
            let providers = held.providers.iter().filter_map(Weak::upgrade).collect();
            (std::mem::take(&mut held.rooms), providers)
        };
        let results = rooms
            .into_values()
            .map(|tracks| (tracks.key.clone(), tracks.finish(true)))
            .collect();
        worker::release(providers);
        results
    }
}

impl RoomTracks {
    pub(crate) async fn adopt(&self, mut batch: Batch) -> Result<(), RoomKitError> {
        let _order = self.registration.lock().await;
        let mut replay = worker::Declarations::default();
        let tracks = lock(&self.state).tracks.clone();
        for track in tracks {
            replay.queue(&batch.0, &track)?;
            replay.wait().await?;
        }
        let mut state = lock(&self.state);
        if state.ended {
            return Err(RoomKitError::RoomClosed {
                room_id: self.key.id.clone(),
            });
        }
        replay.commit(&state.tracks);
        state.epoch = state.epoch.saturating_add(1);
        for writer in &mut batch.0 {
            writer.epoch = state.epoch;
        }
        state.live.append(&mut batch.0);
        Ok(())
    }
    pub(crate) fn accessible(&self, scope: Option<&str>, room: Option<&Room>) -> bool {
        if let Some(room) = room {
            return self.key.matches(room);
        }
        !lock(&self.state).live.is_empty()
            && (scope.is_none() || self.key.owner.as_deref() == scope)
    }
    pub(crate) fn handles(&self) -> Vec<MediaRecordingHandle> {
        lock(&self.state)
            .live
            .iter()
            .map(|a| a.handle.clone())
            .collect()
    }
    pub(crate) async fn add(
        self: &Arc<Self>,
        scope: Option<&str>,
        track: RecordingTrack,
    ) -> Result<Option<RoomRecordingFeed>, RoomKitError> {
        let _order = self.registration.lock().await;
        let track = Arc::new(track);
        let mut declarations = worker::Declarations::default();
        {
            let state = lock(&self.state);
            if state.live.is_empty() {
                return Ok(None);
            }
            if scope.is_some() && self.key.owner.as_deref() != scope {
                return Err(RoomKitError::RoomNotFound(self.key.id.clone()));
            }
            if state.tracks.iter().any(|existing| existing.id == track.id) {
                return Err(RoomKitError::Value("recording track already exists".into()));
            }
            declarations.queue(&state.live, &track)?;
        }
        declarations.wait().await?;
        let mut state = lock(&self.state);
        if state.live.is_empty() {
            return Ok(None);
        }
        declarations.commit(std::slice::from_ref(&track));
        state.tracks.push(Arc::clone(&track));
        Ok(Some(RoomRecordingFeed {
            room: Arc::downgrade(self),
            track,
        }))
    }
    pub(crate) fn finish(&self, end: bool) -> Vec<MediaRecordingResult> {
        let writers = {
            let mut state = lock(&self.state);
            if end {
                state.ended = true;
                state.tracks.clear();
            }
            std::mem::take(&mut state.live)
        };
        worker::stop(writers)
    }
}
