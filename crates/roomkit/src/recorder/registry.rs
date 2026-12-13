//! A pending batch owns its handles until every consent observer has
//! returned. Only the per-room media lock is shared with the feed path.
use super::{
    MediaRecorder, MediaRecordingHandle, MediaRecordingResult, RecordingTrack, RoomRecorderBinding,
};
use crate::{RoomKitError, model::RoomId};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, Weak},
};

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Debug, Default)]
pub(crate) struct Registry(Mutex<Rooms>);
#[derive(Debug, Default)]
struct Rooms {
    closed: bool,
    rooms: HashMap<RoomId, Arc<RoomTracks>>,
}

#[derive(Debug, Default)]
pub(crate) struct RoomTracks(Mutex<State>);
#[derive(Debug, Default)]
struct State {
    ended: bool,
    owner: Option<String>,
    live: Vec<Active>,
    tracks: Vec<Arc<RecordingTrack>>,
}

#[derive(Debug)]
struct Active {
    recorder: Arc<dyn MediaRecorder>,
    handle: MediaRecordingHandle,
    playback: HashMap<String, super::audio::Playback>,
}
impl Active {
    fn stop(&self) -> Option<MediaRecordingResult> {
        match self.recorder.on_recording_stop(&self.handle) {
            Ok(result) => Some(result),
            Err(error) => {
                tracing::warn!(%error, provider = self.recorder.name(), "room recording finalization failed");
                None
            }
        }
    }
    fn remove(&self, track: &RecordingTrack) {
        if let Err(error) = self.recorder.on_track_removed(&self.handle, track) {
            tracing::warn!(%error,"room recording track flush failed");
        }
    }
}

/// Roll back just this attempt on refusal, store failure or cancellation.
#[derive(Debug, Default)]
pub(crate) struct Batch(Vec<Active>);
impl Drop for Batch {
    fn drop(&mut self) {
        for active in &self.0 {
            active.stop();
        }
    }
}
impl Batch {
    pub(crate) fn open(
        room: &RoomId,
        recorders: Vec<RoomRecorderBinding>,
    ) -> Result<Self, RoomKitError> {
        let mut batch = Self::default();
        for binding in recorders.into_iter().filter(|b| b.enabled) {
            let mut handle = binding
                .recorder
                .on_recording_start(&binding.config)
                .map_err(|error| failed(&error))?;
            handle.room_id = room.to_string();
            batch.0.push(Active {
                recorder: binding.recorder,
                playback: HashMap::new(),
                handle,
            });
        }
        Ok(batch)
    }
    pub(crate) fn handles(&self) -> Vec<MediaRecordingHandle> {
        self.0.iter().map(|a| a.handle.clone()).collect()
    }
}
fn failed(error: &crate::ChannelError) -> RoomKitError {
    RoomKitError::Runtime(format!("room recorder: {error}"))
}

impl Registry {
    pub(crate) fn find(&self, room: &RoomId) -> Option<Arc<RoomTracks>> {
        lock(&self.0).rooms.get(room).cloned()
    }
    pub(crate) fn prepare(&self, room: &RoomId) -> Result<Arc<RoomTracks>, RoomKitError> {
        let mut rooms = lock(&self.0);
        if rooms.closed {
            return Err(RoomKitError::KitClosed);
        }
        Ok(Arc::clone(rooms.rooms.entry(room.clone()).or_default()))
    }
    pub(crate) fn end(&self, room: &RoomId) -> Vec<MediaRecordingResult> {
        let tracks = lock(&self.0).rooms.remove(room);
        tracks.map_or_else(Vec::new, |t| t.stop(true, None))
    }
    pub(crate) fn shutdown(&self) -> Vec<(RoomId, Vec<MediaRecordingResult>)> {
        let rooms = {
            let mut held = lock(&self.0);
            held.closed = true;
            std::mem::take(&mut held.rooms)
        };
        let mut providers = Vec::new();
        let results = rooms
            .into_iter()
            .map(|(id, t)| (id, t.stop(true, Some(&mut providers))))
            .collect();
        for provider in providers {
            provider.close();
        }
        results
    }
}
impl RoomTracks {
    pub(crate) fn adopt(
        &self,
        room: &RoomId,
        owner: Option<String>,
        mut batch: Batch,
    ) -> Result<(), RoomKitError> {
        let mut state = lock(&self.0);
        if state.ended {
            return Err(RoomKitError::RoomClosed {
                room_id: room.clone(),
            });
        }
        if state.live.is_empty() && state.tracks.is_empty() {
            state.owner = owner;
        } else if state.owner != owner {
            return Err(RoomKitError::RoomNotFound(room.clone()));
        }
        for a in &batch.0 {
            for track in &state.tracks {
                a.recorder
                    .on_track_added(&a.handle, track)
                    .map_err(|error| failed(&error))?;
            }
        }
        state.live.append(&mut batch.0);
        Ok(())
    }
    pub(crate) fn accessible(&self, scope: Option<&str>, gone: bool) -> bool {
        let state = lock(&self.0);
        if state.live.is_empty() {
            return !gone;
        }
        scope.is_none() || state.owner.as_deref() == scope
    }
    pub(crate) fn handles(&self) -> Vec<MediaRecordingHandle> {
        lock(&self.0)
            .live
            .iter()
            .map(|a| a.handle.clone())
            .collect()
    }
    pub(crate) fn add(
        self: &Arc<Self>,
        room: &RoomId,
        scope: Option<&str>,
        track: RecordingTrack,
    ) -> Result<Option<RoomRecordingFeed>, RoomKitError> {
        let mut state = lock(&self.0);
        if state.live.is_empty() {
            return Ok(None);
        }
        if scope.is_some() && state.owner.as_deref() != scope {
            return Err(RoomKitError::RoomNotFound(room.clone()));
        }
        if state.tracks.iter().any(|existing| existing.id == track.id) {
            return Err(RoomKitError::Value("recording track already exists".into()));
        }
        for (index, a) in state.live.iter().enumerate() {
            if let Err(error) = a.recorder.on_track_added(&a.handle, &track) {
                for prior in state.live.iter().take(index) {
                    prior.remove(&track);
                }
                return Err(failed(&error));
            }
        }
        let track = Arc::new(track);
        state.tracks.push(Arc::clone(&track));
        Ok(Some(RoomRecordingFeed {
            room: Arc::downgrade(self),
            track,
        }))
    }
    pub(crate) fn finish(&self) -> Vec<MediaRecordingResult> {
        self.stop(false, None)
    }
    fn stop(
        &self,
        end: bool,
        mut providers: Option<&mut Vec<Arc<dyn MediaRecorder>>>,
    ) -> Vec<MediaRecordingResult> {
        let active = {
            let mut state = lock(&self.0);
            if end {
                state.ended = true;
                state.tracks.clear();
            }
            std::mem::take(&mut state.live)
        };
        active
            .into_iter()
            .filter_map(|a| {
                if let Some(all) = providers.as_deref_mut()
                    && !all.iter().any(|item| Arc::ptr_eq(item, &a.recorder))
                {
                    all.push(Arc::clone(&a.recorder));
                }
                a.stop()
            })
            .collect()
    }
}

/// An open track. Its last owner closing or dropping it ends the track (RFC §12.11).
#[derive(Debug)]
pub struct RoomRecordingFeed {
    room: Weak<RoomTracks>,
    track: Arc<RecordingTrack>,
}
/// Optional media time supplied to the recorder (RFC §12.11).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FeedOptions {
    /// Offset in milliseconds on the source clock.
    pub timestamp_ms: Option<f64>,
}
impl RoomRecordingFeed {
    /// Declare a track through the kit without an organization filter (RFC §12.11).
    /// Use the kit's `add_room_recording_track` method to specify an organization.
    /// # Errors
    /// A missing room, unreadable store or refused track.
    pub async fn new<S: crate::ConversationStore>(
        manager: &crate::RoomKit<S>,
        room_id: &RoomId,
        track: RecordingTrack,
    ) -> Result<Option<Self>, RoomKitError> {
        manager
            .add_room_recording_track(
                room_id,
                track,
                crate::AddRoomRecordingTrackOptions::default(),
            )
            .await
    }

    /// Description given to each recorder.
    #[must_use]
    pub fn track(&self) -> &RecordingTrack {
        &self.track
    }
    /// Hand media to every announced recording in order (RFC §12.11).
    /// # Errors
    /// Return the first write error after giving each recorder its data.
    pub fn feed(&self, data: &[u8], options: FeedOptions) -> Result<(), RoomKitError> {
        let Some(room) = self.room.upgrade() else {
            return Ok(());
        };
        let mut state = lock(&room.0);
        if !state.tracks.iter().any(|t| Arc::ptr_eq(t, &self.track)) {
            return Ok(());
        }
        let mut result = Ok(());
        for a in &mut state.live {
            let mixed = a
                .playback
                .get_mut(&self.track.id)
                .map(|queue| queue.mix(data));
            let written = a.recorder.on_data(
                &a.handle,
                &self.track,
                mixed.as_deref().unwrap_or(data),
                options.timestamp_ms,
            );
            if result.is_ok() {
                result = written.map_err(|error| failed(&error));
            }
        }
        result
    }
    pub(super) fn playback(&self, data: &[u8], rate: u32) {
        let Some(room) = self.room.upgrade() else {
            return;
        };
        let mut state = lock(&room.0);
        if !state.tracks.iter().any(|t| Arc::ptr_eq(t, &self.track)) {
            return;
        }
        for active in &mut state.live {
            if let Some(queue) = active.playback.get_mut(&self.track.id) {
                queue.push(data, rate);
            } else {
                active
                    .playback
                    .entry(self.track.id.clone())
                    .or_default()
                    .push(data, rate);
            }
        }
    }

    /// End this track once, even if it was already removed (RFC §12.11).
    pub fn close(&self) {
        let Some(room) = self.room.upgrade() else {
            return;
        };
        let mut state = lock(&room.0);
        if let Some(index) = state
            .tracks
            .iter()
            .position(|t| Arc::ptr_eq(t, &self.track))
        {
            state.tracks.remove(index);
            for a in &mut state.live {
                a.playback.remove(&self.track.id);
                a.remove(&self.track);
            }
        }
    }
}
impl Drop for RoomRecordingFeed {
    fn drop(&mut self) {
        self.close();
    }
}
