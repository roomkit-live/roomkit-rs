//! Room recorder lifecycle, consent and tenant-scoped access (RFC §12.11).
use super::{Inner, RoomKit};
use crate::{
    AddRoomRecordingTrackOptions, CheckRoomTimersOptions, ConversationStore, CreateRoomOptions,
    RoomKitError, RoomRecordingsOptions, StartRoomRecordingOptions, StopRoomRecordingOptions,
    context::Section,
    model::{ChannelId, ChannelType, Metadata, Room, RoomId},
    recorder::{
        Batch, MediaRecordingHandle, MediaRecordingResult, RecordingTrack, RoomRecorderBinding,
        RoomRecordingFeed, RoomTracks,
    },
    turns::{EmitOptions, TurnWiring},
    voice::{RecordingStartedEvent, RecordingStoppedEvent},
};
use std::sync::{Arc, Weak};

impl<S: ConversationStore> RoomKit<S> {
    /// Start a group of recorders under the room lock. Each joins live
    /// media only after consent and replay of existing tracks (RFC §12.11).
    /// # Errors
    /// A missing, foreign or closed room, a lock failure or recorder refusal.
    pub async fn start_room_recording(
        &self,
        room_id: &RoomId,
        recorders: Vec<RoomRecorderBinding>,
        options: StartRoomRecordingOptions,
    ) -> Result<Vec<MediaRecordingHandle>, RoomKitError> {
        self.inner.open()?;
        let section = Section::enter(&self.inner.locks, room_id).await?;
        let result = section
            .scope(async {
                let room = self
                    .check_room_timers(
                        room_id,
                        CheckRoomTimersOptions {
                            organization_id: options.organization_id,
                        },
                    )
                    .await?;
                if !room.status.accepts_events() {
                    return Err(RoomKitError::RoomClosed {
                        room_id: room_id.clone(),
                    });
                }
                self.inner.open()?;
                let batch = self.inner.recordings.open(room_id, recorders)?;
                self.announce_and_adopt(&room, batch).await
            })
            .await;
        section.release().await?;
        result
    }

    pub(super) async fn create_recorded_room(
        &self,
        mut options: CreateRoomOptions<S>,
    ) -> Result<Room, RoomKitError> {
        self.inner.open()?;
        let id = options
            .room_id
            .clone()
            .unwrap_or_else(|| self.inner.environment().new_room_id());
        options.room_id = Some(id.clone());
        let section = Section::enter(&self.inner.locks, &id).await?;
        let result = section
            .scope(async {
                self.inner.open()?;
                let batch = self
                    .inner
                    .recordings
                    .open(&id, std::mem::take(&mut options.recorders))?;
                let room = self.create_room_record(options, false).await?;
                self.prepare_new_room(&room);
                self.announce_and_adopt(&room, batch).await?;
                Ok(room)
            })
            .await;
        section.release().await?;
        result
    }

    async fn announce_and_adopt(
        &self,
        room: &Room,
        batch: Batch,
    ) -> Result<Vec<MediaRecordingHandle>, RoomKitError> {
        let handles = batch.handles();
        if handles.is_empty() {
            return Ok(handles);
        }
        let tracks = self.inner.recordings.prepare(room)?;
        let wiring = self.inner.wiring();
        let hooks = wiring.channel_hooks(&room.id, &ChannelId::system(), &ChannelType::SYSTEM);
        for handle in &handles {
            let event = RecordingStartedEvent {
                id: handle.id.clone(),
                room_id: room.id.to_string(),
                ..Default::default()
            };
            if !hooks.observe_in_room(&event, Some(&tracks.key)).await {
                return Err(RoomKitError::RoomNotFound(room.id.clone()));
            }
            self.inner.open()?;
            emit(&wiring, &room.id, "recording_started", data(&handle.id)).await;
        }
        self.inner.open()?;
        tracks.adopt(batch).await?;
        Ok(handles)
    }

    /// Active handles in start order (RFC §12.11).
    /// # Errors
    /// A missing or foreign room, or a failed store read.
    pub async fn room_recordings(
        &self,
        room_id: &RoomId,
        options: RoomRecordingsOptions,
    ) -> Result<Vec<MediaRecordingHandle>, RoomKitError> {
        Ok(self
            .reachable(room_id, options.organization_id.as_deref())
            .await?
            .map_or_else(Vec::new, |tracks| tracks.handles()))
    }

    /// Declare a track and return its feed if this room records (RFC §12.11).
    /// # Errors
    /// A scope or store failure, a duplicate track or a refused format.
    pub async fn add_room_recording_track(
        &self,
        room_id: &RoomId,
        track: RecordingTrack,
        options: AddRoomRecordingTrackOptions,
    ) -> Result<Option<RoomRecordingFeed>, RoomKitError> {
        let Some(tracks) = self
            .reachable(room_id, options.organization_id.as_deref())
            .await?
        else {
            return Ok(None);
        };
        tracks.add(options.organization_id.as_deref(), track).await
    }

    /// Finalize the room's recordings and return successful outputs. Stop
    /// observers run independently of the caller (RFC §9.3, §12.11).
    /// # Errors
    /// A lock or store failure, a foreign room or an absent room with no recordings.
    pub async fn stop_room_recording(
        &self,
        room_id: &RoomId,
        options: StopRoomRecordingOptions,
    ) -> Result<Vec<MediaRecordingResult>, RoomKitError> {
        let section = Section::enter(&self.inner.locks, room_id).await?;
        let result = section
            .scope(async {
                let tracks = self
                    .reachable(room_id, options.organization_id.as_deref())
                    .await?;
                let Some(tracks) = tracks else {
                    return Ok(Vec::new());
                };
                let results = tracks.finish(false);
                self.report_stopped(&tracks.key, &results);
                Ok(results)
            })
            .await;
        section.release().await?;
        result
    }

    async fn reachable(
        &self,
        room_id: &RoomId,
        scope: Option<&str>,
    ) -> Result<Option<Arc<RoomTracks>>, RoomKitError> {
        let room = self
            .store()
            .get_room(room_id)
            .await
            .map_err(|error| self.read_failed(error))?;
        let tracks = self.inner.recordings.find(room_id);
        if room
            .as_ref()
            .is_some_and(|r| !roomkit_core::rules::organizations::admits(scope, r))
            || !tracks
                .as_ref()
                .map_or(room.is_some(), |t| t.accessible(scope, room.as_ref()))
        {
            return Err(RoomKitError::RoomNotFound(room_id.clone()));
        }
        Ok(tracks)
    }

    pub(super) fn report_stopped(
        &self,
        key: &crate::recorder::RoomKey,
        results: &[MediaRecordingResult],
    ) {
        for result in results {
            let wiring = self.inner.wiring();
            let key = key.clone();
            let room = key.id.clone();
            let mut fields = data(&result.id);
            fields.insert("url".into(), result.url.clone().into());
            fields.insert("duration_seconds".into(), result.duration_seconds.into());
            let event = RecordingStoppedEvent {
                id: result.id.clone(),
                room_id: room.to_string(),
                urls: (!result.url.is_empty())
                    .then(|| result.url.clone())
                    .into_iter()
                    .collect(),
                duration_seconds: result.duration_seconds,
                ..Default::default()
            };
            self.inner.tasks.spawn_recording_report(async move {
                let hooks = wiring.channel_hooks(&room, &ChannelId::system(), &ChannelType::SYSTEM);
                if hooks.observe_in_room(&event, Some(&key)).await {
                    emit(&wiring, &room, "recording_stopped", fields).await;
                }
            });
        }
    }
}

// This also receives room transitions caused by a timer, inside the driver.
pub(super) fn on_room_close<S: ConversationStore>(
    kit: Weak<Inner<S>>,
) -> Box<dyn Fn(&RoomId) + Send + Sync> {
    Box::new(move |room| {
        if let Some(inner) = kit.upgrade()
            && let Some((key, results)) = inner.recordings.end(room)
        {
            RoomKit { inner }.report_stopped(&key, &results);
        }
    })
}
fn data(id: &str) -> Metadata {
    [("id".into(), id.into()), ("scope".into(), "room".into())]
        .into_iter()
        .collect()
}
async fn emit(wiring: &TurnWiring, room: &RoomId, kind: &str, fields: Metadata) {
    let options = EmitOptions {
        room_id: Some(room.clone()),
        data: Some(fields),
        ..Default::default()
    };
    if let Err(error) = wiring.emit(kind, options).await {
        tracing::warn!(%error,%kind,"could not announce room recording");
    }
}
