//! Track lifetime and media admission.
use super::registry::{RoomTracks, lock};
use super::{RecordingTrack, audio::Source};
use crate::{RoomKitError, model::RoomId};
use std::sync::{Arc, Weak};
/// An open track. Its last owner closing or dropping it ends the track (RFC §12.11).
#[derive(Debug)]
pub struct RoomRecordingFeed {
    pub(super) room: Weak<RoomTracks>,
    pub(super) track: Arc<RecordingTrack>,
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
    /// Submit bytes and wait for the providers' write results (RFC §12.11).
    /// A blocking source should publish on its own thread. The built-in voice
    /// channels submit live audio without waiting for storage.
    /// # Errors
    /// Return the first write error after giving each recorder its data.
    pub fn feed(&self, data: &[u8], options: FeedOptions) -> Result<(), RoomKitError> {
        let bytes = bytes::Bytes::copy_from_slice(data);
        let pending = self.submit(u64::MAX, |a| {
            let track = Arc::clone(&self.track);
            let bytes = bytes.clone();
            a.send(move |s| {
                s.recorder
                    .on_data(&s.handle, &track, &bytes, options.timestamp_ms)
            })
        });
        let mut outcome = Ok(());
        for result in pending {
            outcome = outcome.and(result.and_then(super::worker::Receipt::wait));
        }
        outcome
    }

    fn submit<T>(
        &self,
        epoch: u64,
        mut operation: impl FnMut(&super::worker::Writer) -> T,
    ) -> Vec<T> {
        let Some(room) = self.room.upgrade() else {
            return Vec::new();
        };
        let state = lock(&room.state);
        if !state.tracks.iter().any(|t| Arc::ptr_eq(t, &self.track)) {
            return Vec::new();
        }
        state
            .live
            .iter()
            .filter(|a| a.epoch <= epoch)
            .map(&mut operation)
            .collect()
    }

    pub(super) fn epoch(&self) -> u64 {
        self.room
            .upgrade()
            .map_or(0, |room| lock(&room.state).epoch)
    }
    pub(crate) fn video(&self, frame: &crate::video::VideoFrame) {
        let timestamp = Some(super::audio::media_time_ms());
        self.submit(self.epoch(), |writer| {
            let mut track = self.track.as_ref().clone();
            track.codec.clone_from(&frame.codec);
            if frame.is_raw() {
                track.width = Some(frame.width);
                track.height = Some(frame.height);
            }
            let data = frame.data.clone();
            if let Err(error) = writer.post(move |s| {
                if let Err(error) = s.recorder.on_data(&s.handle, &track, &data, timestamp) {
                    tracing::warn!(%error,"room recording lost a video frame");
                }
            }) {
                tracing::warn!(%error,"room recorder unavailable or queue full, dropping video");
            }
        });
    }

    pub(super) fn voice(
        &self,
        frame: &crate::voice::AudioFrame,
        source: Source,
        epoch: u64,
        at: f64,
    ) {
        self.submit(epoch, |writer| {
            let track = Arc::clone(&self.track);
            let frame = frame.clone();
            if let Err(error) = writer.post(move |s| {
                if let Err(error) = s.audio(&track, &frame, source, at) {
                    tracing::warn!(%error,"room recording lost an audio frame");
                }
            }) {
                tracing::warn!(%error,"room recorder unavailable or queue full, dropping audio");
            }
        });
    }

    pub(super) async fn drain(&self) {
        let pending = self.submit(u64::MAX, |a| a.send(|_| Ok(())));
        if pending.is_empty() {
            return;
        }
        let result = tokio::task::spawn_blocking(move || {
            for job in pending {
                if let Err(error) = job.and_then(super::worker::Receipt::wait) {
                    tracing::warn!(%error,"room recording did not drain");
                }
            }
        })
        .await;
        if let Err(error) = result {
            tracing::warn!(%error,"room recording drain cancelled");
        }
    }

    /// End this track once, even if it was already removed (RFC §12.11).
    pub fn close(&self) {
        let Some(room) = self.room.upgrade() else {
            return;
        };
        let pending: Vec<_> = {
            let mut state = lock(&room.state);
            let Some(index) = state
                .tracks
                .iter()
                .position(|t| Arc::ptr_eq(t, &self.track))
            else {
                return;
            };
            state.tracks.remove(index);
            state.live.iter().map(|a| a.remove(&self.track)).collect()
        };
        for job in pending {
            if let Err(error) = job.and_then(super::worker::Receipt::wait) {
                tracing::warn!(%error,"room recording track flush did not settle");
            }
        }
    }
}
impl Drop for RoomRecordingFeed {
    fn drop(&mut self) {
        self.close();
    }
}
