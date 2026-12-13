//! Room recording contracts (RFC §12.11). The application supplies the recorder.
//! Session recording in the voice pipeline has its own lifecycle (§12.3.7).

mod audio;
mod feed;
mod registry;
mod worker;
use crate::{
    ChannelError,
    model::{Metadata, Timestamp},
    voice::pipeline::RecordingEncryption,
};
#[doc(hidden)]
pub use audio::SessionAudio;
pub use feed::{FeedOptions, RoomRecordingFeed};
#[doc(hidden)]
pub use registry::RoomKey;
pub(crate) use registry::{Batch, Registry, RoomTracks};
use std::sync::Arc;

/// Description of the bytes on a track (RFC §12.11).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordingTrack {
    /// Unique within the room.
    pub id: String,
    /// Audio, video or `screen_share` in wire spelling.
    pub kind: String,
    /// Source channel.
    pub channel_id: String,
    /// Publisher when known.
    pub participant_id: Option<String>,
    /// Codec of the data supplied to the recorder.
    pub codec: String,
    /// Audio samples per second.
    pub sample_rate: Option<u32>,
    /// Interleaved audio channels. Omission denotes mono.
    pub channels: Option<u16>,
    /// Width for raw video.
    pub width: Option<u32>,
    /// Height for raw video.
    pub height: Option<u32>,
}

/// Selection of media supplied to room recorders (RFC §12.11).
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent media choices and track grouping"
)]
pub struct ChannelRecordingConfig {
    /// Include microphone and synthesized audio.
    pub audio: bool,
    /// Include camera video.
    pub video: bool,
    /// Include shared screens.
    pub screen_share: bool,
    /// Preserve individual publishers.
    pub per_participant: bool,
}
impl Default for ChannelRecordingConfig {
    fn default() -> Self {
        Self {
            audio: false,
            video: false,
            screen_share: false,
            per_participant: true,
        }
    }
}

/// Storage, encoding and protection for one recording (RFC §12.11, §17.6).
#[derive(Clone, Debug)]
pub struct MediaRecordingConfig {
    /// Directory for a file recorder, empty for the provider default.
    pub storage: String,
    /// Container format.
    pub format: String,
    /// Output video codec.
    pub video_codec: String,
    /// Output video frame rate.
    pub video_fps: u32,
    /// Output audio codec.
    pub audio_codec: String,
    /// Output audio rate in Hz.
    pub audio_sample_rate: u32,
    /// Application metadata forwarded unchanged.
    pub metadata: Metadata,
    /// Protection applied to finished files.
    pub encryption: Option<Arc<dyn RecordingEncryption>>,
    /// Explicit assertion that storage encrypts all data at rest.
    pub storage_encrypted_at_rest: bool,
}
impl Default for MediaRecordingConfig {
    fn default() -> Self {
        Self {
            storage: String::new(),
            format: "mp4".into(),
            video_codec: "libx264".into(),
            video_fps: 30,
            audio_codec: "aac".into(),
            audio_sample_rate: 16000,
            metadata: Metadata::new(),
            encryption: None,
            storage_encrypted_at_rest: false,
        }
    }
}
impl PartialEq for MediaRecordingConfig {
    fn eq(&self, other: &Self) -> bool {
        self.storage == other.storage
            && self.format == other.format
            && self.video_codec == other.video_codec
            && self.video_fps == other.video_fps
            && self.audio_codec == other.audio_codec
            && self.audio_sample_rate == other.audio_sample_rate
            && self.metadata == other.metadata
            && self.storage_encrypted_at_rest == other.storage_encrypted_at_rest
            && match (&self.encryption, &other.encryption) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
    }
}

/// Recorder's handle, associated with its room by the kit (RFC §12.11).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaRecordingHandle {
    /// Recorder-assigned identifier.
    pub id: String,
    /// Owning room.
    pub room_id: String,
    /// Initial state is recording.
    pub state: String,
    /// Opening time if supplied by the recorder.
    pub started_at: Option<Timestamp>,
    /// Provider-specific location while open.
    pub path: String,
}
impl Default for MediaRecordingHandle {
    fn default() -> Self {
        Self {
            id: String::new(),
            room_id: String::new(),
            state: "recording".into(),
            started_at: None,
            path: String::new(),
        }
    }
}

/// Finalized output for one handle (RFC §12.11).
#[derive(Clone, Debug, PartialEq)]
pub struct MediaRecordingResult {
    /// Identifier of the closed handle.
    pub id: String,
    /// URL of the protected artifact if present.
    pub url: String,
    /// Duration in seconds.
    pub duration_seconds: f64,
    /// Tracks carried in the output.
    pub tracks: Vec<RecordingTrack>,
    /// Container format.
    pub format: String,
    /// Output size in bytes.
    pub size_bytes: u64,
}
impl Default for MediaRecordingResult {
    fn default() -> Self {
        Self {
            id: String::new(),
            url: String::new(),
            duration_seconds: 0.0,
            tracks: Vec::new(),
            format: "mp4".into(),
            size_bytes: 0,
        }
    }
}

/// Receiver for the tracks of a room (RFC §12.11). Each handle has a
/// dedicated worker. Different handles may be written concurrently.
/// Implementations should return promptly and never
/// call back into the same room's feeds. A file recorder must validate its
/// directory and extension and refuse unprotected storage (§17.6).
pub trait MediaRecorder: std::fmt::Debug + Send + Sync {
    /// Provider name.
    fn name(&self) -> &str;
    /// Open one recording.
    /// # Errors
    /// Refuse if the storage or encryption policy cannot be met.
    fn on_recording_start(
        &self,
        config: &MediaRecordingConfig,
    ) -> Result<MediaRecordingHandle, ChannelError>;
    /// Declare a track before any data.
    /// # Errors
    /// Return the provider's refusal of the format.
    fn on_track_added(
        &self,
        handle: &MediaRecordingHandle,
        track: &RecordingTrack,
    ) -> Result<(), ChannelError>;
    /// Flush an ending track.
    /// # Errors
    /// Return any encoder failure.
    fn on_track_removed(
        &self,
        handle: &MediaRecordingHandle,
        track: &RecordingTrack,
    ) -> Result<(), ChannelError>;
    /// Supply bytes in the declared format.
    /// # Errors
    /// Return any write failure.
    fn on_data(
        &self,
        handle: &MediaRecordingHandle,
        track: &RecordingTrack,
        data: &[u8],
        timestamp_ms: Option<f64>,
    ) -> Result<(), ChannelError>;
    /// Finalize one handle.
    /// # Errors
    /// Return any failure to finalize or protect the artifact.
    fn on_recording_stop(
        &self,
        handle: &MediaRecordingHandle,
    ) -> Result<MediaRecordingResult, ChannelError>;
    /// Release shared resources at kit shutdown.
    fn close(&self) {}
}

/// A recorder configured for a room (RFC §12.11).
#[derive(Clone, Debug)]
pub struct RoomRecorderBinding {
    /// Provider instance.
    pub recorder: Arc<dyn MediaRecorder>,
    /// Options passed at opening.
    pub config: MediaRecordingConfig,
    /// Disabled bindings are skipped.
    pub enabled: bool,
    /// Optional application name.
    pub name: String,
}
impl RoomRecorderBinding {
    /// Bind a recorder with recording enabled (RFC §12.11).
    #[must_use]
    pub fn new(recorder: Arc<dyn MediaRecorder>, config: MediaRecordingConfig) -> Self {
        Self {
            recorder,
            config,
            enabled: true,
            name: String::new(),
        }
    }
}
impl PartialEq for RoomRecorderBinding {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.recorder, &other.recorder)
            && self.config == other.config
            && self.enabled == other.enabled
            && self.name == other.name
    }
}

impl MediaRecordingResult {
    /// Use the default fields of RFC §12.11.
    #[must_use]
    pub fn new(id: String) -> Self {
        Self {
            id,
            ..Default::default()
        }
    }
}

impl MediaRecordingHandle {
    /// Use the default fields of RFC §12.11.
    #[must_use]
    pub fn new(id: String, room_id: String) -> Self {
        Self {
            id,
            room_id,
            ..Default::default()
        }
    }
}

impl RecordingTrack {
    /// Use the default fields of RFC §12.11.
    #[must_use]
    pub fn new(id: String, kind: String, channel_id: String) -> Self {
        Self {
            id,
            kind,
            channel_id,
            ..Default::default()
        }
    }
}
