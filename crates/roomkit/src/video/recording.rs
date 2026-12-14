use super::{VideoFrame, VideoSession};
use crate::{
    ChannelError,
    model::{Metadata, Timestamp},
    voice::pipeline::RecordingEncryption,
};
use std::sync::Arc;

/// Per-session capture settings, independent of room recording.
#[derive(Clone, Debug)]
pub struct VideoRecordingConfig {
    /// Storage location.
    pub storage: String,
    /// Container (default mp4).
    pub format: String,
    /// Codec (auto by default).
    pub codec: String,
    /// Target frame rate.
    pub fps: f64,
    /// Attributes for the recording.
    pub metadata: Metadata,
    /// File encryption provider.
    pub encryption: Option<Arc<dyn RecordingEncryption>>,
    /// Whether the destination already encrypts stored files.
    pub storage_encrypted_at_rest: bool,
}
impl Default for VideoRecordingConfig {
    fn default() -> Self {
        Self {
            storage: String::new(),
            format: "mp4".into(),
            codec: "auto".into(),
            fps: 15.,
            metadata: Metadata::new(),
            encryption: None,
            storage_encrypted_at_rest: false,
        }
    }
}
/// An open recording owned by a recorder.
#[derive(Clone, Debug)]
pub struct VideoRecordingHandle {
    /// Recording identifier.
    pub id: String,
    /// Transport session identifier.
    pub session_id: String,
    /// Current state.
    pub state: String,
    /// Optional wall-clock start.
    pub started_at: Option<Timestamp>,
    /// Output file.
    pub path: String,
}
impl VideoRecordingHandle {
    /// A running recording with no destination yet.
    pub fn new(id: String, session_id: String) -> Self {
        Self {
            id,
            session_id,
            state: "recording".into(),
            started_at: None,
            path: String::new(),
        }
    }
}
/// Finalized recording.
#[derive(Clone, Debug)]
pub struct VideoRecordingResult {
    /// Recording identifier.
    pub id: String,
    /// Artifact location.
    pub url: String,
    /// Duration in seconds.
    pub duration_seconds: f64,
    /// Number of frames written.
    pub frame_count: u64,
    /// Container format.
    pub format: String,
    /// Final size.
    pub size_bytes: u64,
    /// Recorder attributes.
    pub metadata: Metadata,
}
impl VideoRecordingResult {
    /// An empty MP4 recording.
    pub fn new(id: String) -> Self {
        Self {
            id,
            url: String::new(),
            duration_seconds: 0.,
            frame_count: 0,
            format: "mp4".into(),
            size_bytes: 0,
            metadata: Metadata::new(),
        }
    }
}
/// Capture every processed frame before forwarding.
pub trait VideoRecorder: Send + Sync {
    /// Recorder name.
    fn name(&self) -> &str;
    /// Open one output before admitting the session.
    ///
    /// # Errors
    /// Refusing a recording refuses admission.
    fn start(
        &self,
        session: &VideoSession,
        config: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError>;
    /// Tap one processed frame.
    ///
    /// # Errors
    /// The writer could not accept the frame.
    fn tap_frame(
        &self,
        handle: &VideoRecordingHandle,
        frame: &VideoFrame,
    ) -> Result<(), ChannelError>;
    /// Finish a previously opened recording.
    ///
    /// # Errors
    /// The recorder could not finalize the file.
    fn stop(&self, handle: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError>;
    /// Clear recorder state.
    fn reset(&self) {}
    /// Release recorder resources.
    ///
    /// # Errors
    /// Some resources could not be released.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}
