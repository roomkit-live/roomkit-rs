//! Bidirectional session recording (RFC §12.3.7).
use crate::{
    ChannelError,
    model::{Metadata, Timestamp},
    voice::{AudioFrame, VoiceSession},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Which directions a recorder receives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum RecordingMode {
    /// Record microphone audio only.
    InboundOnly,
    /// Record synthesized audio only.
    OutboundOnly,
    /// Record microphone and synthesized audio.
    #[default]
    Both,
}

impl TryFrom<String> for RecordingMode {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "inbound_only" => Ok(Self::InboundOnly),
            "outbound_only" => Ok(Self::OutboundOnly),
            "both" => Ok(Self::Both),
            alias
                if alias.eq_ignore_ascii_case("always")
                    || alias.eq_ignore_ascii_case("speech_only") =>
            {
                Ok(Self::Both)
            }
            _ => Err(format!("unknown recording mode {value:?}")),
        }
    }
}

/// When a recorder captures samples.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordingTrigger {
    /// Capture the full session.
    #[default]
    Always,
    /// Capture the detected speech segments.
    SpeechOnly,
}

/// How a recording stores audio directions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordingChannelMode {
    /// One mixed file.
    #[default]
    Mixed,
    /// Microphone on the left, assistant on the right.
    Stereo,
    /// One file per direction.
    Separate,
    /// Separate direction files and a mixed file.
    All,
}

/// Encrypt a finished recording and remove its plaintext (§17.6).
pub trait RecordingEncryption: std::fmt::Debug + Send + Sync {
    /// Cipher or provider name.
    fn name(&self) -> &str;
    /// Return the encrypted artifact's path.
    ///
    /// # Errors
    /// Encryption failed. The file recorder must remove the plaintext.
    fn encrypt_file(&self, path: &str) -> Result<String, ChannelError>;
}

/// Session recording parameters. File recorders require an encryption policy.
#[derive(Clone, Debug)]
pub struct RecordingConfig {
    /// Audio directions to record.
    pub mode: RecordingMode,
    /// Temporal capture policy.
    pub trigger: RecordingTrigger,
    /// Direction layout.
    pub channels: RecordingChannelMode,
    /// Output format, WAV by default.
    pub format: String,
    /// Destination directory. Empty selects the recorder's default.
    pub storage: String,
    /// Optional retention interval in days.
    pub retention_days: Option<i64>,
    /// Cipher for finished files.
    pub encryption: Option<Arc<dyn RecordingEncryption>>,
    /// Deployment assertion that the destination encrypts data at rest.
    pub storage_encrypted_at_rest: bool,
    /// Application-defined recording data.
    pub metadata: Metadata,
}
impl Default for RecordingConfig {
    fn default() -> Self {
        Self {
            mode: RecordingMode::Both,
            trigger: RecordingTrigger::Always,
            channels: RecordingChannelMode::Mixed,
            format: "wav".into(),
            storage: String::new(),
            retention_days: None,
            encryption: None,
            storage_encrypted_at_rest: false,
            metadata: Metadata::new(),
        }
    }
}

/// An opaque identifier supplied to the recorder for every subsequent call.
#[derive(Clone, Debug)]
pub struct RecordingHandle {
    /// Recorder-assigned identifier.
    pub id: String,
    /// Voice session being recorded.
    pub session_id: String,
    /// Recorder state, initially recording.
    pub state: String,
    /// UTC start time when provided by the recorder.
    pub started_at: Option<Timestamp>,
    /// Destination when known.
    pub path: String,
}
impl RecordingHandle {
    /// A new handle in the recording state.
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

/// Final artifacts and duration reported by the recorder.
#[derive(Clone, Debug)]
pub struct RecordingResult {
    /// Recorder-assigned identifier.
    pub id: String,
    /// Completed artifact URLs or paths.
    pub urls: Vec<String>,
    /// Recording duration in seconds.
    pub duration_seconds: f64,
    /// Artifact format.
    pub format: String,
    /// Channel layout.
    pub mode: RecordingChannelMode,
    /// Combined artifact size.
    pub size_bytes: u64,
    /// Provider-specific information.
    pub metadata: Metadata,
}
impl RecordingResult {
    /// An empty WAV result with the mixed channel layout.
    pub fn new(id: String) -> Self {
        Self {
            id,
            urls: Vec::new(),
            duration_seconds: 0.0,
            format: "wav".into(),
            mode: RecordingChannelMode::Mixed,
            size_bytes: 0,
            metadata: Metadata::new(),
        }
    }
}

/// A recorder supplied by the application or its provider package.
pub trait AudioRecorder: std::fmt::Debug + Send + Sync {
    /// Provider name.
    fn name(&self) -> &str;
    /// Allocate the session's recording.
    ///
    /// # Errors
    /// Configuration, destination or initialization failed.
    fn start(
        &self,
        session: &VoiceSession,
        config: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError>;
    /// Capture one inbound frame.
    ///
    /// # Errors
    /// The frame could not be recorded.
    fn tap_inbound(&self, handle: &RecordingHandle, frame: &AudioFrame)
    -> Result<(), ChannelError>;
    /// Capture one outbound frame.
    ///
    /// # Errors
    /// The frame could not be recorded.
    fn tap_outbound(
        &self,
        handle: &RecordingHandle,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError>;
    /// Finalize this handle and return its artifacts.
    ///
    /// # Errors
    /// Finalization failed.
    fn stop(&self, handle: &RecordingHandle) -> Result<RecordingResult, ChannelError>;
    /// Forget internal state.
    fn reset(&self) {}
    /// Release recorder resources.
    fn close(&self) {}
}
