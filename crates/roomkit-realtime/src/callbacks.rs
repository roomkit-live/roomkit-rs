//! Notifications from a speech-to-speech provider (RFC §12.4).
use roomkit::model::Metadata;
use roomkit::voice::{VoiceFuture, VoiceSession};
use std::sync::Arc;

pub use roomkit::voice::AudioReceivedCallback as RealtimeAudioCallback;

/// Reports a reasoning delegation with its session, provider id and execution target.
pub type RealtimeDelegationCallback = Arc<
    dyn Fn(Arc<VoiceSession>, String, crate::DelegationTarget) -> VoiceFuture<'static>
        + Send
        + Sync,
>;

/// Called with the current words, the speaker and whether the utterance is final.
pub type RealtimeTranscriptionCallback = Arc<
    dyn Fn(Arc<VoiceSession>, String, crate::TranscriptionRole, bool) -> VoiceFuture<'static>
        + Send
        + Sync,
>;

/// Reports a speech or response boundary on a single session.
pub type RealtimeSpeechStartCallback =
    Arc<dyn Fn(Arc<VoiceSession>) -> VoiceFuture<'static> + Send + Sync>;
pub use RealtimeSpeechStartCallback as RealtimeSpeechEndCallback;
pub use RealtimeSpeechStartCallback as RealtimeResponseStartCallback;
pub use RealtimeSpeechStartCallback as RealtimeResponseEndCallback;

/// Observe a snapshot recorded on the session; a later report replaces it.
pub type RealtimeUsageCallback =
    Arc<dyn Fn(Arc<VoiceSession>, Metadata) -> VoiceFuture<'static> + Send + Sync>;

/// Arguments a realtime provider hands to a tool call (§12.4).
#[derive(Debug, Clone, PartialEq)]
pub enum RealtimeToolArguments {
    /// An object the handler may consume.
    Object(Metadata),
    /// Unreadable argument text; it must not run a tool.
    Text(String),
    /// Argument text cut off by the end of the model's response.
    Cut(String),
}

impl RealtimeToolArguments {
    pub(crate) fn read(self) -> Self {
        let (text, cut) = match self {
            Self::Object(_) => return self,
            Self::Text(text) => (text, false),
            Self::Cut(text) => (text, true),
        };
        if cut && roomkit_core::rules::transcript::is_blank(&text) {
            return Self::Cut(String::new());
        }
        if roomkit_ai::unreadable_arguments(&serde_json::Value::String(text.clone())) {
            return if cut {
                Self::Cut(text)
            } else {
                Self::Text(text)
            };
        }
        Self::Object(roomkit_ai::tool_arguments(&text))
    }
}

/// The provider has abandoned the outstanding calls named for this session.
pub type RealtimeToolCallCancelledCallback =
    Arc<dyn Fn(Arc<VoiceSession>, Vec<String>) -> VoiceFuture<'static> + Send + Sync>;

/// A provider delivers a session, call id, tool name and arguments to the host.
pub type RealtimeToolCallCallback = Arc<
    dyn Fn(Arc<VoiceSession>, String, String, RealtimeToolArguments) -> VoiceFuture<'static>
        + Send
        + Sync,
>;
