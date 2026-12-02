//! Notifications from a speech-to-speech provider (RFC §12.4).
use roomkit::model::Metadata;
use roomkit::voice::{VoiceFuture, VoiceSession};
use std::sync::Arc;

pub use roomkit::voice::AudioReceivedCallback as RealtimeAudioCallback;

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
