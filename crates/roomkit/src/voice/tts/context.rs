//! The history snapshot supplied to one synthesis (RFC §12.2.2).
use crate::voice::{AudioFrame, transcription::TranscriptionRole};

/// What a synthesizer can consume from earlier turns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TtsContextLevel {
    /// Speak each input independently.
    #[default]
    None,
    /// Prior assistant turns, including interruption information.
    #[serde(rename = "self")]
    SelfOnly,
    /// Both sides' text.
    Text,
    /// Both sides' text and optional audio.
    Audio,
}

/// One turn of the dialogue heard by a session.
#[derive(Clone, Debug, PartialEq)]
pub struct ConversationTurn {
    /// Identifier of this turn within the session.
    pub turn_id: String,
    /// Who spoke.
    pub role: TranscriptionRole,
    /// Participant whose voice was heard.
    pub participant_id: String,
    /// Text spoken or transcribed.
    pub text: String,
    /// Audio kept by the caller for an audio-consuming provider.
    pub audio: Option<AudioFrame>,
    /// Duration actually played for an assistant turn, in milliseconds.
    pub played_ms: Option<u64>,
    /// Whether playback ended before the turn finished.
    pub interrupted: bool,
}

impl ConversationTurn {
    /// A turn without captured audio, playback timing or interruption.
    pub fn new(
        turn_id: impl Into<String>,
        role: TranscriptionRole,
        participant_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            turn_id: turn_id.into(),
            role,
            participant_id: participant_id.into(),
            text: text.into(),
            audio: None,
            played_ms: None,
            interrupted: false,
        }
    }
}

/// A session's history at the beginning of one synthesis call.
#[derive(Clone, Debug, PartialEq)]
pub struct TtsContext {
    /// The session that owns the snapshot.
    pub context_id: String,
    /// Earlier turns from oldest to newest.
    pub turns: Vec<ConversationTurn>,
    /// Identifier the next assistant turn will receive if played.
    pub next_turn_id: String,
}
