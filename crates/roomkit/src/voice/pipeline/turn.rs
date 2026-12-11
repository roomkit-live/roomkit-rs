//! Optional conversational endpoint detection after speech recognition.
use crate::{ChannelError, model::Metadata};
use bytes::Bytes;

/// One utterance in a potential conversational turn.
#[derive(Clone, Debug, Default)]
pub struct TurnEntry {
    /// Recognized words.
    pub text: String,
    /// Conversational role.
    pub role: Option<String>,
    /// Duration of the speech segment in milliseconds.
    pub duration_ms: Option<f64>,
}

impl TurnEntry {
    /// A single utterance with no role or duration set.
    pub fn new(text: String) -> Self {
        Self {
            text,
            ..Self::default()
        }
    }
}

/// The current segment and the preceding segments held for this session.
#[derive(Clone, Debug)]
pub struct TurnContext {
    /// Utterances accumulated in this potential turn.
    pub conversation_history: Vec<TurnEntry>,
    /// Silence since the latest utterance in milliseconds.
    pub silence_duration_ms: f64,
    /// Words in the most recent segment.
    pub transcript: String,
    /// Whether the latest transcript is final.
    pub is_final: bool,
    /// Duration of the latest segment in milliseconds.
    pub speech_duration_ms: f64,
    /// The voice session being evaluated.
    pub session_id: String,
    /// Additional provider context.
    pub metadata: Metadata,
    /// Recent accumulated mono signed PCM16, when a local VAD supplies it.
    pub audio_bytes: Option<Bytes>,
    /// Rate of that audio in Hz.
    pub audio_sample_rate: u32,
}
impl Default for TurnContext {
    fn default() -> Self {
        Self {
            conversation_history: Vec::new(),
            silence_duration_ms: 0.0,
            transcript: String::new(),
            is_final: false,
            speech_duration_ms: 0.0,
            session_id: String::new(),
            metadata: Metadata::new(),
            audio_bytes: None,
            audio_sample_rate: 16000,
        }
    }
}

/// Whether the user expects a response now.
#[derive(Clone, Debug)]
pub struct TurnDecision {
    /// Whether to release the accumulated words.
    pub is_complete: bool,
    /// Confidence in the chosen decision.
    pub confidence: f64,
    /// Human-readable explanation.
    pub reason: Option<String>,
    /// Override the pipeline's silence wait for an incomplete decision.
    pub suggested_wait_ms: Option<f64>,
}
impl TurnDecision {
    /// A decision with full confidence and the configured wait.
    pub fn new(is_complete: bool) -> Self {
        Self {
            is_complete,
            confidence: 1.0,
            reason: None,
            suggested_wait_ms: None,
        }
    }
}

/// A detector shared by voice sessions. Evaluation runs outside the async executor.
pub trait TurnDetector: Send + Sync + std::fmt::Debug {
    /// Provider name.
    fn name(&self) -> &str;
    /// Evaluate an utterance in context.
    ///
    /// # Errors
    /// The provider could not evaluate the audio or transcript.
    fn evaluate(&self, context: &TurnContext) -> Result<TurnDecision, ChannelError>;
    /// Load model resources before the first turn.
    ///
    /// # Errors
    /// The model could not be loaded.
    fn warmup(&self) -> Result<(), ChannelError> {
        Ok(())
    }
    /// Reset provider state.
    fn reset(&self) {}
    /// Release model resources.
    fn close(&self) {}
}
