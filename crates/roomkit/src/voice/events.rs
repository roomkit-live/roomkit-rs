//! Typed payloads shared by realtime and pipeline voice hooks.
use super::VoiceSession;
use crate::{HookTrigger, TurnPayload, model::Timestamp};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::sync::Arc;

/// A provider speech boundary; the payload holds the session whose caller is speaking.
#[derive(Clone, Debug)]
pub struct SpeechBoundary<const START: bool>(pub Arc<VoiceSession>);
impl<const START: bool> TurnPayload for SpeechBoundary<START> {
    const TRIGGER: HookTrigger = if START {
        HookTrigger::OnSpeechStart
    } else {
        HookTrigger::OnSpeechEnd
    };
}
/// Input or output level of one session, in dB relative to full scale.
#[derive(Clone, Debug)]
pub struct AudioLevelEvent<const INPUT: bool> {
    /// The session measured.
    pub session: Arc<VoiceSession>,
    /// RMS level between -60 and 0 dB.
    pub level_db: f64,
    /// Measurement time.
    pub timestamp: Timestamp,
}
impl<const INPUT: bool> TurnPayload for AudioLevelEvent<INPUT> {
    const TRIGGER: HookTrigger = if INPUT {
        HookTrigger::OnInputAudioLevel
    } else {
        HookTrigger::OnOutputAudioLevel
    };
}
/// Provisional words from the provider.
#[derive(Clone, Debug)]
pub struct PartialTranscriptionEvent {
    /// Session emitting the words.
    pub session: Arc<VoiceSession>,
    /// Provisional transcript.
    pub text: String,
    /// Who spoke.
    pub role: String,
    /// Recognition confidence, 0 when unavailable.
    pub confidence: f64,
    /// Whether this part has stabilized.
    pub is_stable: bool,
    /// Reported language, if available.
    pub language: Option<String>,
    /// Time of receipt.
    pub timestamp: Timestamp,
}
impl TurnPayload for PartialTranscriptionEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnPartialTranscription;
}
/// The caller interrupted playback.
#[derive(Clone, Debug)]
pub struct BargeInEvent {
    /// The interrupting session.
    pub session: Arc<VoiceSession>,
    /// The assistant's last transcribed words.
    pub interrupted_text: String,
    /// Reported playback position in milliseconds.
    pub audio_position_ms: u64,
    /// Time of interruption.
    pub timestamp: Timestamp,
}
impl TurnPayload for BargeInEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnBargeIn;
}

/// Optional fields of a provisional transcript.
#[derive(Debug, Clone)]
pub struct PartialTranscriptionEventOptions {
    /// Speaker identified by the transcriber.
    pub role: String,
    /// Reported language.
    pub language: Option<String>,
    /// Receipt time. An omitted time reads the clock.
    pub timestamp: Option<Timestamp>,
}
impl Default for PartialTranscriptionEventOptions {
    fn default() -> Self {
        Self {
            role: "user".into(),
            language: None,
            timestamp: None,
        }
    }
}
impl PartialTranscriptionEvent {
    /// A provisional utterance, timestamped at receipt by default.
    pub fn new(
        session: Arc<VoiceSession>,
        text: String,
        confidence: f64,
        is_stable: bool,
        options: PartialTranscriptionEventOptions,
    ) -> Self {
        Self {
            session,
            text,
            confidence,
            is_stable,
            role: options.role,
            language: options.language,
            timestamp: options.timestamp.unwrap_or_else(|| SystemEnvironment.now()),
        }
    }
}
impl BargeInEvent {
    /// Record when the caller interrupted playback.
    pub fn new(
        session: Arc<VoiceSession>,
        interrupted_text: String,
        audio_position_ms: u64,
    ) -> Self {
        Self {
            session,
            interrupted_text,
            audio_position_ms,
            timestamp: SystemEnvironment.now(),
        }
    }
}
