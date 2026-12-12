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
macro_rules! turn_event {
    ($event:ident, $trigger:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone, Debug)]
        pub struct $event {
            /// Session whose caller spoke.
            pub session: Arc<VoiceSession>,
            /// All utterances in this turn.
            pub text: String,
            /// Confidence in the decision.
            pub confidence: f64,
            /// When the decision was made.
            pub timestamp: Timestamp,
        }
        impl $event {
            /// Timestamp a judgment with the default full confidence.
            pub fn new(session: Arc<VoiceSession>, text: String) -> Self {
                Self {
                    session,
                    text,
                    confidence: 1.0,
                    timestamp: SystemEnvironment.now(),
                }
            }
        }
        impl TurnPayload for $event {
            const TRIGGER: HookTrigger = HookTrigger::$trigger;
        }
    };
}
turn_event!(
    TurnCompleteEvent,
    OnTurnComplete,
    "A conversational turn is ready to send to the room."
);
turn_event!(
    TurnIncompleteEvent,
    OnTurnIncomplete,
    "The channel is holding a caller's unfinished sentence."
);

turn_event!(
    BackchannelEvent,
    OnBackchannel,
    "An acknowledgement heard while the assistant is speaking."
);

/// A period of silence reported by a pipeline VAD (RFC §12.5).
#[derive(Clone, Debug)]
pub struct VadSilenceEvent {
    /// Session whose input was measured.
    pub session: Arc<VoiceSession>,
    /// Reported duration of silence in milliseconds.
    pub silence_duration_ms: i64,
    /// Time of receipt.
    pub timestamp: Timestamp,
}
impl VadSilenceEvent {
    /// Timestamp a silence measurement when it arrives.
    pub fn new(session: Arc<VoiceSession>, silence_duration_ms: i64) -> Self {
        Self {
            session,
            silence_duration_ms,
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl TurnPayload for VadSilenceEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnVadSilence;
}
/// An audio level reported by a pipeline VAD (RFC §12.5).
#[derive(Clone, Debug)]
pub struct VadAudioLevelEvent {
    /// Session whose input was measured.
    pub session: Arc<VoiceSession>,
    /// Level reported by the detector, in decibels.
    pub level_db: f64,
    /// Whether the detector considers this speech.
    pub is_speech: bool,
    /// Time of receipt.
    pub timestamp: Timestamp,
}
impl VadAudioLevelEvent {
    /// Timestamp an audio level measurement when it arrives.
    pub fn new(session: Arc<VoiceSession>, level_db: f64, is_speech: bool) -> Self {
        Self {
            session,
            level_db,
            is_speech,
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl TurnPayload for VadAudioLevelEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnVadAudioLevel;
}
/// Words supplied to the before-synthesis hook or observed after playback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TtsText<const BEFORE: bool>(pub String);

impl<const BEFORE: bool> TurnPayload for TtsText<BEFORE> {
    const TRIGGER: HookTrigger = if BEFORE {
        HookTrigger::BeforeTts
    } else {
        HookTrigger::AfterTts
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
/// The final words of a cascaded voice session, before they enter the room.
#[derive(Clone, Debug)]
pub struct TranscriptionEvent {
    /// Session that produced the words.
    pub session: Arc<VoiceSession>,
    /// Recognized words. A transcription hook can replace them.
    pub text: String,
    /// Language reported by the recognizer.
    pub language: Option<String>,
    /// Time the completed utterance was received.
    pub timestamp: Timestamp,
    /// Optional speaker label from the recognizer.
    pub speaker: Option<String>,
    /// Stream-local scope of a speaker label.
    pub speaker_epoch: Option<u64>,
    /// Room sender name for an attributed utterance.
    pub sender_name: Option<String>,
    /// Known participant for an attributed utterance.
    pub participant_id: Option<String>,
}

/// Optional metadata of a final transcription.
#[derive(Clone, Debug, Default)]
pub struct TranscriptionEventOptions {
    /// Language reported by the recognizer.
    pub language: Option<String>,
    /// Receipt time, defaulting to the current time.
    pub timestamp: Option<Timestamp>,
    /// Voice label from the recognizer.
    pub speaker: Option<String>,
    /// Stream number to which the label belongs.
    pub speaker_epoch: Option<u64>,
    /// Attributed sender name.
    pub sender_name: Option<String>,
    /// Matched room participant id.
    pub participant_id: Option<String>,
}
impl TranscriptionEvent {
    /// Create a final transcription at receipt.
    pub fn new(
        session: Arc<VoiceSession>,
        text: String,
        options: TranscriptionEventOptions,
    ) -> Self {
        Self {
            session,
            text,
            language: options.language,
            timestamp: options.timestamp.unwrap_or_else(|| SystemEnvironment.now()),
            speaker: options.speaker,
            speaker_epoch: options.speaker_epoch,
            sender_name: options.sender_name,
            participant_id: options.participant_id,
        }
    }
}
impl TurnPayload for TranscriptionEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnTranscription;
}

/// A TTS utterance stopped before playback completed.
#[derive(Clone, Debug)]
pub struct TtsCancelledEvent {
    /// Session that owned the playback.
    pub session: Arc<VoiceSession>,
    /// Why the playback stopped.
    pub reason: String,
    /// Text handed to the synthesizer.
    pub text: String,
    /// Milliseconds of this utterance played when it was cut.
    pub audio_position_ms: u64,
    /// Time of cancellation.
    pub timestamp: Timestamp,
}

impl TtsCancelledEvent {
    /// Record why speech stopped and how much of the utterance played.
    pub fn new(
        session: Arc<VoiceSession>,
        reason: String,
        text: String,
        audio_position_ms: u64,
    ) -> Self {
        Self {
            session,
            reason,
            text,
            audio_position_ms,
            timestamp: SystemEnvironment.now(),
        }
    }
}

impl TurnPayload for TtsCancelledEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnTtsCancelled;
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

/// A recording has opened. Its first samples wait until consent handlers return.
#[derive(Clone, Debug)]
pub struct RecordingStartedEvent {
    /// Session for a voice recording, absent for a room recording.
    pub session: Option<Arc<VoiceSession>>,
    /// Recorder identifier.
    pub id: String,
    /// Associated room.
    pub room_id: String,
    /// UTC time of the announcement.
    pub timestamp: Timestamp,
}
impl Default for RecordingStartedEvent {
    fn default() -> Self {
        Self {
            session: None,
            id: String::new(),
            room_id: String::new(),
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl TurnPayload for RecordingStartedEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnRecordingStarted;
}

/// The finalized recording, with the location of each artifact.
#[derive(Clone, Debug)]
pub struct RecordingStoppedEvent {
    /// Session for a voice recording, absent for a room recording.
    pub session: Option<Arc<VoiceSession>>,
    /// Recorder identifier.
    pub id: String,
    /// Completed artifacts.
    pub urls: Vec<String>,
    /// Duration reported by the recorder.
    pub duration_seconds: f64,
    /// UTC time of the announcement.
    pub timestamp: Timestamp,
    /// Associated room.
    pub room_id: String,
}
impl Default for RecordingStoppedEvent {
    fn default() -> Self {
        Self {
            session: None,
            id: String::new(),
            room_id: String::new(),
            urls: Vec::new(),
            duration_seconds: 0.0,
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl TurnPayload for RecordingStoppedEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnRecordingStopped;
}

/// Context for a bridge decision.
#[derive(Clone, Debug)]
pub struct BridgeAudioEventOptions {
    /// The room in which the microphone is heard.
    pub room_id: String,
    /// Time the frame was admitted.
    pub timestamp: Timestamp,
}
impl Default for BridgeAudioEventOptions {
    fn default() -> Self {
        Self {
            room_id: String::new(),
            timestamp: SystemEnvironment.now(),
        }
    }
}
/// The processed frame before forwarding to any listener.
#[derive(Clone, Debug)]
pub struct BridgeAudioEvent {
    /// Speaking session.
    pub session: Arc<VoiceSession>,
    /// The only field a replacement can change on the bridge.
    pub frame: super::AudioFrame,
    /// Source room.
    pub room_id: String,
    /// Time the frame was admitted.
    pub timestamp: Timestamp,
}
impl BridgeAudioEvent {
    /// Wrap one microphone frame for a bridge decision.
    #[must_use]
    pub fn new(
        session: Arc<VoiceSession>,
        frame: super::AudioFrame,
        options: BridgeAudioEventOptions,
    ) -> Self {
        Self {
            session,
            frame,
            room_id: options.room_id,
            timestamp: options.timestamp,
        }
    }
}
impl TurnPayload for BridgeAudioEvent {
    const TRIGGER: HookTrigger = HookTrigger::BeforeBridgeAudio;
}
