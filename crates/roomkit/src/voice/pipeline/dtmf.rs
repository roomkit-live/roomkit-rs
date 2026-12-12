//! In-band keypad tone observation (RFC §12.3.6, §17.6).
use crate::{
    ChannelError, HookTrigger, TurnPayload,
    model::Timestamp,
    voice::{AudioFrame, VoiceSession},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{fmt, sync::Arc};

/// A tone identified in the resampled capture stream.
#[derive(Clone)]
pub struct DtmfEvent {
    /// Unmasked keypad digit for the application handling the tone.
    pub digit: String,
    /// Duration reported by the detector.
    pub duration_ms: f64,
    /// Confidence from zero to one.
    pub confidence: f64,
}

impl DtmfEvent {
    /// A detected tone with full confidence.
    pub fn new(digit: impl Into<String>, duration_ms: f64) -> Self {
        Self {
            digit: digit.into(),
            duration_ms,
            confidence: 1.0,
        }
    }
}
impl fmt::Debug for DtmfEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DtmfEvent")
            .field("duration_ms", &self.duration_ms)
            .field("confidence", &self.confidence)
            .finish_non_exhaustive()
    }
}

/// Identifies tones without changing the PCM passed to the main capture chain.
pub trait DtmfDetector: fmt::Debug + Send + Sync {
    /// Provider name.
    fn name(&self) -> &str;
    /// Inspect the capture frame for this independent stream.
    ///
    /// # Errors
    /// Returns an error if the detector cannot process the frame.
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<DtmfEvent>, ChannelError>;
    /// Release one stream's detector state.
    fn reset(&self, _stream: &str) {}
    /// Release provider resources.
    fn close(&self) {}
}

/// Mask digits retained in frame metadata or used by an observer for reporting.
#[derive(Debug, Clone)]
pub struct DtmfRedaction {
    /// Enable masking.
    pub enabled: bool,
    /// Leading digits to keep on a long sequence.
    pub keep_first: usize,
    /// Trailing digits to keep on a long sequence.
    pub keep_last: usize,
    /// Substitute for each masked character.
    pub mask_char: char,
}
impl Default for DtmfRedaction {
    fn default() -> Self {
        Self {
            enabled: true,
            keep_first: 0,
            keep_last: 0,
            mask_char: '*',
        }
    }
}
impl DtmfRedaction {
    /// Short sequences are masked in full, even when both edges would cover them.
    pub fn mask(&self, digits: &str) -> String {
        if !self.enabled {
            return digits.to_owned();
        }
        let length = digits.chars().count();
        let mask_all = length <= self.keep_first.saturating_add(self.keep_last);
        digits
            .chars()
            .enumerate()
            .map(|(i, c)| {
                if mask_all || (i >= self.keep_first && i < length - self.keep_last) {
                    self.mask_char
                } else {
                    c
                }
            })
            .collect()
    }
}

/// The authorized keypad hook receives both forms. Only the masked form belongs in reports.
#[derive(Clone)]
pub struct DtmfDetectedEvent {
    /// Session on which the tone was detected.
    pub session: Arc<VoiceSession>,
    /// Original digit for interactive voice response.
    pub digit: String,
    /// Digit after the configured redaction.
    pub redacted_digit: String,
    /// Tone duration.
    pub duration_ms: f64,
    /// Detector confidence.
    pub confidence: f64,
    /// Time of the observation.
    pub timestamp: Timestamp,
}
impl DtmfDetectedEvent {
    /// Create a full-confidence event at the current time. A channel sets the masked form from its policy.
    pub fn new(session: Arc<VoiceSession>, digit: impl Into<String>, duration_ms: f64) -> Self {
        Self {
            session,
            digit: digit.into(),
            duration_ms,
            redacted_digit: String::new(),
            confidence: 1.0,
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl fmt::Debug for DtmfDetectedEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DtmfDetectedEvent")
            .field("session_id", &self.session.id)
            .field("duration_ms", &self.duration_ms)
            .field("confidence", &self.confidence)
            .finish_non_exhaustive()
    }
}
impl TurnPayload for DtmfDetectedEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnDtmf;
}

pub(in crate::voice) struct ObservedTone {
    pub(in crate::voice) event: DtmfEvent,
    pub(in crate::voice) masked: String,
}
impl ObservedTone {
    pub(in crate::voice) fn new(event: DtmfEvent, redaction: Option<&DtmfRedaction>) -> Self {
        let masked =
            redaction.map_or_else(|| event.digit.clone(), |policy| policy.mask(&event.digit));
        Self { event, masked }
    }
    pub(in crate::voice) fn annotate(
        frame: &mut AudioFrame,
        event: DtmfEvent,
        redaction: Option<&DtmfRedaction>,
    ) -> Self {
        let tone = Self::new(event, redaction);
        frame.metadata.insert(
            "dtmf".into(),
            serde_json::json!({
                "digit": tone.masked, "duration_ms": tone.event.duration_ms,
                "redacted": tone.masked != tone.event.digit
            }),
        );
        tone
    }
    pub(in crate::voice) fn for_session(self, session: Arc<VoiceSession>) -> DtmfDetectedEvent {
        DtmfDetectedEvent {
            redacted_digit: self.masked,
            confidence: self.event.confidence,
            ..DtmfDetectedEvent::new(session, self.event.digit, self.event.duration_ms)
        }
    }
}
