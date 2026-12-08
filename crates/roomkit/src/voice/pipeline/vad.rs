//! Pluggable speech detection (RFC §12.3.8).
use crate::{ChannelError, voice::AudioFrame};
use bytes::Bytes;

/// VAD tuning. Unspecified fields keep the provider's settings (RFC §12.3.1).
#[derive(Clone, Debug, Default)]
pub struct VadConfig {
    /// Required consecutive silence to end speech, in milliseconds.
    pub silence_threshold_ms: Option<u32>,
    /// Audio retained before speech onset, in milliseconds.
    pub speech_pad_ms: Option<u32>,
    /// Minimum duration of an accepted utterance, in milliseconds.
    pub min_speech_duration_ms: Option<u32>,
    /// Provider-specific settings. Named fields take precedence.
    pub extra: crate::model::Metadata,
}

impl VadConfig {
    /// Merge named overrides with the detector's accepted settings.
    ///
    /// # Errors
    /// An extra setting is unknown or null.
    pub fn settings(
        &self,
        provider: &str,
        known: &[&str],
    ) -> Result<crate::model::Metadata, ChannelError> {
        let mut overrides = self.extra.clone();
        for (key, value) in &overrides {
            if !known.contains(&key.as_str()) {
                return Err(format!("{provider} has no VAD setting {key}").into());
            }
            if value.is_null() {
                return Err(format!("VAD setting {key} cannot be null").into());
            }
        }
        for (key, named) in [
            ("speech_pad_ms", self.speech_pad_ms),
            ("min_speech_duration_ms", self.min_speech_duration_ms),
            ("silence_threshold_ms", self.silence_threshold_ms),
        ] {
            if let Some(value) = named {
                overrides.insert(key.into(), value.into());
            }
        }
        Ok(overrides)
    }
}

/// Boundary or observation emitted by a detector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VadEventType {
    /// Speech has begun.
    SpeechStart,
    /// The current utterance has ended.
    SpeechEnd,
    /// Period of silence measured by the detector.
    Silence,
    /// Input level measured by the detector.
    AudioLevel,
}

/// A local speech observation (RFC §12.3.8).
#[derive(Clone, Debug)]
pub struct VadEvent {
    /// Kind of observation.
    pub r#type: VadEventType,
    /// Pre-roll at onset, or the accumulated utterance at its end.
    pub audio_bytes: Option<Bytes>,
    /// Provider confidence.
    pub confidence: Option<f64>,
    /// Duration of speech or silence in milliseconds.
    pub duration_ms: Option<f64>,
    /// Audio level in dB when measured.
    pub level_db: Option<f64>,
}
impl VadEvent {
    /// Create an observation without optional measurements.
    pub fn new(r#type: VadEventType) -> Self {
        Self {
            r#type,
            audio_bytes: None,
            confidence: None,
            duration_ms: None,
            level_db: None,
        }
    }
}

pub(in crate::voice) fn annotate(
    frame: &mut AudioFrame,
    speaking: &mut bool,
    event: Option<&VadEvent>,
) {
    observe_event(frame, speaking, event);
    mark_activity(frame, *speaking, event);
}

pub(super) fn observe_event(frame: &mut AudioFrame, speaking: &mut bool, event: Option<&VadEvent>) {
    if let Some(event) = event {
        let name = match event.r#type {
            VadEventType::SpeechStart => {
                *speaking = true;
                "speech_start"
            }
            VadEventType::SpeechEnd => {
                *speaking = false;
                "speech_end"
            }
            VadEventType::AudioLevel => "audio_level",
            VadEventType::Silence => "silence",
        };
        frame.metadata.insert(
            "vad".into(),
            serde_json::json!({"type": name, "confidence": event.confidence}),
        );
    }
}

pub(super) fn mark_activity(frame: &mut AudioFrame, speaking: bool, event: Option<&VadEvent>) {
    if event.is_some_and(|e| e.r#type == VadEventType::SpeechEnd) {
        frame.metadata.insert("vad_speech_end".into(), true.into());
    }
    if speaking {
        frame.metadata.insert("vad_is_speech".into(), true.into());
    }
}

/// An inbound frame processor with detection state per stream (RFC §12.3.8).
pub trait VadProvider: std::fmt::Debug + Send + Sync {
    /// Provider name.
    fn name(&self) -> &str;
    /// Process one frame belonging to the named stream.
    ///
    /// # Errors
    /// The provider cannot process this frame.
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError>;
    /// Report rejected onsets as a speech end without audio so a pending turn can resume.
    /// Providers that always close an onset can use the default implementation.
    ///
    /// # Errors
    /// The provider cannot process this frame.
    #[doc(hidden)]
    fn process_with_rejections(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<VadEvent>, ChannelError> {
        self.process(frame, stream)
    }
    /// Apply overrides at pipeline construction.
    ///
    /// # Errors
    /// A provider may reject unrecognized or invalid settings.
    fn configure(&self, _config: &VadConfig) -> Result<(), ChannelError> {
        tracing::warn!(
            provider = self.name(),
            "VAD provider does not support configuration"
        );
        Ok(())
    }
    /// Forget the stream when the session starts or ends.
    fn reset(&self, _stream: &str) {}
    /// Release the processor.
    fn close(&self) {}
}
