//! Configure how a cascaded voice session reacts to overlapping speech.
use super::pipeline::BackchannelDetector;
use std::sync::Arc;

/// Strategy to apply to speech detected during playback.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InterruptionStrategy {
    /// Interrupt on the first sign of speech.
    Immediate,
    /// Wait for sustained speech.
    #[default]
    Confirmed,
    /// Use the configured backchannel detector as words arrive.
    Semantic,
    /// Queue caller turns and finish the current reply.
    Disabled,
}

/// Interruption options used by the voice channel.
#[derive(Clone, Debug)]
pub struct InterruptionConfig {
    /// How to decide who takes the floor.
    pub strategy: InterruptionStrategy,
    /// Minimum sustained speech to confirm a duration-based interruption.
    pub min_speech_ms: u32,
    /// How long semantic interruption waits for the first words of ongoing speech.
    pub transcript_wait_ms: u32,
    /// Detector used when the pipeline does not supply its own.
    pub backchannel_detector: Option<Arc<dyn BackchannelDetector>>,
}

impl Default for InterruptionConfig {
    fn default() -> Self {
        Self {
            strategy: InterruptionStrategy::Confirmed,
            min_speech_ms: 300,
            transcript_wait_ms: 1000,
            backchannel_detector: None,
        }
    }
}
