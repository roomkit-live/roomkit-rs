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
    /// Minimum duration of rendered reply audio before it may be interrupted.
    pub allow_during_first_ms: u32,
    /// Minimum sustained speech to confirm a duration-based interruption.
    pub min_speech_ms: u32,
    /// How long semantic interruption waits for the first words of ongoing speech.
    pub transcript_wait_ms: u32,
    /// Suppress words echoed during the first milliseconds of session playback. Zero disables it.
    pub echo_guard_ms: u32,
    /// Flush audio already queued on the transport when speech interrupts a reply.
    pub flush_partial_tts: bool,
    /// Record a timeline entry for the audible part of an interrupted utterance.
    pub keep_partial_transcript: bool,
    /// Detector used when the pipeline does not supply its own.
    pub backchannel_detector: Option<Arc<dyn BackchannelDetector>>,
}

impl Default for InterruptionConfig {
    fn default() -> Self {
        Self {
            strategy: InterruptionStrategy::Confirmed,
            min_speech_ms: 300,
            allow_during_first_ms: 0,
            transcript_wait_ms: 1000,
            echo_guard_ms: 6000,
            flush_partial_tts: true,
            keep_partial_transcript: true,
            backchannel_detector: None,
        }
    }
}
