//! Stream processing shared by voice channels.
mod sinc;
#[doc(hidden)]
pub use sinc::PcmRateConverter;

mod duplex;
#[doc(hidden)]
pub use duplex::DuplexTurns;
pub(crate) use duplex::{CompletedTurn, Recognition, TurnObserver, complete};

pub mod backchannel;
#[doc(inline)]
pub use backchannel::{
    BackchannelContext, BackchannelDecision, BackchannelDetector, ENGLISH_BACKCHANNELS,
    FRENCH_BACKCHANNELS, PhraseBackchannelDetector, PhraseBackchannelDetectorOptions,
};
mod agc;
mod simple_agc;
pub use agc::{AgcConfig, AgcProvider};
pub use simple_agc::{SimpleAgcProvider, SimpleAgcProviderOptions};
mod debug_taps;
mod denoiser;
mod recorder;
pub use recorder::{
    AudioRecorder, RecordingChannelMode, RecordingConfig, RecordingEncryption, RecordingHandle,
    RecordingMode, RecordingResult, RecordingTrigger,
};
mod postprocessor;
pub use postprocessor::AudioPostProcessor;
mod diarization;
pub(crate) use debug_taps::DebugTapSession;
pub use debug_taps::PipelineDebugTaps;
pub(crate) use diarization::PipelineSpeaker;
pub use diarization::{DiarizationProvider, DiarizationResult};
mod energy;
mod semantic;
mod turn;
mod vad;
pub use denoiser::DenoiserProvider;
pub use energy::{EnergyVadProvider, EnergyVadProviderOptions};
pub(crate) use semantic::SemanticTurns;
use std::sync::Arc;
pub use turn::{TurnContext, TurnDecision, TurnDetector, TurnEntry};
pub use vad::{VadConfig, VadEvent, VadEventType, VadProvider};

/// Processing stages on a voice channel’s incoming and outgoing audio.
#[derive(Clone, Debug)]
pub struct AudioPipelineConfig {
    /// Interruption strategy used when the channel provides no explicit override.
    pub interruption: Option<super::InterruptionConfig>,
    /// Prefer this detector over the one in the interruption config.
    pub backchannel_detector: Option<Arc<dyn BackchannelDetector>>,
    /// Optional WAV captures at inbound processing boundaries.
    pub debug_taps: Option<PipelineDebugTaps>,
    /// Optional bidirectional session recorder, active with `recording_config`.
    pub recorder: Option<Arc<dyn AudioRecorder>>,
    /// Recording parameters for this channel's sessions.
    pub recording_config: Option<RecordingConfig>,
    /// Ordered stages applied to synthesized PCM before playback.
    pub postprocessors: Vec<Arc<dyn AudioPostProcessor>>,
    /// Apply gain control before denoising unless the backend supplies native gain.
    pub agc: Option<Arc<dyn AgcProvider>>,
    /// Settings for the built-in gain controller when no explicit provider is supplied.
    pub agc_config: Option<AgcConfig>,
    /// Reduce noise before local detection or continuous recognition.
    pub denoiser: Option<Arc<dyn DenoiserProvider>>,
    /// Optional local speech detector. Without one, streaming STT defines its turns.
    pub vad: Option<Arc<dyn VadProvider>>,
    /// Identify speakers after local speech detection.
    pub diarization: Option<Arc<dyn DiarizationProvider>>,
    /// Optional semantic endpoint following recognition.
    pub turn_detector: Option<Arc<dyn TurnDetector>>,
    /// Silence to wait after an incomplete judgment, in milliseconds.
    pub turn_incomplete_wait_ms: u32,
    /// Overrides applied to the detector before any session starts.
    pub vad_config: Option<VadConfig>,
}

impl Default for AudioPipelineConfig {
    fn default() -> Self {
        Self {
            interruption: None,
            backchannel_detector: None,
            debug_taps: None,
            postprocessors: Vec::new(),
            recorder: None,
            recording_config: None,
            agc: None,
            agc_config: None,
            denoiser: None,
            diarization: None,
            vad: None,
            vad_config: None,
            turn_detector: None,
            turn_incomplete_wait_ms: 1500,
        }
    }
}

impl AudioPipelineConfig {
    pub(crate) fn prepare_gain(&mut self) -> Result<(), crate::ChannelError> {
        if let Some(config) = &self.agc_config {
            if self.agc.is_some() {
                config.validate()?;
            } else {
                self.agc = Some(Arc::new(SimpleAgcProvider::new(
                    SimpleAgcProviderOptions {
                        config: Some(config.clone()),
                    },
                )?));
            }
        }
        Ok(())
    }
}
