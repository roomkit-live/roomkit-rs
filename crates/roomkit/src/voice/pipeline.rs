//! Stream processing shared by voice channels.
pub(in crate::voice) mod echo;
mod echo_activity;
mod engine;
pub(in crate::voice) mod metrics;
pub(in crate::voice) mod pcm_stream;
mod resampler;
pub use engine::{AudioPipeline, AudioPipelineOptions, InboundResult, PipelineSession};
mod sinc;
pub use resampler::{
    AudioPipelineContract, ResamplerProvider, SincResamplerProvider, SincResamplerProviderOptions,
};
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
pub(in crate::voice) mod dtmf;
pub use dtmf::{DtmfDetectedEvent, DtmfDetector, DtmfEvent, DtmfRedaction};
mod agc;
pub(in crate::voice) mod capture_stages;
mod simple_agc;
pub use agc::{AgcConfig, AgcProvider};
pub use simple_agc::{SimpleAgcProvider, SimpleAgcProviderOptions};
mod debug_taps;
mod denoised_vad;
mod denoiser;
mod playback;
pub use denoised_vad::{DenoisedVadProvider, DenoisedVadProviderOptions};
pub use playback::{PlaybackDenoiserProvider, PlaybackDenoiserProviderOptions};
mod recorder;
pub use recorder::{
    AudioRecorder, RecordingChannelMode, RecordingConfig, RecordingEncryption, RecordingHandle,
    RecordingMode, RecordingResult, RecordingTrigger,
};
pub(in crate::voice) mod outbound;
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
pub(in crate::voice) mod vad;
pub use denoiser::DenoiserProvider;
pub use energy::{EnergyVadProvider, EnergyVadProviderOptions};
pub(crate) use semantic::SemanticTurns;
use std::sync::Arc;
pub use turn::{TurnContext, TurnDecision, TurnDetector, TurnEntry};
pub use vad::{VadConfig, VadEvent, VadEventType, VadProvider};

/// Processing stages on a voice channel’s incoming and outgoing audio.
#[derive(Clone, Debug)]
pub struct AudioPipelineConfig {
    /// Report per-stream counters and VAD speech segments to this provider.
    pub telemetry: Option<Arc<dyn crate::telemetry::TelemetryProvider>>,
    /// Bound concurrent inbound DSP jobs per voice channel. None or zero
    /// keeps the default scheduling. Standalone frame calls stay synchronous.
    pub inbound_dsp_threads: Option<usize>,
    /// Interruption strategy used when the channel provides no explicit override.
    pub interruption: Option<super::InterruptionConfig>,
    /// Prefer this detector over the one in the interruption config.
    pub backchannel_detector: Option<Arc<dyn BackchannelDetector>>,
    /// Format conversion between the transport and the working PCM format.
    pub contract: Option<AudioPipelineContract>,
    /// Custom converter shared across streams by stream key.
    pub resampler: Option<Arc<dyn ResamplerProvider>>,
    /// Optional WAV captures at inbound processing boundaries.
    pub debug_taps: Option<PipelineDebugTaps>,
    /// Optional bidirectional session recorder, active with `recording_config`.
    pub recorder: Option<Arc<dyn AudioRecorder>>,
    /// Recording parameters for this channel's sessions.
    pub recording_config: Option<RecordingConfig>,
    /// Ordered stages applied to synthesized PCM before playback.
    pub postprocessors: Vec<Arc<dyn AudioPostProcessor>>,
    /// Detect in-band keypad tones on the normalized capture stream.
    pub dtmf: Option<Arc<dyn DtmfDetector>>,
    /// Digit masking used for downstream frame metadata and reports.
    pub dtmf_redaction: Option<DtmfRedaction>,
    /// Cancel acoustic echo unless the transport already cancels it.
    pub aec: Option<Arc<dyn super::AecProvider>>,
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
    pub turn_incomplete_wait_ms: f64,
    /// Overrides applied to the detector before any session starts.
    pub vad_config: Option<VadConfig>,
}

impl Default for AudioPipelineConfig {
    fn default() -> Self {
        Self {
            telemetry: None,
            inbound_dsp_threads: None,
            interruption: None,
            backchannel_detector: None,
            debug_taps: None,
            contract: None,
            resampler: None,
            postprocessors: Vec::new(),
            recorder: None,
            recording_config: None,
            dtmf: None,
            dtmf_redaction: None,
            aec: None,
            agc: None,
            agc_config: None,
            denoiser: None,
            diarization: None,
            vad: None,
            vad_config: None,
            turn_detector: None,
            turn_incomplete_wait_ms: 1500.0,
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
