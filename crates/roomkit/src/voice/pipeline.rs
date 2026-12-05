//! Stream processing shared by voice channels.
mod sinc;
#[doc(hidden)]
pub use sinc::PcmRateConverter;

mod duplex;
#[doc(hidden)]
pub use duplex::DuplexTurns;
pub(crate) use duplex::{Recognition, TurnObserver, complete};

mod debug_taps;
mod denoiser;
pub(crate) use debug_taps::DebugTapSession;
pub use debug_taps::PipelineDebugTaps;
mod energy;
mod vad;
pub use denoiser::DenoiserProvider;
pub use energy::{EnergyVadProvider, EnergyVadProviderOptions};
use std::sync::Arc;
pub use vad::{VadConfig, VadEvent, VadEventType, VadProvider};

/// Local processing stages on a voice channel’s inbound audio.
#[derive(Clone, Debug, Default)]
pub struct AudioPipelineConfig {
    /// Optional WAV captures at inbound processing boundaries.
    pub debug_taps: Option<PipelineDebugTaps>,
    /// Reduce noise before local detection or continuous recognition.
    pub denoiser: Option<Arc<dyn DenoiserProvider>>,
    /// Optional local speech detector. Without one, streaming STT defines its turns.
    pub vad: Option<Arc<dyn VadProvider>>,
    /// Overrides applied to the detector before any session starts.
    pub vad_config: Option<VadConfig>,
}
