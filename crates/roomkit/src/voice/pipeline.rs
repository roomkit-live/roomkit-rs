//! Stream processing shared by voice channels.
mod sinc;
#[doc(hidden)]
pub use sinc::PcmRateConverter;

mod duplex;
#[doc(hidden)]
pub use duplex::DuplexTurns;
pub(crate) use duplex::{Recognition, TurnObserver, complete};

mod energy;
mod vad;
pub use energy::{EnergyVadProvider, EnergyVadProviderOptions};
pub use vad::{AudioPipelineConfig, VadConfig, VadEvent, VadEventType, VadProvider};
