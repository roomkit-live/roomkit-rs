//! Automatic gain control for inbound audio (RFC §12.3.5).
use crate::{ChannelError, model::Metadata, voice::AudioFrame};

/// Target and adaptation times for a stream-local gain controller.
#[derive(Clone, Debug)]
pub struct AgcConfig {
    /// Target RMS level, in dB relative to full scale.
    pub target_level_dbfs: f64,
    /// Maximum amplification in dB.
    pub max_gain_db: f64,
    /// Time constant for increasing gain, in milliseconds.
    pub attack_ms: f64,
    /// Time constant for decreasing gain, in milliseconds.
    pub release_ms: f64,
    /// Additional settings interpreted by the selected provider.
    pub metadata: Metadata,
}

impl Default for AgcConfig {
    fn default() -> Self {
        Self {
            target_level_dbfs: -3.0,
            max_gain_db: 30.0,
            attack_ms: 10.0,
            release_ms: 100.0,
            metadata: Metadata::new(),
        }
    }
}

impl AgcConfig {
    pub(crate) fn validate(&self) -> Result<(), ChannelError> {
        if !(-100.0..=0.0).contains(&self.target_level_dbfs) {
            return Err("target_level_dbfs must be finite and between -100 and 0".into());
        }
        for (name, value) in [
            ("max_gain_db", self.max_gain_db),
            ("attack_ms", self.attack_ms),
            ("release_ms", self.release_ms),
        ] {
            if !value.is_finite() || value < 0.0 {
                return Err(format!("{name} must be finite and non-negative").into());
            }
        }
        Ok(())
    }
}

/// A gain controller with separate adaptation history for each stream.
pub trait AgcProvider: std::fmt::Debug + Send + Sync {
    /// Provider name recorded on processed frames.
    fn name(&self) -> &str;

    /// Adjust the gain without changing the frame format or duration.
    ///
    /// # Errors
    /// If this stage fails, the channel forwards its input to the next stage.
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError>;

    /// Drop the adaptation history for a single stream.
    fn reset(&self, _stream: &str) {}

    /// Release resources when the owning channel closes.
    fn close(&self) {}
}
