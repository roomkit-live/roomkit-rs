//! Inbound noise suppression (RFC §12.3).
use crate::{ChannelError, voice::AudioFrame};

/// A denoiser processes PCM in capture order, independently for each stream.
pub trait DenoiserProvider: std::fmt::Debug + Send + Sync {
    /// Provider name used in diagnostics.
    fn name(&self) -> &str;

    /// Return the denoised frame, preserving its sample format and duration.
    ///
    /// # Errors
    /// If the stage fails, the pipeline forwards the original frame.
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError>;

    /// Release the state of one stream.
    fn reset(&self, _stream: &str) {}

    /// Release all provider resources when the channel closes.
    fn close(&self) {}
}
