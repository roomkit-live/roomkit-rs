//! Configurable processing of synthesized audio (RFC §12.3.10).
use crate::{ChannelError, voice::AudioFrame};

/// Transform outgoing PCM before the transport renders it.
/// A processor shared between sessions keeps its state under the stream key.
pub trait AudioPostProcessor: std::fmt::Debug + Send + Sync {
    /// Name reported in diagnostics.
    fn name(&self) -> &str;

    /// Transform the preceding stage's frame.
    ///
    /// # Errors
    /// On failure the next stage receives this stage's input.
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError>;

    /// Reset one stream at its start or end.
    fn reset(&self, _stream: &str) {}

    /// Release resources when the voice channel closes.
    fn close(&self) {}
}
