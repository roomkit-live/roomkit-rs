use super::AudioFrame;

/// An acoustic echo canceller. Capture and rendered reference use the same stream key.
pub trait AecProvider: Send + Sync + std::fmt::Debug {
    /// Name reported by this processor.
    fn name(&self) -> &str;
    /// Remove the rendered sound from one captured block.
    fn process(&self, frame: AudioFrame, stream: &str) -> AudioFrame;
    /// Observe the samples actually played on this stream.
    fn feed_reference(&self, frame: &AudioFrame, stream: &str);
    /// Enable or bypass cancellation.
    fn set_active(&self, _active: bool) {}
    /// Whether bypass can be controlled independently for each stream.
    fn supports_stream_activity(&self) -> bool {
        false
    }
    /// Enable or bypass one stream. Global providers inherit the default.
    fn set_stream_active(&self, _stream: &str, active: bool) {
        self.set_active(active);
    }
    /// Forget a finished stream.
    fn reset(&self, _stream: &str) {}
    /// Release all processing state.
    fn close(&self) {}
}
