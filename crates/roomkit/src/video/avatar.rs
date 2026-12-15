//! Audio-driven video, independent of the transport and encoder (§12.8.8).
mod mock;
use super::{VideoFrame, VideoFuture};
use crate::ChannelError;
pub use mock::{MockAvatarProvider, MockAvatarProviderOptions};
use std::sync::Arc;

/// Dimensions of a generated frame, in pixels.
#[derive(Debug, Clone, Copy)]
pub struct AvatarStartOptions {
    /// Output width.
    pub width: u32,
    /// Output height.
    pub height: u32,
}
impl Default for AvatarStartOptions {
    fn default() -> Self {
        Self {
            width: 512,
            height: 512,
        }
    }
}

/// Format of the PCM supplied to an avatar.
#[derive(Debug, Clone, Copy)]
pub struct FeedAudioOptions {
    /// Sample rate in Hz.
    pub sample_rate: u32,
}
impl Default for FeedAudioOptions {
    fn default() -> Self {
        Self { sample_rate: 16000 }
    }
}

/// Generate lip-synced frames from a reference image and the call's speech.
/// The application starts the avatar before joining. The channel closes it.
pub trait AvatarProvider: Send + Sync {
    /// Provider name for diagnostics.
    fn name(&self) -> &str;
    /// Output frames per second.
    fn fps(&self) -> u32;
    /// Whether the reference face is ready.
    fn is_started(&self) -> bool {
        false
    }
    /// Whether frames arrive through the registered callback.
    fn is_async(&self) -> bool {
        false
    }
    /// Load the reference portrait or open the provider session.
    fn start<'a>(
        &'a self,
        reference_image: &'a [u8],
        options: AvatarStartOptions,
    ) -> VideoFuture<'a>;
    /// Feed PCM16. Asynchronous providers return an empty list.
    ///
    /// # Errors
    /// Returns an error when the provider cannot process this block.
    fn feed_audio(
        &self,
        pcm_data: &[u8],
        options: FeedAudioOptions,
    ) -> Result<Vec<VideoFrame>, ChannelError>;
    /// Register asynchronous delivery of generated frames.
    fn on_video(&self, _callback: Arc<dyn Fn(VideoFrame) + Send + Sync>) {}
    /// Signal the end of speech to an asynchronous provider.
    fn end_turn(&self) {}
    /// An optional image for a quiet call.
    fn get_idle_frame(&self) -> Option<VideoFrame> {
        None
    }
    /// Drain remaining frames.
    ///
    /// # Errors
    /// Returns the provider's drain error.
    fn flush(&self) -> Result<Vec<VideoFrame>, ChannelError> {
        Ok(Vec::new())
    }
    /// Stop generating frames.
    fn stop(&self) -> VideoFuture<'_>;
    /// Release the provider.
    fn close(&self) -> VideoFuture<'_> {
        self.stop()
    }
}
