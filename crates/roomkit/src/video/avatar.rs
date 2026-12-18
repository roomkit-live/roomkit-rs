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

use super::{VideoFrameOptions, lock};
use bytes::Bytes;
use std::sync::{Mutex, Weak};

// A callback carries no session. Key the reservation by the actual provider
// allocation, even across channels. Weak references leave the provider free
// to drop and prevent a later allocation reusing its address while claimed.
#[doc(hidden)]
pub fn reserve_async_avatar(provider: &Arc<dyn AvatarProvider>) -> bool {
    static OWNERS: Mutex<Vec<Weak<dyn AvatarProvider>>> = Mutex::new(Vec::new());
    let mut owners = lock(&OWNERS);
    owners.retain(|w| w.strong_count() != 0);
    let key = Arc::downgrade(provider);
    if owners.iter().any(|w| Weak::ptr_eq(w, &key)) {
        return false;
    }
    owners.push(key);
    true
}

#[doc(hidden)]
pub fn encoded_avatar_frame(
    frame: &VideoFrame,
    mut units: Vec<Bytes>,
    sequence: u32,
    fps: u32,
) -> Result<VideoFrame, ChannelError> {
    let keyframe = units
        .iter()
        .any(|nal| nal.first().is_some_and(|first| first & 0x1f == 5));
    let data = if units.len() == 1 {
        units.pop().unwrap_or_default()
    } else {
        let mut data = Vec::new();
        for unit in units {
            data.extend_from_slice(&[0, 0, 0, 1]);
            data.extend_from_slice(&unit);
        }
        Bytes::from(data)
    };
    Ok(VideoFrame::new(
        data,
        VideoFrameOptions {
            width: frame.width,
            height: frame.height,
            keyframe,
            sequence: u64::from(sequence),
            timestamp_ms: Some(f64::from(sequence) * 1000.0 / f64::from(fps.max(1))),
            ..Default::default()
        },
    )?)
}
