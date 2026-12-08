//! Shared raw audio capture, independent of the voice-session lifetime (RFC §12.12).
mod buffer;
mod mock;
mod wake;

use super::{AudioFrame, AudioFrameOptions};
use crate::ChannelError;
pub use buffer::{CaptureBuffer, CaptureSubscription};
pub use mock::MockCaptureSource;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub use wake::{
    WakeWord, WakeWordDetection, WakeWordDetector, WakeWordListener, WakeWordListenerOptions,
};

/// Application callback on the capture or replay thread. Enqueue work and return promptly.
pub type CaptureFrameCallback = Arc<dyn Fn(&AudioFrame) + Send + Sync>;

/// Position of the next captured frame. Only the issuing source can replay this mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureMark {
    sequence: u64,
    source_id: [u8; 16],
}

/// Optional replay position and diagnostic label for a subscription.
#[derive(Default, Clone, Debug)]
pub struct CaptureSubscribeOptions {
    /// Deliver retained audio starting at this position.
    pub since: Option<CaptureMark>,
    /// Diagnostic label for slow callbacks or failures.
    pub name: Option<String>,
}
/// Initial byte value for generated mock blocks.
#[derive(Default, Clone, Copy, Debug)]
pub struct FeedBlocksOptions {
    /// The following blocks increment this byte, wrapping at 255.
    pub fill: u8,
}

/// PCM format and limits on retained audio.
#[derive(Clone, Debug)]
pub struct CaptureOptions {
    /// Samples per second.
    pub sample_rate: u32,
    /// Interleaved channel count.
    pub channels: u16,
    /// Bytes per sample.
    pub sample_width: u16,
    /// Nominal capture block duration in milliseconds.
    pub block_duration_ms: u32,
    /// Duration of raw PCM to retain.
    pub backlog_seconds: f64,
    /// Additional limit on retained PCM bytes.
    pub max_backlog_bytes: Option<usize>,
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            sample_rate: 16000,
            channels: 1,
            sample_width: 2,
            block_duration_ms: 20,
            backlog_seconds: 10.0,
            max_backlog_bytes: None,
        }
    }
}
impl CaptureOptions {
    fn frame_options(&self) -> AudioFrameOptions {
        AudioFrameOptions {
            sample_rate: self.sample_rate,
            channels: self.channels,
            sample_width: self.sample_width,
            ..Default::default()
        }
    }
}

/// Independent device ownership. The application starts and stops a source explicitly.
pub trait AudioCaptureSource: Send + Sync {
    /// Shared backlog and subscriptions for this source.
    fn buffer(&self) -> &CaptureBuffer;
    /// Acquire the device once.
    ///
    /// # Errors
    /// Returns a device error if capture cannot start.
    fn start(&self) -> Result<(), ChannelError>;
    /// Release the device. Existing subscriptions survive a restart.
    fn stop(&self);
    /// Stop capture and release the backlog and all subscribers.
    fn close(&self) {
        self.stop();
        self.buffer().clear();
    }
    /// Capture sample rate in Hz.
    fn sample_rate(&self) -> u32 {
        self.buffer().options().sample_rate
    }
    /// Number of interleaved channels.
    fn channels(&self) -> u16 {
        self.buffer().options().channels
    }
    /// Bytes per PCM sample.
    fn sample_width(&self) -> u16 {
        self.buffer().options().sample_width
    }
    /// Nominal block duration in milliseconds.
    fn block_duration_ms(&self) -> u32 {
        self.buffer().options().block_duration_ms
    }
    /// How much audio this source retains for replay, at most.
    fn backlog_seconds(&self) -> f64 {
        self.buffer().options().backlog_seconds
    }
    /// Device input latency when available.
    fn input_latency_ms(&self) -> Option<f64> {
        None
    }
    /// Name the next frame to be captured.
    fn mark(&self) -> CaptureMark {
        self.buffer().mark()
    }
    /// Subscribe to raw frames. With a mark, replay occurs before returning.
    ///
    /// # Errors
    /// A mark issued by a different source is rejected.
    fn subscribe(
        &self,
        callback: CaptureFrameCallback,
        options: CaptureSubscribeOptions,
    ) -> Result<CaptureSubscription, ChannelError> {
        self.buffer().subscribe(callback, options)
    }
}

#[cfg(test)]
mod tests;
