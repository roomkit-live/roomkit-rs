//! Video sessions, transport and frame processing (RFC §12.8).
mod avatar;
pub use avatar::*;
mod backend;
mod call;
pub use call::{AudioVideoBackend, CallVideoBackend};
mod join;
pub use join::VideoJoinOptions;
#[doc(hidden)]
pub use join::{JoinRequest, Session};
mod bridge;
mod channel;
pub use bridge::*;
pub(crate) use channel::{Cameras, PendingVideo, View, ViewSource, publish_vision};
pub use channel::{
    SetupRealtimeVisionOptions, VideoChannel, VideoChannelOptions, setup_realtime_vision,
};
mod events;
pub use events::*;
mod mock;
mod models;
pub use mock::*;
mod overlay;
pub use overlay::*;
mod pipeline;
mod recording;
mod selection;
mod vision;
pub use backend::*;
pub use models::*;
pub use pipeline::*;
pub use recording::*;
pub use selection::{FrameSelection, FrameTrigger};
pub use vision::*;

use crate::{RoomKitError, model::Metadata};
use bytes::Bytes;

/// Format and timing of a video frame.
#[derive(Debug, Clone, PartialEq)]
pub struct VideoFrameOptions {
    /// Codec or raw pixel format.
    pub codec: String,
    /// Width in pixels.
    pub width: u32,
    /// Height in pixels.
    pub height: u32,
    /// Presentation time in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Whether decoding can start at this frame.
    pub keyframe: bool,
    /// Sender's frame counter.
    pub sequence: u64,
    /// Additional frame attributes.
    pub metadata: Metadata,
}
impl Default for VideoFrameOptions {
    fn default() -> Self {
        Self {
            codec: "h264".into(),
            width: 640,
            height: 480,
            timestamp_ms: None,
            keyframe: false,
            sequence: 0,
            metadata: Metadata::new(),
        }
    }
}

/// A compressed video frame or an uncompressed pixel buffer.
#[derive(Debug, Clone, PartialEq)]
pub struct VideoFrame {
    /// Payload in the declared format.
    pub data: Bytes,
    /// Codec or raw pixel format.
    pub codec: String,
    /// Width in pixels.
    pub width: u32,
    /// Height in pixels.
    pub height: u32,
    /// Presentation time in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Whether decoding can start at this frame.
    pub keyframe: bool,
    /// Sender's frame counter.
    pub sequence: u64,
    /// Additional frame attributes.
    pub metadata: Metadata,
}
impl VideoFrame {
    /// Construct a frame after checking its format.
    ///
    /// # Errors
    /// Returns a value error for empty dimensions or an unknown codec.
    pub fn new(data: Bytes, options: VideoFrameOptions) -> Result<Self, RoomKitError> {
        let frame = Self {
            data,
            codec: options.codec,
            width: options.width,
            height: options.height,
            timestamp_ms: options.timestamp_ms,
            keyframe: options.keyframe,
            sequence: options.sequence,
            metadata: options.metadata,
        };
        if frame.width == 0 || frame.height == 0 {
            return Err(RoomKitError::Value(
                "video dimensions must be positive".into(),
            ));
        }
        if !frame.is_raw() && !frame.is_encoded() {
            return Err(RoomKitError::Value("unsupported video codec".into()));
        }
        Ok(frame)
    }
    /// Whether the frame contains encoded video.
    pub fn is_encoded(&self) -> bool {
        encoded(&self.codec)
    }
    /// Whether the frame contains uncompressed pixels.
    pub fn is_raw(&self) -> bool {
        matches!(
            self.codec.as_str(),
            "raw_rgb24" | "raw_bgr24" | "raw_yuv420p" | "raw_nv12"
        )
    }
}
fn encoded(codec: &str) -> bool {
    matches!(codec, "h264" | "vp8" | "vp9" | "av1")
}

fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
