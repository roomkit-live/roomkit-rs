use crate::{
    RoomKitError,
    model::{ChannelId, Metadata, ParticipantId, RoomId, Timestamp},
};
use bytes::Bytes;
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde::{Deserialize, Serialize};

/// State reported by a video transport.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoSessionState {
    /// Waiting for the transport.
    #[default]
    Connecting,
    /// The video path is ready.
    Active,
    /// Frames are temporarily suspended.
    Paused,
    /// The connection is gone.
    Ended,
}

/// Initial values for a transport session.
#[derive(Debug, Default, Clone)]
pub struct VideoSessionOptions {
    /// Transport state at creation.
    pub state: VideoSessionState,
    /// Upstream identifier.
    pub provider_session_id: Option<String>,
    /// UTC creation time. Omit to read the clock.
    pub created_at: Option<Timestamp>,
    /// Application attributes.
    pub metadata: Metadata,
}
/// One transport connection. Share the same session with all callbacks.
#[derive(Debug)]
pub struct VideoSession {
    /// Unique while the transport is live.
    pub id: String,
    /// Transport room when the connection opened. The admitted room can differ.
    pub room_id: RoomId,
    /// Source participant.
    pub participant_id: ParticipantId,
    /// Transport channel. A call track keeps its voice channel ID.
    pub channel_id: ChannelId,
    /// Current state, updated by the backend.
    pub state: tokio::sync::watch::Sender<VideoSessionState>,
    /// Optional upstream identifier.
    pub provider_session_id: Option<String>,
    /// Creation time in UTC.
    pub created_at: Timestamp,
    /// Application attributes.
    pub metadata: Metadata,
}
impl VideoSession {
    /// Create a connecting session at the current UTC time.
    pub fn new(
        id: String,
        room_id: RoomId,
        participant_id: ParticipantId,
        channel_id: ChannelId,
        options: VideoSessionOptions,
    ) -> Self {
        Self {
            id,
            room_id,
            participant_id,
            channel_id,
            state: tokio::sync::watch::Sender::new(options.state),
            provider_session_id: options.provider_session_id,
            created_at: options
                .created_at
                .unwrap_or_else(|| SystemEnvironment.now()),
            metadata: options.metadata,
        }
    }
}

/// Optional features of a transport.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VideoCapability(u8);
impl VideoCapability {
    /// Baseline transport.
    pub const NONE: Self = Self(0);
    /// Concurrent renditions.
    pub const SIMULCAST: Self = Self(1);
    /// Scalable video coding.
    pub const SVC: Self = Self(2);
    /// Screen capture.
    pub const SCREEN_SHARE: Self = Self(4);
    /// Backend recording.
    pub const RECORDING: Self = Self(8);
    /// Network capacity feedback.
    pub const BANDWIDTH_ESTIMATION: Self = Self(16);
}
impl std::ops::BitOr for VideoCapability {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}
impl std::ops::BitAnd for VideoCapability {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

/// One encoded chunk sent by a streaming producer.
#[derive(Debug, Clone, PartialEq)]
pub struct VideoChunk {
    /// Compressed payload.
    pub data: Bytes,
    /// Encoded format.
    pub codec: String,
    /// Pixel width.
    pub width: u32,
    /// Pixel height.
    pub height: u32,
    /// Presentation time in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Whether decoding can begin here.
    pub keyframe: bool,
    /// Last chunk of the stream.
    pub is_final: bool,
}
impl VideoChunk {
    /// Build a chunk from encoded video.
    ///
    /// # Errors
    /// Raw pixels are not an outbound codec.
    pub fn new(data: Bytes, options: VideoChunkOptions) -> Result<Self, RoomKitError> {
        if !super::encoded(&options.codec) {
            return Err(RoomKitError::Value(
                "unsupported outbound video codec".into(),
            ));
        }
        Ok(Self {
            data,
            codec: options.codec,
            width: options.width,
            height: options.height,
            timestamp_ms: options.timestamp_ms,
            keyframe: options.keyframe,
            is_final: options.is_final,
        })
    }
}
/// Outbound format and timing. Defaults to 640 × 480 H.264.
#[derive(Debug, Clone, PartialEq)]
pub struct VideoChunkOptions {
    /// Encoded format.
    pub codec: String,
    /// Pixel width.
    pub width: u32,
    /// Pixel height.
    pub height: u32,
    /// Presentation time in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Whether decoding can begin here.
    pub keyframe: bool,
    /// Last chunk of the stream.
    pub is_final: bool,
}
impl Default for VideoChunkOptions {
    fn default() -> Self {
        Self {
            codec: "h264".into(),
            width: 640,
            height: 480,
            timestamp_ms: None,
            keyframe: false,
            is_final: false,
        }
    }
}
