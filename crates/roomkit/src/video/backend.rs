use super::{VideoCapability, VideoChunk, VideoFrame, VideoSession};
use crate::{
    ChannelError,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
};
use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream};
use std::{any::Any, sync::Arc};

/// Fallible operation on a video backend or a vision provider.
pub type VideoFuture<'a, T = ()> = BoxFuture<'a, Result<T, ChannelError>>;
/// One frame from a transport. The session is the same object returned by connect.
pub type VideoReceivedCallback = Arc<dyn Fn(Arc<VideoSession>, VideoFrame) + Send + Sync>;
/// Transport established.
pub type VideoSessionReadyCallback = Arc<dyn Fn(Arc<VideoSession>) + Send + Sync>;
/// Peer closed the connection.
pub type VideoDisconnectCallback = Arc<dyn Fn(Arc<VideoSession>) + Send + Sync>;

/// Either a complete payload or a stream of encoded chunks.
pub enum VideoOutput {
    /// Bytes in the negotiated format.
    Bytes(Bytes),
    /// Asynchronous producer.
    Stream(BoxStream<'static, Result<VideoChunk, ChannelError>>),
}
impl std::fmt::Debug for VideoOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bytes(b) => write!(f, "Bytes({})", b.len()),
            Self::Stream(_) => f.write_str("Stream"),
        }
    }
}

/// The video side of a transport (RFC §12.8.3).
pub trait VideoBackend: Send + Sync + 'static {
    /// Transport name for diagnostics.
    fn name(&self) -> &str;
    /// Originate a session. Push-only transports can leave this unsupported.
    fn connect<'a>(
        &'a self,
        _room_id: &'a RoomId,
        _participant_id: &'a ParticipantId,
        _channel_id: &'a ChannelId,
        _metadata: Option<Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async { Err("video backend does not implement connect".into()) })
    }
    /// Release the connection.
    fn disconnect<'a>(&'a self, session: &'a VideoSession) -> VideoFuture<'a>;
    /// Send video on a live session.
    fn send_video<'a>(&'a self, session: &'a VideoSession, video: VideoOutput) -> VideoFuture<'a>;
    /// Fast path for relaying frames. Override on transports with a synchronous writer.
    fn send_video_sync(self: Arc<Self>, session: Arc<VideoSession>, frame: VideoFrame) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(error) = self
                    .send_video(&session, VideoOutput::Bytes(frame.data))
                    .await
                {
                    tracing::warn!(%error,"video relay failed");
                }
            });
        } else {
            tracing::warn!("no executor for video relay");
        }
    }
    /// Ask the sender for an independently decodable frame.
    fn request_keyframe(&self, _session: &VideoSession) {}
    /// Pass encoded frames through without decoding.
    fn set_video_passthrough(&self, _session_id: &str, _enabled: bool) {}
    /// Find a transport session.
    fn get_session(&self, _session_id: &str) -> Option<Arc<VideoSession>> {
        None
    }
    /// Video-specific lookup on a combined transport.
    fn get_video_session(&self, session_id: &str) -> Option<Arc<VideoSession>> {
        self.get_session(session_id)
    }
    /// List live sessions in a room.
    fn list_sessions(&self, _room_id: &RoomId) -> Vec<Arc<VideoSession>> {
        Vec::new()
    }
    /// Release all transport resources.
    fn close(&self) -> VideoFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Optional transport features.
    fn capabilities(&self) -> VideoCapability {
        VideoCapability::NONE
    }
    /// Install the channel's inbound handler.
    fn on_video_received(&self, _callback: VideoReceivedCallback) {}
    /// Subscribe to frames without replacing the channel.
    fn add_video_tap(&self, _callback: VideoReceivedCallback) {}
    /// Install the readiness handler.
    fn on_session_ready(&self, _callback: VideoSessionReadyCallback) {}
    /// Install the remote disconnect handler.
    fn on_client_disconnected(&self, _callback: VideoDisconnectCallback) {}
    /// Accept an incoming transport connection.
    fn accept<'a>(
        &'a self,
        _session: &'a Arc<VideoSession>,
        _connection: Box<dyn Any + Send>,
    ) -> VideoFuture<'a> {
        Box::pin(async { Err("video backend does not implement accept".into()) })
    }
    /// Install or clear a protocol trace sink.
    fn set_trace_emitter(&self, _emitter: Option<Arc<dyn Fn(Metadata) + Send + Sync>>) {}
}
