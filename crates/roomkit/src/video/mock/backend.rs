use crate::{
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    video::{
        VideoBackend, VideoCapability, VideoDisconnectCallback, VideoFrame, VideoFuture,
        VideoOutput, VideoReceivedCallback, VideoSession, VideoSessionOptions,
        VideoSessionReadyCallback, VideoSessionState, lock,
    },
};
use bytes::{Bytes, BytesMut};
use futures_util::TryStreamExt;
use std::sync::{Arc, Mutex};

/// A method and its arguments, in transport call order.
#[derive(Clone, Debug, Default)]
pub struct MockVideoCall {
    /// Transport operation.
    pub method: String,
    /// Supplied arguments, excluding media bytes.
    pub args: Metadata,
}
impl MockVideoCall {
    /// An observation without arguments.
    pub fn new(method: String) -> Self {
        Self {
            method,
            args: Metadata::new(),
        }
    }
}
/// Optional capabilities advertised by a simulated camera.
#[derive(Default, Debug, Clone, Copy)]
pub struct MockVideoBackendOptions {
    /// Supported transport features.
    pub capabilities: VideoCapability,
}
#[derive(Default)]
struct State {
    sessions: Vec<Arc<VideoSession>>,
    sent: Vec<(String, Bytes)>,
    calls: Vec<MockVideoCall>,
}
impl State {
    fn log(&mut self, method: &str, args: serde_json::Value) {
        self.calls.push(MockVideoCall {
            method: method.into(),
            args: if let serde_json::Value::Object(data) = args {
                data
            } else {
                Metadata::new()
            },
        });
    }
    fn send(&mut self, session: &VideoSession, data: Bytes) {
        self.sent.push((session.id.clone(), data));
        self.log("send_video", serde_json::json!({"session_id":session.id}));
    }
}
/// A camera transport that records writes and lets the application inject frames.
#[derive(Default)]
pub struct MockVideoBackend {
    capabilities: VideoCapability,
    state: Mutex<State>,
    frames: Mutex<Vec<VideoReceivedCallback>>,
    ready: Mutex<Vec<VideoSessionReadyCallback>>,
    disconnected: Mutex<Vec<VideoDisconnectCallback>>,
}
impl std::fmt::Debug for MockVideoBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockVideoBackend")
            .field("capabilities", &self.capabilities)
            .finish_non_exhaustive()
    }
}
impl MockVideoBackend {
    /// Advertise the supplied capabilities.
    pub fn new(options: MockVideoBackendOptions) -> Self {
        Self {
            capabilities: options.capabilities,
            ..Default::default()
        }
    }
    /// Read a snapshot of the transport history.
    pub fn calls(&self) -> Vec<MockVideoCall> {
        lock(&self.state).calls.clone()
    }
    /// Read one payload per completed send, with its session ID.
    pub fn sent_video(&self) -> Vec<(String, Bytes)> {
        lock(&self.state).sent.clone()
    }
    /// Deliver a frame to each subscriber, in registration order.
    pub fn simulate_video_received(&self, session: &Arc<VideoSession>, frame: &VideoFrame) {
        let callbacks = lock(&self.frames).clone();
        for callback in callbacks {
            callback(Arc::clone(session), frame.clone());
        }
    }
    /// Notify subscribers that the session is ready.
    pub fn simulate_session_ready(&self, session: &Arc<VideoSession>) {
        let callbacks = lock(&self.ready).clone();
        for callback in callbacks {
            callback(Arc::clone(session));
        }
    }
    /// Signal a peer hangup without forcing a local disconnect.
    pub fn simulate_client_disconnected(&self, session: &Arc<VideoSession>) {
        let callbacks = lock(&self.disconnected).clone();
        for callback in callbacks {
            callback(Arc::clone(session));
        }
    }
}
impl VideoBackend for MockVideoBackend {
    fn name(&self) -> &'static str {
        "MockVideoBackend"
    }
    fn capabilities(&self) -> VideoCapability {
        self.capabilities
    }
    fn connect<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
        channel_id: &'a ChannelId,
        metadata: Option<Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async move {
            let args = serde_json::json!({"room_id":room_id,"participant_id":participant_id,"channel_id":channel_id,"metadata":metadata});
            let session = Arc::new(VideoSession::new(
                uuid::Uuid::new_v4().simple().to_string(),
                room_id.clone(),
                participant_id.clone(),
                channel_id.clone(),
                VideoSessionOptions {
                    state: VideoSessionState::Active,
                    metadata: metadata.unwrap_or_default(),
                    ..Default::default()
                },
            ));
            {
                let mut state = lock(&self.state);
                state.sessions.push(Arc::clone(&session));
                state.log("connect", args);
            }
            self.simulate_session_ready(&session);
            Ok(session)
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VideoSession) -> VideoFuture<'a> {
        Box::pin(async move {
            if let Some(found) = self.get_session(&session.id) {
                found.state.send_replace(VideoSessionState::Ended);
            }
            lock(&self.state).log("disconnect", serde_json::json!({"session_id":session.id}));
            Ok(())
        })
    }
    fn send_video<'a>(&'a self, session: &'a VideoSession, video: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async move {
            let data = match video {
                VideoOutput::Bytes(b) => b,
                VideoOutput::Stream(mut stream) => {
                    let mut bytes = BytesMut::new();
                    while let Some(chunk) = stream.try_next().await? {
                        bytes.extend_from_slice(&chunk.data);
                    }
                    bytes.freeze()
                }
            };
            lock(&self.state).send(session, data);
            Ok(())
        })
    }
    fn send_video_sync(self: Arc<Self>, session: Arc<VideoSession>, frame: VideoFrame) {
        lock(&self.state).send(&session, frame.data);
    }
    fn get_session(&self, session_id: &str) -> Option<Arc<VideoSession>> {
        lock(&self.state)
            .sessions
            .iter()
            .find(|s| s.id == session_id)
            .cloned()
    }
    fn list_sessions(&self, room_id: &RoomId) -> Vec<Arc<VideoSession>> {
        lock(&self.state)
            .sessions
            .iter()
            .filter(|s| &s.room_id == room_id)
            .cloned()
            .collect()
    }
    fn close(&self) -> VideoFuture<'_> {
        Box::pin(async move {
            let mut state = lock(&self.state);
            *state = State::default();
            state.log("close", serde_json::json!({}));
            Ok(())
        })
    }
    fn on_video_received(&self, callback: VideoReceivedCallback) {
        lock(&self.frames).push(callback);
    }
    fn on_session_ready(&self, callback: VideoSessionReadyCallback) {
        lock(&self.ready).push(callback);
    }
    fn on_client_disconnected(&self, callback: VideoDisconnectCallback) {
        lock(&self.disconnected).push(callback);
    }
}
