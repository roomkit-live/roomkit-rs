use super::{Arc, ChannelId, Engine, ParticipantId, RoomId, STANDARD, Value, json, lock};
use roomkit::{
    model::Metadata,
    video::{
        VideoBackend, VideoDisconnectCallback, VideoFrame, VideoFuture, VideoOutput,
        VideoReceivedCallback, VideoSession, VideoSessionReadyCallback, VideoSessionState,
    },
};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
};

#[derive(Default)]
pub(super) struct Transport {
    pub(super) input: OnceLock<VideoReceivedCallback>,
    pub(super) end: OnceLock<VideoDisconnectCallback>,
    ready: OnceLock<VideoSessionReadyCallback>,
    pub(super) made: Mutex<BTreeMap<String, Arc<VideoSession>>>,
    sent: Mutex<BTreeMap<String, Vec<String>>>,
    requests: Mutex<BTreeMap<String, usize>>,
}
impl Transport {
    pub(super) fn replacement(
        &self,
        old: &Arc<VideoSession>,
        pid: &ParticipantId,
    ) -> Result<Arc<VideoSession>, String> {
        let new = Arc::new(VideoSession::new(
            old.id.clone(),
            old.room_id.clone(),
            pid.clone(),
            old.channel_id.clone(),
            roomkit::video::VideoSessionOptions::default(),
        ));
        let ready = self.ready.get().ok_or("missing ready handler")?;
        for session in [&new, &new, old] {
            ready(Arc::clone(session));
        }
        lock(&self.made).insert(pid.to_string(), Arc::clone(&new));
        Ok(new)
    }
    pub(super) fn read(&self, result: &mut Value) {
        for (name, s) in lock(&self.made).iter() {
            result["forwarded"][name] =
                json!(lock(&self.sent).get(&s.id).cloned().unwrap_or_default());
            result["keyframe_requests"][name] =
                json!(lock(&self.requests).get(&s.id).copied().unwrap_or_default());
        }
    }
}
impl VideoBackend for Transport {
    fn name(&self) -> &'static str {
        "ScriptedVideoTransport"
    }
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        pid: &'a ParticipantId,
        id: &'a ChannelId,
        metadata: Option<Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async move {
            let mut s = VideoSession::new(
                format!("{id}-{pid}"),
                room.clone(),
                pid.clone(),
                id.clone(),
                roomkit::video::VideoSessionOptions::default(),
            );
            s.metadata = metadata.unwrap_or_default();
            s.state.send_replace(VideoSessionState::Active);
            let session = Arc::new(s);
            lock(&self.made).insert(pid.to_string(), Arc::clone(&session));
            self.ready.get().ok_or("missing ready handler")?(Arc::clone(&session));
            Ok(session)
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VideoSession) -> VideoFuture<'a> {
        session.state.send_replace(VideoSessionState::Ended);
        Box::pin(async { Ok(()) })
    }
    fn send_video<'a>(&'a self, _: &'a VideoSession, _: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async { Err("expected synchronous forwarding".into()) })
    }
    fn send_video_sync(self: Arc<Self>, s: Arc<VideoSession>, frame: VideoFrame) {
        lock(&self.sent)
            .entry(s.id.clone())
            .or_default()
            .push(STANDARD.encode(frame.data));
    }
    fn request_keyframe(&self, s: &VideoSession) {
        *lock(&self.requests).entry(s.id.clone()).or_default() += 1;
    }
    fn on_video_received(&self, c: VideoReceivedCallback) {
        drop(self.input.set(c));
    }
    fn on_session_ready(&self, c: VideoSessionReadyCallback) {
        drop(self.ready.set(c));
    }
    fn on_client_disconnected(&self, c: VideoDisconnectCallback) {
        drop(self.end.set(c));
    }
}
