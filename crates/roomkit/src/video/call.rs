//! The video side of a call shares the owner's voice connection (§12.8.3).
use super::{
    VideoBackend, VideoCapability, VideoDisconnectCallback, VideoFrame, VideoFuture, VideoOutput,
    VideoReceivedCallback, VideoSession, VideoSessionReadyCallback, VideoSessionState, lock,
};
use crate::{
    model::RoomId,
    voice::{VoiceBackend, VoiceSession},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};

/// A voice transport whose calls may also negotiate a video track.
/// Return the same facet for the lifetime of the transport.
pub trait AudioVideoBackend: VoiceBackend {
    /// The video paths of this transport's calls.
    fn video(&self) -> Arc<dyn VideoBackend>;
}

type Hangup = Arc<dyn Fn(&VoiceSession) + Send + Sync>;

#[derive(Default)]
struct State {
    hangup: Option<Hangup>,
    tracks: HashMap<String, Track>,
    received: Option<VideoReceivedCallback>,
    taps: Vec<VideoReceivedCallback>,
    ready: Vec<VideoSessionReadyCallback>,
    ended: Vec<VideoDisconnectCallback>,
}

struct Track {
    session: Arc<VideoSession>,
    call: Weak<VoiceSession>,
}

/// Shared session registry for a transport's video facet. Only the owner
/// originates calls. Keeping a weak owner avoids a transport/facet cycle.
pub struct CallVideoBackend {
    owner: Weak<dyn VoiceBackend>,
    name: OnceLock<String>,
    output: Option<Arc<dyn VideoBackend>>,
    state: Mutex<State>,
}
impl std::fmt::Debug for CallVideoBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallVideoBackend").finish_non_exhaustive()
    }
}
impl CallVideoBackend {
    /// Create the video facet of a voice transport.
    pub fn new(owner: Weak<dyn VoiceBackend>) -> Self {
        Self {
            owner,
            name: OnceLock::new(),
            state: Mutex::default(),
            output: None,
        }
    }

    /// Supply the transport's send and keyframe operations.
    #[must_use]
    pub fn with_output(mut self, output: Arc<dyn VideoBackend>) -> Self {
        self.output = Some(output);
        self
    }

    /// Register negotiated video before reporting readiness. A late callback
    /// for an earlier call must never replace an active session.
    ///
    /// # Errors
    /// Returns an error for a different call identity or a duplicate track.
    pub fn add(
        &self,
        call: &Arc<VoiceSession>,
        session: Arc<VideoSession>,
    ) -> Result<(), crate::ChannelError> {
        if session.id != call.id
            || session.room_id != call.room_id
            || session.channel_id != call.channel_id
            || session.participant_id != call.participant_id
        {
            return Err("video does not belong to this call".into());
        }
        self.retire_ended(&session.id);
        let mut state = lock(&self.state);
        if state.tracks.contains_key(&session.id) {
            return Err("call already has video".into());
        }
        state.tracks.insert(
            session.id.clone(),
            Track {
                session,
                call: Arc::downgrade(call),
            },
        );
        Ok(())
    }
    /// Signal that the transport can deliver video, even before the call joins.
    pub fn ready(&self, session: &Arc<VideoSession>) {
        let callbacks = {
            let state = lock(&self.state);
            if !state.current(session) {
                return;
            }
            state.ready.clone()
        };
        for f in callbacks {
            f(Arc::clone(session));
        }
    }
    /// End only the given call's track. Repeated and obsolete signals are ignored.
    pub fn ended(&self, session: &Arc<VideoSession>) {
        self.end_track(session);
    }
    fn call_for(&self, session: &VideoSession) -> Option<Arc<VoiceSession>> {
        lock(&self.state)
            .tracks
            .get(&session.id)
            .filter(|t| std::ptr::eq(t.session.as_ref(), session))
            .and_then(|t| t.call.upgrade())
    }
    // A transport can end the voice leg without sending a camera callback.
    fn retire_ended(&self, id: &str) {
        let old = lock(&self.state)
            .tracks
            .get(id)
            .filter(|track| {
                track
                    .call
                    .upgrade()
                    .is_none_or(|owner| owner.state() == crate::voice::VoiceSessionState::Ended)
            })
            .map(|track| Arc::clone(&track.session));
        if let Some(old) = old {
            self.end_track(&old);
        }
    }
    fn end_track(&self, session: &VideoSession) {
        let (callbacks, session) = {
            let mut state = lock(&self.state);
            if !state.current(session) {
                return;
            }
            let Some(track) = state.tracks.remove(&session.id) else {
                return;
            };
            session.state.send_replace(VideoSessionState::Ended);
            (state.ended.clone(), track.session)
        };
        for f in callbacks {
            f(Arc::clone(&session));
        }
    }
    /// Submit an inbound frame to the channel and transport taps.
    pub fn deliver(&self, session: &Arc<VideoSession>, frame: &VideoFrame) {
        let (callback, taps) = {
            let state = lock(&self.state);
            if !state.current(session) {
                return;
            }
            (state.received.clone(), state.taps.clone())
        };
        for f in callback.iter().chain(&taps) {
            f(Arc::clone(session), frame.clone());
        }
    }
}
impl dyn VideoBackend {
    fn call_facet(&self) -> Option<&CallVideoBackend> {
        let backend: &dyn std::any::Any = self;
        backend.downcast_ref()
    }

    pub(crate) fn call_for_video(&self, session: &VideoSession) -> Option<Arc<VoiceSession>> {
        self.call_facet()?.call_for(session)
    }

    pub(crate) fn on_call_hangup(&self, callback: Hangup) {
        if let Some(facet) = self.call_facet() {
            lock(&facet.state).hangup = Some(callback);
        }
    }

    /// Resolve a track and check the shared call identity under the same lock.
    #[doc(hidden)]
    pub fn for_call(
        &self,
        call: &VoiceSession,
    ) -> Result<Option<Arc<VideoSession>>, crate::ChannelError> {
        let Some(facet) = self.call_facet() else {
            return Ok(self.get_session(&call.id));
        };
        facet.retire_ended(&call.id);
        let state = lock(&facet.state);
        let Some(track) = state.tracks.get(&call.id) else {
            return Ok(None);
        };
        if !std::ptr::eq(track.call.as_ptr(), call) {
            return Err("video belongs to another voice session".into());
        }
        Ok(Some(Arc::clone(&track.session)))
    }
}
impl State {
    fn current(&self, session: &VideoSession) -> bool {
        self.tracks
            .get(&session.id)
            .is_some_and(|t| std::ptr::eq(t.session.as_ref(), session))
    }
}
impl VideoBackend for CallVideoBackend {
    fn name(&self) -> &str {
        // A cyclic owner cannot be upgraded until its constructor returns.
        self.name.get_or_init(|| {
            self.owner.upgrade().map_or_else(
                || "CallVideoBackend".to_owned(),
                |owner| format!("{} video", owner.name()),
            )
        })
    }
    fn connect<'a>(
        &'a self,
        _: &'a RoomId,
        _: &'a crate::model::ParticipantId,
        _: &'a crate::model::ChannelId,
        _: Option<crate::model::Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "only the voice transport can originate a call",
            )
            .into())
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VideoSession) -> VideoFuture<'a> {
        Box::pin(async move {
            let call = self.call_for(session);
            if let (Some(owner), Some(call)) = (self.owner.upgrade(), call) {
                owner.disconnect(&call).await?;
                // A local hangup need not trigger the remote disconnect callback.
                let hangup = lock(&self.state).hangup.clone();
                if let Some(hangup) = hangup {
                    hangup(&call);
                }
                self.end_track(session);
            }
            Ok(())
        })
    }
    fn send_video<'a>(&'a self, session: &'a VideoSession, video: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async move {
            if !lock(&self.state).current(session) {
                return Err("video call ended".into());
            }
            self.output
                .as_ref()
                .ok_or("call has no video output")?
                .send_video(session, video)
                .await
        })
    }
    fn send_video_sync(self: Arc<Self>, session: Arc<VideoSession>, frame: VideoFrame) {
        if let Some(out) = &self.output
            && lock(&self.state).current(&session)
        {
            Arc::clone(out).send_video_sync(session, frame);
        }
    }
    fn request_keyframe(&self, session: &VideoSession) {
        if let Some(out) = &self.output
            && lock(&self.state).current(session)
        {
            out.request_keyframe(session);
        }
    }
    fn set_video_passthrough(&self, session_id: &str, enabled: bool) {
        if let Some(out) = &self.output {
            out.set_video_passthrough(session_id, enabled);
        }
    }
    fn capabilities(&self) -> VideoCapability {
        self.output
            .as_ref()
            .map_or(VideoCapability::NONE, |o| o.capabilities())
    }
    fn get_session(&self, id: &str) -> Option<Arc<VideoSession>> {
        Some(Arc::clone(&lock(&self.state).tracks.get(id)?.session))
    }
    fn list_sessions(&self, room: &RoomId) -> Vec<Arc<VideoSession>> {
        lock(&self.state)
            .tracks
            .values()
            .filter(|t| &t.session.room_id == room)
            .map(|t| Arc::clone(&t.session))
            .collect()
    }
    fn on_video_received(&self, callback: VideoReceivedCallback) {
        lock(&self.state).received = Some(callback);
    }
    fn add_video_tap(&self, callback: VideoReceivedCallback) {
        lock(&self.state).taps.push(callback);
    }
    fn on_session_ready(&self, callback: VideoSessionReadyCallback) {
        lock(&self.state).ready.push(callback);
    }
    fn on_client_disconnected(&self, callback: VideoDisconnectCallback) {
        lock(&self.state).ended.push(callback);
    }
}
