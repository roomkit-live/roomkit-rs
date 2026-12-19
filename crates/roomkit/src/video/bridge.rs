use super::{VideoBackend, VideoFrame, VideoSession, lock};
use crate::{ChannelError, model::RoomId};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::time::Instant;

/// Per-room forwarding policy.
#[derive(Debug, Clone)]
pub struct VideoBridgeConfig {
    /// Forward admitted frames.
    pub enabled: bool,
    /// Maximum simultaneous video sessions per room.
    pub max_participants: usize,
    /// Relay mode. Only direct forwarding is defined.
    pub forwarding_strategy: VideoForwardingStrategy,
    /// Refresh keyframes on traffic, zero disables periodic requests.
    pub keyframe_interval_s: f64,
    /// Hold deltas per source and destination, zero forwards immediately.
    pub keyframe_wait_s: f64,
}
/// Video forwarding strategy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VideoForwardingStrategy {
    /// Send each frame to every other session.
    #[default]
    Forward,
}
impl Default for VideoBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_participants: 10,
            forwarding_strategy: VideoForwardingStrategy::Forward,
            keyframe_interval_s: 5.,
            keyframe_wait_s: 1.,
        }
    }
}
/// A synchronous decision for all recipients.
pub type BridgeVideoFrameFilter =
    Arc<dyn Fn(&VideoSession, &VideoFrame) -> Option<VideoFrame> + Send + Sync>;
/// Per-recipient frame adaptation.
pub type BridgeVideoFrameProcessor =
    Arc<dyn Fn(&VideoSession, &VideoFrame) -> VideoFrame + Send + Sync>;
type Peer = (Arc<VideoSession>, Arc<dyn VideoBackend>);

struct Member {
    admission: Arc<()>,
    peer: Peer,
    room: RoomId,
    active: bool,
    last_request: Option<Instant>,
    // Missing: no traffic yet. Some(t): waiting since t. None: open.
    sources: HashMap<String, Option<Instant>>,
}
impl Member {
    fn accepts(&mut self, id: &str, frame: &VideoFrame, now: Instant, wait: f64) -> bool {
        if wait <= 0. {
            return true;
        }
        let since = self.sources.entry(id.into()).or_insert(Some(now));
        if frame.keyframe
            || since.is_some_and(|start| now.duration_since(start).as_secs_f64() >= wait)
        {
            if !frame.keyframe && since.is_some() {
                tracing::warn!(source=id, target=%self.peer.0.id, wait, "no video keyframe, forwarding deltas");
            }
            *since = None;
        }
        since.is_none()
    }
}
#[derive(Default)]
struct State {
    members: Vec<Member>,
    seats: crate::voice::seats::Seats,
    filter: Option<BridgeVideoFrameFilter>,
    processor: Option<BridgeVideoFrameProcessor>,
}

/// Room-local fan-out with independent keyframe gates for each peer pair.
pub struct VideoBridge {
    config: VideoBridgeConfig,
    state: Mutex<State>,
}
impl std::fmt::Debug for VideoBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VideoBridge")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}
impl VideoBridge {
    /// Build a bridge, using the standard policy when omitted.
    pub fn new(config: Option<VideoBridgeConfig>) -> Self {
        Self {
            config: config.unwrap_or_default(),
            state: Mutex::default(),
        }
    }
    /// Current policy.
    pub fn config(&self) -> &VideoBridgeConfig {
        &self.config
    }
    /// Set or remove the pre-forward filter.
    pub fn set_frame_filter(&self, r#fn: Option<BridgeVideoFrameFilter>) {
        lock(&self.state).filter = r#fn;
    }
    /// Set or remove the per-recipient processor.
    pub fn set_frame_processor(&self, r#fn: Option<BridgeVideoFrameProcessor>) {
        lock(&self.state).processor = r#fn;
    }
    /// Admit a peer and request a keyframe from every existing source.
    ///
    /// # Errors
    /// The room is at capacity or the transport identifier is already bound.
    pub fn add_session(
        &self,
        session: &Arc<VideoSession>,
        room_id: &RoomId,
        backend: Arc<dyn VideoBackend>,
    ) -> Result<(), ChannelError> {
        self.reserve(Arc::clone(session), room_id, backend)?;
        self.activate(session);
        Ok(())
    }

    pub(super) fn hold(&self, seat: &Arc<crate::voice::seats::Seat>) -> Result<(), ChannelError> {
        let mut state = lock(&self.state);
        let used = state.members.iter().filter(|m| m.room == seat.room).count();
        state.seats.hold(seat, used, self.config.max_participants)
    }
    // Hold a slot while the recorder decides. No traffic may reach a peer
    // before its session is admitted, even from another transport thread.
    pub(super) fn reserve(
        &self,
        session: Arc<VideoSession>,
        room_id: &RoomId,
        backend: Arc<dyn VideoBackend>,
    ) -> Result<(), ChannelError> {
        let mut state = lock(&self.state);
        if state.members.iter().any(|m| m.peer.0.id == session.id) {
            return Err("video session already bridged".into());
        }
        let used = state.members.iter().filter(|m| m.room == *room_id).count();
        state
            .seats
            .check(&session.id, room_id, used, self.config.max_participants)?;
        state.seats.consume(&session.id, room_id);
        state.members.push(Member {
            admission: Arc::new(()),
            active: false,
            peer: (session, backend),
            room: room_id.clone(),
            last_request: None,
            sources: HashMap::new(),
        });
        Ok(())
    }

    pub(super) fn activate(&self, session: &VideoSession) {
        let existing = {
            let mut state = lock(&self.state);
            let Some(member) = state
                .members
                .iter_mut()
                .find(|m| std::ptr::eq(m.peer.0.as_ref(), session))
            else {
                return;
            };
            member.active = true;
            let room = member.room.clone();
            state
                .members
                .iter()
                .filter(|m| m.active && m.room == room && m.peer.0.id != session.id)
                .map(|m| m.peer.clone())
                .collect()
        };
        // Request after admission and outside both locks. A transport may
        // deliver a keyframe synchronously from request_keyframe().
        request(existing);
    }
    /// Forget the peer and all keyframe gates involving it.
    pub fn remove_session(&self, session_id: &str) {
        lock(&self.state).members.retain_mut(|member| {
            member.sources.remove(session_id);
            member.peer.0.id != session_id
        });
    }
    /// Number of active peers.
    pub fn get_participant_count(&self, room_id: &RoomId) -> usize {
        lock(&self.state)
            .members
            .iter()
            .filter(|m| m.active && m.room == *room_id)
            .count()
    }
    /// Snapshot of the room in join order.
    pub fn get_bridged_sessions(&self, room_id: &RoomId) -> Vec<Peer> {
        lock(&self.state)
            .members
            .iter()
            .filter(|m| m.active && m.room == *room_id)
            .map(|m| m.peer.clone())
            .collect()
    }
    /// Relay one source frame.
    pub fn forward(&self, session: &VideoSession, frame: VideoFrame) {
        self.forward_at(session, frame, Instant::now(), None);
    }
    pub(super) fn forward_at(
        &self,
        session: &VideoSession,
        mut frame: VideoFrame,
        now: Instant,
        life: Option<&tokio::sync::watch::Receiver<()>>,
    ) {
        if !self.config.enabled {
            return;
        }
        let filter = lock(&self.state).filter.clone();
        if let Some(filter) = filter {
            let Some(filtered) = filter(session, &frame) else {
                return;
            };
            frame = filtered;
        }
        let mut refresh = vec![];
        let mut targets = vec![];
        let interval = self.config.keyframe_interval_s;
        let processor = {
            let mut state = lock(&self.state);
            if life.is_some_and(|rx| rx.has_changed().is_err()) {
                return;
            }
            let Some(source) = state
                .members
                .iter()
                .find(|m| m.active && std::ptr::eq(m.peer.0.as_ref(), session))
            else {
                return;
            };
            let room = source.room.clone();
            for m in state
                .members
                .iter_mut()
                .filter(|m| m.active && m.room == room)
            {
                if interval > 0.
                    && m.last_request
                        .is_none_or(|last| now.duration_since(last).as_secs_f64() >= interval)
                {
                    m.last_request = Some(now);
                    refresh.push(m.peer.clone());
                }
                if m.peer.0.id != session.id
                    && m.accepts(&session.id, &frame, now, self.config.keyframe_wait_s)
                {
                    targets.push((m.peer.clone(), Arc::downgrade(&m.admission)));
                }
            }
            state.processor.clone()
        };
        request(refresh);
        for ((target, backend), admission) in targets {
            let output = processor
                .as_ref()
                .map_or_else(|| frame.clone(), |p| p(&target, &frame));
            if admission.strong_count() != 0 && life.is_none_or(|rx| rx.has_changed().is_ok()) {
                backend.send_video_sync(target, output);
            }
        }
    }
    /// Release all peer references.
    pub fn close(&self) {
        *lock(&self.state) = State::default();
    }
}
fn request(peers: Vec<Peer>) {
    for (session, backend) in peers {
        backend.request_keyframe(&session);
    }
}
