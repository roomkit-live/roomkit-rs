//! A conference has one decoder context and one bounded analysis queue per publication.
use super::{ConferenceChannel, ConferenceChannelOptions, ConferenceTrack, TrackKind};
use crate::{
    ConversationStore, RoomKitError,
    model::{ChannelType, RoomId},
    video::{
        VideoFrame, VideoPipeline, VideoSession, VideoSessionOptions, VideoSessionState, View,
        ViewSource, VisionEvent, VisionProvider, publish_vision,
    },
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};
use tokio::{
    sync::{Semaphore, oneshot, watch},
    time::Instant,
};

pub(super) struct Vision {
    pub provider: Option<Arc<dyn VisionProvider>>,
    pub pipeline: Arc<VideoPipeline>,
    pub kinds: Vec<TrackKind>,
    pub users: watch::Sender<()>,
    pub stages: watch::Sender<()>,
}

impl Vision {
    pub(super) fn new(options: &mut ConferenceChannelOptions) -> Result<Self, RoomKitError> {
        let mut config = options.video_pipeline.take().unwrap_or_default();
        let kinds = options
            .vision_kinds
            .take()
            .unwrap_or_else(|| vec![TrackKind::Video, TrackKind::ScreenShare]);
        if kinds.is_empty() || kinds.contains(&TrackKind::Audio) {
            return Err(RoomKitError::Value(
                "vision_kinds must select video or screen_share".into(),
            ));
        }
        if !options.vision_interval_ms.is_finite() || options.vision_interval_ms < 0. {
            return Err(RoomKitError::Value("invalid vision_interval_ms".into()));
        }
        if !(1..=Semaphore::MAX_PERMITS).contains(&options.max_concurrent_analyses) {
            return Err(RoomKitError::Value(
                "invalid max_concurrent_analyses".into(),
            ));
        }
        if let (Some(a), Some(b)) = (&options.vision, &config.vision)
            && !Arc::ptr_eq(a, b)
        {
            return Err(RoomKitError::Value(
                "choose one conference vision provider".into(),
            ));
        }
        let provider = options.vision.take().or(config.vision.take());
        if options.e2ee && provider.is_some() {
            return Err(RoomKitError::Value(
                "vision requires unencrypted video".into(),
            ));
        }
        Ok(Self {
            provider,
            pipeline: Arc::new(VideoPipeline::new(config)),
            kinds,
            users: watch::Sender::new(()),
            stages: watch::Sender::new(()),
        })
    }
}

#[derive(Default)]
pub(super) struct VideoTracks {
    pub observations: super::observations::Observations,
    lanes: BTreeMap<String, Lane>,
    slots: Option<Arc<Semaphore>>,
    view: Option<View>,
}

struct Lane {
    session: Arc<VideoSession>,
    feed: watch::Sender<Option<VideoFrame>>,
    active: watch::Receiver<()>,
    // Dropping the sender cancels a queued or in-flight analysis.
    _stop: oneshot::Sender<()>,
}

impl VideoTracks {
    pub(super) fn active(&self) -> bool {
        !self.lanes.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.observations.revoke();
        self.lanes.clear();
        self.view = None;
    }

    fn forget(&mut self, id: &str) {
        if self.view.as_ref().is_some_and(|v| v.belongs_to(id)) {
            self.view = None;
        }
    }

    pub(super) fn remove(&mut self, id: &str) {
        if let Some(lane) = self.lanes.remove(id) {
            self.forget(&lane.session.id);
        }
    }

    pub(super) fn start<S: ConversationStore>(
        &mut self,
        ch: &ConferenceChannel<S>,
        track: &ConferenceTrack,
        vision: &Vision,
    ) {
        if track.muted || self.lanes.contains_key(&track.id) {
            return;
        }
        let slots = self
            .slots
            .get_or_insert_with(|| Arc::new(Semaphore::new(ch.0.options.max_concurrent_analyses)));
        let session = Arc::new(VideoSession::new(
            uuid::Uuid::new_v4().simple().to_string(),
            track.room_id.clone(),
            track.participant_id.clone(),
            ch.0.id.clone(),
            VideoSessionOptions {
                state: VideoSessionState::Active,
                provider_session_id: Some(track.id.clone()),
                ..Default::default()
            },
        ));
        let (feed, frames) = watch::channel(None);
        let (stop, cancel) = oneshot::channel();
        let worker = Worker {
            track: track.clone(),
            session: Arc::clone(&session),
            slots: Arc::clone(slots),
            pipeline: Arc::clone(&vision.pipeline),
        };
        let weak = Arc::downgrade(&ch.0);
        let (drain, active) = watch::channel(());
        let stages = vision.stages.subscribe();
        tokio::spawn(async move {
            worker.run(weak, frames, cancel).await;
            worker.session.state.send_replace(VideoSessionState::Ended);
            // A synchronous decoder can still be using the session on another thread.
            drain.closed().await;
            worker.pipeline.reset(&worker.session.id);
            drop(stages);
        });
        self.lanes.insert(
            track.id.clone(),
            Lane {
                session,
                feed,
                active,
                _stop: stop,
            },
        );
    }
}

struct Worker {
    track: ConferenceTrack,
    session: Arc<VideoSession>,
    slots: Arc<Semaphore>,
    pipeline: Arc<VideoPipeline>,
}

impl Worker {
    fn current<'a>(&self, state: &'a mut super::State) -> Option<&'a mut VideoTracks> {
        let room = state
            .rooms
            .get_mut(&self.track.room_id)
            .filter(|a| a.collecting)?;
        let video = &mut room.meeting.video;
        Arc::ptr_eq(&video.lanes.get(&self.track.id)?.session, &self.session).then_some(video)
    }

    async fn run<S: ConversationStore>(
        &self,
        weak: Weak<super::Inner<S>>,
        mut frames: watch::Receiver<Option<VideoFrame>>,
        mut cancel: oneshot::Receiver<()>,
    ) {
        let epoch = Instant::now();
        let mut last = None;
        while frames.changed().await.is_ok() {
            let permit = tokio::select! {
                biased;
                _ = &mut cancel => return,
                result = self.slots.acquire() => {
                    let Ok(permit) = result else {return};
                    permit
                }
            };
            let Some(ch) = weak.upgrade().map(ConferenceChannel) else {
                return;
            };
            let Some(frame) = frames.borrow_and_update().clone() else {
                continue;
            };
            let now = frame
                .timestamp_ms
                .unwrap_or_else(|| epoch.elapsed().as_secs_f64() * 1000.);
            let interval = ch.0.options.vision_interval_ms;
            if interval > 0. && last.is_some_and(|t| now - t < interval) {
                continue;
            }
            let event = tokio::select! {
                biased;
                _ = &mut cancel => return,
                result = self.analyze(&ch, &frame, epoch, &mut last) => result,
            };
            drop(permit);
            // Once moderation starts it can finish even if it mutes its
            // own track. publish checks the lane again before sharing a view.
            if let Some(event) = event {
                self.publish(&ch, event).await;
            }
        }
    }

    async fn analyze<S: ConversationStore>(
        &self,
        ch: &ConferenceChannel<S>,
        frame: &VideoFrame,
        epoch: Instant,
        last: &mut Option<f64>,
    ) -> Option<VisionEvent> {
        let (provider, lease) = {
            let mut state = ch.state();
            self.current(&mut state)?;
            let video = &state.media.video;
            let provider = video.provider.clone()?;
            (provider, video.users.subscribe())
        };
        let start = Instant::now();
        let result = provider.analyze_frame(frame, None, None).await;
        drop(lease);
        *last = Some(
            frame
                .timestamp_ms
                .unwrap_or_else(|| epoch.elapsed().as_secs_f64() * 1000.),
        );
        let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let Ok(result) = result else {
            tracing::warn!("conference vision analysis failed");
            return None;
        };
        self.current(&mut ch.state())?;
        self.pipeline
            .update_filter_context(&self.session.id, &result);
        if result.description.is_empty() {
            if let Some(video) = self.current(&mut ch.state()) {
                video.forget(&self.session.id);
            }
            return None;
        }
        Some(VisionEvent {
            session: Arc::clone(&self.session),
            participant_id: Some(self.track.participant_id.clone()),
            track_id: Some(self.track.id.clone()),
            elapsed_ms,
            description: result.description,
            labels: result.labels,
            confidence: result.confidence,
            text: result.text,
            faces: result.faces,
        })
    }

    async fn publish<S: ConversationStore>(&self, ch: &ConferenceChannel<S>, event: VisionEvent) {
        let Some((unit, _work)) = ch.vision_activity(&self.track, &self.session) else {
            return;
        };
        crate::tasks::Marks::current()
            .with(unit)
            .scoped(self.report(ch, event))
            .await;
    }

    async fn report<S: ConversationStore>(&self, ch: &ConferenceChannel<S>, event: VisionEvent) {
        let Ok(kit) = ch.kit() else { return };
        let wiring = kit.inner.wiring();
        let room = &self.track.room_id;
        let hooks = wiring.channel_hooks(room, &ch.0.id, &ChannelType::CONFERENCE);
        let elapsed = event.elapsed_ms;
        let Ok(result) = hooks.run_if_reachable(event).await else {
            return;
        };
        if result.blocked.is_some() || self.current(&mut ch.state()).is_none() {
            return;
        }
        let mut accepted = result.payload;
        accepted.session = Arc::clone(&self.session);
        accepted.participant_id = Some(self.track.participant_id.clone());
        accepted.track_id = Some(self.track.id.clone());
        accepted.elapsed_ms = elapsed;
        publish_vision(&wiring, room, &ch.0.id, &accepted).await;
        let kind = if self.track.kind == TrackKind::Video {
            "Camera"
        } else {
            "Screen share"
        };
        let origin = format!("{kind} of {}", self.track.participant_id);
        if let Some(video) = self.current(&mut ch.state()) {
            video.view = Some(View::attributed(&accepted, &origin));
        }
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn mute_video(&self, track: &ConferenceTrack, muted: bool) {
        let mut state = self.state();
        let state = &mut *state;
        let Some(a) = state.rooms.get_mut(&track.room_id) else {
            return;
        };
        a.meeting.video.observations.mute(track, muted);
        let Some(t) = a.meeting.tracks.get_mut(&track.id) else {
            return;
        };
        if t.participant_id != track.participant_id || t.kind != track.kind {
            return;
        }
        t.muted = muted;
        if muted {
            a.meeting.video.remove(&track.id);
        } else if a.collecting && state.media.consumes(t.kind) {
            a.meeting.video.start(self, t, &state.media.video);
        }
    }

    pub(super) fn restart_video(&self, room: &RoomId) {
        let mut state = self.state();
        let state = &mut *state;
        let Some(a) = state.rooms.get_mut(room).filter(|a| a.collecting) else {
            return;
        };
        for track in a.meeting.tracks.values() {
            if track.kind != TrackKind::Audio && state.media.consumes(track.kind) {
                a.meeting.video.start(self, track, &state.media.video);
            }
        }
    }

    // Work already inside a hook belongs to the meeting until it returns.
    // A queued hook must still belong to this exact publication when it starts.
    fn vision_activity(
        &self,
        track: &ConferenceTrack,
        session: &Arc<VideoSession>,
    ) -> Option<(crate::tasks::Unit, watch::Receiver<()>)> {
        let state = self.state();
        let a = state.rooms.get(&track.room_id).filter(|a| a.collecting)?;
        let lane = a.meeting.video.lanes.get(&track.id)?;
        Arc::ptr_eq(&lane.session, session).then(|| (a.unit, a.work.subscribe()))
    }

    pub(super) fn video(&self, track: &ConferenceTrack, frame: VideoFrame) {
        let (session, feed, pipeline, _active) = {
            let state = self.state();
            let Some(a) = state.rooms.get(&track.room_id).filter(|a| a.collecting) else {
                return;
            };
            let Some(current) = a.meeting.tracks.get(&track.id) else {
                return;
            };
            if track.muted
                || current.kind != track.kind
                || current.participant_id != track.participant_id
            {
                return;
            }
            let Some(lane) = a.meeting.video.lanes.get(&track.id) else {
                return;
            };
            (
                Arc::clone(&lane.session),
                lane.feed.clone(),
                Arc::clone(&state.media.video.pipeline),
                lane.active.clone(),
            )
        };
        let processed = pipeline.process_inbound(&session.id, frame);
        for event in pipeline.drain_events(&session.id) {
            if let Some(mut data) = event.data
                && let Ok(kit) = self.kit()
            {
                let channel = self.clone();
                let track = track.clone();
                let session = Arc::clone(&session);
                self.background(async move {
                    let Some((unit, _work)) = channel.vision_activity(&track, &session) else {
                        return;
                    };
                    data.session = Some(session);
                    let hooks = kit.inner.wiring().channel_hooks(
                        &track.room_id,
                        &channel.0.id,
                        &ChannelType::CONFERENCE,
                    );
                    crate::tasks::Marks::current()
                        .with(unit)
                        .scoped(hooks.observe_and_wait(&data))
                        .await;
                });
            }
        }
        if let Some(frame) = processed
            && !frame.is_encoded()
        {
            feed.send_replace(Some(frame));
        }
    }

    pub(crate) fn view_source(&self) -> Weak<dyn ViewSource> {
        Arc::<super::Inner<S>>::downgrade(&self.0)
    }
}

impl<S: ConversationStore> ViewSource for super::Inner<S> {
    fn latest(&self, room: &RoomId) -> Option<(u64, Arc<str>)> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .rooms
            .get(room)
            .filter(|a| a.collecting)?
            .meeting
            .video
            .view
            .as_ref()
            .map(View::snapshot)
    }
}
