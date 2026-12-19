use super::{Arc, Bound, ChannelTurnHooks, VideoChannel, VideoSession, lock, watch};
use crate::{
    turns::{EmitOptions, TurnWiring},
    video::{BridgeVideoEvent, VideoFrame, VisionEvent},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde_json::json;
use tokio::time::Instant;

impl Bound {
    fn sample(&mut self, frame: &VideoFrame, now: f64, interval: u32) -> bool {
        let ts = frame.timestamp_ms.unwrap_or(now);
        if self
            .last_ms
            .is_some_and(|last| ts - last < f64::from(interval))
        {
            return false;
        }
        self.last_ms = Some(ts);
        true
    }
}
impl VideoChannel {
    fn milliseconds(&self) -> f64 {
        let now = self.now();
        now.duration_since(*self.0.epoch.get_or_init(|| now))
            .as_secs_f64()
            * 1000.
    }
    pub(super) fn receive(&self, session: Arc<VideoSession>, frame: VideoFrame) {
        let (stream, life, source) = {
            let state = lock(&self.0.state);
            let Some(bound) = state
                .sessions
                .get(&session.id)
                .filter(|b| b.attached && Arc::ptr_eq(&session, &b.session))
            else {
                return;
            };
            (
                Arc::clone(&bound.stream),
                bound.lifetime.subscribe(),
                Arc::clone(&bound.source),
            )
        };
        if !self.0.pipeline.ready(&session.id, &stream) {
            return;
        }
        let (frame, events) = {
            let mut ctx = lock(&stream);
            if life.has_changed().is_err() {
                return;
            }
            let Some(processed) = self.0.pipeline.process_stream(&session.id, frame, &mut ctx)
            else {
                return;
            };
            (processed, std::mem::take(&mut ctx.events))
        };
        let (feed, taps, hooks, sample) = {
            let mut state = lock(&self.0.state);
            let Some(bound) = state
                .sessions
                .get_mut(&session.id)
                .filter(|b| Arc::ptr_eq(&stream, &b.stream))
            else {
                return;
            };
            let sample = self.analyzer().is_some()
                && bound.sample(
                    &frame,
                    self.milliseconds(),
                    self.0.options.vision_interval_ms,
                );
            let hooks = bound.hooks.clone();
            (bound.feed.clone(), state.taps.clone(), hooks, sample)
        };
        for event in events {
            if let (Some(mut data), Some(hooks)) = (event.data, hooks.as_ref()) {
                data.session = Some(Arc::clone(&session));
                hooks.observe(&data, || {});
            }
        }
        if let (Some(recorder), Some(handle)) =
            (&self.0.pipeline.config.recorder, &source.recording)
            && let Err(error) = recorder.tap_frame(handle, &frame)
        {
            tracing::warn!(%error,"video capture failed");
        }
        if life.has_changed().is_err() {
            return;
        }
        if let Some(feed) = feed {
            feed.video(&frame);
        }
        for tap in taps {
            tap(Arc::clone(&session), frame.clone());
        }
        if life.has_changed().is_err() {
            return;
        }
        self.relay(&session, &frame, hooks.as_ref(), life.clone());
        if sample {
            let channel = self.clone();
            let mut cancel = life.clone();
            let work = Box::pin(async move {
                tokio::select! {
                    biased;
                    _=cancel.changed()=>{},
                    ()=channel.analyze(session,frame,life)=>{}
                }
            });
            if let Some(h) = hooks {
                h.spawn(work);
            } else if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(work);
            }
        }
    }
    fn relay(
        &self,
        session: &Arc<VideoSession>,
        frame: &VideoFrame,
        hooks: Option<&ChannelTurnHooks>,
        life: watch::Receiver<()>,
    ) {
        let Some(bridge) = &self.0.bridge else { return };
        let Some(hooks) = hooks.filter(|h| h.has_turn_hooks::<BridgeVideoEvent>()) else {
            bridge.forward_at(session, frame.clone(), self.now(), Some(&life));
            return;
        };
        let event = BridgeVideoEvent {
            session: Arc::clone(session),
            frame: frame.clone(),
            room_id: hooks.parts().1.to_string(),
            timestamp: SystemEnvironment.now(),
        };
        let source = Arc::clone(session);
        let channel = self.clone();
        let gate = hooks.clone();
        hooks.spawn(Box::pin(async move {
            let result = gate.decide(event).await;
            if result.blocked.is_none()
                && let Some(bridge) = &channel.0.bridge
            {
                bridge.forward_at(&source, result.payload.frame, channel.now(), Some(&life));
            }
        }));
    }
    async fn analyze(
        &self,
        session: Arc<VideoSession>,
        frame: VideoFrame,
        life: watch::Receiver<()>,
    ) {
        let Some(provider) = self.analyzer() else {
            return;
        };
        let start = Instant::now();
        let result = provider.analyze_frame(&frame, None, None).await;
        let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let (result, hooks, stream, epoch) = {
            let mut state = lock(&self.0.state);
            let Some(bound) = state
                .sessions
                .get_mut(&session.id)
                .filter(|b| b.lifetime.subscribe().same_channel(&life))
            else {
                return;
            };
            bound.last_ms = Some(frame.timestamp_ms.unwrap_or_else(|| self.milliseconds()));
            let result = match result {
                Ok(r) => r,
                Err(error) => {
                    tracing::warn!(%error,"video analysis failed");
                    return;
                }
            };
            bound.analysis = Some(result.clone());
            let hooks = bound.hooks.clone();
            let stream = Arc::clone(&bound.stream);
            let epoch = bound.view_epoch;
            if result.description.is_empty() {
                // Invalidate descriptions still waiting on hooks or publication.
                bound.view_epoch = epoch.wrapping_add(1);
                let room = bound.binding.room_id.clone();
                state.forget_view(&room, &session);
            }
            (result, hooks, stream, epoch)
        };
        if !self.0.pipeline.config.filters.is_empty() {
            lock(&stream).update(&result);
        }
        if result.description.is_empty() || life.has_changed().is_err() {
            return;
        }
        if let (Some(hooks), Some(wiring)) = (hooks, self.0.wiring.get()) {
            let event = VisionEvent {
                participant_id: None,
                track_id: None,
                session: Arc::clone(&session),
                description: result.description,
                labels: result.labels,
                confidence: result.confidence,
                text: result.text,
                faces: result.faces,
                elapsed_ms,
            };
            // A hook that could not read the room has not approved this view.
            if let Ok(result) = hooks.run_if_reachable(event).await
                && result.blocked.is_none()
                && lock(&self.0.state).current_view(&session, &life, epoch)
            {
                let mut accepted = result.payload;
                accepted.session = session;
                accepted.participant_id = None;
                accepted.track_id = None;
                accepted.elapsed_ms = elapsed_ms;
                let (_, room, channel, _) = hooks.parts();
                publish(wiring, room, channel, &accepted).await;
                self.publish_view(room, &accepted, &life, epoch);
            }
        }
    }
}
pub(crate) async fn publish(
    wiring: &TurnWiring,
    room: &super::RoomId,
    channel: &super::ChannelId,
    event: &VisionEvent,
) {
    let data = [
        ("session_id".into(), json!(event.session.id)),
        ("channel_id".into(), json!(channel)),
        ("description".into(), json!(event.description)),
        ("labels".into(), json!(event.labels)),
        ("confidence".into(), json!(event.confidence)),
        ("text".into(), json!(event.text)),
        ("faces".into(), json!(event.faces.len())),
        ("elapsed_ms".into(), json!(event.elapsed_ms)),
    ];
    let mut data = crate::model::Metadata::from_iter(data);
    if let (Some(publisher), Some(track)) = (&event.participant_id, &event.track_id) {
        data.insert("participant_id".into(), json!(publisher));
        data.insert("track_id".into(), json!(track));
    }
    let options = EmitOptions {
        room_id: Some(room.clone()),
        data: Some(data),
        ..Default::default()
    };
    if let Err(error) = wiring.emit("video_vision_result", options).await {
        tracing::warn!(%error,"vision notification failed");
    }
}
