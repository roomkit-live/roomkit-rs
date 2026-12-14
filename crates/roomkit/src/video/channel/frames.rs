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
        let (frame, taps, hooks, life, sample) = {
            let mut state = lock(&self.0.state);
            let Some(bound) = state
                .sessions
                .get_mut(&session.id)
                .filter(|b| Arc::ptr_eq(&b.session, &session))
            else {
                return;
            };
            let Some(frame) = self.0.pipeline.process_inbound(&session.id, frame) else {
                return;
            };
            self.detections(bound);
            if let (Some(recorder), Some(handle)) =
                (&self.0.pipeline.config.recorder, &bound.recording)
                && let Err(error) = recorder.tap_frame(handle, &frame)
            {
                tracing::warn!(%error,"video capture failed");
            }
            if let Some(feed) = &bound.feed {
                feed.video(&frame);
            }
            let sample = self.analyzer().is_some()
                && bound.sample(
                    &frame,
                    self.milliseconds(),
                    self.0.options.vision_interval_ms,
                );
            let hooks = bound.hooks.clone();
            let life = bound.lifetime.subscribe();
            (frame, state.taps.clone(), hooks, life, sample)
        };
        for tap in taps {
            tap(Arc::clone(&session), frame.clone());
        }
        if life.has_changed().is_err() {
            return;
        }
        self.relay(&session, &frame, hooks.as_ref());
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
    fn detections(&self, bound: &Bound) {
        for event in self.0.pipeline.drain_events(&bound.session.id) {
            if let (Some(mut data), Some(hooks)) = (event.data, bound.hooks.as_ref()) {
                data.session = Some(Arc::clone(&bound.session));
                hooks.observe(&data, || {});
            }
        }
    }
    fn relay(
        &self,
        session: &Arc<VideoSession>,
        frame: &VideoFrame,
        hooks: Option<&ChannelTurnHooks>,
    ) {
        let Some(bridge) = &self.0.bridge else { return };
        let Some(hooks) = hooks.filter(|h| h.has_turn_hooks::<BridgeVideoEvent>()) else {
            bridge.forward_at(session, frame.clone(), self.now());
            return;
        };
        let event = BridgeVideoEvent {
            session: Arc::clone(session),
            frame: frame.clone(),
            room_id: session.room_id.to_string(),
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
                bridge.forward_at(&source, result.payload.frame, channel.now());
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
        let (result, hooks) = {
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
            self.0.pipeline.update_filter_context(&session.id, &result);
            bound.analysis = Some(result.clone());
            if result.description.is_empty() {
                return;
            }
            (result, bound.hooks.clone())
        };
        if let (Some(hooks), Some(wiring)) = (hooks, self.0.wiring.get()) {
            let event = VisionEvent {
                session: Arc::clone(&session),
                description: result.description,
                labels: result.labels,
                confidence: result.confidence,
                text: result.text,
                faces: result.faces,
                elapsed_ms,
            };
            let result = hooks.decide(event).await;
            if result.blocked.is_none() && life.has_changed().is_ok() {
                let mut accepted = result.payload;
                accepted.session = session;
                accepted.elapsed_ms = elapsed_ms;
                publish(wiring, &accepted).await;
            }
        }
    }
}
async fn publish(wiring: &TurnWiring, event: &VisionEvent) {
    let data = [
        ("session_id".into(), json!(event.session.id)),
        ("channel_id".into(), json!(event.session.channel_id)),
        ("description".into(), json!(event.description)),
        ("labels".into(), json!(event.labels)),
        ("confidence".into(), json!(event.confidence)),
        ("text".into(), json!(event.text)),
        ("faces".into(), json!(event.faces.len())),
        ("elapsed_ms".into(), json!(event.elapsed_ms)),
    ];
    let options = EmitOptions {
        room_id: Some(event.session.room_id.clone()),
        data: Some(crate::model::Metadata::from_iter(data)),
        ..Default::default()
    };
    if let Err(error) = wiring.emit("video_vision_result", options).await {
        tracing::warn!(%error,"vision notification failed");
    }
}
