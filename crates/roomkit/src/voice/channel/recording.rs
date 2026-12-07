//! A session's recording is visible to the audio path only after its start announcement.
use super::lock;
use crate::{
    model::Metadata,
    turns::ChannelTurnHooks,
    voice::{
        AudioFrame, RecordingStartedEvent, RecordingStoppedEvent, VoiceSession,
        pipeline::{
            AudioPipelineConfig, AudioRecorder, RecordingConfig, RecordingHandle, RecordingMode,
            RecordingResult,
        },
    },
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug)]
pub(super) struct Recording {
    provider: Arc<dyn AudioRecorder>,
    config: RecordingConfig,
    handle: Mutex<Option<RecordingHandle>>,
    admitted: AtomicBool,
    stopped: tokio::sync::watch::Receiver<bool>,
}

impl Recording {
    pub(super) fn configured(
        pipeline: &AudioPipelineConfig,
        stopped: tokio::sync::watch::Receiver<bool>,
    ) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            provider: Arc::clone(pipeline.recorder.as_ref()?),
            config: pipeline.recording_config.clone()?,
            handle: Mutex::default(),
            admitted: AtomicBool::default(),
            stopped,
        }))
    }

    pub(super) fn start(self: &Arc<Self>, bound: &super::Bound, hooks: ChannelTurnHooks) {
        // A channel can close between insertion of the binding and start. The
        // per-recording lock orders opening against finalization on that path.
        let mut slot = lock(&self.handle);
        if *bound.stopped.borrow() {
            return;
        }
        let session = &bound.session;
        let handle = match self.provider.start(session, &self.config) {
            Ok(handle) => handle,
            Err(error) => {
                tracing::warn!(session = %session.id, %error, "voice recording could not start");
                return;
            }
        };
        let event = RecordingStartedEvent {
            session: Some(Arc::clone(session)),
            id: handle.id.clone(),
            room_id: session.room_id.to_string(),
            timestamp: SystemEnvironment.now(),
        };
        *slot = Some(handle);
        self.admitted.store(
            !hooks.has_turn_hooks::<RecordingStartedEvent>(),
            Ordering::Release,
        );
        drop(slot);
        let pending = Arc::clone(self);
        let session_id = session.id.clone();
        hooks.clone().spawn(Box::pin(async move {
            hooks.observe_and_wait(&event).await;
            if *pending.stopped.borrow() {
                return;
            }
            hooks
                .emit("recording_started", event_data(&event.id, &session_id))
                .await;
            pending.admitted.store(true, Ordering::Release);
        }));
    }

    pub(super) fn accepts_input(&self) -> bool {
        self.config.mode != RecordingMode::OutboundOnly && self.live()
    }

    pub(super) fn captures_output(&self) -> bool {
        self.config.mode != RecordingMode::InboundOnly
    }

    pub(super) fn tap(&self, frame: &AudioFrame, outbound: bool) {
        let guard = lock(&self.handle);
        if !self.live() {
            return;
        }
        let Some(handle) = guard.as_ref() else { return };
        let result = if outbound {
            if self.config.mode == RecordingMode::InboundOnly {
                return;
            }
            self.provider.tap_outbound(handle, frame)
        } else {
            if self.config.mode == RecordingMode::OutboundOnly {
                return;
            }
            self.provider.tap_inbound(handle, frame)
        };
        if let Err(error) = result {
            tracing::warn!(session = %handle.session_id, %error, "failed to record voice frame");
        }
    }

    fn live(&self) -> bool {
        self.admitted.load(Ordering::Acquire) && !*self.stopped.borrow()
    }

    pub(super) fn stop(&self) -> Option<RecordingResult> {
        self.admitted.store(false, Ordering::Release);
        let handle = lock(&self.handle).take()?;
        match self.provider.stop(&handle) {
            Ok(result) => Some(result),
            Err(error) => {
                tracing::warn!(session = %handle.session_id, %error, "failed to finalize voice recording");
                None
            }
        }
    }
}

fn event_data(id: &str, session: &str) -> Metadata {
    [
        ("id".into(), id.into()),
        ("session_id".into(), session.into()),
    ]
    .into_iter()
    .collect()
}

pub(super) async fn announce_stop(
    session: Arc<VoiceSession>,
    result: RecordingResult,
    hooks: ChannelTurnHooks,
) {
    let mut data = event_data(&result.id, &session.id);
    data.insert("duration_seconds".into(), result.duration_seconds.into());
    let event = RecordingStoppedEvent {
        room_id: session.room_id.to_string(),
        session: Some(session),
        id: result.id,
        urls: result.urls,
        duration_seconds: result.duration_seconds,
        timestamp: SystemEnvironment.now(),
    };
    hooks.observe_and_wait(&event).await;
    hooks.emit("recording_stopped", data).await;
}
