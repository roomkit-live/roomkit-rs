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

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug)]
pub(super) struct Recording {
    provider: Arc<dyn AudioRecorder>,
    config: RecordingConfig,
    handle: Mutex<Option<RecordingHandle>>,
    admitted: AtomicBool,
    output_slot: Arc<Semaphore>,
    pending_output: Mutex<Option<(AudioFrame, OwnedSemaphorePermit)>>,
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
            output_slot: Arc::new(Semaphore::new(1)),
            pending_output: Mutex::default(),
            stopped,
        }))
    }

    pub(super) fn start(
        self: &Arc<Self>,
        bound: &super::Bound,
        hooks: ChannelTurnHooks,
        tasks: Arc<crate::tasks::Tasks>,
    ) {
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
            if !hooks.observe_and_wait(&event).await || tasks.is_sealed() {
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

    pub(super) async fn reserve_output(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.output_slot).acquire_owned().await.ok()
    }

    pub(super) fn handoff(self: &Arc<Self>, frame: AudioFrame, permit: OwnedSemaphorePermit) {
        let mut next = lock(&self.pending_output);
        if !self.live() {
            return;
        }
        *next = Some((frame, permit));
        drop(next);
        let recording = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            if let Some(handle) = lock(&recording.handle).as_ref() {
                recording.write_handoff(handle);
            }
        });
    }

    // Serialize with stop and inbound writes. Stop can drain the accepted
    // frame itself even when the blocking pool has yet to schedule its writer.
    fn write_handoff(&self, handle: &RecordingHandle) {
        let pending = lock(&self.pending_output).take();
        if let Some((frame, _permit)) = pending
            && let Err(error) = self.provider.tap_outbound(handle, &frame)
        {
            tracing::warn!(session = %handle.session_id, %error, "failed to record outbound voice frame");
        }
    }

    pub(super) fn tap_input(&self, frame: &AudioFrame) {
        let guard = lock(&self.handle);
        if !self.accepts_input() {
            return;
        }
        if let Some(handle) = guard.as_ref()
            && let Err(error) = self.provider.tap_inbound(handle, frame)
        {
            tracing::warn!(session = %handle.session_id, %error, "failed to record inbound voice frame");
        }
    }

    fn live(&self) -> bool {
        self.admitted.load(Ordering::Acquire) && !*self.stopped.borrow()
    }

    pub(super) fn stop(&self) -> Option<RecordingResult> {
        self.admitted.store(false, Ordering::Release);
        self.output_slot.close();
        let handle = lock(&self.handle).take()?;
        self.write_handoff(&handle);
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

// Closing a single channel waits only for its own recording reports. Kit
// shutdown gives the reports of all channels a single shared grace period.
#[derive(Debug, Default)]
pub(super) struct Reports(Mutex<Vec<tokio::task::JoinHandle<()>>>);

impl Reports {
    pub(super) fn track(&self, task: tokio::task::JoinHandle<()>) {
        let mut reports = lock(&self.0);
        reports.retain(|report| !report.is_finished());
        reports.push(task);
    }

    pub(super) async fn finish(&self) {
        let current = tokio::task::try_id();
        let reports = std::mem::take(&mut *lock(&self.0));
        let mut reports: Vec<_> = reports
            .into_iter()
            .filter(|r| Some(r.id()) != current)
            .collect();
        if tokio::time::timeout(
            crate::tasks::RECORDING_REPORT_GRACE,
            futures_util::future::join_all(reports.iter_mut()),
        )
        .await
        .is_err()
        {
            for report in reports {
                report.abort();
            }
        }
    }
}
