//! Inbound work shares a channel budget. Each session still awaits its own
//! stages in order. Never hold a permit across a hook or an STT request.
use super::{Bound, VoiceChannelOptions, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    model::Metadata,
    telemetry::{Attr, OpenSpan, SpanKind, StartSpanOptions},
    voice::{AudioFrame, VoiceSession, pipeline::VadEvent},
};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(super) struct Inbound(Option<Arc<Semaphore>>);

impl Inbound {
    pub(super) fn new(limit: Option<usize>) -> Result<Self, ChannelError> {
        if limit.is_some_and(|n| n > Semaphore::MAX_PERMITS) {
            return Err("inbound_dsp_threads exceeds the runtime worker limit".into());
        }
        Ok(Self(
            limit
                .filter(|&n| n != 0)
                .map(|n| Arc::new(Semaphore::new(n))),
        ))
    }

    pub(super) fn offloads_vad(&self) -> bool {
        self.0.is_some()
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ChannelError> {
        let permit = match &self.0 {
            Some(pool) => Some(Arc::clone(pool).acquire_owned().await?),
            None => None,
        };
        // An aborted listener does not cancel an already running blocking job.
        Ok(tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work()
        })
        .await?)
    }
}

impl Bound {
    pub(super) async fn detect(
        self: &Arc<Self>,
        frame: &AudioFrame,
        with_rejections: bool,
    ) -> Result<Option<VadEvent>, ChannelError> {
        if !self.dsp.offloads_vad() {
            return self.detect_frame(frame, with_rejections);
        }
        let frame = frame.clone();
        let worker = Arc::clone(self);
        self.dsp
            .run(move || worker.detect_frame(&frame, with_rejections))
            .await?
    }

    fn detect_frame(
        &self,
        frame: &AudioFrame,
        with_rejections: bool,
    ) -> Result<Option<VadEvent>, ChannelError> {
        let Some(detector) = &self.vad else {
            return Ok(None);
        };
        let vad = lock(detector);
        if *self.stopped.borrow() {
            return Ok(None);
        }
        let event = self.metrics.timed("vad", || {
            if with_rejections {
                vad.process_with_rejections(frame, &self.session.id)
            } else {
                vad.process(frame, &self.session.id)
            }
        })?;
        if event.is_some() && self.metrics.enabled() {
            self.metrics.boundary(
                event.as_ref(),
                lock(&self.session_span).as_ref().map(OpenSpan::id),
            );
        }
        Ok(event)
    }
}

impl VoiceChannelOptions {
    pub(super) fn capture_span<S: ConversationStore>(
        &self,
        session: &VoiceSession,
        room: &crate::model::RoomId,
        kit: Option<&WeakRoomKit<S>>,
    ) -> Option<OpenSpan> {
        let provider = self.pipeline.as_ref()?.telemetry.as_ref()?;
        let mut telemetry = kit?.upgrade()?.inner.telemetry.clone();
        telemetry.provider = Arc::clone(provider);
        let attributes = Metadata::from_iter([
            (
                Attr::BACKEND_TYPE.into(),
                self.backend.as_ref().map_or("none", |b| b.name()).into(),
            ),
            (
                Attr::PROVIDER.into(),
                self.stt.as_ref().map_or("none", |s| s.name()).into(),
            ),
            (
                "tts_provider".into(),
                self.tts.as_ref().map_or("none", |t| t.name()).into(),
            ),
        ]);
        Some(OpenSpan::start(
            &telemetry,
            SpanKind::VoiceSession,
            "voice.session",
            StartSpanOptions {
                session_id: Some(session.id.clone()),
                room_id: Some(room.to_string()),
                channel_id: Some(session.routing_channel().to_string()),
                attributes,
                ..StartSpanOptions::default()
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_aborted_listener_releases_its_permit_only_after_the_job_finishes() {
        let inbound = Inbound::new(Some(1)).unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let channel = inbound.clone();
        let first = tokio::spawn(async move {
            channel
                .run(move || {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                })
                .await
        });
        ready.await.unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let mut next = std::pin::pin!(inbound.run(|| 42));
        let pending = futures_util::poll!(&mut next).is_pending();
        release.send(()).unwrap();
        assert!(pending);
        assert_eq!(next.await.unwrap(), 42);
    }

    // Python: tests/voice/test_inbound_offload.py::test_streams_run_in_parallel
    #[tokio::test]
    async fn two_streams_can_process_audio_at_once() {
        let inbound = Inbound::new(Some(2)).unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (first, second) = tokio::join!(
            inbound.run(move || {
                started.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(3))
            }),
            inbound.run(move || {
                ready.blocking_recv().unwrap();
                release.send(())
            })
        );
        first.unwrap().unwrap();
        second.unwrap().unwrap();
    }

    #[test]
    fn limits_are_checked_before_binding() {
        assert!(Inbound::new(None).unwrap().0.is_none());
        assert!(Inbound::new(Some(0)).unwrap().0.is_none());
        assert!(Inbound::new(Some(usize::MAX)).is_err());
    }
}
