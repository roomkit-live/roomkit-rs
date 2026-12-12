//! Confirm speech reported by a transport against the bound session's capture.
use super::{Bound, VoiceChannelOptions, direct_cut, formats, lock};
use crate::{
    ConversationStore, WeakRoomKit,
    voice::{
        AudioChunk, VoiceBackend, VoiceCapability,
        pipeline::backchannel::{BackchannelGate, SpeechWindow, WordReports},
    },
};
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::watch;

pub(super) struct Monitor {
    policy: BackchannelGate,
    threshold: Duration,
    capture: Mutex<Capture>,
    recheck: Option<watch::Sender<WordCheck>>,
}

#[derive(Default)]
struct Capture {
    heard: bool,
    segment: Weak<SpeechWindow>,
    // Dropping this sender withdraws the report when recognition takes ownership.
    report: Option<watch::Sender<Option<Duration>>>,
}

impl Bound {
    pub(super) fn begin_speech(&self, playback: Option<u64>) -> Arc<SpeechWindow> {
        let segment = SpeechWindow::new(playback);
        if let Some(monitor) = &self.native_report {
            monitor.segment_started(&segment);
        }
        segment
    }
}

impl Monitor {
    pub(super) fn configured(
        options: &VoiceChannelOptions,
        session: &str,
        streaming: bool,
    ) -> Option<Self> {
        let backend = options.backend.as_ref()?;
        if backend.capabilities() & VoiceCapability::BARGE_IN == VoiceCapability::NONE {
            return None;
        }
        let detector = options
            .pipeline
            .as_ref()
            .and_then(|p| p.backchannel_detector.clone());
        let policy =
            BackchannelGate::configured(options.interruption_config()?, detector, session.into())?;
        Some(Self {
            threshold: policy.local_wait(streaming),
            capture: Mutex::default(),
            recheck: (streaming
                && options.pipeline.as_ref().is_none_or(|p| p.vad.is_none())
                && policy.has_detector())
            .then(watch::Sender::default),
            policy,
        })
    }

    fn segment_started(&self, segment: &Arc<SpeechWindow>) {
        let mut capture = lock(&self.capture);
        capture.segment = Arc::downgrade(segment);
        capture.report = None;
        self.clear_words();
    }

    pub(super) fn audio(&self, chunk: &AudioChunk) {
        let Some(width) = formats::sample_width(&chunk.format) else {
            return;
        };
        let stride = usize::from(width) * usize::from(chunk.channels);
        if stride == 0 || chunk.sample_rate == 0 || chunk.data.len() < stride {
            return;
        }
        let mut capture = lock(&self.capture);
        capture.heard = true;
        if let Some(report) = &capture.report {
            let micros =
                (chunk.data.len() / stride) as u64 * 1_000_000 / u64::from(chunk.sample_rate);
            report.send_modify(|v| {
                *v = Some(
                    v.unwrap_or_default()
                        .saturating_add(Duration::from_micros(micros)),
                );
            });
        }
    }

    fn arm(&self, id: u64) -> Option<watch::Receiver<Option<Duration>>> {
        let mut capture = lock(&self.capture);
        if let Some(segment) = capture.segment.upgrade().filter(|s| !s.finished()) {
            if let Some(recheck) = &self.recheck {
                recheck.send_modify(|slot| {
                    if let Some(request) = slot
                        && request.matches(&segment, id)
                    {
                        request.add();
                    } else {
                        if let Some(old) = slot {
                            old.revoke();
                        }
                        *slot = Some(WordReports::new(&segment, id));
                    }
                });
                return None;
            }
            if segment.playback_id() == Some(id) {
                return None;
            }
        }
        let (tx, rx) = watch::channel(capture.heard.then_some(Duration::ZERO));
        capture.report = Some(tx);
        Some(rx)
    }

    pub(super) fn checks(&self) -> Option<watch::Receiver<WordCheck>> {
        self.recheck.as_ref().map(watch::Sender::subscribe)
    }

    fn clear_words(&self) {
        if let Some(recheck) = &self.recheck
            && let Some(old) = recheck.send_replace(None)
        {
            old.revoke();
        }
    }

    pub(super) fn withdraw(&self) {
        let mut capture = lock(&self.capture);
        capture.report = None;
        self.clear_words();
    }

    // A report with enough captured PCM is runnable without advancing a clock.
    pub(super) fn ready(&self) -> bool {
        lock(&self.capture).report.as_ref().is_some_and(|tx| {
            tx.receiver_count() != 0 && tx.borrow().is_some_and(|d| d >= self.threshold)
        })
    }

    fn owns_report(&self, audio: &watch::Receiver<Option<Duration>>) -> bool {
        lock(&self.capture)
            .report
            .as_ref()
            .is_some_and(|tx| tx.subscribe().same_channel(audio))
    }

    fn take_report(&self, audio: &watch::Receiver<Option<Duration>>) -> bool {
        lock(&self.capture)
            .report
            .take_if(|tx| tx.subscribe().same_channel(audio))
            .is_some()
    }

    pub(super) fn report<S: ConversationStore>(
        &self,
        weak: &WeakRoomKit<S>,
        bound: &Arc<Bound>,
        backend: Option<&Arc<dyn VoiceBackend>>,
        id: u64,
    ) {
        let Some((runtime, mut finished)) = bound.session.playback.watch_utterance(id) else {
            return;
        };
        let Some(kit) = weak.upgrade() else { return };
        let position = backend.and_then(|b| b.rendered_audio(&bound.session));
        if lock(&bound.playing)
            .timing(id, position)
            .is_none_or(|(played, _)| played < bound.played_threshold)
        {
            return;
        }
        let Some(mut audio) = self.arm(id) else {
            return;
        };
        let mut stopped = bound.stopped.subscribe();
        let wait = self.threshold;
        let _entered = runtime.enter();
        let delay = kit.inner.sends.clock().sleep(wait);
        let weak = weak.clone();
        let bound = Arc::clone(bound);
        let backend = backend.cloned();
        runtime.spawn(async move {
            let heard = tokio::select! {
                biased;
                _ = stopped.wait_for(|v| *v) => None,
                _ = finished.wait_for(|v| *v) => None,
                heard = sustained(&mut audio, delay, wait) => heard,
            };
            let Some(monitor) = &bound.native_report else {
                return;
            };
            let cut = monitor.owns_report(&audio)
                && heard.is_some_and(|duration| monitor.policy.cut_without_words(duration));
            // Reserve the cut before retiring the evidence. A concurrent
            // admission must not overtake the interrupted turn's history.
            let _handoff = cut.then(|| direct_cut::Pending::begin(&bound));
            if monitor.take_report(&audio)
                && cut
                && bound.accepts_microphone()
                && bound.session.playback.id() == Some(id)
            {
                direct_cut::request(&weak, &bound, backend.as_ref(), id);
            }
        });
    }
}

async fn sustained(
    audio: &mut watch::Receiver<Option<Duration>>,
    deadline: crate::clock::Sleep,
    threshold: Duration,
) -> Option<Duration> {
    // Only a transport whose PCM never reached the channel can use elapsed time.
    tokio::select! {
        biased;
        evidence = audio.wait_for(|d| d.is_some_and(|v| v >= threshold)) => return evidence.ok().and_then(|d| *d),
        () = deadline => {},
    }
    if audio.borrow().is_none() {
        return Some(threshold);
    }
    audio
        .wait_for(|d| d.is_some_and(|v| v >= threshold))
        .await
        .ok()
        .and_then(|d| *d)
}

type WordCheck = Option<Arc<WordReports>>;

/// Recognition owns the stretch's words and its one acknowledgement. Deliver a
/// native report on the same worker, after already queued partial transcripts.
pub(super) async fn next_event(
    input: &mut tokio::sync::mpsc::Receiver<crate::voice::pipeline::Recognition>,
    checks: Option<&mut watch::Receiver<WordCheck>>,
) -> Option<crate::voice::pipeline::Recognition> {
    let Some(checks) = checks else {
        return input.recv().await;
    };
    tokio::select! {
        biased;
        event = input.recv() => event,
        update = checks.wait_for(|slot| slot.as_ref().is_some_and(|r| r.pending())) => {
            let report = Arc::clone(update.ok()?.as_ref()?);
            report.consume();
            Some(crate::voice::pipeline::Recognition::TransportReport(report))
        }
    }
}
