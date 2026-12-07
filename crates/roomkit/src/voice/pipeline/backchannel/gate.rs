//! Keep stable STT segments until an overlapping utterance has a verdict.
use super::{BackchannelContext, BackchannelDetector};
use crate::voice::{AudioFrame, TranscriptionResult};
use crate::voice::{InterruptionConfig, InterruptionStrategy};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::Instant;

/// Capture and STT run independently. Keep the overlap and end time of the
/// same local segment even when the previous segment finishes transcribing late.
pub(crate) struct SpeechWindow {
    pub(crate) overlap: bool,
    start: Instant,
    end: OnceLock<Instant>,
}

impl SpeechWindow {
    pub(crate) fn new(overlap: bool) -> Arc<Self> {
        Arc::new(Self {
            overlap,
            start: Instant::now(),
            end: OnceLock::new(),
        })
    }
    pub(crate) fn finish(&self) {
        self.end.get_or_init(Instant::now);
    }
}

pub(crate) struct BackchannelGate {
    detector: Option<Arc<dyn BackchannelDetector>>,
    wait: Duration,
    deadline: Option<Instant>,
    session_id: String,
    overlap: Option<bool>,
    reported: bool,
    started: Instant,
    local: Option<Arc<SpeechWindow>>,
    // Local recognition supplies one combined final. Continuous STT emits stable
    // segments followed by an endpoint, sometimes with no text in that endpoint.
    held: Vec<TranscriptionResult>,
}

impl BackchannelGate {
    pub(crate) fn configured(
        c: &InterruptionConfig,
        detector: Option<Arc<dyn BackchannelDetector>>,
        session_id: String,
    ) -> Option<Self> {
        let detector = match c.strategy {
            InterruptionStrategy::Semantic => detector.or_else(|| c.backchannel_detector.clone()),
            InterruptionStrategy::Confirmed => None,
            InterruptionStrategy::Immediate | InterruptionStrategy::Disabled => return None,
        };
        let wait_ms = if detector.is_some() {
            c.min_speech_ms.max(c.transcript_wait_ms)
        } else {
            c.min_speech_ms
        };
        Some(Self {
            detector,
            session_id,
            overlap: None,
            reported: false,
            wait: Duration::from_millis(u64::from(wait_ms)),
            deadline: None,
            started: Instant::now(),
            local: None,
            held: Vec::new(),
        })
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
            .filter(|_| self.local.as_ref().is_none_or(|s| s.end.get().is_none()))
    }
    pub(crate) fn end_speech(&mut self) {
        self.deadline = None;
    }

    pub(crate) fn timed_out(&mut self, admitted: &mut Vec<TranscriptionResult>) -> bool {
        if self.deadline().is_none() {
            return false;
        }
        self.deadline = None;
        let cut = self.detector.as_ref().is_none_or(|d| {
            !d.classify(&self.context(String::new(), false, None))
                .is_backchannel
        });
        if cut {
            if self.local.is_none() {
                admitted.append(&mut self.held);
            }
            self.overlap = Some(false);
        }
        cut
    }

    fn context(
        &self,
        words: String,
        is_final: bool,
        frame: Option<&AudioFrame>,
    ) -> BackchannelContext {
        BackchannelContext {
            transcript: Some(words),
            speech_duration_ms: self.elapsed().as_secs_f64() * 1000.0,
            audio_bytes: frame.map(|f| f.data.clone()),
            session_id: self.session_id.clone(),
            is_final,
            ..Default::default()
        }
    }

    fn elapsed(&self) -> Duration {
        self.local
            .as_ref()
            .and_then(|s| s.end.get().copied())
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(self.started)
    }

    pub(crate) fn begin_local(&mut self, window: Arc<SpeechWindow>) {
        self.begin(Some(window.overlap));
        self.started = window.start;
        self.deadline = window.overlap.then_some(self.started + self.wait);
        self.local = Some(window);
    }

    pub(crate) fn begin(&mut self, overlap: Option<bool>) {
        self.local = None;
        self.overlap = overlap;
        self.reported = false;
        self.held.clear();
        self.started = Instant::now();
        self.deadline = overlap.filter(|b| *b).map(|_| self.started + self.wait);
    }

    /// Returns true while this evidence must stay out of playback cancellation and room history.
    pub(crate) fn hold(
        &mut self,
        result: &TranscriptionResult,
        playing: bool,
        frame: Option<&AudioFrame>,
        admitted: &mut Vec<TranscriptionResult>,
        report: &mut Option<(String, f64)>,
    ) -> bool {
        if self.overlap.is_none() {
            self.begin(Some(playing));
        }
        if self.overlap != Some(true) {
            if result.is_speech_end {
                self.begin(None);
            }
            return false;
        }
        let mut words = String::new();
        if !(self.local.is_some() && result.is_speech_end) {
            for part in &self.held {
                words.push_str(part.text.trim());
                words.push(' ');
            }
        }
        words.push_str(&result.text);
        let has_words = !words.trim().is_empty();
        let decision = self
            .detector
            .as_ref()
            .filter(|_| has_words)
            .map(|detector| {
                detector.classify(&self.context(words.clone(), result.is_speech_end, frame))
            });
        if self.detector.is_some() && has_words {
            self.deadline = None;
        }
        let hold = match decision {
            None => self.detector.is_some() || self.elapsed() < self.wait,
            Some(d) if d.is_backchannel => {
                if !self.reported {
                    *report = Some((words.trim().into(), d.confidence));
                    self.reported = true;
                }
                true
            }
            Some(d) => d.pending && !result.is_speech_end,
        };
        if !hold {
            if self.local.is_none() {
                admitted.append(&mut self.held);
            }
            // A caller who has taken the floor owns it until this utterance ends.
            self.overlap = Some(false);
            self.deadline = None;
        } else if result.is_final && !result.is_speech_end && !result.text.trim().is_empty() {
            self.held.push(result.clone());
        }
        if result.is_speech_end {
            self.begin(None);
        }
        hold
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::PhraseBackchannelDetector;

    #[tokio::test(start_paused = true)]
    async fn late_local_words_keep_the_overlap_at_capture() {
        let detector = PhraseBackchannelDetector::default().with_cut_without_words(false);
        let config = InterruptionConfig {
            strategy: InterruptionStrategy::Semantic,
            ..Default::default()
        };
        let mut gate =
            BackchannelGate::configured(&config, Some(Arc::new(detector)), "call".into()).unwrap();
        let window = SpeechWindow::new(true);
        gate.begin_local(Arc::clone(&window));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!gate.timed_out(&mut Vec::new()));
        window.finish();
        let mut report = None;
        let mut ack = TranscriptionResult::new("D’accord.");
        ack.is_speech_end = true;
        assert!(gate.hold(&ack, false, None, &mut Vec::new(), &mut report));
        assert_eq!(report.unwrap().0, "D’accord.");
        assert!(!gate.hold(&ack, false, None, &mut Vec::new(), &mut None));
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_semantic_strategy_uses_the_detector() {
        let detector = Arc::new(PhraseBackchannelDetector::default());
        let opts = InterruptionConfig {
            strategy: InterruptionStrategy::Immediate,
            ..Default::default()
        };
        assert!(
            BackchannelGate::configured(&opts, Some(detector.clone()), "call".into()).is_none()
        );
        let opts = InterruptionConfig {
            strategy: InterruptionStrategy::Confirmed,
            ..opts
        };
        let mut gate = BackchannelGate::configured(&opts, Some(detector), "call".into()).unwrap();
        gate.begin(Some(true));
        let stable = TranscriptionResult::new("oui");
        let mut admitted = Vec::new();
        let mut report = None;
        assert!(gate.hold(&stable, true, None, &mut admitted, &mut report));
        assert!(report.is_none());
        tokio::time::advance(Duration::from_millis(300)).await;
        assert!(gate.timed_out(&mut admitted));
        assert_eq!(admitted[0].text, "oui");
    }
}
