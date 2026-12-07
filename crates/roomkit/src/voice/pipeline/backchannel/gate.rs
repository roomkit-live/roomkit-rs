//! Keep stable STT segments until an overlapping utterance has a verdict.
use super::{BackchannelContext, BackchannelDetector};
use crate::voice::{AudioFrame, TranscriptionResult};
use crate::voice::{InterruptionConfig, InterruptionStrategy};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// Capture and STT may work on different utterances. Share the overlap of
/// this one segment with its transcriber until its delayed final arrives.
pub(crate) struct SpeechWindow(Mutex<Overlap>);

#[derive(Default)]
struct Overlap {
    playback: Option<u64>,
    micros: u64,
    finished: bool,
    heard_words: bool,
    interrupted: bool,
}

impl SpeechWindow {
    pub(crate) fn new(playback: Option<u64>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Overlap {
            playback,
            ..Default::default()
        })))
    }

    /// A stalled microphone supplies no speech. A new speaker write gets its own clock.
    pub(crate) fn advance(&self, frame: &AudioFrame, playback: u64, threshold: Duration) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.finished {
            return false;
        }
        if state.playback != Some(playback) {
            *state = Overlap {
                playback: Some(playback),
                ..Default::default()
            };
        }
        let bytes_per_second = u64::from(frame.sample_rate)
            * u64::from(frame.channels)
            * u64::from(frame.sample_width);
        let before = state.micros;
        state.micros += frame.data.len() as u64 * 1_000_000 / bytes_per_second;
        let limit = threshold.as_micros().max(1);
        u128::from(before) < limit && u128::from(state.micros) >= limit
    }

    fn duration(&self) -> Duration {
        Duration::from_micros(self.0.lock().unwrap_or_else(|e| e.into_inner()).micros)
    }

    fn overlapping(&self) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.playback.is_some() && !state.interrupted
    }

    pub(crate) fn finish(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).finished = true;
    }
}

pub(crate) struct BackchannelGate {
    detector: Option<Arc<dyn BackchannelDetector>>,
    wait: Duration,
    deadline: Option<Instant>,
    minimum: Duration,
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
            minimum: Duration::from_millis(u64::from(c.min_speech_ms)),
            started: Instant::now(),
            local: None,
            held: Vec::new(),
        })
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(crate) fn local_wait(&self, streaming: bool) -> Duration {
        if streaming { self.wait } else { self.minimum }
    }

    pub(crate) fn received_words(&mut self) {
        if let Some(window) = &self.local {
            window
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .heard_words = true;
        }
        self.deadline = None;
    }

    pub(crate) fn duration_reached(&self, window: &SpeechWindow, playback: u64) -> bool {
        let duration = {
            let state = window.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.playback != Some(playback) || state.heard_words {
                return false;
            }
            Duration::from_micros(state.micros)
        };
        let cut = self.cut_without_words(duration);
        let mut state = window.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.playback != Some(playback) {
            return false;
        }
        state.interrupted = cut;
        cut
    }

    fn cut_without_words(&self, duration: Duration) -> bool {
        self.detector.as_ref().is_none_or(|d| {
            !d.classify(&BackchannelContext {
                transcript: None,
                speech_duration_ms: duration.as_secs_f64() * 1000.0,
                session_id: self.session_id.clone(),
                is_final: false,
                ..Default::default()
            })
            .is_backchannel
        })
    }

    pub(crate) fn timed_out(
        &mut self,
        playing: bool,
        admitted: &mut Vec<TranscriptionResult>,
    ) -> bool {
        let armed = self.deadline.take().is_some();
        let cut = armed && playing && self.cut_without_words(self.elapsed());
        if cut {
            admitted.append(&mut self.held);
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
            .map_or_else(|| self.started.elapsed(), |w| w.duration())
    }

    pub(crate) fn begin_local(&mut self, window: Arc<SpeechWindow>) {
        self.begin(Some(window.overlapping()));
        self.deadline = None;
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

    pub(crate) fn evidence<'a>(
        &self,
        result: &'a TranscriptionResult,
    ) -> std::borrow::Cow<'a, str> {
        if self.held.is_empty() || (self.local.is_some() && result.is_speech_end) {
            return (&result.text).into();
        }
        let mut words = String::new();
        for part in &self.held {
            words.push_str(part.text.trim());
            words.push(' ');
        }
        words.push_str(&result.text);
        words.into()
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
        if let Some(local) = &self.local {
            self.overlap = Some(local.overlapping());
        }
        if self.overlap != Some(true) {
            if result.is_speech_end {
                self.begin(None);
            }
            return false;
        }
        let words = self.evidence(result);
        let has_words = !words.trim().is_empty();
        let decision = self
            .detector
            .as_ref()
            .filter(|_| has_words)
            .map(|detector| {
                detector.classify(&self.context(words.to_string(), result.is_speech_end, frame))
            });
        if self.detector.is_some() && has_words {
            self.received_words();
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
            if let Some(window) = &self.local {
                window
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .interrupted = true;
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
mod tests;
