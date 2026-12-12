//! Keep stable STT segments until an overlapping utterance has a verdict.
use super::{BackchannelContext, BackchannelDetector};
use crate::voice::{AudioFrame, TranscriptionResult};
use crate::voice::{InterruptionConfig, InterruptionStrategy};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Capture and STT may work on different utterances. Share the overlap of
/// this one segment with its transcriber until its delayed final arrives.
pub(crate) struct SpeechWindow(Mutex<Overlap>);

#[derive(Default)]
struct Overlap {
    playback: Option<u64>,
    micros: u64,
    finished: bool,
    // Words or a duration verdict close the duration-only decision for this window.
    duration_decided: bool,
    interrupted: bool,
}

impl SpeechWindow {
    fn state(&self) -> std::sync::MutexGuard<'_, Overlap> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    pub(crate) fn new(playback: Option<u64>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Overlap {
            playback,
            ..Default::default()
        })))
    }

    /// A stalled microphone supplies no speech. A new speaker write gets its own clock.
    pub(crate) fn advance(&self, micros: u64, playback: u64, threshold: Duration) -> bool {
        let mut state = self.state();
        if state.finished {
            return false;
        }
        if state.playback != Some(playback) {
            *state = Overlap {
                playback: Some(playback),
                ..Default::default()
            };
        }
        state.micros = state.micros.saturating_add(micros);
        let limit = threshold.as_micros().max(1);
        // Continue offering evidence while the opening of the reply is protected.
        !state.duration_decided && u128::from(state.micros) >= limit
    }

    pub(crate) fn undecided_duration(&self, id: u64) -> Option<Duration> {
        let state = self.state();
        (state.playback == Some(id) && !state.finished && !state.duration_decided)
            .then(|| Duration::from_micros(state.micros))
    }

    fn duration(&self) -> Duration {
        Duration::from_micros(self.state().micros)
    }

    fn overlapping(&self) -> bool {
        let state = self.state();
        state.playback.is_some() && !state.interrupted
    }

    pub(crate) fn playback_id(&self) -> Option<u64> {
        self.state().playback
    }

    pub(crate) fn finished(&self) -> bool {
        self.state().finished
    }

    pub(crate) fn finish(&self) {
        self.state().finished = true;
    }
}

pub(crate) struct BackchannelGate {
    detector: Option<Arc<dyn BackchannelDetector>>,
    wait: Duration,
    combined_final: bool,
    minimum: Duration,
    session_id: String,
    overlap: Option<bool>,
    reported: bool,
    acknowledged_final: Option<(u64, String)>,
    window: Option<Arc<SpeechWindow>>,
    // Local recognition supplies one combined final. Continuous STT emits stable
    // segments followed by an endpoint, sometimes with no text in that endpoint.
    held: Vec<TranscriptionResult>,
    latest: String,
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
            acknowledged_final: None,
            wait: Duration::from_millis(u64::from(wait_ms)),
            combined_final: false,
            minimum: Duration::from_millis(u64::from(c.min_speech_ms)),
            window: None,
            held: Vec::new(),
            latest: String::new(),
        })
    }

    pub(crate) fn has_detector(&self) -> bool {
        self.detector.is_some()
    }

    pub(crate) fn classify_latest(&self) -> Option<super::BackchannelDecision> {
        let detector = self.detector.as_ref()?;
        (!self.latest.is_empty())
            .then(|| detector.classify(&self.context(self.latest.clone(), false, None)))
    }

    pub(crate) fn acknowledge_latest(&mut self) -> Option<String> {
        if self.reported {
            return None;
        }
        self.reported = true;
        Some(self.latest.clone())
    }

    pub(crate) fn take_floor(&mut self) {
        if let Some(window) = &self.window {
            window.state().interrupted = true;
        }
        self.overlap = Some(false);
    }

    pub(crate) fn local_wait(&self, streaming: bool) -> Duration {
        if streaming { self.wait } else { self.minimum }
    }

    pub(crate) fn received_echo(&mut self) {
        self.acknowledged_final = None;
        self.latest.clear();
        self.received_words();
    }

    pub(crate) fn received_words(&mut self) {
        if let Some(window) = &self.window {
            window.state().duration_decided = true;
        }
    }

    pub(crate) fn duration_reached(&self, window: &SpeechWindow, playback: u64) -> bool {
        let duration = {
            let mut state = window.state();
            if state.playback != Some(playback) || state.duration_decided {
                return false;
            }
            state.duration_decided = true;
            Duration::from_micros(state.micros)
        };
        let cut = self.cut_without_words(duration);
        let mut state = window.state();
        if state.playback != Some(playback) {
            return false;
        }
        state.interrupted = cut;
        cut
    }

    pub(crate) fn cut_without_words(&self, duration: Duration) -> bool {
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
        self.window
            .as_ref()
            .map_or(Duration::ZERO, |w| w.duration())
    }

    pub(crate) fn begin_window(&mut self, window: Arc<SpeechWindow>, combined_final: bool) {
        self.begin(Some(window.overlapping()));
        self.window = Some(window);
        self.combined_final = combined_final;
    }

    pub(crate) fn begin(&mut self, overlap: Option<bool>) {
        self.window = None;
        self.overlap = overlap;
        self.reported = false;
        self.acknowledged_final = None;
        self.held.clear();
        self.latest.clear();
        self.combined_final = false;
    }

    pub(crate) fn evidence<'a>(
        &self,
        result: &'a TranscriptionResult,
    ) -> std::borrow::Cow<'a, str> {
        if self.held.is_empty() || (self.combined_final && result.is_speech_end) {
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

    fn hold_words(
        &mut self,
        words: &str,
        result: &TranscriptionResult,
        frame: Option<&AudioFrame>,
        report: &mut Option<(String, f64, bool)>,
    ) -> bool {
        let transcript = words.trim();
        let Some(detector) = &self.detector else {
            return self.elapsed() < self.wait;
        };
        if transcript.is_empty() {
            return true;
        }
        // Local VAD sends a combined final when capture closes. A final the
        // detector already acknowledged needs no second verdict if no words followed.
        let playback = self.window.as_ref().and_then(|w| w.playback_id());
        let acknowledged = self.acknowledged_final.take();
        if result.is_speech_end
            && acknowledged.is_some_and(|(id, text)| Some(id) == playback && text == transcript)
        {
            return true;
        }
        let final_words = result.is_speech_end || (self.combined_final && result.is_final);
        let decision = detector.classify(&self.context(words.to_owned(), final_words, frame));
        self.received_words();
        if !decision.is_backchannel {
            return decision.pending && !final_words;
        }
        if self.combined_final && !result.is_speech_end {
            self.acknowledged_final = playback.map(|id| (id, transcript.to_owned()));
        }
        if !self.reported {
            *report = Some((transcript.to_owned(), decision.confidence, final_words));
            self.reported = true;
        }
        true
    }

    /// Returns true while this evidence must stay out of playback cancellation and room history.
    pub(crate) fn hold(
        &mut self,
        result: &TranscriptionResult,
        playing: bool,
        frame: Option<&AudioFrame>,
        admitted: &mut Vec<TranscriptionResult>,
        report: &mut Option<(String, f64, bool)>,
    ) -> bool {
        if self.overlap.is_none() {
            self.begin(Some(playing));
        }
        if let Some(local) = &self.window {
            self.overlap = Some(local.overlapping());
        }
        if self.has_detector() && !self.combined_final && !result.text.trim().is_empty() {
            self.latest = self.evidence(result).trim().to_owned();
        }
        if self.overlap != Some(true) {
            if !self.combined_final {
                admitted.append(&mut self.held);
            }
            if result.is_speech_end {
                self.begin(None);
            }
            return false;
        }
        let words = self.evidence(result);
        let hold = self.hold_words(&words, result, frame, report);
        if !hold {
            if !self.combined_final {
                admitted.append(&mut self.held);
            }
            self.take_floor();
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
