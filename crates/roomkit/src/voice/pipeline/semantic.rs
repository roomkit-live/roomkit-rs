//! Per-session turn accumulation. Speech and STT continue while inference runs.
use super::{TurnContext, TurnDecision, TurnDetector, TurnEntry, complete};
use crate::{
    ChannelError,
    clock::Clock,
    voice::{AudioFrame, TranscriptionResult},
};
use bytes::Bytes;
use std::{future::pending, sync::Arc, time::Duration};
use tokio::{task::JoinHandle, time::Instant};

pub(super) enum Wake {
    Judged(TurnDecision),
    Silence,
}
pub(crate) struct SemanticTurns {
    detector: Arc<dyn TurnDetector>,
    context: TurnContext,
    parts: Vec<TranscriptionResult>,
    wait: Duration,
    clock: Arc<dyn Clock>,
    deadline: Option<Instant>,
    quiet_wait: Duration,
    speaking: bool,
    awaiting_stt: usize,
    job: Option<JoinHandle<Result<TurnDecision, ChannelError>>>,
    judged_entries: usize,
    judgments: Arc<tokio::sync::RwLock<()>>,
}
impl SemanticTurns {
    pub(crate) fn new(
        detector: Arc<dyn TurnDetector>,
        session: String,
        wait_ms: u32,
        clock: Arc<dyn Clock>,
        judgments: Arc<tokio::sync::RwLock<()>>,
    ) -> Self {
        let wait = Duration::from_millis(u64::from(wait_ms));
        Self {
            detector,
            context: TurnContext {
                session_id: session,
                ..Default::default()
            },
            parts: Vec::new(),
            wait,
            clock,
            deadline: None,
            quiet_wait: wait,
            speaking: false,
            awaiting_stt: 0,
            job: None,
            judged_entries: 0,
            judgments,
        }
    }

    pub(super) fn start(&mut self) {
        self.speaking = true;
    }
    pub(super) fn end(&mut self, transcribing: bool) {
        self.speaking = false;
        self.awaiting_stt += usize::from(transcribing);
        if self.deadline.is_some() {
            self.deadline = Some(self.clock.now() + self.quiet_wait);
        }
    }
    pub(super) fn recognized(&mut self) {
        self.awaiting_stt = self.awaiting_stt.saturating_sub(1);
    }
    fn idle(&self) -> bool {
        !self.speaking && self.awaiting_stt == 0
    }

    pub(super) fn append(
        &mut self,
        words: TranscriptionResult,
        frame: Option<AudioFrame>,
    ) -> Result<(), ChannelError> {
        if self.parts.len() >= 256 {
            return Err("too many utterances in an unfinished voice turn".into());
        }
        let duration = frame
            .as_ref()
            .map(|f| {
                u32::try_from(f.data.len()).map(|n| {
                    1000.0 * f64::from(n) / (f64::from(f.sample_rate) * f64::from(f.channels) * 2.0)
                })
            })
            .transpose()?;
        self.context.speech_duration_ms = duration.unwrap_or_default();
        if let Some(frame) = frame {
            self.append_audio(&frame);
        }
        self.context.transcript.clone_from(&words.text);
        self.context.is_final = true;
        self.context.conversation_history.push(TurnEntry {
            text: words.text.clone(),
            role: Some("user".into()),
            duration_ms: duration,
        });
        self.parts.push(words);
        self.deadline = None;
        if self.job.is_none() {
            self.judge();
        }
        Ok(())
    }
    fn append_audio(&mut self, frame: &AudioFrame) {
        // Keep the same one-MiB history as the Python pipeline.
        const LIMIT: usize = 1_048_576;
        let bytes = &frame.data;
        let mono: Bytes = if frame.channels == 2 {
            let offset = bytes.len().saturating_sub(2 * LIMIT);
            bytes
                .slice(offset..)
                .as_chunks::<4>()
                .0
                .iter()
                .flat_map(|&[a, b, c, d]| {
                    let (l, r) = (i16::from_le_bytes([a, b]), i16::from_le_bytes([c, d]));
                    l.midpoint(r).to_le_bytes()
                })
                .collect()
        } else if bytes.len() > LIMIT {
            Bytes::copy_from_slice(&bytes.slice(bytes.len() - LIMIT..))
        } else {
            bytes.clone()
        };
        let prev = self.context.audio_bytes.take().unwrap_or_default();
        let keep = prev.len().min(LIMIT - mono.len());
        self.context.audio_bytes = Some(if keep == 0 {
            mono
        } else {
            [prev.slice(prev.len() - keep..).as_ref(), mono.as_ref()]
                .concat()
                .into()
        });
        self.context.audio_sample_rate = frame.sample_rate;
    }
    fn judge(&mut self) {
        self.judged_entries = self.parts.len();
        let detector = Arc::clone(&self.detector);
        let permit = Arc::clone(&self.judgments).try_read_owned();
        let context = self.context.clone();
        self.job = Some(tokio::task::spawn_blocking(move || {
            let _active = permit?;
            let start = Instant::now();
            let decision = detector.evaluate(&context)?;
            tracing::debug!(target:"roomkit::voice::turn", detector=detector.name(), complete=decision.is_complete,
                confidence=decision.confidence, inference_ms=start.elapsed().as_millis(), "Local turn decision");
            Ok(decision)
        }));
    }
    pub(super) async fn wake(&mut self) -> Result<Wake, ChannelError> {
        if let Some(job) = self.job.as_mut() {
            return Ok(Wake::Judged(job.await??));
        }
        if let Some(deadline) = self.deadline {
            let remaining = deadline.saturating_duration_since(self.clock.now());
            if !remaining.is_zero() {
                self.clock.sleep(remaining).await;
            }
            if self.idle() {
                return Ok(Wake::Silence);
            }
            // Speech or its pending transcript keeps the turn open. Its next
            // recognition event wakes the duplex loop and rechecks the wait.
        }
        pending().await
    }
    pub(super) fn decide(&mut self, wake: Wake) -> Option<(bool, f64)> {
        let Wake::Judged(decision) = wake else {
            tracing::debug!(target: "roomkit::voice::turn", wait_ms = self.quiet_wait.as_millis(),
                "Local turn released after silence");
            return Some((true, 0.0));
        };
        self.job = None;
        if self.parts.len() != self.judged_entries {
            self.judge();
            return None;
        }
        if decision.is_complete && self.idle() {
            return Some((true, decision.confidence));
        }
        self.quiet_wait = decision
            .suggested_wait_ms
            .filter(|ms| ms.is_finite() && *ms >= 0.0)
            .and_then(|ms| Duration::try_from_secs_f64(ms / 1000.0).ok())
            .filter(|d| self.clock.now().checked_add(*d).is_some())
            .unwrap_or(self.wait);
        self.deadline = Some(self.clock.now() + self.quiet_wait);
        if decision.is_complete {
            None
        } else {
            Some((false, decision.confidence))
        }
    }
    pub(super) fn words(&self) -> String {
        self.parts
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    }
    pub(super) fn speaker_changed(&self, next: &TranscriptionResult) -> bool {
        self.parts
            .last()
            .is_some_and(|part| part.speaker() != next.speaker())
    }
    pub(super) fn take(&mut self) -> Option<TranscriptionResult> {
        self.deadline = None;
        if let Some(job) = self.job.take() {
            job.abort();
        }
        self.context.conversation_history.clear();
        self.context.audio_bytes = None;
        self.context.transcript.clear();
        (!self.parts.is_empty()).then(|| complete(std::mem::take(&mut self.parts)))
    }
    pub(super) fn finish_input(&mut self) {
        self.speaking = false;
        self.awaiting_stt = 0;
    }
    pub(super) fn has_words(&self) -> bool {
        !self.parts.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Complete;
    impl TurnDetector for Complete {
        fn name(&self) -> &'static str {
            "complete"
        }
        fn evaluate(&self, _: &TurnContext) -> Result<TurnDecision, ChannelError> {
            Ok(TurnDecision::new(true))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn speech_during_judgment_holds_completion_until_its_late_transcript()
    -> Result<(), ChannelError> {
        let mut gate = SemanticTurns::new(
            Arc::new(Complete),
            "one".into(),
            20,
            Arc::new(crate::clock::TokioClock),
            Arc::default(),
        );
        gate.append(TranscriptionResult::new("first"), None)?;
        gate.start();
        let wake = gate.wake().await?;
        assert!(gate.decide(wake).is_none());
        gate.end(true);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), gate.wake())
                .await
                .is_err()
        );
        gate.recognized();
        gate.append(TranscriptionResult::new("more"), None)?;
        let wake = gate.wake().await?;
        assert_eq!(gate.decide(wake), Some((true, 1.0)));
        assert_eq!(gate.take().unwrap().text, "first more");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_onset_releases_the_original_words_after_silence() -> Result<(), ChannelError>
    {
        let mut gate = SemanticTurns::new(
            Arc::new(Complete),
            "one".into(),
            20,
            Arc::new(crate::clock::TokioClock),
            Arc::default(),
        );
        gate.append(TranscriptionResult::new("first"), None)?;
        gate.start();
        let wake = gate.wake().await?;
        assert!(gate.decide(wake).is_none());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), gate.wake())
                .await
                .is_err()
        );
        gate.end(false);
        let wake = gate.wake().await?;
        assert_eq!(gate.decide(wake), Some((true, 0.0)));
        assert_eq!(gate.take().unwrap().text, "first");
        Ok(())
    }
    #[derive(Debug)]
    struct Incomplete(Option<f64>);
    impl TurnDetector for Incomplete {
        fn name(&self) -> &'static str {
            "incomplete"
        }
        fn evaluate(&self, _: &TurnContext) -> Result<TurnDecision, ChannelError> {
            Ok(TurnDecision {
                suggested_wait_ms: self.0,
                ..TurnDecision::new(false)
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_silence_scenario_uses_the_suggested_or_default_wait() -> Result<(), ChannelError>
    {
        let scenario: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../conformance/scenarios/voice/an-incomplete-turn-is-routed-once-its-wait-passes-in-silence.json"
        ))?;
        for step in scenario["steps"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["call"] == "voice.open")
        {
            let room = step["room_id"].as_str().unwrap();
            let wait: u32 = serde_json::from_value(step["turn_incomplete_wait_ms"].clone())?;
            let suggested = step["turn_decisions"][0]["suggested_wait_ms"].as_f64();
            let mut gate = SemanticTurns::new(
                Arc::new(Incomplete(suggested)),
                room.into(),
                wait,
                Arc::new(crate::clock::TokioClock),
                Arc::default(),
            );
            let text = step["transcripts"][0].as_str().unwrap();
            gate.append(TranscriptionResult::new(text), None)?;
            let wake = gate.wake().await?;
            assert_eq!(gate.decide(wake), Some((false, 1.0)));
            let start = Instant::now();
            let wake = gate.wake().await?;
            assert_eq!(start.elapsed(), Duration::from_millis(50));
            assert_eq!(gate.decide(wake), Some((true, 0.0)));
            assert_eq!(
                gate.take().unwrap().text,
                scenario["expect"]["timeline"][room][0]["content"]["body"]
            );
        }
        Ok(())
    }
}
