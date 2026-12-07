//! Coordinate one continuous STT stream with inference and interruptible playback.
use super::SemanticTurns;
use crate::{
    ChannelError,
    voice::{AudioFrame, TranscriptionResult},
};
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use std::{collections::VecDeque, future::Future, time::Duration};
use tokio::time::Instant;

/// Turn assembly for a cascaded voice session. The same stream stays open during playback.
pub struct DuplexTurns<'a> {
    pub(crate) semantic: Option<SemanticTurns>,
    pub(crate) backchannel: Option<super::backchannel::BackchannelGate>,
    input_closed: bool,
    observer: Option<Box<dyn TurnObserver + 'a>>,
    stream: BoxStream<'a, Result<Recognition, ChannelError>>,
    segments: Vec<TranscriptionResult>,
    ready: VecDeque<(Option<u64>, TranscriptionResult)>,
    pub(crate) speaker_epoch: Option<u64>,
    ended: bool,
    pending_echo: bool,
    echo_segments: Vec<TranscriptionResult>,
    tail: Option<(String, Instant)>,
}

pub(crate) enum Recognition {
    Words(TranscriptionResult),
    LocalEnd(bool),
    // Local capture can detect the next utterance while the previous STT final is in flight.
    LocalOnset(bool),
    SpeechDuration(std::sync::Arc<super::backchannel::SpeechWindow>, u64),
    SegmentStarted(std::sync::Arc<super::backchannel::SpeechWindow>, bool),
    LocalFinal(TranscriptionResult, Option<AudioFrame>),
    // Stable words can confirm an interruption before the local utterance ends.
    StableEvidence(TranscriptionResult),
    StreamEnded,
}

pub(crate) trait TurnObserver: Send + Sync {
    fn echo_reference(&self, pending: bool) -> Option<String>;
    fn playback_id(&self) -> Option<u64> {
        None
    }
    fn playing(&self) -> bool {
        false
    }
    fn backchannel(&self, _text: String, _confidence: f64) -> crate::voice::VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    fn caller_spoke(&self) {}
    fn decision(
        &self,
        _complete: bool,
        _text: String,
        _confidence: f64,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }
    fn partial<'a>(
        &'a self,
        result: &'a TranscriptionResult,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

impl std::fmt::Debug for DuplexTurns<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuplexTurns")
            .field("queued", &self.ready.len())
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl<'a> DuplexTurns<'a> {
    /// Take ownership of an already configured recognizer stream.
    pub fn new(stream: BoxStream<'a, Result<TranscriptionResult, ChannelError>>) -> Self {
        Self::from_stream(stream.map_ok(Recognition::Words).boxed())
    }

    pub(crate) fn from_stream(stream: BoxStream<'a, Result<Recognition, ChannelError>>) -> Self {
        Self {
            semantic: None,
            backchannel: None,
            input_closed: false,
            observer: None,
            stream,
            segments: Vec::new(),
            ready: VecDeque::new(),
            speaker_epoch: None,
            ended: false,
            pending_echo: false,
            echo_segments: Vec::new(),
            tail: None,
        }
    }

    pub(crate) fn observe(&mut self, observer: impl TurnObserver + 'a) {
        self.observer = Some(Box::new(observer));
    }

    /// Read the next complete utterance, including words received during a reply.
    ///
    /// # Errors
    /// Recognition failed or the stream ended before its final speech boundary.
    pub async fn next_turn(&mut self) -> Result<Option<String>, ChannelError> {
        Ok(self.next_transcript().await?.map(|(_, result)| result.text))
    }

    pub(crate) async fn next_transcript(
        &mut self,
    ) -> Result<Option<(Option<u64>, TranscriptionResult)>, ChannelError> {
        loop {
            if let Some(turn) = self.ready.pop_front() {
                return Ok(Some(turn));
            }
            if self.ended {
                return Ok(None);
            }
            self.receive(None, || false).await?;
        }
    }

    /// Keep transcribing while a model finishes its committed turn. The flag reports
    /// whether new speech superseded that answer before it could be played.
    ///
    /// # Errors
    /// The model or recognizer failed, or the speaker got too far ahead.
    pub async fn during_reply<T>(
        &mut self,
        reply: impl Future<Output = Result<T, ChannelError>>,
    ) -> Result<(T, bool), ChannelError> {
        tokio::pin!(reply);
        let mut superseded = !self.ready.is_empty() || !self.segments.is_empty();
        loop {
            tokio::select! {
                result = &mut reply => return Ok((result?, superseded)),
                result = self.receive(None, || false), if !self.ended => superseded |= result?,
            }
        }
    }

    /// Play until drained or until the listener speaks. Returning true drops the
    /// synthesis future; the caller must flush the device queue before playing more.
    /// With a loudspeaker, confirm that the recognized words differ from the reply.
    ///
    /// # Errors
    /// The recognizer or playback failed.
    pub async fn during_playback(
        &mut self,
        text: &str,
        guard_echo: impl Fn() -> bool,
        playback: impl Future<Output = Result<(), ChannelError>>,
    ) -> Result<bool, ChannelError> {
        tokio::pin!(playback);
        loop {
            tokio::select! {
                result = &mut playback => {
                    result?;
                    if guard_echo() {
                        self.tail = Some((text.to_owned(), Instant::now() + Duration::from_millis(600)));
                    }
                    return Ok(false);
                }
                result = self.receive(Some(text), &guard_echo), if !self.ended => {
                    if result? { return Ok(true); }
                }
            }
        }
    }

    async fn next_event(&mut self) -> Result<Option<Recognition>, ChannelError> {
        let event = if let Some(gate) = self.semantic.as_mut() {
            if self.input_closed && !gate.has_words() {
                self.ended = true;
                return Ok(None);
            }
            tokio::select! {
                biased;
                event = self.stream.try_next(), if !self.input_closed => event?,
                wake = gate.wake() => {
                    if let Some((complete, confidence)) = gate.decide(wake?) {
                        let text = gate.words();
                        if complete && let Some(words) = gate.take() {
                            self.queue_segments(words)?;
                        }
                        if let Some(observer) = &self.observer {
                            observer.decision(complete, text, confidence).await;
                        }
                    }
                    return Ok(None);
                }
            }
        } else {
            self.stream.try_next().await?
        };
        if event.is_none() {
            self.input_closed = true;
            if !self.segments.is_empty() {
                return Err("recognition ended before the speech boundary".into());
            }
            if let Some(gate) = self.semantic.as_mut() {
                gate.finish_input();
            }
            self.ended = !self.semantic.as_ref().is_some_and(SemanticTurns::has_words);
        }
        Ok(event)
    }

    async fn receive(
        &mut self,
        playing: Option<&str>,
        guard: impl Fn() -> bool,
    ) -> Result<bool, ChannelError> {
        let event = self.next_event().await?;
        let Some(result) = event else {
            return Ok(false);
        };
        let playing_now = self
            .observer
            .as_ref()
            .map_or(playing.is_some(), |o| o.playing());
        let (result, evidence_only, frame) = match result {
            Recognition::SegmentStarted(window, combined_final) => {
                if let Some(gate) = &mut self.backchannel {
                    gate.begin_window(window, combined_final);
                }
                return Ok(false);
            }
            Recognition::SpeechDuration(window, id) => {
                let cut = self.observer.as_ref().and_then(|o| o.playback_id()) == Some(id)
                    && self
                        .backchannel
                        .as_ref()
                        .is_some_and(|gate| gate.duration_reached(&window, id));
                if cut && let Some(o) = &self.observer {
                    o.caller_spoke();
                }
                return Ok(cut);
            }
            Recognition::LocalOnset(overlap) => {
                if let Some(gate) = self.semantic.as_mut() {
                    gate.start();
                }
                if self.backchannel.is_some() {
                    if !overlap && let Some(observer) = &self.observer {
                        observer.caller_spoke();
                    }
                    return Ok(!overlap);
                }
                let onset = TranscriptionResult {
                    is_speech_start: true,
                    is_final: false,
                    ..TranscriptionResult::new("")
                };
                (onset, false, None)
            }
            Recognition::Words(words) => {
                if let Some(gate) = self.semantic.as_mut() {
                    if words.is_speech_start {
                        gate.start();
                    }
                    if words.is_speech_end {
                        gate.end(false);
                    }
                }
                (words, false, None)
            }
            Recognition::LocalEnd(due) => {
                if let Some(gate) = self.semantic.as_mut() {
                    gate.end(due);
                }
                return Ok(false);
            }
            Recognition::LocalFinal(words, frame) => {
                if let Some(gate) = self.semantic.as_mut() {
                    gate.recognized();
                }
                (words, false, frame)
            }
            Recognition::StableEvidence(words) => (words, true, None),
            Recognition::StreamEnded => {
                if let Some(epoch) = self.speaker_epoch {
                    if let Some(words) = self.semantic.as_mut().and_then(SemanticTurns::take) {
                        self.queue_segments(words)?;
                    }
                    self.speaker_epoch = Some(epoch + 1);
                }
                if let Some(gate) = self.backchannel.as_mut() {
                    gate.begin(None);
                }
                if let Some(gate) = self.semantic.as_mut() {
                    gate.end(false);
                }
                self.pending_echo = false;
                self.echo_segments.clear();
                self.segments.clear();
                self.tail = None;
                return Ok(false);
            }
        };
        self.recognized(
            result,
            evidence_only,
            frame,
            playing_now,
            playing.filter(|_| guard()),
        )
        .await
    }

    async fn recognized(
        &mut self,
        result: TranscriptionResult,
        evidence_only: bool,
        frame: Option<AudioFrame>,
        playing_now: bool,
        guarded_reply: Option<&str>,
    ) -> Result<bool, ChannelError> {
        let reference = self
            .observer
            .as_ref()
            .and_then(|o| o.echo_reference(self.pending_echo && !result.is_speech_start));
        if self.observer.is_some() && self.pending_echo && reference.is_none() {
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        let reference = reference.as_deref().or(guarded_reply);
        let mut report = None;
        let evidence = self.backchannel.as_ref().map(|gate| gate.evidence(&result));
        let combined = matches!(evidence, Some(std::borrow::Cow::Owned(_)));
        let echo_text = evidence.as_deref().unwrap_or(&result.text);
        let echoed = reference
            .or_else(|| {
                self.tail
                    .as_ref()
                    .filter(|(_, until)| *until > Instant::now())
                    .map(|(t, _)| t.as_str())
            })
            .is_some_and(|r| echoes(echo_text.trim(), r, !result.is_final));
        let held = self.backchannel.as_mut().is_some_and(|gate| {
            if echoed {
                gate.received_words();
                if result.is_speech_end {
                    gate.begin(None);
                }
                return false;
            }
            gate.hold(
                &result,
                playing_now,
                frame.as_ref(),
                &mut self.segments,
                &mut report,
            )
        });
        if held {
            if result.is_speech_end {
                self.pending_echo = false;
                self.echo_segments.clear();
            }
            if let Some((text, confidence)) = report
                && !reference.is_some_and(|r| echoes(&text, r, !result.is_speech_end))
                && let Some(observer) = &self.observer
            {
                observer.backchannel(text, confidence).await?;
            }
            return Ok(false);
        }
        let human = self.accept_with_echo(
            &result,
            reference,
            evidence_only,
            frame,
            combined.then_some(echoed),
        )?;
        if human && let Some(observer) = &self.observer {
            observer.caller_spoke();
            if !evidence_only && !result.is_speech_end && !result.text.trim().is_empty() {
                observer.partial(&result).await;
            }
        }
        Ok(human)
    }

    fn queue_segments(&mut self, mut words: TranscriptionResult) -> Result<(), ChannelError> {
        if self.speaker_epoch.is_some() && !words.segments.is_empty() {
            for segment in std::mem::take(&mut words.segments) {
                if segment.text.trim().is_empty() {
                    continue;
                }
                if self.ready.len() >= 16 {
                    return Err("voice agent could not keep up with incoming turns".into());
                }
                let mut turn = TranscriptionResult::new(segment.text.clone());
                turn.language.clone_from(&words.language);
                turn.segments.push(segment);
                turn.is_speech_end = true;
                self.ready.push_back((self.speaker_epoch, turn));
            }
        } else {
            self.ready.push_back((self.speaker_epoch, words));
        }
        Ok(())
    }

    #[cfg(test)]
    fn accept(
        &mut self,
        result: &TranscriptionResult,
        playing: Option<&str>,
        evidence_only: bool,
        frame: Option<AudioFrame>,
    ) -> Result<bool, ChannelError> {
        self.accept_with_echo(result, playing, evidence_only, frame, None)
    }

    fn accept_with_echo(
        &mut self,
        result: &TranscriptionResult,
        playing: Option<&str>,
        evidence_only: bool,
        frame: Option<AudioFrame>,
        known_echo: Option<bool>,
    ) -> Result<bool, ChannelError> {
        let text = result.text.trim();
        if result.is_speech_start {
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        // A delayed final belongs to the same echo even after the speaker has drained.
        if !self.pending_echo
            && self
                .tail
                .as_ref()
                .is_some_and(|(_, until)| Instant::now() >= *until)
        {
            self.tail = None;
        }
        let reference = playing.or_else(|| self.tail.as_ref().map(|(s, _)| s.as_str()));
        let echoed = known_echo.unwrap_or_else(|| {
            reference.is_some_and(|reply| echoes(text, reply, !result.is_final))
        });
        let speech =
            (!text.is_empty() && !echoed) || (result.is_speech_start && reference.is_none());
        if echoed {
            self.pending_echo = true;
            if !evidence_only && (result.is_final || result.is_speech_end) {
                self.echo_segments.push(result.clone());
            }
        } else if speech {
            // A caller can begin with the same words as the reply. Keep these once
            // the rest of this utterance distinguishes it from speaker feedback.
            self.segments.append(&mut self.echo_segments);
            self.pending_echo = false;
            self.tail = None;
            if !evidence_only && !text.is_empty() && (result.is_final || result.is_speech_end) {
                self.segments.push(result.clone());
            }
        }
        if result.is_speech_end {
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        if result.is_speech_end && !self.segments.is_empty() {
            if self.ready.len() >= 16 {
                return Err("voice agent could not keep up with incoming turns".into());
            }
            let words = complete(std::mem::take(&mut self.segments));
            if let Some(gate) = self.semantic.as_mut() {
                gate.append(words, frame)?;
            } else {
                self.queue_segments(words)?;
            }
        }
        Ok(speech)
    }
}

pub(crate) fn complete(parts: Vec<TranscriptionResult>) -> TranscriptionResult {
    let mut result = TranscriptionResult::new(
        parts
            .iter()
            .map(|p| p.text.trim())
            .collect::<Vec<_>>()
            .join(" "),
    );
    result.is_speech_end = true;
    for part in parts {
        result.language = part.language;
        result.confidence = part.confidence;
        result.words.extend(part.words);
        result.segments.extend(part.segments);
    }
    result
}

fn echoes(heard: &str, reply: &str, interim: bool) -> bool {
    fn words(text: &str) -> Vec<String> {
        use unicode_normalization::{UnicodeNormalization, char::canonical_combining_class};
        let folded: String = roomkit_core::rules::casefold(text)
            .nfkd()
            .filter(|&c| canonical_combining_class(c) == 0)
            .collect();
        folded
            .split(|c: char| !c.is_alphanumeric())
            .filter(|w| !w.is_empty())
            .map(str::to_owned)
            .collect()
    }
    let heard = words(heard);
    let Some((last, prefix)) = heard.split_last() else {
        return false;
    };
    // As in Python voice.interruption.echoes, a lone "stop" must cut "stopped".
    // Only accept an unfinished echoed word after a complete matching word.
    words(reply).windows(heard.len()).any(|part| {
        part.split_last().is_some_and(|(end, whole)| {
            whole == prefix
                && (end == last || (interim && !prefix.is_empty() && end.starts_with(last)))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{StreamExt, stream};
    fn results(events: Vec<TranscriptionResult>) -> DuplexTurns<'static> {
        DuplexTurns::new(stream::iter(events.into_iter().map(Ok)).boxed())
    }
    fn result(text: &str, final_: bool, start: bool, end: bool) -> TranscriptionResult {
        TranscriptionResult {
            is_final: final_,
            is_speech_start: start,
            is_speech_end: end,
            ..TranscriptionResult::new(text)
        }
    }
    #[tokio::test]
    async fn a_caller_cuts_playback_before_the_endpoint_and_keeps_the_first_words() {
        let mut turns = results(vec![
            result("", false, true, false),
            result("one tw", false, false, false),
            result("one two", true, false, true),
            result("", false, true, false),
            result("wait", false, false, false),
            result("wait", true, false, false),
            result("say hello", true, false, true),
        ]);
        assert!(
            turns
                .during_playback("One two three", || true, std::future::pending())
                .await
                .unwrap()
        );
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("wait say hello")
        );
        assert!(turns.next_turn().await.unwrap().is_none());
    }
    #[tokio::test]
    async fn headphones_interrupt_on_onset_and_an_empty_boundary_is_no_turn() {
        let mut turns = results(vec![
            result("", true, false, true),
            result("", false, true, false),
            result("one", true, false, false),
            result("two", true, false, false),
            result("", false, false, true),
        ]);
        assert!(
            turns
                .during_playback("unrelated", || false, std::future::pending())
                .await
                .unwrap()
        );
        assert_eq!(turns.next_turn().await.unwrap().as_deref(), Some("one two"));
        assert!(turns.next_turn().await.unwrap().is_none());
    }
    #[tokio::test]
    async fn matching_words_before_first_render_are_human_speech() {
        let mut turns = results(vec![result("merci", true, false, true)]);
        assert!(
            turns
                .during_playback("Merci beaucoup", || false, std::future::pending())
                .await
                .unwrap()
        );
        assert_eq!(turns.next_turn().await.unwrap().as_deref(), Some("merci"));
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_echo_final_is_discarded_after_playback() {
        let mut turns = results(vec![
            result("déjà", true, false, true),
            result("continue", true, false, true),
        ]);
        assert!(
            !turns
                .accept(
                    &result("deja", false, false, false),
                    Some("Déjà là"),
                    false,
                    None
                )
                .unwrap()
        );
        // Drain before the endpointed recognition of that last block arrives.
        let mut live = std::mem::replace(&mut turns.stream, stream::pending().boxed());
        assert!(
            !turns
                .during_playback("Déjà là", || true, async { Ok(()) })
                .await
                .unwrap()
        );
        std::mem::swap(&mut turns.stream, &mut live);
        tokio::time::advance(Duration::from_millis(900)).await;
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("continue")
        );
    }

    #[tokio::test]
    async fn a_segment_shared_with_the_answer_is_kept_when_the_caller_continues() {
        let mut turns = results(vec![
            result("oui", true, false, false),
            result("mais attends", true, false, true),
        ]);
        assert!(
            turns
                .during_playback("Oui bien sûr", || true, std::future::pending())
                .await
                .unwrap()
        );
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("oui mais attends")
        );
    }

    #[tokio::test]
    async fn a_held_ack_and_a_final_matching_part_of_the_reply_form_one_interruption() {
        use crate::voice::{InterruptionConfig, InterruptionStrategy, PhraseBackchannelDetector};
        let mut turns = results(vec![
            result("Okay", true, false, false),
            result("the window", true, false, true),
        ]);
        turns.backchannel = super::super::backchannel::BackchannelGate::configured(
            &InterruptionConfig {
                strategy: InterruptionStrategy::Semantic,
                ..Default::default()
            },
            Some(std::sync::Arc::new(PhraseBackchannelDetector::default())),
            "call".into(),
        );
        assert!(
            turns
                .during_playback("Open the window", || true, std::future::pending())
                .await
                .unwrap()
        );
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("Okay the window")
        );
    }

    #[tokio::test]
    async fn a_new_recognition_stream_does_not_inherit_the_previous_echo_verdict() {
        struct Echo;
        impl TurnObserver for Echo {
            fn echo_reference(&self, pending: bool) -> Option<String> {
                pending.then(|| "hello".to_owned())
            }
            fn partial<'a>(
                &'a self,
                _: &'a TranscriptionResult,
            ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
        }
        let events = stream::iter([
            Ok(Recognition::StreamEnded),
            Ok(Recognition::Words(result("hello", true, false, true))),
        ]);
        let mut turns = DuplexTurns::from_stream(events.boxed());
        turns.observe(Echo);
        turns
            .accept(
                &result("hello", false, false, false),
                Some("hello"),
                false,
                None,
            )
            .unwrap();
        assert_eq!(turns.next_turn().await.unwrap().as_deref(), Some("hello"));
    }

    #[test]
    fn a_single_stop_differs_from_stopped_even_in_an_interim() {
        assert!(!echoes("stop", "it stopped", true));
        assert!(echoes("it stop", "it stopped", true));
    }

    #[tokio::test]
    async fn local_stable_words_can_cut_playback_before_the_full_turn() {
        let events = stream::iter([
            Ok(Recognition::StableEvidence(result(
                "the answer",
                true,
                false,
                false,
            ))),
            Ok(Recognition::StableEvidence(result(
                "stop", true, false, false,
            ))),
            Ok(Recognition::Words(result("stop please", true, false, true))),
        ]);
        let mut turns = DuplexTurns::from_stream(events.boxed());
        assert!(!turns.receive(Some("the answer"), || true).await.unwrap());
        assert!(
            turns
                .during_playback("the answer", || true, std::future::pending())
                .await
                .unwrap()
        );
        assert!(turns.ready.is_empty());
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("stop please")
        );
        assert!(turns.next_turn().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_stream_failure_never_commits_an_unfinished_turn() {
        let mut turns = results(vec![result("unfinished", true, false, false)]);
        assert!(turns.next_turn().await.is_err());
    }
}
