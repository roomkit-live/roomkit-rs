//! Coordinate one continuous STT stream with inference and interruptible playback.
use crate::{ChannelError, voice::TranscriptionResult};
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use std::{collections::VecDeque, future::Future, time::Duration};
use tokio::time::Instant;

/// Turn assembly for a cascaded voice session. The same stream stays open during playback.
pub struct DuplexTurns<'a> {
    observer: Option<Box<dyn TurnObserver + 'a>>,
    stream: BoxStream<'a, Result<Recognition, ChannelError>>,
    segments: Vec<TranscriptionResult>,
    ready: VecDeque<TranscriptionResult>,
    ended: bool,
    pending_echo: bool,
    echo_segments: Vec<TranscriptionResult>,
    tail: Option<(String, Instant)>,
}

pub(crate) enum Recognition {
    Words(TranscriptionResult),
    // Stable words can confirm an interruption before the local utterance ends.
    StableEvidence(TranscriptionResult),
    StreamEnded,
}

pub(crate) trait TurnObserver: Send + Sync {
    fn echo_reference(&self, pending: bool) -> Option<String>;
    fn caller_spoke(&self) {}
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
            observer: None,
            stream,
            segments: Vec::new(),
            ready: VecDeque::new(),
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
        Ok(self.next_transcript().await?.map(|result| result.text))
    }

    pub(crate) async fn next_transcript(
        &mut self,
    ) -> Result<Option<TranscriptionResult>, ChannelError> {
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

    async fn receive(
        &mut self,
        playing: Option<&str>,
        guard: impl Fn() -> bool,
    ) -> Result<bool, ChannelError> {
        let Some(result) = self.stream.try_next().await? else {
            self.ended = true;
            if !self.segments.is_empty() {
                return Err("recognition ended before the speech boundary".into());
            }
            return Ok(false);
        };
        let (result, evidence_only) = match result {
            Recognition::Words(words) => (words, false),
            Recognition::StableEvidence(words) => (words, true),
            Recognition::StreamEnded => {
                self.pending_echo = false;
                self.echo_segments.clear();
                self.segments.clear();
                self.tail = None;
                return Ok(false);
            }
        };
        let reference = self
            .observer
            .as_ref()
            .and_then(|o| o.echo_reference(self.pending_echo && !result.is_speech_start));
        if self.observer.is_some() && self.pending_echo && reference.is_none() {
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        let human = self.accept(
            &result,
            reference.as_deref().or_else(|| playing.filter(|_| guard())),
            evidence_only,
        )?;
        if human && let Some(observer) = &self.observer {
            observer.caller_spoke();
            if !evidence_only && !result.is_speech_end && !result.text.trim().is_empty() {
                observer.partial(&result).await;
            }
        }
        Ok(human)
    }

    fn accept(
        &mut self,
        result: &TranscriptionResult,
        playing: Option<&str>,
        evidence_only: bool,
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
        let echoed = reference.is_some_and(|reply| echoes(text, reply, !result.is_final));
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
            self.ready
                .push_back(complete(std::mem::take(&mut self.segments)));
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
                .accept(&result("deja", false, false, false), Some("Déjà là"), false)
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
            .accept(&result("hello", false, false, false), Some("hello"), false)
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
