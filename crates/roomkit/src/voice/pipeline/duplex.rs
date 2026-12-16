//! Coordinate one continuous STT stream with inference and interruptible playback.
mod attribution;
use super::SemanticTurns;
use crate::{
    ChannelError,
    voice::{AudioFrame, TranscriptionEvent, TranscriptionResult, VoiceFuture},
};
pub(crate) use attribution::CompletedTurn;
use attribution::{AttributionFuture, Utterance};
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use std::{collections::VecDeque, future::Future, time::Duration};
use tokio::time::Instant;

/// Turn assembly for a cascaded voice session. The same stream stays open during playback.
pub struct DuplexTurns<'a> {
    pub(crate) semantic: Option<SemanticTurns>,
    pub(crate) backchannel: Option<super::backchannel::BackchannelGate>,
    input_closed: bool,
    interrupted_direct: Option<u64>,
    vad_cut: Option<u64>,
    speech_window: Option<std::sync::Arc<super::backchannel::SpeechWindow>>,
    observer: Option<Box<dyn TurnObserver + 'a>>,
    stream: BoxStream<'a, Result<Recognition, ChannelError>>,
    segments: Vec<TranscriptionResult>,
    ready: VecDeque<CompletedTurn>,
    pending_attribution: Option<TranscriptionEvent>,
    awaiting_hooks: VecDeque<Utterance>,
    boundary_speaker: Option<super::PipelineSpeaker>,
    pub(crate) speaker_epoch: Option<u64>,
    heard_alone: std::collections::HashSet<String>,
    onset_replies: VecDeque<Option<String>>,
    ended: bool,
    pending_echo: bool,
    echo_segments: Vec<TranscriptionResult>,
    tail: Option<(String, Instant)>,
}

#[derive(Clone, Copy)]
struct CapturePlayback {
    playing_now: bool,
    target: Option<u64>,
}

pub(crate) enum Recognition {
    Words(TranscriptionResult),
    PipelineBoundary(TranscriptionResult, Option<super::PipelineSpeaker>),
    LocalEnd {
        transcribing: bool,
        ended_at: Option<Instant>,
    },
    // Local capture can detect the next utterance while the previous STT final is in flight.
    LocalOnset {
        playback: Option<u64>,
        held: bool,
    },
    TransportReport(std::sync::Arc<super::backchannel::WordReports>),
    LoudAudio(u64, Duration),
    SpeechDuration(std::sync::Arc<super::backchannel::SpeechWindow>, u64),
    SegmentStarted(std::sync::Arc<super::backchannel::SpeechWindow>, bool),
    LocalFinal(TranscriptionResult, Option<AudioFrame>),
    // The transcription hook has already judged this continuation.
    Resumed(Vec<CompletedTurn>, Option<AudioFrame>, bool),
    // Stable words can confirm an interruption before the local utterance ends.
    StableEvidence(TranscriptionResult),
    StreamEnded,
}

pub(crate) trait TurnObserver: Send + Sync {
    fn holding_reply(&self) -> bool {
        false
    }
    fn attribute(
        &self,
        _words: &TranscriptionResult,
        _epoch: Option<u64>,
    ) -> Option<AttributionFuture> {
        None
    }
    fn echo_reference(&self, pending: bool) -> Option<String>;
    fn overlapping_reply(&self) -> Option<String> {
        None
    }
    fn playback_id(&self) -> Option<u64> {
        None
    }
    fn playing(&self) -> bool {
        false
    }
    fn backchannel(&self, _text: String, _confidence: f64) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    fn awaits_words(&self, _duration: Duration) -> bool {
        false
    }
    fn allows_cut(&self, _playback: u64) -> bool {
        true
    }
    fn caller_spoke(&self, _playback: u64) -> bool {
        false
    }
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
            speech_window: None,
            interrupted_direct: None,
            vad_cut: None,
            stream,
            segments: Vec::new(),
            ready: VecDeque::new(),
            pending_attribution: None,
            awaiting_hooks: VecDeque::new(),
            speaker_epoch: None,
            boundary_speaker: None,
            heard_alone: std::collections::HashSet::new(),
            onset_replies: VecDeque::new(),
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
        Ok(self.next_transcript().await?.map(|turn| turn.words.text))
    }

    pub(crate) async fn next_transcript(&mut self) -> Result<Option<CompletedTurn>, ChannelError> {
        loop {
            // When audible interruptions are disabled, routing a queued
            // short turn must not release an earlier reply held by new speech.
            if (self.ended || !self.observer.as_ref().is_some_and(|o| o.holding_reply()))
                && let Some(turn) = self.ready.pop_front()
            {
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
        if !self.awaiting_hooks.is_empty() {
            self.route_utterance().await?;
            return Ok(None);
        }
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
                            self.ready.push_back(CompletedTurn {audio:None,epoch: self.speaker_epoch, words, attribution: self.pending_attribution.take()});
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
        let Some(mut result) = event else {
            return Ok(false);
        };
        let playing_now = self
            .observer
            .as_ref()
            .map_or(playing.is_some(), |o| o.playing());
        self.boundary_speaker = if let Recognition::PipelineBoundary(_, speaker) = &mut result {
            speaker.take()
        } else {
            None
        };
        let current = self.observer.as_ref().and_then(|o| o.playback_id());
        let target = self.captured_owner(&result, current);
        let (result, evidence_only, frame) = match result {
            Recognition::SegmentStarted(window, combined_final) => {
                self.speech_window = Some(std::sync::Arc::clone(&window));
                if let Some(gate) = &mut self.backchannel {
                    gate.begin_window(window, combined_final);
                }
                return Ok(false);
            }
            Recognition::TransportReport(report) => {
                return self.transport_report(&report).await;
            }
            Recognition::LoudAudio(id, duration) => return Ok(self.energy_cut(id, duration)),
            Recognition::SpeechDuration(window, id) => {
                return Ok(self.duration_cut(&window, id));
            }
            Recognition::LocalOnset {
                playback: overlap,
                held,
            } => {
                if let Some(cut) = self.local_onset(overlap, current, held) {
                    return Ok(cut);
                }
                let onset = TranscriptionResult {
                    is_speech_start: true,
                    is_final: false,
                    ..TranscriptionResult::new("")
                };
                (onset, false, None)
            }
            Recognition::PipelineBoundary(words, _) | Recognition::Words(words) => {
                self.remember_onset(&words, playing_now, playing.filter(|_| guard()))?;
                if let Some(gate) = self.semantic.as_mut() {
                    gate.boundary(&words);
                }
                (words, false, None)
            }
            Recognition::LocalEnd {
                transcribing,
                ended_at,
            } => {
                if let Some(gate) = self.semantic.as_mut() {
                    gate.end(transcribing, ended_at);
                }
                return Ok(false);
            }
            Recognition::Resumed(turn, frame, superseded) => {
                self.resume_turn(turn, frame)?;
                return Ok(superseded);
            }
            Recognition::LocalFinal(words, frame) => {
                if let Some(gate) = self.semantic.as_mut() {
                    gate.recognized();
                }
                (words, false, frame)
            }
            Recognition::StableEvidence(words) => (words, true, None),
            Recognition::StreamEnded => {
                self.close_epoch();
                return Ok(false);
            }
        };
        let onset_reply = self.onset_reply(&result);
        let guarded_reply = onset_reply
            .as_deref()
            .or_else(|| playing.filter(|_| current == target && guard()));
        if result.is_speech_end {
            self.speech_window = None;
        }
        let playback = CapturePlayback {
            playing_now,
            target,
        };
        if self.speaker_epoch.is_some() && result.is_final && !result.segments.is_empty() {
            return self
                .diarized_final(result, frame, playback, guarded_reply)
                .await;
        }
        self.recognized(result, evidence_only, frame, playback, guarded_reply)
            .await
    }

    // A held reply has no echo. Only an unclassified onset needs the
    // ordinary playback and echo checks in receive.
    fn local_onset(
        &mut self,
        overlap: Option<u64>,
        current: Option<u64>,
        held: bool,
    ) -> Option<bool> {
        if let Some(gate) = self.semantic.as_mut() {
            gate.start();
        }
        if held || self.observer.as_ref().is_some_and(|o| o.holding_reply()) {
            return Some(false);
        }
        if self.backchannel.is_some() {
            return Some(overlap.is_none() && current.is_none());
        }
        // Local IMMEDIATE yields to the VAD before the recognizer can tell an echo.
        if let (Some(id), Some(observer)) = (overlap, &self.observer)
            && current == Some(id)
            && self.speaker_epoch.is_none()
        {
            if !observer.allows_cut(id) {
                return Some(false);
            }
            if observer.caller_spoke(id) {
                // The transport can still be audible after this cut is consumed.
                // Its words cannot veto the caller's turn (RFC §12.3.13).
                self.vad_cut = Some(id);
                self.interrupted_direct = Some(id);
            }
            return Some(true);
        }
        None
    }

    fn onset_reply(&mut self, result: &TranscriptionResult) -> Option<String> {
        if self.speaker_epoch.is_some()
            && (result.is_final || result.is_speech_end)
            && !result.text.trim().is_empty()
        {
            self.onset_replies.pop_front().flatten()
        } else {
            self.onset_replies.front().cloned().flatten()
        }
    }

    fn captured_owner(&self, event: &Recognition, current: Option<u64>) -> Option<u64> {
        if let Recognition::LocalOnset { playback, .. } = event {
            return *playback;
        }
        self.speech_window
            .as_ref()
            .map_or(current, |window| window.playback_id())
    }

    pub(crate) fn take_direct_cut(&mut self) -> bool {
        self.interrupted_direct.take().is_some()
    }

    async fn transport_report(
        &mut self,
        request: &super::backchannel::WordReports,
    ) -> Result<bool, ChannelError> {
        let (Some(observer), Some(window)) = (&self.observer, &self.speech_window) else {
            return Ok(false);
        };
        let id = request.playback;
        let valid = || {
            request.matches(window, id)
                && !window.finished()
                && observer.playback_id() == Some(id)
                && observer.allows_cut(id)
        };
        if !valid() {
            return Ok(false);
        }
        let Some(gate) = self.backchannel.as_mut() else {
            return Ok(false);
        };
        let Some(decision) = gate.classify_latest() else {
            return Ok(false);
        };
        if !valid() {
            return Ok(false);
        }
        if decision.is_backchannel {
            if let Some(words) = gate.acknowledge_latest() {
                observer.backchannel(words, decision.confidence).await?;
            }
            return Ok(false);
        }
        if decision.pending {
            return Ok(false);
        }
        gate.take_floor();
        if observer.caller_spoke(id) {
            self.interrupted_direct = Some(id);
        }
        Ok(true)
    }

    fn energy_cut(&mut self, id: u64, duration: Duration) -> bool {
        let Some(observer) = &self.observer else {
            return false;
        };
        if observer.playback_id() != Some(id) || !observer.allows_cut(id) {
            return false;
        }
        if observer.awaits_words(duration) {
            return false;
        }
        if self.pending_echo {
            if observer.echo_reference(true).is_some() {
                return false;
            }
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        if let Some(gate) = &mut self.backchannel {
            if duration < gate.local_wait(true) || !gate.cut_without_words(duration) {
                return false;
            }
            gate.take_floor();
        }
        if observer.caller_spoke(id) {
            self.interrupted_direct = Some(id);
        }
        true
    }

    fn duration_cut(&mut self, window: &super::backchannel::SpeechWindow, id: u64) -> bool {
        let Some(observer) = &self.observer else {
            return false;
        };
        if observer.playback_id() != Some(id)
            || !observer.allows_cut(id)
            || !self
                .backchannel
                .as_ref()
                .is_some_and(|gate| gate.duration_reached(window, id))
        {
            return false;
        }
        if observer.caller_spoke(id) {
            self.interrupted_direct = Some(id);
        }
        true
    }

    fn remember_onset(
        &mut self,
        words: &TranscriptionResult,
        playing_now: bool,
        playing: Option<&str>,
    ) -> Result<(), ChannelError> {
        if self.speaker_epoch.is_some() && words.is_speech_start {
            if self.onset_replies.len() >= 256 {
                return Err("too many diarized utterances without a final".into());
            }
            let reference = if playing_now {
                self.observer
                    .as_ref()
                    .and_then(|o| o.overlapping_reply())
                    .or_else(|| playing.map(str::to_owned))
            } else {
                None
            };
            self.onset_replies.push_back(reference);
        }
        Ok(())
    }
    fn close_epoch(&mut self) {
        self.speech_window = None;
        if let Some(epoch) = self.speaker_epoch {
            if let Some(words) = self.semantic.as_mut().and_then(SemanticTurns::take) {
                self.ready.push_back(CompletedTurn {
                    epoch: self.speaker_epoch,
                    words,
                    attribution: self.pending_attribution.take(),
                    audio: None,
                });
            }
            self.heard_alone.clear();
            self.onset_replies.clear();
            self.speaker_epoch = Some(epoch + 1);
        }
        if let Some(gate) = self.backchannel.as_mut() {
            gate.begin(None);
        }
        if let Some(gate) = self.semantic.as_mut() {
            gate.end(false, None);
        }
        self.pending_echo = false;
        self.echo_segments.clear();
        self.segments.clear();
        self.tail = None;
    }

    async fn diarized_final(
        &mut self,
        result: TranscriptionResult,
        frame: Option<AudioFrame>,
        playback: CapturePlayback,
        guarded_reply: Option<&str>,
    ) -> Result<bool, ChannelError> {
        // A single final can contain multiple speakers. Each segment must pass the
        // echo and turn detectors with its own words before reaching the room.
        if self.ready.len() >= 16 {
            return Err("voice agent could not keep up with incoming turns".into());
        }
        // The mono mix is usable as one utterance only before splitting speakers.
        let mut audio = frame.filter(|_| result.segments.len() == 1);
        let mut spoke = false;
        for words in result.speaker_turns() {
            spoke |= self
                .recognized(words, false, audio.take(), playback, guarded_reply)
                .await?;
        }
        Ok(spoke)
    }

    async fn recognized(
        &mut self,
        result: TranscriptionResult,
        evidence_only: bool,
        frame: Option<AudioFrame>,
        playback: CapturePlayback,
        guarded_reply: Option<&str>,
    ) -> Result<bool, ChannelError> {
        let playing_now = playback.playing_now;
        let reference = self
            .observer
            .as_ref()
            .filter(|_| self.vad_cut.is_none() || self.vad_cut != playback.target)
            .filter(|o| o.playback_id().is_none_or(|id| playback.target == Some(id)))
            .and_then(|o| o.echo_reference(self.pending_echo && !result.is_speech_start));
        if self.observer.is_some() && self.pending_echo && reference.is_none() {
            self.pending_echo = false;
            self.echo_segments.clear();
        }
        let reference = reference.as_deref().or(guarded_reply);
        let diarized_reply = if self.speaker_epoch.is_some()
            && playing_now
            && playback.target == self.observer.as_ref().and_then(|o| o.playback_id())
        {
            self.observer.as_ref().and_then(|o| o.overlapping_reply())
        } else {
            None
        };
        let reference = reference.or(diarized_reply.as_deref());
        let mut report = None;
        let evidence = self.backchannel.as_ref().map(|gate| gate.evidence(&result));
        let combined = matches!(evidence, Some(std::borrow::Cow::Owned(_)));
        let echo_text = evidence.as_deref().unwrap_or(&result.text);
        let label = self
            .speaker_epoch
            .and(result.speaker())
            .filter(|_| result.is_final);
        if let Some(label) = label
            && !playing_now
            && reference.is_none()
            && !self.pending_echo
        {
            self.heard_alone.insert(label.to_owned());
        }
        let known_voice = label.is_some_and(|l| self.heard_alone.contains(l));
        let echoed = !known_voice
            && reference
                .or_else(|| {
                    self.tail
                        .as_ref()
                        .filter(|(_, until)| *until > Instant::now())
                        .map(|(t, _)| t.as_str())
                })
                .is_some_and(|r| {
                    echoes(echo_text.trim(), r, !result.is_final)
                        || (label.is_some() && echoes_nearly(echo_text, r))
                });
        let held = self.backchannel.as_mut().is_some_and(|gate| {
            if echoed {
                gate.received_echo();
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
            if let Some((text, confidence, final_words)) = report
                && !reference.is_some_and(|r| echoes(&text, r, !final_words))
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
            (combined || label.is_some()).then_some(echoed),
        );
        if result.is_speech_end && !self.segments.is_empty() {
            self.finish_utterance(frame)?;
        }
        if !human {
            return Ok(false);
        }
        Ok(self
            .caller_spoke(&result, playback.target, evidence_only)
            .await)
    }

    async fn caller_spoke(
        &mut self,
        result: &TranscriptionResult,
        target: Option<u64>,
        evidence_only: bool,
    ) -> bool {
        let Some(observer) = &self.observer else {
            return true;
        };
        let matches_capture =
            target == observer.playback_id() && target.is_none_or(|id| observer.allows_cut(id));
        if let Some(id) = target.filter(|_| matches_capture)
            && observer.caller_spoke(id)
        {
            self.interrupted_direct = Some(id);
        }
        if !evidence_only && !result.is_speech_end && !result.text.trim().is_empty() {
            observer.partial(result).await;
        }
        matches_capture && !observer.holding_reply()
    }

    #[cfg(test)]
    fn accept(
        &mut self,
        result: &TranscriptionResult,
        playing: Option<&str>,
        evidence_only: bool,
        _frame: Option<AudioFrame>,
    ) -> bool {
        self.accept_with_echo(result, playing, evidence_only, None)
    }

    fn accept_with_echo(
        &mut self,
        result: &TranscriptionResult,
        playing: Option<&str>,
        evidence_only: bool,
        known_echo: Option<bool>,
    ) -> bool {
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
        let speech = (!text.is_empty() && !echoed)
            || (result.is_speech_start && reference.is_none() && self.speaker_epoch.is_none());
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
        speech
    }
}

impl TranscriptionResult {
    pub(crate) fn speaker_turns(self) -> impl Iterator<Item = Self> {
        self.segments.into_iter().filter_map(move |segment| {
            if segment.text.trim().is_empty() {
                return None;
            }
            let mut words = Self::new(segment.text.clone());
            words.language.clone_from(&self.language);
            words.confidence = self.confidence;
            words.segments.push(segment);
            words.is_speech_end = true;
            Some(words)
        })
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
fn echoes_nearly(heard: &str, reply: &str) -> bool {
    let heard = words(heard);
    heard.len() >= 3
        && words(reply).windows(heard.len()).any(|part| {
            let matched = part.iter().zip(&heard).filter(|(a, b)| a == b).count();
            matched >= 3 && heard.len() - matched <= 1
        })
}
fn echoes(heard: &str, reply: &str, interim: bool) -> bool {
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
    fn labeled(speaker: &str, text: &str) -> TranscriptionResult {
        let mut r = result(text, true, false, true);
        r.segments.push(crate::voice::SpeakerSegment::new(
            Some(speaker.into()),
            text,
        ));
        r
    }
    #[tokio::test]
    async fn a_large_final_keeps_all_siblings_without_interrupting_their_replies()
    -> Result<(), ChannelError> {
        let mut words = labeled("A", "one");
        for _ in 0..20 {
            words.segments.extend(labeled("B", "two").segments);
        }
        let mut turns = results(vec![words]);
        turns.speaker_epoch = Some(0);
        assert_eq!(turns.next_turn().await?.as_deref(), Some("one"));
        assert_eq!(turns.ready.drain(..).count(), 20);
        assert!(!turns.during_reply(async { Ok(()) }).await?.1);
        Ok(())
    }
    #[tokio::test]
    async fn a_new_voice_echoing_after_playback_drains_is_still_rejected()
    -> Result<(), ChannelError> {
        let reply = "the kitchen lamp or the living room lamp";
        let mut turns = results(vec![result("", false, true, false), labeled("B", reply)]);
        turns.speaker_epoch = Some(0);
        assert!(!turns.receive(Some(reply), || true).await?);
        assert!(turns.next_turn().await?.is_none());
        Ok(())
    }
    #[tokio::test]
    async fn a_voice_heard_alone_may_repeat_the_reply_but_an_unknown_echo_is_discarded()
    -> Result<(), ChannelError> {
        let mut turns = results(vec![]);
        turns.speaker_epoch = Some(0);
        turns
            .diarized_final(
                labeled("A", "hello"),
                None,
                CapturePlayback {
                    playing_now: false,
                    target: None,
                },
                None,
            )
            .await?;
        let reply = "the kitchen lamp or the living room lamp";
        assert!(
            !turns
                .diarized_final(
                    labeled("B", reply),
                    None,
                    CapturePlayback {
                        playing_now: true,
                        target: None
                    },
                    Some(reply)
                )
                .await?
        );
        assert!(
            turns
                .diarized_final(
                    labeled("A", reply),
                    None,
                    CapturePlayback {
                        playing_now: true,
                        target: None
                    },
                    Some(reply)
                )
                .await?
        );
        assert_eq!(turns.ready.drain(..).count(), 2);
        Ok(())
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
        assert!(!turns.accept(
            &result("deja", false, false, false),
            Some("Déjà là"),
            false,
            None
        ));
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
    async fn a_vad_cut_accepts_the_callers_words_while_playback_is_still_audible() {
        struct Draining;
        impl TurnObserver for Draining {
            fn playback_id(&self) -> Option<u64> {
                Some(7)
            }
            fn playing(&self) -> bool {
                true
            }
            fn echo_reference(&self, _: bool) -> Option<String> {
                Some("your table for two is ready".into())
            }
            fn caller_spoke(&self, id: u64) -> bool {
                id == 7
            }
            fn partial<'a>(
                &'a self,
                _: &'a TranscriptionResult,
            ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
        }
        let window = super::super::backchannel::SpeechWindow::new(Some(7));
        let events = stream::iter([
            Ok(Recognition::LocalOnset {
                playback: Some(7),
                held: false,
            }),
            Ok(Recognition::SegmentStarted(window, true)),
            Ok(Recognition::LocalFinal(
                result("your table for two", true, false, true),
                None,
            )),
        ]);
        let mut turns = DuplexTurns::from_stream(events.boxed());
        turns.observe(Draining);
        assert!(turns.receive(None, || false).await.unwrap());
        assert!(turns.take_direct_cut());
        assert_eq!(
            turns.next_turn().await.unwrap().as_deref(),
            Some("your table for two")
        );
    }

    #[tokio::test]
    async fn a_delayed_final_cannot_interrupt_a_new_speaker_write() {
        struct NewPlayback;
        impl TurnObserver for NewPlayback {
            fn playback_id(&self) -> Option<u64> {
                Some(2)
            }
            fn playing(&self) -> bool {
                true
            }
            fn echo_reference(&self, _: bool) -> Option<String> {
                Some("stop".into())
            }
            fn caller_spoke(&self, _: u64) -> bool {
                panic!("the final interrupted a different playback")
            }
            fn partial<'a>(
                &'a self,
                _: &'a TranscriptionResult,
            ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
        }
        for captured in [None, Some(1)] {
            let window = super::super::backchannel::SpeechWindow::new(captured);
            window.finish();
            let events = stream::iter([
                Ok(Recognition::SegmentStarted(window, true)),
                Ok(Recognition::LocalFinal(
                    result("stop", true, false, true),
                    None,
                )),
            ]);
            let mut turns = DuplexTurns::from_stream(events.boxed());
            turns.observe(NewPlayback);
            assert!(!turns.receive(Some("second reply"), || false).await.unwrap());
            assert!(!turns.receive(Some("second reply"), || false).await.unwrap());
            assert_eq!(turns.next_turn().await.unwrap().as_deref(), Some("stop"));
        }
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
        turns.accept(
            &result("hello", false, false, false),
            Some("hello"),
            false,
            None,
        );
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
