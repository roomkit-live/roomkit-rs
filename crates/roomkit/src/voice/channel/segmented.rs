//! Segment incoming PCM with a per-session VAD while the previous utterance drains.
mod recognition;
use super::{Bound, input::boundary_hook, lock};
use crate::voice::pipeline::backchannel::SpeechWindow;
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    clock::Clock,
    voice::{
        AudioChunk, AudioFrame, SttProvider, VadAudioLevelEvent, VadSilenceEvent,
        pipeline::{Recognition, VadEvent, VadEventType},
    },
};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

struct Segment {
    audio: Utterance,
    window: Arc<SpeechWindow>,
}

struct FinalAudio {
    frame: AudioFrame,
    speaker: Option<crate::voice::pipeline::PipelineSpeaker>,
}

enum Utterance {
    Batch(FinalAudio),
    Stream(StreamingUtterance),
}
struct StreamingUtterance {
    audio: mpsc::Receiver<AudioChunk>,
    completed: oneshot::Receiver<(FinalAudio, bool)>,
}
struct Speaking {
    audio: Option<mpsc::Sender<AudioChunk>>,
    completed: oneshot::Sender<(FinalAudio, bool)>,
}
impl Speaking {
    fn feed(&mut self, chunk: AudioChunk) {
        // Capture must continue to see the speech end even if the recognizer
        // stops pulling audio. The VAD keeps the full segment for fallback.
        if let Some(tx) = &self.audio
            && tx.try_send(chunk).is_err()
        {
            self.audio = None;
        }
    }
}

pub(super) async fn listen<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    recognizer: &super::BoundRecognizer,
    bound: &Arc<Bound>,
    audio: mpsc::Receiver<super::capture::Input>,
    tx: mpsc::Sender<Recognition>,
    turn_clock: Option<Arc<dyn Clock>>,
    local_wait: Option<std::time::Duration>,
) -> Result<(), ChannelError> {
    let stt = recognizer.provider.as_deref();
    let (utterances, segments) = mpsc::channel(32);
    let semantic_enabled = turn_clock.is_some();
    let capture = Capture {
        kit,
        bound,
        stt,
        streams_words: recognizer.streams_words,
        tx: &tx,
        utterances,
        speaking: None,
        window: {
            let window = SpeechWindow::new(None);
            window.finish();
            window
        },
        turn_clock,
        confirmation: None,
        owner: None,
        dtmf_seen: false,
        local_wait,
    };
    tokio::try_join!(
        capture.run(audio),
        recognize(
            kit,
            stt,
            bound,
            segments,
            &tx,
            !bound.diarized()
                && (semantic_enabled || (local_wait.is_some() && recognizer.streams_words))
        )
    )?;
    Ok(())
}

async fn recognize<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    stt: Option<&dyn SttProvider>,
    bound: &Bound,
    mut segments: mpsc::Receiver<Segment>,
    tx: &mpsc::Sender<Recognition>,
    semantic_enabled: bool,
) -> Result<(), ChannelError> {
    while let Some(segment) = segments.recv().await {
        if let Some(stt) = stt
            && let Err(error) =
                recognition::transcribe(stt, segment, tx, semantic_enabled, bound).await
        {
            tx.send(Recognition::LocalFinal(
                crate::voice::TranscriptionResult {
                    is_speech_end: true,
                    ..crate::voice::TranscriptionResult::new("")
                },
                None,
            ))
            .await?;
            tracing::warn!(provider = stt.name(), %error, "utterance transcription failed");
            if let Some(hooks) = &bound.hooks {
                hooks
                    .emit(
                        "stt_error",
                        [
                            ("provider".into(), stt.name().into()),
                            ("error".into(), error.to_string().into()),
                            ("session_id".into(), bound.session.id.clone().into()),
                        ]
                        .into_iter()
                        .collect(),
                    )
                    .await;
            }
            if let Some(kit) = kit.upgrade() {
                kit.inner.wiring().voice_session_error(
                    &bound.session,
                    stt.name(),
                    "voice",
                    "transcription_failed".into(),
                    error.to_string(),
                );
            }
        }
    }
    Ok(())
}

struct Capture<'a, S: ConversationStore> {
    kit: &'a WeakRoomKit<S>,
    bound: &'a Arc<Bound>,
    stt: Option<&'a dyn SttProvider>,
    streams_words: bool,
    tx: &'a mpsc::Sender<Recognition>,
    utterances: mpsc::Sender<Segment>,
    speaking: Option<Speaking>,
    window: Arc<SpeechWindow>,
    turn_clock: Option<Arc<dyn Clock>>,
    confirmation: Option<crate::clock::Sleep>,
    owner: Option<u64>,
    dtmf_seen: bool,
    local_wait: Option<std::time::Duration>,
}
impl<S: ConversationStore> Capture<'_, S> {
    async fn run(
        mut self,
        mut audio: mpsc::Receiver<super::capture::Input>,
    ) -> Result<(), ChannelError> {
        let mut format = None;
        while let Some(input) = self.next_audio(&mut audio).await? {
            if input.chunk.data.is_empty() {
                continue;
            }
            let frame = super::capture::frame(self.kit, self.bound, &input).await?;
            let mut chunk = input.chunk;
            chunk.data = frame.data.clone();
            let current = (frame.sample_rate, frame.channels);
            if *format.get_or_insert(current) != current {
                return Err(
                    "local voice detection requires a stable input format per session".into(),
                );
            }
            let rejections = self.turn_clock.is_some()
                || self.local_wait.is_some()
                || self.bound.unheard.enabled();
            let event = self.bound.detect(&frame, rejections).await?;
            if *self.bound.stopped.borrow() {
                break;
            }
            self.dtmf_seen |= frame.metadata.contains_key("dtmf");
            let ended_at = self.observe_boundary(event.as_ref(), &frame);
            let frame =
                super::diarization::analyze(self.kit, self.bound, frame, event.clone()).await?;
            if let Some(stage) = &self.bound.diarization {
                stage.delivered(
                    &frame,
                    event
                        .as_ref()
                        .is_some_and(|e| e.r#type == VadEventType::SpeechStart),
                )?;
            }
            self.consume(event, chunk, frame, ended_at).await?;
        }
        self.bound.unheard.end(false);
        Ok(())
    }

    // The timer schedules a check. Only captured samples count as sustained speech.
    async fn next_audio(
        &mut self,
        audio: &mut mpsc::Receiver<super::capture::Input>,
    ) -> Result<Option<super::capture::Input>, ChannelError> {
        while let Some(delay) = self.confirmation.as_mut() {
            tokio::select! {
                biased;
                () = delay => self.confirm_speech().await?,
                input = audio.recv() => return Ok(input),
            }
        }
        Ok(audio.recv().await)
    }

    async fn confirm_speech(&mut self) -> Result<(), ChannelError> {
        self.confirmation = None;
        let Some(wait) = self.local_wait else {
            return Ok(());
        };
        let Some(id) = self.bound.session.playback.id() else {
            return Ok(());
        };
        if let Some(duration) = self.window.undecided_duration(id) {
            if duration >= wait {
                self.tx
                    .send(Recognition::SpeechDuration(Arc::clone(&self.window), id))
                    .await?;
            } else if let Some(kit) = self.kit.upgrade() {
                self.confirmation =
                    Some(kit.inner.sends.clock().sleep(wait.saturating_sub(duration)));
            }
        }
        Ok(())
    }

    fn observe_boundary(&self, event: Option<&VadEvent>, frame: &AudioFrame) -> Option<Instant> {
        let event = event?;
        if event.r#type == VadEventType::SpeechStart {
            let audible = self.bound.session.playback.id().is_some_and(|id| {
                self.bound.session.playback.is_direct(id) || lock(&self.bound.playing).audible(id)
            });
            self.bound.unheard.start(audible);
            return None;
        }
        if event.r#type != VadEventType::SpeechEnd {
            return None;
        }
        let end = event;
        self.bound
            .unheard
            .end(end.audio_bytes.is_some() && self.stt.is_some());
        // Neither diarization nor a busy turn worker should extend silence.
        let captured = self.turn_clock.as_ref().map(|clock| clock.now());
        if let Some(tap) = &self.bound.speech_taps {
            tap.speech_end(end, frame);
        }
        captured
    }

    async fn consume(
        &mut self,
        event: Option<VadEvent>,
        chunk: AudioChunk,
        frame: AudioFrame,
        ended_at: Option<Instant>,
    ) -> Result<(), ChannelError> {
        match event {
            Some(e) if e.r#type == VadEventType::SpeechStart => {
                tracing::debug!(target: "roomkit::voice::vad", "Local speech start");
                self.window.finish();
                let held = self.bound.unheard.held();
                let playback = self.bound.session.playback.id().filter(|_| !held);
                self.window = self.bound.begin_speech(playback);
                self.owner = playback;
                self.confirmation = playback
                    .and(self.local_wait)
                    .and_then(|wait| Some(self.kit.upgrade()?.inner.sends.clock().sleep(wait)));
                self.tx
                    .send(Recognition::LocalOnset { playback, held })
                    .await?;
                self.measure(&frame).await?;
                boundary_hook::<S, true>(self.kit, self.bound).await;
                self.speaking = None; // A new onset discards a segment the detector rejected.
                if self.streams_words {
                    self.speaking =
                        Some(start(&self.utterances, chunk, e, Arc::clone(&self.window)).await?);
                }
            }
            Some(e) if e.r#type == VadEventType::SpeechEnd => {
                self.end(e, chunk, frame, ended_at).await?;
            }
            event => {
                self.measure(&frame).await?;
                if let Some(e) = event {
                    observation(self.kit, self.bound, &e).await;
                }
                if let Some(active) = &mut self.speaking {
                    active.feed(chunk);
                }
            }
        }
        Ok(())
    }

    async fn measure(&mut self, frame: &AudioFrame) -> Result<(), ChannelError> {
        if !self.bound.unheard.held()
            && let Some(wait) = self.local_wait
            && let Some(id) = self.bound.session.playback.id()
            && self.advance(id, wait, frame)
        {
            self.tx
                .send(Recognition::SpeechDuration(Arc::clone(&self.window), id))
                .await?;
        }
        Ok(())
    }
    fn advance(&mut self, id: u64, wait: std::time::Duration, frame: &AudioFrame) -> bool {
        if self.owner != Some(id) && !self.window.finished() {
            self.owner = Some(id);
            self.confirmation = self
                .kit
                .upgrade()
                .map(|k| k.inner.sends.clock().sleep(wait));
        }
        self.window.advance(
            frame.data.len() as u64 * 1_000_000
                / (u64::from(frame.sample_rate)
                    * u64::from(frame.channels)
                    * u64::from(frame.sample_width)),
            id,
            wait,
        ) && self.confirmation.is_none()
    }

    async fn end(
        &mut self,
        e: VadEvent,
        chunk: AudioChunk,
        frame: AudioFrame,
        ended_at: Option<Instant>,
    ) -> Result<(), ChannelError> {
        self.window.finish();
        self.confirmation = None;
        self.tx
            .send(Recognition::LocalEnd {
                transcribing: e.audio_bytes.is_some() && self.stt.is_some(),
                ended_at,
            })
            .await?;
        if let Some(data) = e.audio_bytes {
            tracing::debug!(target: "roomkit::voice::vad", duration_ms = e.duration_ms, "Local speech end");
            boundary_hook::<S, false>(self.kit, self.bound).await;
            let mut frame = frame;
            if std::mem::take(&mut self.dtmf_seen) {
                frame
                    .metadata
                    .entry("dtmf")
                    .or_insert(serde_json::Value::Null);
            }
            let frame = FinalAudio {
                frame: AudioFrame { data, ..frame },
                speaker: self
                    .bound
                    .diarization
                    .as_ref()
                    .and_then(|stage| stage.take()),
            };
            if let Some(mut active) = self.speaking.take() {
                active.feed(chunk);
                let _sent = active.completed.send((frame, active.audio.is_some()));
            } else if self.stt.is_some() {
                self.utterances
                    .send(Segment {
                        audio: Utterance::Batch(frame),
                        window: Arc::clone(&self.window),
                    })
                    .await?;
            }
        } else {
            self.speaking = None;
        }
        Ok(())
    }
}

async fn start(
    queue: &mpsc::Sender<Segment>,
    mut first: AudioChunk,
    event: VadEvent,
    window: Arc<SpeechWindow>,
) -> Result<Speaking, ChannelError> {
    let (audio, chunks) = mpsc::channel(128);
    let (done, completed) = oneshot::channel();
    queue
        .send(Segment {
            audio: Utterance::Stream(StreamingUtterance {
                audio: chunks,
                completed,
            }),
            window,
        })
        .await
        .map_err(|_| "voice recognition stopped")?;
    // The energy detector's pre-roll already includes the onset frame.
    if let Some(data) = event.audio_bytes.filter(|b| !b.is_empty()) {
        first.data = data;
    }
    let mut speaking = Speaking {
        audio: Some(audio),
        completed: done,
    };
    speaking.feed(first);
    Ok(speaking)
}

async fn observation<S: ConversationStore>(kit: &WeakRoomKit<S>, bound: &Bound, e: &VadEvent) {
    let Some(kit) = kit.upgrade() else {
        return;
    };
    let s = &bound.session;
    let hooks =
        kit.inner
            .wiring()
            .channel_hooks(&bound.room_id, s.routing_channel(), &bound.channel_type);
    match e.r#type {
        VadEventType::AudioLevel if hooks.has_turn_hooks::<VadAudioLevelEvent>() => {
            hooks
                .observe_after_context(&VadAudioLevelEvent::new(
                    Arc::clone(s),
                    e.level_db.unwrap_or_default(),
                    e.confidence.is_some_and(|c| c > 0.5),
                ))
                .await;
        }
        VadEventType::Silence if hooks.has_turn_hooks::<VadSilenceEvent>() => {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "the hook reports whole milliseconds like Python"
            )]
            let silence_duration_ms = e.duration_ms.unwrap_or_default() as i64;
            hooks
                .observe_after_context(&VadSilenceEvent::new(Arc::clone(s), silence_duration_ms))
                .await;
        }
        VadEventType::SpeechStart
        | VadEventType::SpeechEnd
        | VadEventType::AudioLevel
        | VadEventType::Silence => {}
    }
}
