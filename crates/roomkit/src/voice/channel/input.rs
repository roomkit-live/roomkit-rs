//! Keep recognition running while the room decides and speaks.
use super::{Bound, VoiceChannel, lock};
use crate::voice::pipeline::Recognition;
use crate::{
    CancelOptions, ChannelError, ConversationStore, DeliveryHandle, ProcessInboundOptions, RoomKit,
    WeakRoomKit,
    model::{ChannelType, InboundMessage, TextContent},
    voice::{
        AudioChunk, PartialTranscriptionEvent, PartialTranscriptionEventOptions, SttProvider,
        TranscriptionResult, VoiceBackend, pipeline::DuplexTurns,
    },
};
use futures_util::{StreamExt, TryStreamExt, stream};
use std::sync::Arc;
use tokio::sync::mpsc;

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) fn subscribe(&self) {
        let Some(backend) = &self.0.options.backend else {
            return;
        };
        let weak = Arc::downgrade(&self.0);
        let audio = backend.on_audio_received(Arc::new(move |session, bytes| {
            let bound = weak
                .upgrade()
                .and_then(|inner| lock(&inner.state).sessions.get(&session.id).cloned());
            Box::pin(async move {
                let Some(bound) = bound.filter(|b| Arc::ptr_eq(&b.session, &session)) else {
                    return Ok(());
                };
                if lock(&bound.audio)
                    .as_ref()
                    .is_none_or(mpsc::Sender::is_closed)
                {
                    return Ok(());
                }
                let mut chunk = AudioChunk::new(bytes);
                if let Some(rate) = lock(&session.metadata)
                    .get("transport_sample_rate")
                    .and_then(serde_json::Value::as_u64)
                {
                    chunk.sample_rate = u32::try_from(rate)?;
                }
                super::VoiceChannelSession(bound).feed_audio(chunk).await?;
                Ok(())
            })
        }));
        let weak = Arc::downgrade(&self.0);
        let disconnected = backend.on_client_disconnected(Arc::new(move |session| {
            if let Some(inner) = weak.upgrade() {
                Self(inner).unbind_session(&session);
            }
        }));
        let mut state = lock(&self.0.state);
        let remove = audio.into_iter().chain(disconnected);
        if state.closed {
            drop(state);
            for f in remove {
                f();
            }
        } else {
            state.unsubscribe.extend(remove);
        }
    }
}

pub(super) fn start<S: ConversationStore>(
    kit: WeakRoomKit<S>,
    options: &super::VoiceChannelOptions,
    bound: Arc<Bound>,
    audio: mpsc::Receiver<AudioChunk>,
    judgments: Arc<tokio::sync::RwLock<()>>,
) -> tokio::task::JoinHandle<()> {
    let stt = options.stt.clone();
    let local = lock(&bound.vad).is_some();
    let semantic = options.pipeline.as_ref().and_then(|p| {
        Some(crate::voice::pipeline::SemanticTurns::new(
            p.turn_detector.clone()?,
            bound.session.id.clone(),
            p.turn_incomplete_wait_ms,
            judgments,
        ))
    });
    let semantic_enabled = semantic.is_some();
    let pipeline = options.pipeline.as_ref();
    let interruption = options
        .interruption_config
        .as_ref()
        .or_else(|| pipeline?.interruption.as_ref());
    let barge_in = interruption.map_or(options.enable_barge_in, |c| {
        c.strategy != crate::voice::InterruptionStrategy::Disabled
    });
    let turns_gate = interruption.and_then(|c| {
        crate::voice::pipeline::backchannel::BackchannelGate::configured(
            c,
            pipeline.and_then(|p| p.backchannel_detector.clone()),
            bound.session.id.clone(),
        )
    });
    let local_wait = turns_gate
        .as_ref()
        .map(|gate| gate.local_wait(stt.as_deref().is_some_and(SttProvider::supports_streaming)));
    let backend = options.backend.clone();
    tokio::spawn(async move {
        let mut stopped = bound.stopped.subscribe();
        let (tx, rx) = mpsc::channel(32);
        let work = async {
            let input = async {
                if local {
                    super::segmented::listen(
                        &kit,
                        stt.as_deref(),
                        &bound,
                        audio,
                        tx,
                        semantic_enabled,
                        local_wait,
                    )
                    .await
                } else {
                    continuous(&kit, stt.as_deref(), &bound, audio, tx, semantic_enabled).await
                }
            };
            tokio::try_join!(
                input,
                route(
                    &kit,
                    &bound,
                    rx,
                    barge_in,
                    backend.as_deref(),
                    semantic,
                    turns_gate
                )
            )?;
            Ok::<_, ChannelError>(())
        };
        let outcome = tokio::select! {
            biased;
            _ = stopped.wait_for(|v| *v) => Ok(()),
            result = work => result,
        };
        if let Err(error) = &outcome {
            tracing::warn!(session = %bound.session.id, %error, "voice recognition or room delivery failed");
            if let Some(kit) = kit.upgrade() {
                kit.inner.wiring().voice_session_error(
                    &bound.session,
                    stt.as_deref().map_or("VAD", SttProvider::name),
                    "voice",
                    "continuous_session_failed".into(),
                    error.to_string(),
                );
            }
        }
        bound
            .finished
            .send_replace(Some(outcome.map_err(|e| e.to_string())));
    })
}

async fn continuous<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    stt: Option<&dyn SttProvider>,
    bound: &Arc<Bound>,
    audio: mpsc::Receiver<AudioChunk>,
    tx: mpsc::Sender<Recognition>,
    semantic_enabled: bool,
) -> Result<(), ChannelError> {
    let listen = |mut input: mpsc::Receiver<AudioChunk>| async move {
        if let Some(stt) = stt {
            recognize(kit, stt, bound, input, tx, semantic_enabled).await
        } else {
            while input.recv().await.is_some() {}
            Ok(())
        }
    };
    if bound.dsp_runtime.is_some() {
        let (out, rx) = mpsc::channel(2);
        tokio::try_join!(super::denoise::relay(bound, audio, out), listen(rx))?;
        Ok(())
    } else {
        listen(audio).await
    }
}
async fn recognize<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    stt: &dyn SttProvider,
    bound: &Bound,
    mut audio: mpsc::Receiver<AudioChunk>,
    tx: mpsc::Sender<Recognition>,
    semantic_enabled: bool,
) -> Result<(), ChannelError> {
    while let Some(first) = audio.recv().await {
        let input = stream::once(async { Ok(first) })
            .chain(stream::unfold(&mut audio, |rx| async move {
                rx.recv().await.map(|v| (Ok(v), rx))
            }));
        let mut results = stt.transcribe_stream(input.boxed(), None);
        while let Some(mut result) = results.try_next().await? {
            if result.is_speech_start {
                // Let a pending endpoint observe the onset before an awaited user hook.
                if semantic_enabled {
                    let mut onset = TranscriptionResult::new("");
                    onset.is_final = false;
                    onset.is_speech_start = true;
                    tx.send(Recognition::Words(onset)).await?;
                    result.is_speech_start = false;
                }
                boundary_hook::<S, true>(kit, bound).await;
            }
            if result.is_speech_end {
                boundary_hook::<S, false>(kit, bound).await;
            }
            let final_words = result.is_final && !result.text.trim().is_empty();
            // A continuous recognizer that defines turns by final transcripts ends one here.
            if !stt.supports_speech_end() && final_words {
                result.is_speech_end = true;
            }
            let boundary = result.is_speech_end;
            if tx.send(Recognition::Words(result)).await.is_err() {
                return Ok(());
            }
            if boundary && !stt.keeps_stream_across_turns() && !stt.supports_diarization() {
                break;
            }
        }
        if tx.send(Recognition::StreamEnded).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

pub(super) async fn boundary_hook<S: ConversationStore, const START: bool>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
) {
    let Some(kit) = kit.upgrade() else {
        return;
    };
    let session = &bound.session;
    let hooks = kit.inner.wiring().channel_hooks(
        &session.room_id,
        &session.channel_id,
        &ChannelType::VOICE,
    );
    if hooks.has_turn_hooks::<crate::voice::SpeechBoundary<START>>() {
        hooks
            .observe_after_context(&crate::voice::SpeechBoundary::<START>(Arc::clone(session)))
            .await;
    }
}

struct Observer<'a, S: ConversationStore> {
    kit: &'a WeakRoomKit<S>,
    bound: &'a Bound,
    backend: Option<&'a dyn VoiceBackend>,
    barge_in: bool,
}
impl<S: ConversationStore> crate::voice::pipeline::TurnObserver for Observer<'_, S> {
    fn playback_id(&self) -> Option<u64> {
        self.bound.session.playback.id()
    }
    fn playing(&self) -> bool {
        self.bound.session.playback.active()
    }
    fn backchannel(&self, text: String, confidence: f64) -> crate::voice::VoiceFuture<'_> {
        Box::pin(async move {
            use crate::voice::BackchannelEvent;
            tracing::debug!(target: "roomkit::voice::backchannel", "Backchannel acknowledged");
            turn_hook(self.kit, self.bound, || BackchannelEvent {
                confidence,
                ..BackchannelEvent::new(Arc::clone(&self.bound.session), text)
            })
            .await;
            Ok(())
        })
    }
    fn caller_spoke(&self) {
        if self.barge_in {
            self.bound.session.playback.interrupt_direct();
        }
    }

    fn decision(
        &self,
        complete: bool,
        text: String,
        confidence: f64,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            use crate::voice::{TurnCompleteEvent, TurnIncompleteEvent};
            let session = &self.bound.session;
            if complete {
                turn_hook(self.kit, self.bound, || TurnCompleteEvent {
                    confidence,
                    ..TurnCompleteEvent::new(Arc::clone(session), text)
                })
                .await;
            } else {
                turn_hook(self.kit, self.bound, || TurnIncompleteEvent {
                    confidence,
                    ..TurnIncompleteEvent::new(Arc::clone(session), text)
                })
                .await;
            }
        })
    }

    fn echo_reference(&self, pending: bool) -> Option<String> {
        let backend = self.backend.filter(|b| b.feeds_aec_reference())?;
        let position = backend.rendered_audio(&self.bound.session);
        let playing = lock(&self.bound.playing);
        let started = playing.start;
        if backend.is_playing(&self.bound.session)
            && started.zip(position).is_none_or(|(a, b)| b > a)
        {
            return Some(playing.words.clone());
        }
        if !pending {
            return None;
        }
        lock(&self.bound.echo_tail)
            .as_ref()
            .filter(|(_, until)| *until > tokio::time::Instant::now())
            .map(|(s, _)| s.clone())
    }
    fn partial<'a>(
        &'a self,
        result: &'a TranscriptionResult,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(partial(self.kit, self.bound, result))
    }
}

async fn turn_hook<S: ConversationStore, P: crate::TurnPayload>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    event: impl FnOnce() -> P + Send,
) {
    let Some(kit) = kit.upgrade() else {
        return;
    };
    let s = &bound.session;
    let hooks = kit
        .inner
        .wiring()
        .channel_hooks(&s.room_id, &s.channel_id, &ChannelType::VOICE);
    if hooks.has_turn_hooks::<P>() {
        hooks.observe_after_context(&event()).await;
    }
}

async fn partial<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    result: &TranscriptionResult,
) {
    let Some(kit) = kit.upgrade() else {
        return;
    };
    let s = &bound.session;
    let hooks = kit
        .inner
        .wiring()
        .channel_hooks(&s.room_id, &s.channel_id, &ChannelType::VOICE);
    if hooks.has_turn_hooks::<PartialTranscriptionEvent>() {
        hooks
            .observe_after_context(&PartialTranscriptionEvent::new(
                Arc::clone(s),
                result.text.clone(),
                result.confidence.unwrap_or_default(),
                result.is_final,
                PartialTranscriptionEventOptions {
                    language: result.language.clone(),
                    ..Default::default()
                },
            ))
            .await;
    }
}

async fn route<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    rx: mpsc::Receiver<Recognition>,
    barge_in: bool,
    backend: Option<&dyn VoiceBackend>,
    semantic: Option<crate::voice::pipeline::SemanticTurns>,
    backchannel: Option<crate::voice::pipeline::backchannel::BackchannelGate>,
) -> Result<(), ChannelError> {
    let events = stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|v| (v, rx)) });
    let mut turns = DuplexTurns::from_stream(events.map(Ok).boxed());
    turns.semantic = semantic;
    turns.backchannel = backchannel;
    turns.observe(Observer {
        kit,
        bound,
        backend,
        barge_in,
    });
    if !barge_in {
        return uninterrupted(kit, bound, turns).await;
    }
    while let Some(words) = turns.next_transcript().await? {
        let Some(kit) = kit.upgrade() else {
            return Ok(());
        };
        let turn_start = backend.and_then(|b| b.rendered_audio(&bound.session));
        let (handle, superseded) = turns.during_reply(submit(&kit, bound, words)).await?;
        let Some(handle) = handle else {
            continue;
        };
        let _guard = super::interruption::Active(handle.clone());
        let cut = superseded || turns.during_playback("", || false, wait(&handle)).await?;
        if cut {
            let playback = lock(&bound.playing).clone();
            let position = backend.and_then(|b| b.rendered_audio(&bound.session));
            bound.cut.send_modify(|n| *n = n.wrapping_add(1));
            if let Some(b) = backend {
                b.interrupt(&bound.session);
            }
            let (result, _) = turns
                .during_reply(async { Ok(handle.cancel(CancelOptions::default()).await?) })
                .await?;
            super::interruption::record(&kit, bound, result, playback, position, turn_start)
                .await?;
        }
    }
    Ok(())
}

// Keep admitting completed utterances in order while earlier replies drain.
async fn uninterrupted<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    mut turns: DuplexTurns<'_>,
) -> Result<(), ChannelError> {
    let mut pending = stream::FuturesUnordered::new();
    loop {
        tokio::select! {
            result = pending.next(), if !pending.is_empty() => { if let Some(result) = result { result?; } },
            result = turns.next_transcript() => {
                let Some(words) = result? else { break; };
                let Some(kit) = kit.upgrade() else { break; };
                if pending.len() >= 16 { return Err("voice agent could not keep up with incoming turns".into()); }
                if let Some(handle) = submit(&kit,bound,words).await? {
                    let guard = super::interruption::Active(handle);
                    pending.push(async move { wait(&guard.0).await });
                }
            }
        }
    }
    while let Some(result) = pending.next().await {
        result?;
    }
    Ok(())
}

async fn submit<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    words: TranscriptionResult,
) -> Result<Option<DeliveryHandle>, ChannelError> {
    let session = &bound.session;
    let hooks = kit.inner.wiring().channel_hooks(
        &session.room_id,
        &session.channel_id,
        &ChannelType::VOICE,
    );
    let decision = hooks
        .run(crate::voice::TranscriptionEvent::new(
            Arc::clone(session),
            words.text,
            crate::voice::TranscriptionEventOptions {
                language: words.language,
                ..Default::default()
            },
        ))
        .await;
    if decision.blocked.is_some() || decision.payload.text.trim().is_empty() {
        return Ok(None);
    }
    let mut message = InboundMessage::new(
        session.channel_id.clone(),
        session.participant_id.as_str(),
        TextContent::new(decision.payload.text),
    );
    message
        .metadata
        .insert("voice_session_id".into(), session.id.clone().into());
    let result = crate::voice::within_voice_session(
        Some(Arc::clone(session)),
        kit.process_inbound(
            message,
            ProcessInboundOptions {
                room_id: Some(session.room_id.clone()),
                defer_delivery: true,
                ..Default::default()
            },
        ),
    )
    .await?;
    if let Some(error) = result.error {
        return Err(error.message.into());
    }
    Ok(result.delivery)
}

async fn wait(handle: &DeliveryHandle) -> Result<(), ChannelError> {
    let result = handle.wait().await?;
    if let Some(error) = result.error {
        return Err(error.message.into());
    }
    if let Some(error) = result
        .delivery_results
        .into_values()
        .find_map(|delivery| delivery.error)
    {
        return Err(error.message.into());
    }
    Ok(())
}
