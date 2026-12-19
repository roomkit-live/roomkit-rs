//! Keep recognition running while the room decides and speaks.
mod continuous;
use super::{Bound, VoiceChannel, lock};
use crate::voice::pipeline::Recognition;
use crate::{
    CancelOptions, ChannelError, ConversationStore, DeliveryHandle, ProcessInboundOptions, RoomKit,
    WeakRoomKit,
    model::{InboundMessage, TextContent},
    voice::{
        AudioChunk, PartialTranscriptionEvent, PartialTranscriptionEventOptions, SttProvider,
        TranscriptionResult, VoiceBackend, pipeline::DuplexTurns,
    },
};
use futures_util::{StreamExt, stream};
use std::sync::Arc;
use tokio::sync::mpsc;

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) fn subscribe(&self, backend: &Arc<dyn VoiceBackend>) {
        let owner = Arc::downgrade(backend);
        let weak = Arc::downgrade(&self.0);
        let audio = backend.on_audio_received(Arc::new(move |session, bytes| {
            let bound = weak
                .upgrade()
                .and_then(|inner| lock(&inner.state).sessions.get(&session.id).cloned());
            let owner = owner.upgrade();
            Box::pin(async move {
                let Some(bound) = bound.filter(|b| {
                    Arc::ptr_eq(&b.session, &session)
                        && b.backend
                            .as_ref()
                            .zip(owner.as_ref())
                            .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
                }) else {
                    return Ok(());
                };
                if !bound.admitted() || !bound.input_open() {
                    return Ok(());
                }
                let mut chunk = AudioChunk::new(bytes);
                if let Some(format) = &bound.input_format {
                    chunk.sample_rate = format.sample_rate;
                    chunk.channels = format.channels;
                    chunk.format = super::formats::encoding(format.sample_width)?.into();
                }
                if let Some(rate) = lock(&session.metadata)
                    .get("transport_sample_rate")
                    .and_then(serde_json::Value::as_u64)
                {
                    chunk.sample_rate = u32::try_from(rate)?;
                }
                let native = bound
                    .native_inputs
                    .as_ref()
                    .and_then(|tap| lock(tap).take());
                super::VoiceChannelSession(bound)
                    .submit(chunk, native)
                    .await?;
                Ok(())
            })
        }));
        let weak = Arc::downgrade(&self.0);
        let disconnected = backend.on_client_disconnected(Arc::new(move |session| {
            if let Some(inner) = weak.upgrade() {
                Self(inner).unbind_session(&session);
            }
        }));
        let weak = Arc::downgrade(&self.0);
        let dtmf = backend.on_dtmf_received(Arc::new(move |session, tone| {
            let Some(inner) = weak.upgrade() else { return };
            let channel = Self(inner);
            let Some(input) = channel.bound_input(&session) else {
                return;
            };
            if let Some(hooks) = &input.0.hooks {
                let pipeline = channel.0.options.pipeline.as_ref();
                let redaction = pipeline.and_then(|p| p.dtmf_redaction.as_ref());
                let event = crate::voice::pipeline::dtmf::ObservedTone::new(tone, redaction)
                    .for_session(session);
                hooks.spawn(Box::pin(input.0.digits.report(hooks, event)));
            }
        }));
        let playback = self
            .0
            .output
            .as_ref()
            .filter(|_| self.backend().is_some_and(|b| !Arc::ptr_eq(b, backend)))
            .and_then(|o| o.subscribe_playback(backend.as_ref()));
        let ready = self.subscribe_ready(backend);
        if ready.is_none() {
            lock(&self.0.state)
                .ready_on_activation
                .push(Arc::downgrade(backend));
        }
        let barge_in = self.subscribe_barge_in(backend.as_ref());
        let taps = self.subscribe_aec_taps(backend.as_ref());
        let mut state = lock(&self.0.state);
        let remove = audio
            .into_iter()
            .chain(playback)
            .chain(ready)
            .chain(dtmf)
            .chain(disconnected)
            .chain(barge_in)
            .chain(taps);
        if state.closed {
            drop(state);
            for f in remove {
                f();
            }
        } else {
            state.unsubscribe.extend(remove);
        }
    }
    fn subscribe_barge_in(&self, backend: &dyn VoiceBackend) -> Option<Box<dyn FnOnce() + Send>> {
        use crate::voice::VoiceCapability;
        let options = &self.0.options;
        let enabled = options.barge_in_enabled();
        if !enabled || backend.capabilities() & VoiceCapability::BARGE_IN == VoiceCapability::NONE {
            return None;
        }
        let weak = Arc::downgrade(&self.0);
        backend.on_barge_in(Arc::new(move |session| {
            let Some(inner) = weak.upgrade() else { return };
            let bound = lock(&inner.state).sessions.get(&session.id).cloned();
            if let Some(bound) = bound.filter(|b| {
                Arc::ptr_eq(&b.session, &session) && !*b.stopped.borrow() && b.accepts_microphone()
            }) && let Some(id) = session.playback.id()
                && !bound.protects_reply(id)
                && let Some(kit) = inner.kit.get()
            {
                if let Some(monitor) = &bound.native_report {
                    monitor.report(kit, &bound, bound.backend.as_ref(), id);
                } else {
                    super::direct_cut::request(kit, &bound, bound.backend.as_ref(), id);
                }
            }
        }))
    }

    fn subscribe_aec_taps(&self, backend: &dyn VoiceBackend) -> Option<Box<dyn FnOnce() + Send>> {
        if !self.0.options.native_aec_taps(Some(backend)) {
            return None;
        }
        let weak = Arc::downgrade(&self.0);
        backend.on_aec_tap(Arc::new(move |session, stage, frame| {
            let bound = weak
                .upgrade()
                .and_then(|inner| lock(&inner.state).sessions.get(&session.id).cloned());
            if let Some(bound) = bound.filter(|b| Arc::ptr_eq(&b.session, &session))
                && bound.input_open()
                && bound.accepts_microphone()
                && !*bound.stopped.borrow()
                && let Some(input) = &bound.native_inputs
            {
                lock(input).receive(stage, frame);
            }
        }))
    }
}

fn backchannel(
    options: &super::VoiceChannelOptions,
    session: &str,
) -> Option<crate::voice::pipeline::backchannel::BackchannelGate> {
    options.interruption_config().and_then(|c| {
        crate::voice::pipeline::backchannel::BackchannelGate::configured(
            c,
            options
                .pipeline
                .as_ref()
                .and_then(|p| p.backchannel_detector.clone()),
            session.to_owned(),
        )
    })
}

pub(super) fn start<S: ConversationStore>(
    kit: WeakRoomKit<S>,
    options: &super::VoiceChannelOptions,
    recognizer: super::BoundRecognizer,
    bound: Arc<Bound>,
    audio: mpsc::Receiver<super::capture::Input>,
    judgments: Arc<tokio::sync::RwLock<()>>,
) -> tokio::task::JoinHandle<()> {
    let local = bound.vad.is_some();
    let semantic = options.pipeline.as_ref().and_then(|p| {
        Some(crate::voice::pipeline::SemanticTurns::new(
            p.turn_detector.clone()?,
            bound.session.id.clone(),
            p.turn_incomplete_wait_ms,
            kit.upgrade()?.inner.sends.clock(),
            judgments,
        ))
    });
    let turn_clock = semantic
        .as_ref()
        .map(crate::voice::pipeline::SemanticTurns::clock);
    let barge_in = options.barge_in_enabled();
    let turns_gate = backchannel(options, &bound.session.id);
    let local_wait = turns_gate
        .as_ref()
        .map(|gate| gate.local_wait(recognizer.streams_words));
    let backend = bound.backend.clone();
    let (probe, mut probes) = mpsc::channel(1);
    drop(bound.probes.set(probe));
    tokio::spawn(async move {
        let stt = recognizer.provider.as_deref();
        let mut stopped = bound.stopped.subscribe();
        let (tx, rx) = mpsc::channel(32);
        let work = async {
            if let Some(buffer) = &bound.batch {
                return super::batch::capture(&kit, &bound, audio, buffer).await;
            }
            let input = async {
                if local {
                    super::segmented::listen(
                        &kit,
                        &recognizer,
                        &bound,
                        audio,
                        tx,
                        turn_clock,
                        local_wait,
                    )
                    .await
                } else {
                    continuous::listen(
                        &kit,
                        stt,
                        &bound,
                        audio,
                        tx,
                        turn_clock.is_some(),
                        local_wait,
                    )
                    .await
                }
            };
            tokio::try_join!(
                input,
                route(
                    &kit,
                    &bound,
                    rx,
                    barge_in,
                    backend.as_ref(),
                    semantic,
                    turns_gate
                )
            )?;
            Ok::<_, ChannelError>(())
        };
        tokio::pin!(work);
        // Answer a test probe only after input and routing have both polled to Pending.
        let outcome = loop {
            tokio::select! {
                biased;
                _ = stopped.wait_for(|v| *v) => break Ok(()),
                result = &mut work => break result,
                Some(probe)=probes.recv()=>{let _=probe.send(());}
            }
        };
        if let Err(error) = &outcome {
            tracing::warn!(session = %bound.session.id, %error, "voice recognition or room delivery failed");
            if let Some(kit) = kit.upgrade() {
                kit.inner.wiring().voice_session_error(
                    &bound.session,
                    stt.map_or("VAD", SttProvider::name),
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

pub(super) async fn boundary_hook<S: ConversationStore, const START: bool>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
) {
    bound.activity.caller(START);
    let Some(kit) = kit.upgrade() else {
        return;
    };
    let session = &bound.session;
    answer_bridge(&kit, bound);
    let hooks = kit.inner.wiring().channel_hooks(
        &bound.room_id,
        session.routing_channel(),
        &bound.channel_type,
    );
    if hooks.has_turn_hooks::<crate::voice::SpeechBoundary<START>>() {
        hooks
            .observe_after_context(&crate::voice::SpeechBoundary::<START>(Arc::clone(session)))
            .await;
    }
}

struct Observer<'a, S: ConversationStore> {
    kit: &'a WeakRoomKit<S>,
    bound: &'a Arc<Bound>,
    backend: Option<&'a Arc<dyn VoiceBackend>>,
    barge_in: bool,
    awaiting_reply: &'a std::sync::atomic::AtomicBool,
}
impl<S: ConversationStore> crate::voice::pipeline::TurnObserver for Observer<'_, S> {
    fn holding_reply(&self) -> bool {
        self.bound.unheard.held()
    }

    fn attribute(
        &self,
        words: &TranscriptionResult,
        epoch: Option<u64>,
    ) -> Option<crate::voice::VoiceFuture<'static, Option<crate::voice::TranscriptionEvent>>> {
        let kit = self.kit.clone();
        let bound = Arc::clone(self.bound);
        let epoch =
            epoch.or_else(|| (bound.pipeline_speakers && !words.segments.is_empty()).then_some(0));
        let speaker = super::speakers::Attribution::new(words, epoch);
        let event = crate::voice::TranscriptionEvent::new(
            Arc::clone(&bound.session),
            words.text.clone(),
            speaker.options(words.language.clone()),
        );
        Some(Box::pin(async move {
            let Some(kit) = kit.upgrade() else {
                return Ok(None);
            };
            transcription(&kit, &bound, &speaker, event).await
        }))
    }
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
    fn awaits_words(&self, duration: std::time::Duration) -> bool {
        let position = self
            .backend
            .and_then(|b| b.rendered_audio(&self.bound.session));
        let current = lock(&self.bound.playing).played(position);
        self.bound.playback_history.awaits_words(duration, current)
    }

    fn allows_cut(&self, id: u64) -> bool {
        if !self.bound.accepts_microphone() || self.bound.protects_reply(id) {
            return false;
        }
        let position = self
            .backend
            .and_then(|b| b.rendered_audio(&self.bound.session));
        lock(&self.bound.playing)
            .timing(id, position)
            .is_some_and(|(played, _)| played >= self.bound.played_threshold)
    }
    fn caller_spoke(&self, id: u64) -> bool {
        if !self.barge_in {
            return false;
        }
        if super::direct_cut::claim(self.kit, self.bound, self.backend, id) {
            return true;
        }
        if self.bound.concurrent() && self.bound.session.playback.id() == Some(id) {
            super::interruption::cut_speaker_reply(self.bound, self.backend.map(AsRef::as_ref));
        } else if !self
            .awaiting_reply
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // A reply to another channel has no delivery handle in this input loop.
            super::direct_cut::request(self.kit, self.bound, self.backend, id);
            return true;
        }
        false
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

    fn overlapping_reply(&self) -> Option<String> {
        Some(lock(&self.bound.playing).words.clone())
    }
    fn echo_reference(&self, pending: bool) -> Option<String> {
        self.bound
            .playback_history
            .reference(self.bound, self.backend?.as_ref(), pending)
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
    let hooks =
        kit.inner
            .wiring()
            .channel_hooks(&bound.room_id, s.routing_channel(), &bound.channel_type);
    if !kit.inner.tasks.is_closing() && hooks.has_turn_hooks::<P>() {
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
    let hooks =
        kit.inner
            .wiring()
            .channel_hooks(&bound.room_id, s.routing_channel(), &bound.channel_type);
    if !result.text.trim().is_empty() {
        bound.activity.heard();
        answer_bridge(&kit, bound);
    }
    if hooks.has_turn_hooks::<PartialTranscriptionEvent>() {
        hooks
            .observe_and_wait(&PartialTranscriptionEvent::new(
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

// Keep the hook future in the stream so that a completed delivery cannot
// drop it halfway through a decision.
async fn prepare<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    event: Recognition,
) -> Result<Recognition, ChannelError> {
    let Recognition::LocalFinal(words, frame) = event else {
        return Ok(event);
    };
    let Some(resumed) = bound.unheard.next_final() else {
        return Ok(Recognition::LocalFinal(words, frame));
    };
    let Some(kit) = kit.upgrade() else {
        bound.unheard.resolve(&resumed, false);
        return Ok(Recognition::LocalFinal(words, frame));
    };
    let split = bound.diarized() && !words.segments.is_empty();
    let frame = frame.filter(|_| !split || words.segments.len() == 1);
    let mut turns = Vec::new();
    if split {
        for words in words.speaker_turns() {
            if let Some(turn) = admit_resumed(&kit, bound, words).await? {
                turns.push(turn);
            }
        }
    } else if let Some(turn) = admit_resumed(&kit, bound, words).await? {
        turns.push(turn);
    }
    let cancel = bound.unheard.resolve(&resumed, !turns.is_empty());
    if cancel && let Some(handle) = bound.unheard.concurrent(&resumed) {
        super::interruption::supersede(&kit, &bound.room_id, &handle).await?;
    }
    Ok(Recognition::Resumed(turns, frame, cancel))
}

async fn admit_resumed<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    mut words: TranscriptionResult,
) -> Result<Option<crate::voice::pipeline::CompletedTurn>, ChannelError> {
    if words.text.trim().is_empty() {
        return Ok(None);
    }
    // A local recognizer keeps one speaker epoch for the whole session.
    let epoch =
        (bound.diarized() || (bound.pipeline_speakers && !words.segments.is_empty())).then_some(0);
    let speaker = super::speakers::Attribution::new(&words, epoch);
    let event = crate::voice::TranscriptionEvent::new(
        Arc::clone(&bound.session),
        words.text.clone(),
        speaker.options(words.language.clone()),
    );
    Ok(transcription(kit, bound, &speaker, event)
        .await?
        .map(|event| {
            words.text.clone_from(&event.text);
            crate::voice::pipeline::CompletedTurn {
                words,
                epoch,
                attribution: Some(event),
                audio: None,
            }
        }))
}

async fn route<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    rx: mpsc::Receiver<Recognition>,
    barge_in: bool,
    backend: Option<&Arc<dyn VoiceBackend>>,
    semantic: Option<crate::voice::pipeline::SemanticTurns>,
    backchannel: Option<crate::voice::pipeline::backchannel::BackchannelGate>,
) -> Result<(), ChannelError> {
    let checks = bound
        .native_report
        .as_ref()
        .and_then(super::native_report::Monitor::checks);
    let events = stream::unfold((rx, checks), |(mut rx, mut checks)| async move {
        let event = super::native_report::next_event(&mut rx, checks.as_mut()).await?;
        Some((event, (rx, checks)))
    });
    let awaiting_reply = std::sync::atomic::AtomicBool::new(false);
    let mut turns = DuplexTurns::from_stream(events.then(|e| prepare(kit, bound, e)).boxed());
    turns.speaker_epoch = bound.diarized().then_some(0);
    turns.semantic = semantic;
    turns.backchannel = backchannel;
    turns.observe(Observer {
        awaiting_reply: &awaiting_reply,
        kit,
        bound,
        backend,
        barge_in,
    });
    if !barge_in || bound.concurrent() {
        return uninterrupted(kit, bound, turns, !barge_in).await;
    }
    while let Some(words) = turns.next_transcript().await? {
        let Some(kit) = kit.upgrade() else {
            return Ok(());
        };
        turns.take_direct_cut();
        let turn_start = backend.and_then(|b| b.rendered_audio(&bound.session));
        awaiting_reply.store(true, std::sync::atomic::Ordering::Release);
        let (handle, superseded) = turns.during_reply(submit(&kit, bound, words)).await?;
        let Some((id, handle, registration)) = handle else {
            awaiting_reply.store(false, std::sync::atomic::Ordering::Release);
            continue;
        };
        registration.bind(id, None);
        let _guard = super::interruption::Active(handle.clone());
        let cut = superseded || turns.during_playback("", || false, wait(&handle)).await?;
        awaiting_reply.store(false, std::sync::atomic::Ordering::Release);
        if cut && registration.superseded() {
            super::interruption::supersede(&kit, &bound.room_id, &handle).await?;
        } else if cut && turns.take_direct_cut() {
            // A direct utterance owns its cut and note. Supersede only the older model turn.
            turns
                .during_reply(async { Ok(handle.cancel(CancelOptions::default()).await?) })
                .await?;
        } else if cut {
            let position = backend.and_then(|b| b.rendered_audio(&bound.session));
            let playback = {
                let mut current = lock(&bound.playing);
                current.freeze(position);
                current.clone()
            };
            bound.cut.send_modify(|n| *n = n.wrapping_add(1));
            if bound.playback_history.flush
                && let Some(b) = backend
            {
                super::interruption::cancel(b.as_ref(), &bound.session).await;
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
    defer_announcements: bool,
) -> Result<(), ChannelError> {
    let mut pending = stream::FuturesUnordered::new();
    loop {
        tokio::select! {
            result = pending.next(), if !pending.is_empty() => { if let Some(result) = result { result?; } },
            result = turns.next_transcript(), if !bound.concurrent() || pending.len() < 16 => {
                let Some(words) = result? else { break; };
                let Some(kit) = kit.upgrade() else { break; };
                if pending.len() >= 16 { return Err("voice agent could not keep up with incoming turns".into()); }
                if defer_announcements { bound.session.playback.announcements_done().await; }
                if let Some((id,handle,registration)) = submit(&kit,bound,words).await? {
                    registration.bind(id.clone(), Some(handle.clone()));
                    let receiver = id.as_ref().filter(|_|bound.concurrent()).map(|id| {
                        let (tx,rx)=tokio::sync::oneshot::channel();
                        lock(&bound.speaker_replies).insert(id.clone(),tx);
                        rx
                    });
                    pending.push(wait_for_reply(kit,bound,id,handle,receiver,registration));
                }
            }
        }
    }
    while let Some(result) = pending.next().await {
        result?;
    }
    Ok(())
}

async fn wait_for_reply<S: ConversationStore>(
    kit: RoomKit<S>,
    bound: &Bound,
    id: Option<crate::model::EventId>,
    handle: DeliveryHandle,
    cut: Option<tokio::sync::oneshot::Receiver<super::interruption::SpeakerCut>>,
    _registration: super::unheard::Registration<'_>,
) -> Result<(), ChannelError> {
    let guard = super::interruption::Active(handle);
    let Some(cut) = cut else {
        return wait(&guard.0).await;
    };
    let outcome = tokio::select! {
        biased;
        change=cut => {
            let snapshot=change?;
            if bound.playback_history.flush && let Some(backend) = &bound.backend {
                super::interruption::cancel(backend.as_ref(), &bound.session).await;
            }
            let result=guard.0.cancel(CancelOptions::default()).await?;
            let start=snapshot.playback.start;
            super::interruption::record(&kit,bound,result,snapshot.playback,snapshot.position,start).await
        }
        result=wait(&guard.0) => result,
    };
    if let Some(id) = id {
        lock(&bound.speaker_replies).remove(&id);
    }
    outcome
}

type Submitted<'a> = (
    Option<crate::model::EventId>,
    DeliveryHandle,
    super::unheard::Registration<'a>,
);

pub(super) async fn submit<'a, S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &'a Bound,
    turn: crate::voice::pipeline::CompletedTurn,
) -> Result<Option<Submitted<'a>>, ChannelError> {
    bound
        .session
        .playback
        .pending_cuts
        .subscribe()
        .wait_for(|pending| *pending == 0)
        .await?;
    let session = &bound.session;
    // Capture can resume while the transcription hook awaits a decision.
    // Dropping this reservation on rejection leaves earlier deliveries intact.
    let registration = bound.unheard.register();
    let words = turn.words;
    if !words.text.trim().is_empty() {
        bound.activity.heard();
        answer_bridge(kit, bound);
    }
    let original = turn.audio.map(|frame| (words.text.clone(), frame));
    let epoch = turn
        .epoch
        .or_else(|| (bound.pipeline_speakers && !words.segments.is_empty()).then_some(0));
    let speaker = super::speakers::Attribution::new(&words, epoch);
    let event = if let Some(mut event) = turn.attribution {
        event.text = words.text;
        event
    } else {
        let event = crate::voice::TranscriptionEvent::new(
            Arc::clone(session),
            words.text,
            speaker.options(words.language),
        );
        let Some(event) = transcription(kit, bound, &speaker, event).await? else {
            return Ok(None);
        };
        event
    };
    if *bound.stopped.borrow() {
        return Ok(None);
    }
    bound.media.transcript(bound, &event.text).await;
    let mut message = InboundMessage::new(
        session.routing_channel().clone(),
        speaker.sender(&event, &session.participant_id),
        TextContent::new(event.text.clone()),
    );
    message
        .metadata
        .insert("voice_session_id".into(), session.id.clone().into());
    if let Some(event) = speaker.apply(bound, &event, &mut message.metadata) {
        kit.inner
            .wiring()
            .channel_hooks(
                &bound.room_id,
                session.routing_channel(),
                &bound.channel_type,
            )
            .observe_after_context(&event)
            .await;
    }
    if *bound.stopped.borrow() {
        return Ok(None);
    }
    let result = crate::voice::within_voice_session(
        Some(Arc::clone(session)),
        kit.process_inbound(
            message,
            ProcessInboundOptions {
                room_id: Some(bound.room_id.clone()),
                defer_delivery: true,
                ..Default::default()
            },
        ),
    )
    .await?;
    if let Some(error) = result.error {
        return Err(error.message.into());
    }
    if let Some(stored) = &result.event
        && let crate::model::EventContent::Text(text) = &stored.content
    {
        let audio = original
            .filter(|(words, _)| *words == text.body && *words == event.text)
            .map(|(_, frame)| frame);
        bound
            .dialogue
            .user(session.participant_id.as_str(), &text.body, audio);
    }
    Ok(result
        .delivery
        .map(|h| (result.event.map(|e| e.id), h, registration)))
}

pub(super) async fn wait(handle: &DeliveryHandle) -> Result<(), ChannelError> {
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

async fn transcription<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    speaker: &super::speakers::Attribution,
    event: crate::voice::TranscriptionEvent,
) -> Result<Option<crate::voice::TranscriptionEvent>, ChannelError> {
    let session = &bound.session;
    let hooks = kit.inner.wiring().channel_hooks(
        &bound.room_id,
        session.routing_channel(),
        &bound.channel_type,
    );
    let mut decision = hooks.run(event).await;
    if kit.inner.tasks.is_closing()
        || decision.blocked.is_some()
        || decision.payload.text.trim().is_empty()
    {
        return Ok(None);
    }
    speaker
        .check_participant(kit, session, &mut decision.payload)
        .await?;
    Ok(Some(decision.payload))
}

fn answer_bridge<S: ConversationStore>(kit: &RoomKit<S>, bound: &Bound) {
    let session = &bound.session;
    // A conversation on the bridge answers every leg, including a silent listener.
    if bound
        .media
        .bridge
        .as_ref()
        .is_some_and(|bridge| bridge.get_participant_count(&bound.room_id) > 1)
        && let Ok(channel) = kit.voice_channel(session.routing_channel())
    {
        for peer in channel.sessions(&bound.room_id) {
            peer.activity.answered();
        }
    }
}
