//! Deliver a room response to the active listeners of its binding.
use super::distribution::distribute;
use super::{Bound, VoiceChannel, interruption::Playback, lock};
use crate::{
    Channel, ChannelError, ConversationStore, DeliveryStream, default_inbound_event,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput,
        ChannelType, EventContent, EventType, InboundMessage, RoomContext, RoomEvent, RoomId,
        Visibility,
    },
    voice::{AudioChunk, TtsProvider, VoiceAudio, VoiceBackend, tts::spoken},
};
use futures_util::{
    StreamExt, TryStreamExt, future,
    stream::{self, BoxStream},
};
use std::sync::Arc;
use tokio::sync::mpsc;

impl<S: ConversationStore> Channel for VoiceChannel<S> {
    fn connect_session(
        &self,
        session: crate::model::InboundSession,
        room_id: RoomId,
        binding: ChannelBinding,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send {
        use futures_util::FutureExt;
        future::ready(session).map(move |session| {
            let voice = session
                .downcast::<crate::voice::VoiceSession>()
                .ok_or("expected a voice session")?;
            self.bind_session(voice, &room_id, binding).map(drop)
        })
    }
    async fn disconnect_session(
        &self,
        session: crate::model::InboundSession,
        _room_id: RoomId,
    ) -> Result<(), ChannelError> {
        let voice = session
            .downcast::<crate::voice::VoiceSession>()
            .ok_or("expected a voice session")?;
        self.release_connection(&voice).await
    }
    fn classic_greeting<'a>(
        &'a self,
        session: &'a crate::voice::VoiceSession,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> Option<crate::voice::VoiceFuture<'a>> {
        Some(Box::pin(self.say(session, text, voice)))
    }
    fn classic_voices(&self, entries: std::collections::HashMap<String, String>) {
        self.update_voice_map(entries);
    }
    fn classic_playback_wait<'a>(
        &'a self,
        room_id: &'a RoomId,
        timeout: std::time::Duration,
    ) -> Option<crate::channel::BoxFuture<'a, ()>> {
        Some(Box::pin(self.wait_playback_done(
            room_id,
            super::WaitPlaybackDoneOptions { timeout },
        )))
    }
    fn channel_traces(&self) -> Option<&crate::ChannelTraces> {
        Some(&self.0.traces)
    }
    fn sync_trace_emitter(&self) {
        if let Some(backend) = self.backend() {
            backend.set_trace_emitter(self.0.traces.emitter(self.channel_id()));
        }
    }
    fn resolve_trace_room(&self, session_id: Option<&str>) -> Option<RoomId> {
        lock(&self.0.state)
            .sessions
            .get(session_id?)
            .map(|b| b.room_id.clone())
    }
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        if self.0.video.get().is_some() {
            ChannelType::AUDIO_VIDEO
        } else {
            ChannelType::VOICE
        }
    }
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: if self.0.video.get().is_some() {
                [
                    ChannelMediaType::Audio,
                    ChannelMediaType::Video,
                    ChannelMediaType::Text,
                ]
                .into()
            } else {
                [ChannelMediaType::Audio, ChannelMediaType::Text].into()
            },
            supports_video: self.0.video.get().is_some(),
            supports_audio: true,
            supported_audio_formats: ["wav", "mp3", "ogg", "webm"].map(str::to_owned).into(),
            max_audio_duration_seconds: Some(3600),
            ..Default::default()
        }
    }
    fn supports_streaming_delivery(&self) -> bool {
        self.0.options.backend.is_some()
            && self.0.options.tts_mode != crate::voice::TtsMode::Batch
            && self
                .0
                .options
                .tts
                .as_ref()
                .is_some_and(|tts| tts.supports_streaming_input())
    }
    fn update_binding(&self, room: &RoomId, binding: &ChannelBinding) -> Result<(), ChannelError> {
        for bound in self.sessions(room) {
            let mut current = lock(&bound.binding);
            *current = binding.clone();
            if (binding.muted || !binding.access.writes())
                && let Some(monitor) = &bound.native_report
            {
                monitor.withdraw();
            }
        }
        Ok(())
    }
    fn on_room_detached(
        &self,
        room: RoomId,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send {
        for bound in self.sessions(&room) {
            self.unbind_session(&bound.session);
        }
        std::future::ready(Ok(()))
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        std::future::ready(Ok(default_inbound_event(self, &message, &context)))
    }
    async fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        _: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        if event.r#type == EventType::Report {
            // A reported event is never spoken: text from outside, for the
            // agents to judge, whose answer would be heard after it (RFC
            // §10.1.2 rule 6).
            return Ok(ChannelOutput::empty());
        }
        if !self.0.options.streaming
            && self.0.options.tts.is_some()
            && matches!(&event.content, EventContent::Text(_))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "VoiceChannel store-and-forward requires media storage",
            )
            .into());
        }
        if let (Some(tts), EventContent::Text(text)) = (&self.0.options.tts, &event.content) {
            let targets = self.listeners(&event, &binding);
            if targets.is_empty() {
                return Ok(ChannelOutput::empty());
            }
            let voice = lock(&self.0.voices)
                .get(event.source.channel_id.as_str())
                .cloned();
            let voice = voice.as_deref();
            let Some(text) = self.before_tts(&event, &text.body).await else {
                return Ok(ChannelOutput::empty());
            };
            let body = spoken(self.0.options.tts_filter.as_deref(), &text);
            if self.0.options.tts_filter.is_some() && body.is_empty() {
                return Ok(ChannelOutput::empty());
            }
            let limited = self
                .0
                .options
                .max_sentences
                .and_then(|limit| super::sentences::first(&body, limit));
            let body = limited.as_deref().unwrap_or(&body);
            let event = &event;
            let calls = targets.into_iter().map(|bound| async move {
                let bound = &bound;
                let Some(backend) = bound.backend.as_ref() else {
                    return false;
                };
                if let Err(error) = backend
                    .send_transcription(&bound.session, body, Some("assistant"))
                    .await
                {
                    tracing::warn!(%error,"sending assistant transcript");
                }
                let result = playback(
                    self.0.kit.get(),
                    bound,
                    backend.as_ref(),
                    Some(event),
                    body,
                    |context, first| async move {
                        let audio = tts.synthesize_stream(body, voice, context.as_ref());
                        send(bound, backend.as_ref(), audio, first).await
                    },
                )
                .await;
                report_synthesis(bound, tts.as_ref(), result).await
            });
            if future::join_all(calls).await.contains(&true) {
                self.after_tts(event, body.to_owned()).await;
            }
        }
        Ok(ChannelOutput::empty())
    }
    async fn deliver_stream(
        &self,
        stream: DeliveryStream,
        event: RoomEvent,
        binding: ChannelBinding,
        _: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        if let Some(tts) = &self.0.options.tts {
            let voice = lock(&self.0.voices)
                .get(event.source.channel_id.as_str())
                .cloned();
            let voice = voice.as_deref();
            let targets = self.listeners(&event, &binding);
            let mut senders = Vec::new();
            let mut plays = Vec::new();
            for target in targets {
                let (tx, rx) = mpsc::channel(8);
                senders.push(tx);
                plays.push(stream_reply(
                    self.0.kit.get(),
                    target,
                    tts.as_ref(),
                    voice,
                    &event,
                    rx,
                ));
            }
            let gate = self
                .0
                .kit
                .get()
                .and_then(crate::WeakRoomKit::upgrade)
                .map(|kit| {
                    kit.inner.wiring().channel_hooks(
                        &event.room_id,
                        &self.0.id,
                        &self.channel_type(),
                    )
                })
                .filter(
                    crate::turns::ChannelTurnHooks::has_turn_hooks::<crate::voice::TtsText<true>>,
                );
            let (distributed, results) = tokio::join!(
                distribute(
                    stream,
                    senders,
                    self.0.options.tts_filter.as_deref(),
                    gate,
                    self.0.options.max_sentences
                ),
                future::join_all(plays)
            );
            distributed?;
            if let Some(text) = results.into_iter().flatten().max_by_key(String::len) {
                self.after_tts(&event, text).await;
            }
        }
        Ok(ChannelOutput::empty())
    }
    async fn close(&self) {
        if let Err(error) = self.shutdown().await {
            tracing::warn!(%error, "closing call video");
        }
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) async fn before_tts(&self, event: &RoomEvent, text: &str) -> Option<String> {
        let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) else {
            return Some(text.to_owned());
        };
        let hooks =
            kit.inner
                .wiring()
                .channel_hooks(&event.room_id, &self.0.id, &self.channel_type());
        let result = hooks
            .run_if_reachable(crate::voice::TtsText::<true>(text.to_owned()))
            .await
            .ok()?;
        result.blocked.is_none().then_some(result.payload.0)
    }

    async fn after_tts(&self, event: &RoomEvent, text: String) {
        if let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) {
            let hooks =
                kit.inner
                    .wiring()
                    .channel_hooks(&event.room_id, &self.0.id, &self.channel_type());
            hooks
                .observe_and_wait(&crate::voice::TtsText::<false>(text))
                .await;
        }
    }

    fn listeners(&self, event: &RoomEvent, binding: &ChannelBinding) -> Vec<Arc<Bound>> {
        if binding.output_muted
            || event.r#type == EventType::System
            || event.visibility == Visibility::Internal
        {
            return Vec::new();
        }
        self.sessions(&event.room_id)
            .into_iter()
            .filter(|b| b.admitted())
            .collect()
    }
}

async fn report_synthesis(
    bound: &Bound,
    tts: &dyn TtsProvider,
    result: Result<(), ChannelError>,
) -> bool {
    let Err(error) = result else {
        return true;
    };
    tracing::warn!(session=%bound.session.id,provider=tts.name(),%error,"voice synthesis failed");
    if let Some(hooks) = &bound.hooks {
        hooks
            .emit(
                "tts_error",
                [
                    ("provider".into(), tts.name().into()),
                    ("error".into(), error.to_string().into()),
                    ("session_id".into(), bound.session.id.clone().into()),
                ]
                .into_iter()
                .collect(),
            )
            .await;
    }
    false
}

async fn stream_reply<S: ConversationStore>(
    kit: Option<&crate::WeakRoomKit<S>>,
    bound: Arc<Bound>,
    tts: &dyn TtsProvider,
    voice: Option<&str>,
    event: &RoomEvent,
    rx: mpsc::Receiver<String>,
) -> Option<String> {
    let backend = bound.backend.as_deref()?;
    let spoken = std::sync::Mutex::new(String::new());
    let delivered = &spoken;
    let mut stopped = bound.stopped.subscribe();
    let mut cut = bound.cut.subscribe();
    let play = async {
        let mut rx = rx;
        // A silent decision must never open a TTS request.
        let Some(first) = rx.recv().await else {
            return Ok(());
        };
        let listener = &*bound;
        playback(
            kit,
            listener,
            backend,
            Some(event),
            "",
            |context, gate| async move {
                let text = stream::once(async move { Ok(first) })
                    .chain(stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|text| (Ok(text), rx))
                    }))
                    .inspect_ok(|piece: &String| {
                        lock(delivered).push_str(piece);
                        lock(&listener.playing).words.push_str(piece);
                    })
                    .boxed();
                let chunks = tts.synthesize_stream_input(text, voice, context.as_ref());
                send(listener, backend, chunks, gate).await
            },
        )
        .await
    };
    let result = tokio::select! {
        biased;
        _ = stopped.wait_for(|v| *v) => return None,
        _ = cut.changed() => return None,
        result = play => result,
    };
    if !report_synthesis(&bound, tts, result).await {
        return None;
    }
    let text = spoken
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !text.is_empty()
        && let Err(error) = backend
            .send_transcription(&bound.session, &text, Some("assistant"))
            .await
    {
        tracing::warn!(%error,"sending streamed assistant transcript");
    }
    (!text.is_empty()).then_some(text)
}

async fn playback<'a, S: ConversationStore, F: Future<Output = Result<(), ChannelError>>>(
    kit: Option<&crate::WeakRoomKit<S>>,
    bound: &'a Bound,
    backend: &dyn VoiceBackend,
    event: Option<&RoomEvent>,
    words: &str,
    synthesize: impl FnOnce(
        Option<crate::voice::TtsContext>,
        Option<super::unheard::FirstAudio<'a>>,
    ) -> F,
) -> Result<(), ChannelError> {
    let mut cut = bound.cut.subscribe();
    let mut stopped = bound.stopped.subscribe();
    let first = bound
        .unheard
        .first_audio(event.and_then(|e| e.responds_to.as_ref()));
    let cancelled = async {
        if let Some(gate) = &first {
            gate.cancelled().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let gate = first.clone();
    let mut replaced = None;
    let output = bound.session.playback.play(
        super::idle::Kind::Reply,
        async |barge_in| {
            if !barge_in {
                replaced = Some(super::direct_cut::replacement(bound, backend));
            }
            if !barge_in || bound.playback_history.flush {
                super::interruption::cancel(backend, &bound.session).await;
            }
        },
        |id| async move {
            // Only locally segmented speech is queued by DISABLED. A continuous
            // recognizer can still admit the next turn while a response drains.
            let _announcement = bound
                .vad
                .is_some()
                .then(|| bound.session.playback.announce());
            *lock(&bound.playing) =
                Playback::new(id, event, words, backend.rendered_audio(&bound.session));
            let speaker = event.map_or(bound.session.routing_channel().as_str(), |e| {
                e.source.channel_id.as_str()
            });
            let context = bound.dialogue.begin(&bound.session.id, speaker);
            synthesize(context, gate).await
        },
    );
    tokio::select! {
        biased;
        _ = stopped.wait_for(|v| *v) => Ok(()),
        _ = cut.changed() => Ok(()),
        () = cancelled => Ok(()),
        result = output => result,
    }?;
    super::direct_cut::report_replacement(kit, replaced).await
}

pub(super) async fn send(
    bound: &Bound,
    backend: &dyn VoiceBackend,
    chunks: BoxStream<'_, Result<AudioChunk, ChannelError>>,
    first: Option<super::unheard::FirstAudio<'_>>,
) -> Result<(), ChannelError> {
    let _echo = bound.output.as_ref().and_then(|o| o.begin_playback());
    let chunks = super::output::processed_for_reply(
        first,
        bound.output.as_ref(),
        bound.recording.as_ref(),
        bound.speech_taps.as_ref().filter(|t| t.captures_output()),
        chunks,
    );
    let measured = stream::unfold(
        (chunks, PcmLength::default()),
        |(mut chunks, mut length)| async move {
            let Some(chunk) = chunks.next().await else {
                lock(&bound.playing).duration = length.duration();
                return None;
            };
            if let Ok(chunk) = &chunk
                && !chunk.data.is_empty()
            {
                let epoch = bound
                    .room_audio
                    .get()
                    .map_or(0, crate::recorder::SessionAudio::epoch);
                bound.level::<false>(&chunk.data).await;
                bound.media.sent(bound, chunk, epoch);
                bound.dialogue.capture(chunk);
                length.add(chunk);
                lock(&bound.playing).note_chunk(length.duration());
            }
            Some((chunk, (chunks, length)))
        },
    );
    let mut progress = super::history::Progress::new(bound, backend);
    backend
        .send_audio(&bound.session, VoiceAudio::Stream(measured.boxed()))
        .await?;
    progress.drained = true;
    bound.activity.answered();
    Ok(())
}

#[derive(Default)]
struct PcmLength {
    format: Option<(u32, u16)>,
    bytes: u128,
    unknown: bool,
}
impl PcmLength {
    fn add(&mut self, chunk: &AudioChunk) {
        if chunk.data.is_empty() {
            return;
        }
        let format = (chunk.sample_rate, chunk.channels);
        self.unknown |= chunk.format != "pcm_s16le"
            || chunk.channels == 0
            || chunk.sample_rate == 0
            || self.format.is_some_and(|f| f != format);
        self.format = Some(format);
        self.bytes += chunk.data.len() as u128;
    }
    fn duration(&self) -> Option<std::time::Duration> {
        let (rate, channels) = self.format?;
        if self.unknown {
            return None;
        }
        let samples = self.bytes / (2 * u128::from(channels));
        Some(std::time::Duration::from_nanos(
            u64::try_from(samples * 1_000_000_000 / u128::from(rate)).ok()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn calculate_pcm_duration_once_across_network_boundaries() {
        let mut length = PcmLength::default();
        for bytes in [vec![1], vec![0, 2, 0, 3, 0]] {
            let mut chunk = AudioChunk::new(bytes.into());
            chunk.sample_rate = 24_000;
            length.add(&chunk);
        }
        assert_eq!(
            length.duration(),
            Some(std::time::Duration::from_micros(125))
        );
    }
}
