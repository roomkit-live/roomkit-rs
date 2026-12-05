//! Deliver a room response to the active listeners of its binding.
use super::{Bound, VoiceChannel, lock};
use crate::{
    Channel, ChannelError, ConversationStore, DeliveryStream, StreamItem, default_inbound_event,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput,
        ChannelType, EventContent, EventType, InboundMessage, RoomContext, RoomEvent, RoomId,
        Visibility,
    },
    voice::{AudioChunk, TtsProvider, TtsStreamFilter, VoiceAudio, VoiceBackend, tts::spoken},
};
use futures_util::{
    StreamExt, TryStreamExt, future,
    stream::{self, BoxStream},
};
use std::sync::Arc;
use tokio::sync::mpsc;

impl<S: ConversationStore> Channel for VoiceChannel<S> {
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
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::VOICE
    }
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: [ChannelMediaType::Audio, ChannelMediaType::Text].into(),
            supports_audio: true,
            supported_audio_formats: ["wav", "mp3", "ogg", "webm"].map(str::to_owned).into(),
            max_audio_duration_seconds: Some(3600),
            ..Default::default()
        }
    }
    fn supports_streaming_delivery(&self) -> bool {
        self.0.options.backend.is_some()
            && self
                .0
                .options
                .tts
                .as_ref()
                .is_some_and(|t| t.supports_streaming_input())
    }
    fn update_binding(&self, room: &RoomId, binding: &ChannelBinding) -> Result<(), ChannelError> {
        for bound in self.sessions(room) {
            *lock(&bound.binding) = binding.clone();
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
        if let (Some(tts), Some(backend), EventContent::Text(text)) =
            (&self.0.options.tts, &self.0.options.backend, &event.content)
        {
            let voice = self
                .0
                .options
                .voice_map
                .get(event.source.channel_id.as_str())
                .map(String::as_str);
            let body = spoken(self.0.options.tts_filter.as_deref(), &text.body);
            if self.0.options.tts_filter.is_some() && body.is_empty() {
                return Ok(ChannelOutput::empty());
            }
            let body = body.as_ref();
            let calls = self
                .listeners(&event, &binding)
                .into_iter()
                .map(|bound| async move {
                    playback(
                        &bound,
                        backend.as_ref(),
                        Some(body),
                        tts.synthesize_stream(body, voice, None),
                    )
                    .await
                });
            for result in future::join_all(calls).await {
                result?;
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
        if let (Some(tts), Some(backend)) = (&self.0.options.tts, &self.0.options.backend) {
            let voice = self
                .0
                .options
                .voice_map
                .get(event.source.channel_id.as_str())
                .map(String::as_str);
            let targets = self.listeners(&event, &binding);
            let mut senders = Vec::new();
            let mut plays = Vec::new();
            for target in targets {
                let (tx, rx) = mpsc::channel(8);
                senders.push(tx);
                plays.push(stream_reply(
                    target,
                    tts.as_ref(),
                    backend.as_ref(),
                    voice,
                    rx,
                ));
            }
            let (distributed, results) = tokio::join!(
                distribute(stream, senders, self.0.options.tts_filter.as_deref()),
                future::join_all(plays)
            );
            distributed?;
            for result in results {
                result?;
            }
        }
        Ok(ChannelOutput::empty())
    }
    async fn close(&self) {
        self.shutdown().await;
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    fn listeners(&self, event: &RoomEvent, binding: &ChannelBinding) -> Vec<Arc<Bound>> {
        if binding.output_muted
            || event.r#type == EventType::System
            || event.visibility == Visibility::Internal
        {
            return Vec::new();
        }
        self.sessions(&event.room_id)
    }
}

async fn distribute(
    mut items: DeliveryStream,
    mut senders: Vec<mpsc::Sender<String>>,
    prototype: Option<&dyn TtsStreamFilter>,
) -> Result<(), ChannelError> {
    let mut filter = prototype.map(|p| {
        let mut f = p.clone_filter();
        f.reset();
        f
    });
    while !senders.is_empty() {
        let next = tokio::select! {
            _ = future::join_all(senders.iter().map(mpsc::Sender::closed)) => break,
            next = items.next() => next.transpose()?,
        };
        let finished = next.is_none();
        if finished && items.cut() {
            break;
        }
        let piece = match (next, filter.as_deref_mut()) {
            (Some(StreamItem::Text(piece)), None) => piece,
            (Some(StreamItem::Text(piece)), Some(f)) => f.feed(&piece),
            (Some(StreamItem::Row(row)), Some(f)) if row.r#type == EventType::ToolCallStart => {
                f.end_segment()
            }
            (None, Some(f)) => f.flush(),
            (None, None) => break,
            _ => continue,
        };
        if !piece.is_empty() {
            senders = send_piece(senders, &piece).await;
        }
        if finished {
            break;
        }
    }
    Ok(())
}

async fn send_piece(senders: Vec<mpsc::Sender<String>>, piece: &str) -> Vec<mpsc::Sender<String>> {
    let mut live = Vec::with_capacity(senders.len());
    for tx in senders {
        if tx.send(piece.to_owned()).await.is_ok() {
            live.push(tx);
        }
    }
    live
}

async fn stream_reply(
    bound: Arc<Bound>,
    tts: &dyn TtsProvider,
    backend: &dyn VoiceBackend,
    voice: Option<&str>,
    rx: mpsc::Receiver<String>,
) -> Result<(), ChannelError> {
    let mut stopped = bound.stopped.subscribe();
    let mut cut = bound.cut.subscribe();
    let play = async {
        let mut rx = rx;
        // A silent decision must never open a TTS request.
        let Some(first) = rx.recv().await else {
            return Ok(());
        };
        let text = stream::once(async move { Ok(first) })
            .chain(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|text| (Ok(text), rx))
            }))
            .inspect_ok(|piece: &String| lock(&bound.words).push_str(piece))
            .boxed();
        playback(
            &bound,
            backend,
            None,
            tts.synthesize_stream_input(text, voice, None),
        )
        .await
    };
    tokio::select! {
        biased;
        _ = stopped.wait_for(|v| *v) => Ok(()),
        _ = cut.changed() => Ok(()),
        result = play => result,
    }
}

async fn playback(
    bound: &Bound,
    backend: &dyn VoiceBackend,
    words: Option<&str>,
    chunks: BoxStream<'_, Result<AudioChunk, ChannelError>>,
) -> Result<(), ChannelError> {
    let mut cut = bound.cut.subscribe();
    let mut stopped = bound.stopped.subscribe();
    tokio::select! {
        biased;
        _ = stopped.wait_for(|v| *v) => Ok(()),
        _ = cut.changed() => Ok(()),
        result = bound.session.playback.play(false, || backend.interrupt(&bound.session),
            send(bound, backend, words, chunks)) => result,
    }
}

pub(super) async fn send(
    bound: &Bound,
    backend: &dyn VoiceBackend,
    words: Option<&str>,
    chunks: BoxStream<'_, Result<AudioChunk, ChannelError>>,
) -> Result<(), ChannelError> {
    *lock(&bound.playback_start) = backend.rendered_audio(&bound.session);
    *lock(&bound.duration) = None;
    words
        .unwrap_or_default()
        .clone_into(&mut lock(&bound.words));
    let measured = stream::unfold(
        (chunks, PcmLength::default()),
        |(mut chunks, mut length)| async move {
            let Some(chunk) = chunks.next().await else {
                *lock(&bound.duration) = length.duration();
                return None;
            };
            if let Ok(chunk) = &chunk {
                length.add(chunk);
            }
            Some((chunk, (chunks, length)))
        },
    );
    backend
        .send_audio(&bound.session, VoiceAudio::Stream(measured.boxed()))
        .await?;
    if backend.feeds_aec_reference() {
        *lock(&bound.echo_tail) = Some((
            lock(&bound.words).clone(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
        ));
    }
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
