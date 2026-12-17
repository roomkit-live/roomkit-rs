//! Sentence synthesis from a stream of approved text (RFC §12.2).
use super::{
    AudioChunk, ChannelError, DialogueTurn, TtsContext, TtsContextLevel, TtsProvider, VoiceFuture,
    VoiceInfo,
};
use crate::model::AudioContent;
use futures_util::{
    TryStreamExt,
    stream::{self, BoxStream},
};
use std::{collections::BTreeMap, sync::Arc, task::Poll};

/// Send one approved sentence per synthesis request. Each request may incur a charge.
pub struct StreamingTtsAdapter {
    provider: Arc<dyn TtsProvider>,
}

impl std::fmt::Debug for StreamingTtsAdapter {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("StreamingTtsAdapter")
            .field("provider", &self.provider.name())
            .finish()
    }
}

impl StreamingTtsAdapter {
    /// Wrap a provider that accepts complete text. The voice channel splits and filters it.
    ///
    /// # Errors
    /// Rejects a provider that already accepts streaming text input.
    pub fn new(provider: Arc<dyn TtsProvider>) -> Result<Self, ChannelError> {
        if provider.supports_streaming_input() {
            return Err("adapted TTS requires a provider without streaming text input".into());
        }
        Ok(Self { provider })
    }
}

impl TtsProvider for StreamingTtsAdapter {
    fn supports_streaming_input(&self) -> bool {
        true
    }

    fn synthesize_stream_input<'a>(
        &'a self,
        mut text: BoxStream<'a, Result<String, ChannelError>>,
        voice: Option<&'a str>,
        context: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        // The provider stream borrows its sentence. Keep both in one future,
        // polled only by the consumer. Dropping it cancels both streams.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let mut render = Box::pin(async move {
            let mut end: Option<AudioChunk> = None;
            while let Some(sentence) = text.try_next().await? {
                let sentence = sentence.trim();
                if sentence.is_empty() {
                    continue;
                }
                let mut audio = self.provider.synthesize_stream(sentence, voice, context);
                let mut size = 0;
                while let Some(mut chunk) = audio.try_next().await? {
                    if chunk.data.is_empty() {
                        continue;
                    }
                    if !matches!(chunk.format.as_str(), "pcm" | "pcm_s16le")
                        || chunk.channels == 0
                        || chunk.sample_rate == 0
                    {
                        return Err(
                            "expected PCM16 with a valid sample rate and channel count".into()
                        );
                    }
                    let marker = end.get_or_insert_with(|| AudioChunk {
                        data: bytes::Bytes::new(),
                        timestamp_ms: None,
                        is_final: true,
                        ..chunk.clone()
                    });
                    if chunk.sample_rate != marker.sample_rate || chunk.channels != marker.channels
                    {
                        return Err(
                            "TTS sample rate or channel count changed during a reply".into()
                        );
                    }
                    size += chunk.data.len();
                    chunk.is_final = false;
                    tx.send(chunk).await.map_err(|_| "speech cancelled")?;
                    // Yield this chunk before requesting even one more sample.
                    drop(tx.reserve().await.map_err(|_| "speech cancelled")?);
                }
                if let Some(marker) = &end
                    && !size.is_multiple_of(2 * usize::from(marker.channels))
                {
                    return Err("incomplete TTS PCM16 sample frame".into());
                }
            }
            if let Some(marker) = end {
                tx.send(marker).await.map_err(|_| "speech cancelled")?;
            }
            Ok::<(), ChannelError>(())
        });
        let mut done = false;
        Box::pin(stream::poll_fn(move |cx| {
            if !done && let Poll::Ready(result) = render.as_mut().poll(cx) {
                done = true;
                if let Err(error) = result {
                    return Poll::Ready(Some(Err(error)));
                }
            }
            rx.poll_recv(cx).map(|chunk| chunk.map(Ok))
        }))
    }

    fn name(&self) -> &str {
        self.provider.name()
    }
    fn default_voice(&self) -> Option<&str> {
        self.provider.default_voice()
    }
    fn max_dialogue_speakers(&self) -> usize {
        self.provider.max_dialogue_speakers()
    }
    fn list_voices<'a>(
        &'a self,
        language: Option<&'a str>,
        gender: Option<&'a str>,
        query: Option<&'a str>,
    ) -> VoiceFuture<'a, Vec<VoiceInfo>> {
        self.provider.list_voices(language, gender, query)
    }
    /// Accept both complete and incremental scripts for a streaming mix (RFC §12.2).
    fn supports_dialogue_streaming(&self) -> bool {
        self.provider.supports_dialogue_streaming()
    }
    /// Stream one mix of a complete, validated script (RFC §12.2).
    fn synthesize_dialogue_stream<'a>(
        &'a self,
        turns: &'a [DialogueTurn],
        voices: &'a BTreeMap<String, String>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.provider.synthesize_dialogue_stream(turns, voices)
    }
    /// Stream one mix as lines arrive, with the full cast declared up front (RFC §12.2).
    fn synthesize_dialogue_stream_input<'a>(
        &'a self,
        turns: BoxStream<'a, Result<DialogueTurn, ChannelError>>,
        voices: &'a BTreeMap<String, String>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.provider
            .synthesize_dialogue_stream_input(turns, voices)
    }
    fn synthesize_dialogue<'a>(
        &'a self,
        turns: &'a [DialogueTurn],
        voices: &'a BTreeMap<String, String>,
    ) -> VoiceFuture<'a, AudioContent> {
        self.provider.synthesize_dialogue(turns, voices)
    }
    fn synthesize<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> VoiceFuture<'a, AudioContent> {
        self.provider.synthesize(text, voice)
    }
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
        context: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.provider.synthesize_stream(text, voice, context)
    }
    fn context_level(&self) -> TtsContextLevel {
        self.provider.context_level()
    }
    fn release_context(&self, id: &str) {
        self.provider.release_context(id);
    }
    fn warmup(&self) -> VoiceFuture<'_> {
        self.provider.warmup()
    }
    fn close(&self) -> VoiceFuture<'_> {
        self.provider.close()
    }
}
