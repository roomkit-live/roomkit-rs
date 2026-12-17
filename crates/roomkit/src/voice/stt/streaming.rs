//! Streaming previews and one complete recognition per utterance (RFC §12.2).

use super::{AudioChunk, ChannelError, SttAudio, SttProvider, TranscriptionResult, VoiceFuture};
use bytes::Bytes;
use futures_util::{
    FutureExt, StreamExt,
    stream::{self, BoxStream},
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;

type Audio<'a> = BoxStream<'a, Result<AudioChunk, ChannelError>>;
type Words<'a> = BoxStream<'a, Result<TranscriptionResult, ChannelError>>;

/// Durations in audio time for one streaming utterance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamingSttConfig {
    /// Minimum new audio between prefix decodes. A native preview sets its own pace.
    pub interval_ms: u32,
    /// Limit buffered previews. A complete VAD frame is recognized independently.
    pub max_segment_ms: u32,
}

impl Default for StreamingSttConfig {
    fn default() -> Self {
        Self {
            interval_ms: 600,
            max_segment_ms: 30_000,
        }
    }
}

/// Optional preview recognizer and timing settings.
#[derive(Clone, Default)]
pub struct StreamingSttAdapterOptions {
    /// Leave unset to decode growing prefixes with the batch recognizer.
    pub preview: Option<Arc<dyn SttProvider>>,
    /// Leave unset to use the default interval and utterance limit.
    pub config: Option<StreamingSttConfig>,
}

impl std::fmt::Debug for StreamingSttAdapterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingSttAdapterOptions")
            .field("preview", &self.preview.as_ref().map(|p| p.name()))
            .field("config", &self.config)
            .finish()
    }
}

/// A batch recognizer with interim text from growing prefixes or a separate
/// streaming recognizer. Supply one stream per utterance, with a local VAD
/// in a voice channel. Closing the adapter closes both providers.
pub struct StreamingSttAdapter {
    provider: Arc<dyn SttProvider>,
    preview: Option<Arc<dyn SttProvider>>,
    config: StreamingSttConfig,
    closed: AtomicBool,
}

impl std::fmt::Debug for StreamingSttAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingSttAdapter")
            .field("provider", &self.provider.name())
            .field("preview", &self.preview.as_ref().map(|p| p.name()))
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl StreamingSttAdapter {
    /// Create a recognizer. With no preview, the provider re-reads growing prefixes.
    ///
    /// # Errors
    /// Returns an error for zero durations, a diarizing provider or a preview
    /// that cannot recognize a stream independently of the batch pass.
    pub fn new(
        provider: Arc<dyn SttProvider>,
        options: StreamingSttAdapterOptions,
    ) -> Result<Self, ChannelError> {
        let StreamingSttAdapterOptions { preview, config } = options;
        let config = config.unwrap_or_default();
        if config.interval_ms == 0 || config.max_segment_ms == 0 {
            return Err("interval_ms and max_segment_ms must be positive".into());
        }
        if provider.supports_diarization() {
            return Err("streaming STT cannot preserve diarization across utterances".into());
        }
        if preview.as_ref().is_some_and(|p| {
            Arc::ptr_eq(&provider, p) || !p.supports_streaming() || p.requires_stream_end()
        }) {
            return Err("preview must be a separate native streaming STT provider".into());
        }
        Ok(Self {
            provider,
            preview,
            config,
            closed: AtomicBool::new(false),
        })
    }

    fn check_language(&self, language: Option<&str>) -> Result<(), ChannelError> {
        if language.is_some() && !self.supports_language_override() {
            return Err("all STT providers must support a per-call language override".into());
        }
        Ok(())
    }

    fn previews<'a>(
        &'a self,
        rx: watch::Receiver<Recording>,
        language: Option<&'a str>,
    ) -> Words<'a> {
        let prefixes = self.preview.is_none().then_some(self.config.interval_ms);
        // A single cursor in the recording coalesces all input received
        // during a slow decode. Never queue a backlog of prefix snapshots.
        let chunks = stream::unfold((rx, 0), move |(mut rx, offset)| async move {
            loop {
                rx.changed().await.ok()?;
                // The capture has stopped. Never start a queued prefix now.
                rx.has_changed().ok()?;
                let chunk = rx.borrow_and_update().snapshot(offset, prefixes);
                if let Some((audio, end)) = chunk {
                    return Some((audio, (rx, end)));
                }
            }
        });
        if let Some(preview) = &self.preview {
            preview.transcribe_stream(chunks.map(Ok).boxed(), language)
        } else {
            chunks
                .then(move |audio| self.provider.transcribe(SttAudio::Chunk(audio), language))
                .boxed()
        }
    }
}

impl SttProvider for StreamingSttAdapter {
    fn supports_streaming(&self) -> bool {
        true
    }

    fn requires_stream_end(&self) -> bool {
        true
    }

    fn supports_language_override(&self) -> bool {
        self.provider.supports_language_override()
            && self
                .preview
                .as_ref()
                .is_none_or(|p| p.supports_language_override())
    }

    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            self.check_language(language)?;
            // The buffer limit applies only to the growing preview recording.
            match &audio {
                SttAudio::Chunk(c) => check_chunk(c)?,
                SttAudio::Frame(f) => {
                    f.validate()?;
                    if f.sample_width != 2 {
                        return Err("streaming STT expects PCM16".into());
                    }
                }
                SttAudio::Content(_) => {}
            }
            let result = self.provider.transcribe(audio, language).await?;
            if !result.is_final {
                return Err("the batch STT provider did not return a final transcript".into());
            }
            Ok(result)
        })
    }

    fn transcribe_stream<'a>(&'a self, audio: Audio<'a>, language: Option<&'a str>) -> Words<'a> {
        if let Err(error) = self.check_language(language) {
            return stream::once(async move { Err(error) }).boxed();
        }
        let (tx, rx) = watch::channel(Recording::default());
        let read = capture(audio, tx, self.config.max_segment_ms).boxed();
        let previews = self.previews(rx, language);
        // Both futures belong to the stream and are dropped on cancellation.
        // End of input wins over late previews, including a stalled decoder.
        let state = Some((read, previews, String::new()));
        stream::try_unfold(state, move |state| async move {
            let Some((mut read, mut previews, mut last)) = state else {
                return Ok(None);
            };
            let recording = loop {
                tokio::select! {
                    biased;
                    audio = &mut read => {
                        if audio.is_err() && self.preview.is_none() {
                            // An interrupted prefix may still own a worker thread.
                            // Capture dropped the sender, so no new decode can start.
                            drop(previews.next().await);
                        }
                        break audio?;
                    }
                    result = previews.next() => match result {
                        Some(Ok(words)) => {
                            let text = words.text.trim();
                            if !text.is_empty() && text != last {
                                text.clone_into(&mut last);
                                let preview = TranscriptionResult {
                                    is_final: false,
                                    confidence: words.confidence,
                                    language: words.language,
                                    ..TranscriptionResult::new(words.text)
                                };
                                return Ok(Some((preview, Some((read, previews, last)))));
                            }
                        }
                        Some(Err(error)) => {
                            tracing::warn!(%error, "STT preview failed, continuing with full audio");
                            break read.await?;
                        }
                        None => break read.await?,
                    }
                }
            };
            drop(previews);
            let Some(chunk) = recording else { return Ok(None) };
            let result = self.transcribe(SttAudio::Chunk(chunk), language).await?;
            Ok(Some((result, None)))
        }).boxed()
    }

    fn warmup(&self) -> VoiceFuture<'_> {
        Box::pin(async {
            self.provider.warmup().await?;
            if let Some(preview) = &self.preview {
                preview.warmup().await?;
            }
            Ok(())
        })
    }

    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async {
            if self.closed.swap(true, Ordering::AcqRel) {
                return Ok(());
            }
            let preview = match &self.preview {
                Some(preview) => preview.close().await,
                None => Ok(()),
            };
            preview.and(self.provider.close().await)
        })
    }
}

fn check_chunk(chunk: &AudioChunk) -> Result<(), ChannelError> {
    if !matches!(chunk.format.as_str(), "pcm" | "pcm_s16le")
        || !(1..=192_000).contains(&chunk.sample_rate)
        || !matches!(chunk.channels, 1 | 2)
        || !chunk
            .data
            .len()
            .is_multiple_of(2 * usize::from(chunk.channels))
    {
        return Err("expected complete mono or stereo PCM16 frames at 1 to 192000 Hz".into());
    }
    Ok(())
}

fn check_duration(bytes: usize, channels: u16, rate: u32, limit: u32) -> Result<(), ChannelError> {
    let frames = bytes / (2 * usize::from(channels));
    if frames as u128 * 1000 > u128::from(limit) * u128::from(rate) {
        return Err("STT utterance exceeds max_segment_ms".into());
    }
    Ok(())
}

#[derive(Default)]
struct Recording {
    first: Option<AudioChunk>,
    pcm: Vec<u8>,
}

impl Recording {
    fn append(&mut self, mut chunk: AudioChunk, limit: u32) -> Result<(), ChannelError> {
        check_chunk(&chunk)?;
        check_duration(
            self.pcm.len() + chunk.data.len(),
            chunk.channels,
            chunk.sample_rate,
            limit,
        )?;
        if self.first.as_ref().is_some_and(|first| {
            first.sample_rate != chunk.sample_rate || first.channels != chunk.channels
        }) {
            return Err("cannot change sample rate or channels within an STT utterance".into());
        }
        self.pcm.extend_from_slice(&chunk.data);
        if self.first.is_none() {
            chunk.data = Bytes::new();
            self.first = Some(chunk);
        }
        Ok(())
    }

    fn snapshot(&self, offset: usize, interval: Option<u32>) -> Option<(AudioChunk, usize)> {
        let mut chunk = self.first.clone()?;
        let width = 2 * usize::from(chunk.channels);
        let frames = (self.pcm.len() - offset) / width;
        let rate = u128::from(chunk.sample_rate);
        if interval.is_some_and(|ms| frames as u128 * 1000 < rate * u128::from(ms)) {
            return None;
        }
        let start = if interval.is_some() { 0 } else { offset };
        let elapsed = i64::try_from((start / width) as u128 * 1000 / rate).ok()?;
        chunk.timestamp_ms = chunk.timestamp_ms.map(|t| t.saturating_add(elapsed));
        chunk.data = Bytes::copy_from_slice(self.pcm.get(start..)?);
        Some((chunk, self.pcm.len()))
    }
}

async fn capture(
    mut source: Audio<'_>,
    tx: watch::Sender<Recording>,
    limit: u32,
) -> Result<Option<AudioChunk>, ChannelError> {
    while let Some(chunk) = source.next().await {
        let chunk = chunk?;
        let end = chunk.is_final;
        if !chunk.data.is_empty() {
            let mut result = Ok(());
            tx.send_modify(|recording| result = recording.append(chunk, limit));
            result?;
        }
        if end {
            break;
        }
    }
    let mut audio = None;
    tx.send_modify(|recording| {
        if let Some(mut chunk) = recording.first.take() {
            chunk.data = std::mem::take(&mut recording.pcm).into();
            chunk.is_final = true;
            audio = Some(chunk);
        }
    });
    Ok(audio)
}
