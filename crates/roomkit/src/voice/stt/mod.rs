//! Speech-to-text providers and their results (RFC §12.2 and §12.2.3).

use super::{AudioChunk, AudioFrame, VoiceFuture};
use crate::{ChannelError, model::AudioContent};
use bytes::BytesMut;
use futures_util::{StreamExt, stream::BoxStream};

mod cursor;
pub use cursor::TranscriptCursor;
mod language;
pub use language::{SttLanguageLock, SttLanguageLockOptions};
mod result;
mod streaming;
pub use streaming::{StreamingSttAdapter, StreamingSttAdapterOptions, StreamingSttConfig};
#[cfg(test)]
mod tests;
pub use result::{SpeakerSegment, TranscriptionResult};

/// How a voice channel recognizes incoming speech (RFC §12.2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SttMode {
    /// Prefer native streaming. With VAD, adapt only opt-in batch providers.
    #[default]
    Auto,
    /// One recognition per VAD segment or manual flush.
    Batch,
    /// Require the supplied recognizer to stream directly.
    Native,
    /// Request repeated batch recognition of growing prefixes with local VAD.
    Adapted,
}

/// Input to a complete transcription. A provider decides which audio forms it supports.
#[derive(Clone, Debug, PartialEq)]
pub enum SttAudio {
    /// Audio identified by a URL.
    Content(AudioContent),
    /// Decoded audio with its format.
    Chunk(AudioChunk),
    /// A captured frame, including its timing and processing metadata.
    Frame(AudioFrame),
}

/// A recognizer usable independently of a voice channel (RFC §12.2).
pub trait SttProvider: Send + Sync {
    /// Provider name. A custom recognizer defaults to its type name.
    fn name(&self) -> &str {
        let name = std::any::type_name::<Self>();
        let class = name.split('<').next().unwrap_or(name);
        class.rsplit("::").next().unwrap_or(class)
    }

    /// Whether results can arrive before the input ends.
    fn supports_streaming(&self) -> bool {
        false
    }

    /// Permit automatic repeated recognition of growing PCM16 prefixes.
    /// Default off because every preview can incur compute, traffic or charges.
    fn supports_batch_previews(&self) -> bool {
        false
    }

    /// Whether a stream requires an utterance boundary to confirm its words.
    /// With local VAD, the channel interrupts this stream through its input,
    /// waits for previews to end, then calls `transcribe` on the VAD frame once.
    fn requires_stream_end(&self) -> bool {
        false
    }

    /// Whether calls accept a per-call language.
    fn supports_language_override(&self) -> bool {
        false
    }

    /// Whether a final result attributes its segments to speakers.
    fn supports_diarization(&self) -> bool {
        false
    }

    /// Whether a fresh recognizer can retain speaker labels across local VAD passages.
    fn supports_segmented_diarization(&self) -> bool {
        false
    }

    /// Create an isolated label space for one binding. The channel calls only
    /// `transcribe`, serially, with complete passages, and drops it on unbind.
    ///
    /// # Errors
    /// This provider cannot open a session-scoped diarizing recognizer.
    fn open_diarization_session(&self) -> Result<std::sync::Arc<dyn SttProvider>, ChannelError> {
        Err("segmented diarization is unsupported".into())
    }

    /// Whether the recognizer marks complete utterances with `is_speech_end`.
    /// Otherwise a final nonempty result is a turn in continuous mode.
    fn supports_speech_end(&self) -> bool {
        false
    }

    /// Whether one stream carries turn after turn.
    fn keeps_stream_across_turns(&self) -> bool {
        false
    }

    /// Recognize complete audio. The optional language is scoped to this call.
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult>;

    /// Recognize an audio stream. A batch-only provider receives one combined chunk.
    fn transcribe_stream<'a>(
        &'a self,
        mut audio_stream: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        language: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        Box::pin(futures_util::stream::once(async move {
            let mut bytes = BytesMut::new();
            let mut sample_rate = None;
            while let Some(chunk) = audio_stream.next().await {
                let chunk = chunk?;
                sample_rate.get_or_insert(chunk.sample_rate);
                bytes.extend_from_slice(&chunk.data);
            }
            let mut combined = AudioChunk::new(bytes.freeze());
            if let Some(rate) = sample_rate {
                combined.sample_rate = rate;
            }
            let result = self.transcribe(SttAudio::Chunk(combined), language).await?;
            Ok(TranscriptionResult {
                confidence: result.confidence,
                language: result.language,
                ..TranscriptionResult::new(result.text)
            })
        }))
    }

    /// Preload a local model before the first call.
    fn warmup(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    /// Release resources held by the provider.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod streaming_tests;
