//! Standalone speech synthesis (RFC §12.2).
use super::{AudioChunk, VoiceFuture, VoiceInfo};
use crate::{ChannelError, model::AudioContent};
use futures_util::stream::{self, BoxStream};

mod catalog {
    use super::{TtsProvider, VoiceInfo};
    // Dispatch the concrete type's static catalog through a trait object for list_voices.
    pub trait Catalog {
        fn curated_catalog(&self) -> Vec<VoiceInfo>;
    }
    impl<T: TtsProvider> Catalog for T {
        fn curated_catalog(&self) -> Vec<VoiceInfo> {
            T::available_voices()
        }
    }
}

fn provider_name<T: ?Sized>() -> &'static str {
    let name = std::any::type_name::<T>();
    let class = name.split('<').next().unwrap_or(name);
    class.rsplit("::").next().unwrap_or(class)
}

pub(crate) fn refusal(class: &'static str, message: impl Into<String>) -> ChannelError {
    #[derive(Debug, thiserror::Error)]
    #[error("{0}")]
    struct Refused(String);
    Box::new(crate::ClassedError::new(class, Refused(message.into())))
}

mod context;
mod dialogue;
mod filter;
mod library;
mod streaming;
pub use streaming::StreamingTtsAdapter;

/// How a voice channel supplies a streamed reply to the synthesizer (RFC §12.2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TtsMode {
    /// Prefer native text input, then opted-in sentence requests, then the complete reply.
    #[default]
    Auto,
    /// Require a provider accepting a stream of text.
    Native,
    /// Authorize separate synthesis requests for approved sentences.
    Adapted,
    /// Supply the complete reply, allowing the provider to return audio incrementally.
    Batch,
}

pub use context::{ConversationTurn, TtsContext, TtsContextLevel};
pub use dialogue::{DialogueTurn, check_dialogue, dialogue_transcript};
pub use filter::TtsStreamFilter;
pub(crate) use filter::spoken;
pub use library::{
    CustomVoice, DesignVoiceOptions, ReplicateVoiceOptions, VoiceConsentError, VoiceLibrary,
    VoiceLibraryAudio,
};

/// A synthesizer usable independently of a voice channel.
pub trait TtsProvider: Send + Sync + catalog::Catalog {
    /// Provider name, defaulting to the implementing type.
    fn name(&self) -> &str {
        provider_name::<Self>()
    }
    /// Maximum number of distinct speakers a single scripted exchange can use.
    fn max_dialogue_speakers(&self) -> usize {
        0
    }
    /// Accept both complete and incremental scripts for a streaming mix (RFC §12.2).
    fn supports_dialogue_streaming(&self) -> bool {
        false
    }
    /// Stream one mix of a complete, validated script (RFC §12.2).
    fn synthesize_dialogue_stream<'a>(
        &'a self,
        _turns: &'a [DialogueTurn],
        _voices: &'a std::collections::BTreeMap<String, String>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        Box::pin(stream::once(async {
            Err(refusal(
                "NotImplementedError",
                format!("{} does not support streaming dialogue.", self.name()),
            ))
        }))
    }
    /// Stream one mix as lines arrive, with the full cast declared up front (RFC §12.2).
    fn synthesize_dialogue_stream_input<'a>(
        &'a self,
        _turns: BoxStream<'a, Result<DialogueTurn, ChannelError>>,
        _voices: &'a std::collections::BTreeMap<String, String>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        Box::pin(stream::once(async {
            Err(refusal(
                "NotImplementedError",
                format!("{} does not support streaming dialogue.", self.name()),
            ))
        }))
    }
    /// Generate a clip of the scripted exchange when supported.
    fn synthesize_dialogue<'a>(
        &'a self,
        turns: &'a [DialogueTurn],
        voices: &'a std::collections::BTreeMap<String, String>,
    ) -> VoiceFuture<'a, AudioContent> {
        Box::pin(async move {
            check_dialogue(turns, voices, self.max_dialogue_speakers(), self.name())?;
            Err(refusal(
                "NotImplementedError",
                format!(
                    "{} announces dialogue but does not implement synthesize_dialogue",
                    self.name()
                ),
            ))
        })
    }
    /// The voice used when the caller omits it.
    fn default_voice(&self) -> Option<&str> {
        None
    }
    /// The provider's offline catalog.
    fn available_voices() -> Vec<VoiceInfo>
    where
        Self: Sized,
    {
        Vec::new()
    }
    /// Query the voice catalog. Providers with a live endpoint can override this.
    fn list_voices<'a>(
        &'a self,
        language: Option<&'a str>,
        gender: Option<&'a str>,
        query: Option<&'a str>,
    ) -> VoiceFuture<'a, Vec<VoiceInfo>> {
        Box::pin(async move {
            Ok(filter_voices(
                self.curated_catalog(),
                language,
                gender,
                query,
            ))
        })
    }
    /// Synthesize the complete text into one playable audio clip.
    fn synthesize<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> VoiceFuture<'a, AudioContent>;
    /// Yield audio as the complete text is spoken. Opted-in clip providers may return inline PCM16 WAV.
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
        context: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        Box::pin(stream::once(async move {
            if self.supports_sentence_synthesis() {
                if context.is_some() {
                    return Err("inline WAV synthesis cannot accept conversation context".into());
                }
                let clip = self.synthesize(text, voice).await?;
                if !clip.url.starts_with("data:audio/wav;base64,") {
                    return Err("expected an inline base64 WAV".into());
                }
                let (_, bytes) = roomkit_core::rules::transcript::parse_data_uri(&clip.url, None)?;
                let size = u32::try_from(bytes.len().saturating_sub(8))?;
                if bytes.get(4..8) != Some(size.to_le_bytes().as_slice()) {
                    return Err("invalid WAV size".into());
                }
                let audio = super::WavSource::from(bytes).read().await?;
                if audio.data.is_empty() {
                    return Err("empty WAV data".into());
                }
                return Ok(audio);
            }
            Err(refusal(
                "NotImplementedError",
                format!(
                    "{} does not support streaming synthesis. Use synthesize() instead.",
                    self.name()
                ),
            ))
        }))
    }

    /// Permit one synthesis request per approved sentence. Each may incur a charge.
    /// The default audio stream can then decode an inline mono PCM16 WAV from synthesize.
    fn supports_sentence_synthesis(&self) -> bool {
        false
    }

    /// Whether a single synthesis accepts text arriving incrementally.
    fn supports_streaming_input(&self) -> bool {
        false
    }
    /// Synthesize from an ongoing stream of text when supported.
    fn synthesize_stream_input<'a>(
        &'a self,
        _text_stream: BoxStream<'a, Result<String, ChannelError>>,
        _voice: Option<&'a str>,
        _context: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        Box::pin(stream::once(async {
            Err(refusal(
                "NotImplementedError",
                format!("{} does not support streaming text input.", self.name()),
            ))
        }))
    }
    /// Which previous turns the caller should supply to a streaming call.
    fn context_level(&self) -> TtsContextLevel {
        TtsContextLevel::None
    }
    /// Drop session-specific synthesis state when the session ends.
    fn release_context(&self, _context_id: &str) {}
    /// Prepare the provider before its first call.
    fn warmup(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Release resources after synthesis.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// Filter a catalog by BCP-47 prefix, gender, and a substring of the name or description.
pub fn filter_voices(
    voices: Vec<VoiceInfo>,
    language: Option<&str>,
    gender: Option<&str>,
    query: Option<&str>,
) -> Vec<VoiceInfo> {
    let language = language.unwrap_or_default().to_lowercase();
    let gender = gender.unwrap_or_default().to_lowercase();
    let query = query.unwrap_or_default().to_lowercase();
    voices
        .into_iter()
        .filter(|voice| {
            let tag = voice.language.as_deref().unwrap_or_default().to_lowercase();
            (language.is_empty()
                || tag == language
                || tag
                    .strip_prefix(&language)
                    .is_some_and(|rest| rest.starts_with('-')))
                && (gender.is_empty()
                    || voice.gender.as_deref().unwrap_or_default().to_lowercase() == gender)
                && (query.is_empty()
                    || format!(
                        "{}\n{}",
                        voice.name.as_deref().unwrap_or_default(),
                        voice.description.as_deref().unwrap_or_default()
                    )
                    .to_lowercase()
                    .contains(&query))
        })
        .collect()
}

#[cfg(test)]
mod tests;
