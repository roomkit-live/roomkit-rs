//! Standalone file operations use the kit's providers, independently of any session.
use crate::{
    ChannelError, ConversationStore, RoomKit,
    model::AudioContent,
    voice::{SttAudio, SttProvider, TranscriptionResult, TtsProvider, VoiceBackend, refusal},
};
use std::sync::Arc;

/// Optional settings for [RoomKit::synthesize].
#[derive(Clone, Debug, Default)]
pub struct SynthesizeOptions {
    /// Voice identifier, or the provider's default.
    pub voice: Option<String>,
}

impl<S: ConversationStore> RoomKit<S> {
    /// The recognizer used by [Self::transcribe].
    pub fn stt(&self) -> Option<&Arc<dyn SttProvider>> {
        self.inner.stt.as_ref()
    }

    /// The synthesizer used by [Self::synthesize].
    pub fn tts(&self) -> Option<&Arc<dyn TtsProvider>> {
        self.inner.tts.as_ref()
    }

    /// The kit's voice backend. Each voice channel selects its own transport.
    pub fn voice(&self) -> Option<&Arc<dyn VoiceBackend>> {
        self.inner.voice.as_ref()
    }

    /// Transcribe a file, preserving the recognizer's metadata.
    ///
    /// # Errors
    /// Returns a configuration error without a recognizer, or the provider's error.
    pub async fn transcribe(
        &self,
        audio: AudioContent,
    ) -> Result<TranscriptionResult, ChannelError> {
        self.stt()
            .ok_or_else(|| refusal("VoiceNotConfiguredError", "No STT provider configured"))?
            .transcribe(SttAudio::Content(audio), None)
            .await
    }

    /// Return the complete file produced by the synthesizer (RFC §17.6).
    ///
    /// # Errors
    /// Returns a configuration error without a synthesizer, or the provider's error.
    pub async fn synthesize(
        &self,
        text: &str,
        options: SynthesizeOptions,
    ) -> Result<AudioContent, ChannelError> {
        self.tts()
            .ok_or_else(|| refusal("VoiceNotConfiguredError", "No TTS provider configured"))?
            .synthesize(text, options.voice.as_deref())
            .await
    }
}
