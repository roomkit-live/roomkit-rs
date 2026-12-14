//! Standalone speech and the compatibility entry points for voice sessions.
use crate::{
    ChannelError, ConversationStore, RoomKit,
    model::{AudioContent, ChannelId, Metadata, ParticipantId, RoomId},
    voice::{JoinOptions, VoiceSession},
    voice::{SttAudio, SttProvider, TranscriptionResult, TtsProvider, VoiceBackend, refusal},
};
use std::sync::Arc;

/// Optional settings for [`RoomKit::synthesize`].
#[derive(Clone, Debug, Default)]
pub struct SynthesizeOptions {
    /// Voice identifier, or the provider's default.
    pub voice: Option<String>,
}

impl<S: ConversationStore> RoomKit<S> {
    /// The recognizer used by [`Self::transcribe`].
    pub fn stt(&self) -> Option<&Arc<dyn SttProvider>> {
        self.inner.stt.as_ref()
    }

    /// The synthesizer used by [`Self::synthesize`].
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
    /// Refuses work during shutdown. Returns a configuration error without a
    /// recognizer, or the provider's error.
    pub async fn transcribe(
        &self,
        audio: AudioContent,
    ) -> Result<TranscriptionResult, ChannelError> {
        self.inner.open()?;
        self.stt()
            .ok_or_else(|| refusal("VoiceNotConfiguredError", "No STT provider configured"))?
            .transcribe(SttAudio::Content(audio), None)
            .await
    }

    /// Return the complete file produced by the synthesizer (RFC §17.6).
    ///
    /// # Errors
    /// Refuses work during shutdown. Returns a configuration error without a
    /// synthesizer, or the provider's error.
    pub async fn synthesize(
        &self,
        text: &str,
        options: SynthesizeOptions,
    ) -> Result<AudioContent, ChannelError> {
        self.inner.open()?;
        self.tts()
            .ok_or_else(|| refusal("VoiceNotConfiguredError", "No TTS provider configured"))?
            .synthesize(text, options.voice.as_deref())
            .await
    }
}

/// Keywords for the deprecated voice connection call.
#[derive(Clone, Debug, Default)]
pub struct ConnectVoiceOptions {
    /// Transport parameters forwarded to the channel.
    pub metadata: Option<Metadata>,
    /// Deprecated. Configure the greeting on the agent instead.
    pub auto_greet: bool,
}

impl<S: ConversationStore> RoomKit<S> {
    /// Originate a voice call through [`Self::join`].
    ///
    /// # Errors
    /// Returns the same admission and transport errors as [`Self::join`].
    #[deprecated(note = "use RoomKit::join instead")]
    pub async fn connect_voice(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
        channel_id: &ChannelId,
        options: ConnectVoiceOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        if options.auto_greet {
            tracing::warn!("connect_voice ignores auto_greet. Configure it on the agent instead.");
        }
        self.join(
            room_id,
            channel_id,
            JoinOptions {
                participant_id: Some(participant_id.clone()),
                metadata: options.metadata,
                ..Default::default()
            },
        )
        .await
    }

    /// Attach an incoming call through [`Self::join`].
    ///
    /// # Errors
    /// Returns any admission or binding error from [`Self::join`].
    #[deprecated(note = "use RoomKit::join with a session instead")]
    pub async fn bind_voice_session(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        channel_id: &ChannelId,
    ) -> Result<(), ChannelError> {
        self.join(
            room_id,
            channel_id,
            JoinOptions {
                session: Some(session),
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    /// Disconnect through [`Self::leave`].
    ///
    /// # Errors
    /// Returns any transport error from [`Self::leave`].
    #[deprecated(note = "use RoomKit::leave instead")]
    pub async fn disconnect_voice(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        self.leave(session).await
    }
}
