//! Text entering a speech-to-speech session from the application or room.
use crate::{
    InjectTextOptions, InjectionStatus, RealtimeVoiceChannel, VoiceInjectionResult, mock::lock,
};
use roomkit::{
    Channel, ChannelError,
    model::{ChannelBinding, RoomContext, RoomEvent},
    turns::TurnWiring,
    voice::{VoiceSession, VoiceSessionState},
};
use roomkit_core::rules::{
    edits::opens_no_turn,
    transcript::{voice_broadcast_text, without_mark_copies},
};
use std::sync::atomic::Ordering;

/// Keyword arguments of a channel's direct text injection (RFC §12.4).
/// Providers receive the resulting role and silence flag in [`InjectTextOptions`].
#[derive(Clone, Debug)]
pub struct SessionInjectTextOptions {
    /// Content is a user message by default. Instructions use the system role.
    pub role: String,
    /// Add context without asking the model to answer.
    pub silent: bool,
    /// Prime providers that need the audio path opened before an outbound greeting.
    pub start_audio_stream: bool,
    /// Depth of the work represented by the text.
    pub chain_depth: u32,
}

impl Default for SessionInjectTextOptions {
    fn default() -> Self {
        Self {
            role: "user".into(),
            silent: false,
            start_audio_stream: false,
            chain_depth: 0,
        }
    }
}

impl SessionInjectTextOptions {
    fn upstream(&self, wiring: Option<&TurnWiring>, depth: u32) -> InjectTextOptions {
        InjectTextOptions {
            role: self.role.clone(),
            silent: self.silent || wiring.is_some_and(|w| w.voice_answer_at_limit(depth)),
        }
    }
}

impl RealtimeVoiceChannel {
    /// Inject text into an individual session and notify its room if it was sent.
    ///
    /// # Errors
    /// Propagates a failure to prime the audio stream or submit the text.
    pub async fn inject_text(
        &self,
        session: &VoiceSession,
        text: &str,
        options: &SessionInjectTextOptions,
    ) -> Result<Option<VoiceInjectionResult>, ChannelError> {
        self.inject(session, &without_mark_copies(text), options, None)
            .await
    }

    async fn inject(
        &self,
        session: &VoiceSession,
        text: &str,
        options: &SessionInjectTextOptions,
        from: Option<&RoomEvent>,
    ) -> Result<Option<VoiceInjectionResult>, ChannelError> {
        let Some(entry) = self
            .0
            .entry(session)
            .filter(|entry| entry.live() && entry.session.state() != VoiceSessionState::Ended)
        else {
            return Ok(Some(VoiceInjectionResult {
                status: InjectionStatus::NotSent,
                reason: Some("realtime_session_gone".into()),
                retryable: false,
            }));
        };
        if options.start_audio_stream {
            self.0.provider.start_audio_stream(session).await?;
        }
        let wiring = lock(&self.0.wiring).clone();
        let depth = TurnWiring::voice_injection_depth(options.chain_depth);
        let upstream = options.upstream(wiring.as_ref(), depth);
        let result = self
            .0
            .provider
            .inject_text(session, text, &upstream)
            .await?;
        if !result
            .as_ref()
            .is_some_and(|r| r.status == InjectionStatus::Sent)
        {
            return Ok(result);
        }
        if !upstream.silent && entry.live() && session.state() != VoiceSessionState::Ended {
            entry.flows.heard_depth.store(depth, Ordering::Release);
        }
        if let Some(wiring) = wiring {
            wiring
                .voice_text_injected(session, self.0.provider.name(), text, &upstream.role, from)
                .await;
        }
        Ok(result)
    }

    pub(crate) async fn inject_broadcast(
        &self,
        event: &RoomEvent,
        binding: &ChannelBinding,
        context: &RoomContext,
    ) {
        if event.source.channel_id == self.0.id {
            return;
        }
        let Some(text) =
            voice_broadcast_text(event, &Self::extract_text(event), context, &self.0.id)
        else {
            return;
        };
        let options = SessionInjectTextOptions {
            silent: binding.muted
                || binding.output_muted
                || !binding.access.writes()
                || TurnWiring::voice_delivery_is_hook_injected()
                || opens_no_turn(event),
            chain_depth: event.chain_depth,
            ..Default::default()
        };
        for session in self.get_room_sessions(&event.room_id) {
            if let Err(error) = self.inject(&session, &text, &options, Some(event)).await {
                tracing::warn!(%error, session_id = %session.id, "voice text injection failed");
            }
        }
    }
}
