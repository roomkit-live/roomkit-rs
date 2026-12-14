//! Text entering a speech-to-speech session from the application or room.
use crate::{
    InjectTextOptions, InjectionStatus, RealtimeVoiceChannel, VoiceInjectionResult, mock::lock,
};
use roomkit::{
    Channel, ChannelError,
    model::{ChannelBinding, EventType, RoomContext, RoomEvent},
    turns::TurnWiring,
    voice::{VoiceSession, VoiceSessionState},
};
use roomkit_core::rules::{
    edits::opens_no_turn,
    transcript::{handback_text, voice_broadcast_text, without_mark_copies},
};
use std::sync::atomic::Ordering;

pub use roomkit::voice::SessionInjectTextOptions;

fn injected_text(text: &str, delivery: Option<bool>) -> String {
    if delivery == Some(true) {
        handback_text(text)
    } else {
        without_mark_copies(text)
    }
}

fn upstream(
    options: &SessionInjectTextOptions,
    wiring: Option<&TurnWiring>,
    depth: u32,
) -> InjectTextOptions {
    InjectTextOptions {
        role: options.role.clone(),
        silent: options.silent || wiring.is_some_and(|w| w.voice_answer_at_limit(depth)),
    }
}

impl RealtimeVoiceChannel {
    /// Open the provider's audio input before the caller speaks.
    ///
    /// # Errors
    /// Returns the provider's error if the input could not be opened.
    pub async fn start_audio_stream(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        self.0.provider.start_audio_stream(session).await
    }

    /// Add an image and its optional prompt to the provider's conversation.
    ///
    /// # Errors
    /// Returns provider errors other than an unsupported image operation.
    pub async fn inject_image(
        &self,
        session: &VoiceSession,
        image_data: bytes::Bytes,
        options: &crate::InjectImageOptions,
    ) -> Result<(), ChannelError> {
        let options = crate::InjectImageOptions {
            prompt: if options.prompt.is_empty() {
                String::new()
            } else {
                injected_text(&options.prompt, TurnWiring::take_voice_delivery())
            },
            ..options.clone()
        };
        let result = self
            .0
            .provider
            .inject_image(session, image_data, &options)
            .await;
        if let Err(error) = &result
            && error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::Unsupported)
        {
            tracing::warn!(session_id = %session.id, provider = self.0.provider.name(), "image injection is unsupported");
            return Ok(());
        }
        result
    }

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
        let delivery = TurnWiring::take_voice_delivery();
        let text = injected_text(text, delivery);
        let depth = if delivery.is_some() {
            options.chain_depth
        } else {
            TurnWiring::voice_injection_depth(options.chain_depth)
        };
        self.inject(session, &text, options, depth, None).await
    }

    async fn inject(
        &self,
        session: &VoiceSession,
        text: &str,
        options: &SessionInjectTextOptions,
        depth: u32,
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
            self.start_audio_stream(session).await?;
        }
        let wiring = lock(&self.0.wiring).clone();
        let upstream = upstream(options, wiring.as_ref(), depth);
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
        if event.r#type == EventType::Report {
            // A report reaches a session by a delivery alone (RFC §10.1.2
            // rule 6): the room shows it here, the model is not told twice.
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
        let depth = TurnWiring::voice_injection_depth(options.chain_depth);
        for session in self.get_room_sessions(&event.room_id) {
            if let Err(error) = self
                .inject(&session, &text, &options, depth, Some(event))
                .await
            {
                tracing::warn!(%error, session_id = %session.id, "voice text injection failed");
            }
        }
    }
}
