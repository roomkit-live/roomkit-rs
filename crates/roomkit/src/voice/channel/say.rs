//! Direct speech to one session, without a room event or model turn.
use super::{Bound, VoiceChannel, delivery, idle::StopReason, interruption::Playback, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    model::ChannelType,
    voice::{TtsProvider, TtsText, VoiceAudio, VoiceBackend, VoiceSession, tts::refusal},
};
use std::time::Duration;

impl<S: ConversationStore> VoiceChannel<S> {
    /// Speak directly to this session, interrupting its current playback.
    /// The optional voice applies only to this utterance. An accepted session
    /// can be used without a room binding. Bound sessions also run the TTS hooks.
    ///
    /// # Errors
    /// The channel has closed, the session belongs to another channel, or the
    /// TTS provider or backend is missing. Synthesis failures are logged and
    /// reported as a `tts_error` framework event when a framework is available.
    pub async fn say(
        &self,
        session: &VoiceSession,
        text: &str,
        voice: Option<&str>,
    ) -> Result<(), ChannelError> {
        let tts = self
            .0
            .options
            .tts
            .as_deref()
            .ok_or_else(|| refusal("VoiceNotConfiguredError", "No TTS provider configured"))?;
        let backend = self.backend().map(AsRef::as_ref).ok_or_else(|| {
            refusal(
                "VoiceBackendNotConfiguredError",
                "No voice backend configured",
            )
        })?;
        let bound = self.speech_binding(session)?;
        let hooks = self.0.kit.get().and_then(WeakRoomKit::upgrade).map(|kit| {
            kit.inner.wiring().channel_hooks(
                &session.room_id,
                &session.channel_id,
                &ChannelType::VOICE,
            )
        });
        let room_hooks = hooks.as_ref().filter(|_| bound.is_some());
        let mut text = text.to_owned();
        if let Some(hooks) = room_hooks {
            let result = hooks.decide(TtsText::<true>(text)).await;
            if result.blocked.is_some() {
                return Ok(());
            }
            text = result.payload.0;
        }
        if let Some(filter) = &self.0.options.tts_filter {
            text = filter.apply(&text);
            if text.is_empty() {
                return Ok(());
            }
        }
        let result = speak(
            session,
            bound.as_deref(),
            self.0.output.as_ref(),
            tts,
            backend,
            &text,
            voice,
        )
        .await;
        if let Ok(Some((position, duration))) = result
            && let Some(bound) = &bound
            && let Some(kit) = self.0.kit.get().and_then(WeakRoomKit::upgrade)
        {
            super::interruption::direct_cut(&kit, bound, &text, position, duration).await?;
        }
        if let Err(error) = result {
            tracing::warn!(session = %session.id, provider = tts.name(), %error, "voice synthesis failed");
            if let Some(hooks) = &hooks {
                hooks
                    .emit(
                        "tts_error",
                        [
                            ("provider".into(), tts.name().into()),
                            ("error".into(), error.to_string().into()),
                            ("session_id".into(), session.id.clone().into()),
                        ]
                        .into_iter()
                        .collect(),
                    )
                    .await;
            }
        } else if let Some(hooks) = room_hooks {
            hooks.observe_and_wait(&TtsText::<false>(text)).await;
        }
        Ok(())
    }
    fn speech_binding(
        &self,
        session: &VoiceSession,
    ) -> Result<Option<std::sync::Arc<Bound>>, ChannelError> {
        let state = lock(&self.0.state);
        if state.closed {
            return Err("voice channel is closed".into());
        }
        if self.0.id != session.channel_id {
            return Err("voice session belongs to another channel".into());
        }
        let bound = state.sessions.get(&session.id);
        if bound.is_some_and(|b| !std::ptr::eq(b.session.as_ref(), session)) {
            return Err("voice session id belongs to a different connection".into());
        }
        Ok(bound.cloned())
    }
}

async fn speak(
    session: &VoiceSession,
    bound: Option<&Bound>,
    output: Option<&std::sync::Arc<super::output::Output>>,
    tts: &dyn TtsProvider,
    backend: &dyn VoiceBackend,
    text: &str,
    voice: Option<&str>,
) -> Result<Option<(Duration, Option<Duration>)>, ChannelError> {
    let play = session.playback.play(
        true,
        |reason| {
            let cut = bound.filter(|_| reason == StopReason::Caller).map(|bound| {
                let position = backend.rendered_audio(session);
                let playback = lock(&bound.playing);
                (playback.played(position), playback.duration)
            });
            backend.interrupt(session);
            cut
        },
        async {
            if let Some(bound) = bound {
                *lock(&bound.playing) = Playback::new(None, text, backend.rendered_audio(session));
            }
            backend
                .send_transcription(session, text, Some("assistant"))
                .await?;
            let audio = tts.synthesize_stream(text, voice, None);
            if let Some(bound) = bound {
                delivery::send(bound, backend, audio).await
            } else {
                let lease = output.map(|chain| chain.for_session(session)).transpose()?;
                let _echo = lease.as_ref().and_then(|o| o.begin_playback());
                let processed = super::output::processed(lease.as_ref(), None, None, audio);
                backend
                    .send_audio(session, VoiceAudio::Stream(processed))
                    .await
            }
        },
    );
    if let Some(bound) = bound {
        let mut stopped = bound.stopped.subscribe();
        let mut cut = bound.cut.subscribe();
        tokio::select! {
            biased;
            _ = stopped.wait_for(|v| *v) => Ok(None),
            _ = cut.changed() => Ok(None),
            result = play => result.map(Option::flatten),
        }
    } else {
        play.await.map(Option::flatten)
    }
}
