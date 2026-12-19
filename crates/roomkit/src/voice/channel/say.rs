//! Direct speech to one session, without a room event or model turn.
use super::{Bound, VoiceChannel, delivery, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    voice::{TtsProvider, TtsText, VoiceAudio, VoiceBackend, VoiceSession, tts::refusal},
};
use futures_util::{StreamExt, stream};

/// Settings for a single out-of-band digit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SendDtmfOptions {
    /// Length of the tone in milliseconds (1 through 10,000).
    pub duration_ms: u32,
}
impl Default for SendDtmfOptions {
    fn default() -> Self {
        Self { duration_ms: 160 }
    }
}

/// Settings for a prerecorded utterance.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlayOptions {
    /// Transcript to display alongside the audio.
    pub text: Option<String>,
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Send one out-of-band DTMF digit, lasting 160 ms when the duration is omitted.
    ///
    /// # Errors
    /// Rejects invalid digits, durations outside 1..=10,000 ms, ended sessions,
    /// unknown connections and transports without telephone-event signalling.
    pub fn send_dtmf(
        &self,
        session: &VoiceSession,
        digit: &str,
        options: SendDtmfOptions,
    ) -> Result<(), ChannelError> {
        use crate::voice::{VoiceCapability, VoiceSessionEndedError, VoiceSessionState};
        use std::io::{Error, ErrorKind};
        let duration = options.duration_ms;
        let [key @ (b'0'..=b'9' | b'*' | b'#' | b'A'..=b'D')] = digit.as_bytes() else {
            return Err(Error::new(ErrorKind::InvalidInput, "expected one DTMF digit").into());
        };
        if !(1..=10_000).contains(&duration) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "DTMF duration must be 1..=10000 ms",
            )
            .into());
        }
        if session.state() == VoiceSessionState::Ended {
            return Err(VoiceSessionEndedError(session.id.clone()).into());
        }
        self.speech_binding(session)?;
        let backend = self
            .backend_for(session)
            .ok_or("No voice backend configured")?;
        if backend.capabilities() & VoiceCapability::DTMF_SIGNALING == VoiceCapability::NONE {
            return Err(Error::from(ErrorKind::Unsupported).into());
        }
        backend.send_dtmf(session, char::from(*key), options)
    }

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
        let backend = self.backend_for(session);
        let backend = backend.as_deref().ok_or_else(|| {
            refusal(
                "VoiceBackendNotConfiguredError",
                "No voice backend configured",
            )
        })?;
        let bound = self.speech_binding(session)?;
        let hooks = self.0.kit.get().and_then(WeakRoomKit::upgrade).map(|kit| {
            kit.inner.wiring().channel_hooks(
                &session.routing_room(),
                session.routing_channel(),
                &crate::Channel::channel_type(self),
            )
        });
        let room_hooks = hooks.as_ref().filter(|_| bound.is_some());
        let mut text = text.to_owned();
        if let Some(hooks) = room_hooks {
            let Ok(result) = hooks.run_if_reachable(TtsText::<true>(text)).await else {
                return Ok(());
            };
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
        if bound.as_ref().is_some_and(|b| *b.stopped.borrow()) {
            return Ok(());
        }
        // The disabled strategy defers incoming turns through the AFTER_TTS notification.
        let _announcement = session.playback.announce();
        if let Err(error) = Box::pin(self.direct(
            session,
            bound.as_deref(),
            backend,
            Some(&text),
            Source::Speech(tts, voice),
        ))
        .await
        {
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
    /// Play a mono PCM16 WAV from memory or a local file.
    ///
    /// Pass a path, a complete WAV file as `Bytes` or `Vec<u8>`, or a
    /// [`WavSource`](super::WavSource) directly. The transport also receives
    /// the transcript when one is supplied.
    ///
    /// # Errors
    /// The clip is malformed, the backend is unavailable, or playback fails.
    pub async fn play(
        &self,
        session: &VoiceSession,
        audio: impl Into<super::WavSource>,
        options: PlayOptions,
    ) -> Result<(), ChannelError> {
        let backend = self.backend_for(session);
        let backend = backend.as_deref().ok_or_else(|| {
            refusal(
                "VoiceBackendNotConfiguredError",
                "No voice backend configured",
            )
        })?;
        let clip = audio.into().read().await?;
        let bound = self.speech_binding(session)?;
        let _announcement = session.playback.announce();
        self.direct(
            session,
            bound.as_deref(),
            backend,
            options.text.as_deref(),
            Source::Clip(clip),
        )
        .await
    }

    async fn direct(
        &self,
        session: &VoiceSession,
        bound: Option<&Bound>,
        backend: &dyn VoiceBackend,
        text: Option<&str>,
        source: Source<'_>,
    ) -> Result<(), ChannelError> {
        let mut replaced = None;
        {
            let kind = match &source {
                Source::Speech(..) => super::idle::Kind::Speech,
                Source::Clip(_) => super::idle::Kind::Clip,
            };
            let play = session.playback.play(
                kind,
                async |barge_in| {
                    if !barge_in && let Some(bound) = bound {
                        replaced = Some(super::direct_cut::replacement(bound, backend));
                    }
                    if !barge_in || bound.is_none_or(|b| b.playback_history.flush) {
                        super::interruption::cancel(backend, session).await;
                    }
                },
                |id| async move {
                    if let Some(bound) = bound {
                        *lock(&bound.playing) = super::interruption::Playback::new(
                            id,
                            None,
                            text.unwrap_or("(audio)"),
                            backend.rendered_audio(session),
                        );
                    }
                    if let Some(text) = text {
                        backend
                            .send_transcription(session, text, Some("assistant"))
                            .await?;
                    }
                    let context = if matches!(source, Source::Speech(..)) {
                        bound.and_then(|b| {
                            b.dialogue
                                .begin(&session.id, session.routing_channel().as_str())
                        })
                    } else {
                        None
                    };
                    let audio = match source {
                        Source::Speech(tts, voice) => {
                            tts.synthesize_stream(text.unwrap_or_default(), voice, context.as_ref())
                        }
                        Source::Clip(clip) => stream::iter([Ok(clip)]).boxed(),
                    };
                    if let Some(bound) = bound {
                        delivery::send(bound, backend, audio, None).await
                    } else {
                        let lease = self
                            .0
                            .output
                            .as_ref()
                            .map(|chain| chain.for_transport(session, Some(backend)))
                            .transpose()?;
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
                    _=stopped.wait_for(|v|*v)=>return Ok(()),
                    _=cut.changed()=>return Ok(()),
                    result=play=>result?,
                }
            } else {
                play.await?;
            }
        }
        super::direct_cut::report_replacement(self.0.kit.get(), replaced).await
    }

    fn speech_binding(
        &self,
        session: &VoiceSession,
    ) -> Result<Option<std::sync::Arc<Bound>>, ChannelError> {
        let state = lock(&self.0.state);
        if state.closed {
            return Err("voice channel is closed".into());
        }
        if &self.0.id != session.routing_channel() {
            return Err("voice session belongs to another channel".into());
        }
        let bound = state.sessions.get(&session.id);
        if bound.is_some_and(|b| !std::ptr::eq(b.session.as_ref(), session)) {
            return Err("voice session id belongs to a different connection".into());
        }
        if bound.is_some_and(|b| !b.admitted()) {
            return Err("voice session is awaiting admission".into());
        }
        Ok(bound.cloned())
    }
}

enum Source<'a> {
    Speech(&'a dyn TtsProvider, Option<&'a str>),
    Clip(crate::voice::AudioChunk),
}
