//! Every callback checks the original call handle. The same ID may come back.
use super::{Call, ChannelError, End, Inner, VoiceSession, lock};
use bytes::Bytes;
use roomkit::{
    model::ParticipantId,
    voice::{VoiceAudio, VoiceSessionState},
};
use std::sync::{Arc, atomic::Ordering};

impl Inner {
    pub(super) fn wire(self: &Arc<Self>) {
        self.wire_backend();
        let weak = Arc::downgrade(self);
        self.provider.on_audio(Arc::new(move |session, pcm| {
            let weak = std::sync::Weak::clone(&weak);
            Box::pin(async move {
                if let Some(inner) = weak.upgrade()
                    && let Some(call) = inner.outgoing(&session)
                {
                    inner.play(&call, pcm).await?;
                }
                Ok(())
            })
        }));
        let weak = Arc::downgrade(self);
        self.provider.on_video(Arc::new(move |session, frame| {
            if let Some(inner) = weak.upgrade()
                && let Some(call) = inner.outgoing(&session)
            {
                inner.video(&call, frame);
            }
        }));
        let weak = Arc::downgrade(self);
        self.provider.on_response_end(Arc::new(move |session| {
            if let Some(inner) = weak.upgrade()
                && let Some(call) = inner.outgoing(&session)
                && call.avatar.load(Ordering::Acquire)
                && let Some(avatar) = &inner.options.avatar
            {
                avatar.end_turn();
            }
            Box::pin(async { Ok(()) })
        }));
        let weak = Arc::downgrade(self);
        self.provider
            .on_transcription(Arc::new(move |session, text, role, done| {
                if done
                    && let Some(inner) = weak.upgrade()
                    && inner.transcribes(&session)
                    && let Some(callback) = &inner.options.on_transcription
                {
                    return callback(role, text, true);
                }
                Box::pin(async { Ok(()) })
            }));
    }

    fn wire_backend(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let incoming = self
            .backend
            .on_audio_received(Arc::new(move |session, pcm| {
                let weak = std::sync::Weak::clone(&weak);
                Box::pin(async move {
                    if let Some(inner) = weak.upgrade()
                        && let Some(call) = inner.incoming(&session)
                        && call.accepting_audio.load(Ordering::Acquire)
                        && inner.backend_live(&call)
                    {
                        lock(&call.provider.metadata)
                            .insert("_input_rate".into(), call.input_rate.into());
                        inner.provider.send_audio(&call.provider, pcm).await?;
                    }
                    Ok(())
                })
            }));
        let weak = Arc::downgrade(self);
        let hangup = self
            .backend
            .on_client_disconnected(Arc::new(move |session| {
                if let Some(inner) = weak.upgrade()
                    && let Some(call) = inner.incoming(&session)
                {
                    call.end(End::Remote);
                }
            }));
        lock(&self.subscriptions).extend(incoming.into_iter().chain(hangup));
        if self.options.on_call.is_some() {
            let weak = Arc::downgrade(self);
            let runtime = tokio::runtime::Handle::try_current().ok();
            let ready = self.backend.on_session_ready(Arc::new(move |session| {
                if let Some(inner) = weak.upgrade()
                    && let Some(handle) = runtime
                        .clone()
                        .or_else(|| tokio::runtime::Handle::try_current().ok())
                {
                    inner.answer(session, &handle);
                }
            }));
            lock(&self.subscriptions).extend(ready);
        }
    }

    fn answer(self: Arc<Self>, session: Arc<VoiceSession>, handle: &tokio::runtime::Handle) {
        if self.incoming(&session).is_some() {
            return;
        }
        let caller = lock(&session.metadata)
            .get("caller")
            .and_then(|s| s.as_str())
            .and_then(|name| ParticipantId::new(name).ok());
        let admission = self.begin(Arc::clone(&session), caller, handle);
        handle.spawn(async move {
            let result = match admission {
                Ok(admission) => admission.wait().await,
                Err(error) => Err(error),
            };
            self.answered(session, result).await;
        });
    }

    async fn answered(
        &self,
        session: Arc<VoiceSession>,
        result: Result<Arc<VoiceSession>, ChannelError>,
    ) {
        match result {
            Ok(provider) if self.outgoing(&provider).is_some() => {
                if let Some(cb) = &self.options.on_call
                    && let Err(error) = cb(session).await
                {
                    tracing::warn!(%error,"incoming call callback failed");
                }
            }
            Err(error) => {
                tracing::warn!(%error,"declined incoming call");
                if session.state() != VoiceSessionState::Ended
                    && !lock(&self.state).calls.contains_key(&session.id)
                    && self
                        .backend
                        .get_session(&session.id)
                        .is_none_or(|s| Arc::ptr_eq(&s, &session))
                    && let Err(error) = self.backend.disconnect(&session).await
                {
                    tracing::warn!(%error, "failed to disconnect refused backend call");
                }
            }
            _ => {}
        }
    }
    fn incoming(&self, session: &Arc<VoiceSession>) -> Option<Arc<Call>> {
        lock(&self.state)
            .calls
            .get(&session.id)
            .filter(|c| Arc::ptr_eq(&c.backend, session) && c.live())
            .cloned()
    }
    fn transcribes(&self, session: &Arc<VoiceSession>) -> bool {
        lock(&self.state)
            .transcribing
            .get(&session.id)
            .is_some_and(|s| Arc::ptr_eq(s, session))
    }
    fn outgoing(&self, session: &Arc<VoiceSession>) -> Option<Arc<Call>> {
        lock(&self.state)
            .calls
            .get(&session.id)
            .filter(|c| Arc::ptr_eq(&c.provider, session) && c.live())
            .cloned()
    }
    async fn play(&self, call: &Arc<Call>, pcm: Bytes) -> Result<(), ChannelError> {
        if !self.backend_live(call) {
            call.end(End::Remote);
            return Ok(());
        }
        let rate = lock(&call.backend.metadata)
            .get("codec_sample_rate")
            .and_then(serde_json::Value::as_u64)
            .map_or(Ok(16000), u32::try_from)?;
        let audio = resample(&pcm, self.options.provider_sample_rate, rate)?;
        call.audio.fetch_add(1, Ordering::Relaxed);
        self.feed_avatar(call, &pcm);
        self.backend
            .send_audio(&call.backend, VoiceAudio::Bytes(audio))
            .await
    }
}

// Interpolate the same two endpoints as numpy.interp in the Python bridge.
fn resample(pcm: &Bytes, from: u32, to: u32) -> Result<Bytes, ChannelError> {
    if !pcm.len().is_multiple_of(2) || from == 0 || to == 0 || to > 384_000 {
        return Err("invalid bridge PCM16 block or rate".into());
    }
    if from == to {
        return Ok(pcm.clone());
    }
    let samples = pcm.len() / 2;
    let count = samples.checked_mul(to as usize).ok_or("PCM overflow")? / from as usize;
    if count == 0 {
        return Ok(Bytes::new());
    }
    let at = |i: usize| {
        pcm.get(2 * i..2 * i + 2)
            .and_then(|b| b.try_into().ok())
            .map(i16::from_le_bytes)
            .map(i64::from)
            .ok_or("invalid sample")
    };
    let mut result = Vec::new();
    result.try_reserve_exact(count.checked_mul(2).ok_or("PCM overflow")?)?;
    let scale = i64::try_from((count - 1).max(1))?;
    for i in 0..count {
        let offset = i64::try_from(i.checked_mul(samples - 1).ok_or("PCM overflow")?)?;
        let left = usize::try_from(offset / scale)?;
        let rem = offset % scale;
        let sample = (at(left)? * (scale - rem) + at((left + 1).min(samples - 1))? * rem) / scale;
        result.extend_from_slice(&i16::try_from(sample)?.to_le_bytes());
    }
    Ok(result.into())
}
