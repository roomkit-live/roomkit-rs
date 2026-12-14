//! The conference bot is the transport for one live model per meeting.
use super::{ConferenceChannel, ConferenceHost, ConferenceModel, Inner, playback::Playback};
use crate::{
    ConversationStore, RoomKitError,
    voice::{AudioChunk, VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession},
};
use std::sync::{Arc, Weak, atomic::Ordering};

struct Bridge<S>(Weak<Inner<S>>);

impl Playback {
    // The model is already unpublished on unplug. Its callbacks can no longer
    // terminate the response, but the bot can stay for other consumers.
    pub(super) async fn end_model(
        &self,
        backend: &dyn super::ConferenceBackend,
        bot: &super::BotSession,
        rate: u32,
    ) {
        let _turn = self.turn.lock().await;
        if !self.model_audio.swap(false, Ordering::AcqRel) {
            return;
        }
        self.finish_model();
        let mut chunk = AudioChunk::new(bytes::Bytes::new());
        chunk.sample_rate = rate;
        chunk.is_final = true;
        if !matches!(
            tokio::time::timeout(super::binding::DRAIN, backend.publish_audio(bot, chunk)).await,
            Ok(Ok(()))
        ) {
            self.unterminated.store(true, Ordering::Release);
            tracing::warn!("conference model could not finish the bot utterance");
        }
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) async fn finish_retired_model(&self, bot: &super::BotSession, rate: u32) {
        let _lease = self.0.operations.read().await;
        let active = self
            .state()
            .rooms
            .get(&bot.room_id)
            .filter(|a| a.meeting.bot.as_ref().is_some_and(|b| b.id == bot.id))
            .map(|a| (Arc::clone(&a.meeting.voice), a.work.subscribe()));
        if let Some((voice, _work)) = active {
            voice.end_model(self.0.backend.as_ref(), bot, rate).await;
        }
    }

    pub(super) fn build_model(
        &self,
        config: &dyn ConferenceModel,
    ) -> Result<Arc<dyn ConferenceHost>, RoomKitError> {
        config
            .attach(
                self.0.id.clone(),
                Arc::new(Bridge(Arc::downgrade(&self.0))),
                self.0.options.close_providers,
            )
            .map_err(|e| RoomKitError::Value(e.to_string()))
    }

    fn playback(
        &self,
        session: &VoiceSession,
    ) -> Option<(Arc<super::BotSession>, Arc<Playback>, u32, bool)> {
        let state = self.state();
        let a = state.rooms.get(&session.room_id)?;
        let c = a.meeting.model.current()?;
        if !std::ptr::eq(c.session.as_ref(), session) {
            return None;
        }
        Some((
            a.meeting.bot.clone()?,
            Arc::clone(&a.meeting.voice),
            c.host.output_rate(),
            a.output_muted,
        ))
    }
    async fn publish_model(
        &self,
        session: &VoiceSession,
        data: bytes::Bytes,
    ) -> Result<(), crate::ChannelError> {
        let _lease = self.0.operations.read().await;
        let Some((_, voice, _, _)) = self.playback(session) else {
            return Ok(());
        };
        let _turn = voice.turn.lock().await;
        let Some((bot, _, rate, muted)) = self.playback(session) else {
            return Ok(());
        };
        if voice.unterminated.load(Ordering::Acquire) {
            return Ok(());
        }
        let final_chunk = data.is_empty();
        if final_chunk {
            if !voice.model_audio.swap(false, Ordering::AcqRel) {
                return Ok(());
            }
            voice.finish_model();
        } else if muted {
            return Ok(());
        } else {
            voice.start_model(&bot);
        }
        let mut chunk = AudioChunk::new(data);
        chunk.sample_rate = rate;
        chunk.is_final = final_chunk;
        if let Err(e) = self.0.backend.publish_audio(&bot, chunk.clone()).await {
            if final_chunk {
                voice.unterminated.store(true, Ordering::Release);
            }
            return Err(e);
        }
        if !final_chunk {
            voice.model_audio.store(true, Ordering::Release);
            self.record_bot(&bot, &chunk);
        }
        Ok(())
    }
}

impl<S: ConversationStore> VoiceBackend for Bridge<S> {
    fn name(&self) -> &'static str {
        "Conference"
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            let VoiceAudio::Bytes(data) = audio else {
                return Err("conference model must publish individual PCM chunks".into());
            };
            if let Some(ch) = self.0.upgrade().map(ConferenceChannel) {
                ch.publish_model(session, data).await?;
            }
            Ok(())
        })
    }
    fn send_transcription<'a>(
        &'a self,
        s: &'a VoiceSession,
        text: &'a str,
        role: Option<&'a str>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some((_, voice, _, _)) = self
                .0
                .upgrade()
                .map(ConferenceChannel)
                .and_then(|ch| ch.playback(s))
            {
                voice.transcript(text, role == Some("assistant"));
            }
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}
