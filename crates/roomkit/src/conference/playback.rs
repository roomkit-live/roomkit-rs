//! A room owns one bot track. Do not interleave chunks from different turns.
use super::{BotSession, ConferenceChannel, ConferenceTrack};
use crate::{
    ChannelError, ConversationStore, HookTrigger, TurnPayload,
    model::{ChannelType, EventContent, EventType, ParticipantId, RoomEvent, RoomId},
    voice::{AudioChunk, InterruptionStrategy, TtsText},
};
use futures_util::StreamExt;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::{
    sync::{Mutex as Turn, watch},
    time::Instant,
};

/// Who may cut off the bot.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConferenceInterruptionScope {
    /// Any speaker.
    #[default]
    Any,
    /// Only participants named in the policy.
    Allowlist,
    /// Never stop the bot on speech.
    None,
}

/// Independent requirements on speech duration and participant identity.
#[derive(Debug, Clone)]
pub struct ConferenceInterruptionConfig {
    /// Immediate or confirmed speech. Semantic interruption needs earlier text.
    pub strategy: InterruptionStrategy,
    /// Who may interrupt.
    pub scope: ConferenceInterruptionScope,
    /// Participants permitted under the allowlist scope.
    pub allowlist: Vec<ParticipantId>,
}
impl Default for ConferenceInterruptionConfig {
    fn default() -> Self {
        Self {
            strategy: InterruptionStrategy::Immediate,
            scope: ConferenceInterruptionScope::Any,
            allowlist: Vec::new(),
        }
    }
}

/// Speech that stopped a bot utterance.
#[derive(Debug, Clone)]
pub struct ConferenceBargeIn {
    /// Conference room.
    pub room_id: RoomId,
    /// Interrupting publication.
    pub track_id: String,
    /// Speaker on that publication.
    pub participant_id: ParticipantId,
    /// Bot utterance that was playing.
    pub interrupted_text: String,
    /// Milliseconds since the first published audio.
    pub audio_position_ms: u64,
}
impl TurnPayload for ConferenceBargeIn {
    const TRIGGER: HookTrigger = HookTrigger::OnBargeIn;
}

#[derive(Default)]
pub(super) struct Playback {
    pub(super) turn: Turn<()>,
    cancel: watch::Sender<()>,
    current: Mutex<Option<Playing>>,
    pub(super) model_audio: std::sync::atomic::AtomicBool,
    pub(super) unterminated: std::sync::atomic::AtomicBool,
}

struct Playing {
    bot: Arc<BotSession>,
    text: String,
    heard: Option<Instant>,
}

impl Playback {
    pub(super) fn start_model(&self, bot: &Arc<BotSession>) {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| Playing {
                bot: Arc::clone(bot),
                heard: Some(Instant::now()),
                text: String::new(),
            });
    }
    pub(super) fn finish_model(&self) {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
    pub(super) fn transcript(&self, text: &str, complete: bool) {
        if let Some(p) = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            if complete {
                p.text.clear();
            }
            p.text.push_str(text);
        }
    }
    pub(super) fn cancel(&self) {
        self.cancel.send_replace(());
    }
    pub(super) async fn stop(&self, backend: &dyn super::ConferenceBackend) {
        self.cancel();
        let current = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(playing) = current
            && backend.stop_playback(&playing.bot).await.is_err()
        {
            tracing::warn!("conference playback stop failed");
        }
        let _finished = self.turn.lock().await;
    }
    fn interrupt(&self) -> Option<Playing> {
        let current = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()?;
        self.cancel();
        Some(current)
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Whether a participant may interrupt according to the configured scope.
    pub fn may_interrupt(&self, participant_id: &ParticipantId) -> bool {
        let Some(policy) = &self.0.options.interruption else {
            return true;
        };
        match policy.scope {
            ConferenceInterruptionScope::None => false,
            ConferenceInterruptionScope::Any => true,
            ConferenceInterruptionScope::Allowlist => policy.allowlist.contains(participant_id),
        }
    }

    pub(super) async fn interrupt(&self, track: &ConferenceTrack, speech_ms: f64) {
        use InterruptionStrategy as Strategy;
        let strategy = self
            .0
            .options
            .interruption
            .as_ref()
            .map_or(Strategy::Immediate, |p| p.strategy);
        if !self.may_interrupt(&track.participant_id)
            || strategy == Strategy::Disabled
            || (strategy == Strategy::Confirmed
                && speech_ms < f64::from(crate::voice::InterruptionConfig::default().min_speech_ms))
        {
            return;
        }
        let room = &track.room_id;
        let Some(playing) = self
            .state()
            .rooms
            .get(room)
            .and_then(|a| a.meeting.voice.interrupt())
        else {
            return;
        };
        let audio_position_ms = playing.heard.map_or(0, |t| {
            u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX)
        });
        if let Some(c) = self.model_room(room).and_then(|r| r.current()) {
            // Latch the cut before stopping the transport. A provider's wire
            // cancellation must never hold up the local stop or the hook.
            let mut cut = Box::pin(async move {
                if !matches!(
                    tokio::time::timeout(super::binding::DRAIN, c.host.interrupt(&c.session)).await,
                    Ok(Ok(()))
                ) {
                    tracing::warn!("conference model interrupt failed");
                }
            });
            if futures_util::poll!(&mut cut).is_pending() {
                self.background(cut);
            }
        }
        if self.0.backend.stop_playback(&playing.bot).await.is_err() {
            tracing::warn!("conference playback stop failed");
        }
        if let Ok(kit) = self.kit() {
            let hooks =
                kit.inner
                    .wiring()
                    .channel_hooks(room, &self.0.id, &ChannelType::CONFERENCE);
            hooks
                .observe_and_wait(&ConferenceBargeIn {
                    room_id: room.clone(),
                    track_id: track.id.clone(),
                    participant_id: track.participant_id.clone(),
                    interrupted_text: playing.text,
                    audio_position_ms,
                })
                .await;
        }
    }

    pub(super) async fn say_event(&self, event: RoomEvent) -> Result<(), ChannelError> {
        let EventContent::Text(content) = event.content else {
            return Ok(());
        };
        if matches!(event.r#type, EventType::System | EventType::Report)
            || (!self.0.options.speak_text_events && event.source.channel_type != ChannelType::AI)
        {
            return Ok(());
        }
        let room = &event.room_id;
        let (tts, voice, lifetime) = {
            let state = self.state();
            let (Some(tts), Some(a)) = (&state.media.tts, state.rooms.get(room)) else {
                return Ok(());
            };
            (
                Arc::clone(tts),
                Arc::clone(&a.meeting.voice),
                a.lifetime.subscribe(),
            )
        };
        let mut stop = voice.cancel.subscribe();
        let turn = voice.turn.lock().await;
        if stop.has_changed()?
            || voice
                .unterminated
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        let kit = self.kit()?;
        let hooks = kit
            .inner
            .wiring()
            .channel_hooks(room, &self.0.id, &ChannelType::CONFERENCE);
        let decision = hooks.run(TtsText::<true>(content.body)).await;
        let text = decision.payload.0;
        if decision.blocked.is_some() || text.is_empty() || stop.has_changed()? {
            return Ok(());
        }
        let bot = self.connect(room, &lifetime).await?;
        let (unit, _activity) = self.activity(room, &lifetime)?;
        let _lease = self.0.operations.read().await;
        if stop.has_changed()? {
            return Ok(());
        }
        *voice.current.lock().unwrap_or_else(PoisonError::into_inner) = Some(Playing {
            bot: Arc::clone(&bot),
            text: text.clone(),
            heard: None,
        });
        let chunks = tts.synthesize_stream(&text, None, None);
        let result = crate::tasks::Marks::current()
            .with(unit)
            .scoped(self.publish(&voice, &bot, chunks, &mut stop))
            .await;
        voice
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(turn);
        result?;
        hooks.observe_and_wait(&TtsText::<false>(text)).await;
        Ok(())
    }

    async fn publish(
        &self,
        voice: &Playback,
        bot: &BotSession,
        mut chunks: futures_util::stream::BoxStream<'_, Result<AudioChunk, ChannelError>>,
        stop: &mut watch::Receiver<()>,
    ) -> Result<(), ChannelError> {
        let mut last = None;
        let result = loop {
            let chunk = tokio::select! {biased;_=stop.changed()=>break Ok(()),next=chunks.next()=>match next{
                Some(Ok(c))=>c,
                Some(Err(error))=>break Err(error),
                None=>break Ok(())
            }};
            if let Err(error) = self.0.backend.publish_audio(bot, chunk.clone()).await {
                break Err(error);
            }
            if let Some(playing) = voice
                .current
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_mut()
            {
                playing.heard.get_or_insert_with(Instant::now);
            }
            self.record_bot(bot, &chunk);
            last = Some(chunk);
        };
        if let Some(mut boundary) = last.filter(|c| !c.is_final)
            && self
                .state()
                .rooms
                .get(&bot.room_id)
                .and_then(|a| a.meeting.bot.as_ref())
                .is_some_and(|b| std::ptr::eq(b.as_ref(), bot))
        {
            boundary.is_final = true;
            boundary.data = bytes::Bytes::new();
            boundary.timestamp_ms = None;
            if let Err(error) = self.0.backend.publish_audio(bot, boundary).await {
                voice
                    .unterminated
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error);
            }
        }
        result
    }
}
