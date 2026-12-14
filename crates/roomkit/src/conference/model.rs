//! A model is attached per channel, with one lazy connection per bot.
use super::{BotSession, ConferenceChannel};
use crate::{
    ChannelError, ConversationStore, RealtimeModelHost,
    model::{ChannelBinding, ChannelId, RoomContext, RoomEvent, RoomId},
    turns::TurnWiring,
    voice::{
        SessionInjectTextOptions, VoiceBackend, VoiceFuture, VoiceInjectionResult, VoiceSession,
        WaitIdleOptions,
    },
};
use bytes::Bytes;
use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

/// Builds the model side of the conference without a dependency on a provider.
pub trait ConferenceModel: Send + Sync {
    /// Bind to the bot's transport. Empty audio marks the end of a response.
    ///
    /// # Errors
    /// Reject invalid configuration before any participant can join.
    fn attach(
        &self,
        id: ChannelId,
        transport: Arc<dyn VoiceBackend>,
        close_providers: bool,
    ) -> Result<Arc<dyn ConferenceHost>, ChannelError>;
}

/// Operations owned by the model runtime, independently of the meeting service.
pub trait ConferenceHost: RealtimeModelHost {
    /// Connect to the framework's hook and tool routing.
    ///
    /// # Errors
    /// A closed human input handler cannot accept new registrations.
    fn wire(&self, wiring: TurnWiring) -> Result<(), crate::RoomKitError>;
    /// Model provider name.
    fn name(&self) -> &str;
    /// Mixed input rate in Hz.
    fn input_rate(&self) -> u32;
    /// Bot track rate in Hz.
    fn output_rate(&self) -> u32;
    /// Start a session for an admitted bot.
    fn connect<'a>(&'a self, bot: &'a BotSession) -> VoiceFuture<'a, Arc<VoiceSession>>;
    /// Send a window of mono signed 16-bit PCM.
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, data: Bytes) -> VoiceFuture<'a>;
    /// Abort the current response after a participant interrupts.
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Route an event through the live model.
    fn broadcast(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> VoiceFuture<'_>;
    /// Stop a bot session and cancel outstanding calls.
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Flush model callbacks and queued media without waiting for another response.
    #[doc(hidden)]
    fn drain<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Release the runtime and any owned providers.
    fn shutdown(&self) -> VoiceFuture<'_>;
}

#[derive(Default)]
pub(super) struct ModelRoom {
    pub mixer: super::mixer::Mixer,
    gate: tokio::sync::Mutex<Option<Instant>>,
    live: Mutex<Option<Connection>>,
    pub(super) stopped: tokio::sync::watch::Sender<bool>,
}

#[derive(Clone)]
pub(super) struct Connection {
    pub host: Arc<dyn ConferenceHost>,
    pub session: Arc<VoiceSession>,
}

impl ModelRoom {
    pub(super) fn current(&self) -> Option<Connection> {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|c| c.session.state() != crate::voice::VoiceSessionState::Ended)
            .cloned()
    }

    pub(super) async fn stop(&self) -> bool {
        self.stopped.send_replace(true);
        let connection = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(c) = connection
            && !matches!(
                tokio::time::timeout(super::binding::DRAIN, c.host.disconnect(&c.session)).await,
                Ok(Ok(()))
            )
        {
            tracing::warn!("conference model disconnect failed");
            return false;
        }
        true
    }

    async fn ensure<S: ConversationStore>(
        &self,
        channel: &ConferenceChannel<S>,
        room: &RoomId,
    ) -> Option<Connection> {
        let mut retry = self.gate.lock().await;
        let mut stop = self.stopped.subscribe();
        if *stop.borrow() || retry.is_some_and(|t| t > Instant::now()) {
            return None;
        }
        if let Some(live) = self.current() {
            return Some(live);
        }
        let host = channel.model()?;
        // A binding lookup can fail before the bot is available. Keep the
        // old session until a new one replaces it so a retry can still end
        // the previous utterance. Playback consumes its final marker once.
        let retired = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let connect = async {
            let bot = channel.ensure_bot(room).await?;
            if let Some(old) = retired {
                channel
                    .finish_retired_model(&bot, old.host.output_rate())
                    .await;
            }
            host.connect(&bot).await
        };
        let result = tokio::select! {biased;_=stop.changed()=>return None,r=connect=>r};
        let Ok(session) = result else {
            *retry = Some(Instant::now() + Duration::from_secs(5));
            tracing::warn!("conference model connection failed");
            return None;
        };
        let connection = Connection { host, session };
        {
            let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
            if !*stop.borrow() {
                *live = Some(connection.clone());
                return Some(connection);
            }
        }
        drop(connection.host.disconnect(&connection.session).await);
        None
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn model(&self) -> Option<Arc<dyn ConferenceHost>> {
        self.state().media.model.clone()
    }
    pub(super) fn model_room(&self, room: &RoomId) -> Option<Arc<ModelRoom>> {
        let state = self.state();
        state.media.model.as_ref()?;
        let a = state.rooms.get(room)?;
        a.collecting.then(|| Arc::clone(&a.meeting.model))
    }
    pub(super) async fn mix_send(&self, room: &RoomId, model: &ModelRoom, data: Bytes) {
        if let Some(c) = model.ensure(self, room).await
            && c.host.send_audio(&c.session, data).await.is_err()
        {
            tracing::warn!("conference model rejected a mixed window");
        }
    }
    pub(super) async fn model_event(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) {
        use crate::model::{ChannelType, EventContent, EventType};
        if !matches!(event.content, EventContent::Text(_))
            || matches!(event.r#type, EventType::System | EventType::Report)
            || event.source.channel_id == self.0.id
            || (!self.0.options.speak_text_events && event.source.channel_type != ChannelType::AI)
        {
            return;
        }
        if let Some(room) = self.model_room(&event.room_id)
            && let Some(live) = room.ensure(self, &event.room_id).await
            && live.host.broadcast(event, binding, context).await.is_err()
        {
            tracing::warn!("conference model text delivery failed");
        }
    }
    pub(crate) async fn drain_model(&self, room: &RoomId) {
        if let Some(c) = self.model_room(room).and_then(|r| r.current()) {
            drop(c.host.drain(&c.session).await);
        }
    }
    /// Whether a model is configured, including before the first connection.
    pub fn realtime_model_plugged(&self) -> bool {
        self.model().is_some()
    }
    /// Live bot sessions in the given room.
    pub fn get_room_sessions(&self, room_id: &RoomId) -> Vec<Arc<VoiceSession>> {
        self.model_room(room_id)
            .and_then(|r| r.current())
            .map(|c| c.session)
            .into_iter()
            .collect()
    }
    /// Send text to a live conference model.
    ///
    /// # Errors
    /// The model rejected the text.
    pub async fn inject_text(
        &self,
        session: &VoiceSession,
        text: &str,
        options: &SessionInjectTextOptions,
    ) -> Result<Option<VoiceInjectionResult>, ChannelError> {
        let Some(c) = self
            .model_room(&session.room_id)
            .and_then(|r| r.current())
            .filter(|c| std::ptr::eq(c.session.as_ref(), session))
        else {
            return Ok(None);
        };
        c.host.inject_text(session, text, options).await
    }
    /// Wait for the selected model session to finish its response.
    ///
    /// # Errors
    /// The response outlasted the timeout.
    pub async fn wait_idle(
        &self,
        room_id: &RoomId,
        options: &WaitIdleOptions,
    ) -> Result<(), ChannelError> {
        if let Some(c) = self.model_room(room_id).and_then(|r| r.current()) {
            c.host.wait_idle(room_id, options).await?;
        }
        Ok(())
    }
}
impl<S: ConversationStore> RealtimeModelHost for ConferenceChannel<S> {
    fn realtime_model_plugged(&self) -> bool {
        self.realtime_model_plugged()
    }
    fn get_room_sessions(&self, room: &RoomId) -> Vec<Arc<VoiceSession>> {
        self.get_room_sessions(room)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a SessionInjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        Box::pin(self.inject_text(session, text, options))
    }
    fn wait_idle<'a>(&'a self, room: &'a RoomId, options: &'a WaitIdleOptions) -> VoiceFuture<'a> {
        Box::pin(self.wait_idle(room, options))
    }
}
