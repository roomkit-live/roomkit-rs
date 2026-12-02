//! Language and post-handoff configuration of active model sessions.
use super::{
    Arc, ChannelId, Completion, ConversationStore, GetRoomOptions, HandoffHandler, HandoffResult,
    OnHandoffComplete, Room, RoomId, RoomKitError, Section, StrategyAgent, Value,
    get_conversation_state, read, save_conversation_state, write,
};
use crate::channel::DynChannel;
use std::sync::Weak;

impl<S: ConversationStore> HandoffHandler<S> {
    pub(super) async fn complete(
        &self,
        room_id: &RoomId,
        result: &HandoffResult,
    ) -> Result<(), RoomKitError> {
        let complete = read(&self.inner.on_handoff_complete).clone();
        match complete {
            Some(Completion::Session(channel)) => refresh_voice(&channel, room_id, result).await?,
            Some(Completion::Callback(f)) => f(room_id.clone(), result.clone()).await,
            None => {}
        }
        Ok(())
    }

    /// What runs after a handoff went through: Python's
    /// `on_handoff_complete`.
    pub fn on_handoff_complete(&self) -> Option<OnHandoffComplete> {
        match read(&self.inner.on_handoff_complete).clone()? {
            Completion::Callback(callback) => Some(callback),
            Completion::Session(channel) => Some(Arc::new(move |room, result| {
                let channel = Weak::clone(&channel);
                Box::pin(async move {
                    if let Err(error) = refresh_voice(&channel, &room, &result).await {
                        tracing::error!(%room, %error, "could not refresh the voice sessions");
                    }
                })
            })),
        }
    }

    /// Sets what runs after a handoff went through: Python's
    /// `on_handoff_complete = value`.
    pub fn set_on_handoff_complete(&self, value: Option<OnHandoffComplete>) {
        *write(&self.inner.on_handoff_complete) = value.map(Completion::Callback);
    }

    pub(in crate::orchestration) fn use_session_handoff(&self, channel: Weak<dyn DynChannel>) {
        *write(&self.inner.on_handoff_complete) = Some(Completion::Session(channel));
    }

    /// The room's effective language: the conversation state's, else
    /// `agent_id`'s own among the handler's agents. Python's
    /// `get_room_language(room, agent_id)`.
    ///
    /// # Errors
    ///
    /// What reading the room's conversation state fails with.
    pub fn get_room_language(
        &self,
        room: &Room,
        agent_id: Option<&ChannelId>,
    ) -> Result<Option<String>, RoomKitError> {
        let state = get_conversation_state(room)?;
        let language = state.context.get("language").and_then(Value::as_str);
        if let Some(language) = language.filter(|language| !language.is_empty()) {
            return Ok(Some(language.to_owned()));
        }
        let agent = agent_id.and_then(|id| read(&self.inner.agents).get(id).cloned());
        Ok(agent.and_then(|agent| self.agent_language(&agent)))
    }

    /// `agent`'s own language: a live one's, or the one its id names on the
    /// kit declares; none for an id nothing holds.
    fn agent_language(&self, agent: &StrategyAgent) -> Option<String> {
        if let Some(live) = agent.live() {
            return live.channel.declaration().identity?.language;
        }
        let kit = self.inner.kit.upgrade()?;
        let channel = kit.inner.channel(agent.channel_id())?;
        channel.declaration().identity?.language
    }

    /// Keeps `language` in the room's conversation state: Python's
    /// `set_language(room_id, language)`.
    ///
    /// # Errors
    ///
    /// [`RoomKitError::KitClosed`] once the kit is gone, what reading the room
    /// or saving its state fails with.
    pub async fn set_language(
        &self,
        room_id: &RoomId,
        language: impl Into<String>,
    ) -> Result<(), RoomKitError> {
        self.change_language(room_id, language.into(), None).await
    }

    /// Set the language in the room and update the active agent's prompt on the named channel.
    ///
    /// # Errors
    /// The same failures as [`Self::set_language`]. A declared agent cannot supply
    /// a session prompt. Validation precedes the write.
    pub async fn set_language_on(
        &self,
        room_id: &RoomId,
        language: impl Into<String>,
        channel_id: &ChannelId,
    ) -> Result<(), RoomKitError> {
        self.change_language(room_id, language.into(), Some(channel_id))
            .await
    }

    async fn change_language(
        &self,
        room_id: &RoomId,
        language: String,
        channel_id: Option<&ChannelId>,
    ) -> Result<(), RoomKitError> {
        let kit = self.kit()?;
        let channel = channel_id
            .or(self.event_channel())
            .and_then(|id| kit.get_channel(id));
        let host = channel.as_ref().and_then(|ch| ch.realtime_model_host());
        let prompt = {
            let section = Section::enter(&kit.inner.locks, room_id).await?;
            section
                .scope(async {
                    let room = kit.get_room(room_id, GetRoomOptions::default()).await?;
                    let mut state = get_conversation_state(&room)?;
                    let active = state
                        .active_agent_id
                        .as_ref()
                        .and_then(|id| read(&self.inner.agents).get(id).cloned());
                    let prompt = if let (Some(_), Some(active)) = (host, active) {
                        crate::orchestration::realtime::session_agent(&kit, &active)?
                            .prompt(Some(&language))
                    } else {
                        None
                    };
                    state
                        .context
                        .insert("language".into(), Value::String(language));
                    save_conversation_state(kit.store(), room_id, &state).await?;
                    Ok::<_, RoomKitError>(prompt)
                })
                .await?
        };
        if let (Some(host), Some(prompt), Some(channel)) = (host, prompt, &channel) {
            host.update_prompt(room_id, &prompt)
                .await
                .map_err(|e| RoomKitError::Channel {
                    channel_id: channel.channel_id().clone(),
                    error: crate::turns::record_of(e.as_ref()),
                })?;
        }
        Ok(())
    }
}

async fn refresh_voice(
    channel: &Weak<dyn DynChannel>,
    room: &RoomId,
    result: &HandoffResult,
) -> Result<(), RoomKitError> {
    if result.new_agent_id.is_some()
        && let Some(channel) = channel.upgrade()
        && let Some(host) = channel.realtime_model_host()
    {
        host.refresh_room(room)
            .await
            .map_err(|e| RoomKitError::Channel {
                channel_id: channel.declaration().channel_id,
                error: crate::turns::record_of(e.as_ref()),
            })?;
    }
    Ok(())
}
