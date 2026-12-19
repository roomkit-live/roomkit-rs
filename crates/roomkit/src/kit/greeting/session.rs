//! Direct delivery into the session that requested the greeting.
use super::{ChannelId, ChannelType, ConversationStore, RoomId, RoomKit, RoomKitError};
use crate::driver::{self, Stop};
use crate::voice::{SessionInjectTextOptions, VoiceSession};
use roomkit_core::{model::EventType, ops::CommitRecord};

impl<S: ConversationStore> RoomKit<S> {
    pub(super) async fn greet_session(
        &self,
        room_id: &RoomId,
        agent_id: &ChannelId,
        text: &str,
        session: &VoiceSession,
        channel_type: Option<ChannelType>,
        organization_id: Option<String>,
    ) -> Result<bool, RoomKitError> {
        if room_id != &session.routing_room() {
            return Err(RoomKitError::Value(
                "The greeting session belongs to a different room".into(),
            ));
        }
        let channel = self.get_channel(session.routing_channel());
        let host = channel.as_ref().and_then(|ch| ch.realtime_model_host());
        if host.is_none() && channel_type != Some(ChannelType::VOICE) {
            return Ok(false);
        }
        if self.config().persists(EventType::Message) {
            let operation = CommitRecord::voice_greeting(
                self.config(),
                self.inner.environment().as_ref(),
                room_id.clone(),
                agent_id.clone(),
                text.into(),
                organization_id,
            );
            match driver::run_reading_back(&self.inner, "send_greeting", operation).await {
                Ok(result) => {
                    result?;
                }
                Err(Stop::Cut(Some(_))) => return Ok(true),
                Err(stop) => return Err(stop.into_error()),
            }
        }
        if let Some(host) = host {
            let options = SessionInjectTextOptions {
                role: "assistant".into(),
                ..Default::default()
            };
            host.inject_text(session, text, &options)
                .await
                .map_err(|err| RoomKitError::Channel {
                    channel_id: session.routing_channel().clone(),
                    error: crate::turns::record_of(err.as_ref()),
                })?;
        } else if let Some(channel) = self.inner.channel(session.routing_channel()) {
            let voice = self
                .inner
                .channel(agent_id)
                .and_then(|agent| agent.session_agent())
                .and_then(|profile| profile.voice());
            if let Some(greet) = channel.classic_greeting(session, text, voice.as_deref()) {
                greet.await.map_err(|err| RoomKitError::Channel {
                    channel_id: session.routing_channel().clone(),
                    error: crate::turns::record_of(err.as_ref()),
                })?;
            }
        }
        Ok(true)
    }
}
