//! Pull sessions belong to the kit until binding succeeds. Pushed sessions
//! remain the caller's on a refused join.
use super::{VoiceBackend, VoiceChannel, VoiceChannelSession, VoiceSession, lock};
use crate::{
    ChannelError, ConversationStore, RoomKit,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
};
use std::sync::Arc;

/// Session or connection parameters for a classic voice channel.
#[derive(Default, Clone)]
pub struct JoinOptions {
    /// Already connected session. Its transport is already listening.
    pub session: Option<Arc<VoiceSession>>,
    /// Caller identity to use when originating a new connection.
    pub participant_id: Option<ParticipantId>,
    /// Additional transport-specific connection parameters.
    pub metadata: Option<Metadata>,
    /// Transport to use instead of the primary backend.
    pub backend: Option<Arc<dyn VoiceBackend>>,
    /// Organization scope used to find the binding.
    pub organization_id: Option<String>,
}
impl std::fmt::Debug for JoinOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinOptions")
            .field("participant_id", &self.participant_id)
            .field("backend", &self.backend.as_ref().map(|b| b.name()))
            .finish_non_exhaustive()
    }
}

impl<S: ConversationStore> RoomKit<S> {
    pub(super) fn voice_channel(&self, id: &ChannelId) -> Result<VoiceChannel<S>, ChannelError> {
        let channel = self.inner.channel(id).ok_or("channel is not registered")?;
        let channel: &dyn std::any::Any = channel.as_ref();
        channel
            .downcast_ref::<VoiceChannel<S>>()
            .cloned()
            .ok_or_else(|| "channel does not support classic voice sessions".into())
    }
    /// Join a voice session on a room's registered channel.
    ///
    /// # Errors
    /// The binding is absent, the bridge is full, or the transport failed.
    pub async fn join(
        &self,
        room_id: &RoomId,
        channel_id: &ChannelId,
        options: JoinOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let channel = self.voice_channel(channel_id)?;
        let binding = self
            .get_binding(
                room_id,
                channel_id,
                crate::GetBindingOptions {
                    organization_id: options.organization_id,
                },
            )
            .await?;
        let mut created = None;
        let session = if let Some(session) = options.session {
            session
        } else {
            let backend = options
                .backend
                .clone()
                .or_else(|| channel.backend().cloned())
                .ok_or("voice channel has no backend")?;
            let pid = match options.participant_id {
                Some(id) => id,
                None => {
                    ParticipantId::new(format!("participant-{}", uuid::Uuid::new_v4().simple()))?
                }
            };
            let session = backend
                .connect(room_id, &pid, channel_id, options.metadata)
                .await?;
            created = Some(backend);
            session
        };
        if let Err(error) =
            channel.bind_using(Arc::clone(&session), room_id, binding, options.backend)
        {
            if let Some(backend) = created
                && let Err(error) = backend.disconnect(&session).await
            {
                tracing::warn!(%error,"closing refused voice connection");
            }
            return Err(error);
        }
        if let Some(backend) = created
            && let Err(error) = backend.start_listening(&session).await
        {
            channel.unbind_session(&session);
            if let Err(error) = backend.disconnect(&session).await {
                tracing::warn!(%error,"closing failed voice connection");
            }
            return Err(error);
        }
        Ok(session)
    }
    /// Detach a voice participant and release its transport connection.
    ///
    /// # Errors
    /// The channel is missing or the transport cannot disconnect.
    pub async fn leave(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        let channel = self.voice_channel(&session.channel_id)?;
        let backend = channel.backend_for(session);
        channel.unbind_session(session);
        if let Some(backend) = backend {
            backend.disconnect(session).await?;
        }
        Ok(())
    }
}
impl<S: ConversationStore> VoiceChannel<S> {
    #[doc(hidden)]
    pub fn bound_input(&self, session: &VoiceSession) -> Option<VoiceChannelSession> {
        lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .cloned()
            .map(VoiceChannelSession)
    }
}
