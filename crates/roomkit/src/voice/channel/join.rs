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
        let admitted = self
            .get_room(
                room_id,
                crate::GetRoomOptions {
                    organization_id: options.organization_id.clone(),
                },
            )
            .await?;
        let channel = self.voice_channel(channel_id)?;
        let binding = self
            .get_binding(
                room_id,
                channel_id,
                crate::GetBindingOptions {
                    organization_id: options.organization_id.clone(),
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
        if let Err(error) = channel.bind_using(
            Arc::clone(&session),
            room_id,
            binding,
            options.backend,
            Some(&self.downgrade()),
        ) {
            if let Some(backend) = &created
                && let Err(error) = backend.disconnect(&session).await
            {
                tracing::warn!(%error,"closing refused voice connection");
            }
            return Err(error);
        }
        let mut pending = PendingJoin {
            channel: &channel,
            session: Arc::clone(&session),
            created,
            armed: true,
        };
        if let Err(error) = pending
            .listen_and_admit(self, &crate::recorder::RoomKey::from(&admitted))
            .await
        {
            pending.release();
            if let Some(backend) = pending.created.take()
                && let Err(error) = backend.disconnect(&session).await
            {
                tracing::warn!(%error, "closing failed voice connection");
            }
            return Err(error);
        }
        pending.armed = false;
        Ok(session)
    }
    /// Detach a voice participant and release its transport connection.
    ///
    /// # Errors
    /// The channel is missing or the transport cannot disconnect.
    pub async fn leave(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        let channel = self.voice_channel(&session.channel_id)?;
        let Some(input) = channel.bound_input(session) else {
            return Ok(());
        };
        let backend = input.0.backend.clone();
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
            .filter(|b| std::ptr::eq(b.session.as_ref(), session) && !*b.stopped.borrow())
            .cloned()
            .map(VoiceChannelSession)
    }
}

// A cancelled join must not occupy a bridge slot or leak a pulled call.
// The caller still owns a pushed transport until admission succeeds.
struct PendingJoin<'a, S: ConversationStore> {
    channel: &'a VoiceChannel<S>,
    session: Arc<VoiceSession>,
    created: Option<Arc<dyn VoiceBackend>>,
    armed: bool,
}

impl<S: ConversationStore> PendingJoin<'_, S> {
    async fn listen_and_admit(
        &self,
        kit: &RoomKit<S>,
        admitted: &crate::recorder::RoomKey,
    ) -> Result<(), ChannelError> {
        if let Some(backend) = &self.created {
            backend.start_listening(&self.session).await?;
        }
        let input = self
            .channel
            .bound_input(&self.session)
            .ok_or("voice session closed before admission")?;
        crate::voice::admit(
            Arc::clone(&kit.inner),
            &self.session.room_id,
            &self.session.participant_id,
            &self.session.channel_id,
            None,
        )
        .await?;
        if self
            .channel
            .0
            .options
            .recording
            .as_ref()
            .is_none_or(|c| c.audio)
            && let Some(audio) = kit
                .inner
                .wiring()
                .recording_audio(&self.session, 16_000, Some(admitted))
                .await?
        {
            drop(input.0.room_audio.set(audio));
            let stopped = *input.0.stopped.borrow();
            if stopped && let Some(audio) = input.0.room_audio.get() {
                audio.close();
            }
        }
        self.channel.activate(&input.0)
    }

    fn release(&mut self) {
        self.armed = false;
        self.channel.unbind_session(&self.session);
    }
}

impl<S: ConversationStore> Drop for PendingJoin<'_, S> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.release();
        if let Some(backend) = self.created.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let session = Arc::clone(&self.session);
            runtime.spawn(async move {
                if let Err(error) = backend.disconnect(&session).await {
                    tracing::warn!(%error, "closing cancelled voice connection");
                }
            });
        }
    }
}
