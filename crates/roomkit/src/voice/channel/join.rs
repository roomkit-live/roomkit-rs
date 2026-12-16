//! Pull sessions belong to the kit until binding succeeds. Pushed sessions
//! remain the caller's on a refused join.
use super::{VoiceBackend, VoiceChannel, VoiceChannelSession, VoiceSession, lock};
use crate::{
    ChannelError, ConversationStore, RoomKit, RoomKitError,
    model::{ChannelBinding, ChannelId, Metadata, ParticipantId, RoomId},
    recorder::RoomKey,
    voice::{VoiceConnection, refusal},
};
use std::sync::Arc;

/// Session or connection parameters for a classic or realtime voice channel.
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
    /// Realtime transport handle. A deferred `SessionConnection` converts to a
    /// single-use handle shared by clones. Classic voice ignores this field.
    pub connection: Option<VoiceConnection>,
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

impl JoinOptions {
    // Only a call we originated must be disconnected when binding fails.
    async fn session_or_connect<S: ConversationStore>(
        &mut self,
        channel: &VoiceChannel<S>,
        binding: &ChannelBinding,
    ) -> Result<(Arc<VoiceSession>, Option<Arc<dyn VoiceBackend>>), ChannelError> {
        if let Some(session) = self.session.take() {
            return Ok((session, None));
        }
        let backend = self
            .backend
            .as_ref()
            .or_else(|| channel.backend())
            .ok_or_else(|| {
                refusal(
                    "VoiceBackendNotConfiguredError",
                    "VoiceChannel has no backend configured",
                )
            })?;
        let participant = match self.participant_id.take() {
            Some(id) => id,
            None => ParticipantId::new(format!(
                "participant-{:08x}",
                uuid::Uuid::new_v4().as_fields().0
            ))?,
        };
        let session = backend
            .connect(
                &binding.room_id,
                &participant,
                &binding.channel_id,
                self.metadata.take(),
            )
            .await?;
        // Only an incoming connection can predate the application's choice of room.
        if session.room_id != binding.room_id {
            if let Err(error) = backend.disconnect(&session).await {
                tracing::warn!(%error, "closing refused voice connection");
            }
            return Err("voice backend connected to a different room".into());
        }
        Ok((session, Some(Arc::clone(backend))))
    }
}

fn classic<S: ConversationStore>(channel: &dyn std::any::Any) -> Option<&VoiceChannel<S>> {
    channel.downcast_ref::<VoiceChannel<S>>().or_else(|| {
        channel
            .downcast_ref::<crate::AudioVideoChannel<S>>()
            .map(std::ops::Deref::deref)
    })
}

impl<S: ConversationStore> RoomKit<S> {
    pub(crate) fn voice_channel(&self, id: &ChannelId) -> Result<VoiceChannel<S>, ChannelError> {
        let channel = self.inner.channel(id).ok_or("channel is not registered")?;
        let channel: &dyn std::any::Any = channel.as_ref();
        classic::<S>(channel)
            .cloned()
            .ok_or_else(|| "channel does not support classic voice sessions".into())
    }
    pub(crate) async fn join_voice(
        &self,
        room_id: &RoomId,
        channel_id: &ChannelId,
        options: JoinOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        self.inner.open()?;
        let admitted = self
            .get_room(
                room_id,
                crate::GetRoomOptions {
                    organization_id: options.organization_id.clone(),
                },
            )
            .await?;
        let registered = self
            .inner
            .channel(channel_id)
            .ok_or_else(|| RoomKitError::channel_not_registered(channel_id.clone()))?;
        let binding = self
            .get_binding(
                room_id,
                channel_id,
                crate::GetBindingOptions {
                    organization_id: options.organization_id.clone(),
                },
            )
            .await?;
        let channel: &dyn std::any::Any = registered.as_ref();
        if let Some(classic) = classic::<S>(channel) {
            return self
                .join_classic(classic, &RoomKey::from(&admitted), binding, options)
                .await;
        }
        if let Some(host) = registered.realtime_model_host() {
            return host.join_voice(room_id, options).await;
        }
        Err(RoomKitError::ChannelNotRegistered {
            channel_id: channel_id.clone(),
            message: format!("Channel {channel_id} does not support join()"),
        }
        .into())
    }

    async fn join_classic(
        &self,
        channel: &VoiceChannel<S>,
        admitted: &RoomKey,
        binding: ChannelBinding,
        mut options: JoinOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let (session, created) = options.session_or_connect(channel, &binding).await?;
        if let Err(error) = channel.bind_using(
            Arc::clone(&session),
            &admitted.id,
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
            channel,
            session: Arc::clone(&session),
            created,
            armed: true,
        };
        if let Err(error) = pending.listen_and_admit(self, admitted).await {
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
    /// The transport cannot disconnect. A missing channel is already detached.
    pub(crate) async fn leave_voice(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        if self.inner.tasks.is_closing() {
            return Ok(());
        }
        let Some(registered) = self.inner.channel(&session.channel_id) else {
            tracing::warn!("leaving a voice session on an unregistered channel");
            return Ok(());
        };
        let channel: &dyn std::any::Any = registered.as_ref();
        let Some(channel) = classic::<S>(channel) else {
            if let Some(host) = registered.realtime_model_host() {
                return host.leave_voice(session).await;
            }
            tracing::warn!("leaving a voice session on a channel without voice support");
            return Ok(());
        };
        channel.release_connection(session).await
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) async fn release_connection(
        &self,
        session: &VoiceSession,
    ) -> Result<(), ChannelError> {
        let Some(input) = self.bound_input(session) else {
            return Ok(());
        };
        let backend = input.0.backend.clone();
        self.unbind_session(session);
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
        admitted: &RoomKey,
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
            &admitted.id,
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
        if let Some(track) = input.0.video.get() {
            track.record(kit, admitted).await?;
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
