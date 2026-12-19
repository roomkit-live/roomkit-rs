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
    /// Joining a live classic call to another room on the same channel
    /// moves its audio and any associated camera without reconnecting.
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
        if session.room_id != binding.room_id || session.channel_id != binding.channel_id {
            if let Err(error) = backend.disconnect(&session).await {
                tracing::warn!(%error, "closing refused voice connection");
            }
            return Err("voice backend connected to a different room or channel".into());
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
        let mut pending = PendingJoin {
            channel: channel.clone(),
            session,
            created,
            input: None,
            feeds: None,
        };
        let moving = channel
            .prepare_move(&pending.session, &binding, options.backend.as_ref())
            .await;
        if let Ok(Some(transfer)) = moving {
            pending.feeds = Some(
                pending
                    .prepare_feeds(self, admitted, &transfer.previous)
                    .await?,
            );
            // Once the old stages stop, cancellation of the caller must not
            // strand the transport between rooms. Own the handoff to its end.
            let kit = self.clone();
            let admitted = admitted.clone();
            return tokio::spawn(async move {
                pending
                    .handoff(&kit, &admitted, transfer, options.organization_id)
                    .await
            })
            .await?;
        }
        pending
            .bind(self, admitted, binding, options.backend, moving)
            .await
    }

    /// Detach a voice participant and release its transport connection.
    ///
    /// # Errors
    /// The transport cannot disconnect. A missing channel is already detached.
    pub(crate) async fn leave_voice(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        if self.inner.tasks.is_closing() {
            return Ok(());
        }
        let Some(registered) = self.inner.channel(session.routing_channel()) else {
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
        let Some(bound) = self.take_binding(session) else {
            return Ok(());
        };
        self.stop(&bound);
        if let Some(backend) = &bound.backend {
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
struct PendingJoin<S: ConversationStore> {
    channel: VoiceChannel<S>,
    session: Arc<VoiceSession>,
    created: Option<Arc<dyn VoiceBackend>>,
    input: Option<VoiceChannelSession>,
    feeds: Option<RoomFeeds>,
}

struct RoomFeeds {
    audio: Option<crate::recorder::SessionAudio>,
    video: Option<crate::recorder::RoomRecordingFeed>,
}

impl<S: ConversationStore> PendingJoin<S> {
    async fn handoff(
        mut self,
        kit: &RoomKit<S>,
        destination: &RoomKey,
        mut transfer: super::transfer::Transfer,
        scope: Option<String>,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let previous = kit
            .get_room(&transfer.previous.room_id, crate::GetRoomOptions::default())
            .await?;
        let backend = transfer.previous.backend.clone();
        transfer.commit(&self.channel).await?;
        let binding = self.current_binding(kit, destination, scope).await;
        match binding {
            Ok(binding) => {
                self.bind(kit, destination, binding, backend, Ok(Some(transfer)))
                    .await
            }
            Err(error) => {
                // The destination was detached while the old workers drained.
                // Reopen the old room only for this generation of the call.
                self.feeds = None;
                let original = RoomKey::from(&previous);
                let binding = self
                    .current_binding(kit, &original, previous.organization_id)
                    .await?;
                self.bind(kit, &original, binding, backend, Ok(Some(transfer)))
                    .await?;
                Err(error)
            }
        }
    }

    async fn current_binding(
        &self,
        kit: &RoomKit<S>,
        admitted: &RoomKey,
        scope: Option<String>,
    ) -> Result<ChannelBinding, ChannelError> {
        let room = kit
            .get_room(
                &admitted.id,
                crate::GetRoomOptions {
                    organization_id: scope.clone(),
                },
            )
            .await?;
        if !admitted.matches(&room) {
            return Err(RoomKitError::RoomNotFound(admitted.id.clone()).into());
        }
        kit.get_binding(
            &admitted.id,
            &self.channel.0.id,
            crate::GetBindingOptions {
                organization_id: scope,
            },
        )
        .await
        .map_err(Into::into)
    }

    async fn bind(
        mut self,
        kit: &RoomKit<S>,
        admitted: &RoomKey,
        binding: ChannelBinding,
        backend: Option<Arc<dyn VoiceBackend>>,
        moving: Result<Option<super::transfer::Transfer>, ChannelError>,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let transferred = matches!(moving, Ok(Some(_)));
        let bound = moving.and_then(|transfer| {
            self.channel.bind_using(
                Arc::clone(&self.session),
                &admitted.id,
                binding,
                backend,
                Some(&kit.downgrade()),
                transfer,
            )
        });
        let result = match bound {
            Ok(input) => {
                self.input = Some(input);
                self.listen_and_admit(kit, admitted, transferred).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            self.release();
            if let Some(backend) = self.created.take()
                && let Err(error) = backend.disconnect(&self.session).await
            {
                tracing::warn!(%error,"closing refused voice connection");
            }
            return Err(error);
        }
        self.created = None;
        self.input = None;
        Ok(Arc::clone(&self.session))
    }

    async fn listen_and_admit(
        &mut self,
        kit: &RoomKit<S>,
        admitted: &RoomKey,
        transferred: bool,
    ) -> Result<(), ChannelError> {
        if let Some(backend) = &self.created {
            backend.start_listening(&self.session).await?;
        }
        let input = self
            .input
            .as_ref()
            .ok_or("voice session closed before admission")?;
        if !transferred {
            crate::voice::admit(
                Arc::clone(&kit.inner),
                &admitted.id,
                &self.session.participant_id,
                &self.channel.0.id,
                None,
            )
            .await?;
        }
        let feeds = match self.feeds.take() {
            Some(feeds) => feeds,
            None => self.prepare_feeds(kit, admitted, &input.0).await?,
        };
        if let Some(audio) = feeds.audio {
            drop(input.0.room_audio.set(audio));
            let stopped = *input.0.stopped.borrow();
            if stopped && let Some(audio) = input.0.room_audio.get() {
                audio.close();
            }
        }
        if let Some(track) = input.0.video.get() {
            track.install_feed(feeds.video)?;
        }
        self.channel.activate(&input.0)
    }

    async fn prepare_feeds(
        &self,
        kit: &RoomKit<S>,
        admitted: &RoomKey,
        bound: &super::Bound,
    ) -> Result<RoomFeeds, ChannelError> {
        let audio = if self
            .channel
            .0
            .options
            .recording
            .as_ref()
            .is_none_or(|c| c.audio)
        {
            kit.inner
                .wiring()
                .recording_audio_on(&self.session, &self.channel.0.id, 16_000, Some(admitted))
                .await?
        } else {
            None
        };
        let video = match bound.video.get() {
            Some(track) => track.prepare_feed(kit, admitted).await?,
            None => None,
        };
        Ok(RoomFeeds { audio, video })
    }

    fn release(&mut self) {
        if let Some(input) = self.input.take() {
            self.channel.stop(&input.0);
        }
    }
}

impl<S: ConversationStore> Drop for PendingJoin<S> {
    fn drop(&mut self) {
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
