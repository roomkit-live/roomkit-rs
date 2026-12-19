//! One kit entry point. The options determine the type of the returned session.
use super::{VideoChannel, VideoSession};
use crate::{
    Channel, ChannelError, ConversationStore, RoomKit, RoomKitError,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    recorder::RecordingTrack,
    voice::{JoinOptions, VoiceSession},
};
use std::sync::Arc;

/// Session or connection parameters for standalone video.
#[derive(Debug, Default, Clone)]
pub struct VideoJoinOptions {
    /// An incoming connection. A refused join leaves it with the caller.
    pub session: Option<Arc<VideoSession>>,
    /// Identity for a connection initiated by the kit.
    pub participant_id: Option<ParticipantId>,
    /// Transport-specific settings.
    pub metadata: Option<Metadata>,
    /// Tenant checked before opening or binding a transport.
    pub organization_id: Option<String>,
}
mod sealed {
    pub trait Request {}
    pub trait Connection {}
}
impl sealed::Request for JoinOptions {}
impl sealed::Request for VideoJoinOptions {}
impl sealed::Connection for VoiceSession {}
impl sealed::Connection for VideoSession {}
impl<T: Session> sealed::Connection for Arc<T> {}

#[doc(hidden)]
pub trait JoinRequest: sealed::Request + Send {
    type Output: Session;
    fn enter<S: ConversationStore>(
        self,
        kit: &RoomKit<S>,
        room: &RoomId,
        channel: &ChannelId,
    ) -> impl Future<Output = Result<Arc<Self::Output>, ChannelError>> + Send;
}
#[doc(hidden)]
pub trait Session: sealed::Connection + Send + Sync {
    fn exit<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send;
}
impl JoinRequest for JoinOptions {
    type Output = VoiceSession;
    async fn enter<S: ConversationStore>(
        self,
        kit: &RoomKit<S>,
        room: &RoomId,
        channel: &ChannelId,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        kit.join_voice(room, channel, self).await
    }
}
impl Session for VoiceSession {
    async fn exit<S: ConversationStore>(&self, kit: &RoomKit<S>) -> Result<(), ChannelError> {
        kit.leave_voice(self).await
    }
}
impl<T: Session> Session for Arc<T> {
    async fn exit<S: ConversationStore>(&self, kit: &RoomKit<S>) -> Result<(), ChannelError> {
        self.as_ref().exit(kit).await
    }
}
impl<S: ConversationStore> RoomKit<S> {
    /// Join a registered channel using [`JoinOptions`] for voice or [`VideoJoinOptions`] for video.
    ///
    /// # Errors
    /// The kit is closing, admission failed or the transport refused the connection.
    pub async fn join<O: JoinRequest>(
        &self,
        room_id: &RoomId,
        channel_id: &ChannelId,
        options: O,
    ) -> Result<Arc<O::Output>, ChannelError> {
        options.enter(self, room_id, channel_id).await
    }
    /// Leave the room and release the voice or video transport.
    ///
    /// # Errors
    /// The transport failed to disconnect.
    pub async fn leave(&self, session: &impl Session) -> Result<(), ChannelError> {
        session.exit(self).await
    }
    fn video_channel(&self, id: &ChannelId) -> Result<VideoChannel, ChannelError> {
        let registered = self
            .inner
            .channel(id)
            .ok_or_else(|| RoomKitError::channel_not_registered(id.clone()))?;
        let channel: &dyn std::any::Any = registered.as_ref();
        channel
            .downcast_ref::<VideoChannel>()
            .cloned()
            .ok_or_else(|| "channel does not support video sessions".into())
    }
}

impl JoinRequest for VideoJoinOptions {
    type Output = VideoSession;
    async fn enter<S: ConversationStore>(
        self,
        kit: &RoomKit<S>,
        room: &RoomId,
        id: &ChannelId,
    ) -> Result<Arc<VideoSession>, ChannelError> {
        kit.inner.open()?;
        let scope = self.organization_id;
        let admitted = kit
            .get_room(
                room,
                crate::GetRoomOptions {
                    organization_id: scope.clone(),
                },
            )
            .await?;
        let channel = kit.video_channel(id)?;
        let binding = kit
            .get_binding(
                room,
                id,
                crate::GetBindingOptions {
                    organization_id: scope.clone(),
                },
            )
            .await?;
        let created = self.session.is_none();
        let session = if let Some(session) = self.session {
            session
        } else {
            let pid = match self.participant_id {
                Some(p) => p,
                None => ParticipantId::new(format!(
                    "participant-{:08x}",
                    uuid::Uuid::new_v4().as_fields().0
                ))?,
            };
            channel
                .backend()
                .connect(room, &pid, id, self.metadata)
                .await?
        };
        let mut pending = Admission {
            session: Arc::clone(&session),
            channel,
            created,
            bound: false,
        };
        let result = async {
            kit.inner.open()?;
            if created && (session.room_id != *room || session.channel_id != *id) {
                return Err("video backend connected to a different channel or room".into());
            }
            pending.channel.bind_session(&session, room, binding)?;
            pending.bound = true;
            pending.record(kit, &admitted, scope).await
        }
        .await;
        if let Err(error) = result {
            pending.release();
            if std::mem::take(&mut pending.created)
                && let Err(reason) = pending.channel.backend().disconnect(&session).await
            {
                tracing::warn!(%reason,"refused video connection failed to close");
            }
            return Err(error);
        }
        pending.created = false;
        pending.bound = false;
        Ok(session)
    }
}
struct Admission {
    session: Arc<VideoSession>,
    channel: VideoChannel,
    created: bool,
    bound: bool,
}
impl Admission {
    async fn record<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        admitted: &crate::model::Room,
        scope: Option<String>,
    ) -> Result<(), ChannelError> {
        let session = &self.session;
        crate::voice::admit(
            Arc::clone(&kit.inner),
            &admitted.id,
            &session.participant_id,
            &self.channel.channel_id(),
            scope.clone(),
        )
        .await?;
        self.channel
            .record_in_room(
                kit,
                session,
                &crate::recorder::RoomKey::from(admitted),
                scope.as_deref(),
            )
            .await
    }
    fn release(&mut self) {
        if std::mem::take(&mut self.bound) {
            self.channel.unbind_session(&self.session);
        }
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.release();
        if self.created
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let backend = Arc::clone(self.channel.backend());
            let session = Arc::clone(&self.session);
            runtime.spawn(async move {
                if let Err(error) = backend.disconnect(&session).await {
                    tracing::warn!(%error,"cancelled video join failed to disconnect");
                }
            });
        }
    }
}
impl Session for VideoSession {
    async fn exit<S: ConversationStore>(&self, kit: &RoomKit<S>) -> Result<(), ChannelError> {
        if kit.inner.tasks.is_closing() {
            return Ok(());
        }
        // A call track names its voice transport. Only the channel holding
        // this exact session may release it, even when IDs have been reused.
        for registered in kit.list_channels() {
            if registered.channel_type() == &crate::model::ChannelType::VIDEO
                && let Ok(channel) = kit.video_channel(registered.channel_id())
                && let Some(room) = channel.bound_room(self)
            {
                // A local hangup on a separate video channel may not produce
                // a voice disconnect callback. Keep the original call identity.
                let call = channel.backend().call_for_video(self);
                channel.disconnect_session(self, &room).await?;
                if let Some(call) = call
                    && let Ok(voice) = kit.voice_channel(call.routing_channel())
                {
                    voice.unbind_session(&call);
                }
                return Ok(());
            }
        }
        Ok(())
    }
}

impl VideoChannel {
    pub(crate) async fn record_in_room<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        session: &VideoSession,
        admitted: &crate::recorder::RoomKey,
        scope: Option<&str>,
    ) -> Result<(), ChannelError> {
        let feed = self.prepare_feed(kit, session, admitted, scope).await?;
        self.set_feed(session, feed)
    }

    pub(crate) async fn prepare_feed<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        session: &VideoSession,
        admitted: &crate::recorder::RoomKey,
        scope: Option<&str>,
    ) -> Result<Option<crate::recorder::RoomRecordingFeed>, ChannelError> {
        let feed = if self.records_video() {
            let track = RecordingTrack {
                id: format!("video:{}", session.id),
                kind: "video".into(),
                channel_id: self.channel_id().to_string(),
                participant_id: Some(session.participant_id.to_string()),
                ..Default::default()
            };
            if let Some(tracks) = kit.inner.wiring().kit.recording_room(&admitted.id)? {
                if tracks.key != *admitted {
                    return Err(RoomKitError::RoomNotFound(admitted.id.clone()).into());
                }
                tracks.add(scope, track).await?
            } else {
                None
            }
        } else {
            None
        };
        Ok(feed)
    }
}
