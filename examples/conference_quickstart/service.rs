//! An offline service that reports presence on command.
use futures_util::future::BoxFuture;
use roomkit::{
    ChannelError, ConferenceAccess, ConferenceBackend, ConferenceCapability, ConferenceGrants,
    ConferenceParticipant,
    conference::{BackendMintAccessOptions, EnsureRoomOptions, ParticipantCallback},
    model::{ParticipantId, RoomId},
};
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct Offline {
    joined: OnceLock<ParticipantCallback>,
    left: OnceLock<ParticipantCallback>,
}
impl Offline {
    pub(super) async fn arrive(
        &self,
        room: &RoomId,
        id: &ParticipantId,
    ) -> Result<(), ChannelError> {
        self.joined.get().ok_or("missing arrival callback")?(
            room.clone(),
            ConferenceParticipant::new(id.clone()),
        )
        .await
        .or_else(ignore_shutdown)
    }
    pub(super) async fn depart(
        &self,
        room: &RoomId,
        id: &ParticipantId,
    ) -> Result<(), ChannelError> {
        self.left.get().ok_or("missing departure callback")?(
            room.clone(),
            ConferenceParticipant::new(id.clone()),
        )
        .await
        .or_else(ignore_shutdown)
    }
}
// A final service callback may arrive after RoomKit has closed.
fn ignore_shutdown(error: ChannelError) -> Result<(), ChannelError> {
    if matches!(error.downcast_ref(), Some(roomkit::RoomKitError::KitClosed)) {
        return Ok(());
    }
    Err(error)
}

impl ConferenceBackend for Offline {
    fn name(&self) -> &'static str {
        "offline"
    }
    fn capabilities(&self) -> ConferenceCapability {
        ConferenceCapability::NONE
    }
    fn ensure_room<'a>(
        &'a self,
        _room: &'a RoomId,
        _options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_room<'a>(&'a self, _room: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn mint_access<'a>(
        &'a self,
        _room: &'a RoomId,
        _id: &'a ParticipantId,
        _grants: ConferenceGrants,
        _options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>> {
        Box::pin(async {
            Ok(ConferenceAccess::new(
                "wss://example.invalid".into(),
                "offline".into(),
            ))
        })
    }
    fn list_participants<'a>(
        &'a self,
        _room: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn on_participant_joined(&self, callback: ParticipantCallback) {
        self.joined.get_or_init(|| callback);
    }
    fn on_participant_left(&self, callback: ParticipantCallback) {
        self.left.get_or_init(|| callback);
    }
}
