//! The external conference service controls admission and reports presence.
use super::{ConferenceAccess, ConferenceCapability, ConferenceGrants, ConferenceParticipant};
use crate::{
    ChannelError,
    model::{Metadata, ParticipantId, RoomId},
};
use futures_util::future::BoxFuture;
use std::{collections::BTreeMap, sync::Arc};

/// One arrival or departure. The first argument identifies the conference room.
pub type ParticipantCallback = Arc<
    dyn Fn(RoomId, ConferenceParticipant) -> BoxFuture<'static, Result<(), ChannelError>>
        + Send
        + Sync,
>;

/// Settings for provisioning a conference (RFC §12.10.3).
#[derive(Clone, Debug, Default)]
pub struct EnsureRoomOptions {
    /// Optional metadata for the service.
    pub metadata: Option<Metadata>,
    /// Require end-to-end encryption.
    pub e2ee: bool,
}

/// Information the service may include in one credential (RFC §12.10.3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackendMintAccessOptions {
    /// Display name on the room's roster.
    pub display_name: Option<String>,
    /// Only the attributes the integrator supplied for this call.
    pub attributes: Option<BTreeMap<String, String>>,
}

/// Control plane of an external conference service (RFC §12.10.3).
///
/// Clients connect directly to the service. Implementations notify the registered
/// callbacks for each observed arrival and departure, including on other devices.
pub trait ConferenceBackend: Send + Sync + 'static {
    /// Identifier used in conference information and event sources.
    fn name(&self) -> &str;
    /// Features supported by this deployment.
    fn capabilities(&self) -> ConferenceCapability;
    /// Vendor-specific caller address keys, most specific first.
    fn address_keys(&self) -> &[String] {
        &[]
    }
    /// Ensure that a room exists with the requested security settings.
    fn ensure_room<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>>;
    /// Close the remote room when the integrator requested it.
    fn close_room<'a>(&'a self, room_id: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>>;
    /// Issue a credential for an admitted participant.
    fn mint_access<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
        grants: ConferenceGrants,
        options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>>;
    /// List the people currently connected to the remote room.
    fn list_participants<'a>(
        &'a self,
        room_id: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>>;
    /// Register a listener for arrivals.
    fn on_participant_joined(&self, callback: ParticipantCallback);
    /// Register a listener for departures.
    fn on_participant_left(&self, callback: ParticipantCallback);
    /// Release any resources owned by this service.
    fn close(&self) -> BoxFuture<'_, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
}
