//! Authorize an access request both before issuing it and before handing it out.
use super::{
    BackendMintAccessOptions, ConferenceAccess, ConferenceChannel, ConferenceGrants, metadata,
};
use crate::{
    ChannelError, ConversationStore, GetRoomOptions, RoomKit, RoomKitError,
    model::{Participant, ParticipantId, ParticipantStatus, RoomId},
};
use std::collections::BTreeMap;

/// Options for one human participant's conference credential.
#[derive(Clone, Debug, Default)]
pub struct MintAccessOptions {
    /// Override the channel's human grants.
    pub grants: Option<ConferenceGrants>,
    /// Explicit application attributes to forward to the backend.
    pub attributes: Option<BTreeMap<String, String>>,
    /// Restrict this request to a room belonging to this organization.
    pub organization_id: Option<String>,
}

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Request a credential for a participant already admitted to this room.
    ///
    /// # Errors
    /// Invalid attributes, out-of-scope rooms, unknown or blocked participants,
    /// detachment, and backend failures prevent delivery of the credential.
    pub async fn mint_access(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
        options: MintAccessOptions,
    ) -> Result<ConferenceAccess, ChannelError> {
        let attributes = options.attributes.filter(|a| !a.is_empty());
        if let Some(attrs) = &attributes {
            metadata::validate(attrs)?;
        }
        let kit = self.kit()?;
        if options.organization_id.is_some() {
            let _read = kit
                .inner
                .tasks
                .resource_leases
                .take(|| format!("conference organization in room {room_id}"))
                .ok_or(RoomKitError::KitClosed)?;
            kit.get_room(
                room_id,
                GetRoomOptions {
                    organization_id: options.organization_id,
                },
            )
            .await?;
            kit.check_conference_resources()?;
        }
        let mut lifetime = self.attachment(room_id)?;
        if participant_id.as_str() == self.0.options.bot_identity {
            return Err(
                RoomKitError::Value("the conference bot identity is reserved".into()).into(),
            );
        }
        let participant = self
            .in_room(
                &kit,
                room_id,
                &lifetime,
                admitted(&kit, room_id, participant_id),
            )
            .await?
            .ok_or_else(|| RoomKitError::RoomNotAttached(room_id.clone()))?;
        let grants = options
            .grants
            .or(self.0.options.default_grants)
            .unwrap_or_default();
        let request = BackendMintAccessOptions {
            display_name: participant.display_name,
            attributes,
        };
        let access = {
            let _lease = self.0.operations.read().await;
            let (unit, _request) = self.activity(room_id, &lifetime)?;
            let mint = crate::tasks::Marks::current().with(unit).scoped(async {
                self.0
                    .backend
                    .mint_access(room_id, participant_id, grants, request)
                    .await
            });
            tokio::select! {
                biased;
                _ = lifetime.changed() => {
                    tracing::warn!("conference access cancelled, check for a credential at the backend");
                    return Err(RoomKitError::RoomNotAttached(room_id.clone()).into());
                }
                result = mint => result?,
            }
        };
        // A ban may have landed while the backend was issuing the credential.
        // Keep the remote operation outside the lock that serializes bans.
        let check = self
            .in_room(
                &kit,
                room_id,
                &lifetime,
                admitted(&kit, room_id, participant_id),
            )
            .await;
        if let Err(error) = hand_over(
            check,
            room_id,
            participant_id,
            lifetime.has_changed().is_ok(),
        ) {
            tracing::warn!(
                "conference access withheld, a credential may need revocation at the backend"
            );
            return Err(error.into());
        }
        kit.inner.open()?;
        if self.state().media.needed() {
            let channel = self.clone();
            let room = room_id.clone();
            self.background(async move {
                channel.try_join(&room, &lifetime).await;
            });
        }
        Ok(access)
    }
}

async fn admitted<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
    id: &ParticipantId,
) -> Result<Participant, RoomKitError> {
    let participant = kit
        .store()
        .get_participant(room, id)
        .await?
        .ok_or_else(|| RoomKitError::ParticipantNotFound {
            room_id: room.clone(),
            participant_id: id.clone(),
            channel_id: None,
            reached_elsewhere: false,
        })?;
    if !matches!(
        participant.status,
        ParticipantStatus::Active | ParticipantStatus::Inactive | ParticipantStatus::Left
    ) {
        return Err(RoomKitError::ParticipantNotAdmitted(id.clone()));
    }
    Ok(participant)
}

fn hand_over(
    check: Result<Option<Participant>, RoomKitError>,
    room: &RoomId,
    id: &ParticipantId,
    attached: bool,
) -> Result<(), RoomKitError> {
    match check {
        _ if !attached => Err(RoomKitError::RoomNotAttached(room.clone())),
        Ok(None) => Err(RoomKitError::RoomNotAttached(room.clone())),
        Ok(Some(_)) => Ok(()),
        Err(RoomKitError::ParticipantNotFound { .. }) => {
            Err(RoomKitError::ParticipantNotAdmitted(id.clone()))
        }
        Err(error) => Err(error),
    }
}
