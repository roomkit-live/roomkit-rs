//! A caller number identifies a human, not the destination they dialed or
//! the opaque participant ID the conference service assigned.
use super::{ConferenceChannel, ConferenceParticipant};
use crate::{
    ConversationStore, RoomKit, RoomKitError,
    events::FrameworkEvent,
    model::{
        ChannelType, EventType, IdentificationStatus, IdentityResult, InboundMessage, Metadata,
        Participant, RoomId, SystemContent,
    },
};
use serde_json::json;
use tokio::sync::watch;

const KEYS: &[&str] = &[
    "phone_number",
    "phoneNumber",
    "caller_id",
    "callerId",
    "from_number",
];

impl<S: ConversationStore> ConferenceChannel<S> {
    fn address<'p>(&self, participant: &'p ConferenceParticipant) -> Option<&'p str> {
        let first = |bag: &'p Metadata| {
            let read = |key: &str| {
                bag.get(key)?
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            };
            if let Some(keys) = &self.0.options.identity_address_keys {
                return keys.iter().find_map(|key| read(key));
            }
            self.0
                .backend
                .address_keys()
                .iter()
                .map(String::as_str)
                .chain(KEYS.iter().copied())
                .find_map(read)
        };
        participant
            .asserted_metadata
            .as_ref()
            .and_then(first)
            .or_else(|| {
                if self.0.options.identity_trusts_unasserted_metadata {
                    first(&participant.metadata)
                } else {
                    None
                }
            })
    }

    fn arrival_message(
        &self,
        room: &RoomId,
        p: &ConferenceParticipant,
        address: &str,
    ) -> InboundMessage {
        let id = &p.participant_id;
        let mut msg = InboundMessage::new(
            self.0.id.clone(),
            address,
            SystemContent {
                body: format!("Participant {id} joined the conference"),
                code: Some("conference_participant_joined".into()),
                data: Metadata::from_iter([
                    ("room_id".into(), json!(room)),
                    ("participant_id".into(), json!(id)),
                ]),
            },
        );
        msg.event_type = EventType::ParticipantJoined;
        msg.external_id = Some(id.to_string());
        let asserted = p.asserted_metadata.clone().unwrap_or_default();
        let mut claimed = p.metadata.clone();
        claimed.retain(|k, _| !asserted.contains_key(k));
        msg.metadata = if self.0.options.identity_trusts_unasserted_metadata {
            p.metadata.clone()
        } else {
            asserted
        };
        if !claimed.is_empty() {
            msg.metadata
                .insert("conference_unasserted".into(), json!(claimed));
        }
        msg
    }

    pub(super) async fn identify(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
        p: &ConferenceParticipant,
    ) -> Result<Option<IdentityResult>, RoomKitError> {
        if !kit.identity_enabled_for(&ChannelType::CONFERENCE) {
            return Ok(None);
        }
        let (Some(resolver), Some(address)) = (kit.identity_resolver(), self.address(p)) else {
            return Ok(None);
        };
        let context = self
            .in_room(kit, room, lifetime, async {
                if kit
                    .store()
                    .get_participant(room, &p.participant_id)
                    .await?
                    .is_some()
                {
                    return Ok(None);
                }
                kit.check_conference_resources()?;
                let recent = kit.inner.config().recent_events().read_by_the_caller();
                Ok(crate::driver::load_context(kit.store(), room, recent).await?)
            })
            .await?
            .flatten();
        let Some(context) = context else {
            return Ok(None);
        };
        if lifetime.has_changed().is_err() {
            return Ok(None);
        }
        // A resolver can itself call the kit. Never hold the room or backend
        // lock during this lookup. The roster checks the binding again.
        let msg = self.arrival_message(room, p, address);
        let timeout = kit.identity_timeout();
        let lookup = crate::unwind::unwinding(async { resolver.resolve(&msg, &context).await });
        match tokio::time::timeout(timeout, lookup).await {
            Ok(Ok(Ok(identity))) => Ok(Some(identity)),
            Ok(Err(_) | Ok(Err(_))) => {
                tracing::warn!("conference identity lookup failed");
                Ok(None)
            }
            Err(_) => {
                let event = FrameworkEvent {
                    r#type: "identity_timeout".into(),
                    room_id: Some(room.clone()),
                    channel_id: Some(self.0.id.clone()),
                    event_id: None,
                    timestamp: kit.inner.environment().now(),
                    data: Metadata::from_iter([("timeout".into(), json!(timeout.as_secs_f64()))]),
                };
                if let Some(handled) = kit.inner.events.emit(&kit.inner.tasks, event) {
                    handled.wait().await;
                }
                Ok(None)
            }
        }
    }
}

pub(super) fn apply(member: &mut Participant, identity: IdentityResult) {
    match identity.status {
        IdentificationStatus::Identified => {
            if let Some(person) = identity.identity {
                member.identification = IdentificationStatus::Identified;
                member.identity_id = Some(person.id);
                if let Some(name) = person.display_name.filter(|s| !s.is_empty()) {
                    member.display_name = Some(name);
                }
            }
        }
        IdentificationStatus::Ambiguous | IdentificationStatus::Pending => {
            member.identification = IdentificationStatus::Pending;
            if !identity.candidates.is_empty() {
                member.candidates = Some(identity.candidates.into_iter().map(|i| i.id).collect());
            }
        }
        IdentificationStatus::Unknown
        | IdentificationStatus::ChallengeSent
        | IdentificationStatus::Rejected
        | _ => {}
    }
}
