//! RFC §12.10 service calls for conferences without a media consumer.
use crate::calls::{Called, Unreadable, field, finish, optional};
use crate::conference_backend::Service;
use crate::run::{Run, lock};
use roomkit::{
    Channel, ChannelError, ConferenceCapability, ConferenceChannel, ConferenceChannelOptions,
    ConferenceParticipant, RoomKitError,
    conference::MintAccessOptions,
    framework_aware,
    model::{ChannelId, ParticipantId, RoomId},
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct Fixture {
    channel: ConferenceChannel<crate::Store>,
    backend: Arc<Service>,
    room: RoomId,
}

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "conference.open" => Some(&[
            "channel_id",
            "room_id",
            "stt",
            "address_keys",
            "identity_address_keys",
            "identity_trusts_unasserted_metadata",
            "occupants",
            "capabilities",
            "e2ee",
            "bot_grants",
            "bot_identity",
            "default_grants",
            "close_room_on_detach",
        ]),
        "conference.join" | "conference.leave" => Some(&[
            "channel_id",
            "room_id",
            "participant_id",
            "metadata",
            "client_metadata",
            "display_name",
            "asserts_provenance",
        ]),
        "conference.mint" => Some(&[
            "channel_id",
            "room_id",
            "participant_id",
            "grants",
            "attributes",
        ]),
        "conference.ensure_bot" => Some(&["channel_id", "room_id"]),
        "conference.read" => Some(&["channel_id", "calls"]),
        _ => None,
    }
}

// The shared script defaults to a recognizer when stt is omitted. Only an
// explicit null and no other media settings open a transport-only conference.
pub(crate) fn supports(scenario: &Value) -> bool {
    let mut opened = false;
    for step in scenario["steps"].as_array().into_iter().flatten() {
        let Some(name) = step["call"]
            .as_str()
            .filter(|n| n.starts_with("conference."))
        else {
            continue;
        };
        let Some(keys) = arguments(name) else {
            return false;
        };
        if name == "conference.open" {
            if step.get("stt") != Some(&Value::Null) {
                return false;
            }
            opened = true;
        }
        if step.as_object().is_some_and(|s| {
            s.keys().any(|k| {
                !matches!(k.as_str(), "call" | "expect" | "organization_id")
                    && !keys.contains(&k.as_str())
            })
        }) {
            return false;
        }
    }
    opened
}

pub(crate) async fn call(run: &Run, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: ChannelId = field(spec, "channel_id")?;
    if name == "conference.open" {
        return open(run, spec, id).await;
    }
    let fixture = lock(&run.conferences)
        .get(&id)
        .cloned()
        .ok_or_else(|| format!("unknown conference {id}"))?;
    let room = optional(spec, "room_id")?.unwrap_or(fixture.room);
    let channel = fixture.channel;
    let service = fixture.backend;
    let result = match name {
        "conference.read" => {
            let names: Option<Vec<Value>> = optional(spec, "calls")?;
            let calls: Vec<Value> = lock(&service.calls)
                .iter()
                .filter(|c| {
                    names
                        .as_ref()
                        .is_none_or(|names| names.contains(&c["call"]))
                })
                .cloned()
                .collect();
            let info = channel.info();
            let bots: Vec<_> = info
                .get("rooms")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .filter(|(_, r)| r["bot_present"] == true)
                .map(|(room, _)| room)
                .collect();
            Ok(json!({"calls":calls,"info":info,"bots":bots}))
        }
        "conference.ensure_bot" => finish(run, name, channel.ensure_bot(&room).await, |bot| {
            json!(bot.id)
        }),
        "conference.mint" => {
            let options = MintAccessOptions {
                grants: optional(spec, "grants")?,
                attributes: optional(spec, "attributes")?,
                organization_id: optional(spec, "organization_id")?,
            };
            let issued = channel
                .mint_access(&room, &field(spec, "participant_id")?, options)
                .await;
            finish(
                run,
                name,
                issued.map_err(kit_error),
                |a| json!({"url":a.url,"token":a.token}),
            )
        }
        "conference.join" | "conference.leave" => {
            let participant = arrival(&service, &room, spec)?;
            let reported = service
                .report(&room, participant, name == "conference.join")
                .await;
            finish(run, name, reported.map_err(kit_error), |()| Value::Null)
        }
        _ => return Err(format!("unknown conference call {name}")),
    };
    Ok(result)
}

fn arrival(
    service: &Service,
    room: &RoomId,
    spec: &Value,
) -> Result<ConferenceParticipant, Unreadable> {
    use roomkit::model::Metadata;
    let mut p = ConferenceParticipant::new(field(spec, "participant_id")?);
    p.display_name = optional(spec, "display_name")?;
    if let Some(minted) = lock(&service.calls).iter().rev().find(|c| {
        c["call"] == "mint_access"
            && c["room_id"] == json!(room)
            && c["participant_id"] == json!(p.participant_id)
            && c["attributes"].is_object()
    }) {
        p.metadata = field(minted, "attributes")?;
    }
    p.metadata
        .extend(optional::<Metadata>(spec, "client_metadata")?.unwrap_or_default());
    let asserted = optional::<Metadata>(spec, "metadata")?.unwrap_or_default();
    p.metadata.extend(asserted.clone());
    if optional(spec, "asserts_provenance")?.unwrap_or(true) {
        p.asserted_metadata = Some(asserted);
    }
    Ok(p)
}

fn kit_error(error: ChannelError) -> RoomKitError {
    match error.downcast::<RoomKitError>() {
        Ok(e) => *e,
        Err(e) => RoomKitError::Value(e.to_string()),
    }
}

async fn open(run: &Run, spec: &Value, id: ChannelId) -> Result<Called, Unreadable> {
    let mut capabilities = ConferenceCapability::NONE;
    for capability in spec["capabilities"].as_array().into_iter().flatten() {
        if capability != "e2ee" {
            return Err(format!("unsupported conference capability {capability}"));
        }
        capabilities = capabilities | ConferenceCapability::E2EE;
    }
    let occupants = optional::<Vec<ParticipantId>>(spec, "occupants")?
        .unwrap_or_default()
        .into_iter()
        .map(ConferenceParticipant::new)
        .collect();
    let mut service = Service::with_capabilities(capabilities, occupants);
    service.address_keys = optional(spec, "address_keys")?.unwrap_or_default();
    let backend = Arc::new(service);
    let options = ConferenceChannelOptions {
        identity_address_keys: optional(spec, "identity_address_keys")?,
        identity_trusts_unasserted_metadata: optional(spec, "identity_trusts_unasserted_metadata")?
            .unwrap_or_default(),
        e2ee: optional(spec, "e2ee")?.unwrap_or(false),
        bot_grants: optional(spec, "bot_grants")?,
        default_grants: optional(spec, "default_grants")?,
        bot_identity: optional(spec, "bot_identity")?
            .unwrap_or_else(|| ConferenceChannelOptions::default().bot_identity),
        close_room_on_detach: optional(spec, "close_room_on_detach")?.unwrap_or(false),
        ..ConferenceChannelOptions::default()
    };
    let room = field(spec, "room_id")?;
    let result = async {
        let channel = ConferenceChannel::new(id.clone(), Arc::<Service>::clone(&backend), options)?;
        run.kit()
            .register_channel(framework_aware(channel.clone()))?;
        run.kit()
            .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
            .await?;
        lock(&run.conferences).insert(
            id,
            Fixture {
                channel,
                backend,
                room,
            },
        );
        Ok(())
    }
    .await;
    Ok(finish(run, "conference.open", result, |()| Value::Null))
}
