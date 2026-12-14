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
            "occupants",
            "capabilities",
            "e2ee",
            "bot_grants",
            "bot_identity",
            "default_grants",
            "close_room_on_detach",
        ]),
        "conference.join" | "conference.leave" => {
            Some(&["channel_id", "room_id", "participant_id"])
        }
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
            let participant = ConferenceParticipant::new(field(spec, "participant_id")?);
            let reported = service
                .report(&room, participant, name == "conference.join")
                .await;
            finish(run, name, reported.map_err(kit_error), |()| Value::Null)
        }
        _ => return Err(format!("unknown conference call {name}")),
    };
    Ok(result)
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
    let backend = Arc::new(Service::with_capabilities(capabilities, occupants));
    let options = ConferenceChannelOptions {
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
