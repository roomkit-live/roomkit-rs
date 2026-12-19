//! Drive an external service through the public conference callbacks.
pub(crate) mod record;
mod reports;
use crate::calls::{Called, Unreadable, field, finish, optional};
use crate::conference_backend::Service;
use crate::run::{Run, lock};
use crate::voice_recording::{RealtimeStages, recognizer::Scripted, synthesis::Tts};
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
    model: Arc<std::sync::Mutex<Option<Arc<crate::realtime_session::meeting::Model>>>>,
    channel: ConferenceChannel<crate::Store>,
    backend: Arc<Service>,
    room: RoomId,
    recognizer: Option<Arc<Scripted>>,
    stages: Arc<RealtimeStages>,
    tts: Option<Arc<Tts>>,
    recorder: Option<Arc<record::Recorder>>,
}

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "conference.open" => Some(&[
            "channel_id",
            "room_id",
            "vision",
            "stt",
            "tts",
            "interruption",
            "bot_joined_at",
            "tools",
            "realtime",
            "system_prompt",
            "tool_policy",
            "tool_timeouts",
            "tool_timeout_seconds",
            "mcp_servers",
            "max_queued_frames",
            "vad",
            "agc",
            "denoiser",
            "close_providers",
            "speak_text_events",
            "address_keys",
            "identity_address_keys",
            "identity_trusts_unasserted_metadata",
            "occupants",
            "recording",
            "recorder",
            "faults",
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
        "conference.fault" => Some(&[
            "channel_id",
            "method",
            "gate",
            "fail",
            "ignores_cancel",
            "after",
        ]),
        "conference.read" => Some(&["channel_id", "calls", "stage_calls"]),
        "conference.publish" => Some(&["channel_id", "participant_id", "kind", "track_id"]),
        "conference.echo" => Some(&["channel_id", "room_id", "track_id"]),
        "conference.unpublish" | "conference.mute" | "conference.unmute" => {
            Some(&["channel_id", "track_id"])
        }
        "conference.frame" => Some(&["channel_id", "track_id"]),
        "conference.feed" => Some(&[
            "channel_id",
            "track_id",
            "frames",
            "repeat",
            "pause_ms",
            "sample_rate",
            "channels",
        ]),
        "conference.settle" => Some(&["channel_id", "track_ids", "mix"]),
        "conference.tool_call" => Some(&["channel_id", "call_id", "name", "arguments"]),
        "conference.cancel" => Some(&["channel_id", "call_ids"]),
        "conference.active_speaker" => Some(&["channel_id", "participant_id"]),
        "conference.connection_quality" => Some(&["channel_id", "participant_id", "quality"]),
        "conference.ensure_bot" | "conference.bot_lost" | "conference.close" => {
            Some(&["channel_id", "room_id"])
        }
        "conference.plug" | "conference.unplug" => {
            Some(&["channel_id", "kind", "recorder", "realtime"])
        }
        "conference.set_bot_grants" => Some(&["channel_id", "grants"]),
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
            opened = true;
        }
        if matches!(name, "conference.plug" | "conference.unplug")
            && !matches!(
                step["kind"].as_str(),
                Some("stt" | "tts" | "recording" | "realtime" | "vision")
            )
        {
            return false;
        }
        if step.as_object().is_some_and(|s| {
            s.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "call" | "expect" | "organization_id" | "as" | "background"
                ) && !keys.contains(&k.as_str())
            })
        }) {
            return false;
        }
    }
    opened
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: ChannelId = field(spec, "channel_id")?;
    if name == "conference.open" {
        return open(run, spec, id).await;
    }
    let fixture = lock(&run.conferences)
        .get(&id)
        .cloned()
        .ok_or_else(|| format!("unknown conference {id}"))?;
    let room = optional(spec, "room_id")?.unwrap_or_else(|| fixture.room.clone());
    let channel = &fixture.channel;
    let service = &fixture.backend;
    let result = match name {
        "conference.tool_call" | "conference.cancel" => {
            return model_call(&fixture, name, spec).await;
        }
        "conference.fault" => {
            lock(&service.faults)
                .push(serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?);
            Ok(Value::Null)
        }
        "conference.read" => Ok(read(&fixture, spec)?),
        "conference.ensure_bot" => finish(
            run,
            name,
            match channel.ensure_bot(&room).await {
                Err(e) if !e.is::<RoomKitError>() => {
                    return Ok(Err(crate::errors::named("backend_failed")));
                }
                r => r.map_err(kit_error),
            },
            |bot| json!({"id":bot.id,"room_id":bot.room_id,"identity":bot.identity}),
        ),
        "conference.close" => finish(run, name, channel.close().await, |()| Value::Null),
        "conference.set_bot_grants" => {
            channel.set_bot_grants(field(spec, "grants")?).await;
            Ok(Value::Null)
        }
        "conference.plug" | "conference.unplug" => {
            return reports::change(run, &fixture, name, spec).await;
        }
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
            let participant = arrival(service, &room, spec)?;
            let reported = service
                .report(&room, participant, name == "conference.join")
                .await;
            finish(run, name, reported.map_err(kit_error), |()| Value::Null)
        }
        _ => return reports::notify(run, &fixture, name, spec).await,
    };
    Ok(result)
}

fn read(fixture: &Fixture, spec: &Value) -> Result<Value, Unreadable> {
    let service = &fixture.backend;
    let channel = &fixture.channel;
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
    let bots: Vec<_> = lock(&service.bots)
        .iter()
        .map(|(b, g)| json!({"session":b.id,"room_id":b.room_id,"grants":g}))
        .collect();
    let stages = fixture.stages.read(
        &spec
            .get("stage_calls")
            .map_or_else(|| json!({}), |calls| json!({"calls":calls})),
    )?;
    let streams = fixture
        .recognizer
        .as_ref()
        .map(|s| lock(&s.streams).clone())
        .unwrap_or_default();
    let mut closed = Vec::new();
    if fixture
        .recognizer
        .as_ref()
        .is_some_and(|s| s.closed.load(std::sync::atomic::Ordering::Acquire))
    {
        closed.push("stt");
    }
    let utterances: Vec<_> = lock(&service.utterances)
        .iter()
        .map(|(id, done)| json!({"session":id,"complete":done}))
        .collect();
    let contexts = fixture
        .tts
        .as_ref()
        .map(|t| lock(&t.contexts).clone())
        .unwrap_or_default();
    let dropped: std::collections::BTreeMap<_, _> = channel
        .active_lanes()
        .into_iter()
        .map(|(id, lane)| (id, lane.dropped_frames()))
        .collect();
    let spoken = fixture
        .tts
        .as_ref()
        .map(|t| lock(&t.calls).clone())
        .unwrap_or_default();
    let (model, handlers) = lock(&fixture.model)
        .as_ref()
        .map_or_else(|| (Value::Null, json!([])), |m| m.read());
    Ok(
        json!({"model":model,"handlers":handlers,"calls":calls,"info":info,"bots":bots,"stages":stages,"stt_streams":streams,"synthesized":spoken,"utterances":utterances,"tts_contexts":contexts,"lane_dropped":dropped,"closed":closed}),
    )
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

fn service(run: &Arc<Run>, spec: &Value) -> Result<Service, Unreadable> {
    let mut capabilities = ConferenceCapability::NONE;
    for capability in spec["capabilities"].as_array().into_iter().flatten() {
        capabilities = capabilities
            | match capability.as_str() {
                Some("e2ee") => ConferenceCapability::E2EE,
                Some("bot_grant_update") => ConferenceCapability::BOT_GRANT_UPDATE,
                Some("active_speaker") => ConferenceCapability::ACTIVE_SPEAKER,
                _ => return Err(format!("unsupported conference capability {capability}")),
            };
    }
    let occupants = optional::<Vec<ParticipantId>>(spec, "occupants")?
        .unwrap_or_default()
        .into_iter()
        .map(ConferenceParticipant::new)
        .collect();
    let mut service = Service::with_capabilities(capabilities, occupants);
    service.address_keys = optional(spec, "address_keys")?.unwrap_or_default();
    if let Some(date) = spec["bot_joined_at"].as_str() {
        service.joined_at = Some(format!("{date}Z").parse().map_err(|_| "invalid bot date")?);
    }
    *lock(&service.faults) = optional(spec, "faults")?.unwrap_or_default();
    let weak = Arc::downgrade(run);
    service.hold = Some(Arc::new(move |gate| {
        let run = weak.upgrade().unwrap();
        Box::pin(async move {
            run.gates.hold(&gate).await;
        })
    }));
    Ok(service)
}
fn sensors(
    run: &Arc<Run>,
    spec: &Value,
    stages: &RealtimeStages,
) -> Result<Option<roomkit::voice::pipeline::AudioPipelineConfig>, Unreadable> {
    Ok(
        if ["vad", "agc", "denoiser"]
            .iter()
            .any(|k| spec.get(*k).is_some())
        {
            let mut sensors = spec.clone();
            if sensors.get("vad").is_none() {
                sensors["vad"] = json!([]);
            }
            if sensors["vad"].is_null() {
                sensors.as_object_mut().unwrap().shift_remove("vad");
            }
            Some(stages.build(run, &sensors).map_err(|e| e.to_string())?)
        } else {
            None
        },
    )
}

async fn open(run: &Arc<Run>, spec: &Value, id: ChannelId) -> Result<Called, Unreadable> {
    if let Some(servers) = spec.get("mcp_servers") {
        run.mcp
            .connect(&json!([{"id":id,"mcp_servers":servers}]), &run.fixtures)
            .await?;
    }
    let service = service(run, spec)?;
    let backend = Arc::new(service);
    let model = spec
        .get("tools")
        .map(|_| crate::realtime_session::meeting::Model::new(run, spec))
        .transpose()?;
    let recognizer = match spec.get("stt") {
        None if model.is_some() => None,
        Some(Value::Null) => None,
        s => Some(Scripted::from_spec(run, s.unwrap_or(&json!({}))).map_err(|e| e.to_string())?),
    };
    let tts = spec
        .get("tts")
        .map(|v| Tts::from_spec(run, Some(v)).map(Arc::new))
        .transpose()
        .map_err(|e| e.to_string())?;
    let stages = Arc::new(RealtimeStages::default());
    let pipeline = sensors(run, spec, &stages)?;
    let recording = spec.get("recording").map(record::config).transpose()?;
    let recorder = if spec["recorder"].is_string()
        || (recording.is_some() && spec.get("recorder").is_none())
    {
        Some(record::Recorder::new(run, &spec["recording"]))
    } else {
        None
    };
    let options = ConferenceChannelOptions {
        vision: optional(spec, "vision")?.map(
            |descriptions| -> Arc<dyn roomkit::video::VisionProvider> {
                Arc::new(roomkit_ai::vision::MockVisionProvider::new(
                    roomkit_ai::vision::MockVisionProviderOptions {
                        descriptions: Some(descriptions),
                        ..Default::default()
                    },
                ))
            },
        ),
        realtime: model.as_ref().map(|m| m.config()),
        recording,
        recorder: recorder
            .clone()
            .map(|r| -> Arc<dyn roomkit::recorder::MediaRecorder> { r }),
        pipeline,
        interruption: spec.get("interruption").map(reports::policy).transpose()?,
        stt: recognizer
            .clone()
            .map(|s| -> Arc<dyn roomkit::voice::SttProvider> { s }),
        tts: tts
            .clone()
            .map(|s| -> Arc<dyn roomkit::voice::TtsProvider> { s }),
        max_queued_frames: optional(spec, "max_queued_frames")?.unwrap_or(100),
        close_providers: optional(spec, "close_providers")?.unwrap_or(true),
        speak_text_events: optional::<Option<bool>>(spec, "speak_text_events")?
            .unwrap_or(Some(true))
            .unwrap_or(false),
        identity_address_keys: optional(spec, "identity_address_keys")?,
        identity_trusts_unasserted_metadata: optional(spec, "identity_trusts_unasserted_metadata")?
            .unwrap_or_default(),
        e2ee: optional(spec, "e2ee")?.unwrap_or(false),
        bot_grants: optional(spec, "bot_grants")?,
        default_grants: optional(spec, "default_grants")?,
        bot_identity: optional(spec, "bot_identity")?
            .unwrap_or_else(|| ConferenceChannelOptions::default().bot_identity),
        close_room_on_detach: optional(spec, "close_room_on_detach")?.unwrap_or(false),
        ..Default::default()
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
                model: Arc::new(std::sync::Mutex::new(model)),
                channel,
                backend,
                room,
                recognizer,
                stages,
                tts,
                recorder,
            },
        );
        Ok(())
    }
    .await;
    Ok(finish(run, "conference.open", result, |()| Value::Null))
}
impl crate::ai_hooks::Scripted for roomkit::ConferenceTranscription {
    const MEMBER: &'static str = "conference";
    fn record(&self) -> Value {
        json!({"room_id":self.room_id,"track_id":self.track_id,"participant_id":self.participant_id,"text":self.text})
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        if let Some(text) = patch.get("text") {
            self.text = serde_json::from_value(text.clone()).map_err(|e| e.to_string())?;
        }
        Ok(self)
    }
}
pub(crate) async fn drain(run: &Run) {
    let fixtures: Vec<_> = lock(&run.conferences).values().cloned().collect();
    for f in fixtures {
        // Once the test releases a connection, let the first mixed window
        // publish the session before draining its queued provider callbacks.
        if !run.gates.has_waiters() && lock(&f.model).as_ref().and_then(|m| m.last()).is_some() {
            roomkit::testing::drain_conference_mix(&f.channel).await;
        }
        roomkit::testing::drain_conference_model(&f.channel, &f.room).await;
    }
}
pub(crate) async fn realtime(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Option<Result<Called, Unreadable>> {
    let id: ChannelId = field(spec, "channel_id").ok()?;
    let fixture = lock(&run.conferences).get(&id).cloned()?;
    Some(model_call(&fixture, name, spec).await)
}

async fn model_call(f: &Fixture, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    if name == "realtime.wait_idle" {
        let options = roomkit::voice::WaitIdleOptions {
            timeout: std::time::Duration::from_millis(field(spec, "timeout_ms")?),
            ..Default::default()
        };
        return Ok(Ok(json!(
            f.channel
                .wait_idle(&field(spec, "room_id")?, &options)
                .await
                .is_ok()
        )));
    }
    let model = lock(&f.model).clone().ok_or("conference has no model")?;
    let session = f
        .channel
        .get_room_sessions(&f.room)
        .pop()
        .or_else(|| model.last())
        .ok_or("conference has no session")?;
    let value = model.call(name, &session, spec).await?;
    if name == "conference.cancel" && !model.pending_tools() {
        // Cancellation starts a report on a separate task. Settle that report
        // before the fixture starts another call, without awaiting a wire result
        // for the abandoned call or blocking a concurrent tool.
        roomkit::testing::drain_conference_model(&f.channel, &f.room).await;
    }
    Ok(Ok(value))
}
