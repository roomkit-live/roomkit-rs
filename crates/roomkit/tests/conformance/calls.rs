//! The kit's calls a scenario names, made on the tokio runtime: each takes
//! the RFC's name and arguments (roomkit-specs `conformance/README.md`,
//! "Calls"), its result is written in the RFC's serialized form, and an
//! error is named by its RFC meaning ("Errors"), after the table of
//! `docs/rfc-gaps.md` G-085.

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use roomkit::model::{
    Access, AgentResponsePolicy, ChannelCategory, ChannelId, ChannelType, DeliveryStatus,
    EventContent, EventDirection, EventId, EventSource, EventType, InboundMessage, Metadata,
    Observation, Participant, ParticipantId, RoomEvent, RoomId, RoomTimers, Visibility,
};
use roomkit::orchestration::StatusEntry;
use roomkit::providers::sms::WebhookMeta;
use roomkit::{
    AddRoomHookOptions, AttachChannelOptions, CommitEventOptions, ConversationStore,
    CreateRoomOptions, DeleteEventOptions, DeliverOptions, DetachChannelOptions, HookOptions,
    HookTrigger, HostChannel, InboundResult, MuteOptions, MuteOutputOptions, PostOptions,
    ProcessDeliveryStatusOptions, ProcessInboundOptions, ProcessWebhookOptions,
    RegenerateResponseOptions, RegenerateTargetOptions, RemoveRoomHookOptions, RoomKitError,
    SendEventOptions, SendGreetingOptions, SetAccessOptions, SetAgentResponsePolicyOptions,
    SetRoomTimersOptions, SetVisibilityOptions, UnmuteOptions, UnmuteOutputOptions,
    UpdateBindingMetadataOptions, UpdateEventOptions,
};
use roomkit_ai::{
    AiGenerationEvent, AiResponseEvent, PlanUpdatedEvent, ThinkingEvent, ToolRoundEvent,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::agents;
use crate::ai_hooks::turn_hook_handler;
use crate::errors::{
    composite_depth_input_error, error_of, media_url_input_error, named, visibility_input_error,
};
use crate::run::Run;
use crate::scripted::{ScriptedChannel, hook_handler, session_hook_handler, status_hook_handler};
use crate::task_calls::payload_hook_handler;
use crate::templates::{complete_event, complete_participant, system_source};

/// Why a call could not even be made: a scenario the runner cannot read.
pub(crate) type Unreadable = String;

/// What a call came to: its result in the serialized form, or its error
/// named, `{"name": ..., "reason": ...}`.
pub(crate) type Called = Result<Value, Value>;

pub(crate) fn field<T: DeserializeOwned>(spec: &Value, key: &str) -> Result<T, Unreadable> {
    serde_json::from_value(spec.get(key).cloned().unwrap_or(Value::Null))
        .map_err(|error| format!("{key}: {error}"))
}

pub(crate) fn optional<T: DeserializeOwned>(
    spec: &Value,
    key: &str,
) -> Result<Option<T>, Unreadable> {
    match spec.get(key) {
        None => Ok(None),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|error| format!("{key}: {error}")),
    }
}

fn room_id(spec: &Value) -> Result<RoomId, Unreadable> {
    field(spec, "room_id")
}

fn channel_id(spec: &Value) -> Result<ChannelId, Unreadable> {
    field(spec, "channel_id")
}

fn organization_id(spec: &Value) -> Option<String> {
    spec.get("organization_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

pub(crate) fn dump<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap_or(Value::Null)
}

/// An inbound result in the serialized form (RFC §10.1 `InboundResult`).
pub(crate) fn inbound_result(result: &InboundResult) -> Value {
    json!({
        "event": result.event.as_ref().map(dump),
        "blocked": result.blocked,
        "delivery_outcome":result.delivery_outcome,
        "duplicate": result.duplicate,
        "reason": result.reason,
        "error": result.error.as_ref().map(|record| record.message.clone()),
        "response_metadata": result.response_metadata,
        "response_events": dump(&result.response_events),
        "unavailable_targets": result.unavailable_targets.as_ref().map_or_else(|| json!([]), dump),
        "delivery_results": dump(&result.delivery_results),
        "cancellation_reason": result.cancellation_reason,
    })
}

/// Turns a kit call's outcome into what the suite reads of it.
pub(crate) fn finish<T>(
    run: &Run,
    call: &str,
    outcome: Result<T, RoomKitError>,
    dumped: impl FnOnce(&T) -> Value,
) -> Called {
    match outcome {
        Ok(value) => Ok(dumped(&value)),
        Err(error) => Err(error_of(&error).unwrap_or_else(|| {
            run.problem(format!(
                "{call} failed with an error the suite has no name for: {error:?}"
            ));
            named("<unmapped>")
        })),
    }
}

/// Makes the call `spec` names, its references already resolved; a call
/// that takes no kit is refused one (README, "Calls").
pub(crate) async fn checked_call(
    run: &std::sync::Arc<Run>,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    if spec.get("kit").is_some() {
        run.kit_of(spec)?;
    }
    if let Some(error) = visibility_input_error(spec)
        .or_else(|| media_url_input_error(spec))
        .or_else(|| composite_depth_input_error(spec))
    {
        return Ok((Err(error), None));
    }
    // A scripted install or hook can invoke another step on this thread.
    // Keep the largest operation's future out of each nested timeout.
    Box::pin(call(run, spec)).await
}

/// Makes the call `spec` names, its references already resolved.
pub(crate) async fn call(
    run: &std::sync::Arc<Run>,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let name = spec["call"].as_str().unwrap_or_default();
    let event_of = |value: &Value| value.get("id").and_then(Value::as_str).map(str::to_owned);
    Ok(match name {
        "parse_voice_session" => (Ok(crate::media::parse_session(spec)?), None),
        "process_inbound" => process_inbound(run, spec).await?,
        call if crate::video::arguments(call).is_some() => {
            (crate::video::call(run, call, spec).await?, None)
        }
        call if crate::conference::arguments(call).is_some() => {
            (crate::conference::call(run, call, spec).await?, None)
        }
        source if crate::sources::arguments(source).is_some() => {
            (crate::sources::call(run, source, spec).await?, None)
        }
        "send_event" => {
            let room = room_id(spec)?;
            let (channel, content) = (channel_id(spec)?, field::<EventContent>(spec, "content")?);
            let options = send_event_options(spec)?;
            let outcome = run
                .kit()
                .send_event(&room, &channel, content, options)
                .await;
            let called = finish(run, name, outcome, dump);
            let id = called.as_ref().ok().and_then(event_of);
            (called, id)
        }
        "post" => {
            let room = room_id(spec)?;
            let content = field::<EventContent>(spec, "content")?;
            let options = post_options(spec)?;
            let outcome = run.kit().post(&room, content, options).await;
            let called = finish(run, name, outcome, dump);
            let id = called.as_ref().ok().and_then(event_of);
            (called, id)
        }
        "commit_event" => {
            let room = room_id(spec)?;
            let record: RoomEvent = serde_json::from_value(complete_event(
                &spec["event"],
                spec["room_id"].as_str().unwrap_or_default(),
                &system_source(),
            ))
            .map_err(|error| format!("event: {error}"))?;
            let options = CommitEventOptions {
                organization_id: organization_id(spec),
            };
            let outcome = run.kit().commit_event(&room, record, options).await;
            let called = finish(run, name, outcome, dump);
            let id = called.as_ref().ok().and_then(event_of);
            (called, id)
        }
        "deliver" => {
            let room = room_id(spec)?;
            let content = field::<String>(spec, "content")?;
            let options = deliver_options(run, spec)?;
            let outcome = run.kit_of(spec)?.deliver(&room, content, options).await;
            let called = finish(run, name, outcome, dump);
            let id = called
                .as_ref()
                .ok()
                .and_then(|value| value.get("event_id"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            (called, id)
        }
        store if crate::store_calls::handles(store) => {
            crate::store_calls::call(run, store, spec).await?
        }
        task if crate::task_calls::handles(task) => {
            crate::task_calls::call(run, task, spec).await?
        }
        member if crate::member_calls::handles(member) => {
            crate::member_calls::call(run, member, spec).await?
        }
        input if crate::input_calls::handles(input) => {
            crate::input_calls::call(run, input, spec).await?
        }
        verification if crate::verification_calls::handles(verification) => {
            crate::verification_calls::call(run, verification, spec).await?
        }
        "cancel_delivery" | "steer" => (cancel_or_steer(run, name, spec).await?, None),
        strategy if crate::strategy_calls::arguments(strategy).is_some() => {
            (crate::strategy_calls::call(run, name, spec).await?, None)
        }
        routing if crate::routing_calls::arguments(routing).is_some() => {
            (crate::routing_calls::call(run, name, spec).await?, None)
        }
        "delivery.cancel" | "delivery.wait" => (handle_call(run, name, spec).await?, None),
        "stt.duplex_turn" => (crate::stt_provider::duplex_turn(spec)?, None),
        "stt.played_prefix" => (crate::stt_provider::played_prefix(spec)?, None),
        "stt.committed_deltas" => (crate::stt_provider::committed_deltas(spec)?, None),
        "stt.transcribe_stream" => (crate::stt_provider::transcribe_stream(spec).await?, None),
        "clock.advance" => (crate::clock::advance(run, spec).await, None),
        "regenerate_response" | "regenerate_target" => regenerate_call(run, name, spec).await?,
        _ => (other_call(run, name, spec).await?, None),
    })
}

async fn process_inbound(
    run: &std::sync::Arc<Run>,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let mut message: InboundMessage = field(spec, "message")?;
    if let Some(session) = spec["message"].get("session").filter(|s| !s.is_null()) {
        message.session = Some(roomkit::model::InboundSession::new(
            crate::media::voice_session(session)?,
        ));
    }
    let options = ProcessInboundOptions {
        room_id: optional(spec, "room_id")?,
        organization_id: organization_id(spec),
        defer_delivery: optional::<bool>(spec, "defer_delivery")?.unwrap_or(false),
    };
    let outcome = run.kit_of(spec)?.process_inbound(message, options).await;
    keep_handle(run, spec, &outcome);
    let id = outcome
        .as_ref()
        .ok()
        .and_then(|r| r.event.as_ref())
        .map(|e| e.id.to_string());
    Ok((finish(run, "process_inbound", outcome, inbound_result), id))
}

/// `regenerate_response` or `regenerate_target` (RFC §13.6), its label
/// naming the event it answers again.
async fn regenerate_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let room = room_id(spec)?;
    let organization_id = organization_id(spec);
    if name == "regenerate_target" {
        let options = RegenerateTargetOptions { organization_id };
        let outcome = run.kit().regenerate_target(&room, options).await;
        let id = outcome
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .map(|event| event.id.to_string());
        return Ok((finish(run, name, outcome, dump), id));
    }
    let options = RegenerateResponseOptions {
        trigger_id: optional(spec, "trigger_id")?,
        organization_id,
    };
    let outcome = run.kit_of(spec)?.regenerate_response(&room, options).await;
    let id = outcome
        .as_ref()
        .ok()
        .and_then(|result| result.as_ref()?.event.as_ref())
        .map(|event| event.id.to_string());
    let called = finish(run, name, outcome, |result| {
        result.as_ref().map_or(Value::Null, inbound_result)
    });
    Ok((called, id))
}

/// `close`: closes the kit the call names, a process that stops (README,
/// `close`).
async fn close(run: &std::sync::Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let kit = run.kit_of(spec)?;
    run.closed(spec);
    Ok(finish(run, name, kit.close().await, |()| Value::Null))
}

/// `send_greeting`: an agent's greeting (§19.1).
async fn send_greeting(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let room = room_id(spec)?;
    let options = SendGreetingOptions {
        channel_id: optional::<ChannelId>(spec, "channel_id")?,
        agent_id: optional::<ChannelId>(spec, "agent_id")?,
        greeting: optional::<String>(spec, "greeting")?,
        organization_id: organization_id(spec),
        ..Default::default()
    };
    let outcome = run.kit().send_greeting(&room, options).await;
    Ok(finish(run, name, outcome, dump))
}

/// `cancel_delivery`, or `steer`: a directive to an agent's running turns.
/// Keeps the completion handle of a deferred call by its label (RFC §10.1
/// step 18), for the `delivery.*` calls that name it.
fn keep_handle(run: &Run, spec: &Value, outcome: &Result<InboundResult, RoomKitError>) {
    let (Some(label), Ok(result)) = (spec.get("as").and_then(Value::as_str), outcome) else {
        return;
    };
    if let Some(handle) = &result.delivery {
        crate::run::lock(&run.handles).insert(label.to_owned(), handle.clone());
    }
}

/// `delivery.cancel` or `delivery.wait` on the handle its `of` names; a
/// cancel the handle refuses where its cleanup would wait for its caller
/// reads `waits_for_itself`.
async fn handle_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let label = field::<String>(spec, "of")?;
    let Some(handle) = crate::run::lock(&run.handles).get(&label).cloned() else {
        return Err(format!("no deferred call is labelled {label}"));
    };
    if name == "delivery.wait" {
        return Ok(match handle.wait().await {
            Err(RoomKitError::Timeout) => Err(named("cleanup_incomplete")),
            outcome => finish(run, name, outcome, inbound_result),
        });
    }
    let mut options = roomkit::CancelOptions::default();
    if let Some(reason) = optional::<String>(spec, "reason")? {
        options.reason = reason;
    }
    if let Some(timeout) = optional::<u64>(spec, "timeout_ms")? {
        options.timeout = Duration::from_millis(timeout);
    }
    match handle.cancel(options).await {
        Err(RoomKitError::Runtime(_)) => Ok(Err(named("waits_for_itself"))),
        Err(RoomKitError::Timeout) => Ok(Err(named("cleanup_incomplete"))),
        outcome => Ok(finish(run, name, outcome, inbound_result)),
    }
}

async fn cancel_or_steer(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    if name == "steer" {
        let room = field::<RoomId>(spec, "room_id")?;
        let channel = field::<ChannelId>(spec, "channel_id")?;
        let directive = field::<roomkit::model::SteeringDirective>(spec, "directive")?;
        let options = roomkit::SteerOptions {
            organization_id: organization_id(spec),
            ..roomkit::SteerOptions::default()
        };
        let reached = run
            .kit_of(spec)?
            .steer(&room, &channel, directive, options)
            .await;
        return Ok(finish(run, name, reached, |reached| json!(reached)));
    }
    let key = field::<String>(spec, "key")?;
    let mut options = roomkit::CancelDeliveryOptions {
        organization_id: organization_id(spec),
        ..roomkit::CancelDeliveryOptions::default()
    };
    if let Some(reason) = optional::<String>(spec, "reason")? {
        options.reason = reason;
    }
    let cancelled = run.kit().cancel_delivery(&key, options).await;
    Ok(Ok(json!(cancelled)))
}

/// Dispatch calls that manage devices, sessions and recordings.
async fn media_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Option<Result<Called, Unreadable>> {
    if crate::protocol_trace::arguments(name).is_some() {
        return Some(crate::protocol_trace::call(run, name, spec));
    }
    let (kind, _) = media_call_spec(name)?;
    Some(match kind {
        MediaCall::Room => crate::room_recording::call(run, name, spec).await,
        MediaCall::Voice => crate::voice_recording::call(run, name, spec).await,
        MediaCall::Realtime => {
            if let Some(call) = crate::conference::realtime(run, name, spec).await {
                return Some(call);
            }
            crate::realtime_session::call(run, name, spec).await
        }
        MediaCall::Capture => crate::capture::call(run, name, spec).await,
        MediaCall::Focus => crate::audio_focus::call(run, name, spec).await,
    })
}

enum MediaCall {
    Room,
    Voice,
    Realtime,
    Capture,
    Focus,
}

fn media_call_spec(name: &str) -> Option<(MediaCall, &'static [&'static str])> {
    Some(match name.split_once('.')?.0 {
        "recording" => (MediaCall::Room, crate::room_recording::arguments(name)?),
        "voice" | "av" => (MediaCall::Voice, crate::voice_recording::arguments(name)?),
        "realtime" => (
            MediaCall::Realtime,
            crate::realtime_session::arguments(name)?,
        ),
        "capture" => (MediaCall::Capture, crate::capture::arguments(name)?),
        "focus" => (MediaCall::Focus, crate::audio_focus::arguments(name)?),
        _ => return None,
    })
}

pub(crate) fn media_arguments(name: &str) -> Option<&'static [&'static str]> {
    crate::protocol_trace::arguments(name).or_else(|| media_call_spec(name).map(|(_, args)| args))
}

/// A process's close, a discussion's or a handoff's call, or a call of the
/// room's lifecycle.
async fn other_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    if crate::host_verbs::arguments(name).is_some() {
        return crate::host_verbs::call(run, name, spec).await;
    }

    if crate::websocket::arguments(name).is_some() {
        return crate::websocket::call(run, name, spec).await;
    }
    if let Some(called) = media_call(run, name, spec).await {
        return called;
    }
    if name == "agent.direct_prompt" {
        return agents::direct_prompt::call(run, spec).await;
    }
    if name == "channel.provider" {
        return crate::channel_provider::call(run, spec);
    }
    if name == "channel.read" {
        return crate::platform::call(run, spec);
    }
    if matches!(name, "agent.extra_tools" | "agent.replace_extra_tool") {
        return crate::extra_tools::call(run, name, spec);
    }
    if name == "agent.build_identity_block" {
        let id: String = field(spec, "channel_id")?;
        let block = crate::run::lock(&run.identity_blocks)
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("{name}: {id} is no Agent"))?;
        let language = optional::<String>(spec, "language")?;
        return Ok(Ok(block(language).map_or(Value::Null, Value::String)));
    }
    if name == "skill_registry_session" {
        return crate::skill_registry::session(run, spec).await.map(Ok);
    }
    if name == "mcp_session" {
        return crate::mcp_host::session(spec).await;
    }
    if name == "acp.close" {
        return crate::acp_agents::control::close(run, spec).await;
    }
    if name == "acp.cancel" {
        let id: String = field(spec, "channel_id")?;
        let channel = crate::run::lock(&run.acp_channels)
            .get(&id)
            .cloned()
            .ok_or_else(|| "acp.cancel requires an ACP channel".to_owned())?;
        let value = channel
            .cancel(&room_id(spec)?)
            .await
            .map_err(|error| format!("ACP cancel failed: {error}"))?;
        return Ok(Ok(json!(value)));
    }
    if name == "telemetry.spans" {
        return crate::telemetry_calls::spans(run, spec);
    }
    if name == "tool_context.read" {
        return Ok(Ok(crate::tool_context::read()));
    }
    if name == "delivery_backend.get_queue_depth" {
        return crate::delivery_strategy::queue_depth(run).await;
    }
    if name == "delivery_backend.dequeue" {
        return crate::delivery_strategy::dequeue(run, spec).await;
    }
    if name == "telemetry.reset" {
        return crate::telemetry_calls::reset(run, spec);
    }
    if name == "session_audit.record" {
        return crate::audits::record(run, spec);
    }
    if name == "channel_call" {
        return crate::channel_verbs::call(run, spec).await;
    }
    if name == "release_channel" {
        return release_channel(run, name, spec).await;
    }
    if name == "close" {
        return close(run, name, spec).await;
    }
    if name == "enter" {
        // Python's `async with` on the kit; Rust's form is `start` (README,
        // `enter`).
        let outcome = run.kit_of(spec)?.start().await;
        return Ok(finish(run, name, outcome, |()| Value::Null));
    }
    if crate::discussion_calls::arguments(name).is_some() {
        return crate::discussion_calls::call(run, name, spec).await;
    }
    if crate::handoff_calls::arguments(name).is_some() {
        return crate::handoff_calls::call(run, name, spec).await;
    }
    if name == "send_greeting" {
        return send_greeting(run, name, spec).await;
    }
    if matches!(name, "set_room_timers" | "set_agent_response_policy") {
        return setting_call(run, name, spec).await;
    }
    lifecycle_call(run, name, spec).await
}

async fn release_channel(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let outcome = run.kit_of(spec)?.release_channel(&channel_id(spec)?).await;
    Ok(finish(run, name, outcome, |()| Value::Null))
}

/// A host's setter of a room's settings: its timers, its agent response
/// policy (README, `set_room_timers`, `set_agent_response_policy`).
async fn setting_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let room = room_id(spec)?;
    let outcome = if name == "set_room_timers" {
        let options = SetRoomTimersOptions {
            organization_id: organization_id(spec),
        };
        let timers: RoomTimers = field(spec, "timers")?;
        run.kit().set_room_timers(&room, timers, options).await
    } else {
        let options = SetAgentResponsePolicyOptions {
            organization_id: organization_id(spec),
        };
        let policy: AgentResponsePolicy = field(spec, "policy")?;
        run.kit()
            .set_agent_response_policy(&room, policy, options)
            .await
    };
    Ok(finish(run, name, outcome, dump))
}

async fn create_from_spec(run: &std::sync::Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let orchestration = crate::strategy_calls::room_orchestration(run, spec)?;
    let kit = run.kit_of(spec)?;
    create_room_on(
        run,
        &kit,
        &spec["room"],
        orchestration,
        crate::room_recording::bindings(run, spec)?,
    )
    .await
}

async fn lifecycle_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    Ok(match name {
        "update_event" => {
            let (room, event): (RoomId, EventId) = (room_id(spec)?, field(spec, "event_id")?);
            let options = UpdateEventOptions {
                content: optional::<EventContent>(spec, "content")?,
                source: optional::<EventSource>(spec, "source")?,
                metadata: optional::<Metadata>(spec, "metadata")?,
                organization_id: organization_id(spec),
            };
            let outcome = run.kit().update_event(&room, &event, options).await;
            finish(run, name, outcome, dump)
        }
        "delete_event" => {
            let (room, event): (RoomId, EventId) = (room_id(spec)?, field(spec, "event_id")?);
            let options = DeleteEventOptions {
                cascade_replies: optional::<bool>(spec, "cascade_replies")?.unwrap_or(true),
                organization_id: organization_id(spec),
            };
            let outcome = run.kit().delete_event(&room, &event, options).await;
            finish(run, name, outcome, dump)
        }
        "create_room" => create_from_spec(run, spec).await?,
        "attach_channel" => {
            let (room, channel) = (room_id(spec)?, channel_id(spec)?);
            let options = AttachChannelOptions {
                organization_id: organization_id(spec),
                ..binding_options(spec)?
            };
            let outcome = run
                .kit_of(spec)?
                .attach_channel(&room, &channel, options)
                .await;
            finish(run, name, outcome, dump)
        }
        "detach_channel" => {
            let (room, channel) = (room_id(spec)?, channel_id(spec)?);
            let options = DetachChannelOptions {
                organization_id: organization_id(spec),
            };
            // A detach of a channel the room does not bind returns `false`;
            // the suite names it `channel_not_bound`, as Python's runner does.
            match run.kit().detach_channel(&room, &channel, options).await {
                Ok(false) => Err(named("channel_not_bound")),
                outcome => finish(run, name, outcome, |_| Value::Null),
            }
        }
        "mute" | "unmute" | "set_access" | "set_visibility" | "update_binding_metadata" => {
            binding_call(run, name, spec).await?
        }
        "pause_room" | "resume_room" | "reopen_room" | "close_room" | "archive_room"
        | "check_timers" => crate::room_calls::call(run, name, spec).await?,
        "get_room" | "get_binding" | "list_bindings" | "list_members" | "get_timeline"
        | "check_all_timers" => crate::room_queries::call(run, name, spec).await?,
        "register_channel" => register_channel(run, &spec["channel"])?,
        "unregister_channel" => {
            let channel = channel_id(spec)?;
            let unregistered = run.kit().unregister_channel(&channel);
            if unregistered.is_ok() {
                crate::run::lock(&run.direct_channels).remove(channel.as_str());
                crate::run::lock(&run.websockets).remove(channel.as_str());
            }
            finish(run, name, unregistered, |_| Value::Null)
        }
        "register_hook" => finish(run, name, register_hook(run, &spec["hook"])?, |()| {
            Value::Null
        }),
        name if crate::kit_executor::fixture_arguments(name).is_some() => {
            crate::kit_executor::call(run, name, spec).await?
        }
        "kit_executor.close"
        | "kit_executor.executor_id"
        | "executors"
        | "agent_presence"
        | "kit_executor.closed"
        | "kit_executor.hook"
        | "kit_executor.room_hook"
        | "kit_executor.remove_room_hook"
        | "enable_room_hook"
        | "disable_room_hook" => crate::kit_executor::call(run, name, spec).await?,
        "add_room_hook" | "remove_room_hook" => room_hook_call(run, name, spec).await?,
        "hook_engine.add_room_hook" | "kit_executor.add_owner_room_hook" => {
            crate::below_kit::call(run, name, spec)?
        }
        "channel.steer" => crate::below_kit::steer(run, spec)?,
        "strategy.install" => crate::below_kit::install(run, spec).await?,
        "locks.read" => crate::locks::read(run.kit())?,
        "subscribe_room"
        | "publish_typing"
        | "channel.publish"
        | "realtime_backend.publish_to_room" => {
            crate::subscription_calls::call(run, name, spec).await?
        }
        "mute_output" | "unmute_output" => output_call(run, name, spec).await?,
        "process_delivery_status" | "process_webhook" => status_call(run, name, spec).await?,
        other => return Err(format!("no call {other}")),
    })
}

/// A binding's change the scenario names: a mute, an unmute, its access or
/// its visibility.
async fn binding_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let (room, channel) = (room_id(spec)?, channel_id(spec)?);
    let organization_id = organization_id(spec);
    let kit = run.kit();
    let outcome = match name {
        "mute" => {
            kit.mute(&room, &channel, MuteOptions { organization_id })
                .await
        }
        "unmute" => {
            kit.unmute(&room, &channel, UnmuteOptions { organization_id })
                .await
        }
        "set_access" => {
            let access = field::<Access>(spec, "access")?;
            let options = SetAccessOptions { organization_id };
            kit.set_access(&room, &channel, access, options).await
        }
        "update_binding_metadata" => {
            let metadata = field::<Metadata>(spec, "metadata")?;
            let options = UpdateBindingMetadataOptions { organization_id };
            kit.update_binding_metadata(&room, &channel, metadata, options)
                .await
        }
        _ => {
            let visibility = field::<Visibility>(spec, "visibility")?;
            let options = SetVisibilityOptions { organization_id };
            kit.set_visibility(&room, &channel, visibility, options)
                .await
        }
    };
    Ok(finish(run, name, outcome, dump))
}

pub(crate) fn send_event_options(spec: &Value) -> Result<SendEventOptions, Unreadable> {
    let mut options = SendEventOptions::default();
    if let Some(event_type) = optional::<EventType>(spec, "event_type")? {
        options.event_type = event_type;
    }
    options.participant_id = optional::<ParticipantId>(spec, "participant_id")?;
    if let Some(visibility) = optional::<Visibility>(spec, "visibility")? {
        options.visibility = visibility;
    }
    options.response_visibility = optional(spec, "response_visibility")?;
    options.addressed_to = optional(spec, "addressed_to")?;
    options.parent_event_id = optional(spec, "parent_event_id")?;
    options.idempotency_key = optional::<Option<String>>(spec, "idempotency_key")?.flatten();
    options.metadata = optional(spec, "metadata")?.unwrap_or_default();
    options.chain_depth = optional(spec, "chain_depth")?.unwrap_or_default();
    options.standalone = optional(spec, "standalone")?.unwrap_or_default();
    options.organization_id = organization_id(spec);
    Ok(options)
}

fn deliver_options(run: &Run, spec: &Value) -> Result<DeliverOptions<crate::Store>, Unreadable> {
    let session_id = optional(spec, "session_id")?.map(|name| run.realtime_session_id(name));
    Ok(DeliverOptions {
        channel_id: optional(spec, "channel_id")?,
        strategy: crate::delivery_strategy::call_strategy(spec)?,
        metadata: optional(spec, "metadata")?.unwrap_or_default(),
        addressed_to: optional(spec, "addressed_to")?,
        idempotency_key: optional(spec, "idempotency_key")?,
        session_id,
        chain_depth: optional(spec, "chain_depth")?.unwrap_or_default(),
        instruction: optional(spec, "instruction")?.unwrap_or_default(),
        report: optional(spec, "report")?,
        silent: optional(spec, "silent")?.unwrap_or_default(),
        organization_id: organization_id(spec),
    })
}

fn post_options(spec: &Value) -> Result<PostOptions, Unreadable> {
    Ok(PostOptions {
        participant_id: optional(spec, "participant_id")?,
        addressed_to: optional(spec, "addressed_to")?.unwrap_or_default(),
        metadata: optional(spec, "metadata")?.unwrap_or_default(),
        channel_id: optional(spec, "channel_id")?,
        organization_id: organization_id(spec),
        idempotency_key: optional(spec, "idempotency_key")?,
        chain_depth: optional(spec, "chain_depth")?.unwrap_or_default(),
    })
}

fn binding_options(spec: &Value) -> Result<AttachChannelOptions, Unreadable> {
    let mut options = AttachChannelOptions::default();
    if let Some(access) = optional::<Access>(spec, "access")? {
        options.access = access;
    }
    options.muted = optional(spec, "muted")?.unwrap_or_default();
    options.output_muted = optional(spec, "output_muted")?.unwrap_or_default();
    if let Some(visibility) = optional::<Visibility>(spec, "visibility")? {
        options.visibility = visibility;
    }
    options.category = optional::<ChannelCategory>(spec, "category")?;
    options.participant_id = optional(spec, "participant_id")?;
    options.metadata = optional(spec, "metadata")?.unwrap_or_default();
    Ok(options)
}

/// Creates the room `room` describes, for its organization when it names
/// one, with the strategy `orchestration` names.
#[expect(
    clippy::option_option,
    reason = "CreateRoomOptions::orchestration's three cases"
)]
pub(crate) async fn create_room(
    run: &std::sync::Arc<Run>,
    room: &Value,
    orchestration: Option<Option<crate::strategy_calls::Strategy>>,
) -> Result<Called, Unreadable> {
    create_room_on(run, run.kit(), room, orchestration, Vec::new()).await
}

/// [`create_room`] on `kit`, the run's own or another process's.
#[expect(
    clippy::option_option,
    reason = "CreateRoomOptions::orchestration's three cases"
)]
async fn create_room_on(
    run: &std::sync::Arc<Run>,
    kit: &crate::Kit,
    room: &Value,
    orchestration: Option<Option<crate::strategy_calls::Strategy>>,
    recorders: Vec<roomkit::recorder::RoomRecorderBinding>,
) -> Result<Called, Unreadable> {
    // The whole timers, an explicit last activity among them, which the
    // room keeps (Python's `create_room(timers=)`).
    let timers = optional::<RoomTimers>(room, "timers")?;
    let options = CreateRoomOptions {
        room_id: Some(field(room, "id")?),
        metadata: optional::<Metadata>(room, "metadata")?.unwrap_or_default(),
        organization_id: organization_id(room),
        timers,
        recorders,
        orchestration,
        ..Default::default()
    };
    let outcome = kit.create_room(options).await;
    Ok(finish(run, "create_room", outcome, dump))
}

/// Writes a setup room's `store_metadata` through the store: how a scenario
/// seeds a key only the framework writes, which a room's creation drops.
pub(crate) async fn patch_store_metadata(
    run: &std::sync::Arc<Run>,
    room: &Value,
) -> Result<(), String> {
    let Some(patch) = optional::<Metadata>(room, "store_metadata")? else {
        return Ok(());
    };
    let id: RoomId = field(room, "id")?;
    run.kit()
        .store()
        .patch_room_metadata(
            &id,
            patch,
            roomkit::store::PatchRoomMetadataOptions::default(),
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Attaches a setup's binding.
pub(crate) async fn attach_binding(
    run: &std::sync::Arc<Run>,
    room: &Value,
    binding: &Value,
) -> Result<(), String> {
    let id: RoomId = field(room, "id")?;
    let channel: ChannelId = field(binding, "channel_id")?;
    let options = AttachChannelOptions {
        organization_id: organization_id(room),
        ..binding_options(binding)?
    };
    let outcome = run.kit().attach_channel(&id, &channel, options).await;
    outcome
        .map(drop)
        .map_err(|error| format!("attach {channel}: {error}"))
}

/// Seeds a participant record (RFC §5.5) of the setup, as the store keeps
/// it.
pub(crate) async fn add_participant(
    run: &std::sync::Arc<Run>,
    room: &Value,
    participant: &Value,
) -> Result<(), String> {
    let room_id = room["id"].as_str().unwrap_or_default();
    let record: Participant = serde_json::from_value(complete_participant(participant, room_id))
        .map_err(|error| format!("participant: {error}"))?;
    run.kit()
        .store()
        .add_participant(record)
        .await
        .map(drop)
        .map_err(|error| format!("participant: {error}"))
}

/// Registers the channel a scenario describes. An id the RFC's grammar
/// refuses (§7.3) is refused where roomkit-rs builds it, as a channel id.
pub(crate) fn register_channel(
    run: &std::sync::Arc<Run>,
    channel: &Value,
) -> Result<Called, Unreadable> {
    register_channel_with_skills(run, channel, None)
}

pub(crate) fn register_channel_with_skills(
    run: &std::sync::Arc<Run>,
    channel: &Value,
    skills: Option<roomkit_ai::SkillRegistry>,
) -> Result<Called, Unreadable> {
    let Ok(id) = ChannelId::new(channel["id"].as_str().unwrap_or_default()) else {
        return Ok(Err(named("invalid_argument")));
    };
    // A country code the implementation refuses refuses the channel (RFC
    // §5.7, README `addressing`).
    if crate::scripted::country_code_refused(channel) {
        return Ok(Err(named("invalid_argument")));
    }
    // A tool policy the implementation refuses refuses the agent (RFC §21.1).
    if agents::tool_policy_refused(channel) {
        return Ok(Err(named("invalid_argument")));
    }
    let declared = Declared::of(channel);
    // An Agent the kit holds live: one held by its declaration is no Agent
    // (README, `agent.build_identity_block`).
    if channel.get("agent").is_some() && !declared.declaration_only {
        crate::run::lock(&run.identity_blocks)
            .insert(id.to_string(), agents::identity_block(channel)?);
    }
    let registered = if channel.get("websocket").is_some() {
        let ws =
            roomkit::WebSocketChannel::new(id.clone(), roomkit::WebSocketChannelOptions::default());
        read_kept(run, &id, &ws);
        let result = register_built(run.kit(), declared, ws.clone());
        if result.is_ok() {
            crate::run::lock(&run.websockets).insert(id.to_string(), ws);
        }
        result
    } else if let Some(config) = channel.get("realtime") {
        register_realtime(run, run.kit(), None, &id, declared, config, skills)?
    } else if channel["type"] == "host" {
        let host = HostChannel::new(roomkit::HostChannelOptions {
            channel_id: id.clone(),
        });
        read_kept(run, &id, &host);
        register_built(run.kit(), declared, host)
    } else if channel.get("model").is_some_and(Value::is_null) {
        let agent = agents::config_only_agent(channel)?;
        read_kept(run, &id, &agent);
        register_built(run.kit(), declared, agent)
    } else if channel.get("acp").is_some() {
        match crate::acp_agents::build(channel, id.clone(), run)? {
            crate::acp_agents::Built::Scripted(agent, wire, pipe) => {
                crate::run::lock(&run.acp_channels).insert(id.to_string(), agent.clone());
                crate::run::lock(&run.acp_wires).insert(id.to_string(), wire);
                crate::run::lock(&run.acp_pipes).insert(id.to_string(), pipe);
                read_kept(run, &id, &agent);
                register_built(run.kit(), declared, agent)
            }
            crate::acp_agents::Built::Process(agent, report) => {
                crate::run::lock(&run.acp_process_reports).insert(id.to_string(), report);
                read_kept(run, &id, &agent);
                register_built(run.kit(), declared, agent)
            }
            // The constructor's refusal (README, "Errors").
            crate::acp_agents::Built::Refused => return Ok(Err(named("invalid_argument"))),
        }
    } else if channel.get("platform").is_some() {
        register_platform(run, run.kit(), channel, &id, declared, true)?
    } else if channel.get("model").is_some() {
        // The implementation's refusal to build the agent is the call's
        // invalid_argument (README, "Errors").
        let Some(registered) = register_agent(run, channel, &id, skills)? else {
            return Ok(Err(named("invalid_argument")));
        };
        registered
    } else {
        // A channel type the grammar refuses refuses the channel (RFC §6.2,
        // README "Errors").
        if channel["type"]
            .as_str()
            .is_some_and(|name| ChannelType::new(name).is_err())
        {
            return Ok(Err(named("invalid_argument")));
        }
        let scripted = ScriptedChannel::new(channel, run)?;
        let read = crate::channel_provider::of_channel(&scripted);
        read_kept(run, &id, &scripted);
        let registered = register_scripted(run.kit(), declared, scripted, channel);
        if registered.is_ok() {
            crate::run::lock(&run.channel_providers).insert(id.to_string(), read);
        }
        registered
    };
    read_settled(run, &id, &registered);
    Ok(finish(run, "register_channel", registered, |()| {
        Value::Null
    }))
}

/// Builds and registers the scripted agent `channel` describes, keeping its
/// models and what the run reads of it once it is registered; `None` when
/// the implementation refuses to build it.
fn register_agent(
    run: &std::sync::Arc<Run>,
    channel: &Value,
    id: &ChannelId,
    skills: Option<roomkit_ai::SkillRegistry>,
) -> Result<Option<Result<(), RoomKitError>>, Unreadable> {
    let (agent, models) = match agents::scripted_agent_with_skills(channel, run, false, skills) {
        Ok(built) => built,
        Err(agents::Unbuilt::Refused(_)) => return Ok(None),
        Err(agents::Unbuilt::Unreadable(error)) => return Err(error),
    };
    let declared = Declared::of(channel);
    crate::run::lock(&run.models).extend(models);
    let direct = (!declared.declaration_only).then(|| agents::direct_prompt::channel(&agent));
    let read = crate::channel_provider::of_agent(&agent);
    let host_tools = crate::extra_tools::reader(&agent);
    let steerer = crate::below_kit::steerer(&agent);
    match &agent {
        agents::Scripted::Channel(built) => read_kept(run, id, built.as_ref()),
        agents::Scripted::Agent(built) => read_kept(run, id, built.as_ref()),
        agents::Scripted::RoutedChannel(built) => read_kept(run, id, built.as_ref()),
        agents::Scripted::RoutedAgent(built) => read_kept(run, id, built.as_ref()),
    }
    let registered = match agent {
        agents::Scripted::Channel(agent) => register_built(run.kit(), declared, *agent),
        agents::Scripted::Agent(agent) => register_built(run.kit(), declared, *agent),
        agents::Scripted::RoutedChannel(agent) => register_built(run.kit(), declared, *agent),
        agents::Scripted::RoutedAgent(agent) => register_built(run.kit(), declared, *agent),
    };
    if registered.is_ok() {
        crate::run::lock(&run.channel_providers).insert(id.to_string(), read);
        crate::run::lock(&run.host_tool_readers).insert(id.to_string(), host_tools);
        crate::run::lock(&run.steerers).insert(id.to_string(), steerer);
        if let Some(direct) = direct {
            crate::run::lock(&run.direct_channels).insert(id.to_string(), direct);
        }
    }
    Ok(Some(registered))
}

/// Keeps what `channel` declares, for `channel.read` (README, Calls), once
/// its registration is done: read as it is registered, a refused one
/// leaving the read of the channel registered before it.
fn read_kept(run: &Run, id: &ChannelId, channel: &impl roomkit::Channel) {
    let read = crate::platform::read(channel);
    crate::run::lock(&run.pending_reads).insert(id.to_string(), read);
}

/// What [`read_kept`] read of the channel `id`, kept once `registered`
/// says its registration is done.
fn read_settled(run: &Run, id: &ChannelId, registered: &Result<(), RoomKitError>) {
    let read = crate::run::lock(&run.pending_reads).remove(id.as_str());
    if let (Ok(()), Some(read)) = (registered, read) {
        crate::run::lock(&run.channel_reads).insert(id.to_string(), read);
    }
}

/// Registers a scripted channel, keeping the implementation's default
/// `deliver_stream` when it says so (README, `default_deliver_stream`).
fn register_scripted(
    kit: &crate::Kit,
    declared: Declared,
    channel: ScriptedChannel,
    spec: &Value,
) -> Result<(), RoomKitError> {
    if spec["default_deliver_stream"] == true {
        register_built(kit, declared, crate::default_reader::DefaultReader(channel))
    } else {
        register_built(kit, declared, channel)
    }
}

/// Whether the kit holds a setup channel by its declaration alone, and
/// what that declaration says of the owner's tools when the setup names it
/// (README, `declared`, `takes_owner_tools`).
#[derive(Clone, Copy)]
struct Declared {
    declaration_only: bool,
    takes_owner_tools: Option<bool>,
    audio_video: bool,
}

impl Declared {
    fn of(channel: &Value) -> Self {
        Self {
            declaration_only: channel["declared"] == true,
            takes_owner_tools: channel["takes_owner_tools"].as_bool(),
            audio_video: channel["type"] == "realtime_audio_video",
        }
    }
}

// Only the primary process publishes declaration and provider observations.
fn register_platform(
    run: &Run,
    kit: &crate::Kit,
    channel: &Value,
    id: &ChannelId,
    declared: Declared,
    observe: bool,
) -> Result<Result<(), RoomKitError>, Unreadable> {
    if channel["type"] == "cli" {
        let cli = crate::platform::terminal(id.clone())?;
        if observe {
            read_kept(run, id, &cli);
        }
        return Ok(register_built(kit, declared, cli));
    }
    let platform = crate::platform::built(run, channel, id.clone())?;
    if !observe {
        return Ok(register_built(kit, declared, platform));
    }
    let read = crate::channel_provider::of_channel(&platform);
    read_kept(run, id, &platform);
    let registered = register_built(kit, declared, platform);
    if registered.is_ok() {
        crate::run::lock(&run.channel_providers).insert(id.to_string(), read);
    }
    Ok(registered)
}

/// Build the scenario's actual channel before registering its advertisement,
/// so the remote workers share its model and see its declared capabilities.
fn register_built(
    kit: &crate::Kit,
    declared: Declared,
    channel: impl roomkit::Channel,
) -> Result<(), RoomKitError> {
    if !declared.declaration_only {
        return kit.register_channel(channel);
    }
    let mut declaration = channel.declaration();
    if let Some(takes) = declared.takes_owner_tools {
        declaration.takes_owner_tools = takes;
    }
    kit.register_channel(declaration)
}

/// Keep the provider and transport for this process's own channel, replacing them on restart.
fn register_realtime(
    run: &std::sync::Arc<Run>,
    kit: &crate::Kit,
    process: Option<&str>,
    id: &ChannelId,
    declared: Declared,
    config: &Value,
    skills: Option<roomkit_ai::SkillRegistry>,
) -> Result<Result<(), RoomKitError>, Unreadable> {
    let fixture = match crate::realtime_session::Fixture::new(
        id.clone(),
        config,
        run,
        process,
        skills,
        declared.audio_video,
    ) {
        Ok(fixture) => fixture,
        Err(agents::Unbuilt::Refused(why)) => return Ok(Err(RoomKitError::Value(why))),
        Err(agents::Unbuilt::Unreadable(error)) => return Err(error),
    };
    let registration = register_built(kit, declared, fixture.channel.clone());
    if registration.is_ok() {
        crate::run::lock(&run.voice_channels)
            .insert((process.map(str::to_owned), id.to_string()), fixture);
    }
    Ok(registration)
}

/// Registers `channel` on `kit`, another process of the setup: a scripted
/// agent answers from the model the run's own agent of its id has (README,
/// `processes`).
pub(crate) fn register_process_channel(
    run: &std::sync::Arc<Run>,
    kit: &crate::Kit,
    process: &str,
    channel: &Value,
) -> Result<(), Unreadable> {
    let id = ChannelId::new(channel["id"].as_str().unwrap_or_default())
        .map_err(|error| error.to_string())?;
    let declared = Declared::of(channel);
    let registered = if let Some(config) = channel.get("realtime") {
        register_realtime(run, kit, Some(process), &id, declared, config, None)?
    } else if channel["type"] == "host" {
        register_built(
            kit,
            declared,
            HostChannel::new(roomkit::HostChannelOptions { channel_id: id }),
        )
    } else if channel.get("model").is_some_and(Value::is_null) {
        register_built(kit, declared, agents::config_only_agent(channel)?)
    } else if channel.get("platform").is_some() {
        register_platform(run, kit, channel, &id, declared, false)?
    } else if channel.get("model").is_some() {
        match agents::scripted_agent_of(channel, run, true)?.0 {
            agents::Scripted::Channel(agent) => register_built(kit, declared, *agent),
            agents::Scripted::Agent(agent) => register_built(kit, declared, *agent),
            agents::Scripted::RoutedChannel(agent) => register_built(kit, declared, *agent),
            agents::Scripted::RoutedAgent(agent) => register_built(kit, declared, *agent),
        }
    } else {
        register_scripted(kit, declared, ScriptedChannel::new(channel, run)?, channel)
    };
    registered.map_err(|error| format!("register {channel}: {error}"))
}

/// A change of a channel's speech output the scenario names: its mute or
/// its unmute.
async fn output_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let (room, channel) = (room_id(spec)?, channel_id(spec)?);
    let organization_id = organization_id(spec);
    let kit = run.kit();
    let outcome = if name == "mute_output" {
        let options = MuteOutputOptions { organization_id };
        kit.mute_output(&room, &channel, options).await
    } else {
        let options = UnmuteOutputOptions { organization_id };
        kit.unmute_output(&room, &channel, options).await
    };
    Ok(finish(run, name, outcome, dump))
}

/// A provider's report the scenario names: a delivery status, or a
/// webhook read into its metadata.
async fn status_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let organization_id = organization_id(spec);
    let kit = run.kit();
    let outcome = if name == "process_delivery_status" {
        let status = field::<DeliveryStatus>(spec, "status")?;
        let options = ProcessDeliveryStatusOptions { organization_id };
        kit.process_delivery_status(status, options).await
    } else {
        let (meta, channel) = (field::<WebhookMeta>(spec, "meta")?, channel_id(spec)?);
        let options = ProcessWebhookOptions { organization_id };
        kit.process_webhook(meta, &channel, options).await
    };
    Ok(finish(run, name, outcome, |()| Value::Null))
}

/// A room hook's call the scenario names: its addition or its removal.
async fn room_hook_call(
    run: &std::sync::Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let room = room_id(spec)?;
    if name == "add_room_hook" {
        let added = add_room_hook(run, &room, spec)?.await;
        return Ok(finish(run, name, added, |()| Value::Null));
    }
    let hook = field::<String>(spec, "name")?;
    let options = RemoveRoomHookOptions {
        organization_id: organization_id(spec),
    };
    let removed = run.kit().remove_room_hook(&room, &hook, options).await;
    Ok(finish(run, name, removed, |removed| Value::Bool(*removed)))
}

fn room_hook_options(spec: &Value, hook: &Value) -> Result<AddRoomHookOptions, Unreadable> {
    let defaults = AddRoomHookOptions::default();
    Ok(AddRoomHookOptions {
        priority: optional(hook, "priority")?.unwrap_or(defaults.priority),
        name: hook["name"].as_str().unwrap_or_default().to_owned(),
        fail_closed: optional(hook, "fail_closed")?.unwrap_or(defaults.fail_closed),
        needs_lock: optional(hook, "needs_lock")?.unwrap_or(defaults.needs_lock),
        organization_id: organization_id(spec),
    })
}

/// Adds the hook `spec` describes for the room `room` alone: a room's hook
/// declares no filter and keeps the default timeout.
fn add_room_hook(
    run: &std::sync::Arc<Run>,
    room: &RoomId,
    spec: &Value,
) -> Result<impl Future<Output = Result<(), RoomKitError>>, Unreadable> {
    let hook = &spec["hook"];
    let trigger: HookTrigger = field(hook, "trigger")?;
    let execution = optional(hook, "execution")?.unwrap_or(HookOptions::default().execution);
    let options = room_hook_options(spec, hook)?;
    let (kit, room) = (run.kit_of(spec)?, room.clone());
    let router = hook
        .get("router")
        .map(|router| crate::routing_calls::router(run, router))
        .transpose()?;
    let (tool, event) = (
        trigger
            .is_tool_trigger()
            .then(|| agents::tool_hook_handler(hook, run)),
        hook_handler(hook, run),
    );
    let status = payload_hook_handler::<StatusEntry>(hook, run, "status_entry");
    let feedback = payload_hook_handler::<Observation>(hook, run, "observation");
    let input = crate::input_calls::input_hook_handler(hook, run);
    let generation = turn_hook_handler::<AiGenerationEvent>(hook, run);
    let tool_round = turn_hook_handler::<ToolRoundEvent>(hook, run);
    let response = turn_hook_handler::<AiResponseEvent>(hook, run);
    let thinking = turn_hook_handler::<ThinkingEvent>(hook, run);
    let plan = turn_hook_handler::<PlanUpdatedEvent>(hook, run);
    let speak = turn_hook_handler::<roomkit_ai::SpeakDecisionEvent>(hook, run);
    let thought = turn_hook_handler::<roomkit_ai::ThoughtEvent>(hook, run);
    let speak_queue = turn_hook_handler::<roomkit::SpeakQueueEvent>(hook, run);
    let decision = turn_hook_handler::<roomkit::DispatchDecisionEvent>(hook, run);
    let trace = payload_hook_handler::<roomkit::model::ProtocolTrace>(hook, run, "trace");
    Ok(async move {
        if let Some(router) = router {
            let added = kit.add_room_hook(&room, trigger, execution, router.as_hook(), options);
            return added.await.map(drop);
        }
        if let Some(result) = crate::realtime_session::hooks::add_room(
            run, &kit, &room, hook, trigger, execution, &options,
        )
        .await
        {
            return result;
        }
        macro_rules! add {
            ($handler:expr) => {
                kit.add_room_hook(&room, trigger, execution, $handler, options)
                    .await
            };
        }
        let added = match (tool, trigger) {
            (Some(tool), _) => add!(tool),
            (None, HookTrigger::OnStatusPosted) => add!(status),
            (None, HookTrigger::OnFeedback) => add!(feedback),
            (None, HookTrigger::OnUserInputRequired) => add!(input),
            (None, HookTrigger::BeforeAiGeneration) => add!(generation),
            (None, HookTrigger::AfterToolRound) => add!(tool_round),
            (None, HookTrigger::OnAiResponse) => add!(response),
            (None, HookTrigger::OnSpeakDecision) => add!(speak),
            (None, HookTrigger::OnThought) => add!(thought),
            (None, HookTrigger::OnPlanUpdated) => add!(plan),
            (None, HookTrigger::OnAiThinking) => add!(thinking),
            (None, HookTrigger::OnSpeakQueue) => add!(speak_queue),
            (None, HookTrigger::OnProtocolTrace) => add!(trace),
            (None, HookTrigger::OnDispatchDecision) => add!(decision),
            (None, _) => add!(event),
        };
        added.map(drop)
    })
}

/// Registers the hook a scenario describes.
pub(crate) fn register_hook(
    run: &std::sync::Arc<Run>,
    hook: &Value,
) -> Result<Result<(), RoomKitError>, Unreadable> {
    let trigger: HookTrigger = field(hook, "trigger")?;
    let defaults = HookOptions::default();
    let options = HookOptions {
        execution: optional(hook, "execution")?.unwrap_or(defaults.execution),
        priority: optional(hook, "priority")?.unwrap_or(defaults.priority),
        name: hook["name"].as_str().unwrap_or_default().to_owned(),
        timeout: optional::<u64>(hook, "timeout_ms")?
            .map_or(defaults.timeout, Duration::from_millis),
        channel_types: optional::<BTreeSet<ChannelType>>(hook, "channel_types")?,
        channel_ids: optional::<BTreeSet<ChannelId>>(hook, "channel_ids")?,
        directions: optional::<BTreeSet<EventDirection>>(hook, "directions")?,
        fail_closed: optional(hook, "fail_closed")?.unwrap_or(defaults.fail_closed),
        needs_lock: optional(hook, "needs_lock")?.unwrap_or(defaults.needs_lock),
        ..defaults
    };
    let kit = run.kit();
    if let Some(router) = hook.get("router") {
        let router = crate::routing_calls::router(run, router)?;
        return Ok(kit.hook(trigger, router.as_hook(), options).map(drop));
    }
    macro_rules! attach {
        ($handler:expr) => {
            kit.hook(trigger, $handler, options.clone())
        };
    }
    if let Some(result) = crate::realtime_session::hooks::register!(run, hook, trigger, attach) {
        return Ok(result.map(drop));
    }
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only triggers with a dedicated payload override the common room event handler"
    )]
    let registered = match trigger {
        _ if trigger.is_tool_trigger() => {
            kit.hook(trigger, agents::tool_hook_handler(hook, run), options)
        }
        HookTrigger::OnSessionStarted => {
            kit.hook(trigger, session_hook_handler(hook, run), options)
        }
        HookTrigger::OnDeliveryStatus => kit.hook(trigger, status_hook_handler(hook, run), options),
        HookTrigger::OnStatusPosted => {
            let handler = payload_hook_handler::<StatusEntry>(hook, run, "status_entry");
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnFeedback => {
            let handler = payload_hook_handler::<Observation>(hook, run, "observation");
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnUserInputRequired => {
            let handler = crate::input_calls::input_hook_handler(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::BeforeAiGeneration => {
            let handler = turn_hook_handler::<AiGenerationEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::AfterToolRound => {
            let handler = turn_hook_handler::<ToolRoundEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnAiResponse => {
            let handler = turn_hook_handler::<AiResponseEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnSpeakQueue => {
            let handler = turn_hook_handler::<roomkit::SpeakQueueEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnProtocolTrace => {
            let handler = payload_hook_handler::<roomkit::model::ProtocolTrace>(hook, run, "trace");
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnDispatchDecision => {
            let handler = turn_hook_handler::<roomkit::DispatchDecisionEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnSpeakDecision => {
            let handler = turn_hook_handler::<roomkit_ai::SpeakDecisionEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnThought => {
            let handler = turn_hook_handler::<roomkit_ai::ThoughtEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnPlanUpdated => {
            let handler = turn_hook_handler::<PlanUpdatedEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        HookTrigger::OnAiThinking => {
            let handler = turn_hook_handler::<ThinkingEvent>(hook, run);
            kit.hook(trigger, handler, options)
        }
        _ => kit.hook(trigger, hook_handler(hook, run), options),
    };
    Ok(registered.map(drop))
}
