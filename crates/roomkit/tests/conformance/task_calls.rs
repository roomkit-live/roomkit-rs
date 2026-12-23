//! The kit's calls of task delegation, the status bus, the turn's host and
//! a room's observations (roomkit-specs `conformance/README.md`, "Calls on
//! the status bus, a room's observations and the turn's host"), made on the
//! tokio runtime, and the hooks whose payload is a status entry or an
//! observation.
//!
//! `status.post` is the bus's `post_async`, which returns once the bus's
//! subscribers ran, and with `wait: false` its `post`, which returns without
//! waiting for them; `status.subscribe` subscribes a callback of the
//! scenario's, which records each entry it is handed under its name
//! (`expect.status_subscribers`), then holds at its gate. A call `host.<verb>` is a verb of the turn's host, made
//! by an action of a scripted intelligence channel's turn: one made where
//! no turn's host is cannot be read.

use std::sync::{Arc, Weak};

use roomkit::model::hook::AllowOptions;
use roomkit::model::{
    ChannelId, EventContent, HookResult, Metadata, Observation, RoomContext, RoomId,
};
use roomkit::orchestration::{
    HasCompletedOptions, PostAsyncOptions, PostOptions, RecentOptions, RecentTextOptions,
    StatusCallback, StatusEntry, StatusLevel,
};
use roomkit::tasks::DelegatedTask;
use roomkit::{
    CancelTaskOptions, DelegateOptions, HookError, ListObservationsOptions, ListTasksOptions,
    PostStatusOptions, SetupBackgroundOptions, StartTaskOptions, SubmitFeedbackOptions, TurnHost,
    UpdateRoomMetadataOptions, current_turn_host,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::calls::{Called, Unreadable, dump, field, finish, optional, send_event_options};
use crate::run::{Run, Scope, lock};
use crate::scripted::perform;
use crate::templates::complete_observation;

/// The framework events of the Level 2 features the suite exercises: the
/// status bus's (RFC §19.8) and a feedback's (RFC §15.9).
pub(crate) const LEVEL_2_EVENTS: [&str; 2] = ["status_posted", "feedback"];

const STATUS: &[&str] = &["agent_id", "action", "status", "detail", "metadata"];

/// Each call's arguments, beside `call` and `organization_id`; `None` for
/// a call this module does not make.
pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "status.post" => &["agent_id", "action", "status", "detail", "metadata", "wait"],
        "host.post_status" => STATUS,
        "status.recent" => &["n", "agent_id", "status"],
        "status.recent_text" => &["n"],
        "status.subscribe" => &["subscriber", "gate"],
        "status.unsubscribe" => &["subscriber"],
        "update_room_metadata" | "host.update_room_metadata" => &["room_id", "metadata"],
        "submit_feedback" => &[
            "room_id",
            "rating",
            "event_id",
            "channel_id",
            "comment",
            "dimension",
            "metadata",
        ],
        "list_observations" => &["room_id"],
        "list_tasks" => &["room_id", "status"],
        "delegate" => &[
            "room_id",
            "agent_id",
            "task",
            "wait",
            "context",
            "share_channels",
            "notify",
            "post_status",
            "brief",
            "conversation",
            "hand_back",
            "require_structured_result",
            "max_result_retries",
            "max_result_chars",
            "images",
            "on_complete",
        ],
        "task.wait" | "cancel_task" => &["task_id"],
        "host.wait_task" => &["task_id", "timeout_ms"],
        "start_task" => &["room_id", "agent_id", "task", "hand_back"],
        "setup_background" => &["agent_id", "worker", "hand_back"],
        "setup_task_tools" | "status.has_completed" => &["agent_id"],
        "host.send_event" => &[
            "room_id",
            "channel_id",
            "content",
            "event_type",
            "participant_id",
            "visibility",
            "response_visibility",
            "addressed_to",
            "parent_event_id",
            "idempotency_key",
            "metadata",
            "chain_depth",
            "standalone",
        ],
        "host.add_observation" => &["observation"],
        "host.delegate" => &[
            "room_id",
            "agent_id",
            "task",
            "context",
            "share_channels",
            "notify",
            "post_status",
            "brief",
            "conversation",
            "hand_back",
        ],
        "host.room_tasks" | "host.room_context" | "task_runner.close" => &[],
        _ => return None,
    })
}

/// Whether this module makes the call `call`, or the `delegate_task` tool
/// kit's, which a task's call does.
pub(crate) fn handles(call: &str) -> bool {
    arguments(call).is_some() || crate::delegate_calls::handles(call)
}

fn organization_id(spec: &Value) -> Option<String> {
    spec.get("organization_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// The bus's `post_async`, or with `wait: false` its `post` (README,
/// `status.post`).
async fn status_post(run: &Run, spec: &Value) -> Result<StatusEntry, Unreadable> {
    let (detail, metadata) = (
        optional(spec, "detail")?.unwrap_or_default(),
        optional(spec, "metadata")?,
    );
    let (agent, action, status) = status(spec)?;
    let bus = run.kit().status_bus();
    if optional::<bool>(spec, "wait")? == Some(false) {
        return Ok(bus.post(agent, action, status, PostOptions { detail, metadata }));
    }
    let options = PostAsyncOptions { detail, metadata };
    Ok(bus.post_async(agent, action, status, options).await)
}

/// The bus's `subscribe` of a callback recording each entry it is handed
/// under the subscriber's name, then holding at its gate (README,
/// `status.subscribe`).
async fn status_subscribe(run: &Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let name = field::<String>(spec, "subscriber")?;
    let gate = optional::<String>(spec, "gate")?;
    if lock(&run.status_callbacks).contains_key(&name) {
        return Err(format!(
            "status.subscribe: subscriber {name} subscribed already"
        ));
    }
    run.record_status_subscriber(&name, None);
    let recorder = Arc::downgrade(run);
    let subscriber = name.clone();
    let callback: StatusCallback = Arc::new(move |entry: StatusEntry| {
        let (recorder, subscriber, gate) =
            (Weak::clone(&recorder), subscriber.clone(), gate.clone());
        Box::pin(async move {
            let Some(run) = recorder.upgrade() else {
                return;
            };
            run.record_status_subscriber(&subscriber, Some(dump(&entry)));
            if let Some(gate) = gate {
                run.gates.hold(&gate).await;
            }
        })
    });
    lock(&run.status_callbacks).insert(name, Arc::clone(&callback));
    run.kit().status_bus().subscribe(callback).await;
    Ok(Ok(Value::Null))
}

/// Makes the call `spec` names, its references already resolved; returns
/// its outcome and, for one that returns an event, the event's id.
pub(crate) async fn call(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    if crate::delegate_calls::handles(name) {
        return crate::delegate_calls::call(run, name, spec).await;
    }
    let kit = run.kit();
    let room = || field::<RoomId>(spec, "room_id");
    Ok(match name {
        "status.post" => (Ok(dump(&status_post(run, spec).await?)), None),
        "status.subscribe" => (status_subscribe(run, spec).await?, None),
        "status.unsubscribe" => {
            let name = field::<String>(spec, "subscriber")?;
            let callback = lock(&run.status_callbacks)
                .get(&name)
                .cloned()
                .ok_or_else(|| format!("status.unsubscribe: no subscriber {name}"))?;
            kit.status_bus().unsubscribe(callback).await;
            (Ok(Value::Null), None)
        }
        "status.has_completed" => {
            let options = HasCompletedOptions {
                agent_id: optional::<Option<String>>(spec, "agent_id")?.flatten(),
            };
            let completed = kit.status_bus().has_completed(options).await;
            (Ok(Value::Bool(completed)), None)
        }
        "status.recent" => {
            let options = RecentOptions {
                n: optional(spec, "n")?.unwrap_or(RecentOptions::default().n),
                agent_id: optional(spec, "agent_id")?,
                status: optional(spec, "status")?,
            };
            (Ok(dump(&kit.status_bus().recent(options).await)), None)
        }
        "status.recent_text" => {
            let options = RecentTextOptions {
                n: optional(spec, "n")?.unwrap_or(RecentTextOptions::default().n),
            };
            let text = kit.status_bus().recent_text(options).await;
            (Ok(Value::String(text)), None)
        }
        "update_room_metadata" => {
            let options = UpdateRoomMetadataOptions {
                organization_id: organization_id(spec),
            };
            let metadata: Metadata = field(spec, "metadata")?;
            let outcome = kit.update_room_metadata(&room()?, metadata, options).await;
            (finish(run, name, outcome, dump), None)
        }
        "submit_feedback" => {
            let defaults = SubmitFeedbackOptions::default();
            let options = SubmitFeedbackOptions {
                event_id: optional(spec, "event_id")?,
                channel_id: optional(spec, "channel_id")?,
                comment: optional(spec, "comment")?.unwrap_or(defaults.comment),
                dimension: optional(spec, "dimension")?.unwrap_or(defaults.dimension),
                metadata: optional(spec, "metadata")?,
                organization_id: organization_id(spec),
            };
            let rating: f64 = field(spec, "rating")?;
            let outcome = kit.submit_feedback(&room()?, rating, options).await;
            (finish(run, name, outcome, |()| Value::Null), None)
        }
        "list_observations" => {
            let options = ListObservationsOptions {
                organization_id: organization_id(spec),
            };
            let outcome = kit.list_observations(&room()?, options).await;
            (finish(run, name, outcome, dump), None)
        }
        "list_tasks" => {
            let options = ListTasksOptions {
                status: optional(spec, "status")?,
                organization_id: organization_id(spec),
            };
            let outcome = kit.list_tasks(&room()?, options).await;
            (finish(run, name, outcome, dump), None)
        }
        "delegate" => delegate(run, spec).await?,
        "start_task" => start_task(run, spec).await?,
        "setup_background" | "setup_task_tools" => setup_tools(run, name, spec)?,
        "task.wait" | "task_runner.close" | "cancel_task" => task_call(run, name, spec).await?,
        verb => host_call(run, verb, spec).await?,
    })
}

/// A call on a task the run delegated, or on the kit's task runner: its
/// wait, its cancel, the runner's own close (the kit left open).
async fn task_call(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let kit = run.kit();
    Ok(match name {
        "task.wait" => {
            let task_id: String = field(spec, "task_id")?;
            let task = lock(&run.tasks)
                .get(&task_id)
                .cloned()
                .ok_or_else(|| format!("no task {task_id:?} was delegated"))?;
            let outcome = task.wait(roomkit::tasks::WaitOptions::default()).await;
            (finish(run, name, outcome, dump), None)
        }
        "task_runner.close" => {
            kit.task_runner().close().await;
            (Ok(Value::Null), None)
        }
        _ => {
            let task_id: String = field(spec, "task_id")?;
            let options = CancelTaskOptions {
                organization_id: organization_id(spec),
            };
            let cancelled = kit.cancel_task(&task_id, options).await;
            (Ok(Value::Bool(cancelled)), None)
        }
    })
}

/// `delegate` with the scenario's keywords: the task, its label its id.
async fn delegate(run: &Arc<Run>, spec: &Value) -> Result<(Called, Option<String>), Unreadable> {
    let defaults = DelegateOptions::default();
    let options = DelegateOptions {
        wait: optional(spec, "wait")?.unwrap_or(defaults.wait),
        conversation: optional(spec, "conversation")?.unwrap_or(defaults.conversation),
        max_result_chars: optional(spec, "max_result_chars")?.unwrap_or(defaults.max_result_chars),
        context: optional(spec, "context")?,
        share_channels: optional(spec, "share_channels")?,
        notify: optional(spec, "notify")?,
        post_status: optional(spec, "post_status")?.unwrap_or(defaults.post_status),
        brief: optional(spec, "brief")?,
        hand_back: optional(spec, "hand_back")?.unwrap_or(defaults.hand_back),
        require_structured_result: optional(spec, "require_structured_result")?
            .unwrap_or(defaults.require_structured_result),
        max_result_retries: optional(spec, "max_result_retries")?
            .unwrap_or(defaults.max_result_retries),
        organization_id: organization_id(spec),
        images: optional(spec, "images")?.unwrap_or_default(),
        on_complete: crate::task_runner::completion_callback(run, &spec["on_complete"]),
        ..DelegateOptions::default()
    };
    let (room, agent, task): (RoomId, ChannelId, String) = (
        field(spec, "room_id")?,
        field(spec, "agent_id")?,
        field(spec, "task")?,
    );
    let outcome = run.kit().delegate(&room, &agent, task, options).await;
    let id = outcome.as_ref().ok().map(|task| task.id.clone());
    if let Ok(task) = &outcome {
        lock(&run.tasks).insert(task.id.clone(), task.clone());
    }
    Ok((finish(run, "delegate", outcome, task_record), id))
}

/// `setup_background` or `setup_task_tools` on the scenario's agent.
fn setup_tools(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let kit = run.kit();
    let agent: ChannelId = field(spec, "agent_id")?;
    let outcome = if name == "setup_background" {
        let defaults = SetupBackgroundOptions::default();
        let options = SetupBackgroundOptions {
            worker: optional(spec, "worker")?,
            hand_back: optional(spec, "hand_back")?.unwrap_or(defaults.hand_back),
        };
        kit.setup_background(&agent, options)
    } else {
        kit.setup_task_tools(&agent)
    };
    Ok((finish(run, name, outcome, |()| Value::Null), None))
}

/// `start_task` with the scenario's keywords: the task, its label its id.
async fn start_task(run: &Arc<Run>, spec: &Value) -> Result<(Called, Option<String>), Unreadable> {
    let options = StartTaskOptions {
        hand_back: optional(spec, "hand_back")?,
        organization_id: organization_id(spec),
    };
    let (room, agent, task): (RoomId, ChannelId, String) = (
        field(spec, "room_id")?,
        field(spec, "agent_id")?,
        field(spec, "task")?,
    );
    let outcome = run.kit().start_task(&room, &agent, task, options).await;
    let id = outcome.as_ref().ok().map(|task| task.id.clone());
    if let Ok(task) = &outcome {
        lock(&run.tasks).insert(task.id.clone(), task.clone());
    }
    Ok((finish(run, "start_task", outcome, task_record), id))
}

/// A task as the suite reads it (README, "Calls").
fn task_record(task: &DelegatedTask) -> Value {
    json!({
        "id": task.id,
        "child_room_id": task.child_room_id,
        "parent_room_id": task.parent_room_id,
        "agent_id": task.agent_id,
        "task": task.task,
        "brief": task.brief,
        "description": task.description,
        "hand_back": task.hand_back,
        "status": task.status(),
        "result": task.result(),
    })
}

/// A verb of the turn's host the current code runs within.
async fn host_call(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    let host: TurnHost =
        current_turn_host().ok_or_else(|| format!("{name} is made outside a turn"))?;
    let room = || field::<RoomId>(spec, "room_id");
    Ok(match name {
        "host.send_event" => {
            let channel: ChannelId = field(spec, "channel_id")?;
            let content: EventContent = field(spec, "content")?;
            let options = send_event_options(spec)?;
            let outcome = host.send_event(&room()?, &channel, content, options).await;
            let called = finish(run, name, outcome, dump);
            let id = called
                .as_ref()
                .ok()
                .and_then(|event| event.get("id"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            (called, id)
        }
        "host.post_status" => {
            let options = PostStatusOptions {
                detail: optional(spec, "detail")?.unwrap_or_default(),
                metadata: optional(spec, "metadata")?,
            };
            let (agent, action, status) = status(spec)?;
            let outcome = host.post_status(agent, action, status, options).await;
            (finish(run, name, outcome, |()| Value::Null), None)
        }
        "host.update_room_metadata" => {
            let options = UpdateRoomMetadataOptions {
                organization_id: organization_id(spec),
            };
            let metadata: Metadata = field(spec, "metadata")?;
            let outcome = host.update_room_metadata(&room()?, metadata, options).await;
            (finish(run, name, outcome, dump), None)
        }
        "host.add_observation" => {
            let template = &spec["observation"];
            let (room_id, channel_id) = (
                template["room_id"].as_str().unwrap_or_default(),
                template["channel_id"].as_str().unwrap_or_default(),
            );
            let observation: Observation =
                serde_json::from_value(complete_observation(template, room_id, channel_id))
                    .map_err(|error| format!("observation: {error}"))?;
            let outcome = host.add_observation(observation).await;
            (finish(run, name, outcome, |()| Value::Null), None)
        }
        "host.delegate" => {
            let defaults = DelegateOptions::default();
            let options = DelegateOptions {
                context: optional(spec, "context")?,
                conversation: optional(spec, "conversation")?.unwrap_or(defaults.conversation),
                share_channels: optional(spec, "share_channels")?,
                notify: optional(spec, "notify")?,
                post_status: optional(spec, "post_status")?.unwrap_or(defaults.post_status),
                brief: optional(spec, "brief")?,
                hand_back: optional(spec, "hand_back")?.unwrap_or(defaults.hand_back),
                ..DelegateOptions::default()
            };
            let (agent, task): (ChannelId, String) =
                (field(spec, "agent_id")?, field(spec, "task")?);
            let outcome = host.delegate(&room()?, &agent, task, options).await;
            let id = outcome.as_ref().ok().cloned();
            (
                finish(run, name, outcome, |id| Value::from(id.as_str())),
                id,
            )
        }
        "host.wait_task" => {
            let task_id: String = field(spec, "task_id")?;
            let timeout_ms: Option<u64> = optional(spec, "timeout_ms")?;
            let options = roomkit::WaitTaskOptions {
                timeout: timeout_ms.map(std::time::Duration::from_millis),
            };
            let outcome = host.wait_task(&task_id, options).await;
            (
                finish(run, name, outcome, |result| waited(result.as_ref())),
                None,
            )
        }
        "host.room_tasks" => {
            let outcome = host.room_tasks().await;
            (finish(run, name, outcome, dump), None)
        }
        "host.room_context" => {
            let outcome = host.room_context().await;
            (finish(run, name, outcome, dump), None)
        }
        other => return Err(format!("no call {other}")),
    })
}

/// A waited task's failure keeps its recorded kind, message and attributes.
fn waited(result: Option<&roomkit::tasks::DelegatedTaskResult>) -> Value {
    result.map_or(Value::Null, |result| {
        let exception = result.exception.as_ref().map(|failure| {
            json!({"kind": failure.error_type, "message": failure.message, "attributes": failure.attributes})
        });
        json!({"result": result, "exception": exception})
    })
}

/// A status call's agent, action and level.
fn status(spec: &Value) -> Result<(String, String, StatusLevel), Unreadable> {
    Ok((
        field(spec, "agent_id")?,
        field(spec, "action")?,
        field(spec, "status")?,
    ))
}

/// What a scripted hook whose payload is no event gives.
type PayloadHookFuture<P> =
    std::pin::Pin<Box<dyn Future<Output = Result<HookResult<P>, HookError>> + Send>>;

/// The handler of the scripted hook `spec` whose payload `P` is no event,
/// a status entry or an observation: it records its call, the payload
/// under `member` (README, "Expectations"), then reacts.
pub(crate) fn payload_hook_handler<P: Serialize + Send + 'static>(
    spec: &Value,
    run: &Arc<Run>,
    member: &'static str,
) -> impl Fn(P, RoomContext) -> PayloadHookFuture<P> + Send + Sync + 'static {
    let reactions = Arc::new(crate::scripted::Reactions::new(spec.get("reactions")));
    let name = crate::scripted::recorded_name(spec);
    let trigger = spec["trigger"].as_str().unwrap_or_default().to_owned();
    let run = Arc::downgrade(run);
    move |payload: P, context: RoomContext| {
        let reactions = Arc::clone(&reactions);
        let (name, trigger, run) = (name.clone(), trigger.clone(), Weak::clone(&run));
        let payload = serde_json::to_value(&payload).unwrap_or_default();
        let payload = if member == "trace" {
            crate::protocol_trace::record(payload)
        } else {
            payload
        };
        Box::pin(async move {
            let allow = HookResult::allow(AllowOptions::default());
            let Some(run) = run.upgrade() else {
                return Ok(allow);
            };
            let room_id = context.room.id.to_string();
            run.record_payload_hook(&name, &trigger, &room_id, member, payload, None);
            if let Some(reaction) = reactions.pick(&json!({ "room_id": room_id })) {
                perform(&run, &reaction, &Scope::in_room(&room_id)).await?;
            }
            Ok(allow)
        })
    }
}
