//! The `delegate_task` tool kit (roomkit-specs `conformance/README.md`,
//! "Calls"; RFC §23.4): `delegate_handler` builds the implementation's
//! `DelegateHandler` under a name the later calls use; `setup_delegation`
//! serves the tool on an agent, whose model then calls it; `delegate.handle`
//! is the handler's own call, its `as` label naming the task's id.

use std::sync::Arc;

use roomkit::model::{ChannelId, Metadata, RoomId};
use roomkit::tasks::{CompletedTaskCache, DelegateHandler, DelegateHandlerOptions, PutOptions};
use roomkit_ai::tasks::{SetupDelegationOptions, build_delegate_tool, setup_delegation};
use serde_json::Value;

use crate::calls::{Called, Unreadable, dump, field, finish, optional};
use crate::run::{Run, lock};

/// The arguments of the calls, for the shape check.
pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "delegate_handler" => Some(&[
            "handler",
            "notify",
            "default_share_channels",
            "cache",
            "serialize_per_room",
            "max_conversation",
            "max_result_chars",
            "wait_in_task_rooms",
        ]),
        "setup_delegation" => Some(&["agent_id", "handler", "targets"]),
        "setup_realtime_delegation" => Some(&["channel_id", "handler", "targets"]),
        "delegate.handle" => Some(&["handler", "room_id", "calling_agent_id", "arguments"]),
        "task_cache.put" => Some(&[
            "handler", "room_id", "agent_id", "task", "result", "context",
        ]),
        _ => None,
    }
}

/// Whether this module makes the call `name`.
pub(crate) fn handles(name: &str) -> bool {
    arguments(name).is_some()
}

/// The handler the run keeps under the name the call's `handler` gives.
fn handler(run: &Run, spec: &Value) -> Result<DelegateHandler<crate::Store>, Unreadable> {
    let name = field::<String>(spec, "handler")?;
    lock(&run.delegate_handlers)
        .get(&name)
        .cloned()
        .ok_or_else(|| format!("no delegate handler {name:?}"))
}

/// Makes the call `name`; returns its outcome and, for a call on the
/// handler, the id of the task it names.
pub(crate) async fn call(
    run: &Arc<Run>,
    name: &str,
    spec: &Value,
) -> Result<(Called, Option<String>), Unreadable> {
    Ok(match name {
        "delegate_handler" => {
            let defaults = DelegateHandlerOptions::<crate::Store>::default();
            let named = field::<String>(spec, "handler")?;
            let cache = optional::<bool>(spec, "cache")?
                .unwrap_or_default()
                .then(CompletedTaskCache::default);
            if let Some(cache) = &cache {
                // Its time to live and its bound on the scenario's clock
                // (README, `virtual_clock`).
                if let Some(clock) = &run.clock {
                    roomkit::testing::set_cache_clock(
                        cache,
                        Arc::<crate::clock::VirtualClock>::clone(clock),
                    );
                }
                lock(&run.delegate_caches).insert(named.clone(), cache.clone());
            }
            let options = DelegateHandlerOptions {
                notify: optional(spec, "notify")?,
                default_share_channels: optional(spec, "default_share_channels")?,
                cache,
                serialize_per_room: optional(spec, "serialize_per_room")?
                    .unwrap_or(defaults.serialize_per_room),
                max_conversation: optional(spec, "max_conversation")?
                    .unwrap_or(defaults.max_conversation),
                max_result_chars: optional(spec, "max_result_chars")?
                    .unwrap_or(defaults.max_result_chars),
                wait_in_task_rooms: optional(spec, "wait_in_task_rooms")?
                    .unwrap_or(defaults.wait_in_task_rooms),
                ..defaults
            };
            let built = DelegateHandler::new(run.kit(), options);
            lock(&run.delegate_handlers).insert(named, built);
            (Ok(Value::Null), None)
        }
        "setup_delegation" => {
            let agent = field::<ChannelId>(spec, "agent_id")?;
            let targets: Option<Vec<(String, Option<String>)>> = optional(spec, "targets")?;
            let options = SetupDelegationOptions {
                tool: targets.map(|targets| build_delegate_tool(&targets)),
            };
            let outcome = setup_delegation(agent, &handler(run, spec)?, options);
            (finish(run, name, outcome, |()| Value::Null), None)
        }
        "setup_realtime_delegation" => {
            let id = field::<String>(spec, "channel_id")?;
            let fixture = lock(&run.voice_channels)
                .get(&(spec["kit"].as_str().map(str::to_owned), id.clone()))
                .cloned()
                .ok_or_else(|| format!("no scripted realtime channel {id}"))?;
            let targets: Option<Vec<(String, Option<String>)>> = optional(spec, "targets")?;
            let options = roomkit_realtime::tasks::SetupRealtimeDelegationOptions {
                tool: targets.map(|t| build_delegate_tool(&t)),
            };
            let outcome = roomkit_realtime::tasks::setup_realtime_delegation(
                &fixture.channel,
                &handler(run, spec)?,
                options,
            );
            (finish(run, name, outcome, |()| Value::Null), None)
        }
        "task_cache.put" => {
            let named = field::<String>(spec, "handler")?;
            let cache = lock(&run.delegate_caches)
                .get(&named)
                .cloned()
                .ok_or_else(|| format!("handler {named:?} was made with no cache"))?;
            let (room, agent, task): (RoomId, ChannelId, String) = (
                field(spec, "room_id")?,
                field(spec, "agent_id")?,
                field(spec, "task")?,
            );
            let result: Metadata = field(spec, "result")?;
            let options = PutOptions {
                context: optional(spec, "context")?,
            };
            cache.put(&room, &agent, &task, result, options);
            (Ok(Value::Null), None)
        }
        _ => {
            let (room, calling): (RoomId, ChannelId) =
                (field(spec, "room_id")?, field(spec, "calling_agent_id")?);
            let arguments: Metadata = field(spec, "arguments")?;
            let outcome = handler(run, spec)?
                .handle(&room, &calling, &arguments)
                .await;
            let id = outcome.as_ref().ok().and_then(|answer| {
                answer
                    .get("task_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
            (finish(run, name, outcome, dump), id)
        }
    })
}
