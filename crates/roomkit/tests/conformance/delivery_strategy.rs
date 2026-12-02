//! The kit's own delivery strategy, a `deliver` call's own one, the
//! scripted strategy, and the reads of the kit's in-memory delivery backend
//! (roomkit-specs `conformance/README.md`, "Setup", `kit.delivery_strategy`;
//! "Calls", `deliver`, `delivery_backend.get_queue_depth` and
//! `delivery_backend.dequeue`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::DeliveryOutcome;
use roomkit::{
    DeliveryContext, DeliveryStrategy, DequeueOptions, Immediate, Queued, QueuedOptions,
    RoomKitError, RoomKitOptions, WaitForIdle, WaitForIdleOptions,
};
use serde_json::{Value, json};

use crate::calls::{Called, Unreadable, optional};
use crate::run::Run;

/// The members of `setup.kit.delivery_strategy`.
pub(crate) const STRATEGY: &[&str] = &["kind", "buffer_ms", "playback_timeout_ms", "separator"];
/// The kinds `setup.kit.delivery_strategy` names.
pub(crate) const KINDS: &[&str] = &["wait_for_idle", "queued", "scripted"];
/// The worker the backend's reads claim its items for.
const WORKER_ID: &str = "conformance-reader";

type Strategy = Arc<dyn DeliveryStrategy<crate::Store>>;

/// A custom strategy (RFC §22.1): it delivers the request as [`Immediate`]
/// does, then returns no outcome.
struct Scripted;

impl DeliveryStrategy<crate::Store> for Scripted {
    fn deliver(
        &self,
        ctx: DeliveryContext<crate::Store>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<DeliveryOutcome>, RoomKitError>> + Send + '_>>
    {
        Box::pin(async move {
            DeliveryStrategy::<crate::Store>::deliver(&Immediate, ctx).await?;
            Ok(None)
        })
    }
}

/// The implementation's strategy `kind` names, built with `spec`'s bounds
/// and separator, each the default when absent.
fn built_in(kind: &str, spec: &Value) -> Result<Strategy, Unreadable> {
    let millis = |key: &str| -> Result<Option<Duration>, Unreadable> {
        Ok(optional::<u64>(spec, key)?.map(Duration::from_millis))
    };
    let (buffer, playback_timeout) = (millis("buffer_ms")?, millis("playback_timeout_ms")?);
    Ok(match kind {
        "immediate" => Arc::new(Immediate),
        "wait_for_idle" => {
            let defaults = WaitForIdleOptions::default();
            Arc::new(WaitForIdle::new(WaitForIdleOptions {
                buffer: buffer.unwrap_or(defaults.buffer),
                playback_timeout: playback_timeout.unwrap_or(defaults.playback_timeout),
            }))
        }
        "queued" => {
            let defaults = QueuedOptions::default();
            Arc::new(Queued::new(QueuedOptions {
                buffer: buffer.unwrap_or(defaults.buffer),
                playback_timeout: playback_timeout.unwrap_or(defaults.playback_timeout),
                separator: optional(spec, "separator")?.unwrap_or(defaults.separator),
            }))
        }
        other => return Err(format!("strategy {other}: no such strategy")),
    })
}

/// The kit's own strategy `spec` names (`setup.kit.delivery_strategy`).
fn kit_strategy(spec: &Value) -> Result<Strategy, Unreadable> {
    let kind = spec["kind"].as_str().unwrap_or_default();
    if kind == "scripted" {
        return Ok(Arc::new(Scripted));
    }
    built_in(kind, spec)
}

/// `options` with the kit's delivery backend and its own strategy, those
/// `setup.kit` names (README, "Setup"), the shape check having read the
/// strategy first ([`setup_shape`]).
pub(crate) fn kit_delivery(
    mut options: RoomKitOptions<crate::Store>,
    kit: &Value,
    backend: Option<roomkit::InMemoryDeliveryBackend>,
) -> RoomKitOptions<crate::Store> {
    if let Some(backend) = backend {
        options.delivery_backend = Some(
            if kit["delivery_backend"]["redelivers_acknowledged"] == true {
                Arc::new(crate::redelivering_queue::RedeliveringQueue::new(backend))
            } else {
                Arc::new(backend)
            },
        );
    }
    options.delivery_strategy = kit
        .get("delivery_strategy")
        .and_then(|spec| kit_strategy(spec).ok());
    options
}

/// What this module reads of the setup: each process's `store`, `shared`
/// or `own` (README, `processes`), and `setup.kit.delivery_strategy`.
pub(crate) fn setup_shape(setup: &Value, found: &mut Vec<String>) {
    let processes = setup["processes"].as_array().into_iter().flatten();
    for (position, process) in processes.enumerate() {
        if !matches!(
            process.get("store").and_then(Value::as_str),
            None | Some("shared" | "own")
        ) {
            found.push(format!(
                "setup.processes[{position}].store: neither shared nor own"
            ));
        }
    }
    kit_shape(&setup["kit"]["delivery_strategy"], found);
}

/// `setup.kit.delivery_strategy`: its members, its kind, and its bounds
/// and separator as the strategy reads them.
fn kit_shape(spec: &Value, found: &mut Vec<String>) {
    if spec.is_null() {
        return;
    }
    crate::shape::members(spec, STRATEGY, "setup.kit.delivery_strategy", found);
    if !spec["kind"]
        .as_str()
        .is_some_and(|kind| KINDS.contains(&kind))
    {
        found.push("setup.kit.delivery_strategy.kind: not a kind of strategy".to_owned());
    } else if let Err(problem) = kit_strategy(spec) {
        found.push(format!("setup.kit.delivery_strategy: {problem}"));
    }
}

/// The members of this module's calls (README, "Calls").
pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    match call {
        "tool_context.read" | "delivery_backend.get_queue_depth" => Some(&[]),
        "delivery_backend.dequeue" => Some(&["batch_size", "timeout_ms"]),
        _ => None,
    }
}

/// What a `deliver` call passes as its strategy: the one it names, built
/// with its bounds and separator; `None`, the kit's own, when it names none.
pub(crate) fn call_strategy(spec: &Value) -> Result<Option<Strategy>, Unreadable> {
    optional::<String>(spec, "strategy")?
        .map(|kind| built_in(&kind, spec))
        .transpose()
}

/// The kit's in-memory delivery backend (`setup.kit.delivery_backend`),
/// read once the kit closed too.
fn backend(run: &Run) -> Result<Arc<dyn roomkit::DeliveryBackend<crate::Store>>, Unreadable> {
    run.kit()
        .delivery_backend()
        .ok_or_else(|| "the kit holds no in-memory delivery backend (setup.kit)".to_owned())
}

/// `delivery_backend.get_queue_depth`: how many items the backend holds
/// pending, those waiting out a retry included.
pub(crate) async fn queue_depth(run: &Arc<Run>) -> Result<Called, Unreadable> {
    let depth = backend(run)?
        .get_queue_depth()
        .await
        .map_err(|error| format!("get_queue_depth: {error}"))?;
    Ok(Ok(json!(depth)))
}

/// `delivery_backend.dequeue`: the items a worker of the runner's own
/// claims, each `{id, room_id, content}`.
pub(crate) async fn dequeue(run: &Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let options = DequeueOptions {
        batch_size: optional::<usize>(spec, "batch_size")?.unwrap_or(1),
        timeout: Duration::from_millis(optional::<u64>(spec, "timeout_ms")?.unwrap_or(5000)),
    };
    let backend = backend(run)?;
    let items = backend
        .dequeue(WORKER_ID, options)
        .await
        .map_err(|error| format!("dequeue: {error}"))?;
    Ok(Ok(items
        .into_iter()
        .map(|item| json!({"id": item.id, "room_id": item.room_id, "content": item.content}))
        .collect()))
}
