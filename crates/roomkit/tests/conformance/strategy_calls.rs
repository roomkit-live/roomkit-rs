//! Scripted strategies installed on a room (roomkit-specs
//! `conformance/README.md`, "Setup"; RFC §19.7): a host's own strategy, the
//! agents it names by their channel ids, what its install does (a gate,
//! kit calls made as a reaction's, then a refusal of the room) and what its
//! own uninstall step does. A strategy with a `loop` is the
//! implementation's Loop instead (RFC §19.7.4), its agents named by their
//! ids. One object stands for each id, whatever the room it is installed
//! in.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{ChannelId, RoomId};
use roomkit::orchestration::strategies::supervisor::WorkerStrategy;
use roomkit::orchestration::{LoopOptions, StrategyAgent, StrategyFuture, SupervisorOptions};
use roomkit::{
    ClaimRoomStrategyOptions, InstallStrategyOptions, Loop, Orchestration, RoomKitError,
    RoomStrategyOptions, Supervisor, UninstallStrategyOptions,
};
use serde_json::{Map, Value, json};

use crate::calls::{Called, Unreadable, field, finish};
use crate::identity::RunSlot;
use crate::run::{Run, Scope};

/// A strategy the kit holds, as the scenarios' runner builds it.
pub(crate) type Strategy = Arc<dyn Orchestration<crate::Store>>;

/// The members of a scripted strategy, and of its install and uninstall.
pub(crate) const STRATEGY: &[&str] = &[
    "id",
    "agents",
    "install",
    "uninstall",
    "loop",
    "supervisor",
    "swarm",
    "pipeline",
    "discussion",
];
pub(crate) const SWARM: &[&str] = &["agents", "entry"];
pub(crate) const PIPELINE: &[&str] = &[
    "agents",
    "supervisor_id",
    "voice_channel_id",
    "greet_on_handoff",
    "greeting_prompt",
    "farewell_prompt",
];
pub(crate) const LOOP: &[&str] = &[
    "agent",
    "reviewer",
    "reviewers",
    "max_iterations",
    "strategy",
    "async_delivery",
];
pub(crate) const SUPERVISOR: &[&str] = &[
    "supervisor",
    "workers",
    "strategy",
    "share_channels",
    "task_timeout_ms",
    "max_revisions",
    "auto_delegate",
    "refine_task",
    "refine_instruction",
    "delegation_message",
    "wait_for_result",
    "async_delivery",
    "media_workers",
];
pub(crate) const STRATEGY_STEP: &[&str] = &["gate", "do", "refuse"];
pub(crate) const STRATEGY_UNINSTALL: &[&str] = &["gate", "do", "fail"];

/// A scripted strategy: it attaches its agents by id, then does what its
/// install says, as a reaction does, in the room it is installed in.
struct ScriptedStrategy {
    agents: Vec<ChannelId>,
    install: Value,
    uninstall: Value,
    run: RunSlot,
}

impl Orchestration<crate::Store> for ScriptedStrategy {
    fn agents(&self) -> Vec<StrategyAgent> {
        self.agents
            .iter()
            .cloned()
            .map(StrategyAgent::from)
            .collect()
    }

    fn install<'call>(
        &'call self,
        _kit: &'call crate::Kit,
        room_id: &'call RoomId,
    ) -> StrategyFuture<'call> {
        Box::pin(async move {
            step(&self.run, &self.install, room_id).await;
            match self.install["refuse"].as_str() {
                Some(reason) => Err(RoomKitError::Value(reason.to_owned())),
                None => Ok(()),
            }
        })
    }

    fn uninstall<'call>(
        &'call self,
        _kit: &'call crate::Kit,
        room_id: &'call RoomId,
    ) -> StrategyFuture<'call> {
        Box::pin(async move {
            step(&self.run, &self.uninstall, room_id).await;
            // The strategy's own failure to be taken back (README,
            // `uninstall.fail`).
            match self.uninstall["fail"].as_str() {
                Some(failure) => Err(RoomKitError::Runtime(failure.to_owned())),
                None => Ok(()),
            }
        })
    }
}

/// Holds at the step's gate, then makes its actions, `$room` the room.
async fn step(slot: &RunSlot, step: &Value, room_id: &RoomId) {
    let Some(run) = slot.run() else { return };
    let reaction: Map<String, Value> = ["gate", "do"]
        .into_iter()
        .filter_map(|key| step.get(key).map(|value| (key.to_owned(), value.clone())))
        .collect();
    let scope = Scope::in_room(room_id.as_str());
    // A strategy's step names no failure: `perform` fails only on one.
    drop(crate::scripted::perform(&run, &Value::Object(reaction), &scope).await);
}

/// The scripted strategies of a scenario's setup, by id, each acting for
/// the run `slot` holds once it is set, and the one `setup.kit.orchestration`
/// names; a strategy the runner cannot read is a problem of the setup.
pub(crate) fn strategies(
    setup: &Value,
    slot: &RunSlot,
) -> Result<(HashMap<String, Strategy>, Option<Strategy>), Unreadable> {
    let mut strategies = HashMap::new();
    for spec in setup["strategies"].as_array().into_iter().flatten() {
        let id = field::<String>(spec, "id")?;
        if let Some(review) = spec.get("loop") {
            strategies.insert(id, review_loop(review)?);
            continue;
        }
        if let Some(team) = spec.get("supervisor") {
            strategies.insert(id, supervisor(team)?);
            continue;
        }
        if let Some(swarm) = spec.get("swarm") {
            let agents = field::<Vec<ChannelId>>(swarm, "agents")?;
            let agents = agents.into_iter().map(StrategyAgent::from).collect();
            let entry = crate::calls::optional::<ChannelId>(swarm, "entry")?;
            strategies.insert(id, Arc::new(roomkit::Swarm::new(agents, entry)));
            continue;
        }
        if let Some(discussion) = spec.get("discussion") {
            let built = crate::discussion_calls::installed(&id, discussion, slot)?;
            strategies.insert(id, Arc::new(built));
            continue;
        }
        if let Some(pipeline) = spec.get("pipeline") {
            let agents = field::<Vec<ChannelId>>(pipeline, "agents")?;
            let agents = agents.into_iter().map(StrategyAgent::from).collect();
            let options = roomkit::orchestration::PipelineOptions {
                supervisor_id: crate::calls::optional::<ChannelId>(pipeline, "supervisor_id")?,
                voice_channel_id: crate::calls::optional(pipeline, "voice_channel_id")?,
                greet_on_handoff: crate::calls::optional(pipeline, "greet_on_handoff")?
                    .unwrap_or(false),
                greeting_prompt: crate::calls::optional(pipeline, "greeting_prompt")?,
                farewell_prompt: crate::calls::optional(pipeline, "farewell_prompt")?,
            };
            strategies.insert(id, Arc::new(roomkit::Pipeline::new(agents, options)));
            continue;
        }
        let agents = crate::calls::optional::<Vec<ChannelId>>(spec, "agents")?.unwrap_or_default();
        let strategy: Strategy = Arc::new(ScriptedStrategy {
            agents,
            install: spec["install"].clone(),
            uninstall: spec["uninstall"].clone(),
            run: slot.clone(),
        });
        strategies.insert(id, strategy);
    }
    let default = match setup["kit"].get("orchestration") {
        None => None,
        Some(name) => {
            let name = name
                .as_str()
                .ok_or("setup.kit.orchestration names no strategy")?;
            let named = strategies.get(name).cloned();
            Some(named.ok_or_else(|| format!("no scripted strategy {name:?}"))?)
        }
    };
    Ok((strategies, default))
}

/// The implementation's Loop a strategy's `loop` builds, its agents named
/// by their channel ids.
fn review_loop(spec: &Value) -> Result<Strategy, Unreadable> {
    let agent = field::<ChannelId>(spec, "agent")?;
    let named = |key| crate::calls::optional::<Vec<ChannelId>>(spec, key);
    let strategy = crate::calls::optional::<String>(spec, "strategy")?
        .map(|name| name.parse::<WorkerStrategy>())
        .transpose()
        .map_err(|error| error.to_string())?;
    let defaults = LoopOptions::default();
    let options = LoopOptions {
        reviewers: named("reviewers")?
            .unwrap_or_default()
            .into_iter()
            .map(StrategyAgent::from)
            .collect(),
        reviewer: crate::calls::optional::<ChannelId>(spec, "reviewer")?.map(StrategyAgent::from),
        async_delivery: crate::calls::optional(spec, "async_delivery")?.unwrap_or(false),
        max_iterations: crate::calls::optional::<u32>(spec, "max_iterations")?
            .unwrap_or(defaults.max_iterations),
        strategy,
    };
    let review = Loop::new(agent, options).map_err(|error| error.to_string())?;
    Ok(Arc::new(review))
}

/// The implementation's Supervisor a strategy's `supervisor` builds, its
/// agents named by their channel ids, its task timeout in milliseconds.
fn supervisor(spec: &Value) -> Result<Strategy, Unreadable> {
    let lead = field::<ChannelId>(spec, "supervisor")?;
    let workers = field::<Vec<ChannelId>>(spec, "workers")?;
    let strategy = crate::calls::optional::<String>(spec, "strategy")?
        .map(|name| name.parse::<WorkerStrategy>())
        .transpose()
        .map_err(|error| error.to_string())?;
    let defaults = SupervisorOptions::default();
    let options = SupervisorOptions {
        strategy,
        share_channels: crate::calls::optional::<Vec<ChannelId>>(spec, "share_channels")?,
        task_timeout: crate::calls::optional::<u64>(spec, "task_timeout_ms")?
            .map_or(defaults.task_timeout, Duration::from_millis),
        max_revisions: crate::calls::optional::<u32>(spec, "max_revisions")?
            .unwrap_or(defaults.max_revisions),
        auto_delegate: crate::calls::optional::<bool>(spec, "auto_delegate")?
            .unwrap_or(defaults.auto_delegate),
        async_delivery: crate::calls::optional::<bool>(spec, "async_delivery")?
            .unwrap_or(defaults.async_delivery),
        refine_task: crate::calls::optional::<bool>(spec, "refine_task")?
            .unwrap_or(defaults.refine_task),
        refine_instruction: crate::calls::optional::<String>(spec, "refine_instruction")?,
        // A null names none, an absent one the implementation's own.
        delegation_message: match spec.get("delegation_message") {
            None => defaults.delegation_message,
            Some(_) => crate::calls::optional::<String>(spec, "delegation_message")?,
        },
        wait_for_result: crate::calls::optional::<bool>(spec, "wait_for_result")?
            .unwrap_or(defaults.wait_for_result),
        media_workers: crate::calls::optional(spec, "media_workers")?.unwrap_or_default(),
    };
    let workers = workers.into_iter().map(StrategyAgent::from).collect();
    let team = Supervisor::new(lead, workers, options).map_err(|error| error.to_string())?;
    Ok(Arc::new(team))
}

/// The strategy `name` names among the run's.
pub(crate) fn named(run: &Run, name: &str) -> Result<Strategy, Unreadable> {
    crate::run::lock(&run.strategies)
        .get(name)
        .cloned()
        .ok_or_else(|| format!("no scripted strategy {name:?}"))
}

/// The strategy a `create_room` call names: an id, `null` for none, the
/// kit's default when absent.
#[expect(
    clippy::option_option,
    reason = "CreateRoomOptions::orchestration's three cases"
)]
pub(crate) fn room_orchestration(
    run: &Run,
    spec: &Value,
) -> Result<Option<Option<Strategy>>, Unreadable> {
    match spec.get("orchestration") {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(name) => {
            let name = name.as_str().ok_or("orchestration names no strategy")?;
            Ok(Some(Some(named(run, name)?)))
        }
    }
}

/// The arguments of the strategy calls, for the shape check.
pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "install_strategy" | "claim_room_strategy" => &["room_id", "strategy"],
        "uninstall_strategy" | "room_strategy" => &["room_id"],
        "room_strategy_is_current" => &["room_id", "kind"],
        _ => return None,
    })
}

/// Makes the strategy call `name`.
pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let room = field::<RoomId>(spec, "room_id")?;
    let organization_id = spec["organization_id"].as_str().map(str::to_owned);
    let kit = run.kit_of(spec)?;
    Ok(match name {
        "install_strategy" => {
            let strategy = named(run, &field::<String>(spec, "strategy")?)?;
            let options = InstallStrategyOptions { organization_id };
            let installed = kit.install_strategy(&room, strategy, options).await;
            finish(run, name, installed, |()| Value::Null)
        }
        "claim_room_strategy" => {
            let strategy = named(run, &field::<String>(spec, "strategy")?)?;
            let options = ClaimRoomStrategyOptions { organization_id };
            let claimed = kit.claim_room_strategy(&room, strategy, options).await;
            finish(run, name, claimed, |()| Value::Null)
        }
        "uninstall_strategy" => {
            let options = UninstallStrategyOptions { organization_id };
            let uninstalled = kit.uninstall_strategy(&room, options).await;
            finish(run, name, uninstalled, |held| json!(held))
        }
        "room_strategy_is_current" => {
            let kind = kind_of(&field::<String>(spec, "kind")?)?;
            let options = roomkit::RoomStrategyIsCurrentOptions { organization_id };
            match kit.room_strategy_is_current(&room, kind, options).await {
                // The kind refused is its own error (README, "Errors").
                Err(RoomKitError::Type(_)) => Err(json!({"name": "kind_not_stored"})),
                current => finish(run, name, current, |current| json!(current)),
            }
        }
        _ => {
            let options = RoomStrategyOptions { organization_id };
            Ok(strategy_id(run, kit.room_strategy(&room, options))?)
        }
    })
}

/// The strategy a `room_strategy_is_current` call's `kind` names, by its
/// type (README, "Calls").
fn kind_of(kind: &str) -> Result<std::any::TypeId, Unreadable> {
    use std::any::TypeId;
    Ok(match kind {
        "Discussion" => TypeId::of::<roomkit::Discussion>(),
        "Pipeline" => TypeId::of::<roomkit::Pipeline>(),
        "Swarm" => TypeId::of::<roomkit::Swarm>(),
        "Loop" => TypeId::of::<Loop>(),
        "Supervisor" => TypeId::of::<Supervisor>(),
        other => return Err(format!("kind: no strategy {other:?}")),
    })
}

/// The id of the scripted strategy `strategy` is, null for none.
fn strategy_id(run: &Run, strategy: Option<Strategy>) -> Result<Value, Unreadable> {
    let Some(strategy) = strategy else {
        return Ok(Value::Null);
    };
    crate::run::lock(&run.strategies)
        .iter()
        .find(|(_, scripted)| Arc::ptr_eq(scripted, &strategy))
        .map(|(id, _)| json!(id))
        .ok_or_else(|| "the room holds a strategy no scenario named".to_owned())
}
