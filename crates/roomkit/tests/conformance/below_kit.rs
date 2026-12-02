//! Calls below the kit, which reads no room (RFC §9.1, §17.2): room hooks
//! registered on the kit's hook engine, or given straight to the kit's own
//! executor; a scripted agent's own steer (RFC §21.3); a strategy's own
//! install (RFC §19.7).

use std::sync::Arc;

use roomkit::model::{Observation, RoomId};
use roomkit::orchestration::StatusEntry;
use roomkit::{HookExecution, HookRegistration, HookTrigger};
use roomkit_ai::{
    AiGenerationEvent, AiResponseEvent, PlanUpdatedEvent, ThinkingEvent, ToolRoundEvent,
};
use serde_json::Value;

use crate::agents::Scripted;
use crate::ai_hooks::turn_hook_handler;
use crate::calls::{Called, Unreadable, field, finish, optional};
use crate::run::Run;
use crate::scripted::{hook_handler, session_hook_handler, status_hook_handler};
use crate::task_calls::payload_hook_handler;

/// Makes `hook_engine.add_room_hook` or `kit_executor.add_owner_room_hook`.
pub(crate) fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let room: RoomId = field(spec, "room_id")?;
    let hook = registration(run, &spec["hook"])?;
    let kit = run.kit();
    let registered = if name == "hook_engine.add_room_hook" {
        kit.hook_engine().add_room_hook(&room, hook)
    } else {
        kit.turn_executor().hooks().add_owner_room_hook(&room, hook)
    };
    Ok(finish(run, name, registered, |_| Value::Null))
}

/// A scripted agent's own steer: Python's `AIChannel.steer(directive,
/// loop_id=, room_id=, turn_id=)`.
pub(crate) type Steerer = Arc<
    dyn Fn(
            roomkit::model::SteeringDirective,
            roomkit_ai::SteerOptions,
        ) -> Result<usize, roomkit_ai::AiError>
        + Send
        + Sync,
>;

/// The steer of `agent`, kept beside the kit's copy, whose loops it shares.
pub(crate) fn steerer(agent: &Scripted) -> Steerer {
    match agent {
        Scripted::Channel(channel) => {
            let channel = (**channel).clone();
            Arc::new(move |directive, options| channel.steer(directive, options))
        }
        Scripted::Agent(agent) => {
            // Its channel, whose loops the agent steers (`Agent::steer`).
            let channel = agent.channel().clone();
            Arc::new(move |directive, options| channel.steer(directive, options))
        }
        Scripted::RoutedChannel(channel) => {
            let channel = (**channel).clone();
            Arc::new(move |directive, options| channel.steer(directive, options))
        }
        Scripted::RoutedAgent(agent) => {
            // Its channel, whose loops the agent steers (`Agent::steer`).
            let channel = agent.channel().clone();
            Arc::new(move |directive, options| channel.steer(directive, options))
        }
    }
}

/// The arguments of the calls below the kit this module makes besides the
/// room hooks', and of `realtime_backend.publish_to_room` and `locks.read`,
/// for the shape check.
pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "channel.steer" => &["channel_id", "directive", "loop_id", "room_id", "turn_id"],
        "strategy.install" => &["room_id", "strategy"],
        "realtime_backend.publish_to_room" => &["room_id", "type", "user_id", "data", "id"],
        "locks.read" => &[],
        _ => return None,
    })
}

/// Makes `channel.steer`: the agent's own steer, which names its loop, its
/// room or its turn; naming none or several is the call's
/// `invalid_argument` (README, Errors).
pub(crate) fn steer(run: &Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let id: String = field(spec, "channel_id")?;
    let steer = crate::run::lock(&run.steerers)
        .get(&id)
        .cloned()
        .ok_or_else(|| format!("channel.steer: {id} is no scripted AI channel"))?;
    let directive = field::<roomkit::model::SteeringDirective>(spec, "directive")?;
    let options = roomkit_ai::SteerOptions {
        loop_id: optional(spec, "loop_id")?,
        room_id: optional(spec, "room_id")?,
        turn_id: optional(spec, "turn_id")?,
    };
    Ok(match steer(directive, options) {
        Ok(reached) => Ok(serde_json::json!(reached)),
        Err(roomkit_ai::AiError::SteerAddress) => Err(crate::errors::named("invalid_argument")),
        Err(other) => return Err(format!("channel.steer failed: {other:?}")),
    })
}

/// Makes `strategy.install`: the strategy's own install, below the kit's
/// `install_strategy` (README, `strategy.install`).
pub(crate) async fn install(run: &Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let room: RoomId = field(spec, "room_id")?;
    let strategy = crate::strategy_calls::named(run, &field::<String>(spec, "strategy")?)?;
    let installed = strategy.install(run.kit(), &room).await;
    Ok(finish(run, "strategy.install", installed, |()| Value::Null))
}

/// A room hook as `add_room_hook` takes it: no filter, the default timeout.
fn registration(run: &Arc<Run>, hook: &Value) -> Result<HookRegistration, Unreadable> {
    let trigger: HookTrigger = field(hook, "trigger")?;
    let execution: HookExecution = optional(hook, "execution")?.unwrap_or(HookExecution::Sync);
    let registered = match hook.get("router") {
        Some(router) => {
            let router = crate::routing_calls::router(run, router)?;
            HookRegistration::new(trigger, execution, router.as_hook())
        }
        None => scripted(run, trigger, execution, hook),
    };
    Ok(HookRegistration {
        name: hook["name"].as_str().unwrap_or_default().to_owned(),
        priority: optional(hook, "priority")?.unwrap_or_default(),
        fail_closed: optional(hook, "fail_closed")?.unwrap_or(false),
        needs_lock: optional(hook, "needs_lock")?.unwrap_or(true),
        ..registered
    })
}

/// A scripted hook's registration, its handler the one its trigger's
/// payload takes, as `register_hook` picks it.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "every trigger whose payload is a room event takes the event hook"
)]
fn scripted(
    run: &Arc<Run>,
    trigger: HookTrigger,
    execution: HookExecution,
    hook: &Value,
) -> HookRegistration {
    macro_rules! on {
        ($handler:expr) => {
            HookRegistration::new(trigger, execution, $handler)
        };
    }
    if let Some(voice) = crate::realtime_session::hooks::register!(run, hook, trigger, on) {
        return voice;
    }
    match trigger {
        HookTrigger::BeforeToolUse | HookTrigger::OnToolCall => {
            on!(crate::agents::tool_hook_handler(hook, run))
        }
        HookTrigger::OnSessionStarted => on!(session_hook_handler(hook, run)),
        HookTrigger::OnDeliveryStatus => on!(status_hook_handler(hook, run)),
        HookTrigger::OnStatusPosted => on!(payload_hook_handler::<StatusEntry>(
            hook,
            run,
            "status_entry"
        )),
        HookTrigger::OnFeedback => on!(payload_hook_handler::<Observation>(
            hook,
            run,
            "observation"
        )),
        HookTrigger::OnUserInputRequired => {
            on!(crate::input_calls::input_hook_handler(hook, run))
        }
        HookTrigger::BeforeAiGeneration => on!(turn_hook_handler::<AiGenerationEvent>(hook, run)),
        HookTrigger::AfterToolRound => on!(turn_hook_handler::<ToolRoundEvent>(hook, run)),
        HookTrigger::OnAiResponse => on!(turn_hook_handler::<AiResponseEvent>(hook, run)),
        HookTrigger::OnSpeakQueue => on!(turn_hook_handler::<roomkit::SpeakQueueEvent>(hook, run)),
        HookTrigger::OnDispatchDecision => {
            on!(turn_hook_handler::<roomkit::DispatchDecisionEvent>(
                hook, run
            ))
        }
        HookTrigger::OnSpeakDecision => {
            on!(turn_hook_handler::<roomkit_ai::SpeakDecisionEvent>(
                hook, run
            ))
        }
        HookTrigger::OnThought => on!(turn_hook_handler::<roomkit_ai::ThoughtEvent>(hook, run)),
        HookTrigger::OnPlanUpdated => on!(turn_hook_handler::<PlanUpdatedEvent>(hook, run)),
        HookTrigger::OnAiThinking => on!(turn_hook_handler::<ThinkingEvent>(hook, run)),
        _ => on!(hook_handler(hook, run)),
    }
}
