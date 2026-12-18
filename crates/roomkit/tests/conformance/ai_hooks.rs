//! The scripted hooks on an agent's loop triggers (roomkit-specs
//! `conformance/README.md`, "Scripted agents" and "Expectations"):
//! `before_ai_generation` records its payload as `generation`,
//! `after_tool_round` as `tool_round`, `on_ai_response` as `response`; a
//! modify's `event` is a patch on the payload. And the framework events of
//! an agent's turn, which `expect.ai_events` compares.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};

use roomkit::model::hook::AllowOptions;
use roomkit::model::{HookAction, HookResult, RoomContext};
use roomkit::{HookError, TurnPayload};
use roomkit_ai::{
    AiGenerationEvent, AiMessage, AiResponseEvent, AiRole, AiTool, PlanUpdatedEvent, ThinkingEvent,
    ToolRoundEvent,
};
use serde_json::{Map, Value, json};

use crate::agents::write_record;
use crate::run::{Run, Scope};
use crate::scripted::{Reactions, perform};

/// The framework events of an agent's turn (RFC §8.2, Level 1), recorded
/// apart from the §26.1 table's, under `ai_events`.
pub(crate) const AI_EVENTS: [&str; 2] = ["before_ai_generation", "ai_response"];

/// A loop trigger's payload as a scenario reads it and patches it.
pub(crate) trait Scripted: TurnPayload {
    /// The member a hook's call records it under.
    const MEMBER: &'static str;
    fn member(&self) -> &'static str {
        Self::MEMBER
    }

    /// The payload as the scenario reads it.
    fn record(&self) -> Value;

    /// The payload a modify's `patch` makes of it.
    fn patched(self, patch: &Value) -> Result<Self, String>;
    /// Writes a reaction's `writes_record` on the turn's record: the one the
    /// hook runs under, unless the payload holds it.
    fn write_record(&self, reaction: &Value) {
        write_record(reaction);
    }
}

impl Scripted for roomkit::SpeakQueueEvent {
    const MEMBER: &'static str = "speak_queue";

    fn record(&self) -> Value {
        crate::discussion_calls::speak_queue_event(self)
    }

    /// An observer's: a modify is no answer of its.
    fn patched(self, _patch: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

impl Scripted for roomkit::DispatchDecisionEvent {
    const MEMBER: &'static str = "dispatch_decision";

    fn record(&self) -> Value {
        crate::discussion_calls::dispatch_decision_event(self)
    }

    /// An observer's: a modify is no answer of its.
    fn patched(self, _patch: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

impl Scripted for AiGenerationEvent {
    const MEMBER: &'static str = "generation";

    fn record(&self) -> Value {
        let context = self.ai_context.snapshot();
        json!({
            "channel_id": self.channel_id.as_str(),
            "provider_name": self.provider_name,
            "purpose": self.purpose,
            "trigger": self.trigger.as_ref().map(|event| event.id.as_str()),
            "system_prompt": context.system_prompt,
            "room": context.room,
            "target_capabilities": context.target_capabilities,
            "target_media_types": context.target_media_types,
            "messages": crate::agents::messages(&context),
            "tools": context.tools.iter().map(|tool| tool.name.as_str()).collect::<Vec<_>>(),
        })
    }

    /// The replacement event: its context's `system_prompt`, `messages`,
    /// `reasoning_effort`, `thinking_budget`, `enable_thinking`, `response_schema` and `response_metadata` the patch's, its `tools` those of the context the patch names, and
    /// each tool `define` gives in place of the tool of its name, or after
    /// them, its messages then holding each block of `turn_notes` added to
    /// the turn's notes through the implementation's `add_turn_note`.
    fn write_record(&self, reaction: &Value) {
        if let Some(keys) = reaction.get("writes_record").and_then(Value::as_object) {
            self.ai_context
                .snapshot()
                .response_metadata
                .update(keys.clone());
        }
    }

    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        let mut context = self.ai_context.snapshot();
        for (member, value) in patch.as_object().into_iter().flatten() {
            match member.as_str() {
                "response_metadata" => {
                    let keys = value.as_object().ok_or("a record is a mapping")?;
                    context.response_metadata = keys.clone().into();
                }
                "system_prompt" => context.system_prompt = value.as_str().map(str::to_owned),
                "reasoning_effort" => {
                    context.reasoning_effort = value.as_str().map(str::to_owned);
                }
                "thinking_budget" => context.thinking_budget = value.as_i64(),
                "enable_thinking" => context.enable_thinking = value.as_bool(),
                "response_schema" => context.response_schema = value.as_object().cloned(),
                "messages" => context.messages = patched_messages(value)?,
                "tools" => {
                    let kept: Vec<&str> = value
                        .as_array()
                        .ok_or("a generation's tools are a list")?
                        .iter()
                        .filter_map(Value::as_str)
                        .collect();
                    context
                        .tools
                        .retain(|tool| kept.contains(&tool.name.as_str()));
                }
                // Applied after the others, as Python's runner does, the
                // notes on the messages the patch leaves last.
                "define" | "turn_notes" => {}
                other => return Err(format!("{other}: no generation member the harness patches")),
            }
        }
        for definition in patch["define"].as_array().into_iter().flatten() {
            let tool = AiTool {
                parameters: definition
                    .get("parameters")
                    .cloned()
                    .unwrap_or_else(|| json!({ "type": "object" })),
                ..AiTool::new(
                    definition["name"].as_str().unwrap_or_default(),
                    definition["description"].as_str().unwrap_or_default(),
                )
                .map_err(|e| e.to_string())?
            };
            let tools = &mut context.tools;
            match tools.iter_mut().find(|own| own.name == tool.name) {
                Some(own) => *own = tool,
                None => tools.push(tool),
            }
        }
        for block in patch["turn_notes"].as_array().into_iter().flatten() {
            let block = block.as_str().ok_or("a turn note is a text")?;
            context.messages =
                roomkit_ai::add_turn_note(std::mem::take(&mut context.messages), block);
        }
        self.ai_context = context.into();
        Ok(self)
    }
}

impl Scripted for ToolRoundEvent {
    const MEMBER: &'static str = "tool_round";

    fn record(&self) -> Value {
        let calls: Vec<Value> = self
            .calls
            .iter()
            .map(|call| {
                json!({
                    "tool_call_id": call.id,
                    "name": call.name,
                    "arguments": call.arguments,
                    "metadata": call.metadata,
                    "partial": call.partial,
                    "garbled": call.garbled,
                })
            })
            .collect();
        let results: Vec<Value> = self
            .results
            .iter()
            .map(|result| {
                json!({
                    "tool_call_id": result.tool_call_id,
                    "content": crate::agents::result_content(&result.result),
                    "is_error": result.is_error,
                })
            })
            .collect();
        json!({
            "channel_id": self.channel_id.as_str(),
            "round_index": self.round_index,
            "calls": calls,
            "results": results,
            "answered": self.answered.iter().map(|result| json!({
                "tool_call_id": result.tool_call_id,
                "content": crate::agents::result_content(&result.result),
                "is_error": result.is_error,
            })).collect::<Vec<_>>(),
            "tools": self.tools,
        })
    }

    /// What the hook does to the round in place: each name of `withdrawn`
    /// withdrawn, each text of `messages` added.
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        for (member, value) in patch.as_object().into_iter().flatten() {
            let texts = value
                .as_array()
                .ok_or_else(|| format!("{member}: a list"))?
                .iter()
                .filter_map(Value::as_str);
            match member.as_str() {
                "withdrawn" => self.withdraw(texts),
                "messages" => texts.for_each(|text| self.add_message(text)),
                other => return Err(format!("{other}: no round member the harness patches")),
            }
        }
        Ok(self)
    }
}

impl Scripted for PlanUpdatedEvent {
    const MEMBER: &'static str = "plan";

    fn record(&self) -> Value {
        json!({"room_id": self.room_id, "channel_id": self.channel_id,
            "tasks": self.tasks.iter().map(roomkit_ai::PlanTaskHandle::get).collect::<Vec<_>>(),
            "timestamp": self.timestamp})
    }

    fn patched(self, _patch: &Value) -> Result<Self, String> {
        Err("an ON_PLAN_UPDATED hook is observed: it patches nothing".to_owned())
    }
}

impl Scripted for ThinkingEvent {
    const MEMBER: &'static str = "thinking";

    fn record(&self) -> Value {
        json!({
            "channel_id": self.channel_id.as_str(),
            "thinking": self.thinking,
            "round_index": self.round_index,
        })
    }

    fn patched(self, _patch: &Value) -> Result<Self, String> {
        Err("an ON_AI_THINKING hook is observed: it patches nothing".to_owned())
    }
}

impl Scripted for AiResponseEvent {
    const MEMBER: &'static str = "response";

    fn record(&self) -> Value {
        let declared: Map<String, Value> = self
            .declared_tools
            .iter()
            .enumerate()
            .map(|(position, tool)| {
                let entry = json!({
                    "position": position,
                    "description": tool.description,
                    "parameters": tool.parameters,
                    "origin": tool.origin,
                });
                (tool.name.clone(), entry)
            })
            .collect();
        json!({
            "channel_id": self.channel_id.as_str(),
            "room_id": self.room_id,
            "response_content": self.response_content,
            "segments": self.segments,
            "tool_calls_count": self.tool_calls_count,
            "round_count": self.round_count,
            "generation_within_turn": self.generation_ms.is_some_and(|ms| ms <= self.latency_ms),
            "loop_end_reason": self.loop_end_reason,
            "usage": self.usage,
            "usage_complete": self.usage_complete,
            "usage_metadata": self.usage_metadata,
            "streaming": self.streaming,
            "thinking": self.thinking,
            "declared_tools": declared,
        })
    }

    fn patched(self, _patch: &Value) -> Result<Self, String> {
        Err("a response's hook observes: no patch".to_owned())
    }
}

/// A patch's `messages`, each `{role, text}`.
fn patched_messages(value: &Value) -> Result<Vec<AiMessage>, String> {
    value
        .as_array()
        .ok_or("a generation's messages are a list")?
        .iter()
        .map(|message| {
            let role = match message["role"].as_str() {
                Some("system") => AiRole::System,
                Some("user") => AiRole::User,
                Some("assistant") => AiRole::Assistant,
                Some("tool") => AiRole::Tool,
                other => return Err(format!("{other:?}: no message role")),
            };
            Ok(AiMessage::new(
                role,
                message["text"].as_str().unwrap_or_default(),
            ))
        })
        .collect()
}

/// What a scripted hook on a loop trigger gives.
type HookFuture<P> = Pin<Box<dyn Future<Output = Result<HookResult<P>, HookError>> + Send>>;

/// The handler of the scripted hook `spec` on a loop trigger: it records
/// its call, its payload under its member, then reacts; its `result` is
/// the hook's, a modify's `event` a patch on the payload.
pub(crate) fn turn_hook_handler<P: Scripted>(
    spec: &Value,
    run: &Arc<Run>,
) -> impl Fn(P, RoomContext) -> HookFuture<P> + Send + Sync + 'static {
    let reactions = Arc::new(Reactions::new(spec.get("reactions")));
    let name = crate::scripted::recorded_name(spec);
    let trigger = spec["trigger"].as_str().unwrap_or_default().to_owned();
    let run = Arc::downgrade(run);
    move |payload: P, context: RoomContext| {
        let reactions = Arc::clone(&reactions);
        let (name, trigger, run) = (name.clone(), trigger.clone(), Weak::clone(&run));
        Box::pin(async move {
            let allow = HookResult::allow(AllowOptions::default());
            let Some(run) = run.upgrade() else {
                return Ok(allow);
            };
            let room_id = context.room.id.to_string();
            run.record_payload_hook(
                &name,
                &trigger,
                &room_id,
                payload.member(),
                payload.record(),
                Some(&context),
            );
            let Some(reaction) = reactions.pick(&json!({ "room_id": room_id })) else {
                return Ok(allow);
            };
            payload.write_record(&reaction);
            perform(&run, &reaction, &Scope::in_room(&room_id)).await?;
            if reaction.get("invalid_result").is_some() {
                // A MODIFY with no payload (README, Reactions), which the
                // shape check allows on a SYNC AFTER_TOOL_ROUND hook alone.
                return Ok(HookResult::new(HookAction::Modify));
            }
            match reaction.get("result") {
                Some(result) => Ok(turn_hook_result(result, payload)?),
                None => Ok(allow),
            }
        })
    }
}

/// A scenario's hook result on a loop trigger's payload.
fn turn_hook_result<P: Scripted>(spec: &Value, payload: P) -> Result<HookResult<P>, String> {
    let action: HookAction = serde_json::from_value(spec["action"].clone())
        .map_err(|error| format!("action: {error}"))?;
    let mut result = HookResult::new(action);
    result.reason = spec["reason"].as_str().map(str::to_owned);
    if let Some(patch) = spec.get("event") {
        result.event = Some(payload.patched(patch)?);
    }
    Ok(result)
}
