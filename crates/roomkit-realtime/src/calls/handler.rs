//! The session's room, identity and catalogue belong to one handler invocation.
use super::execute::{Answer, render};
use crate::{channel::Inner, lifecycle::Entry, mock::lock};
use roomkit::{ChannelError, ToolCallEvent, model::RoomContext, turns::TurnWiring};
use roomkit_ai::{
    ToolCallContext, ToolError, ToolResult, ToolResultPart, ToolTurnContextOptions, texts,
};
use serde_json::Value;
use std::sync::Arc;

pub(super) enum Handled {
    /// The result's text, and its parts when they hold an image.
    Served(String, Option<Vec<ToolResultPart>>),
    Unserved,
    Error(Answer),
}

pub(super) struct StageCall {
    pub(super) policy: Option<roomkit_ai::ToolPolicy>,
    pub(super) handler: Option<roomkit_ai::ToolHandler>,
    waits: bool,
}
impl Inner {
    /// Pin the handler and its policy together before any hook can change stages.
    pub(super) async fn stage_call(
        &self,
        entry: &Entry,
        name: &str,
    ) -> Result<StageCall, ChannelError> {
        let (agent, handler) = self.call_agent(entry, name).await?;
        let policy = self.policy_for(&entry.session, agent.as_deref()).await?;
        let (handler, waits) = match self.strategy_tool(&entry.session.room_id, name) {
            Some((owner, waits)) => (Some(owner), waits),
            None => (handler, false),
        };
        Ok(StageCall {
            policy,
            handler,
            waits,
        })
    }

    fn tool_handler(
        &self,
        name: &str,
        agent_handler: Option<roomkit_ai::ToolHandler>,
        waits: bool,
    ) -> (Option<roomkit_ai::ToolHandler>, Option<std::time::Duration>) {
        let options = lock(&self.options);
        let bound = options
            .tool_timeouts
            .as_ref()
            .and_then(|overrides| overrides.get(name))
            .copied();
        if agent_handler.is_none()
            && let Some(human) = self.human.as_ref().filter(|h| h.serves(name))
        {
            return (
                Some(human.tool_handler(self.conference.is_some())),
                bound.flatten(),
            );
        }
        (
            agent_handler.or_else(|| options.tool_handler.clone()),
            if waits {
                bound.flatten()
            } else {
                bound.unwrap_or(options.tool_timeout_seconds)
            },
        )
    }

    pub(super) async fn run_handler(
        &self,
        entry: &Entry,
        event: &mut ToolCallEvent,
        wiring: Option<&TurnWiring>,
        carrying: Option<&RoomContext>,
        depth: u32,
        stage: StageCall,
    ) -> Result<Handled, ChannelError> {
        let policy = stage.policy.as_ref();
        let from_person =
            stage.handler.is_none() && self.human.as_ref().is_some_and(|h| h.serves(&event.name));
        let (handler, timeout) = self.tool_handler(&event.name, stage.handler, stage.waits);
        let call = ToolCallContext {
            room_id: event.room_id.clone(),
            tool_call_id: event.tool_call_id.clone(),
            channel_id: Some(self.id.clone()),
            ..Default::default()
        };
        if lock(&entry.tools).skills.is_none() && handler.is_none() {
            return Ok(Handled::Unserved);
        }
        let tools = context_tools(&self.session_catalogue(entry), policy)?;
        let options = context(entry, wiring, carrying, depth, call.clone(), tools).await?;
        let serving = roomkit_ai::tool_turn_context(
            options,
            roomkit::without_turn_record(async {
                if let Some(policy) = policy {
                    roomkit_ai::set_session_tool_policy(policy.clone());
                }
                // A synchronous pre-use hook can activate a remote skill while this call is suspended.
                let skills = lock(&entry.tools).skills.clone();
                if let Some(skills) = &skills
                    && !crate::skills::Session::exempt(&event.name)
                    && let Some(reason) = skills
                        .execution_refusal(&entry.session, &event.name)
                        .await
                        .map_err(|error| ToolError::Failed(error.to_string()))?
                {
                    return Err(ToolError::refused(texts::error_envelope(&reason)));
                }
                let answer = async {
                    if let Some(skills) = skills.filter(|s| s.serves(&event.name)) {
                        return skills
                            .run_file_tool(entry, &event.name, &event.arguments)
                            .await;
                    }
                    let Some(handler) = handler else {
                        return Err(ToolError::unserved(&event.name));
                    };
                    handler
                        .call(event.name.clone(), event.arguments.clone())
                        .await
                };
                within_timeout(&event.name, timeout, answer).await
            }),
        );
        let result =
            roomkit::voice::within_voice_session(Some(Arc::clone(&entry.session)), serving).await?;
        Ok(outcome(event, &call, result, from_person))
    }
}

async fn context(
    entry: &Entry,
    wiring: Option<&TurnWiring>,
    carrying: Option<&RoomContext>,
    depth: u32,
    call: ToolCallContext,
    tools: Option<Vec<roomkit_ai::AiTool>>,
) -> Result<ToolTurnContextOptions, ChannelError> {
    let room = match (carrying, wiring) {
        (Some(context), _) => Some(context.room.clone()),
        (None, Some(w)) => w.env.tool_room(&entry.session.room_id).await?,
        _ => None,
    };
    Ok(ToolTurnContextOptions {
        tools,
        room_id: call.room_id.clone(),
        room: room.map(Arc::new),
        actor_id: Some(entry.session.participant_id.to_string()),
        chain_depth: depth,
        call: Some(call),
        ..Default::default()
    })
}

fn context_tools(
    catalogue: &crate::search::Catalogue,
    policy: Option<&roomkit_ai::ToolPolicy>,
) -> Result<Option<Vec<roomkit_ai::AiTool>>, ChannelError> {
    let declared = catalogue.callable();
    if declared.is_empty() {
        return Ok(None);
    }
    let entries = declared
        .iter()
        .filter(|tool| {
            crate::search::name(tool).is_some_and(|name| catalogue.admitted(name, policy))
        })
        .filter_map(Value::as_object)
        .cloned()
        .map(roomkit_ai::ToolEntry::Schema)
        .collect();
    Ok(Some(roomkit_ai::extract_tools(entries)?.0))
}

async fn within_timeout(
    name: &str,
    timeout: Option<std::time::Duration>,
    answer: impl Future<Output = Result<ToolResult, ToolError>>,
) -> Result<ToolResult, ToolError> {
    let Some(limit) = timeout else {
        return answer.await;
    };
    tokio::time::timeout(limit, answer)
        .await
        .unwrap_or_else(|_| {
            let error = roomkit::ToolTimeoutError::new(name, limit.as_secs_f64());
            Err(ToolError::Raised {
                kind: "ToolTimeoutError".into(),
                message: error.to_string(),
            })
        })
}

fn outcome(
    event: &mut ToolCallEvent,
    call: &ToolCallContext,
    result: Result<ToolResult, ToolError>,
    from_person: bool,
) -> Handled {
    match result {
        Ok(result) if !from_person && roomkit_ai::is_unknown_tool_answer(&result) => {
            Handled::Unserved
        }
        Ok(result) => {
            event.structured_content = call
                .structured_content
                .get()
                .map(|content| Value::Object(content.to_metadata()));
            let parts = result.image_parts();
            Handled::Served(render(event, result), parts)
        }
        Err(ToolError::UnservedToolCall(_)) => Handled::Unserved,
        Err(ToolError::Refused(reason)) => Handled::Error(Answer::refused(event, reason)),
        Err(ToolError::Failed(reason)) => {
            event.error_detail = Some(reason.clone());
            Handled::Error(Answer::failure(reason))
        }
        Err(ToolError::Raised { kind, message }) => {
            event.error_detail = Some(format!("{kind}: {message}"));
            Handled::Error(Answer::failure(texts::failed(&event.name, &kind)))
        }
        Err(other) => {
            event.error_detail = Some(other.to_string());
            Handled::Error(Answer::failure(texts::failed(&event.name, "ToolError")))
        }
    }
}
