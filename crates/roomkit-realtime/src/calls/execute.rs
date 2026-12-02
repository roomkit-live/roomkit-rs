//! Authorize the provider's request, serve it in its session and let hooks judge it.
use super::handler::Handled;
use crate::{channel::Inner, lifecycle::Entry, mock::lock};
use roomkit::{
    ChannelError, ToolCallEvent,
    model::{
        RoomContext,
        tool_verdict::{VerdictResult, VerdictValue},
    },
    turns::TurnWiring,
};
use roomkit_ai::{AiToolResultPart, ToolResult, texts};
use serde_json::Value;
use std::sync::atomic::Ordering;

pub(super) struct Answer {
    pub(super) text: String,
    pub(super) error: bool,
}

impl Answer {
    pub(super) fn refused(event: &mut ToolCallEvent, text: String) -> Self {
        event.refused = true;
        Self::failure(text)
    }

    pub(super) fn failure(text: String) -> Self {
        Self { text, error: true }
    }
}

fn mismatch(schema: Option<&Value>, event: &ToolCallEvent) -> Option<String> {
    roomkit_ai::tool_schema_mismatch(schema?, &event.arguments)
}

impl Inner {
    pub(super) async fn tool_answer(
        &self,
        entry: &Entry,
        event: &mut ToolCallEvent,
        wiring: Option<&TurnWiring>,
        depth: u32,
        refusal: Option<String>,
        execution: &super::Execution,
    ) -> Result<Answer, ChannelError> {
        if let Some(body) = refusal {
            return Ok(Answer::refused(event, body));
        }
        let carrying = match self.authorize(entry, event, wiring).await? {
            Gate::Allowed(context) => context,
            Gate::Refused(answer) => return Ok(answer),
        };
        if entry.session.state() == roomkit::voice::VoiceSessionState::Ended {
            return Ok(super::cancelled(event, super::ENDED));
        }
        let served = match self
            .run_handler(entry, event, wiring, carrying.as_deref(), depth)
            .await?
        {
            Handled::Error(answer) => return Ok(answer),
            Handled::Served(text) => Some(text),
            Handled::Unserved => None,
        };
        judge(wiring, carrying.as_deref(), event, served, execution).await
    }

    async fn authorize(
        &self,
        entry: &Entry,
        event: &mut ToolCallEvent,
        wiring: Option<&TurnWiring>,
    ) -> Result<Gate, ChannelError> {
        let schema = {
            let tools = lock(&entry.tools);
            let declared = tools.iter().find(|tool| tool["name"] == event.name);
            if !tools.is_empty() && declared.is_none() {
                return Ok(Gate::Refused(Answer::refused(
                    event,
                    texts::not_declared(&event.name),
                )));
            }
            declared.and_then(|tool| tool.get("parameters").cloned())
        };
        if let Some(schema) = &schema {
            match roomkit_ai::repaired_arguments(schema, &event.arguments) {
                Ok(arguments) => event.arguments = arguments,
                Err(why) => {
                    return Ok(Gate::Refused(Answer::refused(
                        event,
                        texts::invalid_arguments(&event.name, &why),
                    )));
                }
            }
        }
        if let Some(why) = mismatch(schema.as_ref(), event) {
            return Ok(Gate::Refused(Answer::refused(
                event,
                texts::invalid_arguments(&event.name, &why),
            )));
        }
        let mut carrying = None;
        if let Some(wiring) = wiring {
            let (decision, context) = wiring
                .tools()
                .decide_before_tool_use(event, &self.id, None)
                .await?;
            if !decision.allowed {
                event.error_detail = decision.detail;
                let reason = decision
                    .reason
                    .filter(|reason| !reason.is_empty())
                    .unwrap_or_else(|| {
                        format!("Tool '{}' denied by pre-execution hook.", event.name)
                    });
                return Ok(Gate::Refused(Answer::refused(
                    event,
                    texts::error_envelope(&reason),
                )));
            }
            carrying = context;
            if let Some(arguments) = decision.arguments {
                event.arguments = arguments;
                if let Some(why) = mismatch(schema.as_ref(), event) {
                    return Ok(Gate::Refused(Answer::refused(
                        event,
                        texts::invalid_rewritten_arguments(&event.name, &why),
                    )));
                }
            }
        }
        Ok(Gate::Allowed(carrying.map(Box::new)))
    }
}

enum Gate {
    Allowed(Option<Box<RoomContext>>),
    Refused(Answer),
}
pub(super) fn render(event: &ToolCallEvent, result: ToolResult) -> String {
    AiToolResultPart::new(&event.tool_call_id, &event.name, result).as_text()
}

async fn judge(
    wiring: Option<&TurnWiring>,
    carrying: Option<&RoomContext>,
    event: &mut ToolCallEvent,
    served: Option<String>,
    execution: &super::Execution,
) -> Result<Answer, ChannelError> {
    let claim = || !execution.reported.swap(true, Ordering::AcqRel);
    event.result = served.as_ref().map(|text| Value::String(text.clone()));
    let verdict = match wiring {
        Some(w) => {
            w.tools()
                .judge_tool_call(event.clone(), &event.channel_id, carrying, Some(&claim))
                .await?
        }
        None => None,
    };
    event.error_detail = verdict
        .as_ref()
        .and_then(roomkit::ToolCallVerdict::error_detail)
        .map(str::to_owned);
    let blocked = verdict
        .as_ref()
        .is_some_and(roomkit::ToolCallVerdict::blocked);
    let replacement = match verdict.as_ref().and_then(roomkit::ToolCallVerdict::result) {
        Some(VerdictResult::Text(text)) => Some(text.clone()),
        Some(VerdictResult::Parts(parts)) => {
            let parts = parts
                .snapshot()
                .into_iter()
                .filter_map(|part| match part {
                    VerdictValue::Json(v) => Some(v),
                    VerdictValue::List(_) | VerdictValue::Object(_) | VerdictValue::Native(_) => {
                        None
                    }
                })
                .collect();
            Some(render(event, ToolResult::Json(Value::Array(parts))))
        }
        None => None,
    };
    let answer = if blocked {
        replacement.or_else(|| Some(texts::error_envelope("blocked")))
    } else {
        replacement.or(served)
    };
    Ok(Answer {
        error: blocked || answer.is_none(),
        text: answer.unwrap_or_else(|| texts::unserved(&event.name)),
    })
}
