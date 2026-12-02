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
    pub(super) matches: Option<Vec<String>>,
    pub(super) whole: bool,
    pub(super) retain: bool,
    pub(super) skill: Option<Box<roomkit_ai::LoadedSkill>>,
}

impl Answer {
    pub(super) fn refused(event: &mut ToolCallEvent, text: String) -> Self {
        event.refused = true;
        Self {
            retain: false,
            ..Self::failure(text)
        }
    }

    fn invalid(event: &mut ToolCallEvent, text: String) -> Self {
        event.refused = true;
        Self::failure(text)
    }

    pub(super) fn failure(text: String) -> Self {
        Self {
            text,
            error: true,
            matches: None,
            whole: false,
            retain: true,
            skill: None,
        }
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
        let policy = self.session_policy(&entry.session).await?;
        let carrying = match self
            .authorize(entry, event, wiring, policy.as_ref())
            .await?
        {
            Gate::Allowed(context) => context,
            Gate::Refused(answer) => return Ok(answer),
        };
        if entry.session.state() == roomkit::voice::VoiceSessionState::Ended {
            return Ok(super::cancelled(event, super::ENDED));
        }
        if let Some(reply) = self.discover(entry, event, policy.as_ref()).await? {
            if reply.refused {
                return Ok(Answer::refused(event, reply.text));
            }
            let whole = event.name == "activate_skill"
                || event.name == "list_tools" && event.arguments.contains_key("name");
            let mut answer = judge(
                wiring,
                carrying.as_deref(),
                event,
                Some(reply.text.clone()),
                execution,
            )
            .await?;
            if !answer.error {
                answer.whole = whole && answer.text == reply.text;
                answer.matches = Some(reply.matches);
                if let Some(skill) = reply.skill {
                    let policy = self.session_policy(&entry.session).await?;
                    let catalogue = lock(&entry.tools).clone();
                    if let Some(session) = &catalogue.skills {
                        let missing =
                            session.missing(&skill, &catalogue.permitted(policy.as_ref()))?;
                        if !missing.is_empty() {
                            let reason = texts::error_envelope(&format!(
                                "Required tools not available: {}",
                                missing.join(", ")
                            ));
                            return Ok(Answer::refused(event, reason));
                        }
                    }
                    answer.skill = Some(skill);
                }
            }
            return Ok(answer);
        }
        let served = match self
            .run_handler(
                entry,
                event,
                wiring,
                carrying.as_deref(),
                depth,
                policy.as_ref(),
            )
            .await?
        {
            Handled::Error(answer) => return Ok(answer),
            Handled::Served(text) => Some(text),
            Handled::Unserved => None,
        };
        judge(wiring, carrying.as_deref(), event, served, execution).await
    }

    async fn discover(
        &self,
        entry: &Entry,
        event: &ToolCallEvent,
        policy: Option<&roomkit_ai::ToolPolicy>,
    ) -> Result<Option<crate::search::DiscoveryReply>, ChannelError> {
        let catalogue = lock(&entry.tools).clone();
        if !catalogue.serves(&event.name) && !catalogue.skill_tool(&event.name) {
            return Ok(None);
        }
        if catalogue.skill_tool(&event.name) {
            let Some(skills) = &catalogue.skills else {
                return Ok(None);
            };
            if event.name != "activate_skill" {
                return Ok(None);
            }
            let requested = event
                .arguments
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("");
            return Ok(Some(
                skills
                    .prepare(
                        entry,
                        requested,
                        &catalogue.permitted(policy),
                        catalogue.serves("call_tool"),
                    )
                    .await?,
            ));
        }
        Ok(Some(catalogue.query(
            &event.name,
            &event.arguments,
            policy,
        )?))
    }

    async fn authorize(
        &self,
        entry: &Entry,
        event: &mut ToolCallEvent,
        wiring: Option<&TurnWiring>,
        policy: Option<&roomkit_ai::ToolPolicy>,
    ) -> Result<Gate, ChannelError> {
        let schema = {
            let catalogue = lock(&entry.tools);
            let declared = catalogue.schema(&event.name);
            if (catalogue.reserved(&event.name) || catalogue.active || !catalogue.tools.is_empty())
                && declared.is_none()
            {
                let reason = if catalogue.active {
                    texts::no_such_tool(&event.name)
                } else {
                    texts::not_declared(&event.name)
                };
                return Ok(Gate::Refused(Answer::refused(event, reason)));
            }
            declared.and_then(|tool| tool.get("parameters").cloned())
        };
        if let Some(policy) = policy
            && !lock(&entry.tools).exempt(&event.name)
            && !roomkit_ai::call_admitted(policy, &event.name)
        {
            return Ok(Gate::Refused(Answer::refused(
                event,
                texts::not_permitted(&event.name),
            )));
        }
        let skills = {
            let catalogue = lock(&entry.tools);
            if catalogue.exempt(&event.name) {
                None
            } else {
                catalogue.skills.clone()
            }
        };
        if let Some(why) = skills.and_then(|skills| skills.gated(&event.name)) {
            return Ok(Gate::Refused(Answer::refused(
                event,
                texts::error_envelope(&why),
            )));
        }
        if let Some(schema) = &schema {
            match roomkit_ai::repaired_arguments(schema, &event.arguments) {
                Ok(arguments) => event.arguments = arguments,
                Err(why) => {
                    return Ok(Gate::Refused(Answer::invalid(
                        event,
                        texts::invalid_arguments(&event.name, &why),
                    )));
                }
            }
        }
        if let Some(why) = mismatch(schema.as_ref(), event) {
            return Ok(Gate::Refused(Answer::invalid(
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
                    return Ok(Gate::Refused(Answer::invalid(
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
    // Activation prerequisites are checked again after synchronous hooks finish.
    // Its single report must carry that final verdict.
    let defer_report = event.name == "activate_skill";
    let claim = || !defer_report && !execution.reported.swap(true, Ordering::AcqRel);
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
        matches: None,
        whole: false,
        retain: blocked || answer.is_some(),
        skill: None,
        text: answer.unwrap_or_else(|| texts::unserved(&event.name)),
    })
}
