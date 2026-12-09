//! Authorize the provider's request, serve it in its session and let hooks judge it.
use super::handler::Handled;
use crate::{channel::Inner, lifecycle::Entry, mock::lock};
use roomkit::{
    ChannelError, ToolCallEvent,
    model::{
        RoomContext, ToolCallOutcome,
        tool_verdict::{VerdictResult, VerdictValue},
    },
    turns::TurnWiring,
};
use roomkit_ai::{AiToolResultPart, ToolResult, ToolResultPart, texts};
use serde_json::Value;
use std::sync::atomic::Ordering;

pub(super) struct Answer {
    pub(super) text: String,
    /// The result's text and images, for a provider whose model reads them
    /// (RFC §12.4); `text` is what any other reads of them.
    pub(super) parts: Option<Vec<ToolResultPart>>,
    pub(super) outcome: ToolCallOutcome,
    pub(super) matches: Option<Vec<String>>,
    pub(super) whole: bool,
    pub(super) retain: bool,
    pub(super) skill: Option<Box<roomkit_ai::LoadedSkill>>,
}

impl Answer {
    pub(super) fn is_error(&self) -> bool {
        self.outcome != ToolCallOutcome::Served
    }

    pub(super) fn for_backend(&self, refused: bool, limit: usize) -> crate::ToolCallResult {
        crate::ToolCallResult {
            text: texts::bounded_result(&self.text, limit),
            is_error: self.is_error(),
            refused,
        }
    }
    pub(super) fn refused(event: &mut ToolCallEvent, text: String) -> Self {
        event.refused = true;
        Self {
            retain: false,
            ..Self::new(ToolCallOutcome::Refused, text)
        }
    }

    fn invalid(event: &mut ToolCallEvent, text: String) -> Self {
        event.refused = true;
        Self::new(ToolCallOutcome::Refused, text)
    }

    pub(super) fn failure(text: String) -> Self {
        Self::new(ToolCallOutcome::Failed, text)
    }

    pub(super) fn new(outcome: ToolCallOutcome, text: String) -> Self {
        Self {
            text,
            parts: None,
            outcome,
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
        let stage = self.stage_call(entry, &event.name).await?;
        let policy = &stage.policy;
        let carrying = match self
            .authorize(entry, event, wiring, policy.as_ref(), execution.kind)
            .await?
        {
            Gate::Allowed(context) => context,
            Gate::Refused(answer) => return Ok(answer),
        };
        if entry.session.state() == roomkit::voice::VoiceSessionState::Ended {
            return Ok(super::cancelled(event, super::ENDED));
        }
        if execution.kind == super::CallKind::Provider
            && let Some(reply) = self.discover(entry, event, policy.as_ref()).await?
        {
            if reply.refused {
                return Ok(Answer::refused(event, reply.text));
            }
            let whole = event.name == "activate_skill"
                || event.name == "list_tools" && event.arguments.contains_key("name");
            let mut answer = judge(
                wiring,
                carrying.as_deref(),
                event,
                Some((reply.text.clone(), None)),
                execution,
            )
            .await?;
            if !answer.is_error() {
                answer.whole = whole && answer.text == reply.text;
                answer.matches = Some(reply.matches);
                if let Some(skill) = reply.skill {
                    let policy = self.session_policy(&entry.session).await?;
                    let catalogue = self.session_catalogue(entry);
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
        // Only a provider whose model reads them is handed a result's images:
        // a recovered call's result is injected as text, a backend's read as text.
        let images = execution.kind == super::CallKind::Provider
            && self.provider.supports_tool_result_images();
        let served = match self
            .run_handler(entry, event, wiring, carrying.as_deref(), depth, stage)
            .await?
        {
            Handled::Error(answer) => return Ok(answer),
            Handled::Served(text, parts) => Some((text, parts.filter(|_| images))),
            Handled::Unserved => None,
        };
        let mut answer = judge(wiring, carrying.as_deref(), event, served, execution).await?;
        if !images {
            answer.parts = None;
        }
        Ok(answer)
    }

    async fn discover(
        &self,
        entry: &Entry,
        event: &ToolCallEvent,
        policy: Option<&roomkit_ai::ToolPolicy>,
    ) -> Result<Option<crate::search::DiscoveryReply>, ChannelError> {
        let catalogue = self.session_catalogue(entry);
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
                skills.prepare(entry, requested, &catalogue, policy).await?,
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
        kind: super::CallKind,
    ) -> Result<Gate, ChannelError> {
        let schema = match access_schema(&self.session_catalogue(entry), &event.name, policy, kind)
        {
            Ok(schema) => schema.or_else(|| lock(&self.pipeline).as_ref()?.parameters(&event.name)),
            Err(reason) => return Ok(Gate::Refused(Answer::refused(event, reason))),
        };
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

fn access_schema(
    catalogue: &crate::search::Catalogue,
    name: &str,
    policy: Option<&roomkit_ai::ToolPolicy>,
    kind: super::CallKind,
) -> Result<Option<Value>, String> {
    let declared = if kind == super::CallKind::Provider {
        let declared = catalogue.schema(name);
        if declared.is_none()
            && (catalogue.reserved(name) || catalogue.active || !catalogue.tools.is_empty())
        {
            return Err(if catalogue.active {
                texts::no_such_tool(name)
            } else {
                texts::not_declared(name)
            });
        }
        if !catalogue.exempt(name) {
            if policy.is_some_and(|p| !roomkit_ai::call_admitted(p, name)) {
                return Err(texts::not_permitted(name));
            }
            if let Some(reason) = catalogue.skills.as_ref().and_then(|s| s.gated(name)) {
                return Err(texts::error_envelope(&reason));
            }
        }
        declared
    } else {
        if let Some(reason) =
            catalogue.application_refusal(name, policy, kind == super::CallKind::Transcript)
        {
            return Err(texts::error_envelope(&reason));
        }
        catalogue
            .tools
            .iter()
            .find(|tool| crate::search::name(tool) == Some(name))
            .cloned()
    };
    Ok(declared.and_then(|tool| tool.get("parameters").cloned()))
}

enum Gate {
    Allowed(Option<Box<RoomContext>>),
    Refused(Answer),
}
pub(super) fn render(event: &ToolCallEvent, result: ToolResult) -> String {
    AiToolResultPart::new(&event.tool_call_id, &event.name, result).as_text()
}

/// `ON_TOOL_CALL`'s verdict on a served call's result, its text and, when they
/// hold an image, its parts, which the hooks then read as the model does.
async fn judge(
    wiring: Option<&TurnWiring>,
    carrying: Option<&RoomContext>,
    event: &mut ToolCallEvent,
    served: Option<(String, Option<Vec<ToolResultPart>>)>,
    execution: &super::Execution,
) -> Result<Answer, ChannelError> {
    // Activation prerequisites are checked again after synchronous hooks finish.
    // Its single report must carry that final verdict.
    let defer_report = event.name == "activate_skill";
    let claim = || !defer_report && !execution.reported.swap(true, Ordering::AcqRel);
    let (served, served_parts) = match served {
        Some((text, parts)) => (Some(text), parts),
        None => (None, None),
    };
    event.result = match &served_parts {
        Some(parts) => Some(ToolResult::Parts(parts.clone()).into_value()),
        None => served.as_ref().map(|text| Value::String(text.clone())),
    };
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
    let mut replacement_parts = None;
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
            let result = ToolResult::Json(Value::Array(parts));
            replacement_parts = result.image_parts();
            Some(render(event, result))
        }
        None => None,
    };
    let replaced = replacement.is_some();
    let answer = if blocked {
        replacement.or_else(|| Some(texts::error_envelope("blocked")))
    } else {
        replacement.or(served)
    };
    // A hook's result stands for the handler's, its images included.
    let parts = match (blocked, replaced) {
        (true, _) => None,
        (false, true) => replacement_parts,
        (false, false) => served_parts,
    };
    Ok(Answer {
        outcome: match (blocked, answer.is_some()) {
            (true, _) => ToolCallOutcome::Blocked,
            (false, true) => ToolCallOutcome::Served,
            (false, false) => ToolCallOutcome::Unserved,
        },
        matches: None,
        whole: false,
        retain: blocked || answer.is_some(),
        skill: None,
        parts: parts.filter(|_| answer.is_some()),
        text: answer.unwrap_or_else(|| texts::unserved(&event.name)),
    })
}
