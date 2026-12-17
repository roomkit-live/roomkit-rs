//! Forward calls and their outcomes to the voice session that handed them over.
use crate::{ReasoningRequest, ReportCallOptions, ReportRefusalOptions};
use roomkit::voice::VoiceFuture;
use roomkit::{
    ChannelError, ToolCallReport,
    model::{Metadata, ToolCallOutcome},
};
use roomkit_ai::{
    DrivenTurnObserver, ToolCallContext, ToolError, ToolHandler, ToolResult,
    ToolTurnContextOptions, tool_turn_context,
};

#[derive(Debug)]
pub(super) struct Relay {
    pub(super) request: ReasoningRequest,
}

impl Relay {
    pub(super) fn definitions(&self) -> Vec<Metadata> {
        self.request
            .tools
            .iter()
            .filter_map(serde_json::Value::as_object)
            .filter(|tool| {
                tool.get("name")
                    .and_then(roomkit_core::model::truthy_python_str)
                    .is_some()
            })
            .map(|tool| {
                ["name", "description", "parameters", "changes_state"]
                    .into_iter()
                    .filter_map(|key| tool.get(key).map(|value| (key.to_owned(), value.clone())))
                    .collect()
            })
            .collect()
    }
    pub(super) fn handler(&self) -> ToolHandler {
        let request = self.request.clone();
        ToolHandler::new(move |name, arguments| {
            let request = request.clone();
            async move {
                let fail = |err: ChannelError| {
                    let kind = err
                        .downcast_ref::<roomkit::ClassedError>()
                        .map_or("RuntimeError", |err| err.class());
                    tracing::error!(tool = %name, %err, "Reasoning tool failed");
                    ToolError::Failed(roomkit_ai::texts::failed(&name, kind))
                };
                if let Some(execute) = &request.execute_tool_call {
                    let result = execute(name.clone(), arguments).await.map_err(fail)?;
                    if result.refused {
                        return Err(ToolError::Refused(result.text));
                    }
                    if result.is_error {
                        return Err(ToolError::Failed(result.text));
                    }
                    return Ok(ToolResult::Text(result.text));
                }
                let execute = request.execute_tool.as_ref().ok_or_else(|| {
                    ToolError::Failed(roomkit_ai::texts::error_envelope(&format!(
                        "No tool executor available for {name}"
                    )))
                })?;
                execute(name.clone(), arguments)
                    .await
                    .map(ToolResult::Text)
                    .map_err(fail)
            }
        })
    }
}

impl DrivenTurnObserver for Relay {
    fn report(&self, reported: ToolCallReport, provider_served: bool) -> VoiceFuture<'static> {
        let request = self.request.clone();
        Box::pin(async move {
            let call = reported.call;
            let text = reported.result.as_str().unwrap_or_default().to_owned();
            let outcome = reported.outcome.unwrap_or(ToolCallOutcome::Failed);
            let refused = outcome == ToolCallOutcome::Refused;
            let cancelled = outcome == ToolCallOutcome::Cancelled;
            if !provider_served && outcome != ToolCallOutcome::Served {
                if let Some(report) = &request.report_refusal {
                    let options = ToolTurnContextOptions {
                        call: Some(ToolCallContext {
                            tool_call_id: call.id,
                            ..Default::default()
                        }),
                        ..Default::default()
                    };
                    let result = ReportRefusalOptions {
                        cancelled,
                        refused,
                        detail: reported.error_detail,
                    };
                    tool_turn_context(options, report(call.name, call.arguments, text, result))
                        .await??;
                }
            } else if provider_served && let Some(report) = &request.report_call {
                let result = ReportCallOptions {
                    is_error: outcome != ToolCallOutcome::Served,
                    tool_call_id: Some(call.id),
                    detail: reported.error_detail,
                };
                report(call.name, call.arguments, text, result).await?;
            }
            Ok(())
        })
    }
}
