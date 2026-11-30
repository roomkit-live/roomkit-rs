//! One ACP call's merged state and the three views of its result.

use roomkit::ToolCallReport;
use roomkit::model::{Metadata, ToolCall, ToolCallContent, ToolCallOutcome, ToolCallStatus};
use roomkit_ai::ToolResult;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::encoding::{display_content, result_text};

pub(super) const TURN_ENDED: &str = "The ACP turn ended before the tool reported a result";

pub(super) struct Call {
    pub(super) request: ToolCall,
    pub(super) started: bool,
    /// The agent asked RoomKit's permission for the call: a request still
    /// pending announces the call for the turn's cut (RFC §9.3).
    pub(super) asked: bool,
    pub(super) finished: bool,
    pub(super) decision: Option<crate::channel::permissions::Decision>,
    since: Instant,
    result: Value,
    display: Option<Value>,
}

impl Call {
    pub(super) fn new(id: &str) -> Self {
        Self {
            request: ToolCall::new(id, "tool", Metadata::new()),
            started: false,
            asked: false,
            finished: false,
            decision: None,
            since: Instant::now(),
            result: Value::Null,
            display: None,
        }
    }

    pub(super) fn merge(&mut self, update: &Value) {
        if let Some(title) = update
            .get("title")
            .and_then(Value::as_str)
            .filter(|title| !title.is_empty())
        {
            title.clone_into(&mut self.request.name);
        } else if self.request.name == "tool"
            && let Some(kind) = update.get("kind").and_then(Value::as_str)
        {
            kind.clone_into(&mut self.request.name);
        }
        if let Some(input) = update.get("rawInput").filter(|v| !v.is_null()) {
            self.request.arguments = if let Value::Object(fields) = input {
                fields.clone()
            } else {
                Metadata::from_iter([("value".to_owned(), input.clone())])
            };
        }
        if let Some(result) = update.get("rawOutput").filter(|v| !v.is_null()) {
            self.result = result.clone();
        }
        if let Some(display) = update.get("content").filter(|v| !v.is_null()) {
            self.display = Some(display_content(display.clone()));
        }
    }

    /// RoomKit answered the agent's permission request with a rejection: it
    /// refused the call, or its handler failed deciding it.
    fn rejected(&self) -> bool {
        self.decision
            .as_ref()
            .is_some_and(|decision| !decision.approved)
    }

    pub(super) fn start(&self) -> ToolCallContent {
        let mut row = ToolCallContent::new(&self.request.name, &self.request.id);
        row.arguments.clone_from(&self.request.arguments);
        row
    }

    pub(super) fn end(&mut self, failed: bool, interrupted: bool) -> End {
        self.finished = true;
        let outcome = self.end_outcome(failed, interrupted);
        let reported = self.reported_result();
        let mut row = self.end_row(&reported, outcome, interrupted);
        let report = self.report(&row, &reported, outcome, failed);
        let preview = end_preview(&row, &reported);
        let from_output = error_from_output(outcome, interrupted, &reported);
        bound_row(&mut row, from_output.then_some(&reported));
        let observe_only = self.decision.as_ref().is_some_and(|decision| {
            outcome == ToolCallOutcome::Refused && decision.channel_refused
                || decision.failure.is_some() && failed
        });
        End {
            observe_only,
            row,
            report,
            preview,
        }
    }

    /// How the call ended: RoomKit's decision on its permission when the
    /// call did not run, cancelled when the turn ended under it, else what
    /// the agent said. Python's `_end_outcome`.
    fn end_outcome(&self, failed: bool, interrupted: bool) -> ToolCallOutcome {
        match (failed, interrupted) {
            _ if self.rejected() && (failed || interrupted) => {
                if self.decision.as_ref().is_some_and(|d| d.failure.is_some()) {
                    ToolCallOutcome::Failed
                } else {
                    ToolCallOutcome::Refused
                }
            }
            (_, true) => ToolCallOutcome::Cancelled,
            (true, false) => ToolCallOutcome::Failed,
            (false, false) => ToolCallOutcome::Served,
        }
    }

    /// What the call's reports read as its result: the agent's raw output,
    /// else its display. The stored row keeps the raw output alone (RFC
    /// §21.5). Python's `_ToolEnd.result`.
    fn reported_result(&self) -> Value {
        if self.result.is_null() {
            self.display.clone().unwrap_or(Value::Null)
        } else {
            self.result.clone()
        }
    }

    fn report(
        &self,
        row: &ToolCallContent,
        reported: &Value,
        outcome: ToolCallOutcome,
        failed: bool,
    ) -> ToolCallReport {
        let body = if outcome == ToolCallOutcome::Cancelled {
            // Cancellation's envelope uses Python's default ASCII escaping.
            roomkit_ai::dumps(
                &json!({"error": "Tool call cancelled", "tool": self.request.name,
                "hint": "The turn ended before its result."}),
            )
        } else if failed {
            row.error.clone().unwrap_or_default()
        } else {
            result_text(reported)
        };
        let mut report =
            ToolCallReport::new(self.request.clone()).ended(outcome, Value::String(body));
        report.refused_but_ran = row.refused_but_ran;
        report.error_detail = self
            .decision
            .as_ref()
            .and_then(|d| d.failure.clone().or(d.refusal_detail.clone()));
        report
    }

    /// The row the call's end stores: the agent's raw output as its result
    /// and its display as the structured copy, each once; a call that sent
    /// no raw output keeps its display in the copy alone.
    fn end_row(
        &self,
        reported: &Value,
        outcome: ToolCallOutcome,
        interrupted: bool,
    ) -> ToolCallContent {
        let failed = outcome != ToolCallOutcome::Served;
        let error = self.end_error(reported, failed, interrupted);
        let mut row = self.start();
        row.result = self.result.clone();
        row.error = error;
        row.status = if failed {
            ToolCallStatus::Failed
        } else {
            ToolCallStatus::Completed
        };
        row.outcome = Some(outcome);
        row.refused_but_ran = self.rejected() && outcome == ToolCallOutcome::Served;
        row.duration_ms = Some(u64::try_from(self.since.elapsed().as_millis()).unwrap_or(u64::MAX));
        row.structured_content = self
            .display
            .as_ref()
            .map(|display| Metadata::from_iter([("acp_content".to_owned(), display.clone())]));
        row
    }
    fn end_error(&self, result: &Value, failed: bool, interrupted: bool) -> Option<String> {
        if interrupted {
            Some(if self.rejected() {
                let decision = self.decision.as_ref();
                decision
                    .and_then(|d| d.failure_error.clone())
                    .unwrap_or_else(|| {
                        let reason = decision
                            .and_then(|d| d.refusal.clone())
                            .filter(|r| !r.is_empty())
                            .unwrap_or_else(|| format!("Tool '{}' was denied", self.request.name));
                        roomkit_ai::dumps(&json!({"error": reason}))
                    })
            } else {
                TURN_ENDED.to_owned()
            })
        } else {
            (failed && !result.is_null()).then(|| output_error(result))
        }
    }
}

/// Whether a call's error is its output as text: a failed call the turn
/// did not cut, whose output says why. Python's
/// `_ToolEnd.error_from_output`.
fn error_from_output(outcome: ToolCallOutcome, interrupted: bool, reported: &Value) -> bool {
    !interrupted && outcome != ToolCallOutcome::Served && !reported.is_null()
}

/// The error of a failed call that gave none: its output as text, its
/// binary payloads bounded first, as the text of a raw output carrying a
/// screenshot would put its base64 in the error whole. Python's
/// `_output_error`.
fn output_error(output: &Value) -> String {
    let (bounded, _) = ToolResult::Json(output.clone()).into_external_event_payload(None);
    result_text(&bounded)
}

/// The live end's preview: the error, else what the reports read as the
/// result, in 500 characters.
fn end_preview(row: &ToolCallContent, reported: &Value) -> String {
    row.error
        .clone()
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| result_text(reported))
        .chars()
        .take(500)
        .collect()
}

/// The row as it is stored: its text within the row's share, the display
/// copy first, then the result, then the error, then its binary payloads
/// within theirs (RFC §21.5). An error that is the output as text
/// (`error_source`) is written again from the share of the output the row
/// keeps, so it stays the text of a value. The report and the live end are
/// made before: they read the call whole.
fn bound_row(row: &mut ToolCallContent, error_source: Option<&Value>) {
    let result = ToolResult::Json(std::mem::take(&mut row.result));
    let structured = row.structured_content.take().map(Value::Object);
    let error = match error_source {
        Some(output) => Some(output.clone()),
        None => row.error.take().map(Value::String),
    };
    let (result, structured, error) = result.into_external_event_text(structured, error);
    let (result, structured) = result.into_external_event_payload(structured);
    row.result = result;
    row.error = error.map(|kept| {
        if error_source.is_some() {
            return output_error(&kept);
        }
        kept.as_str()
            .map_or_else(|| result_text(&kept), str::to_owned)
    });
    row.structured_content = structured.and_then(|value| {
        let Value::Object(fields) = value else {
            return None;
        };
        Some(fields)
    });
}

pub(super) struct End {
    pub(super) observe_only: bool,
    pub(super) row: ToolCallContent,
    pub(super) report: ToolCallReport,
    pub(super) preview: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    // Python: tests/test_channels/test_acp.py::TestACPChannel::
    // test_a_tool_end_keeps_a_bounded_share_of_acp_images
    #[test]
    fn test_a_tool_end_keeps_a_bounded_share_of_acp_images() {
        let shot = "A".repeat(300 * 1024);
        let image = json!({"type": "image", "data": shot, "mimeType": "image/png"});
        let mut call = Call::new("bounded");
        call.merge(&json!({
            "rawOutput": [image.clone(), image.clone(), image.clone()],
            "content": [{"type": "content", "content": image}]
        }));
        let end = call.end(false, false);
        let kept = json!([end.row.result, end.row.structured_content]).to_string();
        assert_eq!(kept.matches(&shot).count(), 1);
        assert_eq!(kept.matches("not kept in the event").count(), 3);
        // The agent already read its raw result; its observer receives that.
        assert_eq!(
            end.report.result.as_str().unwrap().matches(&shot).count(),
            3
        );
    }

    // Python: tests/test_channels/test_acp.py::TestACPChannel::
    // test_a_failed_acp_tool_error_is_bounded_too
    #[test]
    fn test_a_failed_acp_tool_error_is_bounded_too() {
        let shot = "A".repeat(300 * 1024);
        let image = json!({"type": "image", "data": shot, "mimeType": "image/png"});
        let mut call = Call::new("failed");
        call.merge(&json!({"rawOutput": [image.clone(), image.clone(), image], "content": []}));
        let end = call.end(true, false);
        assert_eq!(end.row.status, ToolCallStatus::Failed);
        let error = end.row.error.as_ref().unwrap();
        assert_eq!(error.matches(&shot).count(), 1);
        assert_eq!(error.matches("not kept in the event").count(), 2);
        assert_eq!(end.report.result, Value::String(error.clone()));
    }

    // Python: tests/test_channels/test_acp.py::TestACPChannel::
    // test_a_failed_tool_end_keeps_a_bounded_share_of_its_error
    #[test]
    fn test_a_failed_tool_end_keeps_a_bounded_share_of_its_error() {
        let stderr = (0..5000)
            .map(|n| format!("error {n:05}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut call = Call::new("failed-text");
        call.merge(&json!({"rawOutput": {"stderr": stderr}}));
        let end = call.end(true, false);
        assert_eq!(end.row.status, ToolCallStatus::Failed);
        let kept = end.row.result["stderr"].as_str().unwrap();
        assert!((9_001..=10_000).contains(&kept.chars().count()));
        assert!(kept.ends_with("error 04999"));
        // The error is the output as text, written from what is left of it:
        // still JSON its readers decode.
        let error: Value = serde_json::from_str(end.row.error.as_ref().unwrap()).unwrap();
        let shown = error["stderr"].as_str().unwrap();
        assert!(shown.chars().count() <= 256 && shown.contains("lines omitted"));
        assert!(shown.starts_with("error 00000\n") && shown.ends_with("error 04999"));
        // Its report reads the error whole.
        let reported: Value = serde_json::from_str(end.report.result.as_str().unwrap()).unwrap();
        assert_eq!(reported, json!({"stderr": stderr}));
    }

    // Python: tests/test_channels/test_acp.py::TestACPChannel::
    // test_a_tool_end_without_raw_output_keeps_its_display_once
    #[test]
    fn test_a_tool_end_without_raw_output_keeps_its_display_once() {
        let display =
            json!([{"type": "content", "content": {"type": "text", "text": "Visible result"}}]);
        let mut call = Call::new("display-only");
        call.merge(&json!({"content": display}));
        let end = call.end(false, false);
        assert_eq!(end.row.result, Value::Null);
        assert_eq!(
            end.row.structured_content,
            Some(Metadata::from_iter([("acp_content".to_owned(), display)]))
        );
        // Its report and its live end still read the display as its result.
        assert!(
            end.report
                .result
                .as_str()
                .unwrap()
                .contains("Visible result")
        );
        assert!(end.preview.contains("Visible result"));
    }

    // Python: tests/test_channels/test_acp.py::TestACPChannel::
    // test_a_tool_end_keeps_a_bounded_share_of_acp_text
    #[test]
    fn test_a_tool_end_keeps_a_bounded_share_of_acp_text() {
        let text = (0..5000)
            .map(|n| format!("line {n:05}"))
            .collect::<Vec<_>>()
            .join("\n");
        let shot = "A".repeat(300 * 1024);
        let mut call = Call::new("bounded-text");
        call.merge(&json!({
            "rawOutput": {"stdout": text, "exit_code": 0},
            "content": [
                {"type": "content", "content": {"type": "text", "text": text}},
                {"type": "content", "content": {"type": "image", "data": shot, "mimeType": "image/png"}}
            ]
        }));
        let end = call.end(false, false);
        let blocks = &end.row.structured_content.as_ref().unwrap()["acp_content"];
        assert_eq!(blocks[0]["content"]["type"], "text");
        assert_eq!(blocks[1]["content"]["type"], "image");
        let shown = blocks[0]["content"]["text"].as_str().unwrap();
        assert!((9_001..=10_000).contains(&shown.chars().count()));
        assert!(shown.starts_with("line 00000\n") && shown.ends_with("line 04999"));
        assert!(shown.contains("lines omitted"));
        assert_eq!(blocks[1]["content"]["data"], shot.as_str());
        let raw = &end.row.result;
        assert_eq!(raw["exit_code"], 0);
        let stdout = raw["stdout"].as_str().unwrap();
        assert!(stdout.chars().count() <= 256 && stdout.contains("lines omitted"));
    }
}
