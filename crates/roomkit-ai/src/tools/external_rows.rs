//! Share the event payload bound with channels whose tools run externally.

use serde_json::Value;

use super::ToolResult;
use super::row_text::{self, TextBudget};

impl ToolResult {
    /// The external tool's stored payload, under the same shared binary
    /// budget as the local loop's rows (RFC §21.5), display copy first.
    /// Technical bridge for ACP; it does not change the agent's own result.
    #[doc(hidden)]
    #[must_use]
    pub fn into_external_event_payload(self, structured: Option<Value>) -> (Value, Option<Value>) {
        self.into_row_payload(structured)
    }

    /// The external agent's output with the text its stored row keeps of
    /// it, display copy, raw output and error within one budget, in that
    /// order (RFC §21.5); its binary payloads are left to
    /// [`Self::into_external_event_payload`], which bounds them afterwards.
    /// `error` is a value: the error's text, or the output a failed call's
    /// error is written from, which the caller writes again from what is
    /// kept. Python's `tool_event_text`. Technical bridge for ACP, whose
    /// output is JSON (a text output is a JSON string): a text or parts
    /// result is kept as it is.
    #[doc(hidden)]
    #[must_use]
    pub fn into_external_event_text(
        self,
        structured: Option<Value>,
        error: Option<Value>,
    ) -> (Self, Option<Value>, Option<Value>) {
        let mut budget = TextBudget::default();
        let structured = structured.map(|copy| row_text::json_text(copy, &mut budget));
        let result = match self {
            Self::Json(value) => Self::Json(row_text::json_text(value, &mut budget)),
            other @ (Self::Text(_) | Self::Parts(_)) => other,
        };
        let error = error.map(|value| row_text::json_text(value, &mut budget));
        (result, structured, error)
    }
}
