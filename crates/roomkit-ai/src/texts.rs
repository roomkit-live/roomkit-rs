//! What the model reads of a call that did not serve (RFC §6.4, §9.3,
//! §21.1): one text per cause, the same on every door, as the reference
//! implementation writes them.

use roomkit::model::Metadata;
use serde_json::Value;

/// `reason` as the model reads a refusal or a failure: `{"error":
/// "<reason>"}`.
pub fn error_envelope(reason: &str) -> String {
    format!("{{\"error\": {}}}", quoted(reason))
}

/// A call under an id another call of its round holds (RFC §12.4). Python's
/// `call_id_in_flight_error`.
pub fn call_id_in_flight(id: &str) -> String {
    error_envelope(&format!("Tool call '{id}' has not had its result yet"))
}

/// A call to a name the turn does not carry (RFC §21.1).
pub fn not_declared(name: &str) -> String {
    error_envelope(&format!("Tool '{name}' is not declared."))
}

/// A call to a name no tool carries while Tool Search hides a catalogue: none
/// exists, and how to find the right one (RFC §21.1). Python's
/// `unknown_tool_error(name, searching=True)`.
#[doc(hidden)]
pub fn no_such_tool(name: &str) -> String {
    let error = quoted(&format!("No tool named '{name}' exists."));
    let hint = quoted(
        "Check the spelling, or call find_tools(query=<the task>) to discover the right tool.",
    );
    format!("{{\"error\": {error}, \"hint\": {hint}}}")
}

/// A call to `name` repeated with identical arguments, already made `repeats`
/// times this turn (RFC §6.4). Python's `_repeated_call_guard`.
pub(crate) fn repeated_call(name: &str, repeats: u32) -> String {
    let error = quoted(&format!(
        "You already called '{name}' with these EXACT arguments {repeats} time(s) this turn \u{2014} repeating it cannot yield anything new."
    ));
    let hint = quoted(
        "STOP repeating this call. Use the results you already have, or try genuinely different arguments.",
    );
    format!("{{\"error\": {error}, \"hint\": {hint}}}")
}

/// A call to a tool withdrawn for the turn, by `BEFORE_AI_GENERATION` or
/// `AFTER_TOOL_ROUND` (RFC §6.4).
pub(crate) fn not_available(name: &str) -> String {
    error_envelope(&format!("Tool '{name}' is not available in this turn."))
}

/// A call to a tool the policy denies (RFC §21.1).
#[doc(hidden)]
pub fn not_permitted(name: &str) -> String {
    error_envelope(&format!(
        "Tool '{name}' is not permitted by the agent's tool policy."
    ))
}

/// A call whose arguments do not fit the tool's schema (RFC §21.1).
pub fn invalid_arguments(name: &str, why: &str) -> String {
    error_envelope(&format!("Invalid arguments for '{name}': {why}"))
}

/// A call whose arguments a `BEFORE_TOOL_USE` hook left that do not fit the
/// tool's schema (RFC §21.1).
pub fn invalid_rewritten_arguments(name: &str, why: &str) -> String {
    error_envelope(&format!("Invalid rewritten arguments for '{name}': {why}"))
}

/// A call nothing served, neither its tool nor a hook (RFC §9.3).
pub fn unserved(name: &str) -> String {
    error_envelope(&format!("No handler for tool {name}"))
}

/// A call whose tool raised an error of `kind` (RFC §9.3).
pub fn failed(name: &str, kind: &str) -> String {
    error_envelope(&format!("Tool '{name}' failed ({kind})"))
}

/// A call the response cut short over its arguments, which never ran (RFC
/// §6.4): the model may call again, with less if it ran out of room.
pub fn cut_call_error(name: &str) -> Metadata {
    envelope_with_hint(
        "Tool call cut off",
        name,
        "This call was cut off before its arguments were complete, so it did not run. \
         Call it again if it is still needed, with shorter arguments if the response ran out \
         of room.",
    )
}

/// A call the model wrote with arguments that read as no object, which never
/// ran (RFC §6.4).
pub fn unreadable_call_error(name: &str) -> Metadata {
    envelope_with_hint(
        "Tool call arguments unreadable",
        name,
        "This call's arguments are not a JSON object, so it did not run. Call it again with \
         arguments that are a valid JSON object matching the tool's parameters.",
    )
}

/// The error returned to the model for a call marked as partial.
pub fn partial_call_error(name: &str, garbled: bool) -> Metadata {
    if garbled {
        unreadable_call_error(name)
    } else {
        cut_call_error(name)
    }
}

pub(crate) fn cut(name: &str) -> String {
    crate::skills::dumps(&Value::Object(cut_call_error(name)))
}

pub(crate) fn unreadable(name: &str) -> String {
    crate::skills::dumps(&Value::Object(unreadable_call_error(name)))
}

/// A model error in its output order.
fn envelope_with_hint(error: &str, name: &str, hint: &str) -> Metadata {
    Metadata::from_iter([
        ("error".into(), error.into()),
        ("tool".into(), name.into()),
        ("hint".into(), hint.into()),
    ])
}

/// `text` as a JSON string, as Python's `json.dumps` writes it: every
/// character past ASCII escaped.
fn quoted(text: &str) -> String {
    crate::skills::dumps(&Value::String(text.to_owned()))
}

/// `text` cut to `limit` characters with a note saying so, as the
/// reference implementation's `bounded_result` cuts a tool's result for a
/// model that reads it whole: the note counts within the bound.
pub fn bounded_result(text: &str, limit: usize) -> String {
    let chars = text.chars().count();
    if chars <= limit {
        return text.to_owned();
    }
    let notice = format!("\n... [truncated: the result was {chars} characters]");
    let room = limit.saturating_sub(notice.chars().count());
    let kept: String = text.chars().take(room).collect();
    if room == 0 {
        return text.chars().take(limit).collect();
    }
    format!("{kept}{notice}")
}

/// `parts` with their text within `limit` characters and their images kept
/// in place (RFC §21.5), for a model that reads a tool's images whole, and
/// whether a text was cut: Python's `bounded_parts`. Each text is kept while
/// it fits; the one past the bound is cut as [`bounded_result`] cuts a text,
/// and the texts after it are left out.
#[must_use]
pub fn bounded_parts(
    parts: &[crate::ToolResultPart],
    limit: usize,
) -> (Vec<crate::ToolResultPart>, bool) {
    use crate::ToolResultPart;
    let mut left = limit;
    let mut cut = false;
    let mut kept = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            ToolResultPart::Image(_) => kept.push(part.clone()),
            ToolResultPart::Text(text) => {
                let chars = text.text.chars().count();
                if chars <= left {
                    left -= chars;
                    kept.push(part.clone());
                } else {
                    cut = true;
                    if left > 0 {
                        kept.push(ToolResultPart::Text(crate::AiTextPart::new(
                            bounded_result(&text.text, left),
                        )));
                        left = 0;
                    }
                }
            }
        }
    }
    (kept, cut)
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    fn image() -> crate::ToolResultPart {
        crate::ToolResultPart::Image(crate::AiImagePart::new("data:image/png;base64,AAAA"))
    }

    fn text(text: &str) -> crate::ToolResultPart {
        crate::ToolResultPart::Text(crate::AiTextPart::new(text))
    }

    // Python: tests/test_tool_results.py::TestResultParts::test_parts_within_the_bound_are_kept_whole
    #[test]
    fn parts_within_the_bound_are_kept_whole() {
        let parts = vec![text("short"), image(), text("tail")];
        assert_eq!(bounded_parts(&parts, 100), (parts, false));
    }

    // Python: tests/test_tool_results.py::TestResultParts::test_the_text_past_the_bound_is_cut_and_the_images_kept_in_place
    #[test]
    fn the_text_past_the_bound_is_cut_and_the_images_kept_in_place() {
        let parts = vec![
            text(&"x".repeat(60)),
            image(),
            text(&"y".repeat(100)),
            image(),
            text("dropped"),
        ];
        let (kept, cut) = bounded_parts(&parts, 100);
        assert!(cut);
        assert_eq!(kept.len(), 4);
        assert_eq!(kept[0], parts[0]);
        assert_eq!(kept[1], image());
        let crate::ToolResultPart::Text(cut_text) = &kept[2] else {
            panic!("the third part is the cut text");
        };
        assert_eq!(cut_text.text.chars().count(), 40);
        assert_eq!(kept[3], image());
    }

    #[test]
    fn each_refusal_reads_its_cause() {
        assert_eq!(
            [
                not_declared("no_such_tool"),
                not_permitted("admin_wipe"),
                invalid_arguments("lookup", "missing required argument 'order'"),
                failed("lookup", "RuntimeError"),
            ],
            [
                r#"{"error": "Tool 'no_such_tool' is not declared."}"#,
                r#"{"error": "Tool 'admin_wipe' is not permitted by the agent's tool policy."}"#,
                r#"{"error": "Invalid arguments for 'lookup': missing required argument 'order'"}"#,
                r#"{"error": "Tool 'lookup' failed (RuntimeError)"}"#,
            ]
        );
    }

    /// Python's `json.dumps` escapes every character past ASCII in the
    /// words the model reads, a tool's name included.
    #[test]
    fn a_refusal_escapes_what_is_past_ascii() {
        assert_eq!(
            not_declared("réserver"),
            r#"{"error": "Tool 'r\u00e9server' is not declared."}"#
        );
    }

    #[test]
    fn a_cut_call_reads_as_json_with_its_hint() {
        let text = cut("lookup");
        let read: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            (read["error"].as_str(), read["tool"].as_str()),
            (Some("Tool call cut off"), Some("lookup"))
        );
    }
}
