//! What an ACP agent's `TOOL_CALL_END` row keeps of its output's text
//! (RFC §21.5): Python's `channels/_tool_event_text.py`.
//!
//! The agent read its tool's output itself and no model reads the row's
//! copy, so an output of megabytes would be stored whole for its readers
//! alone: the surfaces that show the call, and the hooks that read the
//! room. The row keeps a readable share of the text and states what it
//! left out; its binary payloads are [`super::row_bound`]'s, which bounds
//! them afterwards.

use serde_json::{Map, Value};

use super::row_bound::{MAX_DEPTH, is_binary_block, is_data_uri};
use crate::tool_eviction::{char_len, edge_preview, omission_marker, splitlines};

/// Text characters a row keeps of a call's longer texts, its display copy,
/// its raw output and its error together, in that order: Python's
/// `TOOL_EVENT_TEXT_MAX_CHARS`.
const ROW_TEXT_MAX_CHARS: usize = 10_000;

/// A text this short is a value of the payload's form (a block's type, an
/// id, a path, a status): never cut, so the display copy stays readable to
/// the surfaces that render it. A longer text past the share is still shown
/// within this many characters. Python's `_FORM_MAX_CHARS`.
const FORM_MAX_CHARS: usize = 256;

/// Lines kept on each side of a diff's change when the lines both of its
/// texts share are left out: Python's `_DIFF_CONTEXT_LINES`.
const DIFF_CONTEXT_LINES: usize = 3;

/// The text characters a row has left to keep: Python's `_TextBudget`.
#[derive(Debug)]
pub(super) struct TextBudget {
    left: usize,
}

impl Default for TextBudget {
    fn default() -> Self {
        Self {
            left: ROW_TEXT_MAX_CHARS,
        }
    }
}

impl TextBudget {
    /// What a text past the budget is shown within.
    fn share(&self) -> usize {
        self.left.max(FORM_MAX_CHARS)
    }

    fn take(&mut self, size: usize) {
        self.left = self.left.saturating_sub(size);
    }

    /// `text` whole while it fits or is a value of the form, else cut
    /// within [`Self::share`]; counted either way.
    fn kept(&mut self, text: String) -> String {
        let length = char_len(&text);
        let text = if length > FORM_MAX_CHARS && length > self.left {
            cut(text, self.share())
        } else {
            text
        };
        self.take(char_len(&text));
        text
    }
}

/// `text` within `budget` characters: its first and last lines, or the
/// start of a single line, stating the lines and characters left out (the
/// preview of an evicted result). `text` itself when the preview would
/// leave nothing out, only its line breaks being past the budget. Python's
/// `_cut`.
fn cut(text: String, budget: usize) -> String {
    let shown = edge_preview(&text, budget, None, None);
    if shown == splitlines(&text).join("\n") {
        text
    } else {
        shown
    }
}

/// Whether `node` is an ACP diff block: a file's text before and after.
/// Python's `_is_diff`.
fn is_diff(node: &Map<String, Value>) -> bool {
    node.get("type").and_then(Value::as_str) == Some("diff")
        && node.get("newText").is_some_and(Value::is_string)
        && node
            .get("oldText")
            .is_none_or(|old| old.is_string() || old.is_null())
}

/// `old` and `new` without the lines both share at their start and at
/// their end, past [`DIFF_CONTEXT_LINES`] of context around the change;
/// each run left out is the same marker in both, so a reader that diffs
/// them reads it as unchanged. `None` when there is no such run. Python's
/// `_around_the_change`.
fn around_the_change(old: &str, new: &str) -> Option<(String, String)> {
    let (old_lines, new_lines) = (splitlines(old), splitlines(new));
    let shortest = old_lines.len().min(new_lines.len());
    let pairs = || old_lines.iter().zip(&new_lines);
    let start = pairs().take_while(|(a, b)| a == b).count();
    let end = old_lines
        .iter()
        .rev()
        .zip(new_lines.iter().rev())
        .take(shortest - start)
        .take_while(|(a, b)| a == b)
        .count();
    let before = start.saturating_sub(DIFF_CONTEXT_LINES);
    let after = end.saturating_sub(DIFF_CONTEXT_LINES);
    if before == 0 && after == 0 {
        return None;
    }
    let trimmed = |lines: &[&str]| -> String {
        let kept = lines.get(before..lines.len() - after).unwrap_or_default();
        let head = (before > 0).then(|| omission_marker(before));
        let tail = (after > 0).then(|| omission_marker(after));
        head.into_iter()
            .chain(kept.iter().map(|line| (*line).to_owned()))
            .chain(tail)
            .collect::<Vec<_>>()
            .join("\n")
    };
    Some((trimmed(&old_lines), trimmed(&new_lines)))
}

/// The characters of a diff's two texts.
fn diff_size(old: Option<&str>, new: &str) -> usize {
    old.map_or(0, char_len) + char_len(new)
}

/// A diff's two texts within what is left, as one: whole while both fit,
/// else the lines both share around the change left out, then, still past
/// what is left, each text cut within an equal part of it; a new file's
/// text (no old text) has it alone. A diff past the budget is still shown
/// within a form value's floor for each of its texts. Python's
/// `_diff_texts`.
fn diff_texts(
    old: Option<String>,
    new: String,
    budget: &mut TextBudget,
) -> (Option<String>, String) {
    if diff_size(old.as_deref(), &new) <= budget.left {
        budget.take(diff_size(old.as_deref(), &new));
        return (old, new);
    }
    let (mut old, mut new) = match old
        .as_deref()
        .and_then(|text| around_the_change(text, &new))
    {
        Some((old, new)) => (Some(old), new),
        None => (old, new),
    };
    let share = budget.left.max(2 * FORM_MAX_CHARS);
    if diff_size(old.as_deref(), &new) > share {
        let part = if old.is_none() { share } else { share / 2 };
        old = old.map(|text| cut(text, part));
        new = cut(new, part);
    }
    budget.take(diff_size(old.as_deref(), &new));
    (old, new)
}

/// A diff block as the row keeps it: its texts first ([`diff_texts`]),
/// then its other members walked as any value. Python's `_kept_diff`.
fn kept_diff(
    node: Map<String, Value>,
    budget: &mut TextBudget,
    depth: usize,
) -> Map<String, Value> {
    let text = |key: &str| node.get(key).and_then(Value::as_str).map(str::to_owned);
    let (old, new) = diff_texts(text("oldText"), text("newText").unwrap_or_default(), budget);
    let (mut old, mut new) = (old, Some(new));
    node.into_iter()
        .map(|(key, value)| {
            let value = match key.as_str() {
                "oldText" => old.take().map_or(value, Value::String),
                "newText" => new.take().map_or(value, Value::String),
                _ => walk_text(value, budget, depth + 1),
            };
            (key, value)
        })
        .collect()
}

/// `value` with the text an ACP agent's tool-end row keeps of it: a text
/// kept while it fits, a longer one past it cut ([`cut`]), a diff block cut
/// as one ([`kept_diff`]); binary blocks and data URIs are not counted. A
/// short text is the payload's form and is kept whole, and a text past the
/// budget is still shown within [`FORM_MAX_CHARS`], so a payload of many
/// values passes the budget by those. Python's `_walk_text`.
pub(super) fn json_text(value: Value, budget: &mut TextBudget) -> Value {
    walk_text(value, budget, 0)
}

/// `text` as the row keeps it: a data URI left to the binary bound, any
/// other text kept within what is left.
fn plain_text(text: String, budget: &mut TextBudget) -> String {
    if is_data_uri(&text) {
        return text;
    }
    budget.kept(text)
}

fn walk_text(value: Value, budget: &mut TextBudget, depth: usize) -> Value {
    if depth > MAX_DEPTH {
        return value;
    }
    match value {
        Value::String(text) => Value::String(plain_text(text, budget)),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| walk_text(item, budget, depth + 1))
                .collect(),
        ),
        Value::Object(node) if is_binary_block(&node) => Value::Object(node),
        Value::Object(node) if is_diff(&node) => Value::Object(kept_diff(node, budget, depth)),
        Value::Object(node) => Value::Object(
            node.into_iter()
                .map(|(key, value)| (key, walk_text(value, budget, depth + 1)))
                .collect(),
        ),
        other @ (Value::Null | Value::Bool(_) | Value::Number(_)) => other,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn lines(prefix: &str, count: usize, ending: &str) -> String {
        (0..count)
            .map(|n| format!("{prefix} {n:05}"))
            .collect::<Vec<_>>()
            .join(ending)
    }

    /// The structured copy, the result and the error as one row keeps them.
    fn kept(structured: Value, result: Value, error: Value) -> (Value, Value, Value) {
        let mut budget = TextBudget::default();
        let structured = json_text(structured, &mut budget);
        let result = json_text(result, &mut budget);
        (structured, result, json_text(error, &mut budget))
    }

    fn first(structured: Value) -> Value {
        kept(structured, Value::Null, Value::Null).0[0].clone()
    }

    fn file(count: usize, changed: Option<usize>) -> String {
        (0..count)
            .map(|n| {
                let value = if Some(n) == changed {
                    "-1".to_owned()
                } else {
                    n.to_string()
                };
                format!("def f{n}(): return {value}")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    // Python: tests/test_tool_event_text.py::TestText::
    // test_a_text_past_the_budget_keeps_its_first_and_last_lines
    #[test]
    fn a_text_past_the_budget_keeps_its_first_and_last_lines() {
        let shown = first(json!([lines("line", 5000, "\n")]));
        let shown = shown.as_str().unwrap();
        assert!(char_len(shown) <= ROW_TEXT_MAX_CHARS);
        assert!(shown.starts_with("line 00000\n") && shown.ends_with("line 04999"));
        assert!(shown.contains("lines omitted"));
    }

    // Python: tests/test_tool_event_text.py::TestText::test_one_line_past_the_budget_keeps_its_start
    #[test]
    fn one_line_past_the_budget_keeps_its_start() {
        let shown = first(json!(["z".repeat(20_000)]));
        let shown = shown.as_str().unwrap();
        assert!(shown.starts_with(&"z".repeat(9_000)) && shown.ends_with("chars truncated ...]"));
    }

    // Python: tests/test_tool_event_text.py::TestText::
    // test_the_structured_copy_comes_first_then_the_result_then_the_error
    #[test]
    fn the_structured_copy_comes_first_then_the_result_then_the_error() {
        let text = lines("line", 5000, "\n");
        let (copy, result, error) = kept(json!([text]), json!(text), json!(text));
        assert!(char_len(copy[0].as_str().unwrap()) > 9_000);
        for kept in [result, error] {
            let length = char_len(kept.as_str().unwrap());
            assert!(length > 0 && length <= 256);
        }
    }

    // Python: tests/test_tool_event_text.py::TestText::test_a_short_value_is_kept_whole_past_the_budget
    #[test]
    fn a_short_value_is_kept_whole_past_the_budget() {
        let value = json!({"type": "y".repeat(256), "path": "/a"});
        let (_, result, _) = kept(json!(["x".repeat(10_000)]), value.clone(), Value::Null);
        assert_eq!(result, value);
    }

    // Python: tests/test_tool_event_text.py::TestText::test_binary_payloads_are_not_counted
    #[test]
    fn binary_payloads_are_not_counted() {
        let uri = format!("data:image/png;base64,{}", "A".repeat(600_000));
        let image = json!({"type": "image", "data": "B".repeat(600_000), "mimeType": "image/png"});
        let copy = json!([uri, image, "x".repeat(9_000)]);
        assert_eq!(kept(copy.clone(), Value::Null, Value::Null).0, copy);
    }

    // Python: tests/test_tool_event_text.py::TestText::
    // test_a_text_past_the_budget_by_its_line_breaks_alone_is_kept_whole
    #[test]
    fn a_text_past_the_budget_by_its_line_breaks_alone_is_kept_whole() {
        let text = lines("abc", 950, "\r\n");
        assert!(char_len(&text) > ROW_TEXT_MAX_CHARS);
        assert_eq!(first(json!([text])), json!(text));
    }

    // Python: tests/test_tool_event_text.py::TestText::test_json_deeper_than_the_walk_is_kept_as_it_is
    #[test]
    fn json_deeper_than_the_walk_is_kept_as_it_is() {
        let mut deep = json!("x".repeat(20_000));
        for _ in 0..40 {
            deep = json!([deep]);
        }
        assert_eq!(first(json!([deep.clone()])), deep);
    }

    // Python: tests/test_tool_event_text.py::TestText::
    // test_an_image_block_with_an_empty_payload_is_not_walked
    #[test]
    fn an_image_block_with_an_empty_payload_is_not_walked() {
        let node = json!({"type": "image", "source": {"data": ""}, "caption": "c".repeat(20_000)});
        assert_eq!(first(json!([node.clone()])), node);
    }

    // Python: tests/test_tool_event_text.py::TestDiff::test_a_diff_that_fits_is_kept_whole
    #[test]
    fn a_diff_that_fits_is_kept_whole() {
        let diff = json!({"type": "diff", "path": "/a.py", "oldText": file(20, None), "newText": file(20, Some(3))});
        assert_eq!(first(json!([diff.clone()])), diff);
    }

    // Python: tests/test_tool_event_text.py::TestDiff::test_a_diff_past_the_budget_keeps_its_change_with_context
    #[test]
    fn a_diff_past_the_budget_keeps_its_change_with_context() {
        let diff = json!({"type": "diff", "path": "/a.py", "oldText": file(600, None), "newText": file(600, Some(300))});
        let kept = first(json!([diff]));
        let keys: Vec<&String> = kept.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["type", "path", "oldText", "newText"]);
        let old: Vec<&str> = kept["oldText"].as_str().unwrap().split('\n').collect();
        let new: Vec<&str> = kept["newText"].as_str().unwrap().split('\n').collect();
        assert_eq!(
            (old[0], new[0]),
            ("[... 297 lines omitted ...]", "[... 297 lines omitted ...]")
        );
        assert_eq!(old.last(), Some(&"[... 296 lines omitted ...]"));
        assert_eq!(new.last(), Some(&"[... 296 lines omitted ...]"));
        assert!(old.contains(&"def f300(): return 300") && new.contains(&"def f300(): return -1"));
        assert_eq!((old.len(), new.len()), (9, 9));
    }

    // Python: tests/test_tool_event_text.py::TestDiff::
    // test_a_diffs_other_members_are_walked_after_its_texts
    #[test]
    fn a_diffs_other_members_are_walked_after_its_texts() {
        let diff = json!({
            "type": "diff",
            "path": "/a.py",
            "oldText": file(20, None),
            "newText": file(20, Some(3)),
            "_meta": {"note": "n".repeat(50_000)}
        });
        let (copy, _, _) = kept(
            json!([diff.clone(), "x".repeat(9_000)]),
            Value::Null,
            Value::Null,
        );
        assert_eq!(
            (&copy[0]["oldText"], &copy[0]["newText"]),
            (&diff["oldText"], &diff["newText"])
        );
        assert!(char_len(copy[0]["_meta"]["note"].as_str().unwrap()) < 10_000);
        assert!(char_len(copy[1].as_str().unwrap()) <= 256);
    }

    // Python: tests/test_tool_event_text.py::TestDiff::test_a_new_file_keeps_the_share_and_no_old_text
    #[test]
    fn a_new_file_keeps_the_share_and_no_old_text() {
        let kept = first(json!([{"type": "diff", "path": "/new.py", "newText": file(2000, None)}]));
        assert!(kept.get("oldText").is_none());
        let length = char_len(kept["newText"].as_str().unwrap());
        assert!(length > 9_000 && length <= ROW_TEXT_MAX_CHARS);
    }

    // Python: tests/test_tool_event_text.py::TestDiff::
    // test_a_rewrite_still_past_the_budget_cuts_both_texts_equally
    #[test]
    fn a_rewrite_still_past_the_budget_cuts_both_texts_equally() {
        let diff = json!({"type": "diff", "path": "/a.txt", "oldText": lines("old", 2000, "\n"), "newText": lines("new", 2000, "\n")});
        let kept = first(json!([diff]));
        for (key, last) in [("oldText", "old 01999"), ("newText", "new 01999")] {
            let text = kept[key].as_str().unwrap();
            assert!((4_501..=5_000).contains(&char_len(text)) && text.ends_with(last));
        }
    }

    // Python: tests/test_tool_event_text.py::TestDiff::
    // test_a_diff_past_the_budget_is_still_shown_within_the_floor
    #[test]
    fn a_diff_past_the_budget_is_still_shown_within_the_floor() {
        let diff = json!({"type": "diff", "path": "/a.py", "oldText": file(600, None), "newText": file(600, Some(300))});
        let (copy, _, _) = kept(json!(["x".repeat(10_000), diff]), Value::Null, Value::Null);
        assert!(
            copy[1]["newText"]
                .as_str()
                .unwrap()
                .contains("def f300(): return -1")
        );
    }
}
