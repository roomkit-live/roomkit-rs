//! A call's result as the reference implementation's SDK models it
//! (`CallToolResult`), as JSON, for a host relaying it (RFC §21.2, HITL
//! 9727e774): each member the model has, in its order, one the server left
//! out at the model's default (`null`, `false`, `"complete"`), one the
//! model does not have left out; each part of `content` with the members
//! its kind has, the same way.

use rmcp::model::CallToolResult;
use roomkit::model::Metadata;
use serde_json::{Map, Value};

/// The members of a part of `content` of each kind, by its `type`, in the
/// model's order.
const PARTS: [(&str, &[&str]); 5] = [
    ("text", &["type", "text", "annotations", "_meta"]),
    (
        "image",
        &["type", "data", "mimeType", "annotations", "_meta"],
    ),
    (
        "audio",
        &["type", "data", "mimeType", "annotations", "_meta"],
    ),
    (
        "resource_link",
        &[
            "name",
            "title",
            "uri",
            "description",
            "mimeType",
            "size",
            "icons",
            "annotations",
            "_meta",
            "type",
        ],
    ),
    ("resource", &["type", "resource", "annotations", "_meta"]),
];

/// The members of an embedded resource's contents, a text's or a blob's.
const TEXT_CONTENTS: &[&str] = &["uri", "mimeType", "_meta", "text"];
const BLOB_CONTENTS: &[&str] = &["uri", "mimeType", "_meta", "blob"];

/// The members of a part's annotations, and of a resource link's icon.
const ANNOTATIONS: &[&str] = &["audience", "priority", "lastModified"];
const ICON: &[&str] = &["src", "mimeType", "sizes", "theme"];

/// `result` as the reference implementation's SDK models it, as JSON.
pub(crate) fn modelled(result: &CallToolResult) -> Metadata {
    let sent = match serde_json::to_value(result) {
        Ok(Value::Object(sent)) => sent,
        // rmcp's model always writes an object.
        Ok(_) | Err(_) => Map::new(),
    };
    let content = match sent.get("content") {
        Some(Value::Array(parts)) => parts.iter().map(part).collect(),
        _ => Vec::new(),
    };
    Map::from_iter([
        ("_meta".to_owned(), member(&sent, "_meta")),
        ("content".to_owned(), Value::Array(content)),
        (
            "structuredContent".to_owned(),
            member(&sent, "structuredContent"),
        ),
        (
            "isError".to_owned(),
            Value::Bool(result.is_error.unwrap_or(false)),
        ),
        (
            "resultType".to_owned(),
            sent.get("resultType")
                .cloned()
                .unwrap_or_else(|| Value::String("complete".to_owned())),
        ),
    ])
}

/// A part of `content` with the members its kind has.
fn part(sent: &Value) -> Value {
    let Some(sent) = sent.as_object() else {
        return sent.clone();
    };
    let kind = sent.get("type").and_then(Value::as_str).unwrap_or_default();
    let Some((_, members)) = PARTS.iter().find(|(name, _)| *name == kind) else {
        return Value::Object(sent.clone());
    };
    let mut modelled = with_members(sent, members);
    if let Some(Value::Object(annotations)) = sent.get("annotations") {
        modelled.insert("annotations".to_owned(), annotated(annotations));
    }
    if let Some(Value::Object(resource)) = sent.get("resource") {
        let members = if resource.contains_key("blob") {
            BLOB_CONTENTS
        } else {
            TEXT_CONTENTS
        };
        modelled.insert(
            "resource".to_owned(),
            Value::Object(with_members(resource, members)),
        );
    }
    if let Some(Value::Array(icons)) = sent.get("icons") {
        let icons = icons
            .iter()
            .map(|icon| {
                icon.as_object().map_or_else(
                    || icon.clone(),
                    |icon| Value::Object(with_members(icon, ICON)),
                )
            })
            .collect();
        modelled.insert("icons".to_owned(), Value::Array(icons));
    }
    Value::Object(modelled)
}

/// A part's annotations with the members the model has; the priority rmcp
/// reads as a 32-bit float written back as that float's shortest decimal:
/// the decimal the server sent when it has 7 significant digits at most,
/// else rounded there. A call is read through rmcp's model of a result,
/// which keeps no other copy of the priority.
fn annotated(annotations: &Map<String, Value>) -> Value {
    let mut modelled = with_members(annotations, ANNOTATIONS);
    if let Some(priority) = annotations.get("priority").and_then(Value::as_f64) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "rmcp holds the priority as an f32: this is the value it read"
        )]
        let shortest = (priority as f32).to_string();
        if let Some(number) = shortest
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
        {
            modelled.insert("priority".to_owned(), Value::Number(number));
        }
    }
    Value::Object(modelled)
}

/// `sent` with exactly `members`, in their order, a member it lacks `null`.
fn with_members(sent: &Map<String, Value>, members: &[&str]) -> Map<String, Value> {
    members
        .iter()
        .map(|name| ((*name).to_owned(), member(sent, name)))
        .collect()
}

/// The member `name` of `sent`, `null` when it is not there.
fn member(sent: &Map<String, Value>, name: &str) -> Value {
    sent.get(name).cloned().unwrap_or(Value::Null)
}
