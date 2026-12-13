//! Text joined ahead of a turn and speaker labels in a transcript (RFC §6.4).
use crate::{AiContentPart, AiMessage, AiMessageContent, AiTextPart};
use serde_json::Value;

/// `message` with `text` joined before its own content: a text content
/// stays text, a blank line between, a list gains a text part (Python's
/// `joined(..., before=True)`).
pub(crate) fn joined_before(message: &mut AiMessage, text: String) {
    message
        .metadata
        .insert("leading_text".into(), text.clone().into());
    message.content =
        match std::mem::replace(&mut message.content, AiMessageContent::Text(String::new())) {
            AiMessageContent::Text(own) if own.is_empty() => AiMessageContent::Text(text),
            AiMessageContent::Text(own) if text.is_empty() => AiMessageContent::Text(own),
            AiMessageContent::Text(own) => AiMessageContent::Text(format!("{text}\n\n{own}")),
            AiMessageContent::Parts(parts) => AiMessageContent::Parts(
                std::iter::once(AiContentPart::Text(AiTextPart::new(text)))
                    .chain(parts)
                    .collect(),
            ),
        };
}

pub(crate) fn leading_text<'a>(message: &'a AiMessage, text: &'a str) -> (&'a str, &'a str) {
    let lead = message
        .metadata
        .get("leading_text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim_matches(space);
    if !lead.is_empty()
        && let Some(own) = text.trim_start_matches(space).strip_prefix(lead)
    {
        return (lead, own.trim_matches(space));
    }
    ("", text)
}

/// Only the speaker from the message metadata can open its first line.
/// A name inside a quoted line remains part of what that speaker said.
pub(crate) fn without_labels(text: &str, speaker: &str) -> Option<String> {
    let prefix = format!("{speaker}: ");
    let bare = format!("{speaker}:");
    let lines = lines(text);
    let first = lines
        .iter()
        .find(|line| !line.trim_matches(space).is_empty())
        .copied()
        .unwrap_or_default();
    if !first.starts_with(&prefix) && first.trim_matches(space) != bare {
        return None;
    }
    Some(
        lines
            .into_iter()
            .filter(|line| line.trim_matches(space) != bare)
            .map(|line| read_line(line, &prefix))
            .collect::<String>(),
    )
}

fn read_line(line: &str, prefix: &str) -> String {
    let Some(body) = line.strip_prefix(prefix) else {
        return line.to_owned();
    };
    let content = body.trim_end_matches(['\r', '\n']);
    let read = serde_json::from_str::<String>(content)
        .or_else(|_| serde_json::from_str::<String>(&format!("{content}\"")));
    format!(
        "{}{}",
        read.as_deref().unwrap_or(content),
        body.get(content.len()..).unwrap_or_default()
    )
}

fn lines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((at, character)) = chars.next() {
        if matches!(
            character,
            '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'
                ..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
        ) {
            let mut end = at + character.len_utf8();
            if character == '\r' && chars.peek().is_some_and(|(_, next)| *next == '\n') {
                chars.next();
                end += 1;
            }
            if let Some(line) = text.get(start..end) {
                lines.push(line);
            }
            start = end;
        }
    }
    if start < text.len()
        && let Some(line) = text.get(start..)
    {
        lines.push(line);
    }
    lines
}

pub(crate) fn space(character: char) -> bool {
    character.is_whitespace() || matches!(character, '\u{1c}'..='\u{1f}')
}
