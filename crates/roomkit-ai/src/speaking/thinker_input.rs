//! A thinker's bounded transcript, keeping the context's attribution.

use roomkit_core::rules::{
    reads_as,
    transcript::{TURN_IMAGES_HEADER, quoted},
};
use serde_json::Value;

use super::Thought;
use crate::user_text::{leading_text, space, without_labels};
use crate::{AiContentPart, AiMessage, AiMessageContent, AiRole, split_turn_notes};

pub(super) fn thinker_input(previous: &Thought, messages: &[AiMessage]) -> String {
    let wanted = previous
        .want_to_say
        .iter()
        .map(|text| json_line(text))
        .collect::<Vec<_>>()
        .join(", ");
    let state = format!(
        "{{\"thinking\": {}, \"want_to_say\": [{wanted}], \"urgent\": {}}}",
        json_line(&previous.text),
        previous.urgent
    );
    let mut lines = vec![
        format!("Your previous thought: {state}"),
        "The conversation, up to what was just said:".to_owned(),
    ];
    lines.extend(
        messages
            .iter()
            .map(transcript_line)
            .filter(|line| !line.is_empty()),
    );
    lines.push("Your thought, now:".to_owned());
    lines.join("\n")
}

fn json_line(text: &str) -> String {
    Value::String(text.into())
        .to_string()
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .replace('\u{85}', "\\u0085")
}

fn transcript_line(message: &AiMessage) -> String {
    if message.role == AiRole::Tool {
        return String::new();
    }
    let text = match &message.content {
        AiMessageContent::Text(text) => split_turn_notes(text).0.to_owned(),
        AiMessageContent::Parts(parts) => parts.iter()
            .take_while(|part| !matches!(part, AiContentPart::Text(text) if text.text == TURN_IMAGES_HEADER))
            .map(|part| match part {
                AiContentPart::Text(text) => split_turn_notes(&text.text).0,
                AiContentPart::Image(_) | AiContentPart::Thinking(_) | AiContentPart::ToolCall(_) | AiContentPart::ToolResult(_) => "",
            }).collect::<Vec<_>>().join("\n"),
    };
    let text = text.trim_matches(space);
    if text.is_empty() {
        return String::new();
    }
    if message.role == AiRole::Assistant {
        return format!("You: {}", quoted(text, 2000));
    }
    let speaker = message.metadata.get("speaker");
    if speaker.is_none_or(Value::is_null) {
        return said_by(text, None);
    }
    let (lead, own) = leading_text(message, text);
    [
        (!lead.is_empty()).then(|| quoted(lead, 2000)),
        (!own.is_empty()).then(|| said_by(own, speaker.and_then(Value::as_str))),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n")
}

fn said_by(text: &str, speaker: Option<&str>) -> String {
    let Some(speaker) = speaker else {
        return quoted(text, 2000);
    };
    let Some(own) = without_labels(text, speaker) else {
        return quoted(text, 2000);
    };
    let label = if reads_as(speaker, "you") {
        format!("{speaker} (a participant)")
    } else {
        speaker.to_owned()
    };
    format!("{label}: {}", quoted(&own, 2000))
}
