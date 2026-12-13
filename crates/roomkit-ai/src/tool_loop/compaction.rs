//! A turn's context compacted once when its provider refuses it as too
//! long for the model, for the call's replay (RFC §6.4 "A turn
//! compacted"): Python's `_compact_context` and `channels/_compaction.py`;
//! `resilience` replays the call.
//!
//! The turn's input stays whole. When it falls in the older half of the
//! messages, the history before it is summarized and the long results of
//! the rounds between the input and the half are stored for re-reading, as
//! a large result is (RFC §21.5), a preview in their place; otherwise the
//! older half is summarized, never parting a call from its result. The
//! summary joins the user message after it.

use roomkit_core::rules::transcript::{
    COMPACTION_HEADER, FENCED_TAGS, Message, mark_instruction, named_blocks, quoted,
};

use super::Loop;
use super::generation::Failed;
use crate::provider::{
    AiContentPart, AiContext, AiMessage, AiMessageContent, AiRole, AiToolResultPart, ProviderError,
};
use crate::tool_eviction::{
    REREAD_TOOL, ToolEviction, char_len, is_placeholder, kept_whole, texts_of,
};
use crate::tools::ToolResult;
use crate::user_text::{joined_before, leading_text, without_labels};

/// How much of each summarized message the summary quotes.
const SUMMARY_MESSAGE_CHARS: usize = 500;
/// How much of each text part of a summarized message the summary takes.
const SUMMARY_PART_CHARS: usize = 200;
/// A context this short has nothing to compact.
const MIN_COMPACTED: usize = 5;
/// A result of an older round longer than this, in characters, is stored
/// at compaction, with a preview this long: its placeholder costs less
/// than what it replaces.
const STORED_OVER_CHARS: usize = 2000;
const STORED_PREVIEW_CHARS: usize = 1000;

impl Loop {
    /// Retain a discussion's answered message before generation hooks, mapped
    /// through grouped tool results and any memory summary joined ahead of it.
    pub(crate) fn keep_answered_input(&mut self, messages: &[Message], input: Option<usize>) {
        let Some(before) = input.and_then(|at| messages.get(..at)) else {
            return;
        };
        let shown = self.shown(messages);
        let asked = crate::memory::after_memory(&self.remembered, shown.clone());
        self.adopted.answered_input = Some(asked.len() - shown.len() + self.shown(before).len());
    }

    /// Keeps where the turn's input is among `first`, the messages its first
    /// round is asked on: the last one when it is a user's, what a
    /// compaction keeps whole (Python's `turn_input`, set once the hooks
    /// left the context).
    pub(super) fn find_turn_input(&mut self, first: &[AiMessage]) {
        self.adopted.turn_input = first
            .last()
            .filter(|last| last.role == AiRole::User)
            .map(|_| first.len() - 1);
    }

    /// Compacts `context`, which the provider refused as too long for the
    /// model, for its one replay, `messages` the round's conversation; the
    /// turn's later rounds build on the compacted context.
    ///
    /// # Errors
    ///
    /// A compaction that cannot make room fails the call with its own
    /// error, before anything streamed.
    pub(super) fn compact(
        &mut self,
        context: &mut AiContext,
        messages: &[Message],
        error: &ProviderError,
    ) -> Result<(), Failed> {
        tracing::warn!(target: "roomkit::ai", %error, "context overflow: compacting and replaying");
        let room = self.context.room_id.as_str();
        let input = self.adopted.answered_input.or(self.adopted.turn_input);
        let (compacted, turn_input) = match self.adopted.protected_prefix {
            Some(prefix) => compact_protected(&context.messages, prefix, &self.eviction, room)
                .map(|messages| (messages, input)),
            None => compacted(&context.messages, input, &self.eviction, room),
        }
        .map_err(Failed::before_streaming)?;
        // Counted as the provider reads them: a round's results are one message.
        let shown = self.shown(messages).len();
        self.adopted.messages = Some((compacted.clone(), shown));
        if self.adopted.answered_input.is_some() {
            self.adopted.answered_input = turn_input;
        } else {
            self.adopted.turn_input = turn_input;
        }
        self.show_lost_references(&context.messages, &compacted, &mut context.tools);
        context.messages = compacted;
        Ok(())
    }
}

/// An unidentifiable input permits no summary of the hook's context. Only
/// new results in the older half can free room; call/result pairs stay whole.
fn compact_protected(
    messages: &[AiMessage],
    prefix: usize,
    eviction: &ToolEviction,
    room: &str,
) -> Result<Vec<AiMessage>, ProviderError> {
    if messages.len() < MIN_COMPACTED {
        return Err(ProviderError::from(
            "Context too large but cannot compact further (<=4 messages)",
        ));
    }
    let end = prefix.max(past_results(messages, messages.len() / 2));
    let (protected, after) = messages.split_at(prefix.min(messages.len()));
    let (rounds, rest) = after.split_at((end - prefix).min(after.len()));
    let (stored, changed) = with_results_stored(rounds, eviction, room);
    if !changed {
        return Err(ProviderError::from(
            "Context too large but nothing left to compact before the turn's input",
        ));
    }
    Ok(protected
        .iter()
        .cloned()
        .chain(stored)
        .chain(rest.iter().cloned())
        .collect())
}

/// `messages` compacted to make room, the turn's input, at `turn_input`,
/// kept whole, and where the input now is (Python's `_compact_context`):
/// the long results it shortens are stored in `room` of `eviction`.
///
/// # Errors
///
/// A context of four messages or fewer, or one with nothing before its
/// input to summarize and no result to store, cannot be compacted: an
/// error not retried, of no status.
fn compacted(
    messages: &[AiMessage],
    turn_input: Option<usize>,
    eviction: &ToolEviction,
    room: &str,
) -> Result<(Vec<AiMessage>, Option<usize>), ProviderError> {
    if messages.len() < MIN_COMPACTED {
        return Err(ProviderError::from(
            "Context too large but cannot compact further (<=4 messages)",
        ));
    }
    let (summarized, shortened) = compaction_cut(messages, turn_input);
    let (before, after) = messages.split_at(summarized);
    let (rounds, rest) = after.split_at(shortened - summarized);
    let (mut kept, stored) = with_results_stored(rounds, eviction, room);
    // A result stored frees room even with nothing before the input.
    if before.is_empty() && !stored {
        return Err(ProviderError::from(
            "Context too large but nothing left to compact before the turn's input",
        ));
    }
    kept.extend_from_slice(rest);
    let summary = summary_text(before);
    // A summary before an assistant's message is a user message of its own.
    let apart = summary.is_some() && kept.first().is_none_or(|first| first.role != AiRole::User);
    let turn_input = turn_input.map(|at| at - summarized + usize::from(apart));
    Ok((with_leading_text(summary, kept), turn_input))
}

/// Where the summarized messages end, and where the shortened ones end
/// (Python's `compaction_cut`): the first half is summarized, never
/// parting a call from its result. When the turn's input, at
/// `turn_input`, falls in that half, what precedes it is summarized
/// instead, and the rounds after it, up to the half, shortened.
fn compaction_cut(messages: &[AiMessage], turn_input: Option<usize>) -> (usize, usize) {
    let half = past_results(messages, messages.len() / 2);
    match turn_input {
        Some(at) if at < half => (at, half),
        _ => (half, half),
    }
}

/// `index`, moved past the tool results there, which belong to the call
/// before.
fn past_results(messages: &[AiMessage], mut index: usize) -> usize {
    while messages
        .get(index)
        .is_some_and(|message| message.role == AiRole::Tool)
    {
        index += 1;
    }
    index
}

/// `messages` with each long tool result stored in `room` for re-reading, a
/// preview in its place, and whether one was (Python's
/// `with_results_stored`): a message none of whose results changes is kept
/// as it is.
pub(super) fn with_results_stored(
    messages: &[AiMessage],
    eviction: &ToolEviction,
    room: &str,
) -> (Vec<AiMessage>, bool) {
    let mut stored = false;
    let messages = messages
        .iter()
        .map(|message| {
            with_stored_results(message, eviction, room).map_or_else(
                || message.clone(),
                |shortened| {
                    stored = true;
                    shortened
                },
            )
        })
        .collect();
    (messages, stored)
}

/// `message` with its long results stored, or `None` when none is.
fn with_stored_results(
    message: &AiMessage,
    eviction: &ToolEviction,
    room: &str,
) -> Option<AiMessage> {
    let AiMessageContent::Parts(parts) = &message.content else {
        return None;
    };
    if message.role != AiRole::Tool {
        return None;
    }
    let mut changed = false;
    let parts = parts
        .iter()
        .map(|part| {
            let AiContentPart::ToolResult(answer) = part else {
                return part.clone();
            };
            stored_result(answer, eviction, room).map_or_else(
                || part.clone(),
                |result| {
                    changed = true;
                    AiContentPart::ToolResult(AiToolResultPart {
                        result,
                        ..answer.clone()
                    })
                },
            )
        })
        .collect();
    changed.then(|| AiMessage {
        content: AiMessageContent::Parts(parts),
        ..message.clone()
    })
}

/// What stands for `answer`'s result once stored, when it is a long one a
/// model may page through; `None` to keep it as it is (Python's `_stored`).
///
/// A skill's instructions are read whole, a page of `read_stored_result`
/// already comes from the store, and a placeholder is never stored again.
/// A JSON result, which the loop never hands a provider, is kept.
fn stored_result(
    answer: &AiToolResultPart,
    eviction: &ToolEviction,
    room: &str,
) -> Option<ToolResult> {
    if kept_whole(&answer.name) || answer.name == REREAD_TOOL {
        return None;
    }
    let call_id = answer.tool_call_id.as_str();
    match &answer.result {
        ToolResult::Text(text) => (char_len(text) > STORED_OVER_CHARS && !is_placeholder(text))
            .then(|| {
                ToolResult::Text(eviction.evict(room, text, call_id, Some(STORED_PREVIEW_CHARS)))
            }),
        ToolResult::Parts(parts) => {
            let texts = texts_of(parts);
            (char_len(&texts.join("\n")) > STORED_OVER_CHARS
                && !texts.iter().any(|text| is_placeholder(text)))
            .then(|| {
                ToolResult::Parts(eviction.evict_parts(
                    room,
                    parts.clone(),
                    call_id,
                    Some(STORED_PREVIEW_CHARS),
                ))
            })
        }
        ToolResult::Json(_) => None,
    }
}

/// The summary of `messages`, one line each after its header, or `None`
/// when there are none (Python's `summary_text`).
fn summary_text(messages: &[AiMessage]) -> Option<String> {
    if messages.is_empty() {
        return None;
    }
    let lines = messages.iter().map(line);
    Some(
        std::iter::once(COMPACTION_HEADER.to_owned())
            .chain(lines)
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

/// One summarized message: who it is from, then what it said (Python's
/// `_line`). The application's instruction a later turn replays is the
/// application's, never a user's: it is quoted under that name, without its
/// mark (RFC §10.1.1).
fn line(message: &AiMessage) -> String {
    let opening = mark_instruction("");
    if message.role == AiRole::User
        && let AiMessageContent::Text(text) = &message.content
        && let Some(said) = text.strip_prefix(&opening)
    {
        let said = named_blocks(said, FENCED_TAGS);
        return format!("[application]: {}", quoted(&said, SUMMARY_MESSAGE_CHARS));
    }
    format!("[{}]: {}", message.role.as_str(), said(message))
}

/// A summary joined ahead of a labelled turn is quoted separately.
/// Only a user message can carry the transcript's speaker (RFC §6.4).
fn said(message: &AiMessage) -> String {
    let speaker = message
        .metadata
        .get("speaker")
        .and_then(|value| value.as_str())
        .filter(|_| message.role == AiRole::User);
    let (lead, body) = match &message.content {
        AiMessageContent::Text(text) => {
            let (lead, own) = speaker.map_or(("", text.as_str()), |_| leading_text(message, text));
            let body =
                match speaker.and_then(|name| without_labels(own, name).map(|text| (name, text))) {
                    Some((name, text)) => format!("{name}: {}", quote_body(&text)),
                    None => quote_body(own),
                };
            (lead, body)
        }
        AiMessageContent::Parts(parts) => {
            let ahead = message
                .metadata
                .get("leading_text")
                .and_then(|value| value.as_str());
            let (lead, parts) = match parts.as_slice() {
                [AiContentPart::Text(first), rest @ ..]
                    if speaker.is_some() && Some(first.text.as_str()) == ahead =>
                {
                    (first.text.as_str(), rest)
                }
                all => ("", all),
            };
            (lead, said_parts(parts, speaker))
        }
    };
    if lead.is_empty() {
        body
    } else {
        format!("{}\n{body}", quote_body(lead))
    }
}

fn quote_body(text: &str) -> String {
    quoted(&named_blocks(text, FENCED_TAGS), SUMMARY_MESSAGE_CHARS)
}

/// Decode each part before naming blocks and cutting it. A bare label
/// before an image supplies the speaker without adding any words.
fn said_parts(parts: &[AiContentPart], speaker: Option<&str>) -> String {
    let mut first = true;
    let mut label = None;
    let mut words = Vec::new();
    for part in parts {
        if let AiContentPart::Text(text) = part {
            if text.text.trim().is_empty() {
                continue;
            }
            if let Some(name) = speaker
                && let Some(own) = without_labels(&text.text, name)
            {
                if first {
                    label = Some(name);
                }
                words.push(part_text(&own));
            } else {
                words.push(part_text(&text.text));
            }
        } else {
            words.push(part_said(part));
        }
        first = false;
    }
    let quote = quote_body(&words.join("\n"));
    match label {
        Some(name) => format!("{name}: {quote}"),
        None => quote,
    }
}

fn part_text(text: &str) -> String {
    named_blocks(text, FENCED_TAGS)
        .chars()
        .take(SUMMARY_PART_CHARS)
        .collect()
}

/// A part's own words as the summary takes them, its blocks named, cut to
/// a part's share; another part by its type (Python's `_part_said`).
fn part_said(part: &AiContentPart) -> String {
    match part {
        AiContentPart::Text(part) => part_text(&part.text),
        AiContentPart::Image(_) => "[image]".to_owned(),
        AiContentPart::ToolCall(_) => "[tool_call]".to_owned(),
        AiContentPart::ToolResult(_) => "[tool_result]".to_owned(),
        AiContentPart::Thinking(_) => "[thinking]".to_owned(),
    }
}

/// `text` ahead of `messages`, joined to the first when it is a user
/// message, so that no two user messages follow each other; a message of
/// its own otherwise (Python's `with_leading_text`).
fn with_leading_text(text: Option<String>, mut messages: Vec<AiMessage>) -> Vec<AiMessage> {
    let Some(text) = text else {
        return messages;
    };
    match messages.first_mut() {
        Some(first) if first.role == AiRole::User => joined_before(first, text),
        _ => messages.insert(0, AiMessage::new(AiRole::User, text)),
    }
    messages
}

#[cfg(test)]
mod tests;
