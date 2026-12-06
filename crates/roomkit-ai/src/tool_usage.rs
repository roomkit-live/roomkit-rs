//! The images a room's tool calls returned, kept to ride later turns
//! (RFC §6.4): the image part of Python's `channels/_tool_usage.py`
//! (`ToolUsageMemory`) and of `_turn_notes.with_turn_images`.
//!
//! The two latest live images stay in their originating tool results while
//! those results are in the model's history. A follow-up can use the pixels
//! without moving the cached prefix. Images whose results have left the
//! history accompany the input with a label identifying their tool.
//!
//! Scoped per room on a channel shared by every room it serves, kept in
//! memory: a process that starts again replays none, as Python replays
//! none of the results it reads back from the store.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, PoisonError};

use roomkit::model::{EventContent, EventId, EventType, Metadata, RoomEvent, RoomId};
use roomkit_core::rules::transcript::{
    TURN_IMAGES_HEADER, identifier, media_type, quoted, without_mark_copies,
};
use serde_json::Value;

use crate::author_images::is_vision_type;
use crate::memory::repr::repr;
use crate::provider::{
    AiContentPart, AiImagePart, AiMessage, AiMessageContent, AiRole, AiTextPart, AiToolResultPart,
};
use crate::tools::{ToolResult, ToolResultPart, omitted_image_note};
use crate::turn_notes::split_turn_notes;

/// The latest images a room's results returned that later turns replay:
/// Python's `_IMAGES_REPLAYED`.
const IMAGES_REPLAYED: usize = 2;

/// The rooms a shared channel keeps images for, the oldest dropped first:
/// Python's `_MAX_ROOMS`.
const MAX_ROOMS: usize = 100;

/// The most characters an image replayed may take, every vision
/// provider's: Python's `_REPLAYED_IMAGE_MAX_CHARS`.
const REPLAYED_IMAGE_MAX_CHARS: usize = 2_000_000;

/// The most characters of an argument's value a label quotes: Python's
/// `_ARG_VALUE_CHARS`.
const ARG_VALUE_CHARS: usize = 48;

/// The distinct tools a room re-reveals under Tool Search, each costing its
/// schema on every round: its recent working set. Python's `_REVEAL_MAX_TOOLS`.
const REVEAL_MAX_TOOLS: usize = 12;

/// The images a room's results returned, newest last, each with the call
/// that returned it.
#[derive(Clone, Debug)]
struct KeptImage {
    label: String,
    image: AiImagePart,
    source: Option<(String, String)>,
    position: usize,
}

/// What a channel keeps of a room's tool calls.
#[derive(Debug, Default)]
struct RoomMemory {
    refused_through: Option<u64>,
    images: Vec<KeptImage>,
    /// The distinct tools the room used or found, the latest last, which Tool
    /// Search keeps declared.
    tools: Vec<String>,
    /// Whether its stored rows were read, once per room.
    hydrated: bool,
    /// The room's ordinary declarations, kept stable across turns.
    declaration: Option<HashSet<String>>,
}

impl RoomMemory {
    /// Marks `name` as the room's latest tool, the oldest aged out.
    fn touch(&mut self, name: &str) {
        self.tools.retain(|tool| tool != name);
        self.tools.push(name.to_owned());
        let past = self.tools.len().saturating_sub(REVEAL_MAX_TOOLS);
        self.tools.drain(..past);
    }
}

/// Puts `room`'s `memory` last, the latest, the oldest room dropped past the
/// bound: the one way a record enters the rooms a channel keeps.
fn keep_latest(by_room: &mut VecDeque<(RoomId, RoomMemory)>, room: RoomId, memory: RoomMemory) {
    by_room.push_back((room, memory));
    while by_room.len() > MAX_ROOMS {
        by_room.pop_front();
    }
}

/// What a channel's tool calls left, per room: Python's `ToolUsageMemory`, the
/// images they returned and the tools they used.
#[derive(Debug, Default)]
pub(crate) struct ToolUsageMemory {
    /// The rooms' records, the room recorded in last at the back.
    by_room: Mutex<VecDeque<(RoomId, RoomMemory)>>,
}

impl ToolUsageMemory {
    /// Writes into `room`'s record with `write`, the room then the latest,
    /// the oldest room dropped past the bound.
    fn writing(&self, room: &RoomId, write: impl FnOnce(&mut RoomMemory)) {
        let mut by_room = self.by_room.lock().unwrap_or_else(PoisonError::into_inner);
        let mut memory = by_room
            .iter()
            .position(|(at, _)| at == room)
            .and_then(|at| by_room.remove(at))
            .map(|(_, memory)| memory)
            .unwrap_or_default();
        write(&mut memory);
        keep_latest(&mut by_room, room.clone(), memory);
    }

    pub(crate) fn declaration(&self, room: &RoomId) -> Option<HashSet<String>> {
        self.by_room
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(id, _)| id == room)
            .and_then(|(_, memory)| memory.declaration.clone())
    }

    pub(crate) fn keep_declaration(&self, room: &RoomId, names: HashSet<String>) {
        self.writing(room, |memory| memory.declaration = Some(names));
    }

    /// Records the call of `name` with the model's `arguments` in `room`,
    /// which answered `result`: the tool stays revealed, and the images it
    /// returned that a later turn may replay are kept, the latest two of the
    /// room. Python's `record()`.
    pub(crate) fn record(
        &self,
        room: &RoomId,
        name: &str,
        arguments: &Metadata,
        result: &ToolResult,
        source: Option<(&str, &str)>,
    ) {
        self.writing(room, |memory| {
            memory.touch(name);
            if let ToolResult::Parts(parts) = result {
                let head = call_head(name, arguments);
                for (position, part) in parts.iter().enumerate() {
                    if let ToolResultPart::Image(image) = part
                        && replayable(image)
                    {
                        memory.images.push(KeptImage {
                            label: head.clone(),
                            image: image.clone(),
                            position,
                            source: source.map(|(event, call)| (event.to_owned(), call.to_owned())),
                        });
                    }
                }
                let past = memory.images.len().saturating_sub(IMAGES_REPLAYED);
                memory.images.drain(..past);
            }
        });
    }

    /// Marks `names`, what `find_tools` revealed, as part of `room`'s working
    /// set: it told the model they are invocable for the rest of the session,
    /// and a tool found in a turn is often called in the next, once the person
    /// confirmed. Python's `record_revealed()`.
    pub(crate) fn record_revealed(&self, room: &RoomId, names: &[String]) {
        self.writing(room, |memory| {
            for name in names {
                memory.touch(name);
            }
        });
    }

    /// The distinct tools `room` called or found. Python's `tool_names()`.
    pub(crate) fn tool_names(&self, room: &RoomId) -> Vec<String> {
        let by_room = self.by_room.lock().unwrap_or_else(PoisonError::into_inner);
        by_room
            .iter()
            .find(|(at, _)| at == room)
            .map_or_else(Vec::new, |(_, memory)| memory.tools.clone())
    }

    /// Reads `room`'s tools from its stored rows `used`, oldest first, the
    /// first time this process serves the room: what the rows say outlives
    /// the channel, and never replaces what a live call recorded. Only a tool
    /// read makes a known room the latest: one that keeps talking without
    /// calling ages out. A room new to the channel enters under the rooms'
    /// bound, whatever its rows hold. Python's `needs_hydration()` and `seed()`,
    /// no image replayed.
    pub(crate) fn hydrate<'a>(&self, room: &RoomId, used: impl Iterator<Item = &'a str>) {
        {
            let mut by_room = self.by_room.lock().unwrap_or_else(PoisonError::into_inner);
            match by_room.iter_mut().find(|(at, _)| at == room) {
                Some((_, memory)) if memory.hydrated || !memory.tools.is_empty() => return,
                Some((_, memory)) => memory.hydrated = true,
                None => {
                    let memory = RoomMemory {
                        hydrated: true,
                        ..RoomMemory::default()
                    };
                    keep_latest(&mut by_room, room.clone(), memory);
                }
            }
        }
        let used: Vec<&str> = used.collect();
        if !used.is_empty() {
            self.writing(room, |memory| {
                for name in used {
                    memory.touch(name);
                }
            });
        }
    }

    /// Drops `room`'s record: its next turns replay none of the images its
    /// results returned so far (RFC §10.6.3). Python's `forget()`.
    pub(crate) fn forget(&self, room: &RoomId) {
        let mut by_room = self.by_room.lock().unwrap_or_else(PoisonError::into_inner);
        by_room.retain(|(at, _)| at != room);
    }

    /// Replays none of the images `room`'s results returned so far: a
    /// turn's request carrying them was refused for what it may carry.
    /// Python's `forget_images()`.
    pub(crate) fn forget_images(&self, room: &RoomId, stored_through: Option<u64>) {
        self.writing(room, |memory| {
            memory.images.clear();
            memory.refused_through = memory.refused_through.max(stored_through);
        });
    }

    /// The latest images `room`'s results returned, each after the call
    /// that returned it, its label with each copy of a runtime mark
    /// replaced, under the header framing them as data; none when there
    /// are none. Python's `render_images()` as `_turn_images` reads it.
    pub(crate) fn media(&self, room: &RoomId) -> TurnMedia {
        let by_room = self.by_room.lock().unwrap_or_else(PoisonError::into_inner);
        let memory = by_room
            .iter()
            .find(|(id, _)| id == room)
            .map(|(_, memory)| memory);
        let kept = memory.map(|m| m.images.clone()).unwrap_or_default();
        TurnMedia {
            refused_through: memory.and_then(|m| m.refused_through),
            replayed: labelled(&kept),
            kept,
            ..TurnMedia::default()
        }
    }
}

fn labelled(images: &[KeptImage]) -> Vec<AiContentPart> {
    if images.is_empty() {
        return Vec::new();
    }
    let mut parts = vec![AiContentPart::Text(AiTextPart::new(TURN_IMAGES_HEADER))];
    for kept in images {
        let label = without_mark_copies(&format!("{} returned:", kept.label));
        parts.push(AiContentPart::Text(AiTextPart::new(label)));
        parts.push(AiContentPart::Image(kept.image.clone()));
    }
    parts
}

/// The tools `rows`, a channel's stored tool rows oldest first, kept in its
/// memory, each time it ran: an end that says a tool answered (served, failed,
/// its result withheld) or says nothing. Python's `remembered_calls`.
pub(crate) fn used_tools<'a>(
    rows: impl Iterator<Item = &'a RoomEvent>,
) -> impl Iterator<Item = &'a str> {
    rows.filter(|row| row.r#type == EventType::ToolCallEnd)
        .filter_map(|row| {
            if let EventContent::ToolCall(call) = &row.content {
                Some(call)
            } else {
                None
            }
        })
        .filter(|call| call.kept_in_tool_memory())
        .map(|call| call.tool_name.as_str())
}

/// The call as an image's label names it, `name(key=“value”, n=3)`: the
/// model wrote it, so its name and keys are identifiers and each text is
/// quoted (RFC §6.4). Python's `_format_head`.
fn call_head(name: &str, arguments: &Metadata) -> String {
    let arguments: Vec<String> = arguments
        .iter()
        .map(|(key, value)| format!("{}={}", identifier(key, "arg"), argument(value)))
        .collect();
    format!("{}({})", identifier(name, "tool"), arguments.join(", "))
}

/// An argument's value in a label: a number, a flag or nothing as Python
/// writes it, a text quoted, any other value its Python form quoted.
/// Python's `_arg_value`.
fn argument(value: &Value) -> String {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => repr(value),
        Value::String(text) => quoted(text, ARG_VALUE_CHARS),
        Value::Array(_) | Value::Object(_) => quoted(&repr(value), ARG_VALUE_CHARS),
    }
}

/// Whether a later turn may replay `image`: inline (a `data:` URI, its
/// scheme in any case) of a type and a size every vision provider takes.
/// Python's `_replayable`.
fn replayable(image: &AiImagePart) -> bool {
    let url = &image.url;
    if url.len() > REPLAYED_IMAGE_MAX_CHARS && url.chars().count() > REPLAYED_IMAGE_MAX_CHARS {
        return false;
    }
    let Some(rest) = url
        .get(..5)
        .filter(|scheme| scheme.eq_ignore_ascii_case("data:"))
        .and_then(|_| url.get(5..))
    else {
        return false;
    };
    let header = rest.split(',').next().unwrap_or(rest);
    is_vision_type(&media_type(header))
}

/// Whether `messages` replay the images [`TurnMedia`] places: a request
/// whose refusal forgets them. Python's `carries_turn_images`.
pub(crate) fn carries_turn_images(messages: &[AiMessage], retained: &[AiContentPart]) -> bool {
    messages.iter().any(|message| match &message.content {
        AiMessageContent::Parts(parts) => parts.iter().any(|part| match part {
            AiContentPart::Text(text) => text.text == TURN_IMAGES_HEADER,
            AiContentPart::ToolResult(result) => result.result.images().iter().any(|pixel| {
                retained
                    .iter()
                    .any(|saved| matches!(saved, AiContentPart::Image(image) if image == *pixel))
            }),
            AiContentPart::Image(_) | AiContentPart::ToolCall(_) | AiContentPart::Thinking(_) => {
                false
            }
        }),
        AiMessageContent::Text(_) => false,
    })
}

/// What a turn's requests carry beyond its transcript: the results of
/// parts its calls answered, by their message's place in the turn's
/// conversation, and the images it replays at its input.
#[derive(Clone, Debug, Default)]
pub(crate) struct TurnMedia {
    refused_through: Option<u64>,
    pub(crate) stored_through: Option<u64>,
    pub(crate) source_event: Option<String>,
    kept: Vec<KeptImage>,
    /// Each result of parts the turn's calls answered, by the index of its
    /// message in the conversation the loop extends.
    results: HashMap<usize, ToolResult>,
    /// The images the turn's input replays, their header and labels.
    replayed: Vec<AiContentPart>,
    /// Where the turn's input sits among the messages its first round
    /// shows, and whether it is the conversation's last, a user's: the
    /// images join it, else a user message of their own goes there.
    input: Option<(usize, bool)>,
}

impl TurnMedia {
    /// A turn replaying `replayed` at its input.
    #[cfg(test)]
    pub(crate) fn replaying(replayed: Vec<AiContentPart>) -> Self {
        Self {
            replayed,
            ..Self::default()
        }
    }

    /// Restore eligible live pixels in the tool results the conversation actually retained.
    /// An ID is scoped to its triggering event and can even be reused in a later
    /// round. Match the stored part and consume each live occurrence only once.
    pub(crate) fn restore(
        &mut self,
        rows: &[RoomEvent],
        positions: &[(usize, u64)],
        replay_stored: bool,
    ) {
        if (!replay_stored && self.kept.is_empty()) || positions.is_empty() {
            return;
        }
        let by_index: HashMap<_, _> = rows.iter().map(|row| (row.index, row)).collect();
        let mut sources = HashSet::new();
        let mut repeated = HashSet::new();
        for row in rows {
            if row.r#type == EventType::ToolCallEnd
                && let (Some(event), EventContent::ToolCall(call)) =
                    (&row.responds_to, &row.content)
            {
                let key = (event.as_str(), call.tool_id.as_str());
                if !sources.insert(key) {
                    repeated.insert(key);
                }
            }
        }
        for &(at, index) in positions.iter().rev() {
            if !replay_stored && self.kept.is_empty() {
                break;
            }
            let Some(row) = by_index.get(&index) else {
                continue;
            };
            let EventContent::ToolCall(call) = &row.content else {
                continue;
            };
            let Some(parts) = call.result.as_array() else {
                continue;
            };
            let mut pixels = HashMap::new();
            self.kept.retain(|kept| {
                let Some((event, id)) = &kept.source else {
                    return true;
                };
                if row.responds_to.as_ref().map(EventId::as_str) != Some(event.as_str())
                    || *id != call.tool_id
                    || pixels.contains_key(&kept.position)
                {
                    return true;
                }
                let Some(raw) = parts.get(kept.position) else {
                    return true;
                };
                let inline = raw["type"] == "image" && raw["url"].as_str() == Some(&kept.image.url);
                let omitted = raw["text"].as_str().is_some_and(|text| {
                    !repeated.contains(&(event.as_str(), id.as_str()))
                        && text == omitted_image_note(&kept.image)
                });
                if !inline && !omitted {
                    return true;
                }
                pixels.insert(kept.position, kept.image.clone());
                false
            });
            // The exact journal row already belongs to this transcript position. Its
            // persisted pixels remain available even after the live two-image buffer
            // rotates or the process restarts. Never resolve external URLs or notes.
            if replay_stored
                && self.refused_through.is_none_or(|cutoff| index > cutoff)
                && parts.iter().any(|raw| raw["type"] == "image")
                && let Some(stored) = crate::tools::as_parts(&call.result)
            {
                for (position, part) in stored.into_iter().enumerate() {
                    if let ToolResultPart::Image(image) = part
                        && replayable(&image)
                    {
                        pixels.insert(position, image);
                        self.stored_through = self.stored_through.max(Some(index));
                    }
                }
            }
            if !pixels.is_empty() {
                let parts = parts
                    .iter()
                    .enumerate()
                    .map(|(position, raw)| {
                        pixels.remove(&position).map_or_else(
                            || {
                                ToolResultPart::Text(AiTextPart::new(
                                    raw["text"].as_str().unwrap_or("[non-text part]"),
                                ))
                            },
                            ToolResultPart::Image,
                        )
                    })
                    .collect();
                self.results.insert(at, ToolResult::Parts(parts));
            }
        }
        self.replayed = labelled(&self.kept);
    }

    /// Places the replayed images at the turn's input, `shown` the
    /// messages its first round shows: the last, a user's, else after
    /// them.
    pub(crate) fn place(&mut self, shown: &[AiMessage]) {
        let joins = shown.last().is_some_and(|last| last.role == AiRole::User);
        let at = if joins { shown.len() - 1 } else { shown.len() };
        self.input = (!self.replayed.is_empty()).then_some((at, joins));
    }

    /// The images the turn's input replays.
    pub(crate) fn replayed(&self) -> &[AiContentPart] {
        &self.replayed
    }

    /// Keeps each of a round's `results` that is parts, the round's results
    /// being the messages after its calls' message at `at`: the next rounds
    /// hand them to the model as such.
    pub(crate) fn keep_results(&mut self, at: usize, results: &[AiToolResultPart]) {
        for (offset, result) in results.iter().enumerate() {
            if let ToolResult::Parts(_) = result.result {
                self.results.insert(at + 1 + offset, result.result.clone());
            }
        }
    }

    /// The results of parts the turn's calls answered, by message index.
    pub(crate) fn results(&self) -> &HashMap<usize, ToolResult> {
        &self.results
    }

    /// `asked`, a round's messages, which end on the `shown` messages of
    /// the conversation (a memory's only before them, its text joined to
    /// the first), with the replayed images at the turn's input: after its
    /// words and notes, the input's text and its notes then apart, or as a
    /// user message of their own when the conversation did not end on one
    /// (Python's `with_turn_images`, after the memory's messages joined).
    pub(crate) fn with_turn_images(
        &self,
        mut asked: Vec<AiMessage>,
        shown: usize,
    ) -> Vec<AiMessage> {
        let Some((at, joins)) = self.input else {
            return asked;
        };
        let Some(at) = (asked.len() + at).checked_sub(shown) else {
            return asked;
        };
        if joins {
            if let Some(input) = asked.get_mut(at) {
                let mut parts = own_parts(&input.content);
                parts.extend(self.replayed.iter().cloned());
                input.content = AiMessageContent::Parts(parts);
            }
        } else if at <= asked.len() {
            asked.insert(at, AiMessage::new(AiRole::User, self.replayed.clone()));
        }
        asked
    }
}

/// The input's own parts, before the images it replays: a text as its
/// words and its notes, each a part when not empty; parts as they are.
fn own_parts(content: &AiMessageContent) -> Vec<AiContentPart> {
    match content {
        AiMessageContent::Parts(parts) => parts.clone(),
        AiMessageContent::Text(text) => {
            let (words, notes) = split_turn_notes(text);
            [words, notes]
                .into_iter()
                .filter(|part| !part.is_empty())
                .map(|part| AiContentPart::Text(AiTextPart::new(part)))
                .collect()
        }
    }
}

#[cfg(test)]
mod tests;
