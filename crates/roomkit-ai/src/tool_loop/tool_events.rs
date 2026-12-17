//! A round's tool calls as the room's subscribers read them (RFC §6.4,
//! §8.4): `TOOL_CALL_START` with each call once the round announced them,
//! `TOOL_CALL_END` with each result and status once the reader took their
//! end rows, and, for a round cut before, each call's own end for the end
//! rows the reader asked past and an aborted end for the others, so that a
//! cut leaves no start without its end. Python's `_publish_tool_event`,
//! `_started_calls`, `_ended_calls` and `_aborted_results`.
//!
//! A room's realtime channel has no visibility gate: a turn whose trigger
//! scopes its answers publishes nothing, and the kit publishes only while
//! the agent's binding lets its answers reach the room.

use roomkit::model::{ChannelId, Metadata, RoomId, ToolCall};
use roomkit::realtime::{EphemeralEvent, EphemeralEventType};
use roomkit::turns::ChannelTurnHooks;
use serde_json::{Map, Value, json};

/// The characters of a result a `TOOL_CALL_END` previews: Python's
/// `_RESULT_PREVIEW`.
const RESULT_PREVIEW: usize = 500;

/// What the model reads of a call cut while it ran: Python's
/// `_aborted_results`.
const ABORTED: &str = "{\"error\": \"Tool call aborted\"}";

/// How one call of a round ended, as its `TOOL_CALL_END` reads it.
pub(super) struct Ended {
    pub(super) call: ToolCall,
    /// The result the model reads.
    pub(super) result: String,
    /// Whether the model reads it as a failure.
    pub(super) failed: bool,
}

impl From<&super::ToolEnd> for Ended {
    fn from(end: &super::ToolEnd) -> Self {
        Self {
            call: end.call.clone(),
            result: end.result.as_text(),
            failed: end.outcome != roomkit::model::ToolCallOutcome::Served,
        }
    }
}

impl Ended {
    /// `call` cut while it ran, as Python's `_aborted_results` ends it.
    pub(super) fn aborted(call: ToolCall) -> Self {
        Self {
            call,
            result: ABORTED.to_owned(),
            failed: true,
        }
    }
}

/// Who reads a round's tool calls: the room's subscribers, through the
/// kit that runs the turn.
#[derive(Clone)]
pub(super) struct ToolEvents {
    turn: ChannelTurnHooks,
    room_id: RoomId,
    channel_id: ChannelId,
    round: u32,
    /// Whether each call's arguments and result's preview go out
    /// (`publish_tool_call_text`, RFC §8.4).
    text: bool,
}

impl ToolEvents {
    /// `TOOL_CALL_DELTA`: call identities and cumulative sizes only; an
    /// empty list closes the attempt (RFC §6.4).
    pub(super) fn composing(&self, calls: Vec<Value>) {
        self.publish(EphemeralEventType::ToolCallDelta, calls, None);
    }

    /// Round `round`'s publisher, none outside a kit or for a turn whose
    /// trigger scopes its answers (`answers_room` false, RFC §8.4); `text`
    /// whether its events carry each call's arguments and result.
    pub(super) fn new(
        turn: Option<&ChannelTurnHooks>,
        (room_id, channel_id): (&RoomId, &ChannelId),
        round: u32,
        (answers_room, text): (bool, bool),
    ) -> Option<Self> {
        let turn = turn.filter(|_| answers_room)?;
        Some(Self {
            turn: turn.clone(),
            room_id: room_id.clone(),
            channel_id: channel_id.clone(),
            round,
            text,
        })
    }

    /// `TOOL_CALL_START`: each of `calls` with its id, its tool, its
    /// arguments for a channel that publishes its calls' text, and its
    /// intent when it has one.
    pub(super) fn started<'a>(&self, calls: impl IntoIterator<Item = &'a ToolCall>) {
        let calls = calls
            .into_iter()
            .map(|call| {
                let mut started = Map::new();
                started.insert("id".to_owned(), json!(call.id));
                started.insert("name".to_owned(), json!(call.name));
                if self.text {
                    started.insert(
                        "arguments".to_owned(),
                        Value::Object(call.arguments.clone()),
                    );
                }
                with_intent(Value::Object(started), call)
            })
            .collect();
        self.publish(EphemeralEventType::ToolCallStart, calls, None);
    }

    /// `TOOL_CALL_END`: each of `ends` with its status, its result's first
    /// [`RESULT_PREVIEW`] characters for a channel that publishes its calls'
    /// text, and its intent when its call has one; `duration_ms` the
    /// round's, once its calls ran.
    pub(super) fn ended(&self, ends: &[Ended], duration_ms: Option<u64>) {
        let calls = ends
            .iter()
            .map(|end| {
                let status = if end.failed { "failed" } else { "completed" };
                let mut ended = Map::new();
                ended.insert("id".to_owned(), json!(end.call.id));
                ended.insert("name".to_owned(), json!(end.call.name));
                if self.text {
                    let preview: String = end.result.chars().take(RESULT_PREVIEW).collect();
                    ended.insert("result".to_owned(), Value::from(preview));
                }
                ended.insert("status".to_owned(), Value::from(status));
                with_intent(Value::Object(ended), &end.call)
            })
            .collect();
        self.publish(EphemeralEventType::ToolCallEnd, calls, duration_ms);
    }

    /// Queues `event_type` with `calls`, the round and the channel.
    fn publish(&self, event_type: EphemeralEventType, calls: Vec<Value>, duration_ms: Option<u64>) {
        let mut data = Metadata::new();
        data.insert("tool_calls".to_owned(), Value::Array(calls));
        data.insert("round".to_owned(), Value::from(self.round));
        data.insert(
            "channel_id".to_owned(),
            Value::from(self.channel_id.to_string()),
        );
        if let Some(duration_ms) = duration_ms {
            data.insert("duration_ms".to_owned(), Value::from(duration_ms));
        }
        let event = EphemeralEvent {
            channel_id: Some(self.channel_id.clone()),
            data,
            ..EphemeralEvent::new(
                self.room_id.clone(),
                event_type,
                self.channel_id.to_string(),
            )
        };
        self.turn.publish_ephemeral(event);
    }
}

/// A round's calls from their start to their end rows handed to the
/// reader: `TOOL_CALL_START` once they are announced, `TOOL_CALL_END` once
/// the reader took every end, after the stored rows. Dropped before, the
/// round cut, it publishes each call's end: its own for the end rows the
/// reader asked past, aborted for the others. A call whose tool answered
/// after the cut is stored cancelled, as published; one whose tool answered
/// before the cut, or before the reader stopped, and whose end row the
/// reader had not asked past, is stored with its own outcome yet published
/// aborted (RMK-1586).
pub(super) struct Running {
    events: Option<ToolEvents>,
    calls: Vec<ToolCall>,
    /// How each call ended and the round's duration, once they ended.
    ended: Option<(Vec<Ended>, u64)>,
    /// How many of the ends the reader took.
    taken: usize,
    /// Outcomes already observed while the provider was streaming. A later
    /// failure or reader drop must never relabel those reads as aborted.
    early: std::collections::BTreeMap<usize, Ended>,
}

impl Running {
    /// Publishes `calls`' start for `events`' subscribers, none without.
    pub(super) fn start<'a>(
        events: Option<ToolEvents>,
        calls: impl IntoIterator<Item = &'a ToolCall> + Clone,
    ) -> Self {
        let calls = match &events {
            Some(events) => {
                events.started(calls.clone());
                calls.into_iter().cloned().collect()
            }
            None => Vec::new(),
        };
        Self {
            events,
            calls,
            ended: None,
            taken: 0,
            early: std::collections::BTreeMap::new(),
        }
    }

    /// Add newly announced calls to the same round, closing all of them together.
    pub(super) fn extend<'a>(&mut self, calls: impl IntoIterator<Item = &'a ToolCall> + Clone) {
        if let Some(events) = &self.events {
            events.started(calls.clone());
            self.calls.extend(calls.into_iter().cloned());
        }
    }

    pub(super) fn len(&self) -> usize {
        self.calls.len()
    }

    pub(super) fn finished_early(&mut self, index: usize, end: &super::ToolEnd) {
        if self.published() {
            self.early.insert(index, Ended::from(end));
        }
    }

    /// Whether anyone reads the round's calls.
    pub(super) fn published(&self) -> bool {
        self.events.is_some()
    }

    /// The calls ended as `ends` say, the round having taken `duration_ms`.
    pub(super) fn calls_ended(&mut self, ends: Vec<Ended>, duration_ms: u64) {
        self.ended = Some((ends, duration_ms));
    }

    /// The reader took the next end.
    pub(super) fn took_end(&mut self) {
        self.taken += 1;
    }

    /// The reader took every end: their `TOOL_CALL_END`, with the round's
    /// duration.
    pub(super) fn handed(mut self) {
        if let (Some(events), Some((ends, duration_ms))) = (self.events.take(), &self.ended) {
            events.ended(ends, Some(*duration_ms));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let Some(events) = self.events.take() else {
            return;
        };
        let calls = std::mem::take(&mut self.calls);
        let mut taken = self
            .ended
            .take()
            .into_iter()
            .flat_map(|(ends, _)| ends)
            .take(self.taken);
        let ends: Vec<Ended> = calls
            .into_iter()
            .enumerate()
            .map(|(index, call)| {
                taken
                    .next()
                    .or_else(|| self.early.remove(&index))
                    .unwrap_or_else(|| Ended::aborted(call))
            })
            .collect();
        events.ended(&ends, None);
    }
}

/// `fields` with the call's intent, only when it has one: Python's
/// `with_intent_field`.
fn with_intent(mut fields: Value, call: &ToolCall) -> Value {
    if let (Some(intent), Value::Object(object)) = (&call.intent, &mut fields) {
        object.insert("intent".to_owned(), Value::from(intent.clone()));
    }
    fields
}
