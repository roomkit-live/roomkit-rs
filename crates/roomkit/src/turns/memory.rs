//! One turn as the in-memory backend carries it (RFC §10.6.1, §10.6.5): its
//! two pipes, the owner's execution contexts its work runs in, and its
//! request, the events as they are and the rest serialized.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use roomkit_core::model::{
    ChannelBinding, ChannelId, Metadata, Participant, Room, RoomContext, RoomEvent, RoomId,
};
use serde::Serialize;

use super::context::TurnContext;
use super::lock;
use super::observe::{Carried, Observers};
use super::pipe::{MAX_MESSAGE_BYTES, Pipe};
use super::timeouts::TurnTimeouts;
use super::wire::{Control, Frame, OwnerTool, PreviousTurn, TurnRequest};
use crate::discussion_turn::{discussion_notes, discussion_turn};

/// One turn in memory: what its two sides share.
#[derive(Debug)]
pub(crate) struct MemoryTurn {
    pub(crate) turn_id: Arc<str>,
    pub(super) error_classes: super::ErrorClasses,
    pub(crate) owner: Option<super::room_owner::WorkerOwner>,
    pub(super) application_link: std::sync::OnceLock<super::application::ActiveLink>,
    /// Whether its reader commits the turn as a delegated task's trace (RFC
    /// §23.3 step 5), which its publisher reads at each text it publishes.
    pub(crate) traced: Arc<AtomicBool>,
    /// A fresh process heartbeat confirmed this specific remote turn still runs.
    pub(super) process_beat: AtomicBool,
    /// Executor to owner.
    pub(crate) frames: Pipe<Frame>,
    /// Owner to executor.
    pub(crate) controls: Pipe<Control>,
    /// The bounds both sides keep.
    pub(crate) timeouts: TurnTimeouts,
    /// The owner's execution contexts the turn's work runs in (RFC
    /// §10.6.5), the only thing the in-memory backend carries beside the
    /// messages; let go of once the turn is over.
    pub(super) contexts: Mutex<Contexts>,
}

/// The owner's execution contexts a turn's work runs in.
#[derive(Debug, Default)]
pub(super) struct Contexts {
    /// The context of the owner's call that submitted the turn, which its
    /// `on_event()` runs in.
    pub(super) turn: TurnContext,
    /// The context of the owner's call that first read the turn's stream,
    /// set as its first pull is sent, which the stream advances in.
    pub(super) stream: Option<TurnContext>,
}

impl MemoryTurn {
    /// The turn `turn_id` on `frames` and `controls`, keeping `timeouts`,
    /// its work to run in the context of the current call, the owner's that
    /// submits it.
    pub(super) fn new(
        turn_id: Arc<str>,
        frames: Pipe<Frame>,
        controls: Pipe<Control>,
        timeouts: TurnTimeouts,
    ) -> Self {
        Self::with_context(turn_id, frames, controls, timeouts, TurnContext::current())
    }

    pub(super) fn with_context(
        turn_id: Arc<str>,
        frames: Pipe<Frame>,
        controls: Pipe<Control>,
        timeouts: TurnTimeouts,
        context: TurnContext,
    ) -> Self {
        Self {
            turn_id,
            application_link: std::sync::OnceLock::new(),
            frames,
            controls,
            timeouts,
            traced: Arc::default(),
            owner: None,
            error_classes: super::ErrorClasses::default(),
            process_beat: AtomicBool::new(false),
            contexts: Mutex::new(Contexts {
                turn: context,
                stream: None,
            }),
        }
    }

    pub(super) fn heard_executor(&self) -> bool {
        self.process_beat
            .swap(false, std::sync::atomic::Ordering::AcqRel)
            || self
                .application_link
                .get()
                .is_some_and(super::application::ActiveLink::beat_heard)
    }

    /// The context the turn's `on_event()` runs in.
    pub(crate) fn turn_context(&self) -> TurnContext {
        lock(&self.contexts)
            .turn
            .clone()
            .in_turn(Arc::clone(&self.turn_id))
    }

    /// The context the turn's stream advances in: its first reader's, else
    /// the turn's own.
    pub(crate) fn stream_context(&self) -> TurnContext {
        let contexts = lock(&self.contexts);
        contexts
            .stream
            .clone()
            .unwrap_or_else(|| contexts.turn.clone())
            .in_turn(Arc::clone(&self.turn_id))
    }

    /// Lends the stream the context of the call reading it, unless one
    /// already did.
    pub(crate) fn lend_stream_context(&self) {
        lock(&self.contexts)
            .stream
            .get_or_insert_with(TurnContext::current);
    }

    pub(super) fn first_stream_context(&self, context: TurnContext) {
        lock(&self.contexts).stream.get_or_insert(context);
    }

    /// Stops both directions: their readers learn it, and what is put on
    /// them later is dropped. The owner's contexts are let go of: a turn
    /// over holds nothing of the run that submitted it.
    pub(crate) fn shut(&self) {
        self.frames.shut();
        self.controls.shut();
        *lock(&self.contexts) = Contexts::default();
    }
}

/// A turn's request as the in-memory backend carries it: its events as
/// they are, the rest serialized (RFC §10.6.1).
#[derive(Debug)]
pub(crate) struct CarriedRequest {
    pub(crate) rest: String,
    pub(crate) event: RoomEvent,
    pub(crate) history: Vec<RoomEvent>,
    pub(crate) channel_rows: Vec<RoomEvent>,
}

impl CarriedRequest {
    /// Public in-process submissions cross the same boundary as the native owner.
    /// Event payloads are already typed and do not count towards the message bound.
    pub(super) fn from_public(request: &TurnRequest) -> Result<Self, String> {
        let rest = RestOut {
            turn_id: &request.turn_id,
            room_id: &request.room_id,
            channel_id: &request.channel_id,
            event: None,
            binding: &request.binding,
            context: ContextOut::of(&request.context, None),
            strategy_turn: request.strategy_turn,
            notes: Cow::Borrowed(&request.notes),
            in_place: request.in_place,
            owner_tools: &request.owner_tools,
            room_hooks: &request.room_hooks,
            previous_turn: request.previous_turn.as_ref(),
            trace: request.trace.as_ref(),
            channel_rows: None,
        };
        Ok(Self {
            rest: rest.write()?,
            event: request.event.clone(),
            history: request.context.recent_events.clone(),
            channel_rows: request.channel_rows.clone(),
        })
    }
}

/// A turn's request, as the owner submits it.
pub(super) struct Request<'a> {
    pub(super) strategy_turn: bool,
    pub(super) room_hooks: &'a [String],
    pub(super) turn_id: &'a str,
    pub(super) binding: &'a ChannelBinding,
    pub(super) event: &'a RoomEvent,
    /// The room's context, its recent events given apart.
    pub(super) context: &'a RoomContext,
    pub(super) history: &'a [RoomEvent],
    pub(super) previous: Option<&'a PreviousTurn>,
    /// The tools the owner serves the turn (RFC §10.6.5).
    pub(super) owner_tools: &'a [OwnerTool],
    /// The span the turn runs under, for its executor to continue its trace
    /// (RFC §10.6.9).
    pub(super) trace: Option<&'a BTreeMap<String, String>>,
}

impl Request<'_> {
    /// The request without its events, serialized within its bound.
    ///
    /// # Errors
    ///
    /// What makes it unable to cross.
    pub(super) fn write(&self) -> Result<String, String> {
        self.rest(None).write()
    }

    /// Tells a tap the request whole, its events and the channel's rows
    /// `channel_rows` included.
    pub(super) fn tell(&self, observers: &Observers, channel_rows: &[RoomEvent]) {
        tell_request(observers, &self.rest(Some(channel_rows)));
    }

    /// The request's fields; written whole when given the channel's rows
    /// `whole`, its event and its context's recent events included.
    fn rest<'a>(&'a self, whole: Option<&'a [RoomEvent]>) -> RestOut<'a> {
        RestOut {
            turn_id: self.turn_id,
            room_id: &self.event.room_id,
            channel_id: &self.binding.channel_id,
            event: whole.map(|_| self.event),
            binding: self.binding,
            context: ContextOut::of(self.context, whole.map(|_| self.history)),
            strategy_turn: self.strategy_turn,
            notes: Cow::Owned(discussion_notes(self.event)),
            in_place: discussion_turn(self.event),
            owner_tools: self.owner_tools,
            room_hooks: self.room_hooks,
            previous_turn: self.previous,
            trace: self.trace,
            channel_rows: whole,
        }
    }
}

/// Tells a tap `request`, a request written whole (RFC §1.4): the
/// in-memory backend's, or the one a configured backend is handed.
pub(super) fn tell_request(observers: &Observers, request: &impl Serialize) {
    if observers.tapped()
        && let Ok(raw) = serde_json::to_string(request)
    {
        observers.tell(Carried::Request, &raw);
    }
}

/// A request as it is written: without its events to cross, whole for a
/// tap, its members then in the order of [`TurnRequest`]'s.
#[derive(Serialize)]
struct RestOut<'a> {
    turn_id: &'a str,
    room_id: &'a RoomId,
    channel_id: &'a ChannelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<&'a RoomEvent>,
    binding: &'a ChannelBinding,
    context: ContextOut<'a>,
    strategy_turn: bool,
    notes: Cow<'a, [String]>,
    in_place: bool,
    owner_tools: &'a [OwnerTool],
    room_hooks: &'a [String],
    previous_turn: Option<&'a PreviousTurn>,
    trace: Option<&'a BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel_rows: Option<&'a [RoomEvent]>,
}

impl RestOut<'_> {
    fn write(&self) -> Result<String, String> {
        let written = serde_json::to_string(self).map_err(|error| error.to_string())?;
        if written.len() > MAX_MESSAGE_BYTES {
            return Err(format!(
                "{} bytes, past the bound of {MAX_MESSAGE_BYTES}",
                written.len()
            ));
        }
        Ok(written)
    }
}

/// A room's context, its recent events given apart.
#[derive(Serialize)]
struct ContextOut<'a> {
    room: &'a Room,
    bindings: &'a [ChannelBinding],
    participants: &'a [Participant],
    #[serde(skip_serializing_if = "Option::is_none")]
    recent_events: Option<&'a [RoomEvent]>,
    history_start_index: Option<u64>,
    author_register: Option<&'a Metadata>,
}

impl<'a> ContextOut<'a> {
    fn of(context: &'a RoomContext, history: Option<&'a [RoomEvent]>) -> Self {
        Self {
            room: &context.room,
            bindings: &context.bindings,
            participants: &context.participants,
            recent_events: history,
            history_start_index: context.history_start_index,
            author_register: context.author_register.as_ref(),
        }
    }
}

#[cfg(test)]
mod public_request_tests {
    use super::{CarriedRequest, TurnRequest};
    use serde_json::Value;

    #[test]
    fn only_event_payloads_bypass_the_json_copy_and_handover_remains_local() {
        let row: Value = serde_json::from_str(
            include_str!("../../tests/fixtures/turns/python-case1.jsonl")
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        let mut request: TurnRequest = serde_json::from_value(row["message"].clone()).unwrap();
        request
            .event
            .metadata
            .insert("typed_event_only".into(), true.into());
        request.channel_rows = vec![request.event.clone()];
        request.context.recent_events = vec![request.event.clone()];
        request.notes = vec!["independent from the event payload".to_owned()];
        request.in_place = true;
        request.hand_over();

        let carried = CarriedRequest::from_public(&request).unwrap();
        assert!(!carried.rest.contains("typed_event_only"));
        assert!(carried.rest.contains("independent from the event payload"));
        let decoded = crate::turns::executor::parse(carried).unwrap();
        assert!(!decoded.handed());
        request.refused();
        assert_eq!(request, decoded);
    }
}
