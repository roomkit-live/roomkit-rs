//! The owner's side of one turn (RFC §10.6.4, §10.6.5, §10.6.8).
//!
//! - [`OwnerTurn`]: what the turn's reader holds: the output, then the
//!   stream, each read pulling the executor a window of items further;
//!   dropped before its output, it cancels the turn, dropped with its
//!   stream unread, it closes it;
//! - the pump, a task of the kit's: it reads every frame as it comes,
//!   applies at once those that change what the owner holds or ask it to
//!   act (a call's arguments, a host verb, a framework event), queues the
//!   output, the items, the error and the end for the reader, beats every
//!   interval, and fails the turn once the executor fell silent too long,
//!   or gives it up once a cancelled turn did not end within its bound;
//! - `verbs`: the verbs a turn's host asks, run on the owner.
//!
//! This module holds what both share; `reader` is the reader's side,
//! `pump` the pump.

mod call_context;
mod input_request;
mod pump;
mod reader;
mod steering;
mod verbs;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use roomkit_core::model::{
    ChannelBinding, ChannelId, ChannelType, Metadata, Room, RoomId, Timestamp, ToolCallContent,
};
use tokio::sync::{mpsc, watch};

use self::pump::Pump;
pub(super) use self::pump::emitted_by_its_turn;
pub(crate) use self::pump::publish_for_room;
pub(crate) use self::reader::{OwnerTurn, RemoteItem};
pub(crate) use self::steering::Steerable;
use self::steering::Steers;
pub(super) use self::verbs::{answer_room_call, last_turn};
use super::error::TurnError;
use super::pipe::PipeReceiver;
use super::wire::{Control, Frame, Item, WireError, WireOutput};
use super::{MemoryTurn, Turns};
use crate::channel::BoxFuture;
use crate::turn::TurnKit;
use crate::turns::context::TurnContext;

/// What the owner knows of a turn it submitted, which its verbs read.
#[derive(Clone, Debug)]
pub(crate) struct Facts {
    cameras: crate::video::Cameras,
    pub(super) client: Option<(Arc<super::client::Services>, Arc<super::TurnRequest>)>,
    pub(crate) room_id: RoomId,
    pub(crate) room: Arc<Room>,
    /// The room as the turn read it, for tools that name its agents.
    pub(crate) room_metadata: Arc<Metadata>,
    pub(crate) channel_id: ChannelId,
    pub(crate) channel_type: ChannelType,
    pub(crate) event_created_at: Timestamp,
    /// The depth of the turn's response (RFC §8.3): what the turn sends is
    /// at least that deep.
    pub(crate) response_depth: u32,
    pub(crate) answer_unscoped: bool,
    /// The room's organization (RFC §17.2).
    pub(crate) organization_id: Option<String>,
}

impl Facts {
    pub(super) fn of(
        kit: &dyn TurnKit,
        binding: &ChannelBinding,
        input: &super::submission::Input,
    ) -> Self {
        let event = &input.event;
        let room = &input.context.room;
        Self {
            cameras: kit.cameras(&input.context),
            client: None,
            room_id: event.room_id.clone(),
            room: Arc::new(room.clone()),
            room_metadata: Arc::new(room.metadata.clone()),
            channel_id: binding.channel_id.clone(),
            channel_type: binding.channel_type.clone(),
            event_created_at: event.created_at,
            answer_unscoped: event
                .response_visibility
                .as_ref()
                .is_none_or(|scope| *scope == roomkit_core::model::Visibility::All),
            response_depth: roomkit_core::rules::chain_depth::response_depth(event),
            organization_id: room.organization_id.clone(),
        }
    }
}

/// What the pump hands the turn's reader, in order.
#[derive(Debug)]
pub(super) enum Main {
    Output(WireOutput, bool),
    /// The turn's record as it stands, sent before the item it was read
    /// with: the record a loop's end that cannot carry it whole ends on.
    Record(Metadata),
    Item(u64, Item),
    Error(WireError),
    End,
    Failed(TurnError),
}

/// What the pump and the reader share.
#[derive(Debug)]
pub(super) struct OwnerState {
    pub(super) turn: Arc<MemoryTurn>,
    pub(super) facts: Facts,
    /// The executor named by this turn's acceptance when it ran on another kit.
    pub(super) remote_executor: Arc<OnceLock<String>>,
    /// The context of the owner's call last waiting on the turn, the call
    /// that submitted it until another waits: a verb the turn asks, or a
    /// call of the owner's tools, runs in a copy of it (RFC §10.6.5).
    pub(super) waiting: Mutex<TurnContext>,
    /// The arguments each call runs with once its gate fixed them, by its
    /// start's frame (`tool_args`).
    pub(super) ran_with: Mutex<HashMap<u64, Metadata>>,
    /// The end of each call told before its end item, by its start's frame
    /// (`tool_ended`).
    pub(super) told_ends: Mutex<HashMap<u64, ToolCallContent>>,
    /// The items the reader granted, in all: an executor that sends more
    /// fails its turn.
    pub(super) granted: AtomicU64,
    /// The original cancellation deadline, never renewed by another caller.
    pub(super) cancel: watch::Sender<Option<tokio::time::Instant>>,
    /// Claims the control before invoking its transport tap, which may
    /// reenter cancellation while another worker is cutting the same turn.
    cancel_claimed: AtomicBool,
    /// Whether the turn is over for the owner.
    pub(super) over: watch::Sender<bool>,
    /// The `steer` messages sent and not answered yet (RFC §10.6.8).
    pub(super) steers: Steers,
    /// Set once a steering `Cancel` cut a turn whose channel has no
    /// steering: the owner waits for its end without the cancel bound, and
    /// its reader reads it to its end as after a close (RFC §10.6.8).
    pub(super) steer_cut: AtomicBool,
    /// Set once the turn is over with cleanup not known to be done: its
    /// executor's end is missing, or an inline completion outlasted the
    /// original cancellation bound. What remains is not known done (RFC
    /// §10.6.8), Python's `end_owed`; a turn the kit's close abandons owes
    /// nothing.
    pub(super) end_owed: OwedEnd,
}

/// Whether a turn is over with its executor or owner cleanup not known to
/// be done (RFC §10.6.8): readable
/// once the turn is gone, holding nothing else of it.
#[derive(Clone, Debug, Default)]
pub(crate) struct OwedEnd(Arc<AtomicBool>);

impl OwedEnd {
    /// Whether the turn's end is owed.
    pub(crate) fn is_owed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// The turn is over without its executor's end.
    pub(super) fn owe(&self) {
        self.0.store(true, Ordering::Release);
    }
}

/// What cuts a turn from outside its reader: the run whose call the turn
/// is, when it gives the call up (RFC §10.1 "Explicit delivery
/// cancellation"), and what awaits its end.
#[derive(Clone, Debug)]
pub(crate) struct Canceller {
    state: Arc<OwnerState>,
}

impl Canceller {
    /// A delivery's signal must not keep the turn, or its execution context,
    /// alive after the turn ended.
    pub(crate) fn downgrade(&self) -> WeakCanceller {
        WeakCanceller(Arc::downgrade(&self.state))
    }

    /// Cuts the turn: `cancel` crosses at once, before the call's task is
    /// even dropped, so its executor reads it before it goes on.
    pub(crate) fn cancel(&self, reason: &str) {
        cancel(&self.state, reason);
    }

    /// Returns once the turn is over for the owner.
    pub(crate) async fn ended(&self) {
        let mut over = self.state.over.subscribe();
        drop(over.wait_for(|over| *over).await);
    }

    /// Whether the turn's end is owed, as it is and as it will be.
    pub(crate) fn owed_end(&self) -> OwedEnd {
        self.state.end_owed.clone()
    }
}

/// A delivery's non-owning route to a turn's cancellation control.
#[derive(Clone, Debug)]
pub(crate) struct WeakCanceller(std::sync::Weak<OwnerState>);

impl WeakCanceller {
    pub(crate) fn live(&self) -> bool {
        self.0.upgrade().is_some_and(|state| !*state.over.borrow())
    }

    pub(crate) fn cancel(&self, reason: &str) {
        if let Some(state) = self.0.upgrade() {
            cancel(&state, reason);
        }
    }
}

/// The owner's side of `turn`, and the pump to run as a task of the kit's.
///
/// Its waiting context starts as the context of the call that submits the
/// turn, before the pump or the turn runs: that call waits on the turn's
/// output next, so a call the turn makes to the owner holds that call's
/// reentrancy (RFC §10.6.5, §10.1 step 18) even when, on several workers,
/// the pump serves it before the submitting call reaches the output. Served
/// in an empty context, an event the turn's call sends into the turn's room
/// would wait for its delivery, behind the set that waits on the turn
/// (RMK-1693).
pub(crate) fn open(
    turn: Arc<MemoryTurn>,
    frames: PipeReceiver<Frame>,
    facts: Facts,
    kit: Arc<dyn TurnKit>,
    turns: Arc<Turns>,
) -> (OwnerTurn, BoxFuture<'static, ()>) {
    let state = Arc::new(OwnerState {
        turn,
        facts,
        remote_executor: Arc::default(),
        waiting: Mutex::new(TurnContext::current()),
        ran_with: Mutex::new(HashMap::new()),
        told_ends: Mutex::new(HashMap::new()),
        granted: AtomicU64::new(0),
        cancel: watch::Sender::new(None),
        cancel_claimed: AtomicBool::new(false),
        over: watch::Sender::new(false),
        steers: Steers::default(),
        steer_cut: AtomicBool::new(false),
        end_owed: OwedEnd::default(),
    });
    let (main, received) = mpsc::unbounded_channel();
    let pump = Pump::new(Arc::clone(&state), frames, main, kit, turns);
    (OwnerTurn::new(state, received), Box::pin(pump.run()))
}

/// Sends `cancel` once, the pump then waiting for the end within the
/// cancel bound.
pub(super) fn cancel(state: &OwnerState, reason: &str) {
    if *state.over.borrow() || state.cancel_claimed.swap(true, Ordering::AcqRel) {
        return;
    }
    let control = Control::Cancel {
        reason: reason.to_owned(),
    };
    state.cancel.send_replace(Some(
        tokio::time::Instant::now() + state.turn.timeouts.cancel,
    ));
    drop(state.turn.controls.put(&control));
}
