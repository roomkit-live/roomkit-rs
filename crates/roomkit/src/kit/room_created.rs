//! A room's creation whose own `ON_ROOM_CREATED` hook closed the kit: the
//! creation awaits those hooks, so the close spares it and runs to its end
//! (RFC §12.10.4 RK-12.10.4-072); the creation then resumes into the
//! sealed kit and is refused before it emits `room_created`
//! (RK-12.10.4-033), as Python's `create_room`.

use std::sync::Arc;

use roomkit_core::model::{EventId, RoomId, Timestamp};
use roomkit_core::ops::{
    EffectId, Entry, EntryId, Environment, HookRequest, Next, Operation, Outcome, ProtocolError,
    Request, Step,
};
use roomkit_core::rules::hook_registry::{HookRegistry, HookTrigger};

use crate::RoomKitError;
use crate::tasks::Tasks;

/// `operation`, a room's creation or its announcement, refused with
/// [`RoomKitError::KitClosed`] once its `ON_ROOM_CREATED` hooks returned
/// into a kit the close sealed meanwhile: the room is stored by then, and
/// its `room_created` is never emitted.
pub(super) struct RefusedOnceSealed<O> {
    operation: O,
    /// The kit's tasks, which say whether its close sealed it.
    tasks: Arc<Tasks>,
    /// The effect that runs the `ON_ROOM_CREATED` hooks, awaited.
    observing: Option<EffectId>,
    refused: bool,
}

impl<O> RefusedOnceSealed<O> {
    pub(super) const fn new(operation: O, tasks: Arc<Tasks>) -> Self {
        Self {
            operation,
            tasks,
            observing: None,
            refused: false,
        }
    }
}

// Keep every other operation entry point a direct delegation: `complete`
// notes whether the hooks returned into a sealed kit.
macro_rules! relay {
    ($($name:ident(&mut self $(, $arg:ident: $kind:ty)*) -> $answer:ty;)*) => {
        $(fn $name(&mut self, $($arg: $kind),*) -> $answer {
            self.operation.$name($($arg),*)
        })*
    };
}

impl<O: Operation> Operation for RefusedOnceSealed<O> {
    type Output = Result<O::Output, RoomKitError>;

    fn poll(&mut self, environment: &dyn Environment) -> Step<Self::Output> {
        if self.refused {
            return Step {
                notices: Vec::new(),
                settled: Vec::new(),
                delivered: Vec::new(),
                decided: None,
                next: Next::Ready(Err(RoomKitError::KitClosed)),
            };
        }
        let step = self.operation.poll(environment);
        if let Next::Effects(effects) = &step.next {
            for effect in effects {
                if matches!(
                    &effect.request,
                    Request::Hook(HookRequest::RunObservers {
                        trigger: HookTrigger::OnRoomCreated,
                        ..
                    })
                ) {
                    self.observing = Some(effect.id);
                }
            }
        }
        let next = match step.next {
            Next::Effects(effects) => Next::Effects(effects),
            Next::Waiting => Next::Waiting,
            Next::Ready(output) => Next::Ready(Ok(output)),
        };
        Step {
            notices: step.notices,
            settled: step.settled,
            delivered: step.delivered,
            decided: step.decided,
            next,
        }
    }

    fn complete(&mut self, id: EffectId, outcome: Outcome) -> Result<(), ProtocolError> {
        self.refused |= self.observing == Some(id) && self.tasks.is_sealed();
        self.operation.complete(id, outcome)
    }

    relay! {
        expire(&mut self) -> Vec<EffectId>;
        call_deadline(&mut self, deadline: Timestamp) -> ();
        entry_deadline(&mut self, entry: EntryId, deadline: Timestamp) -> ();
        entry_precharged(&mut self, entry: EntryId) -> ();
        adopt(&mut self, entry: Entry, origin: EffectId) -> Result<EntryId, Box<Entry>>;
        adopt_room_hooks(&mut self, room_id: &RoomId, hooks: &HookRegistry) -> ();
        cancel_turns(&mut self) -> Vec<EffectId>;
        entry_follows_its_origin(&mut self, entry: EntryId) -> ();
        entry_caller_gone(&mut self, entry: EntryId) -> Vec<EffectId>;
        cancel_entry_turns(&mut self, entry: EntryId) -> Vec<EffectId>;
        lanes_sealed(&mut self, runs: &[EventId]) -> ();
    }

    fn tells_its_cut(&self) -> bool {
        self.operation.tells_its_cut()
    }
    fn locks_held_back(&self) -> Vec<(RoomId, usize)> {
        self.operation.locks_held_back()
    }
}
