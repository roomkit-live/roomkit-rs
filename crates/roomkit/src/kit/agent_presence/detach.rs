//! Observe the actual removed binding without changing the core protocol.
//! A callback failure still forgets presence, after the room lock is released.
//! A detach whose channel's `on_room_detached` closed the kit is refused
//! once that callback returns, its announcement never made (RFC §12.10.4).

use std::sync::Arc;

use roomkit_core::model::{ChannelBinding, ChannelCategory, EventId, RoomId, Timestamp};
use roomkit_core::ops::{
    ChannelRequest, DetachChannel, EffectId, Entry, EntryId, Environment, FrameworkEvent,
    LifecycleError, Next, Notice, Operation, Outcome, ProtocolError, Request, Step,
};
use roomkit_core::rules::hook_registry::HookRegistry;

use crate::kit::Inner;
use crate::tasks::Tasks;
use crate::{ConversationStore, RoomKitError};

type Detached = Result<ChannelBinding, LifecycleError>;

pub(in crate::kit) async fn run<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    operation: DetachChannel,
) -> Result<Detached, RoomKitError> {
    let tracked = Detach {
        operation,
        tasks: Arc::clone(&inner.tasks),
        binding: None,
        told: None,
        refused: None,
        announced: false,
    };
    let (result, forgotten) = crate::driver::run(inner, "detach_channel", tracked).await??;
    if let Some(binding) = forgotten {
        let owner = Arc::clone(inner);
        super::call::run(inner, async move {
            owner
                .agent_presence
                .detached(
                    &binding.room_id,
                    &binding.channel_id,
                    owner.turns.configured_backend(),
                )
                .await;
        })
        .await?;
    }
    Ok(result)
}

struct Detach {
    operation: DetachChannel,
    /// The kit's tasks, which say whether its close sealed it.
    tasks: Arc<Tasks>,
    binding: Option<ChannelBinding>,
    /// The effect that tells the channel of its detach.
    told: Option<EffectId>,
    /// What the detach answers once the channel's `on_room_detached`
    /// returned into a kit the close sealed meanwhile ([`refusal`]).
    ///
    /// [`refusal`]: Self::refusal
    refused: Option<Result<Detached, RoomKitError>>,
    announced: bool,
}

impl Detach {
    /// What a detach answers once its channel's `on_room_detached`, which
    /// `outcome` ends, returned into a kit the close sealed meanwhile: a
    /// close called from that callback spares the detach and runs to its
    /// end (RFC §12.10.4 RK-12.10.4-072), and the detach it resumes is
    /// refused before it reads the room again or announces anything
    /// (RK-12.10.4-033), its binding gone by then, its revocation recorded.
    /// The refusal is the close's error, as Python's announcement, whose
    /// room-context lease the sealed kit refuses; a channel that raised
    /// fails the detach with its own error instead, as Python raises it
    /// past the announcement it could not make.
    fn refusal(&self, outcome: &Outcome) -> Result<Detached, RoomKitError> {
        let (Outcome::Failed(error), Some(binding)) = (outcome, &self.binding) else {
            return Err(RoomKitError::KitClosed);
        };
        tracing::error!(
            target: "roomkit::framework",
            room_id = %binding.room_id,
            channel_id = %binding.channel_id,
            "Could not announce the detach of channel {} from room {}, which is being \
             reported as the channel's own failure to let go: the kit's close sealed it",
            binding.channel_id,
            binding.room_id
        );
        Ok(Err(LifecycleError::ChannelFailed {
            channel_id: binding.channel_id.clone(),
            error: error.clone(),
        }))
    }
}

// Keep every other operation entry point a direct delegation: `complete`
// notes whether the channel's callback returned into a sealed kit, and the
// final output gains the binding that was actually removed and announced.
macro_rules! relay {
    ($($name:ident(&mut self $(, $arg:ident: $kind:ty)*) -> $answer:ty;)*) => {
        $(fn $name(&mut self, $($arg: $kind),*) -> $answer {
            self.operation.$name($($arg),*)
        })*
    };
}

impl Operation for Detach {
    type Output = Result<(Detached, Option<ChannelBinding>), RoomKitError>;

    fn poll(&mut self, environment: &dyn Environment) -> Step<Self::Output> {
        if let Some(refused) = self.refused.take() {
            return Step {
                notices: Vec::new(),
                settled: Vec::new(),
                delivered: Vec::new(),
                decided: None,
                next: Next::Ready(refused.map(|detached| (detached, None))),
            };
        }
        let step = self.operation.poll(environment);
        if let Next::Effects(effects) = &step.next {
            for effect in effects {
                if let Request::Channel(ChannelRequest::RoomDetached { binding }) = &effect.request
                {
                    self.binding = Some(binding.clone());
                    self.told = Some(effect.id);
                }
            }
        }
        for notice in &step.notices {
            if let Notice::FrameworkEvent(FrameworkEvent::RoomChannelDetached {
                room_id,
                channel_id,
                ..
            }) = notice
            {
                self.announced |= self.binding.as_ref().is_some_and(|binding| {
                    &binding.room_id == room_id && &binding.channel_id == channel_id
                });
            }
        }
        let next = match step.next {
            Next::Effects(effects) => Next::Effects(effects),
            Next::Waiting => Next::Waiting,
            Next::Ready(result) => {
                let forgotten = self.binding.take().filter(|binding| {
                    self.announced && binding.category == ChannelCategory::Intelligence
                });
                Next::Ready(Ok((result, forgotten)))
            }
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
        if self.told == Some(id) && self.tasks.is_sealed() {
            self.refused = Some(self.refusal(&outcome));
        }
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
