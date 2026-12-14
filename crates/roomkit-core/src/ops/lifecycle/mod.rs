//! Room lifecycle operations (RFC §5.1, §5.7, §7.2, §7.5 rules 6 and 7,
//! §8.2, §9.2): creating a room; attaching, detaching and updating a
//! channel's binding; pausing, resuming, reopening, closing and archiving a
//! room; and applying the timer transitions that fell due.
//!
//! Every change but a creation changes a room that events may be flowing
//! through, so it runs under the room's lock, which is what makes the
//! inbound pipeline's status gate exact (RFC §10.1 step 6). Its status gate
//! first applies the timer transitions that fell due (gap G-045), then the
//! change is decided on the room as they left it. A change reports after
//! the release: its framework event and its trigger's hooks, with the room
//! as the change left it (gap G-027).

mod announce;
mod bindings;
pub(crate) mod change;
pub(crate) mod gate;
pub(crate) mod locked;
mod metadata;
mod payload;
pub(crate) mod record;
pub(crate) mod report;
mod settings;
mod status;

use std::sync::Arc;

use thiserror::Error;

pub use self::announce::AnnounceRoomCreated;
pub use self::bindings::{AttachChannel, DetachChannel, UpdateBinding};
pub use self::metadata::UpdateRoomMetadata;
pub use self::payload::{LifecycleChange, LifecyclePayload};
pub use self::settings::{SetAgentResponsePolicy, SetRoomTimers};
pub use self::status::{
    ArchiveRoom, CheckTimers, CloseRoom, PauseRoom, ReopenRoom, ResumeRoom, TimersChecked,
};

use self::report::Reported;
use super::io::Io;
use super::protocol::{EffectId, Operation, Outcome, ProtocolError, Step};
use super::{Cx, Environment, KitConfig};
use crate::model::{ChannelId, ErrorRecord, Room, RoomContext, RoomId, RoomStatus};
use crate::ops::protocol::StoreRequest;
use crate::rules::attachment;
use crate::rules::lifecycle::Transition;

/// Why a lifecycle operation failed. Nothing was changed, but for
/// [`LifecycleError::ChannelFailed`]: a detach its channel failed on
/// stands, and an attach whose undo failed may leave its binding.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum LifecycleError {
    /// The room does not exist, or belongs to another organization than
    /// the one the caller acts for, or to none (RFC §17.2).
    #[error("room {0} does not exist")]
    RoomNotFound(RoomId),
    /// The channel has no binding in the room to detach or update (gap
    /// G-047).
    #[error("channel {channel_id} is not attached to room {room_id}")]
    ChannelNotBound {
        /// The room.
        room_id: RoomId,
        /// The channel.
        channel_id: ChannelId,
    },
    /// Only the framework writes the visibility `internal`, on the records
    /// it writes itself (gap G-041).
    #[error("only the framework writes the visibility internal")]
    InternalVisibility,
    /// A host channel is bound as a transport only: the attach binds it as
    /// an intelligence channel, by the category it names or the one the
    /// channel declares (RFC §6.2, §10.5). Nothing was read or written.
    #[error("channel {0} is a host channel, never bound as an intelligence channel")]
    HostAsIntelligence(ChannelId),
    /// Another conference already owns the room (RFC §12.10.4).
    #[error("room {0} already has conference channel {1}")]
    ConferenceAlreadyAttached(RoomId, ChannelId),
    /// The room's status is neither one the transition leaves from nor the
    /// one it names: a pause or a resume of a CLOSED or ARCHIVED room, a
    /// reopen of a room that is not CLOSED, a close of an ARCHIVED room
    /// (RFC §5.1, gap G-074). Nothing was written.
    #[error("room {room_id} is {status:?}, which {transition:?} does not leave from")]
    TransitionRefused {
        /// The room.
        room_id: RoomId,
        /// The transition.
        transition: Transition,
        /// The room's status, as the transition found it.
        status: RoomStatus,
    },
    /// The store refused or failed the change, in its words (RMK-2545).
    #[error("{}", .0.message)]
    Store(ErrorRecord),
    /// The room's lock could not be taken, in the lock manager's words
    /// (RMK-2552). A failed release is no error: what was decided under the
    /// lock stands (gap G-025).
    #[error("{}", .0.message)]
    Lock(ErrorRecord),
    /// The channel raised on its room's attach, which is undone, or on its
    /// detach, which stands, announced (RFC §6.1 `on_room_attached`,
    /// `on_room_detached`), in the channel's words (RMK-2552).
    #[error("{}", .error.message)]
    ChannelFailed {
        /// The channel.
        channel_id: ChannelId,
        /// What it raised.
        error: ErrorRecord,
    },
}

/// Creates a room, then runs the `ON_ROOM_CREATED` hooks, waiting for them
/// (`RunObservers`) before it emits `room_created` and returns, as the
/// inbound pipeline's creation of a room does (RFC §10.1 step 2): a host
/// that creates a room and then sends into it finds what the hooks set up,
/// the agent they attach for instance (RFC Appendix B.1, gap G-050). What a
/// hook raises is the driver's to log; a driver that cannot run them
/// answers `Failed`, which is logged, and the room is created all the same.
/// Its output is the stored room.
///
/// A key of its metadata only the framework writes, of the namespace the
/// implementation reserves or of the room's private state, is dropped with
/// a warning, the rest written (RFC §5.1, §10.6.5, gap G-049).
#[derive(Debug)]
pub struct CreateRoom {
    config: Arc<KitConfig>,
    io: Io,
    room: Room,
    creating: Option<EffectId>,
    observing: Option<EffectId>,
    started: bool,
    /// Whether the operation announces the creation itself; otherwise its
    /// caller does, with [`AnnounceRoomCreated`].
    announces: bool,
}

impl CreateRoom {
    /// The creation of `room`.
    pub fn new(config: Arc<KitConfig>, room: Room) -> Self {
        Self {
            config,
            io: Io::new(),
            room,
            creating: None,
            observing: None,
            started: false,
            announces: true,
        }
    }

    /// The same creation, which writes the room alone: its caller sets the
    /// room up first (a strategy's install, RFC §19.7), then announces it
    /// with [`AnnounceRoomCreated`].
    #[must_use]
    pub fn unannounced(mut self) -> Self {
        self.announces = false;
        self
    }

    /// The room is stored: its hooks run, awaited (gap G-050), its creation
    /// announced once they are over; the output at once when none observes
    /// it.
    fn on_created(
        &mut self,
        environment: &dyn Environment,
        outcome: Outcome,
    ) -> Option<Result<Room, LifecycleError>> {
        if let Err(error) = outcome.into_stored() {
            return Some(Err(LifecycleError::Store(error)));
        }
        if !self.announces {
            return Some(Ok(self.room.clone()));
        }
        let context = RoomContext::new(self.room.clone());
        let mut cx = Cx {
            config: &self.config,
            env: environment,
            io: &mut self.io,
        };
        self.observing = report::report_awaited(&mut cx, Reported::RoomCreated, &context);
        match self.observing {
            Some(_) => None,
            None => Some(Ok(self.room.clone())),
        }
    }

    /// The `ON_ROOM_CREATED` hooks are over, what they raised the driver's
    /// to log: `room_created` is emitted. The room is created whatever they
    /// did.
    fn on_observed(&mut self, environment: &dyn Environment, outcome: Outcome) -> Room {
        if let Err(error) = outcome.into_observed() {
            tracing::warn!(
                target: "roomkit::core::lifecycle",
                room_id = %self.room.id,
                error_type = %error.error_type,
                message = %error.message,
                "the ON_ROOM_CREATED hooks could not be run; the room is created all the same"
            );
        }
        let mut cx = Cx {
            config: &self.config,
            env: environment,
            io: &mut self.io,
        };
        report::announce(&mut cx, Reported::RoomCreated, &self.room.id);
        self.room.clone()
    }

    /// Asks for the write, the keys only the framework writes dropped from
    /// the room's metadata.
    fn start(&mut self) {
        self.started = true;
        let metadata = std::mem::take(&mut self.room.metadata);
        self.room.metadata =
            attachment::without_framework_keys(metadata, &self.room.id, "create_room");
        let room = self.room.clone();
        self.creating = Some(self.io.issue(StoreRequest::CreateRoom { room }));
    }
}

impl Operation for CreateRoom {
    type Output = Result<Room, LifecycleError>;

    fn poll(&mut self, environment: &dyn Environment) -> Step<Self::Output> {
        if !self.started {
            self.start();
        }
        let mut result = None;
        while let Some((effect, outcome)) = self.io.next_outcome() {
            if self.creating == Some(effect) {
                self.creating = None;
                result = self.on_created(environment, outcome);
            } else if self.observing == Some(effect) {
                self.observing = None;
                result = Some(Ok(self.on_observed(environment, outcome)));
            }
        }
        self.io.step(result)
    }

    fn complete(&mut self, id: EffectId, outcome: Outcome) -> Result<(), ProtocolError> {
        self.io.complete(id, outcome)
    }
}
