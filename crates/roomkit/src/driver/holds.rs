//! What a run holds of a room: its lock, its places in the delivery lane
//! and its admission tickets (RFC §13.5, §10.2, §9.5.1), taken and let go
//! as the operation asks.
//!
//! A release is carried out at once, and so is the taking of a place or a
//! ticket, which never waits. A wait (for the lock, a place's turn, a
//! ticket's turn) is a future the run polls itself, beside its calls, so
//! that the run goes on completing its other effects while it waits: its
//! own adopted entries may hold what it waits for. A wait carries the
//! effect's deadline (RFC §13.6): past it, what was waited for is not taken.
//!
//! A room's lock the caller's code handed the call (a keyed publication's
//! section, RFC §22.1) is the run's from its start, until the operation,
//! nested under it, releases it.
//!
//! A place taken in a room's lane under a lock granted on a lease (a
//! release's answer made from a SYNC hook, RFC §11.7.6) keeps its rank,
//! ahead of what that section commits after it, but its turn comes once
//! the section is over: the set never runs while the work that placed it
//! still holds the room. A host holding the lock outside any pass is no
//! such work: a place an inbound call (RFC §22.1) or a regeneration takes
//! on its lease runs in the lane while the host holds the lock, as the
//! Python implementation's; a release's answer made on that lease still
//! waits for the host's release (`take_lease`). Nor is a regeneration a
//! locked hook's body makes: taken on the lease the section lent the body,
//! as on a host's, its place runs in the lane while the body runs
//! (`take_host_lease`), as Python's, unless that section is taken for a
//! pass in the round of a set the lane ran (its buffered answer's, or an
//! event that answer's work sent or injected): the regeneration waits for
//! the whole round, including the passes following that section
//! (`ExecutionContext::hooks_in_a_lane_round`).
//!
//! The run reads the execution context of the task that runs it:
//!
//! - a lock the context holds a live lease on is granted at once to a
//!   separate operation, a lifecycle change or a record's commit, and its
//!   release gives nothing back: the lease holder releases it. It is
//!   refused to an inbound call ([`Hold::Refused`]): one nested under the
//!   lock is adopted by the section that holds it, or runs nested on the
//!   lease from its start when that section's run adopts nothing, as a
//!   lifecycle change telling a channel of it ([`Held::take_lease`]), so
//!   one that waits for it, a message routed back into the room, would
//!   commit within that section's tenure, and would wait for its own
//!   caller's delivery;
//! - the lock of a room a frame of the context stands in the admission
//!   order of is refused to an inbound call too: a call made there into the
//!   room is adopted beside the frame's work, so one that reaches the
//!   driver, a message routed back into the room (gap G-070, decision 4),
//!   would commit ahead of the event the frame's call works for outside
//!   every order, and a parse that routes every message back would recurse
//!   without bound;
//! - a ticket's turn in the admission order of a room a frame of the
//!   context stands in is never waited for (RFC §9.5.1 Reentrance): the
//!   ticket that frame's run holds, or takes once the frame's call is over,
//!   would wait for this one.
//!
//! What the run holds is mirrored in its shared side, which the calls it
//! makes read live, and forgotten when the run is dropped, whatever ends
//! it: its places and tickets are dropped with it.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use roomkit_core::model::{ErrorRecord, EventId, RoomId};
use roomkit_core::ops::{EffectId, HoldOutcome, HoldRequest, Outcome};
use tokio::time::Instant;

use crate::context::{ExecutionContext, Lease, RunShared};
use crate::cursors::RoomCreatedAt;
use crate::error::RoomKitError;
use crate::gaps::{SetTurn, Turned};
use crate::locks::{HeldLock, KitLocks};
use crate::queues::{Place, RoomLanes, RoomTickets, Ticket};

/// The kit's room locks, delivery lanes and admission tickets.
#[derive(Clone, Copy, Debug)]
pub(super) struct Rooms<'kit> {
    pub(super) locks: &'kit KitLocks,
    pub(super) lanes: &'kit RoomLanes,
    pub(super) tickets: &'kit RoomTickets,
}

/// How a run treats a lock its execution context holds a live lease on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Leases {
    /// Granted at once: a separate operation called by code under the lock
    /// (RFC §13.5).
    Granted,
    /// Refused: an inbound call, which the section that holds the lock
    /// adopts when it can.
    Refused,
}

/// A wait the run polls: it answers its effect.
pub(super) type Waiting<'kit> =
    Pin<Box<dyn Future<Output = (EffectId, Waited<'kit>)> + Send + 'kit>>;

/// What a wait came to: what it took, nothing once its deadline passed.
pub(super) enum Waited<'kit> {
    Lock(RoomId, Option<Result<HeldLock, RoomKitError>>),
    /// The place, by its room and event, comes back whether its turn came
    /// or not.
    Place((RoomId, EventId), Place<'kit>, bool),
    /// The place, its turn come in its lane and from the room's cursor,
    /// with the room's delivery claim held for it (RFC §13.5).
    Claimed((RoomId, EventId), Place<'kit>, Turned),
    /// The place, its index skipped by another process's lane before its
    /// turn came: its set is dropped (RFC §13.5).
    Stale((RoomId, EventId), Place<'kit>),
    /// The ticket comes back whether its turn came or not.
    Turn(RoomId, Ticket<'kit>, bool),
    /// A hold carried out at once, answered once the room's delivery cursor
    /// caught up with the turns it ended (gap G-091).
    Answered(Outcome),
    /// Every ready set has run. Keep this place through its reports and
    /// the passes its buffered answers cause.
    Reporting(Place<'kit>, Outcome),
    /// A place with no index of its own taken, answered `Outcome` once the
    /// room's latest index, its anchor, was read under the lock, or the
    /// failure of that read (RFC §13.5).
    Anchored((RoomId, EventId), Result<i64, ErrorRecord>, Outcome),
}

/// What a hold comes to.
#[expect(
    clippy::large_enum_variant,
    reason = "a hold is moved once, to the run that asked: an answer carries its outcome whole"
)]
pub(super) enum Hold<'kit> {
    /// Answered at once.
    Now(Outcome),
    /// Answered once the wait is over.
    Wait(Waiting<'kit>),
    /// Refused at once: what it waits for is held by the call this one runs
    /// within, which waits for this one.
    Refused(RoomId),
    /// A room lock's release the lock manager carries out: answered once it
    /// is over, a failure as the effect's (RFC §13.5, gap G-025).
    Releasing(Release),
}

/// A lock manager's release of a room lock, under way.
pub(super) type Release = Pin<Box<dyn Future<Output = Result<(), RoomKitError>> + Send>>;

/// The answer to a room lock's release: a failure is the effect's, which
/// changes nothing the section decided (gap G-025).
pub(super) fn released(release: Result<(), RoomKitError>) -> Outcome {
    match release {
        Ok(()) => HoldOutcome::Released.into(),
        Err(error) => Outcome::Failed(lock_failure(&error)),
    }
}

/// The record of a lock manager's failure: the one it raised, as Python's
/// exception propagates, carrying what a delivery reads off it (RMK-2500).
fn lock_failure(error: &RoomKitError) -> ErrorRecord {
    crate::raised::record(error, "RoomKitError")
}

/// What a hold carried out at once answers: its outcome, or the release
/// the lock manager carries out.
#[expect(
    clippy::large_enum_variant,
    reason = "an answer is moved once, to the run that asked: it carries its outcome whole"
)]
pub(super) enum Answer {
    Now(Outcome),
    Release(Release),
}

impl Answer {
    /// The outcome, once the release is over.
    pub(super) async fn outcome(self) -> Outcome {
        match self {
            Self::Now(outcome) => outcome,
            Self::Release(release) => released(release.await),
        }
    }
}

/// How the run holds a room's lock.
enum LockHold {
    /// The lock itself, from the kit's lock manager.
    Own(HeldLock),
    /// Granted on its context's lease.
    Granted(Lease),
    /// Granted on the lease of a host that holds the lock outside any
    /// pass, or on the lease a section lent a locked hook's body that made
    /// a regeneration: the places taken under it wait for no end of that
    /// hold.
    Hosted,
}

/// The room locks, lane places and admission tickets a run holds, released
/// when the operation asks, or when the run ends, whatever ends it.
pub(super) struct Held<'kit> {
    shared: Arc<RunShared>,
    leases: Leases,
    locks: HashMap<RoomId, LockHold>,
    places: HashMap<(RoomId, EventId), Place<'kit>>,
    /// The places taken first in their room's lane, the lane idle: their
    /// sets run from their placement, which the kit's close does not drop
    /// (RFC §12.10.4), until they leave.
    running: HashSet<(RoomId, EventId)>,
    /// The places taken under a lock granted on a lease, with that lease:
    /// their turn waits for its end.
    leased: HashMap<(RoomId, EventId), Lease>,
    tickets: HashMap<RoomId, Ticket<'kit>>,
    /// The rooms' delivery claims held for the places whose turn came, until
    /// they leave (RFC §13.5).
    turns: HashMap<(RoomId, EventId), Turned>,
    reporting: Option<(Arc<RoomId>, Place<'kit>)>,
}

impl<'kit> Held<'kit> {
    pub(super) fn new(shared: Arc<RunShared>, leases: Leases) -> Self {
        Self {
            shared,
            leases,
            locks: HashMap::new(),
            places: HashMap::new(),
            running: HashSet::new(),
            leased: HashMap::new(),
            tickets: HashMap::new(),
            turns: HashMap::new(),
            reporting: None,
        }
    }

    /// Take the claim and place together. An unclaimed place (dropped on
    /// close or stale) simply leaves when the operation releases it.
    pub(super) fn take_turn(
        &mut self,
        room_id: &RoomId,
        event_id: &EventId,
    ) -> Option<(Turned, Place<'kit>)> {
        let key = (room_id.clone(), event_id.clone());
        Some((self.turns.remove(&key)?, self.places.remove(&key)?))
    }

    /// A set waiting only for its turn can join the current round. One
    /// waiting for a lease must not hold up the work that releases it.
    pub(super) fn ready(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        turn: SetTurn,
        created_at: RoomCreatedAt,
    ) {
        let key = (room_id.clone(), event_id.clone());
        if !self.leased.contains_key(&key)
            && let Some(place) = self.places.get(&key)
        {
            place.ready(turn, created_at);
        }
    }

    pub(super) fn reporting(&self) -> Option<&Arc<RoomId>> {
        self.reporting.as_ref().map(|(room, _)| room)
    }

    pub(super) fn reported(&mut self) {
        self.reporting = None;
    }

    /// Takes `guard`, `room_id`'s lock its caller's code handed the call (a
    /// keyed publication's section, RFC §22.1): the run holds it from its
    /// start, a tenure of its own, so that the calls its operation makes
    /// under it (`Inbound::under_lock`), a parse among them, hold a lease on
    /// it, until the operation releases it.
    pub(super) fn take_hand(&mut self, room_id: RoomId, guard: HeldLock) {
        self.shared.locked(room_id.clone());
        self.locks.insert(room_id, LockHold::Own(guard));
    }

    /// Takes `lease`, a lease on its room's lock the call's code holds,
    /// held by a run that did not adopt the call: the run holds the lock on
    /// it from its start, granted as a separate operation's is, so that the
    /// calls its operation makes under it (`Inbound::under_lock`) hold a
    /// lease on it, and its release gives nothing back.
    pub(super) fn take_lease(&mut self, lease: Lease) {
        self.shared.granted(lease.clone());
        self.locks
            .insert(lease.room_id().clone(), LockHold::Granted(lease));
    }

    /// Takes `lease`, the lease of a host holding its room's lock outside
    /// any pass (RFC §13.5), for an inbound call or a regeneration its code
    /// made: held as [`take_lease`](Self::take_lease) holds one, but the
    /// host's code is no work of the room, so a place the run takes under it
    /// runs in the lane while the host holds the lock, as an inbound call's
    /// does (RFC §22.1, §10.2). Also the lease a section lent a locked
    /// hook's body, for a regeneration the body made: its place runs in
    /// the lane while the body runs.
    pub(super) fn take_host_lease(&mut self, lease: Lease) {
        self.locks.insert(lease.room_id().clone(), LockHold::Hosted);
        self.shared.granted(lease);
    }

    /// Whether the set of `event_id` runs from its placement: its place was
    /// taken first in `room_id`'s lane, the lane idle; a set placed behind
    /// another is queued. The Python implementation aligns on this rule
    /// (decided 2026-10-30; RMK-1039, RMK-1030).
    pub(super) fn runs(&self, room_id: &RoomId, event_id: &EventId) -> bool {
        self.running.contains(&(room_id.clone(), event_id.clone()))
    }

    /// The events whose set runs from its placement (`runs`), in any room.
    pub(super) fn running_events(&self) -> Vec<EventId> {
        self.running
            .iter()
            .map(|(_, event_id)| event_id.clone())
            .collect()
    }

    /// Carries out `request` for `effect`: a release, a place or a ticket at
    /// once, a wait as a future, within `deadline`.
    pub(super) fn hold(
        &mut self,
        rooms: Rooms<'kit>,
        context: &ExecutionContext,
        effect: EffectId,
        request: HoldRequest,
        deadline: Option<Instant>,
    ) -> Hold<'kit> {
        match request {
            HoldRequest::AcquireLock { room_id }
            | HoldRequest::AcquireLockForRecord { room_id } => {
                self.acquire(rooms, context, effect, room_id, deadline)
            }
            HoldRequest::ReleaseLock { room_id } => {
                let held = self.locks.remove(&room_id);
                self.shared.released(&room_id);
                let Some(LockHold::Own(lock)) = held else {
                    return Hold::Now(HoldOutcome::Released.into());
                };
                // A release over at once (the in-memory lock's) is answered
                // at once, as the lock's drop was.
                let mut release = lock.release();
                match release
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                {
                    Poll::Ready(result) => Hold::Now(released(result)),
                    Poll::Pending => Hold::Releasing(release),
                }
            }
            HoldRequest::EnterLane { room_id, event_id } => {
                let place = rooms.lanes.take(&room_id);
                let key = (room_id, event_id);
                if rooms.lanes.is_first(&place) {
                    self.running.insert(key.clone());
                }
                if let Some(LockHold::Granted(lease)) = self.locks.get(&key.0) {
                    self.leased.insert(key.clone(), lease.clone());
                }
                self.places.insert(key, place);
                Hold::Now(HoldOutcome::Entered.into())
            }
            HoldRequest::AwaitLane { room_id, event_id } => {
                self.await_place(rooms, effect, room_id, event_id, deadline)
            }
            HoldRequest::LeaveLane { room_id, event_id } => {
                let key = (room_id, event_id);
                self.running.remove(&key);
                self.leased.remove(&key);
                self.places.remove(&key);
                Hold::Now(HoldOutcome::Left.into())
            }
            HoldRequest::TakeTicket { room_id } => {
                let ticket = rooms.tickets.take(&room_id);
                self.tickets.insert(room_id, ticket);
                Hold::Now(HoldOutcome::Ticketed.into())
            }
            HoldRequest::AwaitTicket { room_id } => {
                self.await_turn(rooms, context, effect, room_id, deadline)
            }
            HoldRequest::ReleaseTicket { room_id } => {
                self.tickets.remove(&room_id);
                Hold::Now(HoldOutcome::TicketReleased.into())
            }
            // Nothing to wait for but the deadline (RFC §13.6).
            HoldRequest::Expiry { .. } => Hold::Wait(Box::pin(async move {
                super::within(deadline, std::future::pending::<()>()).await;
                (effect, Waited::Answered(Outcome::DeadlinePassed))
            })),
        }
    }

    /// The room's lock: on a live lease of the context, granted at once
    /// (RFC §13.5) or refused, as the run's `leases` say; refused to an
    /// inbound call whose context stands in the room's admission order;
    /// waited for otherwise.
    fn acquire(
        &mut self,
        rooms: Rooms<'kit>,
        context: &ExecutionContext,
        effect: EffectId,
        room_id: RoomId,
        deadline: Option<Instant>,
    ) -> Hold<'kit> {
        if self.leases == Leases::Refused && context.is_admitted_to(&room_id) {
            return Hold::Refused(room_id);
        }
        if let Some(lease) = context
            .lease(&room_id)
            .or_else(|| crate::host_locks::lease(&**rooms.locks.manager(), &room_id))
        {
            if self.leases == Leases::Refused {
                return Hold::Refused(room_id);
            }
            self.shared.granted(lease.clone());
            self.locks.insert(room_id, LockHold::Granted(lease));
            return Hold::Now(HoldOutcome::Locked.into());
        }
        let wait = async move {
            let guard = super::within(deadline, rooms.locks.lock(&room_id)).await;
            (effect, Waited::Lock(room_id, guard))
        };
        Hold::Wait(Box::pin(wait))
    }

    /// The turn of the run's place for `event_id`, once the section whose
    /// lease the place was taken on is over, if it was: never refused,
    /// since a place is taken at its event's commit and waits for nothing
    /// the commit needs.
    fn await_place(
        &mut self,
        rooms: Rooms<'kit>,
        effect: EffectId,
        room_id: RoomId,
        event_id: EventId,
        deadline: Option<Instant>,
    ) -> Hold<'kit> {
        let key = (room_id, event_id);
        let Some(place) = self.places.remove(&key) else {
            return Hold::Now(Outcome::Failed(ErrorRecord::new(
                "Internal",
                "the run holds no place for the event in the room's lane",
            )));
        };
        let section = self.leased.remove(&key);
        let wait = async move {
            let turn = async {
                if let Some(section) = section {
                    section.over().await;
                }
                rooms.lanes.turn(&place).await;
            };
            let came = super::within(deadline, turn).await.is_some();
            (effect, Waited::Place(key, place, came))
        };
        Hold::Wait(Box::pin(wait))
    }

    /// The turn of the run's ticket of the room, never one in the admission
    /// order of a room a frame of the context stands in: the ticket that
    /// frame's run holds, or takes after it, would wait for this one.
    fn await_turn(
        &mut self,
        rooms: Rooms<'kit>,
        context: &ExecutionContext,
        effect: EffectId,
        room_id: RoomId,
        deadline: Option<Instant>,
    ) -> Hold<'kit> {
        if context.is_admitted_to(&room_id) {
            return Hold::Refused(room_id);
        }
        let Some(ticket) = self.tickets.remove(&room_id) else {
            return Hold::Now(Outcome::Failed(ErrorRecord::new(
                "Internal",
                "no ticket of the room is held",
            )));
        };
        let wait = async move {
            let admitted = super::within(deadline, rooms.tickets.turn(&ticket))
                .await
                .is_some();
            (effect, Waited::Turn(room_id, ticket, admitted))
        };
        Hold::Wait(Box::pin(wait))
    }

    /// Takes what a wait came to, and answers its effect.
    pub(super) fn settle(&mut self, waited: Waited<'kit>) -> Outcome {
        match waited {
            Waited::Lock(room_id, Some(Ok(guard))) => {
                self.shared.locked(room_id.clone());
                self.locks.insert(room_id, LockHold::Own(guard));
                HoldOutcome::Locked.into()
            }
            Waited::Lock(_, Some(Err(error))) => Outcome::Failed(lock_failure(&error)),
            Waited::Lock(_, None) => Outcome::DeadlinePassed,
            Waited::Place(key, place, came) => {
                self.places.insert(key, place);
                if came {
                    HoldOutcome::LaneTurn.into()
                } else {
                    Outcome::DeadlinePassed
                }
            }
            Waited::Claimed(key, place, turned) => {
                self.turns.insert(key.clone(), turned);
                self.places.insert(key, place);
                HoldOutcome::LaneTurn.into()
            }
            Waited::Stale(key, place) => {
                self.places.insert(key, place);
                HoldOutcome::LaneSkipped.into()
            }
            Waited::Turn(room_id, ticket, admitted) => {
                self.tickets.insert(room_id, ticket);
                if admitted {
                    HoldOutcome::Admitted.into()
                } else {
                    Outcome::DeadlinePassed
                }
            }
            // The anchor is the run's indexes', which the driver keeps.
            Waited::Reporting(place, outcome) => {
                self.reporting = Some((Arc::new(place.room_id().clone()), place));
                outcome
            }
            Waited::Answered(outcome) | Waited::Anchored(_, _, outcome) => outcome,
        }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        // The guards, places and tickets go with the run; the calls it
        // made, if any still runs, must find none of them held.
        self.shared.clear();
    }
}

/// The failure of a request that would wait for what its own context
/// holds.
pub(super) fn reentrant(room_id: &RoomId) -> ErrorRecord {
    ErrorRecord::new(
        REENTRANT,
        format!(
            "room {room_id}'s lock or admission order is held by the call this one runs \
             within: it would wait for itself"
        ),
    )
}

/// The error type of a wait the run refused, what would wait for the run
/// itself: Python's `ReentrantCallError`, which the call reads as
/// [`RoomKitError::ReentrantCall`](crate::error::RoomKitError).
pub(super) const REENTRANT: &str = "Reentrant";
