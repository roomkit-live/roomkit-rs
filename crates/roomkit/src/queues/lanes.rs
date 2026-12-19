//! A delivery round has two phases. Ready neighbours execute in order under
//! the room's claim, then each reports and commits its buffered answers in
//! the same order. The slots stay in the queue through both phases. Dropping
//! a wait therefore releases its neighbours even on cancellation.
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use roomkit_core::model::RoomId;

use super::{RoomQueues, Slot};
use crate::cursors::RoomCreatedAt;
use crate::gaps::{ClaimHold, SetTurn};

#[derive(Debug, Default)]
pub(crate) struct RoomLanes {
    queues: RoomQueues<Seat>,
    next: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Waiting,
    Joined,
    Reporting,
}

/// The place's identity never changes. Only the queue's copy tracks its
/// readiness and a claim passed to it by the preceding set.
#[derive(Clone, Debug)]
pub(crate) struct Seat {
    number: u64,
    ready: Option<(SetTurn, RoomCreatedAt)>,
    phase: Phase,
    claim: Option<Arc<ClaimHold>>,
}

impl PartialEq for Seat {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}

pub(crate) type Place<'lanes> = Slot<'lanes, Seat>;

impl RoomLanes {
    pub(crate) fn take(&self, room_id: &RoomId) -> Place<'_> {
        self.queues.take(
            room_id,
            Seat {
                number: self.next.fetch_add(1, Ordering::Relaxed),
                ready: None,
                phase: Phase::Waiting,
                claim: None,
            },
        )
    }

    pub(crate) async fn turn(&self, place: &Place<'_>) {
        place
            .wait_until(|seats| {
                seats.front() == Some(&place.key)
                    || seats
                        .iter()
                        .any(|seat| seat == &place.key && seat.phase == Phase::Joined)
            })
            .await;
    }

    /// For closing, the first placement after the last send runs from
    /// placement, even while the previous round still reports its results.
    /// It waits for those reports in `turn` like any other placement.
    pub(crate) fn is_first(&self, place: &Place<'_>) -> bool {
        self.queues
            .rooms()
            .get(place.room_id())
            .and_then(|queue| {
                queue
                    .held
                    .iter()
                    .find(|seat| seat.phase != Phase::Reporting)
            })
            .is_some_and(|first| *first == place.key)
    }
}

impl Place<'_> {
    /// An entry still waiting for its hook or queued behind the operation's
    /// own set cannot run yet. A round must never wait on such an entry.
    pub(crate) fn ready(&self, turn: SetTurn, created_at: RoomCreatedAt) {
        self.with_seat(|seat| seat.ready = Some((turn, created_at)));
    }

    /// Keep the preceding set's claim alive through the cursor check. The
    /// next set joins it through the ordinary claim manager.
    pub(crate) fn handoff(&self) -> Option<Arc<ClaimHold>> {
        self.with_seat(|seat| seat.claim.take()).flatten()
    }

    fn with_seat<T>(&self, change: impl FnOnce(&mut Seat) -> T) -> Option<T> {
        let mut rooms = self.queues.rooms();
        let seat = rooms
            .get_mut(&self.room_id)
            .and_then(|queue| queue.held.iter_mut().find(|seat| **seat == self.key))?;
        Some(change(seat))
    }

    /// An unindexed turn makes no cursor write of its own. A lifecycle
    /// record may have advanced the cursor during its execution, though.
    pub(crate) fn needs_cursor(&self) -> bool {
        let rooms = self.queues.rooms();
        let Some(queue) = rooms.get(&self.room_id) else {
            return false;
        };
        let mut seats = queue.held.iter();
        let Some((turn @ SetTurn::After(_), room)) = seats
            .find(|seat| **seat == self.key)
            .and_then(|seat| seat.ready)
        else {
            return false;
        };
        seats
            .next()
            .and_then(|seat| seat.ready)
            .is_some_and(|(next, other)| room == other && !turn.precedes(next, None))
    }

    /// The cursor has advanced. Hand the claim to the next ready neighbour
    /// before releasing it, or end the execution phase at a gap.
    pub(crate) async fn delivered(&self, claim: ClaimHold, reached: Option<i64>) {
        self.pass_claim(claim, reached);
        self.released.notify_waiters();
        self.wait_until(|seats| {
            seats.front() == Some(&self.key)
                && !seats.iter().any(|seat| seat.phase == Phase::Joined)
        })
        .await;
    }

    fn pass_claim(&self, claim: ClaimHold, reached: Option<i64>) {
        let mut rooms = self.queues.rooms();
        let Some(queue) = rooms.get_mut(&self.room_id) else {
            return;
        };
        let mut seats = queue.held.iter_mut();
        let Some(sent) = seats.find(|seat| **seat == self.key) else {
            return;
        };
        sent.phase = Phase::Reporting;
        let Some(next) = seats.next() else { return };
        if let (Some((turn, room)), Some((following, other))) = (sent.ready, next.ready)
            && room == other
            && turn.precedes(following, reached)
        {
            next.phase = Phase::Joined;
            next.claim = Some(Arc::new(claim));
        }
    }
}

#[cfg(test)]
mod tests;
