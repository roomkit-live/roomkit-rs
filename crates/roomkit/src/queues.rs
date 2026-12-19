//! The rooms' ordered queues, in one process: the admission tickets (RFC
//! §9.5.1) and the places of the delivery lanes (RFC §10.2).
//!
//! Taking a place never waits. Dropping it releases it, including on
//! cancellation. Admissions advance on release. Deliveries can pass the
//! turn to the next ready set before reporting in order (see `lanes`).
//!
//! - An event whose off-lock checks run before the room lock takes a ticket
//!   of its room, then waits for its turn before it asks for the lock:
//!   events that took a ticket commit in ticket order, whichever check
//!   finishes first.
//! - An event committed takes its place in its room's lane under the room
//!   lock, and its delivery set waits for that place's turn: the sets run in
//!   commit order. In one round the lane executes the ready sets, then
//!   reports each result and commits its buffered answers in that order.

use std::collections::{HashMap, VecDeque};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use roomkit_core::model::RoomId;
use tokio::sync::Notify;

/// One queue per room, created on first use and dropped once the room holds
/// nothing in it.
#[derive(Debug)]
pub(crate) struct RoomQueues<K> {
    rooms: Mutex<HashMap<RoomId, Queue<K>>>,
}

/// One room's queue.
#[derive(Debug)]
struct Queue<K> {
    /// What is held, in the order it was taken.
    held: VecDeque<K>,
    /// Woken whenever something of the room is released.
    released: Arc<Notify>,
}

/// Something taken in a room's queue; dropping it releases it, wherever it
/// stands.
#[derive(Debug)]
pub(crate) struct Slot<'queues, K: PartialEq> {
    room_id: RoomId,
    key: K,
    /// The room's wake-up, the same for everything the room holds.
    released: Arc<Notify>,
    queues: &'queues RoomQueues<K>,
}

/// The rooms' admission tickets (RFC §9.5.1), numbered in the order they
/// are taken.
#[derive(Debug, Default)]
pub(crate) struct RoomTickets {
    queues: RoomQueues<u64>,
    next: AtomicU64,
}

/// A ticket of a room's admission order.
pub(crate) type Ticket<'tickets> = Slot<'tickets, u64>;

mod lanes;
pub(crate) use lanes::{Place, RoomLanes};

impl<K> Default for RoomQueues<K> {
    fn default() -> Self {
        Self {
            rooms: Mutex::new(HashMap::new()),
        }
    }
}

impl<K: Clone + PartialEq> RoomQueues<K> {
    /// Takes `key` at the back of the room's queue: it never waits.
    pub(crate) fn take(&self, room_id: &RoomId, key: K) -> Slot<'_, K> {
        let mut rooms = self.rooms();
        let queue = rooms.entry(room_id.clone()).or_insert_with(|| Queue {
            held: VecDeque::new(),
            released: Arc::new(Notify::new()),
        });
        queue.held.push_back(key.clone());
        Slot {
            room_id: room_id.clone(),
            key,
            released: Arc::clone(&queue.released),
            queues: self,
        }
    }

    /// Waits until everything of the room taken before `slot` is released.
    /// Cancelled, it leaves the slot where it stands.
    pub(crate) async fn turn(&self, slot: &Slot<'_, K>) {
        slot.wait_until(|held| held.front() == Some(&slot.key))
            .await;
    }

    /// Whether nothing of the room taken before `slot` is held.
    pub(crate) fn is_first(&self, slot: &Slot<'_, K>) -> bool {
        self.rooms()
            .get(&slot.room_id)
            .and_then(|queue| queue.held.front())
            .is_none_or(|first| *first == slot.key)
    }

    fn rooms(&self) -> MutexGuard<'_, HashMap<RoomId, Queue<K>>> {
        self.rooms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How much the room holds, for tests.
    #[cfg(test)]
    pub(crate) fn held(&self, room_id: &RoomId) -> usize {
        self.rooms()
            .get(room_id)
            .map_or(0, |queue| queue.held.len())
    }
}

impl<K: Clone + PartialEq> Slot<'_, K> {
    pub(crate) fn room_id(&self) -> &RoomId {
        &self.room_id
    }

    async fn wait_until(&self, ready: impl Fn(&VecDeque<K>) -> bool) {
        loop {
            // Listen before looking so that a release in between wakes us.
            let mut released = pin!(self.released.notified());
            released.as_mut().enable();
            if self
                .queues
                .rooms()
                .get(&self.room_id)
                .is_none_or(|queue| ready(&queue.held))
            {
                return;
            }
            released.await;
        }
    }
}

impl<K: PartialEq> Drop for Slot<'_, K> {
    fn drop(&mut self) {
        let mut rooms = self
            .queues
            .rooms
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut removed = None;
        if let Some(queue) = rooms.get_mut(&self.room_id) {
            if let Some(at) = queue.held.iter().position(|key| *key == self.key) {
                removed = queue.held.remove(at);
            }
            if queue.held.is_empty() {
                rooms.remove(&self.room_id);
            }
        }
        drop(rooms);
        // A cancelled place may still hold a delivery claim.
        drop(removed);
        self.released.notify_waiters();
    }
}

impl RoomTickets {
    /// Takes the room's next ticket: it never waits.
    pub(crate) fn take(&self, room_id: &RoomId) -> Ticket<'_> {
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        self.queues.take(room_id, number)
    }

    /// Waits until every ticket of the room taken before `ticket` is
    /// released. Cancelled, it leaves the ticket where it stands.
    pub(crate) async fn turn(&self, ticket: &Ticket<'_>) {
        self.queues.turn(ticket).await;
    }

    /// How many tickets the room holds, for tests.
    #[cfg(test)]
    pub(crate) fn held(&self, room_id: &RoomId) -> usize {
        self.queues.held(room_id)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn room_id() -> RoomId {
        RoomId::new("room_1").unwrap()
    }

    /// How long a wait that should end may take before the test fails.
    const BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn the_first_ticket_s_turn_comes_at_once() {
        let tickets = RoomTickets::default();
        let ticket = tickets.take(&room_id());
        assert!(
            tokio::time::timeout(BOUND, tickets.turn(&ticket))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_later_ticket_waits_for_the_earlier_one() {
        let tickets = RoomTickets::default();
        let _first = tickets.take(&room_id());
        let second = tickets.take(&room_id());
        let waited = tokio::time::timeout(Duration::from_millis(20), tickets.turn(&second)).await;
        assert!(waited.is_err(), "the second ticket should wait");
    }

    #[tokio::test]
    async fn releasing_the_earlier_ticket_gives_the_later_one_its_turn() {
        let tickets = Arc::new(RoomTickets::default());
        let first = tickets.take(&room_id());
        let waiter = {
            let tickets = Arc::clone(&tickets);
            tokio::spawn(async move {
                let second = tickets.take(&room_id());
                tickets.turn(&second).await;
            })
        };
        // Let the waiter take its ticket and start waiting.
        tokio::task::yield_now().await;
        drop(first);
        assert!(tokio::time::timeout(BOUND, waiter).await.is_ok());
    }

    /// RFC §9.5.1: a ticket released before its turn, by a call that timed
    /// out or was cancelled, stalls no later ticket.
    #[tokio::test]
    async fn a_ticket_dropped_while_waiting_leaves_the_queue() {
        let tickets = RoomTickets::default();
        let first = tickets.take(&room_id());
        let second = tickets.take(&room_id());
        let third = tickets.take(&room_id());
        let gave_up = tokio::time::timeout(Duration::from_millis(20), tickets.turn(&second)).await;
        drop(second);
        drop(first);
        assert!(
            gave_up.is_err()
                && tokio::time::timeout(BOUND, tickets.turn(&third))
                    .await
                    .is_ok()
        );
    }

    /// RFC §9.5.1, Order: turns come in the order the tickets were taken.
    #[tokio::test]
    async fn turns_come_in_ticket_order() {
        let tickets = RoomTickets::default();
        let first = tickets.take(&room_id());
        let second = tickets.take(&room_id());
        let third = tickets.take(&room_id());
        drop(first);
        let third_early =
            tokio::time::timeout(Duration::from_millis(20), tickets.turn(&third)).await;
        let second_s = tokio::time::timeout(BOUND, tickets.turn(&second)).await;
        drop(second);
        let third_s = tokio::time::timeout(BOUND, tickets.turn(&third)).await;
        assert_eq!(
            (third_early.is_err(), second_s.is_ok(), third_s.is_ok()),
            (true, true, true)
        );
    }

    #[tokio::test]
    async fn rooms_keep_their_own_order() {
        let tickets = RoomTickets::default();
        let _held = tickets.take(&room_id());
        let other = tickets.take(&RoomId::new("room_2").unwrap());
        assert!(
            tokio::time::timeout(BOUND, tickets.turn(&other))
                .await
                .is_ok()
        );
    }

    #[test]
    fn a_released_room_leaves_nothing_behind() {
        let tickets = RoomTickets::default();
        drop(tickets.take(&room_id()));
        assert!(tickets.queues.rooms().is_empty());
    }

    /// RFC §10.2: a set's turn comes once the set of every event placed
    /// before its own is over.
    #[tokio::test]
    async fn a_place_s_turn_comes_once_every_earlier_place_is_left() {
        let lanes = RoomLanes::default();
        let earlier = lanes.take(&room_id());
        let later = lanes.take(&room_id());
        let early = tokio::time::timeout(Duration::from_millis(20), lanes.turn(&later)).await;
        drop(earlier);
        let turn = tokio::time::timeout(BOUND, lanes.turn(&later)).await;
        assert_eq!((early.is_err(), turn.is_ok()), (true, true));
    }
}
