//! The rewrites of a stored event's row: `update_event`, the target a
//! change's commit writes, and a target written alone (RFC §8.1, §13.4,
//! §14.1, §14.3). Python: `tests/test_store_binding_contract.py`
//! (RMK-2540, RMK-2553, RMK-2557).

use crate::model::{RoomEvent, TextContent};
use crate::{ConversationStore, StoreError};

use super::{Held, Open, channel, commit, edit_of, event, event_id, room_id, with_events};

/// A way a stored event's row is rewritten.
#[derive(Clone, Copy, Debug)]
enum Door {
    /// `update_event`.
    Update,
    /// The commit of `evt_9`, an edit of `evt_0`, writing its target.
    ChangeTarget,
    /// `write_change_target`.
    Alone,
}

const DOORS: [Door; 3] = [Door::Update, Door::ChangeTarget, Door::Alone];

/// Rewrites `evt_0` as `target` through `door`.
async fn rewrite<T: Held>(store: &T, door: Door, target: RoomEvent) -> Result<(), StoreError> {
    match door {
        Door::Update => store.update_event(target).await.map(drop),
        Door::ChangeTarget => commit(store, edit_of(9, 0), Some(target)).await.map(drop),
        Door::Alone => store.write_change_target(&room_id(), target).await,
    }
}

/// `event` under the idempotency key `key`.
fn keyed(mut event: RoomEvent, key: &str) -> RoomEvent {
    event.idempotency_key = Some(key.to_owned());
    event
}

/// `evt_0`, its text `v2`, at `index`.
fn rewritten(index: u64) -> RoomEvent {
    RoomEvent {
        index,
        content: TextContent::new("v2").into(),
        ..event(0)
    }
}

/// The index the room gives its next commit.
async fn next_index<T: Held>(store: &T) -> Result<u64, StoreError> {
    commit(store, event(5), None).await.map(|event| event.index)
}

/// Python: `test_a_rewrite_onto_an_index_another_event_holds_is_refused`:
/// an index another event holds in the room is refused to a rewrite as to
/// an insert, nothing of it written: a change's commit fails whole and
/// takes no index.
async fn a_rewrite_onto_an_index_another_event_holds_is_refused<T: Held>(open: Open<'_, T>) {
    for door in DOORS {
        let store = with_events(open, vec![event(0), event(1)]).await;
        let refused = rewrite(&store, door, rewritten(1)).await;
        let stored = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
        let change = store.get_event(&event_id("evt_9")).await.unwrap();
        assert_eq!(
            (
                refused,
                stored.index,
                stored.content,
                change,
                next_index(&store).await
            ),
            (
                Err(StoreError::EventIndexTaken {
                    room_id: room_id(),
                    index: 1
                }),
                0,
                TextContent::new("hi").into(),
                None,
                Ok(2)
            ),
            "{door:?}"
        );
    }
}

/// Python: `test_a_rewrite_onto_a_key_another_event_holds_is_refused`: a
/// key its channel holds in the room for another event is refused to a
/// rewrite as to an insert, one event per key, nothing of the rewrite
/// written: a change's commit fails whole. A rewrite onto an index another
/// event holds too (index 1) is refused for its key, the key first in
/// every store (RMK-2557).
async fn a_rewrite_onto_a_key_another_event_holds_is_refused<T: Held>(open: Open<'_, T>) {
    for (door, index) in DOORS.into_iter().flat_map(|door| [(door, 0), (door, 1)]) {
        let held = vec![keyed(event(0), "k2"), keyed(event(1), "k1")];
        let store = with_events(open, held).await;
        let refused = rewrite(&store, door, keyed(rewritten(index), "k1")).await;
        let stored = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
        let holder = store
            .get_event_by_idempotency_key(&room_id(), "k1", Some(&channel("sms")))
            .await
            .unwrap()
            .map(|event| event.id);
        assert_eq!(
            (
                refused,
                stored.index,
                stored.idempotency_key.as_deref(),
                stored.content,
                holder,
                next_index(&store).await
            ),
            (
                Err(StoreError::IdempotencyKeyTaken {
                    room_id: room_id(),
                    channel_id: channel("sms"),
                    key: "k1".to_owned(),
                }),
                0,
                Some("k2"),
                TextContent::new("hi").into(),
                Some(event_id("evt_1")),
                Ok(2)
            ),
            "{door:?} at {index}"
        );
    }
}

/// Python: `test_a_change_under_the_key_its_target_takes_is_refused`: a
/// change whose own key, under its channel, is the one its commit gives its
/// target would leave two events under one key: the whole commit is
/// refused, nothing of it written.
async fn a_change_under_the_key_its_target_takes_is_refused<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![keyed(event(0), "k1")]).await;
    let change = keyed(edit_of(9, 0), "k2");
    let refused = commit(&store, change, Some(keyed(rewritten(0), "k2"))).await;
    let stored = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    let under_k2 = store
        .get_event_by_idempotency_key(&room_id(), "k2", Some(&channel("sms")))
        .await
        .unwrap();
    assert_eq!(
        (
            refused.map(drop),
            stored.idempotency_key.as_deref(),
            stored.content,
            under_k2,
            next_index(&store).await
        ),
        (
            Err(StoreError::IdempotencyKeyTaken {
                room_id: room_id(),
                channel_id: channel("sms"),
                key: "k2".to_owned(),
            }),
            Some("k1"),
            TextContent::new("hi").into(),
            None,
            Ok(1)
        )
    );
}

/// Python: `test_a_change_takes_the_key_its_target_gives_up_in_its_commit`:
/// a change's commit is one write, and at its end each key is held by one
/// event: a change under the key its target gives up in that commit takes
/// it, and the target holds its new one.
async fn a_change_takes_the_key_its_target_gives_up_in_its_commit<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![keyed(event(0), "k1")]).await;
    let change = keyed(edit_of(9, 0), "k1");
    let committed = commit(&store, change, Some(keyed(rewritten(0), "k9"))).await;
    let mut holders = Vec::new();
    for key in ["k1", "k9"] {
        let holder = store
            .get_event_by_idempotency_key(&room_id(), key, Some(&channel("sms")))
            .await
            .unwrap()
            .map(|holder| (holder.id, holder.content));
        holders.push(holder);
    }
    assert_eq!(
        (committed.map(|change| change.index), holders),
        (
            Ok(1),
            vec![
                Some((event_id("evt_9"), edit_of(9, 0).content)),
                Some((event_id("evt_0"), TextContent::new("v2").into())),
            ]
        )
    );
}

/// Python: `test_a_change_s_target_is_refused_before_its_key`: a change's
/// commit refuses its target first, gone from the room or rewritten onto
/// what another event holds, then the change's own key, held by another
/// event (`k1`) or the one its commit gives its target (`k2`): every store
/// gives the same error, nothing written.
async fn a_change_s_target_is_refused_before_its_key<T: Held>(open: Open<'_, T>) {
    // Under a key another event holds: gone is refused first.
    let gone = || keyed(event(7), "k5");
    let moved = |index, key: &str| RoomEvent {
        index,
        content: TextContent::new("v2").into(),
        ..keyed(event(2), key)
    };
    let key_taken = |key: &str| StoreError::IdempotencyKeyTaken {
        room_id: room_id(),
        channel_id: channel("sms"),
        key: key.to_owned(),
    };
    let index_taken = || StoreError::EventIndexTaken {
        room_id: room_id(),
        index: 0,
    };
    let not_found = || StoreError::EventNotFound(event_id("evt_7"));
    let cases = [
        ("k1", gone(), not_found()),
        ("k1", moved(0, "kt"), index_taken()),
        ("k1", moved(2, "k5"), key_taken("k5")),
        ("k2", keyed(gone(), "k2"), not_found()),
        ("k2", moved(0, "k2"), index_taken()),
    ];
    for (key, target, refusal) in cases {
        let held = vec![
            keyed(event(0), "k1"),
            keyed(event(1), "k5"),
            keyed(event(2), "kt"),
        ];
        let store = with_events(open, held).await;
        let target_index = if target.id == event_id("evt_7") { 7 } else { 2 };
        let change = keyed(edit_of(9, target_index), key);
        let refused = commit(&store, change, Some(target)).await;
        let stored = store.get_event(&event_id("evt_2")).await.unwrap().unwrap();
        assert_eq!(
            (
                refused.map(drop),
                stored.index,
                stored.idempotency_key.as_deref(),
                stored.content,
                next_index(&store).await
            ),
            (
                Err(refusal),
                2,
                Some("kt"),
                TextContent::new("hi").into(),
                Ok(3)
            ),
            "{key}"
        );
    }
}

/// Python: `test_a_rewrite_writes_the_whole_record`, its later commit: an
/// index a rewrite moves its event to is held like any other (RFC §8.1),
/// the room's next index past it; a change's own index is reserved after
/// its target's rewrite.
async fn a_rewrite_that_moves_its_event_s_index_keeps_the_next_index_past_it<T: Held>(
    open: Open<'_, T>,
) {
    for door in DOORS {
        let store = with_events(open, vec![event(0)]).await;
        rewrite(&store, door, rewritten(7)).await.unwrap();
        let change = store
            .get_event(&event_id("evt_9"))
            .await
            .unwrap()
            .map(|change| change.index);
        let expected = match door {
            Door::ChangeTarget => (Some(8), Ok(9)),
            Door::Update | Door::Alone => (None, Ok(8)),
        };
        assert_eq!((change, next_index(&store).await), expected, "{door:?}");
    }
}

/// This module's checks, in order.
pub(super) async fn check<T: Held>(open: Open<'_, T>) {
    a_rewrite_onto_an_index_another_event_holds_is_refused(open).await;
    a_rewrite_onto_a_key_another_event_holds_is_refused(open).await;
    a_change_under_the_key_its_target_takes_is_refused(open).await;
    a_change_takes_the_key_its_target_gives_up_in_its_commit(open).await;
    a_change_s_target_is_refused_before_its_key(open).await;
    a_rewrite_that_moves_its_event_s_index_keeps_the_next_index_past_it(open).await;
}
