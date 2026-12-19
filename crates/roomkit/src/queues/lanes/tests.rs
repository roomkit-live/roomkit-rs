use std::pin::pin;
use std::task::{Context, Poll, Waker};

use super::*;
use crate::gaps::DeliveryClaims;
use crate::lock_manager::InMemoryLockManager;
use crate::locks::KitLocks;

fn claims() -> DeliveryClaims {
    DeliveryClaims::new(KitLocks::new(Arc::new(InMemoryLockManager::default())))
}

fn poll<F: Future<Output = ()>>(mut future: std::pin::Pin<&mut F>) -> Poll<()> {
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn ready_sets_execute_before_either_reports_and_report_in_order() {
    let room = RoomId::new("room").unwrap();
    let lanes = RoomLanes::default();
    let claims = claims();
    let first = lanes.take(&room);
    let rerun = lanes.take(&room);
    assert!(first.placed_idle());
    assert!(!rerun.placed_idle());
    first.ready(SetTurn::Index(3), None);
    rerun.ready(SetTurn::After(3), None);
    let mut second_report;
    {
        let mut first_report = pin!(first.delivered(claims.hold(&room).await, None));
        assert!(poll(first_report.as_mut()).is_pending());
        assert!(poll(pin!(lanes.turn(&rerun))).is_ready());
        let handoff = rerun.handoff().unwrap();
        let claim = claims.hold(&room).await;
        drop(handoff);
        second_report = Box::pin(rerun.delivered(claim, None));
        assert!(poll(second_report.as_mut()).is_pending());
        assert!(poll(first_report.as_mut()).is_ready());
    }
    let next = lanes.take(&room);
    next.ready(SetTurn::Index(4), None);
    assert!(next.placed_idle());
    let queued = lanes.take(&room);
    assert!(!queued.placed_idle());
    assert!(poll(pin!(lanes.turn(&next))).is_pending());
    drop(first);
    assert!(!rerun.placed_idle());
    assert!(poll(second_report.as_mut()).is_ready());
    drop(second_report);
    assert!(poll(pin!(lanes.turn(&next))).is_pending());
    drop(rerun);
    assert!(poll(pin!(lanes.turn(&next))).is_ready());
}

#[tokio::test]
async fn an_unready_place_or_a_cursor_gap_ends_the_round() {
    let room = RoomId::new("room").unwrap();
    let lanes = RoomLanes::default();
    let claims = claims();
    for following in [None, Some(SetTurn::Index(5)), Some(SetTurn::After(4))] {
        let first = lanes.take(&room);
        first.ready(SetTurn::Index(3), None);
        let next = lanes.take(&room);
        if let Some(turn) = following {
            next.ready(turn, None);
        }
        assert!(poll(pin!(first.delivered(claims.hold(&room).await, None))).is_ready());
        assert!(poll(pin!(lanes.turn(&next))).is_pending());
        drop(first);
        assert!(poll(pin!(lanes.turn(&next))).is_ready());
    }
}

#[tokio::test]
async fn cancelling_the_next_delivery_unblocks_the_previous_report() {
    let room = RoomId::new("room").unwrap();
    let lanes = RoomLanes::default();
    let claims = claims();
    let first = lanes.take(&room);
    let second = lanes.take(&room);
    first.ready(SetTurn::Index(1), None);
    second.ready(SetTurn::Index(2), None);
    let mut reporting = pin!(first.delivered(claims.hold(&room).await, None));
    assert!(poll(reporting.as_mut()).is_pending());
    drop(second);
    assert!(poll(reporting.as_mut()).is_ready());
}

#[tokio::test]
async fn a_record_can_bridge_the_anchors_of_two_regenerations() {
    let room = RoomId::new("room").unwrap();
    let lanes = RoomLanes::default();
    let claims = claims();
    let first = lanes.take(&room);
    first.ready(SetTurn::After(2), None);
    assert!(!first.needs_cursor());
    let second = lanes.take(&room);
    second.ready(SetTurn::After(3), None);
    assert!(first.needs_cursor());
    let mut reporting = pin!(first.delivered(claims.hold(&room).await, Some(3)));
    assert!(poll(reporting.as_mut()).is_pending());
    assert!(poll(pin!(lanes.turn(&second))).is_ready());
    drop(second);
    assert!(poll(reporting.as_mut()).is_ready());
}
