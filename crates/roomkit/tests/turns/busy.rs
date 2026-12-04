//! RFC §10.6.8: a busy turn is never lost. The executor beats from a task
//! of its own, so a tool that blocks its thread (a synchronous call, a
//! CPU-bound job) past `heartbeat_timeout` leaves the turn to end as it
//! would have, on a runtime of several threads, as `#[tokio::main]` runs.
//! On one thread the block stalls the owner too, whose silence counts only
//! while it runs: the stall counts as one silent interval, not as the
//! executor's silence (RK-10.6.8-009).
//!
//! The block is a real one, so the bounds are real time. On one thread both
//! sides stall together, and a loaded machine cannot part them: a beat
//! every 5 ms, 25 ms of silence lost, a tool blocking 150 ms, the bounds of
//! Python's single-loop twin. On several threads the executor and the owner
//! run apart, and a loaded machine can hold the executor's thread back
//! while the owner's counts: 25 ms of silence then lost the turn
//! (RMK-2439). There the silence lost is ten times longer, 250 ms, and the
//! tool blocks 500 ms, twice that bound, so that a beat stopping with the
//! block still loses the turn.

use std::time::Duration;

use pretty_assertions::assert_eq;
use roomkit::model::EventType;
use roomkit::{ConversationStore, TurnTimeouts};
use roomkit_ai::ToolResult;

use crate::support::{asks, channel, kit, received, room};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tool_blocking_its_thread_past_the_heartbeat_timeout_ends_normally() {
    a_blocking_tool_ends_normally(Duration::from_millis(250), Duration::from_millis(500)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_tool_blocking_the_only_thread_past_the_heartbeat_timeout_ends_normally() {
    a_blocking_tool_ends_normally(Duration::from_millis(25), Duration::from_millis(150)).await;
}

/// A turn whose tool blocks its thread for `block`, past the
/// `heartbeat_timeout` of `lost`, with a beat every 5 ms.
async fn a_blocking_tool_ends_normally(lost: Duration, block: Duration) {
    let kit = kit(move |_call, _context| async move {
        std::thread::sleep(block);
        Ok(ToolResult::Text("42".to_owned()))
    })
    .await;
    roomkit::testing::set_turn_timeouts(
        &kit,
        TurnTimeouts {
            heartbeat_interval: Duration::from_millis(5),
            heartbeat_timeout: lost,
            ..Default::default()
        },
    );
    let result = asks(&kit, "What is it?").await;
    let rows: Vec<EventType> = kit
        .store()
        .list_events(&room(), received())
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.source.channel_id == channel("ai"))
        .map(|event| event.r#type)
        .collect();
    kit.close().await.unwrap();
    assert_eq!(
        (result.error, rows),
        (
            None,
            vec![
                EventType::Message,
                EventType::ToolCallStart,
                EventType::ToolCallEnd,
                EventType::Message
            ]
        )
    );
}
