//! Standalone ownership boundaries that the shared wire scenarios cannot order.

mod boundary;
mod readers;

use std::sync::Arc;
use std::time::Duration;

use roomkit::Channel;
use roomkit::model::{EventType, Metadata, ResponseMetadata, RoomId};
use serde_json::json;

use super::{Agent, Ask, PATIENCE, TurnStream, drained, poll_once, test_input, while_agent};
use crate::{AcpChannel, AcpTransport};
use boundary::Boundary;

fn stream<T: AcpTransport>(channel: &AcpChannel<T>) -> (TurnStream<T>, ResponseMetadata) {
    let mut input = test_input("r1");
    input.trigger.r#type = EventType::Instruction;
    input.text = roomkit_core::rules::transcript::mark_instruction("Summarize.");
    let record = crate::channel::turn::response_metadata(true);
    (
        TurnStream::new(
            Arc::clone(&channel.shared),
            Ask {
                standalone: true,
                room_id: RoomId::new("r1").unwrap(),
                event_id: "instruction".to_owned(),
                input,
                record: record.clone(),
                host: None,
                answers_room: true,
            },
        ),
        record,
    )
}

async fn initialized(agent: &mut Agent, closes: bool) {
    let request = agent.read().await;
    assert_eq!(request["method"], "initialize");
    let capabilities = if closes {
        json!({"sessionCapabilities":{"close":{}}})
    } else {
        json!({})
    };
    agent
        .answer(
            &request,
            json!({"protocolVersion":1,"agentCapabilities":capabilities}),
        )
        .await;
}

async fn opened(agent: &mut Agent, scope: &str, id: &str) {
    let request = agent.read().await;
    assert_eq!(request["method"], "session/new");
    assert_eq!(
        request["params"]["_meta"]["roomkit.live/sessionScope"],
        scope
    );
    agent.answer(&request, json!({"sessionId":id})).await;
}

async fn closed(agent: &mut Agent, id: &str) {
    let request = agent.read().await;
    assert_eq!(request["method"], "session/close");
    assert_eq!(request["params"]["sessionId"], id);
    agent.answer(&request, json!({})).await;
}

// Python: tests/test_channels/test_acp_session_setup.py::TestACancelReachesATurnWhileItsSessionOpens::test_a_cancel_landing_as_the_opening_ends_closes_the_turn_session
#[tokio::test]
async fn test_a_cancel_landing_as_the_opening_ends_closes_the_turn_session() {
    for at in [Boundary::Opened, Boundary::Configured] {
        tokio::time::timeout(PATIENCE, cancel_at_return(at))
            .await
            .unwrap();
    }
}

async fn cancel_at_return(at: Boundary) {
    let setup = (at == Boundary::Configured)
        .then(|| Metadata::from_iter([("mode".to_owned(), json!("default"))]));
    let (channel, mut incoming, actions) = boundary::channel(setup);
    let room = RoomId::new("r1").unwrap();
    let cancelled = channel.clone();
    actions.at(
        at,
        Box::new(move || {
            Box::pin(async move {
                assert!(cancelled.cancel(&RoomId::new("r1").unwrap()).await.unwrap());
            })
        }),
    );
    let (mut stream, record) = stream(&channel);
    let agent = async {
        let mut agent = Agent::new(incoming.recv().await.unwrap());
        initialized(&mut agent, true).await;
        opened(&mut agent, "turn", "temporary").await;
        if at == Boundary::Configured {
            let setting = agent.read().await;
            assert_eq!(setting["method"], "session/set_config_option");
            agent.answer(&setting, json!({"configOptions":[]})).await;
        }
        closed(&mut agent, "temporary").await;
        agent
    };
    let ((texts, failed), mut agent) = tokio::join!(drained(&mut stream), agent);
    assert!(texts.is_empty() && !failed);
    assert_eq!(record.to_metadata()["acp"]["interrupted"], true);
    assert!(channel.session_id(&room).is_none());
    assert!(!channel.cancel(&room).await.unwrap());
    channel.close().await;
    assert!(agent.lines.next_line().await.unwrap().is_none());
}

// Python: channels/_acp_turn.py::_prepared closes a cut standalone setup's
// session in the runner a cancel stops, so a second cancel ends the turn
// while the agent holds that close (conformance:
// acp/standalone-second-cancel-during-the-cut-session-s-close).
#[tokio::test]
async fn test_a_second_cancel_ends_a_cut_standalone_turn_held_by_its_close() {
    tokio::time::timeout(PATIENCE, second_cancel_during_the_close(false))
        .await
        .unwrap();
}

// Python: tests/test_channels/test_acp_session_setup.py::
// TestACancelReachesATurnWhileItsSessionOpens::
// test_a_second_cancel_ends_the_wait_for_the_cut_standalone_sessions_close
// (conformance: acp/standalone-two-cancels-in-a-row-during-its-setup).
#[tokio::test]
async fn test_two_cancels_in_a_row_end_a_cut_standalone_turn_held_by_its_close() {
    tokio::time::timeout(PATIENCE, second_cancel_during_the_close(true))
        .await
        .unwrap();
}

/// The second cancel lands while the agent holds the cut session's close,
/// or, `back_to_back`, right after the first, before the turn wakes from it.
async fn second_cancel_during_the_close(back_to_back: bool) {
    let setup = Metadata::from_iter([("mode".to_owned(), json!("default"))]);
    let (channel, mut incoming, _) = boundary::channel(Some(setup));
    let room = RoomId::new("r1").unwrap();
    let (mut stream, record) = stream(&channel);
    let agent = async {
        let mut agent = Agent::new(incoming.recv().await.unwrap());
        initialized(&mut agent, true).await;
        opened(&mut agent, "turn", "temporary").await;
        let setting = agent.read().await;
        assert_eq!(setting["method"], "session/set_config_option");
        assert!(channel.cancel(&room).await.unwrap());
        if back_to_back {
            assert!(channel.cancel(&room).await.unwrap());
        }
        let close = agent.read().await;
        assert_eq!(close["method"], "session/close");
        assert_eq!(close["params"]["sessionId"], "temporary");
        if !back_to_back {
            // The close is out and held: the second cancel reaches the turn
            // waiting for it, and sends nothing.
            assert!(channel.cancel(&room).await.unwrap());
        }
        (agent, close)
    };
    let ((texts, failed), (mut agent, close)) = tokio::join!(drained(&mut stream), agent);
    assert!(texts.is_empty() && !failed);
    assert_eq!(record.to_metadata()["acp"]["interrupted"], true);
    agent.answer(&close, json!({})).await;
    channel.close().await;
    assert!(agent.lines.next_line().await.unwrap().is_none());
}

// Python: tests/test_channels/test_acp_session_setup.py::
// TestACancelReachesATurnWhileItsSessionOpens::
// test_a_cancelled_turns_consumer_stopped_meanwhile_is_still_stopped[cancel]
// (RFC §6.4 item 7, RK-6.4-551).
#[tokio::test]
async fn test_a_dropped_reader_ends_a_cut_standalone_turn_held_by_its_close() {
    tokio::time::timeout(PATIENCE, drop_during_the_close())
        .await
        .unwrap();
}

async fn drop_during_the_close() {
    let setup = Metadata::from_iter([("mode".to_owned(), json!("default"))]);
    let (channel, mut incoming, _) = boundary::channel(Some(setup));
    let room = RoomId::new("r1").unwrap();
    let (mut stream, _) = stream(&channel);
    poll_once(&mut stream).await;
    let mut agent = Agent::new(incoming.recv().await.unwrap());
    let close = while_agent(&mut stream, async {
        initialized(&mut agent, true).await;
        opened(&mut agent, "turn", "temporary").await;
        let setting = agent.read().await;
        assert_eq!(setting["method"], "session/set_config_option");
        assert!(channel.cancel(&room).await.unwrap());
        agent.read().await
    })
    .await;
    assert_eq!(close["method"], "session/close");
    assert_eq!(close["params"]["sessionId"], "temporary");
    // The turn waits for the close the agent holds; its reader goes. The
    // close stays sent, and no other follows.
    drop(stream);
    agent.answer(&close, json!({})).await;
    channel.close().await;
    assert!(agent.lines.next_line().await.unwrap().is_none());
}

// Python: tests/test_channels/test_acp_session_setup.py::
// TestACancelReachesATurnWhileItsSessionOpens::
// test_the_channels_close_ends_the_wait_for_the_cut_standalone_sessions_close[setup-held]
// (conformance:
// acp/a-channel-close-during-a-standalone-setup-ends-the-turn-at-once).
#[tokio::test]
async fn test_the_channels_close_ends_a_held_standalone_setup_at_once() {
    tokio::time::timeout(PATIENCE, close_during_the_setup())
        .await
        .unwrap();
}

async fn close_during_the_setup() {
    let setup = Metadata::from_iter([("mode".to_owned(), json!("default"))]);
    let (channel, mut incoming, _) = boundary::channel(Some(setup));
    let (mut stream, _) = stream(&channel);
    poll_once(&mut stream).await;
    let mut agent = Agent::new(incoming.recv().await.unwrap());
    let setting = while_agent(&mut stream, async {
        initialized(&mut agent, true).await;
        opened(&mut agent, "turn", "temporary").await;
        agent.read().await
    })
    .await;
    assert_eq!(setting["method"], "session/set_config_option");
    // The agent holds the setup, then the session's close: the channel's
    // close sends that close and ends with its transport, not after its
    // shutdown grace.
    let closing = async { tokio::join!(channel.close(), agent.read(), drained(&mut stream)) };
    let ((), close, (texts, _)) = tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .expect("the channel's close waited for the held session/close");
    assert_eq!(close["method"], "session/close");
    assert_eq!(close["params"]["sessionId"], "temporary");
    assert_eq!(texts.len(), 0);
    assert!(agent.lines.next_line().await.unwrap().is_none());
}

// Python: tests/test_channels/test_acp_instruction.py::test_a_tool_setting_config_inside_a_first_standalone_turn_does_not_deadlock
#[tokio::test]
async fn test_a_tool_setting_config_inside_a_first_standalone_turn_does_not_deadlock() {
    tokio::time::timeout(PATIENCE, reentrant_setting())
        .await
        .unwrap();
}

async fn reentrant_setting() {
    let (channel, mut incoming, actions) = boundary::channel(None);
    let setting = channel.clone();
    actions.at(
        Boundary::Prompting,
        Box::new(move || {
            Box::pin(async move {
                setting
                    .set_config_option(&RoomId::new("r1").unwrap(), "model", json!("sonnet"))
                    .await
                    .unwrap();
            })
        }),
    );
    let (mut stream, record) = stream(&channel);
    let agent = async {
        let mut agent = Agent::new(incoming.recv().await.unwrap());
        initialized(&mut agent, true).await;
        opened(&mut agent, "turn", "temporary").await;
        opened(&mut agent, "room", "room").await;
        let setting = agent.read().await;
        assert_eq!(setting["method"], "session/set_config_option");
        assert_eq!(setting["params"]["sessionId"], "room");
        agent.answer(&setting, json!({"configOptions":[]})).await;
        let prompt = agent.read().await;
        assert_eq!(prompt["method"], "session/prompt");
        assert_eq!(prompt["params"]["sessionId"], "temporary");
        agent
            .answer(&prompt, json!({"stopReason":"end_turn"}))
            .await;
        closed(&mut agent, "temporary").await;
        agent
    };
    let ((_, failed), mut agent) = tokio::join!(drained(&mut stream), agent);
    assert!(!failed);
    assert!(
        !serde_json::to_string(&record.to_metadata())
            .unwrap()
            .contains("Summarize.")
    );
    assert_eq!(
        channel.session_id(&RoomId::new("r1").unwrap()).as_deref(),
        Some("room")
    );
    tokio::join!(channel.close(), closed(&mut agent, "room"));
}

// Python: tests/test_channels/test_acp_instruction.py::test_a_standalone_turn_on_an_agent_without_session_close_is_never_prompted_again
#[tokio::test]
async fn test_a_standalone_turn_on_an_agent_without_session_close_is_never_prompted_again() {
    use super::session_lifecycle::warnings::Warnings;
    let (logs, _capture) = Warnings::capture();
    let (channel, mut incoming, _) = super::channel();
    let (mut stream, _) = stream(&channel);
    let agent = async {
        let mut agent = Agent::new(incoming.recv().await.unwrap());
        initialized(&mut agent, false).await;
        opened(&mut agent, "turn", "temporary").await;
        let prompt = agent.read().await;
        assert_eq!(prompt["method"], "session/prompt");
        agent
            .answer(&prompt, json!({"stopReason":"end_turn"}))
            .await;
        agent
    };
    let ((_, failed), mut agent) = tokio::time::timeout(PATIENCE, async {
        tokio::join!(drained(&mut stream), agent)
    })
    .await
    .unwrap();
    assert!(!failed);
    assert!(channel.session_id(&RoomId::new("r1").unwrap()).is_none());
    assert_eq!(
        logs.containing("ACP standalone turn session stays open")
            .len(),
        1
    );
    channel.close().await;
    assert!(agent.lines.next_line().await.unwrap().is_none());
}
