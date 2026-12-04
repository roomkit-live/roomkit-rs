//! Public cancellation reaches preparation before there is a remote prompt.

use std::sync::atomic::Ordering;

use roomkit::Channel;
use roomkit::model::RoomId;
use serde_json::json;

use super::recovery::fixture::{Stage, channel};
use super::{PATIENCE, drained, turn};

// Python: tests/test_channels/test_acp_session_setup.py::TestACancelReachesATurnWhileItsSessionOpens
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_cancel_reaches_connection_opening_and_initial_configuration() {
    for stage in [Stage::Start, Stage::InitialOpen, Stage::InitialConfigured] {
        cancelled_preparation(stage, 0).await;
    }
}

// Python: tests/test_channels/test_acp_recovery.py::test_public_cancel_stops_reconstruction_before_prompt
// The configured boundary here holds the setup RPC. The publication callback
// is covered separately when that callback is ported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_cancel_stops_reconstruction_before_prompt() {
    for stage in [Stage::Close, Stage::Open, Stage::Configured] {
        cancelled_preparation(stage, 1).await;
    }
}

async fn cancelled_preparation(boundary: Stage, prompted: usize) {
    let (channel, state) = channel(boundary);
    let room = RoomId::new("r1").unwrap();
    let (mut stream, record) = turn(&channel, "r1");
    let reading = tokio::spawn(async move { drained(&mut stream).await });
    tokio::time::timeout(PATIENCE, state.reached.notified())
        .await
        .unwrap();
    assert_eq!(channel.active_turns(), 1);
    assert!(channel.cancel(&room).await.unwrap());
    assert_eq!(
        tokio::time::timeout(PATIENCE, reading)
            .await
            .unwrap()
            .unwrap(),
        (Vec::new(), false)
    );
    assert_eq!(state.prompts.lock().unwrap().len(), prompted);
    assert!(state.cancelled.lock().unwrap().is_empty());
    assert!(channel.session_id(&room).is_none());
    assert_eq!(
        record.to_metadata()["acp"],
        json!({"protocol_version":1,"interrupted":true})
    );
    assert_eq!(channel.active_turns(), 0);
    assert!(channel.shared.preparations.lock().unwrap().is_empty());
    let opened = state.opened.load(Ordering::SeqCst);
    let (mut next, _) = turn(&channel, "r1");
    assert!(
        !tokio::time::timeout(PATIENCE, drained(&mut next))
            .await
            .unwrap()
            .1
    );
    assert!(state.opened.load(Ordering::SeqCst) > opened);
    channel.close().await;
}

// Python: channels/_acp_sessions.py::_release_room_session releases a
// session whose setup was cut in a task kept as the room's, which the
// room's next opening waits for: that session opens once the agent answered
// the close, and closing the room's session meanwhile does not wait for the
// close, only for the turn that waits for it (conformance:
// acp/steer-during-configuration,
// acp/cancel-during-rebuild-configuration,
// acp/close-session-returns-while-a-cut-setup-s-close-is-held).
#[tokio::test(start_paused = true)]
async fn a_session_whose_setup_was_cut_is_closed_before_the_room_opens_another() {
    for (stage, cut) in [
        (Stage::InitialConfigured, "session-1"),
        (Stage::Configured, "session-2"),
    ] {
        let (channel, state) = channel(stage);
        *state.held_close.lock().unwrap() = Some(cut.to_owned());
        let (mut stream, _) = turn(&channel, "r1");
        let reading = tokio::spawn(async move { drained(&mut stream).await });
        tokio::time::timeout(PATIENCE, state.reached.notified())
            .await
            .unwrap();
        assert!(channel.cancel(&RoomId::new("r1").unwrap()).await.unwrap());
        reading.await.unwrap();
        tokio::time::timeout(PATIENCE, state.reached.notified())
            .await
            .unwrap();
        // The room has no session, and closing it does not wait for the
        // held close, which no opening holds (Python's `_releases`).
        let room = RoomId::new("r1").unwrap();
        let closing = channel.close_session(&room);
        assert!(
            !tokio::time::timeout(PATIENCE, closing).await.unwrap(),
            "{cut}"
        );
        let opened = state.opened.load(Ordering::SeqCst);
        let (mut next, _) = turn(&channel, "r1");
        let next = tokio::spawn(async move { drained(&mut next).await });
        // The paused clock moves only once no task can: the next turn waits.
        tokio::time::sleep(PATIENCE).await;
        assert_eq!(state.opened.load(Ordering::SeqCst), opened, "{cut}");
        // Closing the room's session now waits for that turn, then closes
        // the session it opened.
        let closing = channel.close_session(&room);
        tokio::pin!(closing);
        assert!(
            tokio::time::timeout(PATIENCE, &mut closing).await.is_err(),
            "{cut}"
        );
        state.resume.notify_one();
        let (next, closed) = tokio::time::timeout(PATIENCE, async { tokio::join!(next, closing) })
            .await
            .unwrap();
        assert!(!next.unwrap().1, "{cut}");
        assert!(closed, "{cut}");
        assert!(state.opened.load(Ordering::SeqCst) > opened, "{cut}");
        channel.close().await;
    }
}

// Python: channels/acp.py::_teardown cancels the rooms' releases, so that
// a close the agent holds does not outlive the channel, whatever its
// connection does with a request it never answers.
#[tokio::test(start_paused = true)]
async fn the_channel_s_close_stops_a_release_whose_close_is_held() {
    let (channel, state) = channel(Stage::InitialConfigured);
    *state.held_close.lock().unwrap() = Some("session-1".to_owned());
    let (mut stream, _) = turn(&channel, "r1");
    let reading = tokio::spawn(async move { drained(&mut stream).await });
    tokio::time::timeout(PATIENCE, state.reached.notified())
        .await
        .unwrap();
    assert!(channel.cancel(&RoomId::new("r1").unwrap()).await.unwrap());
    reading.await.unwrap();
    tokio::time::timeout(PATIENCE, state.reached.notified())
        .await
        .unwrap();
    tokio::time::timeout(PATIENCE, channel.close())
        .await
        .unwrap();
    // The paused clock moves only once no task can: the stopped release ran.
    tokio::time::sleep(PATIENCE).await;
    assert!(state.held_close_ended.load(Ordering::SeqCst));
}
