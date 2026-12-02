//! Public lifecycle observations shared with Python's deferred connection and teardown tests.
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]

use roomkit::model::{ChannelId, ParticipantId, RoomId};
use roomkit::voice::{VoiceConnection, VoiceSessionState};
use roomkit::{
    CreateRoomOptions, HookExecution, HookOptions, HookTrigger, RoomKit, RoomKitOptions,
    SessionStartedEvent,
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    SessionConnection, StartSessionOptions,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

fn channel(
    owned: bool,
) -> (
    RealtimeVoiceChannel,
    Arc<MockRealtimeProvider>,
    Arc<MockRealtimeTransport>,
) {
    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(MockRealtimeTransport::new());
    let options = RealtimeVoiceChannelOptions {
        owns_transport: owned,
        ..Default::default()
    };
    (
        RealtimeVoiceChannel::new(
            ChannelId::new("voice").unwrap(),
            Arc::<MockRealtimeProvider>::clone(&provider),
            Arc::<MockRealtimeTransport>::clone(&transport),
            options,
        )
        .unwrap(),
        provider,
        transport,
    )
}

#[test]
fn registered_and_concrete_views_expose_the_same_realtime_model() {
    let (channel, _, _) = channel(true);
    let kit = RoomKit::new(RoomKitOptions::default());
    assert!(roomkit::hosts_realtime_model(&channel));
    kit.register_channel(channel).unwrap();
    let view = kit.get_channel(&ChannelId::new("voice").unwrap()).unwrap();
    assert!(roomkit::hosts_realtime_model(view.as_ref()));
    assert_eq!(
        view.realtime_model_host()
            .unwrap()
            .get_room_sessions(&room())
            .len(),
        0
    );
}

fn room() -> RoomId {
    RoomId::new("room").unwrap()
}

async fn within<F: Future>(work: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(3), work)
        .await
        .unwrap()
}

fn pending(
    channel: RealtimeVoiceChannel,
) -> (
    oneshot::Sender<VoiceConnection>,
    tokio::task::JoinHandle<Result<Arc<roomkit::voice::VoiceSession>, roomkit::ChannelError>>,
) {
    let (send, receive) = oneshot::channel::<VoiceConnection>();
    let start = tokio::spawn(async move {
        let connection = SessionConnection::Deferred(Box::pin(async move { Ok(receive.await?) }));
        channel
            .start_session(
                room(),
                ParticipantId::new("alice")?,
                connection,
                StartSessionOptions::default(),
            )
            .await
    });
    (send, start)
}

async fn provider_ready(provider: &MockRealtimeProvider) {
    within(async {
        while !provider.calls().iter().any(|call| call.method == "connect") {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

// Python: test_realtime_deferred_connection.py::test_join_overlaps_setup_but_publishes_only_when_both_ready.
#[tokio::test]
async fn a_deferred_join_publishes_only_after_the_transport_is_ready() {
    let (channel, provider, transport) = channel(true);
    let (connection, start) = pending(channel.clone());
    provider_ready(&provider).await;
    assert_eq!(channel.get_room_sessions(&room()), []);
    assert_eq!(transport.calls(), []);
    connection.send(Arc::new(42)).unwrap();
    let session = within(start).await.unwrap().unwrap();
    assert_eq!(session.state(), VoiceSessionState::Active);
    assert_eq!(channel.get_room_sessions(&room()), [Arc::clone(&session)]);
    within(channel.close()).await;
    assert_eq!(session.state(), VoiceSessionState::Ended);
    assert_eq!(
        transport
            .calls()
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        [
            "accept",
            "send_message",
            "send_message",
            "disconnect",
            "close"
        ]
    );
}

// Python: test_realtime_deferred_connection.py::test_abandoned_preparation_releases_both_branches.
#[tokio::test]
async fn closing_a_deferred_join_cancels_the_handle_and_disconnects_both_ends() {
    let (channel, provider, transport) = channel(false);
    let (connection, start) = pending(channel.clone());
    provider_ready(&provider).await;
    within(channel.close()).await;
    assert!(within(start).await.unwrap().is_err());
    assert!(connection.is_closed());
    assert_eq!(channel.get_room_sessions(&room()), []);
    assert_eq!(
        transport
            .calls()
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        ["disconnect"]
    );
    assert_eq!(
        provider
            .calls()
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        ["connect", "disconnect", "close"]
    );
}

// Python: test_realtime_session_teardown.py::test_concurrent_end_session_calls_share_one_teardown.
#[tokio::test]
async fn the_remote_hangup_and_local_callers_share_one_teardown() {
    let (channel, provider, transport) = channel(true);
    let session = channel
        .start_session(
            room(),
            ParticipantId::new("alice").unwrap(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap();
    transport.simulate_client_disconnect(&session);
    within(async {
        tokio::join!(
            channel.end_session(&session),
            channel.close(),
            channel.close()
        );
    })
    .await;
    assert_eq!(session.state(), VoiceSessionState::Ended);
    assert_eq!(
        provider
            .calls()
            .iter()
            .filter(|call| call.method == "disconnect")
            .count(),
        1
    );
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|call| call.method == "disconnect")
            .count(),
        1
    );
    assert!(channel.session_rooms().is_empty());
}

// Python: _release_disconnected_session and test_realtime_session_teardown.py's reentrant end.
#[tokio::test]
async fn the_ended_event_handler_can_end_its_own_session() {
    let (channel, _, _) = channel(true);
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        ..Default::default()
    })
    .await
    .unwrap();
    let (started, mut hooks) = tokio::sync::mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnSessionStarted,
        move |event: SessionStartedEvent, _| {
            started.send(event).unwrap();
            async {}
        },
        HookOptions {
            name: "observed_session".into(),
            execution: HookExecution::Async,
            ..Default::default()
        },
    )
    .unwrap();
    let session = channel
        .start_session(
            room(),
            ParticipantId::new("alice").unwrap(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap();
    let hook = within(hooks.recv()).await.unwrap();
    assert!(Arc::ptr_eq(&session, &hook.session.unwrap()));
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = Arc::clone(&observed);
    let (closing, ended) = (channel.clone(), Arc::clone(&session));
    kit.on("voice_session_ended", move |event| {
        let (channel, session, record) = (closing.clone(), Arc::clone(&ended), Arc::clone(&record));
        async move {
            channel.end_session(&session).await;
            record.lock().unwrap().push(event);
        }
    })
    .unwrap();
    within(channel.end_session(&session)).await;
    let events = observed.lock().unwrap().clone();
    assert_eq!(events.len(), 1);
    let event = events.first().unwrap();
    assert_eq!(
        event
            .data
            .get("session_id")
            .and_then(serde_json::Value::as_str),
        Some(session.id.as_str())
    );
    assert_eq!(event.data.len(), 3);
    within(kit.close()).await.unwrap();
}
