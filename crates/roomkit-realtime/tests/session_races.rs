//! Teardown ownership and admission under concurrent framework callbacks (§12.4).
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]
use roomkit::model::{ChannelId, Participant, ParticipantId, RoomId};
use roomkit::voice::VoiceSessionState;
use roomkit::{
    ConversationStore, CreateRoomOptions, HookExecution, HookOptions, HookTrigger, RoomKit,
    RoomKitOptions, SessionStartedEvent,
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    StartSessionOptions,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

async fn setup() -> (
    RoomKit,
    RealtimeVoiceChannel,
    Arc<MockRealtimeProvider>,
    Arc<MockRealtimeTransport>,
) {
    let kit = RoomKit::new(RoomKitOptions::default());
    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(MockRealtimeTransport::new());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        ..Default::default()
    })
    .await
    .unwrap();
    (kit, channel, provider, transport)
}
fn room() -> RoomId {
    RoomId::new("room").unwrap()
}
fn alice() -> ParticipantId {
    ParticipantId::new("alice").unwrap()
}
async fn start(
    channel: &RealtimeVoiceChannel,
) -> Result<Arc<roomkit::voice::VoiceSession>, roomkit::ChannelError> {
    channel
        .start_session(
            room(),
            alice(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
}
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .unwrap()
}

// Python: tests/test_realtime_deferred_connection.py::test_fatal_provider_error_during_start_hook_has_one_cleanup_owner.
#[tokio::test]
async fn a_provider_failure_while_the_ready_hook_waits_refuses_the_start() {
    let (kit, channel, provider, transport) = setup().await;
    let (entered, mut hook) = mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnSessionStarted,
        move |event: SessionStartedEvent, _| {
            entered.send(event.session.unwrap()).unwrap();
            std::future::pending::<()>()
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )
    .unwrap();
    let opening = channel.clone();
    let attempt = tokio::spawn(async move { start(&opening).await });
    let session = within(hook.recv()).await.unwrap();
    session.set_state(VoiceSessionState::Ended).unwrap();
    let device = Arc::clone(&provider);
    std::thread::spawn(move || {
        device.simulate_error(&session, "closed", "provider closed during startup");
    })
    .join()
    .unwrap();
    let error = within(attempt).await.unwrap().unwrap_err();
    assert!(error.to_string().contains("provider closed during startup"));
    assert_eq!(channel.get_room_sessions(&room()), []);
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|c| c.method == "disconnect")
            .count(),
        1
    );
    assert_eq!(
        provider
            .calls()
            .iter()
            .filter(|c| c.method == "disconnect")
            .count(),
        1
    );
    within(kit.close()).await.unwrap();
}

#[tokio::test]
async fn independent_callers_join_the_ended_handler_while_it_waits() {
    let (kit, channel, _, _) = setup().await;
    let session = start(&channel).await.unwrap();
    let release = Arc::new(Notify::new());
    let (entered, mut called) = mpsc::unbounded_channel();
    let gate = Arc::clone(&release);
    let reentrant = channel.clone();
    kit.on("voice_session_ended", move |_| {
        let gate = Arc::clone(&gate);
        let (entered, closing) = (entered.clone(), reentrant.clone());
        async move {
            closing.close().await;
            entered.send(()).unwrap();
            gate.notified().await;
        }
    })
    .unwrap();
    let (ending, active) = (channel.clone(), Arc::clone(&session));
    let owner = tokio::spawn(async move {
        ending.end_session(&active).await;
    });
    within(called.recv()).await.unwrap();
    let mut joiner = Box::pin(channel.end_session(&session));
    let mut closing = Box::pin(channel.close());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut joiner)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut closing)
            .await
            .is_err()
    );
    release.notify_one();
    within(async {
        tokio::join!(joiner, closing);
        owner.await.unwrap();
    })
    .await;
    within(kit.close()).await.unwrap();
}

#[tokio::test]
async fn the_session_records_the_channel_that_reached_an_existing_participant() {
    let (kit, channel, _, _) = setup().await;
    let first = ChannelId::new("sms").unwrap();
    kit.store()
        .add_participant(Participant::new(alice(), room(), first.clone()))
        .await
        .unwrap();
    let session = start(&channel).await.unwrap();
    let participant = kit
        .store()
        .get_participant(&room(), &alice())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        participant.connected_via,
        [first, session.channel_id.clone()]
    );
    within(kit.close()).await.unwrap();
}
