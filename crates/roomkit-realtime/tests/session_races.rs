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

#[path = "session_races/accept.rs"]
mod accept;
#[path = "session_races/reasoning.rs"]
mod reasoning;
#[path = "session_races/text.rs"]
mod text;
#[path = "session_races/tool_hooks.rs"]
mod tool_hooks;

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

#[tokio::test]
async fn live_binding_changes_control_the_client_microphone() {
    let (kit, channel, provider, transport) = setup().await;
    let id = ChannelId::new("rt").unwrap();
    kit.attach_channel(&room(), &id, roomkit::AttachChannelOptions::default())
        .await
        .unwrap();
    let s = start(&channel).await.unwrap();
    let frame = bytes::Bytes::from_static(b"ab");
    kit.mute(&room(), &id, roomkit::MuteOptions::default())
        .await
        .unwrap();
    transport
        .simulate_client_audio(&s, frame.clone())
        .await
        .unwrap();
    assert_eq!(provider.sent_audio(), []);
    kit.unmute(&room(), &id, roomkit::UnmuteOptions::default())
        .await
        .unwrap();
    kit.set_access(
        &room(),
        &id,
        roomkit::model::Access::ReadOnly,
        roomkit::SetAccessOptions::default(),
    )
    .await
    .unwrap();
    transport
        .simulate_client_audio(&s, frame.clone())
        .await
        .unwrap();
    assert_eq!(provider.sent_audio(), []);
    kit.set_access(
        &room(),
        &id,
        roomkit::model::Access::ReadWrite,
        roomkit::SetAccessOptions::default(),
    )
    .await
    .unwrap();
    transport
        .simulate_client_audio(&s, frame.clone())
        .await
        .unwrap();
    assert_eq!(provider.sent_audio(), [(s.id.clone(), frame.clone())]);
    kit.mute_output(&room(), &id, roomkit::MuteOutputOptions::default())
        .await
        .unwrap();
    provider.simulate_audio(&s, frame.clone()).await.unwrap();
    channel.drain_media(&s).await;
    assert_eq!(transport.sent_audio(), []);
    kit.unmute_output(&room(), &id, roomkit::UnmuteOutputOptions::default())
        .await
        .unwrap();
    provider.simulate_audio(&s, frame.clone()).await.unwrap();
    channel.drain_media(&s).await;
    assert_eq!(transport.sent_audio(), [(s.id.clone(), frame)]);
    kit.close().await.unwrap();
}

#[tokio::test]
async fn only_the_first_user_final_after_an_actual_interruption_is_marked() {
    use roomkit_realtime::{
        RealtimeTranscriptionEvent, SimulateTranscriptionOptions, TranscriptionRole,
    };
    let (kit, channel, provider, _) = setup().await;
    let id = ChannelId::new("rt").unwrap();
    kit.attach_channel(&room(), &id, roomkit::AttachChannelOptions::default())
        .await
        .unwrap();
    let (send, mut rx) = mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnTranscription,
        move |e: RealtimeTranscriptionEvent, _| {
            send.send(e.was_barge_in).unwrap();
            std::future::ready(Ok(roomkit::model::HookResult::allow(
                roomkit::model::hook::AllowOptions::default(),
            )))
        },
        HookOptions::default(),
    )
    .unwrap();
    let s = start(&channel).await.unwrap();
    let frame = bytes::Bytes::from_static(b"ab");
    provider.simulate_response_start(&s).await.unwrap();
    provider.simulate_audio(&s, frame.clone()).await.unwrap();
    provider.simulate_response_end(&s).await.unwrap();
    channel
        .wait_idle(&room(), &roomkit_realtime::WaitIdleOptions::default())
        .await
        .unwrap();
    provider.simulate_speech_start(&s).await.unwrap();
    let user = SimulateTranscriptionOptions {
        role: TranscriptionRole::User,
        is_final: true,
    };
    provider
        .simulate_transcription(&s, "one", user)
        .await
        .unwrap();
    assert_eq!(within(rx.recv()).await, Some(false));
    provider.simulate_speech_end(&s).await.unwrap();
    provider.simulate_response_start(&s).await.unwrap();
    provider.simulate_audio(&s, frame).await.unwrap();
    provider.simulate_speech_start(&s).await.unwrap();
    provider
        .simulate_transcription(&s, "assistant", SimulateTranscriptionOptions::default())
        .await
        .unwrap();
    provider
        .simulate_transcription(&s, "two", user)
        .await
        .unwrap();
    provider
        .simulate_transcription(&s, "three", user)
        .await
        .unwrap();
    assert_eq!(within(rx.recv()).await, Some(false));
    assert_eq!(within(rx.recv()).await, Some(true));
    assert_eq!(within(rx.recv()).await, Some(false));
    kit.close().await.unwrap();
}

#[tokio::test]
async fn closing_from_a_transcript_hook_drains_words_received_during_the_hook() {
    use roomkit_realtime::{RealtimeTranscriptionEvent, SimulateTranscriptionOptions};
    let (kit, channel, provider, transport) = setup().await;
    let id = ChannelId::new("rt").unwrap();
    kit.attach_channel(&room(), &id, roomkit::AttachChannelOptions::default())
        .await
        .unwrap();
    let session = start(&channel).await.unwrap();
    let release = Arc::new(Notify::new());
    let (entered, mut waiting) = mpsc::unbounded_channel();
    let closing = channel.clone();
    let gate = Arc::clone(&release);
    kit.hook(
        HookTrigger::OnTranscription,
        move |e: RealtimeTranscriptionEvent, _| {
            let (closing, gate, entered) = (closing.clone(), Arc::clone(&gate), entered.clone());
            async move {
                if e.text == "one" {
                    entered.send(()).unwrap();
                    gate.notified().await;
                    closing
                        .reconfigure_session(
                            &e.session,
                            &roomkit_realtime::ReconfigureSessionOptions::default(),
                        )
                        .await
                        .unwrap();
                    closing.end_session(&e.session).await;
                }
                Ok(roomkit::model::HookResult::allow(
                    roomkit::model::hook::AllowOptions::default(),
                ))
            }
        },
        HookOptions::default(),
    )
    .unwrap();
    provider
        .simulate_transcription(&session, "one", SimulateTranscriptionOptions::default())
        .await
        .unwrap();
    within(waiting.recv()).await.unwrap();
    provider
        .simulate_transcription(&session, "two", SimulateTranscriptionOptions::default())
        .await
        .unwrap();
    let external = channel.clone();
    let s = Arc::clone(&session);
    let close = tokio::spawn(async move {
        external.end_session(&s).await;
    });
    within(async {
        while !provider.calls().iter().any(|c| c.method == "disconnect") {
            tokio::task::yield_now().await;
        }
    })
    .await;
    release.notify_one();
    within(close).await.unwrap();
    let words: Vec<_> = transport
        .sent_messages()
        .into_iter()
        .filter_map(|(_, m)| m.get("text")?.as_str().map(str::to_owned))
        .collect();
    assert_eq!(words, ["one", "two"]);
    kit.close().await.unwrap();
}

// Python: tests/test_realtime_voice.py::test_a_session_connected_again_as_its_loss_is_told
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_connected_again_as_its_loss_is_told() {
    use roomkit_realtime::{ConnectOptions, RealtimeVoiceProvider};
    for immediate in [true, false] {
        let (kit, channel, provider, transport) = setup().await;
        let session = start(&channel).await.unwrap();
        provider.disconnect(&session).await.unwrap();
        if immediate {
            // Hold the second subscriber while another runtime worker is free
            // to run teardown. The notification is still in progress.
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let entered = std::sync::Mutex::new(Some(entered));
            let resume = Arc::new(std::sync::Barrier::new(2));
            let gate = Arc::clone(&resume);
            provider.on_error(Arc::new(move |s, _, _| {
                entered.lock().unwrap().take().unwrap().send(()).unwrap();
                gate.wait();
                s.renegotiate();
            }));
            let device = Arc::clone(&provider);
            let lost = Arc::clone(&session);
            let notifying = tokio::task::spawn_blocking(move || {
                device.simulate_error(&lost, "closed", "peer closed");
            });
            waiting.await.unwrap();
            tokio::time::sleep(Duration::from_millis(30)).await;
            resume.wait();
            notifying.await.unwrap();
        } else {
            provider.simulate_error(&session, "closed", "peer closed");
        }
        if !immediate {
            within(async {
                while !transport.calls().iter().any(|c| c.method == "disconnect") {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            session.renegotiate();
        }
        provider
            .connect(Arc::clone(&session), &ConnectOptions::default())
            .await
            .unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            channel.get_room_sessions(&room()).len(),
            usize::from(immediate)
        );
        assert_eq!(
            transport
                .calls()
                .iter()
                .filter(|c| c.method == "disconnect")
                .count(),
            usize::from(!immediate)
        );
        if immediate {
            channel.end_session(&session).await;
        } else {
            provider.disconnect(&session).await.unwrap();
        }
        kit.close().await.unwrap();
    }
}
