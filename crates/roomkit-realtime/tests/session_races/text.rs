//! Voice text injection during lifecycle changes and hook callbacks.
use super::{setup, start, within};
use roomkit::{HookExecution, HookOptions, HookTrigger, voice::VoiceSessionState};
use roomkit_realtime::SessionInjectTextOptions;
use std::sync::Arc;
use tokio::sync::{Notify, mpsc};

// Python: tests/test_runtime_mark_copies.py::test_a_realtime_injection_holds_no_copy
#[tokio::test]
async fn a_realtime_injection_holds_no_copy() {
    use roomkit_core::rules::transcript::{mark_instruction, without_mark_copies};
    let (kit, channel, provider, _) = setup().await;
    let session = start(&channel).await.unwrap();
    let copied = mark_instruction("Continue.");
    channel
        .inject_text(&session, &copied, &SessionInjectTextOptions::default())
        .await
        .unwrap();
    let clean = without_mark_copies(&copied);
    assert_ne!(clean, copied);
    assert_eq!(
        provider.injected_texts(),
        [(session.id.clone(), clean, "user".into())]
    );
    kit.close().await.unwrap();
}

// Python: tests/test_realtime_host_parity.py::test_a_direct_injection_returns_while_its_observer_is_held
#[tokio::test]
async fn a_direct_injection_returns_while_its_observer_is_held() {
    let (kit, channel, provider, _) = setup().await;
    let session = start(&channel).await.unwrap();
    let (entered, mut events) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let hold = Arc::clone(&release);
    kit.hook(
        HookTrigger::OnRealtimeTextInjected,
        move |event: roomkit::model::RoomEvent, _| {
            let hold = Arc::clone(&hold);
            entered.send(event).unwrap();
            async move {
                hold.notified().await;
            }
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )
    .unwrap();
    let options = SessionInjectTextOptions {
        role: "system".into(),
        ..Default::default()
    };
    let sent = within(channel.inject_text(&session, "Welcome", &options))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sent.status, roomkit_realtime::InjectionStatus::Sent);
    let event = within(events.recv()).await.unwrap();
    assert_eq!(
        event.source.participant_id.as_ref(),
        Some(&session.participant_id)
    );
    assert_eq!(
        event.metadata.get("session_id"),
        Some(&serde_json::json!(session.id))
    );
    assert_eq!(
        event.metadata.get("injected_role"),
        Some(&serde_json::json!("system"))
    );
    assert!(!event.metadata.contains_key("injected_from"));
    assert_eq!(
        provider.injected_texts(),
        [(session.id.clone(), "Welcome".into(), "system".into())]
    );
    release.notify_one();
    kit.close().await.unwrap();
}

// Python: tests/test_realtime_host_parity.py::test_a_broadcast_is_announced_as_the_injection_it_is
#[tokio::test]
async fn a_broadcast_announces_which_event_entered_the_session() {
    use roomkit::Channel;
    use roomkit::model::{
        ChannelBinding, ChannelId, ChannelType, EventSource, Room, RoomContext, RoomEvent,
        TextContent,
    };
    let (kit, channel, provider, _) = setup().await;
    let session = start(&channel).await.unwrap();
    let (heard, mut events) = mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnRealtimeTextInjected,
        move |event: RoomEvent, _| {
            heard.send(event).unwrap();
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..HookOptions::default()
        },
    )
    .unwrap();
    let source = EventSource::new(ChannelId::new("src").unwrap(), ChannelType::SMS);
    let mut broadcast = RoomEvent::new(super::room(), source, TextContent::new("hello"));
    broadcast.id = "evt_source".parse().unwrap();
    let binding = ChannelBinding::new(channel.channel_id(), super::room(), channel.channel_type());
    channel
        .on_event(
            broadcast,
            binding,
            RoomContext::new(Room::new(super::room())),
        )
        .await
        .unwrap();
    let event = within(events.recv()).await.unwrap();
    assert_eq!(event.source.channel_id, channel.channel_id());
    assert_eq!(
        serde_json::json!(event.metadata),
        serde_json::json!({
            "injected_role": "user", "session_id": session.id,
            "injected_from": {"channel_id": "src", "event_id": "evt_source"}
        })
    );
    assert_eq!(
        provider.injected_texts(),
        [(session.id.clone(), "@src: “hello”".into(), "user".into())]
    );
    kit.close().await.unwrap();
}

// Python: tests/test_realtime_host_parity.py::test_an_injection_into_an_ended_session_is_not_sent
#[tokio::test]
async fn an_injection_into_an_ended_session_is_not_sent() {
    let (kit, channel, provider, _) = setup().await;
    let session = start(&channel).await.unwrap();
    session.set_state(VoiceSessionState::Ended).unwrap();
    for retained in [true, false] {
        if !retained {
            channel.end_session(&session).await;
        }
        let result = channel
            .inject_text(&session, "late", &SessionInjectTextOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.status, roomkit_realtime::InjectionStatus::NotSent);
        assert_eq!(result.reason.as_deref(), Some("realtime_session_gone"));
    }
    assert_eq!(provider.injected_texts(), []);
    kit.close().await.unwrap();
}
