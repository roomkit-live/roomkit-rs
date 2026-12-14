//! Model sessions are scoped to the bot, even when the provider ends one first.
use super::{Meeting, Service};
use roomkit::{
    ConferenceChannelOptions, ConferenceTrack, RoomKitOptions, TrackKind,
    model::ParticipantId,
    voice::{AudioFrame, AudioFrameOptions, VoiceSession, VoiceSessionState},
};
use roomkit_realtime::{
    ConferenceRealtimeConfig, MockRealtimeProvider, MockRealtimeProviderOptions,
};
use std::sync::Arc;

async fn meeting(mut service: Service) -> (Meeting, Arc<MockRealtimeProvider>) {
    let provider = Arc::new(MockRealtimeProvider::new(
        MockRealtimeProviderOptions::default(),
    ));
    service.catch_up = true;
    let config = ConferenceRealtimeConfig::new(Arc::<MockRealtimeProvider>::clone(&provider));
    let options = ConferenceChannelOptions {
        realtime: Some(Arc::new(config)),
        ..Default::default()
    };
    let m = Meeting::configured(service, RoomKitOptions::default(), options).await;
    m.channel.ensure_bot(&m.room).await.unwrap();
    roomkit::testing::idle(&m.kit).await;
    (m, provider)
}

async fn send_window(m: &Meeting) {
    let track = ConferenceTrack::new(
        "mic".into(),
        m.room.clone(),
        ParticipantId::new("guest").unwrap(),
        TrackKind::Audio,
    );
    let frame = AudioFrame::new(vec![1; 640].into(), AudioFrameOptions::default()).unwrap();
    m.service.track_audio.get().unwrap()(track, frame)
        .await
        .unwrap();
    m.channel.active_lanes().get("mic").unwrap().drain().await;
    roomkit::testing::drain_conference_mix(&m.channel).await;
}

async fn feed(m: &Meeting) -> Arc<VoiceSession> {
    send_window(m).await;
    m.channel.get_room_sessions(&m.room).pop().unwrap()
}

#[tokio::test(start_paused = true)]
async fn reconnecting_after_a_failed_binding_check_ends_the_old_utterance() {
    use roomkit::{Channel, ConversationStore};
    let (m, provider) = meeting(Service::default()).await;
    let first = feed(&m).await;
    provider.simulate_response_start(&first).await.unwrap();
    provider
        .simulate_audio(&first, vec![2; 960].into())
        .await
        .unwrap();
    roomkit::testing::drain_conference_model(&m.channel, &m.room).await;
    first.set_state(VoiceSessionState::Ended).unwrap();
    provider.simulate_error(&first, "unavailable", "disconnected");
    assert_eq!(m.channel.get_room_sessions(&m.room).len(), 0);
    // The first reconnect attempt cannot see the binding. The same
    // attachment is available again at the next retry.
    let id = m.channel.channel_id();
    let store = m.kit.store();
    let binding = store.get_binding(&m.room, &id).await.unwrap().unwrap();
    assert!(store.remove_binding(&m.room, &id).await.unwrap());
    send_window(&m).await;
    assert_eq!(m.channel.get_room_sessions(&m.room).len(), 0);
    store.add_binding(binding).await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    let second = feed(&m).await;
    assert_ne!(first.id, second.id);
    assert_eq!(published(&m), [false, true]);
    assert_eq!(provider.sent_audio().last().unwrap().0, second.id);
    m.kit.close().await.unwrap();
}

#[tokio::test]
async fn unplugging_mid_answer_ends_the_utterance_on_the_retained_bot() {
    let (m, provider) = meeting(Service::default()).await;
    m.channel
        .plug_stt(
            Arc::new(super::media::Listener),
            roomkit::conference::PlugSttOptions::default(),
        )
        .await
        .unwrap();
    let session = feed(&m).await;
    provider.simulate_response_start(&session).await.unwrap();
    provider
        .simulate_audio(&session, vec![2; 960].into())
        .await
        .unwrap();
    roomkit::testing::drain_conference_model(&m.channel, &m.room).await;
    m.channel.unplug_realtime().await;
    let published = published(&m);
    assert_eq!(published, [false, true]);
    assert!(m.channel.active_lanes().contains_key("mic"));
    m.channel.unplug_stt().await;
    m.kit.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_a_final_chunk_already_in_flight_on_unplug() {
    use tokio::sync::Notify;
    let mut service = Service::default();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let gate = Arc::clone(&resume);
    let signal = Arc::clone(&entered);
    service.hold = Some(Arc::new(move |_| {
        signal.notify_one();
        Box::pin(Arc::clone(&gate).notified_owned())
    }));
    let (m, provider) = meeting(service).await;
    let session = feed(&m).await;
    provider.simulate_response_start(&session).await.unwrap();
    provider
        .simulate_audio(&session, vec![2; 960].into())
        .await
        .unwrap();
    roomkit::testing::drain_conference_model(&m.channel, &m.room).await;
    let fault = serde_json::json!({"method":"publish_audio","gate":"finish"});
    m.service
        .faults
        .lock()
        .unwrap()
        .push(serde_json::from_value(fault).unwrap());
    tokio::join!(m.channel.unplug_realtime(), async {
        entered.notified().await;
        let close = m.channel.close();
        tokio::pin!(close);
        let delay = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(delay, &mut close).await.is_err());
        assert!(
            !m.service
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|c| c["call"] == "leave")
        );
        resume.notify_one();
        close.await.unwrap();
    });
    assert_eq!(published(&m), [false, true]);
    m.kit.close().await.unwrap();
}

fn published(m: &Meeting) -> Vec<bool> {
    m.service
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["call"] == "publish_audio")
        .map(|c| c["is_final"] == true)
        .collect()
}
