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

async fn meeting() -> (Meeting, Arc<MockRealtimeProvider>) {
    let provider = Arc::new(MockRealtimeProvider::new(
        MockRealtimeProviderOptions::default(),
    ));
    let mut service = Service::default();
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

async fn feed(m: &Meeting) -> Arc<VoiceSession> {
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
    m.channel.get_room_sessions(&m.room).pop().unwrap()
}

#[tokio::test]
async fn the_next_window_reconnects_a_model_ended_by_the_provider() {
    let (m, provider) = meeting().await;
    let first = feed(&m).await;
    first.set_state(VoiceSessionState::Ended).unwrap();
    provider.simulate_error(&first, "unavailable", "disconnected");
    assert_eq!(m.channel.get_room_sessions(&m.room).len(), 0);
    let second = feed(&m).await;
    assert_ne!(first.id, second.id);
    assert_eq!(provider.sent_audio().last().unwrap().0, second.id);
    m.kit.close().await.unwrap();
}

#[tokio::test]
async fn unplugging_mid_answer_ends_the_utterance_on_the_retained_bot() {
    let (m, provider) = meeting().await;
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
    let published: Vec<_> = m
        .service
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["call"] == "publish_audio")
        .map(|c| c["is_final"] == true)
        .collect();
    assert_eq!(published, [false, true]);
    assert!(m.channel.active_lanes().contains_key("mic"));
    m.channel.unplug_stt().await;
    m.kit.close().await.unwrap();
}
