//! Admission to session recording is independent from room-wide consent.
use super::*;
use roomkit::voice::{AudioFormat, AudioPipelineContract};

#[tokio::test]
async fn immediate_replay_without_a_listener_is_recorded_from_the_first_frame() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let facts = roomkit::testing::EventTap::on(&kit, &["recording_started", "recording_stopped"]);
    let stages = Arc::new(Stages::default());
    let (channel, transport) = recording(&kit, Arc::clone(&stages)).await;
    let session = start(&channel, Metadata::new()).await;
    transport
        .simulate_client_audio(&session, pcm([3000; 320]))
        .await
        .unwrap();
    assert_eq!(stages.frames.load(Ordering::SeqCst), 1);
    channel.end_session(&session).await;
    tokio::time::timeout(
        Duration::from_secs(3),
        facts.wait_for(|e| e.r#type == "recording_stopped"),
    )
    .await
    .unwrap();
    assert_eq!(facts.types(), ["recording_started", "recording_stopped"]);
    kit.close().await.unwrap();
}

#[tokio::test]
async fn a_session_recorder_never_hears_the_tail_of_an_unapproved_frame() {
    let (kit, mut events) = hooked();
    let facts = roomkit::testing::EventTap::on(&kit, &["recording_started"]);
    let release = pause_start(&kit);
    let stages = Arc::new(Stages::default());
    let (channel, _, transport) = peers(RealtimeVoiceChannelOptions {
        transport_sample_rate: Some(48_000),
        pipeline: Some(AudioPipelineConfig {
            recorder: Some(Arc::<Stages>::clone(&stages)),
            recording_config: Some(RecordingConfig::default()),
            contract: Some(AudioPipelineContract {
                transport_inbound_format: AudioFormat {
                    sample_rate: 48_000,
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    attach(&kit, &channel).await;
    let session = start(&channel, Metadata::new()).await;
    assert_eq!(next_event(&mut events).await.1, "capture");
    transport
        .simulate_client_audio(&session, pcm([3000; 960]))
        .await
        .unwrap();
    assert_eq!(stages.frames.load(Ordering::SeqCst), 0);
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(3), facts.wait_for(|_| true))
        .await
        .unwrap();
    transport
        .simulate_client_audio(&session, pcm([0; 960]))
        .await
        .unwrap();
    assert_eq!(stages.frames.load(Ordering::SeqCst), 1);
    assert!(!stages.nonzero.load(Ordering::SeqCst));
    kit.close().await.unwrap();
}
