use roomkit::{
    ChannelError,
    conference::*,
    model::{ParticipantId, RoomId},
    video::{VideoFrame, VideoFrameOptions},
    voice::AudioChunk,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

// Python: tests/conference/test_mock_backend.py::TestSelectiveSubscription::test_subscribed_track_delivers
// Python: tests/conference/test_mock_backend.py::TestSelectiveSubscription::test_video_obeys_the_same_rule
#[tokio::test]
async fn selective_delivery_uses_the_negotiated_format() -> Result<(), ChannelError> {
    let mock = MockConferenceBackend::default();
    let room = RoomId::new("r")?;
    let alice = ParticipantId::new("alice")?;
    let bot = mock
        .join_as_bot(&room, "test", ConferenceGrants::default())
        .await?;
    let count = Arc::new(AtomicUsize::new(0));
    let sink = Arc::clone(&count);
    mock.on_track_audio(Arc::new(move |_, _| {
        sink.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }));
    let format = MockTrackFormat {
        sample_rate: 8000,
        sample_width: 1,
        channels: 2,
    };
    let track = mock
        .simulate_track_published(
            &room,
            &alice,
            SimulateTrackPublishedOptions {
                audio_format: Some(format),
                ..Default::default()
            },
        )
        .await?;
    let mut frame = mock.frame_for(&track, FrameForOptions::default())?;
    assert_eq!(frame.data.len(), 320);
    assert!(!mock.simulate_audio(&track, &frame).await?);
    mock.subscribe_track(&bot, &track.id).await?;
    assert!(mock.simulate_audio(&track, &frame).await?);
    frame.channels = 1;
    assert!(mock.simulate_audio(&track, &frame).await.is_err());
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(mock.deliveries().len(), 1);
    mock.simulate_track_unpublished(&track.id).await;
    assert!(mock.subscriptions().is_empty());
    let camera = mock
        .simulate_track_published(
            &room,
            &alice,
            SimulateTrackPublishedOptions {
                kind: TrackKind::Video,
                ..Default::default()
            },
        )
        .await?;
    let image = VideoFrame::new(vec![1].into(), VideoFrameOptions::default())?;
    assert!(!mock.simulate_video(&camera, &image).await);
    mock.subscribe_track(&bot, &camera.id).await?;
    assert!(mock.simulate_video(&camera, &image).await);
    assert_eq!(mock.dropped_frames(), [track.id, camera.id]);
    Ok(())
}

// Python: tests/conference/test_mock_injection.py::test_times_retires_the_fault
#[tokio::test]
async fn a_failed_attempt_is_observable_and_recoverable() -> Result<(), ChannelError> {
    let mock = MockConferenceBackend::default();
    assert!(mock.fail("track_video", FailOptions::default()).is_err());
    assert!(mock.delay("bad", 0.1).is_err());
    mock.fail(
        "join_as_bot",
        FailOptions {
            times: Some(1),
            error: None,
        },
    )?;
    let room = RoomId::new("r")?;
    assert!(
        mock.join_as_bot(&room, "test", ConferenceGrants::default())
            .await
            .is_err()
    );
    let bot = mock
        .join_as_bot(&room, "test", ConferenceGrants::default())
        .await?;
    assert_eq!(mock.calls().len(), 2);
    let mut chunk = AudioChunk::new(b"ab".as_slice().into());
    chunk.is_final = false;
    mock.publish_audio(&bot, chunk.clone()).await?;
    mock.stop_playback(&bot).await?;
    chunk.data = bytes::Bytes::new();
    chunk.is_final = true;
    mock.publish_audio(&bot, chunk).await?;
    let utterances = mock.utterances_for(&bot);
    assert_eq!(utterances.len(), 1);
    assert!(utterances[0].complete);
    assert_eq!(utterances[0].data(), b"ab");
    mock.simulate_bot_disconnected(&bot, SimulateBotDisconnectedOptions::default())
        .await;
    assert!(mock.subscribe_track(&bot, "audio").await.is_err());
    Ok(())
}

#[tokio::test]
async fn mint_does_not_assert_participant_attributes_and_video_needs_raw_pixels()
-> Result<(), ChannelError> {
    let mock = MockConferenceBackend::new(MockConferenceBackendOptions {
        capabilities: ConferenceCapability::VIDEO_PUBLISH,
    });
    let room = RoomId::new("r")?;
    let id = ParticipantId::new("alice")?;
    let grants = ConferenceGrants::default();
    mock.mint_access(
        &room,
        &id,
        grants,
        BackendMintAccessOptions {
            display_name: None,
            attributes: Some([("tag".into(), "token".into())].into()),
        },
    )
    .await?;
    assert_eq!(mock.list_participants(&room).await?, vec![]);
    let participant = mock
        .simulate_participant_joined(&room, &id, SimulateParticipantJoinedOptions::default())
        .await;
    assert_eq!(
        participant.metadata.get("tag"),
        Some(&serde_json::json!("token"))
    );
    assert_eq!(
        participant.asserted_metadata,
        Some(roomkit::model::Metadata::new())
    );
    let bot = mock.join_as_bot(&room, "test", grants).await?;
    let raw = VideoFrame::new(
        vec![0; 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            ..Default::default()
        },
    )?;
    mock.publish_video(&bot, raw).await?;
    let encoded = VideoFrame::new(vec![0].into(), VideoFrameOptions::default())?;
    assert!(mock.publish_video(&bot, encoded).await.is_err());
    assert_eq!(mock.published_video().len(), 1);
    Ok(())
}
