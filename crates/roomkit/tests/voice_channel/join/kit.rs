//! Compatibility entry points share the kit's admission and shutdown.
use super::*;

// Python: tests/test_voice.py::test_connect_voice_creates_session, test_disconnect_voice,
// tests/test_session_started.py::test_connect_voice_auto_greet_deprecated.
#[tokio::test]
#[expect(
    deprecated,
    reason = "the compatibility calls are the subject of this test"
)]
async fn compatibility_calls_follow_the_same_binding_and_transport() -> Result<(), ChannelError> {
    let calls = Arc::new(Calls::default());
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<Calls>::clone(&calls)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    kit.attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let participant = ParticipantId::new("alice")?;
    calls.resume.notify_one();
    let session = kit
        .connect_voice(
            &room,
            &participant,
            &id,
            roomkit::ConnectVoiceOptions {
                auto_greet: true,
                metadata: Some(roomkit::model::Metadata::from_iter([(
                    "locale".into(),
                    json!("fr"),
                )])),
            },
        )
        .await?;
    assert_eq!(session.participant_id, participant);
    assert_eq!(session.metadata.lock().unwrap()["locale"], "fr");
    assert!(voice.bound_input(&session).is_some());
    kit.disconnect_voice(&session).await?;
    tokio::time::timeout(Duration::from_secs(2), calls.disconnected.notified()).await?;
    assert!(voice.bound_input(&session).is_none());

    let pushed = Arc::new(VoiceSession::new(
        "incoming".into(),
        room.clone(),
        participant,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    kit.bind_voice_session(Arc::clone(&pushed), &room, &id)
        .await?;
    assert!(voice.bound_input(&pushed).is_some());
    kit.leave(&pushed).await?;
    assert!(voice.bound_input(&pushed).is_none());
    kit.close().await?;
    Ok(())
}

// Python: tests/test_voice.py::test_connect_voice_without_backend_raises,
// test_disconnect_voice_without_channel_is_noop.
#[tokio::test]
#[expect(deprecated, reason = "exercise the compatibility entry point")]
async fn the_kit_backend_does_not_replace_a_channel_backend() -> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions {
        voice: Some(Arc::new(Calls::default())),
        ..Default::default()
    });
    let id = ChannelId::new("phone")?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let caller = ParticipantId::new("alice")?;
    let session = VoiceSession::new(
        "unknown".into(),
        room.clone(),
        caller.clone(),
        id.clone(),
        VoiceSessionOptions::default(),
    );
    kit.leave(&session).await?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice))?;
    kit.attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let error = kit
        .connect_voice(&room, &caller, &id, roomkit::ConnectVoiceOptions::default())
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<roomkit::ClassedError>()
            .unwrap()
            .class(),
        "VoiceBackendNotConfiguredError"
    );
    kit.close().await?;
    Ok(())
}

// Python: tests/test_kit_close.py::test_every_other_call_is_refused_once_the_close_started
// and test_a_teardown_call_returns_doing_nothing_once_the_close_started.
#[tokio::test]
async fn closing_takes_over_teardown_and_refuses_new_voice_work() -> Result<(), ChannelError> {
    let calls = Arc::new(Calls::default());
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<Calls>::clone(&calls)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    kit.attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    calls.resume.notify_one();
    let session = kit.join(&room, &id, JoinOptions::default()).await?;
    let suffix = session
        .participant_id
        .as_str()
        .strip_prefix("participant-")
        .unwrap();
    assert_eq!(suffix.len(), 8);
    assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()));
    let closing = kit.close();
    tokio::pin!(closing);
    // The first poll seals admission and schedules teardown on this runtime.
    assert!(futures_util::poll!(&mut closing).is_pending());
    kit.leave(&session).await?;
    assert!(voice.bound_input(&session).is_some());
    assert_closed(&kit, &room, &id).await?;
    closing.await?;
    assert_closed(&kit, &room, &id).await
}

async fn assert_closed(kit: &RoomKit, room: &RoomId, id: &ChannelId) -> Result<(), ChannelError> {
    let audio = AudioContent::new("https://example.com/voice.wav")?;
    for error in [
        kit.transcribe(audio).await.unwrap_err(),
        kit.synthesize("hello", roomkit::SynthesizeOptions::default())
            .await
            .unwrap_err(),
        kit.join(room, id, JoinOptions::default())
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(error.downcast_ref(), Some(roomkit::RoomKitError::KitClosed)),
            "{error}"
        );
    }
    Ok(())
}
