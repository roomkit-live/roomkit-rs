//! The public kit entry points use the same lifecycle as direct starts.
use super::*;
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions, RoomKit, RoomKitError, RoomKitOptions,
    voice::{JoinOptions, VoiceConnection, VoiceSessionState},
};

async fn registered(channel: &RealtimeVoiceChannel) -> Result<(RoomKit, ChannelId), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(channel.clone())?;
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        organization_id: Some("owner".into()),
        ..Default::default()
    })
    .await?;
    Ok((kit, ChannelId::new("rt")?))
}

// Python: tests/test_session_join_scope.py, both scoped admission tests.
#[tokio::test]
async fn kit_checks_scope_and_attachment_before_starting_either_peer() -> Result<(), ChannelError> {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions::default());
    let (kit, id) = registered(&channel).await?;
    let mut options = JoinOptions {
        participant_id: Some(ParticipantId::new("alice")?),
        metadata: Some(Metadata::from_iter([("locale".into(), json!("fr"))])),
        organization_id: Some("owner".into()),
        connection: Some(Arc::new("carrier")),
        ..Default::default()
    };
    let missing = kit.join(&room(), &id, options.clone()).await.unwrap_err();
    assert!(matches!(
        missing.downcast_ref(),
        Some(RoomKitError::ChannelNotFound { .. })
    ));
    kit.attach_channel(&room(), &id, AttachChannelOptions::default())
        .await?;
    options.organization_id = Some("another".into());
    let scoped = kit.join(&room(), &id, options.clone()).await.unwrap_err();
    assert!(matches!(
        scoped.downcast_ref(),
        Some(RoomKitError::RoomNotFound(_))
    ));
    assert!(provider.calls().is_empty() && transport.calls().is_empty());

    options.organization_id = Some("owner".into());
    let session = kit.join(&room(), &id, options).await?;
    assert_eq!(session.participant_id.as_str(), "alice");
    assert_eq!(session.metadata.lock().unwrap()["locale"], "fr");
    assert!(Arc::ptr_eq(
        &channel.get_room_sessions(&room())[0],
        &session
    ));
    kit.leave(&session).await?;
    kit.leave(&session).await?;
    assert_eq!(session.state(), VoiceSessionState::Ended);
    assert!(channel.get_room_sessions(&room()).is_empty());
    for calls in [provider.calls(), transport.calls()] {
        assert_eq!(calls.iter().filter(|c| c.method == "disconnect").count(), 1);
    }
    kit.close().await?;
    Ok(())
}

// Python: test_join_overlaps_setup_but_publishes_only_when_both_ready.
#[tokio::test]
async fn kit_overlaps_the_handshakes_without_publishing_a_pending_call() -> Result<(), ChannelError>
{
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions::default());
    let (kit, id) = registered(&channel).await?;
    let room = room();
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (ready, answer) = tokio::sync::oneshot::channel::<VoiceConnection>();
    let connection = SessionConnection::Deferred(Box::pin(async move { Ok(answer.await?) }));
    let options = JoinOptions {
        connection: Some(connection.into()),
        ..Default::default()
    };
    let start = kit.join(&room, &id, options.clone());
    tokio::pin!(start);
    tokio::select! {
        result = &mut start => panic!("unexpected join result {result:?}"),
        () = async {
            while !provider.calls().iter().any(|c| c.method == "connect") {
                tokio::task::yield_now().await;
            }
        } => {}
        () = tokio::time::sleep(Duration::from_secs(2)) => panic!("model setup did not overlap"),
    }
    assert!(channel.get_room_sessions(&room).is_empty());
    assert!(transport.calls().is_empty());
    ready.send(Arc::new("carrier")).unwrap();
    let session = tokio::time::timeout(Duration::from_secs(2), start).await??;
    assert!(session.participant_id.as_str().starts_with("participant-"));
    assert!(kit.join(&room, &id, options).await.is_err());
    assert_eq!(
        provider
            .calls()
            .iter()
            .filter(|c| c.method == "connect")
            .count(),
        1
    );
    kit.close().await?;
    Ok(())
}
