//! Exercise the public join future, including cancellation between transport callbacks.
use super::*;
use roomkit::voice::{JoinOptions, VoiceAudio, VoiceBackend};
use tokio::sync::Notify;

type Ready = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;

#[derive(Default)]
struct Calls {
    ready: Mutex<Option<Ready>>,
    closed: Mutex<Option<roomkit::voice::TransportDisconnectCallback>>,
    connecting: Mutex<Option<Arc<VoiceSession>>>,
    started: Notify,
    resume: Notify,
    disconnected: Notify,
}

impl VoiceBackend for Calls {
    fn name(&self) -> &'static str {
        "test call"
    }

    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        participant: &'a ParticipantId,
        channel: &'a ChannelId,
        metadata: Option<roomkit::model::Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let session = Arc::new(VoiceSession::new(
                "same-id".into(),
                room.clone(),
                participant.clone(),
                channel.clone(),
                VoiceSessionOptions {
                    metadata: metadata.unwrap_or_default(),
                    ..Default::default()
                },
            ));
            self.ready.lock().unwrap().as_ref().unwrap()(Arc::clone(&session));
            *self.connecting.lock().unwrap() = Some(Arc::clone(&session));
            Ok(session)
        })
    }

    fn on_session_ready(&self, callback: Ready) -> Option<Box<dyn FnOnce() + Send>> {
        *self.ready.lock().unwrap() = Some(callback);
        Some(Box::new(|| {}))
    }

    fn on_client_disconnected(
        &self,
        callback: roomkit::voice::TransportDisconnectCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        *self.closed.lock().unwrap() = Some(callback);
        Some(Box::new(|| {}))
    }

    fn start_listening<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        if session.participant_id.as_str() == "disconnected" {
            let session = self.connecting.lock().unwrap().take().unwrap();
            self.closed.lock().unwrap().as_ref().unwrap()(session);
            return Box::pin(async { Ok(()) });
        }
        Box::pin(async move {
            self.started.notify_one();
            self.resume.notified().await;
            Ok(())
        })
    }

    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.disconnected.notify_one();
            Ok(())
        })
    }
}

#[tokio::test]
async fn cancelling_a_join_releases_the_call_and_never_announces_it() -> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let calls = Arc::new(Calls::default());
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<Calls>::clone(&calls)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    kit.attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let (tx, mut ready) = tokio::sync::mpsc::unbounded_channel();
    for event in ["voice_session_ready", "voice_session_ended"] {
        let sender = tx.clone();
        kit.on(event, move |e| {
            sender.send((event, e.data.clone())).unwrap();
            async {}
        })?;
    }
    let join = |name| {
        kit.join(
            &room,
            &id,
            JoinOptions {
                participant_id: Some(ParticipantId::new(name).unwrap()),
                ..Default::default()
            },
        )
    };
    tokio::select! {
        result = join("cancelled") => panic!("unexpected join result {result:?}"),
        () = calls.started.notified() => {}
    }
    tokio::time::timeout(Duration::from_secs(2), calls.disconnected.notified()).await?;
    assert!(ready.try_recv().is_err());

    assert!(join("disconnected").await.is_err());
    calls.resume.notify_one();
    let session = join("accepted").await?;
    for expected in ["voice_session_ready", "voice_session_ended"] {
        let (event, data) = tokio::time::timeout(Duration::from_secs(2), ready.recv())
            .await?
            .unwrap();
        assert_eq!(event, expected);
        assert_eq!(data["participant_id"], "accepted");
        if event == "voice_session_ready" {
            kit.leave(&session).await?;
        }
    }
    Ok(())
}

#[test]
fn bridge_session_ids_are_exclusive_until_their_history_is_released() -> Result<(), ChannelError> {
    let bridge = roomkit::voice::AudioBridge::new(None);
    let transport: Arc<dyn VoiceBackend> = Arc::new(Calls::default());
    let first = RoomId::new("first")?;
    let second = RoomId::new("second")?;
    let connect = |room: &RoomId| {
        let session = VoiceSession::new(
            "same-id".into(),
            room.clone(),
            ParticipantId::new("bob").unwrap(),
            ChannelId::new("phone").unwrap(),
            VoiceSessionOptions::default(),
        );
        bridge.add_session(Arc::new(session), room, Arc::clone(&transport))
    };
    connect(&first)?;
    assert!(connect(&second).is_err());
    assert_eq!(bridge.get_participant_count(&first), 1);
    assert_eq!(bridge.get_participant_count(&second), 0);
    bridge.remove_session("same-id");
    connect(&second)?;
    assert_eq!(bridge.get_participant_count(&first), 0);
    assert_eq!(bridge.get_participant_count(&second), 1);
    Ok(())
}

#[tokio::test]
async fn refusing_an_ended_direct_session_leaves_the_slot_free() -> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::new(Calls::default())),
            bridge: Some(roomkit::voice::AudioBridgeConfig {
                max_participants: 1,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = || {
        Arc::new(VoiceSession::new(
            "call".into(),
            room.clone(),
            ParticipantId::new("alice").unwrap(),
            id.clone(),
            VoiceSessionOptions::default(),
        ))
    };
    let closed = session();
    closed.set_state(roomkit::voice::VoiceSessionState::Ended)?;
    assert!(voice.bind_session(closed, &room, binding.clone()).is_err());
    let current = session();
    voice.bind_session(Arc::clone(&current), &room, binding)?;
    voice.unbind_session(&current);
    Ok(())
}

// Python: tests/test_voice.py::test_connect_voice_creates_session, test_disconnect_voice,
// tests/test_session_started.py::test_connect_voice_auto_greet_deprecated.
#[tokio::test]
#[allow(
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
            backend: Some(calls.clone()),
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
    kit.bind_voice_session(pushed.clone(), &room, &id).await?;
    assert!(voice.bound_input(&pushed).is_some());
    kit.leave(&pushed).await?;
    assert!(voice.bound_input(&pushed).is_none());
    kit.close().await?;
    Ok(())
}

// Python: tests/test_voice.py::test_connect_voice_without_backend_raises,
// test_disconnect_voice_without_channel_is_noop.
#[tokio::test]
#[allow(deprecated, reason = "exercise the compatibility entry point")]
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
