//! Exercise the public join future, including cancellation between transport callbacks.
use super::*;
use roomkit::voice::{JoinOptions, VoiceAudio, VoiceBackend};
use tokio::sync::Notify;

type Ready = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;

#[derive(Default)]
struct Calls {
    ready: Mutex<Option<Ready>>,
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
        _: Option<roomkit::model::Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let session = Arc::new(VoiceSession::new(
                "same-id".into(),
                room.clone(),
                participant.clone(),
                channel.clone(),
                VoiceSessionOptions::default(),
            ));
            self.ready.lock().unwrap().as_ref().unwrap()(Arc::clone(&session));
            Ok(session)
        })
    }

    fn on_session_ready(&self, callback: Ready) -> Option<Box<dyn FnOnce() + Send>> {
        *self.ready.lock().unwrap() = Some(callback);
        Some(Box::new(|| {}))
    }

    fn start_listening<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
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
    kit.on("voice_session_ready", move |e| {
        tx.send(e.data.clone()).unwrap();
        async {}
    })?;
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

    calls.resume.notify_one();
    let session = join("accepted").await?;
    let event = tokio::time::timeout(Duration::from_secs(2), ready.recv())
        .await?
        .unwrap();
    assert_eq!(event["participant_id"], "accepted");
    kit.leave(&session).await?;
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
