//! A transport may wait while another caller reuses a room ID.
use super::*;
use roomkit::{
    AttachChannelOptions, ConversationStore, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{ChannelId, ParticipantId},
    recorder::ChannelRecordingConfig,
    voice::{VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession, VoiceSessionOptions},
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    SessionConnection, StartSessionOptions,
};
use tokio::sync::Notify;

#[derive(Default)]
struct Delayed {
    waiting: Notify,
    resume: Notify,
}

impl VoiceBackend for Delayed {
    fn name(&self) -> &'static str {
        "delayed"
    }
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        participant: &'a ParticipantId,
        channel: &'a ChannelId,
        _: Option<roomkit::model::Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            self.waiting.notify_one();
            self.resume.notified().await;
            Ok(Arc::new(VoiceSession::new(
                "pending".into(),
                room.clone(),
                participant.clone(),
                channel.clone(),
                VoiceSessionOptions::default(),
            )))
        })
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}
async fn replace(
    kit: &RoomKit,
    room: RoomId,
    id: &ChannelId,
) -> Result<Arc<Recorder>, ChannelError> {
    let rec = Arc::new(Recorder::default());
    assert!(kit.store().delete_room(&room).await?);
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        organization_id: Some("other".into()),
        recorders: vec![rec.binding()],
        ..Default::default()
    })
    .await?;
    kit.attach_channel(&room, id, AttachChannelOptions::default())
        .await?;
    Ok(rec)
}

#[tokio::test]
async fn pending_classic_join_cannot_publish_to_a_replacement() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let gate = Arc::new(Delayed::default());
    kit.register_channel(framework_aware(VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<Delayed>::clone(&gate)),
            ..Default::default()
        },
    )?))?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let join = kit.join(&room, &id, roomkit::voice::JoinOptions::default());
    tokio::pin!(join);
    tokio::select! {
        () = gate.waiting.notified() => (),
        _ = &mut join => return Err("expected a pending join".into()),
    }
    let rec = replace(&kit, room.clone(), &id).await?;
    gate.resume.notify_one();
    assert!(join.await.is_err());
    assert!(rec.tracks.lock().unwrap().is_empty());
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn pending_realtime_join_cannot_publish_to_a_replacement() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("realtime")?;
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        Arc::new(MockRealtimeProvider::default()),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions {
            recording: Some(ChannelRecordingConfig {
                audio: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(channel.clone())?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let gate = Arc::new(Delayed::default());
    let remote = Arc::clone(&gate);
    let connection = SessionConnection::Deferred(Box::pin(async move {
        remote.waiting.notify_one();
        remote.resume.notified().await;
        let connection: roomkit::voice::VoiceConnection = Arc::new(());
        Ok(connection)
    }));
    let join = channel.start_session(
        room.clone(),
        ParticipantId::new("alice")?,
        connection,
        StartSessionOptions::default(),
    );
    tokio::pin!(join);
    tokio::select! {
        () = gate.waiting.notified() => (),
        _ = &mut join => return Err("expected a pending connection".into()),
    }
    let rec = replace(&kit, room.clone(), &id).await?;
    gate.resume.notify_one();
    assert!(join.await.is_err());
    assert!(rec.tracks.lock().unwrap().is_empty());
    kit.close().await?;
    Ok(())
}
