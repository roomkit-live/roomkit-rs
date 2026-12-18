//! The transport can answer a call before the application chooses its room.
use super::{Analysis, Camera, callbacks::Capture, frame};
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions, HookExecution, HookOptions, HookTrigger,
    RoomKit, RoomKitOptions, VideoChannel, VideoChannelOptions,
    model::{ChannelId, ParticipantId, RoomId},
    recorder::{MediaRecordingConfig, RoomRecorderBinding},
    video::{VideoJoinOptions, VideoSession, VideoSessionEvent, VideoSessionOptions},
};
use std::sync::Arc;

fn incoming(origin: &RoomId, who: &str) -> Result<Arc<VideoSession>, ChannelError> {
    Ok(Arc::new(VideoSession::new(
        "same".into(),
        origin.clone(),
        ParticipantId::new(who)?,
        ChannelId::new("phone")?,
        VideoSessionOptions::default(),
    )))
}

async fn recorded_room(
    kit: &RoomKit,
    channel: &ChannelId,
) -> Result<(RoomId, Arc<Capture>), ChannelError> {
    let capture = Arc::new(Capture::default());
    let recorder = RoomRecorderBinding::new(
        Arc::<Capture>::clone(&capture),
        MediaRecordingConfig::default(),
    );
    let room = kit
        .create_room(CreateRoomOptions {
            recorders: vec![recorder],
            ..Default::default()
        })
        .await?;
    kit.attach_channel(&room.id, channel, AttachChannelOptions::default())
        .await?;
    Ok((room.id, capture))
}

async fn view(kit: &RoomKit, room: &RoomId) -> Result<Option<String>, ChannelError> {
    let wiring = kit.turn_executor().wiring();
    let context = wiring
        .hook_context(room, HookTrigger::OnVisionResult, None)
        .await
        .ok_or("missing room")?;
    Ok(wiring.build_room_vision_loader()(context).await?)
}

// Python: tests/test_av_channel.py::test_a_call_video_joins_and_leaves_a_video_channel_on_the_facet
#[tokio::test]
async fn video_recording_and_vision_follow_only_the_admitted_binding() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("cam")?;
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            vision: Some(Arc::new(Analysis::default())),
            ..Default::default()
        },
    );
    kit.register_channel(channel.clone())?;
    let (origin, first) = recorded_room(&kit, &id).await?;
    let (room, second) = recorded_room(&kit, &id).await?;
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    kit.on("video_vision_result", move |event| {
        drop(tx.send(event));
        async {}
    })?;
    let track = incoming(&origin, "alice")?;
    let options = VideoJoinOptions {
        session: Some(Arc::clone(&track)),
        ..Default::default()
    };
    let wrong = kit
        .get_binding(&origin, &id, roomkit::GetBindingOptions::default())
        .await?;
    assert!(channel.bind_session(&track, &room, wrong).is_err());
    let denied = VideoJoinOptions {
        organization_id: Some("another-tenant".into()),
        ..options.clone()
    };
    assert!(kit.join(&room, &id, denied).await.is_err());
    assert_eq!(channel.resolve_trace_room(Some("same")), None);
    let joined = kit.join(&room, &id, options).await?;
    assert!(Arc::ptr_eq(&joined, &track));
    camera.input.get().ok_or("missing receiver")?(Arc::clone(&track), frame()?);
    roomkit::testing::idle(&kit).await;
    let event = events.try_recv()?;
    assert_eq!(event.room_id.as_ref(), Some(&room));
    assert_eq!(event.data["channel_id"], "cam");
    assert_eq!(view(&kit, &origin).await?, None);
    assert!(
        view(&kit, &room)
            .await?
            .is_some_and(|text| text.contains("blue"))
    );
    kit.leave(&track).await?;
    assert_eq!(view(&kit, &room).await?, None);
    // The recorder writes on its own worker. Closing the kit drains it.
    kit.close().await?;
    assert!(first.0.get().is_none());
    assert_eq!(
        second.0.get().ok_or("missing recording")?.0.channel_id,
        "cam"
    );
    Ok(())
}

// Python: tests/test_video_session_isolation.py::test_replaced_camera_late_ready_keeps_the_new_one_started
#[tokio::test]
async fn readiness_survives_a_stale_disconnect_and_fires_once() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("cam")?;
    kit.register_channel(VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions::default(),
    ))?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnVideoSessionStarted,
        move |event: VideoSessionEvent<true>, _| {
            drop(tx.send(event.session));
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let ready = camera.ready.get().ok_or("missing ready handler")?;
    let retired = incoming(&room, "alice")?;
    let new = incoming(&room, "bob")?;
    ready(Arc::clone(&new));
    ready(Arc::clone(&retired));
    camera.ended.get().ok_or("missing end handler")?(Arc::clone(&retired));
    let weak = Arc::downgrade(&retired);
    drop(retired);
    assert!(weak.upgrade().is_none());
    kit.join(
        &room,
        &id,
        VideoJoinOptions {
            session: Some(Arc::clone(&new)),
            ..Default::default()
        },
    )
    .await?;
    roomkit::testing::idle(&kit).await;
    assert!(Arc::ptr_eq(&starts.try_recv()?, &new));
    ready(Arc::clone(&new));
    roomkit::testing::idle(&kit).await;
    assert!(starts.try_recv().is_err());
    // The next transport connection can be ready before the disconnect
    // notification for the previous connection reaches this channel.
    new.state
        .send_replace(roomkit::video::VideoSessionState::Ended);
    let next = incoming(&room, "carol")?;
    ready(Arc::clone(&next));
    camera.ended.get().ok_or("missing end handler")?(Arc::clone(&new));
    kit.join(
        &room,
        &id,
        VideoJoinOptions {
            session: Some(Arc::clone(&next)),
            ..Default::default()
        },
    )
    .await?;
    roomkit::testing::idle(&kit).await;
    assert!(Arc::ptr_eq(&starts.try_recv()?, &next));
    kit.leave(&next).await?;
    kit.close().await?;
    Ok(())
}

// Python: tests/test_video_channel.py::test_new_camera_must_match_its_destination
#[tokio::test]
async fn a_new_camera_must_match_the_requested_destination() -> Result<(), ChannelError> {
    for camera in [
        Camera {
            returned_room: Some(RoomId::new("other")?),
            ..Default::default()
        },
        Camera {
            returned_channel: Some(ChannelId::new("other")?),
            ..Default::default()
        },
    ] {
        reject_wrong_destination(Arc::new(camera)).await?;
    }
    Ok(())
}

async fn reject_wrong_destination(camera: Arc<Camera>) -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("cam")?;
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions::default(),
    );
    kit.register_channel(channel.clone())?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let options = VideoJoinOptions {
        participant_id: Some(ParticipantId::new("alice")?),
        ..Default::default()
    };
    assert!(kit.join(&room, &id, options).await.is_err());
    assert_eq!(channel.resolve_trace_room(Some("same")), None);
    assert_eq!(
        camera
            .disconnected
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    kit.close().await?;
    Ok(())
}
