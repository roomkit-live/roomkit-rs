//! External callback threads, room capture and shutdown.
use super::{
    Analysis, Arc, Camera, ChannelError, ChannelId, Metadata, OnceLock, Relaxed, RoomKit,
    RoomKitOptions, VideoChannel, VideoChannelOptions, VideoFrame, VideoFrameOptions, VideoFuture,
    VideoJoinOptions, VideoPipelineConfig, VisionProvider, VisionResult,
};
use roomkit::{
    recorder::{
        MediaRecorder, MediaRecordingConfig, MediaRecordingHandle, MediaRecordingResult,
        RecordingTrack, RoomRecorderBinding,
    },
    video::{FilterContext, VideoFilterProvider},
};

#[derive(Debug, Default)]
pub(super) struct Capture(pub(super) OnceLock<(RecordingTrack, Option<f64>)>);

impl MediaRecorder for Capture {
    fn name(&self) -> &'static str {
        "room"
    }
    fn on_recording_start(
        &self,
        _: &MediaRecordingConfig,
    ) -> Result<MediaRecordingHandle, ChannelError> {
        Ok(MediaRecordingHandle::new("capture".into(), String::new()))
    }
    fn on_track_added(
        &self,
        _: &MediaRecordingHandle,
        _: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        Ok(())
    }
    fn on_track_removed(
        &self,
        _: &MediaRecordingHandle,
        _: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        Ok(())
    }
    fn on_data(
        &self,
        _: &MediaRecordingHandle,
        track: &RecordingTrack,
        _: &[u8],
        at: Option<f64>,
    ) -> Result<(), ChannelError> {
        drop(self.0.set((track.clone(), at)));
        Ok(())
    }
    fn on_recording_stop(
        &self,
        _: &MediaRecordingHandle,
    ) -> Result<MediaRecordingResult, ChannelError> {
        Ok(MediaRecordingResult::default())
    }
}

#[derive(Default)]
struct Inspect(OnceLock<std::sync::Weak<VideoChannel>>);
impl VideoFilterProvider for Inspect {
    fn name(&self) -> &'static str {
        "inspect"
    }
    fn filter(
        &self,
        input: &VideoFrame,
        context: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        let channel = self
            .0
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or("missing channel")?;
        assert!(
            channel
                .resolve_trace_room(Some(&context.session_id))
                .is_some()
        );
        Ok(input.clone())
    }
}

#[tokio::test]
async fn external_thread_can_inspect_the_channel_record_and_disconnect() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let inspector = Arc::new(Inspect::default());
    let id = ChannelId::new("camera")?;
    let pipeline = VideoPipelineConfig {
        filters: vec![Arc::<Inspect>::clone(&inspector)],
        vision: Some(Arc::new(Analysis::default())),
        ..Default::default()
    };
    let channel = Arc::new(VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            pipeline: Some(pipeline),
            ..Default::default()
        },
    ));
    drop(inspector.0.set(Arc::downgrade(&channel)));
    kit.register_channel(channel.as_ref().clone())?;
    let capture = Arc::new(Capture::default());
    let binding = RoomRecorderBinding::new(
        Arc::<Capture>::clone(&capture),
        MediaRecordingConfig::default(),
    );
    let room = kit
        .create_room(roomkit::CreateRoomOptions {
            recorders: vec![binding],
            ..Default::default()
        })
        .await?;
    kit.attach_channel(&room.id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
    let frame = VideoFrame::new(
        vec![1, 2, 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            ..Default::default()
        },
    )?;
    let input = Arc::clone(camera.input.get().ok_or("missing frame callback")?);
    let ended = Arc::clone(camera.ended.get().ok_or("missing disconnect callback")?);
    let (send, recv) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        input(Arc::clone(&session), frame);
        ended(session);
        assert!(send.send(()).is_ok());
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), recv).await??;
    assert!(channel.resolve_trace_room(Some("same")).is_none());
    let (track, at) = capture.0.get().ok_or("missing captured frame")?;
    assert_eq!(track.codec, "raw_rgb24");
    assert_eq!((track.width, track.height), (Some(1), Some(1)));
    assert!(at.is_some());
    kit.close().await?;
    Ok(())
}

struct YieldOnClose;
impl VisionProvider for YieldOnClose {
    fn analyze_frame<'a>(
        &'a self,
        _: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async { Err("unexpected analysis".into()) })
    }
    fn close(&self) -> VideoFuture<'_> {
        Box::pin(async {
            tokio::task::yield_now().await;
            Ok(())
        })
    }
}

#[tokio::test]
async fn cancelled_shutdown_resumes_and_closes_the_backend_once() -> Result<(), ChannelError> {
    let camera = Arc::new(Camera::default());
    let channel = VideoChannel::new(
        ChannelId::new("camera")?,
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            pipeline: Some(VideoPipelineConfig {
                vision: Some(Arc::new(YieldOnClose)),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    {
        let mut pending = std::pin::pin!(channel.close());
        assert!(futures_util::poll!(&mut pending).is_pending());
    }
    channel.close().await?;
    channel.close().await?;
    assert_eq!(camera.closed.load(Relaxed), 1);
    Ok(())
}

struct ClearingCamera;
impl VisionProvider for ClearingCamera {
    fn analyze_frame<'a>(
        &'a self,
        frame: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        let description = if frame.data.as_ref() == [1] {
            "blue"
        } else {
            ""
        };
        Box::pin(async move { Ok(VisionResult::new(description.into())) })
    }
}

async fn observing_camera() -> Result<
    (
        RoomKit,
        Arc<Camera>,
        VideoChannel,
        roomkit::model::RoomContext,
    ),
    ChannelError,
> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("camera")?;
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            vision: Some(Arc::new(ClearingCamera)),
            vision_interval_ms: 0,
            ..Default::default()
        },
    );
    kit.register_channel(roomkit::framework_aware(channel.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?;
    kit.attach_channel(&room.id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let context = kit
        .turn_executor()
        .wiring()
        .hook_context(&room.id, roomkit::HookTrigger::OnVisionResult, None)
        .await
        .ok_or("missing room")?;
    Ok((kit, camera, channel, context))
}

#[tokio::test]
async fn an_unreadable_room_cannot_bypass_a_fail_closed_vision_hook() -> Result<(), ChannelError> {
    use roomkit::ConversationStore as _;
    let (kit, camera, channel, context) = observing_camera().await?;
    let room = &context.room.id;
    kit.hook(
        roomkit::HookTrigger::OnVisionResult,
        |_: roomkit::video::VisionEvent, _| async {},
        roomkit::HookOptions {
            name: "privacy".into(),
            fail_closed: true,
            ..Default::default()
        },
    )?;
    let session = kit
        .join(
            room,
            &ChannelId::new("camera")?,
            VideoJoinOptions::default(),
        )
        .await?;
    assert!(kit.store().delete_room(room).await?);
    camera.input.get().ok_or("no callback")?(Arc::clone(&session), super::frame()?);
    roomkit::testing::idle(&kit).await;
    assert!(channel.get_last_vision_result(&session.id).is_some());
    let load = kit.turn_executor().wiring().build_room_vision_loader();
    assert_eq!(load(context).await?, None);
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_view_waiting_on_a_hook_cannot_survive_camera_replacement() -> Result<(), ChannelError> {
    pending_view(true).await
}

#[tokio::test]
async fn a_view_waiting_on_a_hook_cannot_survive_an_empty_result() -> Result<(), ChannelError> {
    pending_view(false).await
}

async fn pending_view(replace: bool) -> Result<(), ChannelError> {
    let (kit, camera, channel, context) = observing_camera().await?;
    let room = &context.room;
    let id = ChannelId::new("camera")?;
    let trigger = roomkit::HookTrigger::OnVisionResult;
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (entered, resume) = (Arc::clone(&reached), Arc::clone(&release));
    kit.hook(
        trigger,
        move |_: roomkit::video::VisionEvent, _| {
            let resume = Arc::clone(&resume);
            entered.notify_one();
            async move { resume.notified().await }
        },
        roomkit::HookOptions {
            name: "pause_vision".into(),
            ..Default::default()
        },
    )?;

    let first = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
    let input = camera.input.get().ok_or("no frame callback")?;
    input(Arc::clone(&first), super::frame()?);
    tokio::time::timeout(std::time::Duration::from_secs(3), reached.notified()).await?;

    let next = if replace {
        kit.leave(&first).await?;
        let next = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
        assert_eq!(first.id, next.id);
        next
    } else {
        let mut empty = super::frame()?;
        empty.data = vec![2].into();
        input(Arc::clone(&first), empty);
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !channel
                .get_last_vision_result(&first.id)
                .is_some_and(|r| r.description.is_empty())
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        first
    };
    release.notify_one();
    roomkit::testing::idle(&kit).await;
    let load = kit.turn_executor().wiring().build_room_vision_loader();
    assert_eq!(load(context).await?, None);
    kit.leave(&next).await?;
    kit.close().await?;
    Ok(())
}
