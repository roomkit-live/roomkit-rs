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
struct Capture(OnceLock<(RecordingTrack, Option<f64>)>);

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
