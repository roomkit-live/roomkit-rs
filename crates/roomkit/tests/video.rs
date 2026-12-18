//! Standalone pipeline lifecycle and transport ownership (RFC §12.8).
#[path = "video/admission.rs"]
mod admission;
#[path = "video/call.rs"]
mod call;
#[path = "video/callbacks.rs"]
mod callbacks;
#[path = "video/mocks.rs"]
mod mocks;
#[path = "video/overlap.rs"]
mod overlap;
#[path = "video/overlay.rs"]
mod overlay;
use roomkit::{
    ChannelError, RoomKit, RoomKitOptions, VideoChannel, VideoChannelOptions,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    video::{
        VideoBackend, VideoDecoderProvider, VideoFrame, VideoFrameOptions, VideoFuture,
        VideoJoinOptions, VideoOutput, VideoPipeline, VideoPipelineConfig, VideoReceivedCallback,
        VideoRecorder, VideoRecordingConfig, VideoRecordingHandle, VideoRecordingResult,
        VideoSession, VideoSessionReadyCallback, VideoTransformProvider, VisionProvider,
        VisionResult,
    },
};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

// Python: tests/test_enums.py::TestHookTrigger::test_values
#[test]
fn test_values_for_the_planned_video_track_notifications() -> Result<(), ChannelError> {
    use roomkit::{HookExecution, HookTrigger};
    for (trigger, name) in [
        (HookTrigger::OnVideoTrackAdded, "on_video_track_added"),
        (HookTrigger::OnVideoTrackRemoved, "on_video_track_removed"),
    ] {
        assert_eq!(serde_json::to_value(trigger)?, name);
        assert_eq!(trigger.execution(), HookExecution::Async);
    }
    Ok(())
}

fn frame() -> Result<VideoFrame, ChannelError> {
    Ok(VideoFrame::new(
        vec![1].into(),
        VideoFrameOptions::default(),
    )?)
}

#[derive(Default)]
struct Analysis(AtomicUsize);
impl VisionProvider for Analysis {
    fn analyze_frame<'a>(
        &'a self,
        _: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async {
            tokio::task::yield_now().await;
            Ok(VisionResult::new("blue".into()))
        })
    }
    fn close(&self) -> VideoFuture<'_> {
        self.0.fetch_add(1, Relaxed);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn late_analysis_cannot_repopulate_a_reused_session() -> Result<(), ChannelError> {
    let pipeline = VideoPipeline::new(VideoPipelineConfig {
        vision: Some(Arc::new(Analysis::default())),
        ..Default::default()
    });
    let input = frame()?;
    let mut old = std::pin::pin!(pipeline.process_vision("camera", &input));
    assert!(futures_util::poll!(&mut old).is_pending());
    pipeline.reset("camera");
    assert!(pipeline.process_inbound("camera", input.clone()).is_some());
    assert!(old.await.is_none());
    // Direct calls analyze every frame, even at the same timestamp.
    for _ in 0..2 {
        let result = pipeline
            .process_vision("camera", &input)
            .await
            .ok_or("missing fresh result")?;
        assert_eq!(result.description, "blue");
    }
    pipeline.aclose().await?;
    assert!(pipeline.process_vision("camera", &input).await.is_none());
    Ok(())
}

#[derive(Default)]
struct Broken {
    resets: AtomicUsize,
    closes: AtomicUsize,
}
impl VideoDecoderProvider for Broken {
    fn name(&self) -> &'static str {
        "broken"
    }
    fn decode(&self, _: &VideoFrame) -> Result<Option<VideoFrame>, ChannelError> {
        Err("corrupt packet".into())
    }
    fn reset(&self) {
        self.resets.fetch_add(1, Relaxed);
    }
    fn close(&self) -> Result<(), ChannelError> {
        self.closes.fetch_add(1, Relaxed);
        Err("cleanup failed".into())
    }
}
impl VideoTransformProvider for Broken {
    fn name(&self) -> &'static str {
        "broken"
    }
    fn transform(&self, _: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        Err("transform failed".into())
    }
    fn close(&self) -> Result<(), ChannelError> {
        VideoDecoderProvider::close(self)
    }
}

#[tokio::test]
async fn decoder_drops_transform_preserves_and_cleanup_continues() -> Result<(), ChannelError> {
    let stage = Arc::new(Broken::default());
    let vision = Arc::new(Analysis::default());
    let pipeline = VideoPipeline::new(VideoPipelineConfig {
        decoder: Some(Arc::<Broken>::clone(&stage)),
        transforms: vec![Arc::<Broken>::clone(&stage)],
        vision: Some(Arc::<Analysis>::clone(&vision)),
        ..Default::default()
    });
    assert!(pipeline.process_inbound("one", frame()?).is_none());
    let mut raw = frame()?;
    raw.codec = "raw_rgb24".into();
    assert_eq!(pipeline.process_inbound("two", raw.clone()), Some(raw));
    pipeline.reset("one");
    assert_eq!(stage.resets.load(Relaxed), 0);
    pipeline.reset("two");
    assert_eq!(stage.resets.load(Relaxed), 1);
    assert!(pipeline.aclose().await.is_err());
    pipeline.aclose().await?;
    assert_eq!(stage.closes.load(Relaxed), 1);
    assert_eq!(vision.0.load(Relaxed), 1);
    Ok(())
}

#[derive(Default)]
struct Camera {
    returned_channel: Option<ChannelId>,
    returned_room: Option<RoomId>,
    input: OnceLock<VideoReceivedCallback>,
    ready: OnceLock<VideoSessionReadyCallback>,
    disconnected: AtomicUsize,
    ended: OnceLock<roomkit::video::VideoDisconnectCallback>,
    closed: AtomicUsize,
    source: OnceLock<Arc<VideoSession>>,
    sent: AtomicUsize,
    frames: std::sync::Mutex<Vec<(String, VideoFrame)>>,
    delivered: tokio::sync::Notify,
}
impl VideoBackend for Camera {
    fn name(&self) -> &'static str {
        "camera"
    }
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        participant: &'a ParticipantId,
        id: &'a ChannelId,
        _: Option<Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async move {
            Ok(Arc::new(VideoSession::new(
                "same".into(),
                self.returned_room.clone().unwrap_or_else(|| room.clone()),
                participant.clone(),
                self.returned_channel.clone().unwrap_or_else(|| id.clone()),
                roomkit::video::VideoSessionOptions::default(),
            )))
        })
    }
    fn on_video_received(&self, cb: VideoReceivedCallback) {
        drop(self.input.set(cb));
    }
    fn on_session_ready(&self, cb: VideoSessionReadyCallback) {
        drop(self.ready.set(cb));
    }
    fn on_client_disconnected(&self, cb: roomkit::video::VideoDisconnectCallback) {
        drop(self.ended.set(cb));
    }
    fn close(&self) -> VideoFuture<'_> {
        self.closed.fetch_add(1, Relaxed);
        Box::pin(async { Ok(()) })
    }
    fn send_video_sync(self: Arc<Self>, session: Arc<VideoSession>, frame: VideoFrame) {
        self.sent.fetch_add(1, Relaxed);
        self.frames
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((session.id.clone(), frame));
        self.delivered.notify_one();
    }
    fn send_video<'a>(&'a self, _: &'a VideoSession, _: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async { Err("unexpected output".into()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VideoSession) -> VideoFuture<'a> {
        self.disconnected.fetch_add(1, Relaxed);
        Box::pin(async { Ok(()) })
    }
}

struct Refusal(Arc<Camera>);
impl VideoRecorder for Refusal {
    fn name(&self) -> &'static str {
        "refuse"
    }
    fn start(
        &self,
        session: &VideoSession,
        _: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError> {
        if session.id == "source" {
            return Ok(VideoRecordingHandle::new(
                "source".into(),
                session.id.clone(),
            ));
        }
        let mut key = frame()?;
        key.keyframe = true;
        let source = self.0.source.get().ok_or("no source")?;
        self.0.input.get().ok_or("no callback")?(Arc::clone(source), key);
        Err("capture refused".into())
    }
    fn tap_frame(&self, _: &VideoRecordingHandle, _: &VideoFrame) -> Result<(), ChannelError> {
        Ok(())
    }
    fn stop(&self, _: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError> {
        Ok(VideoRecordingResult::new("source".into()))
    }
}

#[tokio::test]
async fn failed_admission_releases_only_connections_created_by_the_kit() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("camera")?;
    let pipeline = VideoPipelineConfig {
        recorder: Some(Arc::new(Refusal(Arc::clone(&camera)))),
        recording_config: Some(VideoRecordingConfig::default()),
        ..Default::default()
    };
    kit.register_channel(VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            pipeline: Some(pipeline),
            bridge: Some(roomkit::video::VideoBridgeConfig {
                keyframe_interval_s: 0.,
                ..Default::default()
            }),
            ..Default::default()
        },
    ))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?;
    kit.attach_channel(&room.id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    // A keyframe arrives while the new peer is waiting for the recorder.
    let source = Arc::new(VideoSession::new(
        "source".into(),
        room.id.clone(),
        ParticipantId::new("source")?,
        id.clone(),
        roomkit::video::VideoSessionOptions::default(),
    ));
    drop(camera.source.set(Arc::clone(&source)));
    kit.join(
        &room.id,
        &id,
        VideoJoinOptions {
            session: Some(Arc::clone(&source)),
            ..Default::default()
        },
    )
    .await?;
    let external = camera
        .connect(&room.id, &ParticipantId::new("alice")?, &id, None)
        .await?;
    for (session, count) in [(Some(external), 0), (None, 1)] {
        let request = VideoJoinOptions {
            session,
            ..Default::default()
        };
        let error = kit
            .join(&room.id, &id, request)
            .await
            .err()
            .ok_or("expected refusal")?;
        assert!(error.to_string().contains("capture refused"));
        assert_eq!(camera.disconnected.load(Relaxed), count);
        assert_eq!(camera.sent.load(Relaxed), 0);
    }
    kit.leave(&source).await?;
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn replaced_camera_ignores_late_frames_and_disconnect() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("camera")?;
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions::default(),
    );
    let seen = Arc::new(OnceLock::new());
    let first = Arc::clone(&seen);
    channel.add_media_tap(Arc::new(move |session, _| {
        drop(first.set(session.participant_id.clone()));
    }));
    kit.register_channel(channel)?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?;
    kit.attach_channel(&room.id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let old = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
    kit.leave(&old).await?;
    let new = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
    assert_eq!(old.id, new.id);
    let input = camera.input.get().ok_or("no frame callback")?;
    input(Arc::clone(&old), frame()?);
    kit.leave(&old).await?;
    input(Arc::clone(&new), frame()?);
    assert_eq!(seen.get(), Some(&new.participant_id));
    assert_eq!(camera.disconnected.load(Relaxed), 1);
    kit.leave(&new).await?;
    kit.close().await?;
    Ok(())
}
