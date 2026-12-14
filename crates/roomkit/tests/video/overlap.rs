//! Synchronous video callbacks may trigger another operation on the channel.
use super::{
    Arc, AtomicUsize, Camera, ChannelError, ChannelId, OnceLock, Relaxed, RoomKit, RoomKitOptions,
    VideoChannel, VideoChannelOptions, VideoFrame, VideoJoinOptions, VideoPipeline,
    VideoPipelineConfig, VideoRecorder, VideoRecordingConfig, VideoRecordingHandle,
    VideoRecordingResult, VideoSession, frame,
};
use roomkit::video::{FilterContext, VideoFilterProvider};

#[derive(Default)]
struct Reopen {
    pipeline: OnceLock<std::sync::Weak<VideoPipeline>>,
    resets: AtomicUsize,
}
impl VideoFilterProvider for Reopen {
    fn name(&self) -> &'static str {
        "reopen"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        _: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        Ok(frame.clone())
    }
    fn reset_session(&self, id: &str) {
        if id == "first" {
            let pipeline = self.pipeline.get().and_then(std::sync::Weak::upgrade);
            assert!(pipeline.is_some_and(|p| {
                frame()
                    .ok()
                    .and_then(|f| p.process_inbound("second", f))
                    .is_some()
            }));
        }
    }
    fn reset(&self) {
        self.resets.fetch_add(1, Relaxed);
    }
}

#[test]
fn global_reset_spares_a_stream_opened_in_reset_session() -> Result<(), ChannelError> {
    let filter = Arc::new(Reopen::default());
    let pipeline = Arc::new(VideoPipeline::new(VideoPipelineConfig {
        filters: vec![Arc::<Reopen>::clone(&filter)],
        ..Default::default()
    }));
    drop(filter.pipeline.set(Arc::downgrade(&pipeline)));
    assert!(pipeline.process_inbound("first", frame()?).is_some());
    pipeline.reset("first");
    assert_eq!(filter.resets.load(Relaxed), 0);
    pipeline.reset("second");
    assert_eq!(filter.resets.load(Relaxed), 1);
    Ok(())
}

struct Recorder {
    camera: Arc<Camera>,
    session: OnceLock<Arc<VideoSession>>,
    stops: AtomicUsize,
    writing: tokio::sync::Notify,
    resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}
impl VideoRecorder for Recorder {
    fn name(&self) -> &'static str {
        "reentrant"
    }
    fn start(
        &self,
        _: &VideoSession,
        _: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError> {
        Ok(VideoRecordingHandle::new("capture".into(), "same".into()))
    }
    fn tap_frame(&self, _: &VideoRecordingHandle, _: &VideoFrame) -> Result<(), ChannelError> {
        let session = self.session.get().ok_or("no session")?;
        self.camera.ended.get().ok_or("no disconnect callback")?(Arc::clone(session));
        self.writing.notify_one();
        self.resume
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recv_timeout(std::time::Duration::from_secs(5))?;
        assert_eq!(self.stops.load(Relaxed), 0, "stop during tap_frame");
        Ok(())
    }
    fn stop(&self, _: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError> {
        self.stops.fetch_add(1, Relaxed);
        Ok(VideoRecordingResult::new("capture".into()))
    }
}

#[tokio::test]
async fn disconnect_inside_a_write_defers_stop_until_the_write_finishes() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(RoomKitOptions::default());
    let camera = Arc::new(Camera::default());
    let (resume, rx) = std::sync::mpsc::channel();
    let recorder = Arc::new(Recorder {
        camera: Arc::clone(&camera),
        session: OnceLock::new(),
        stops: AtomicUsize::new(0),
        writing: tokio::sync::Notify::new(),
        resume: std::sync::Mutex::new(rx),
    });
    let id = ChannelId::new("camera")?;
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            pipeline: Some(VideoPipelineConfig {
                recorder: Some(Arc::<Recorder>::clone(&recorder)),
                recording_config: Some(VideoRecordingConfig::default()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    kit.register_channel(channel.clone())?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?;
    kit.attach_channel(&room.id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = kit.join(&room.id, &id, VideoJoinOptions::default()).await?;
    drop(recorder.session.set(Arc::clone(&session)));
    let input = Arc::clone(camera.input.get().ok_or("no input callback")?);
    let f = frame()?;
    let writer = std::thread::spawn(move || input(session, f));
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        recorder.writing.notified(),
    )
    .await?;
    let mut close = std::pin::pin!(channel.close());
    assert!(futures_util::poll!(&mut close).is_pending());
    assert_eq!(recorder.stops.load(Relaxed), 0);
    resume.send(())?;
    writer.join().map_err(|_| "camera thread panicked")?;
    close.await?;
    assert_eq!(recorder.stops.load(Relaxed), 1);
    kit.close().await?;
    assert_eq!(recorder.stops.load(Relaxed), 1);
    Ok(())
}
