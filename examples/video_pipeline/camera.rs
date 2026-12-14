use roomkit::{
    ChannelError,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    video::{
        VideoBackend, VideoFrame, VideoFrameOptions, VideoFuture, VideoOutput,
        VideoReceivedCallback, VideoSession, VideoSessionOptions, VideoSessionReadyCallback,
        VideoSessionState,
    },
};
use std::sync::{Arc, OnceLock};

#[derive(Default)]
pub(super) struct Camera {
    input: OnceLock<VideoReceivedCallback>,
    ready: OnceLock<VideoSessionReadyCallback>,
}
impl Camera {
    pub(super) fn send_pixel(
        &self,
        session: &Arc<VideoSession>,
        rgb: [u8; 3],
    ) -> Result<(), ChannelError> {
        let frame = VideoFrame::new(
            rgb.to_vec().into(),
            VideoFrameOptions {
                codec: "raw_rgb24".into(),
                width: 1,
                height: 1,
                keyframe: true,
                ..Default::default()
            },
        )?;
        self.input.get().ok_or("missing video handler")?(Arc::clone(session), frame);
        Ok(())
    }
}
impl VideoBackend for Camera {
    fn name(&self) -> &'static str {
        "one-pixel camera"
    }
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        participant: &'a ParticipantId,
        channel: &'a ChannelId,
        metadata: Option<Metadata>,
    ) -> VideoFuture<'a, Arc<VideoSession>> {
        Box::pin(async move {
            let options = VideoSessionOptions {
                state: VideoSessionState::Active,
                metadata: metadata.unwrap_or_default(),
                ..Default::default()
            };
            let session = Arc::new(VideoSession::new(
                "sample".into(),
                room.clone(),
                participant.clone(),
                channel.clone(),
                options,
            ));
            self.ready.get().ok_or("missing ready handler")?(Arc::clone(&session));
            Ok(session)
        })
    }
    fn on_video_received(&self, c: VideoReceivedCallback) {
        drop(self.input.set(c));
    }
    fn on_session_ready(&self, c: VideoSessionReadyCallback) {
        drop(self.ready.set(c));
    }
    fn send_video<'a>(&'a self, _: &'a VideoSession, _: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async { Err("capture only".into()) })
    }
    fn disconnect<'a>(&'a self, session: &'a VideoSession) -> VideoFuture<'a> {
        session.state.send_replace(VideoSessionState::Ended);
        Box::pin(async { Ok(()) })
    }
}
