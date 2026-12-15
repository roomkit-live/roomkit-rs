//! A loopback transport that negotiates video with Alice.
use roomkit::{
    ChannelError,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    video::{
        AudioVideoBackend, CallVideoBackend, VideoBackend, VideoFrame, VideoFrameOptions,
        VideoSession, VideoSessionOptions, VideoSessionState,
    },
    voice::{
        VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession, VoiceSessionOptions, VoiceSessionState,
    },
};
use std::sync::{Arc, Weak};

pub(super) struct Calls(Arc<CallVideoBackend>);
impl Calls {
    pub(super) fn new() -> Arc<Self> {
        Arc::new_cyclic(|owner: &Weak<Self>| {
            Self(Arc::new(CallVideoBackend::new(Weak::<Self>::clone(owner))))
        })
    }
    pub(super) fn send_pixel(&self, call: &VoiceSession) -> Result<(), ChannelError> {
        let video = self.0.get_session(&call.id).ok_or("no video")?;
        let frame = VideoFrame::new(
            vec![255, 0, 0].into(),
            VideoFrameOptions {
                codec: "raw_rgb24".into(),
                width: 1,
                height: 1,
                keyframe: true,
                ..Default::default()
            },
        )?;
        self.0.deliver(&video, &frame);
        Ok(())
    }
}
impl AudioVideoBackend for Calls {
    fn video(&self) -> Arc<dyn VideoBackend> {
        Arc::<CallVideoBackend>::clone(&self.0)
    }
}
impl VoiceBackend for Calls {
    fn name(&self) -> &'static str {
        "loopback"
    }
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        participant: &'a ParticipantId,
        channel: &'a ChannelId,
        _: Option<Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let call = Arc::new(VoiceSession::new(
                participant.to_string(),
                room.clone(),
                participant.clone(),
                channel.clone(),
                VoiceSessionOptions {
                    state: VoiceSessionState::Active,
                    ..Default::default()
                },
            ));
            if participant.as_str() == "alice" {
                let track = Arc::new(VideoSession::new(
                    call.id.clone(),
                    room.clone(),
                    participant.clone(),
                    channel.clone(),
                    VideoSessionOptions {
                        state: VideoSessionState::Active,
                        ..Default::default()
                    },
                ));
                self.0.add(&call, Arc::clone(&track))?;
                self.0.ready(&track);
            }
            Ok(call)
        })
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, call: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some(track) = self.0.get_session(&call.id) {
                self.0.ended(&track);
            }
            Ok(())
        })
    }
}
