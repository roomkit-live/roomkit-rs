//! An incoming audio call with optional video, shared by integration tests.
use roomkit::{
    ChannelError,
    model::{ChannelId, ParticipantId, RoomId},
    video::{
        AudioVideoBackend, CallVideoBackend, VideoBackend, VideoSession, VideoSessionOptions,
        VideoSessionState,
    },
    voice::{
        VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession, VoiceSessionOptions, VoiceSessionState,
    },
};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

type Ready = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;
type OnInterrupt = Box<dyn FnOnce(&VoiceSession) + Send>;

pub(super) struct Calls {
    ready: std::sync::OnceLock<Ready>,
    pub(super) on_interrupt: std::sync::Mutex<Option<OnInterrupt>>,
    pub(super) tracks: Arc<CallVideoBackend>,
    pub(super) audio: tokio::sync::broadcast::Sender<String>,
    pub(super) disconnects: AtomicUsize,
}
impl Calls {
    pub(super) fn new(output: Option<Arc<dyn VideoBackend>>) -> Arc<Self> {
        Arc::new_cyclic(|owner: &Weak<Self>| {
            let mut video = CallVideoBackend::new(Weak::<Self>::clone(owner));
            if let Some(output) = output {
                video = video.with_output(output);
            }
            Self {
                tracks: Arc::new(video),
                ready: std::sync::OnceLock::new(),
                on_interrupt: std::sync::Mutex::default(),
                disconnects: AtomicUsize::new(0),
                audio: tokio::sync::broadcast::channel(16).0,
            }
        })
    }
    pub(super) fn incoming(
        &self,
        room: &RoomId,
        who: &str,
        video: bool,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        self.incoming_on(room, who, video, ChannelId::new("call")?)
    }
    pub(super) fn incoming_on(
        &self,
        room: &RoomId,
        who: &str,
        video: bool,
        id: ChannelId,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let pid = ParticipantId::new(who)?;
        let call = Arc::new(VoiceSession::new(
            who.into(),
            room.clone(),
            pid.clone(),
            id.clone(),
            VoiceSessionOptions {
                state: VoiceSessionState::Active,
                ..Default::default()
            },
        ));
        if video {
            let session = Arc::new(VideoSession::new(
                who.into(),
                room.clone(),
                pid,
                id,
                VideoSessionOptions {
                    state: VideoSessionState::Active,
                    ..Default::default()
                },
            ));
            self.tracks.add(&call, Arc::clone(&session))?;
            self.tracks.ready(&session);
        }
        if let Some(ready) = self.ready.get() {
            ready(Arc::clone(&call));
        }
        Ok(call)
    }
}
impl VoiceBackend for Calls {
    fn name(&self) -> &'static str {
        "phone"
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, audio: VoiceAudio<'a>) -> VoiceFuture<'a> {
        use futures_util::TryStreamExt;
        Box::pin(async move {
            if let VoiceAudio::Stream(mut chunks) = audio {
                while chunks.try_next().await?.is_some() {}
            }
            Ok(())
        })
    }
    fn send_audio_sync(
        self: Arc<Self>,
        session: Arc<VoiceSession>,
        _: roomkit::voice::AudioChunk,
    ) -> Result<(), ChannelError> {
        drop(self.audio.send(session.id.clone()));
        Ok(())
    }
    fn on_session_ready(&self, callback: Ready) -> Option<Box<dyn FnOnce() + Send>> {
        drop(self.ready.set(callback));
        Some(Box::new(|| {}))
    }
    fn interrupt(&self, session: &VoiceSession) {
        let callback = self
            .on_interrupt
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(callback) = callback {
            callback(session);
        }
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.disconnects.fetch_add(1, Relaxed);
            if let Some(video) = self.tracks.get_session(&session.id) {
                self.tracks.ended(&video);
            }
            Ok(())
        })
    }
}
impl AudioVideoBackend for Calls {
    fn video(&self) -> Arc<dyn VideoBackend> {
        Arc::<CallVideoBackend>::clone(&self.tracks)
    }
}
