//! Standalone calls, without a room or a channel.
mod lifecycle;
mod media;
mod video;
use crate::{RealtimeAudioVideoProvider, RealtimeVideoCallback, TranscriptionRole};
use lifecycle::{Call, End};
use roomkit::{
    ChannelError,
    model::ParticipantId,
    video::{
        AvatarProvider, VideoBackend, VideoDetectionEvent, VideoEncoderProvider, VideoFrame,
        VideoPipeline, VideoPipelineConfig,
    },
    voice::{VoiceBackend, VoiceFuture, VoiceSession},
};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::watch;

type Listener<T> = Arc<dyn Fn(T) -> VoiceFuture<'static> + Send + Sync>;
type EndListener = Arc<dyn Fn(String, u64, u64) + Send + Sync>;
type TranscriptListener =
    Arc<dyn Fn(TranscriptionRole, String, bool) -> VoiceFuture<'static> + Send + Sync>;
type Unsubscribe = Box<dyn FnOnce() + Send>;
type Completion = watch::Sender<Option<Result<(), String>>>;

/// Media and notifications of a standalone bridge.
#[derive(Clone)]
pub struct RealtimeAVBridgeOptions {
    /// Video facet returned by the same transport's `AudioVideoBackend::video()`.
    pub video_backend: Option<Arc<dyn VideoBackend>>,
    /// Generate video from the provider's original PCM.
    pub avatar: Option<Arc<dyn AvatarProvider>>,
    /// Process provider and avatar frames before taps and encoding.
    pub video_pipeline: Option<VideoPipelineConfig>,
    /// Encode frames for the negotiated output track.
    pub encoder: Option<Arc<dyn VideoEncoderProvider>>,
    /// Placeholder displayed during negotiation.
    pub connecting_frame: Option<VideoFrame>,
    /// Placeholder rate. Defaults to 5 frames per second.
    pub connecting_fps: u32,
    /// Sample rate of audio returned by the provider.
    pub provider_sample_rate: u32,
    /// Instructions passed to the provider.
    pub system_prompt: Option<String>,
    /// Requested provider voice.
    pub voice: Option<String>,
    /// Frame rate used for output timestamps.
    pub video_fps: u32,
    /// Automatically connect incoming sessions on transport readiness and
    /// notify the application after negotiation. Omit for manual connections.
    pub on_call: Option<Listener<Arc<VoiceSession>>>,
    /// Remote hang-up with session ID, video frame count and outbound audio block count.
    pub on_call_ended: Option<EndListener>,
    /// Final utterances only.
    pub on_transcription: Option<TranscriptListener>,
    /// Filter events with the originating session attached.
    pub on_video_detection: Option<Listener<VideoDetectionEvent>>,
}
impl Default for RealtimeAVBridgeOptions {
    fn default() -> Self {
        Self {
            video_backend: None,
            avatar: None,
            video_pipeline: None,
            encoder: None,
            connecting_frame: None,
            connecting_fps: 5,
            provider_sample_rate: 24000,
            system_prompt: None,
            voice: None,
            video_fps: 25,
            on_call: None,
            on_call_ended: None,
            on_transcription: None,
            on_video_detection: None,
        }
    }
}
impl fmt::Debug for RealtimeAVBridgeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeAVBridgeOptions")
            .field("provider_sample_rate", &self.provider_sample_rate)
            .field("video_fps", &self.video_fps)
            .finish_non_exhaustive()
    }
}

/// Optional caller identity for a manual connection.
#[derive(Clone, Debug, Default)]
pub struct BridgeConnectOptions {
    /// Override the participant from the backend call.
    pub participant_id: Option<ParticipantId>,
}

/// Bridge a voice transport directly to a realtime provider. Call
/// [`close`](Self::close) to release the provider. The transport stays with its owner.
#[derive(Clone)]
pub struct RealtimeAVBridge(Arc<Inner>);
impl fmt::Debug for RealtimeAVBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeAVBridge")
            .field("options", &self.0.options)
            .finish_non_exhaustive()
    }
}
#[derive(Default)]
struct State {
    calls: HashMap<String, Arc<Call>>,
    // Reuse of a transport ID can precede the old provider's final words.
    // Provider negotiations, unlike admissions, serialize on that ID.
    transcribing: HashMap<String, Arc<VoiceSession>>,
    closed: bool,
}
struct Inner {
    provider: Arc<dyn RealtimeAudioVideoProvider>,
    backend: Arc<dyn VoiceBackend>,
    options: RealtimeAVBridgeOptions,
    pipeline: Option<VideoPipeline>,
    state: Mutex<State>,
    taps: Mutex<Vec<RealtimeVideoCallback>>,
    subscriptions: Mutex<Vec<Unsubscribe>>,
    finished: Completion,
    avatar: tokio::sync::Mutex<video::AvatarState>,
    encoding: Arc<Mutex<video::EncoderState>>,
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}
impl RealtimeAVBridge {
    /// Wire both directions. Audio-only providers may implement the video
    /// extension with its default method, as for a realtime audio/video channel.
    pub fn new(
        provider: Arc<dyn RealtimeAudioVideoProvider>,
        backend: Arc<dyn VoiceBackend>,
        mut options: RealtimeAVBridgeOptions,
    ) -> Self {
        let inner = Arc::new(Inner {
            provider,
            backend,
            pipeline: options.video_pipeline.take().map(VideoPipeline::new),
            options,
            state: Mutex::default(),
            taps: Mutex::default(),
            subscriptions: Mutex::default(),
            finished: watch::channel(None).0,
            avatar: tokio::sync::Mutex::default(),
            encoding: Arc::default(),
        });
        inner.wire();
        Self(inner)
    }
    /// Observe each processed frame, including on transports without video.
    pub fn add_video_tap(&self, callback: RealtimeVideoCallback) {
        lock(&self.0.taps).push(callback);
    }
    /// Connect one call. A replacement waits for the previous disconnect.
    ///
    /// # Errors
    /// Fails on duplicate admission, a closed bridge or failed negotiation.
    pub async fn connect(
        &self,
        backend_session: Arc<VoiceSession>,
        options: BridgeConnectOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        self.0
            .begin(
                backend_session,
                options.participant_id,
                &tokio::runtime::Handle::current(),
            )?
            .wait()
            .await
    }
    /// Release a provider session. Cancellation leaves its cleanup running.
    ///
    /// # Errors
    /// Reports a failed provider disconnect.
    pub async fn disconnect(&self, session_id: &str) -> Result<(), ChannelError> {
        let call = lock(&self.0.state).calls.get(session_id).cloned();
        if let Some(call) = call {
            call.end(End::Local);
            lifecycle::wait(&call.finished).await?;
        }
        Ok(())
    }
    /// End all calls, detach listeners and release all owned resources once.
    ///
    /// # Errors
    /// All callers observe the first shutdown failure.
    pub async fn close(&self) -> Result<(), ChannelError> {
        let start = {
            let mut state = lock(&self.0.state);
            !std::mem::replace(&mut state.closed, true)
        };
        if start {
            let inner = Arc::clone(&self.0);
            tokio::spawn(async move {
                let result = inner.shutdown().await.map_err(|e| e.to_string());
                inner.finished.send_replace(Some(result));
            });
        }
        lifecycle::wait(&self.0.finished).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MockRealtimeAudioVideoProvider, MockRealtimeTransport};
    use roomkit::{
        model::{ChannelId, RoomId},
        video::{CallVideoBackend, VideoSession, VideoSessionOptions},
        voice::VoiceSessionOptions,
    };

    // Python: tests/voice/realtime/test_realtime_bridge.py::test_bridge_discards_old_audio_and_video_when_an_id_is_reused
    #[tokio::test]
    async fn a_stale_track_with_identical_fields_is_not_a_video_destination()
    -> Result<(), ChannelError> {
        let transport: Arc<dyn VoiceBackend> = Arc::new(MockRealtimeTransport::new());
        let video = Arc::new(CallVideoBackend::new(Arc::downgrade(&transport)));
        let caller = || -> Result<_, ChannelError> {
            Ok(Arc::new(VoiceSession::new(
                "reused".into(),
                RoomId::new("room")?,
                ParticipantId::new("caller")?,
                ChannelId::new("phone")?,
                VoiceSessionOptions::default(),
            )))
        };
        let old = caller()?;
        let track = Arc::new(VideoSession::new(
            old.id.clone(),
            old.room_id.clone(),
            old.participant_id.clone(),
            old.channel_id.clone(),
            VideoSessionOptions::default(),
        ));
        video.add(&old, track)?;
        let bridge = RealtimeAVBridge::new(
            Arc::new(MockRealtimeAudioVideoProvider::default()),
            transport,
            RealtimeAVBridgeOptions {
                video_backend: Some(video),
                ..Default::default()
            },
        );
        let peer = bridge
            .connect(caller()?, BridgeConnectOptions::default())
            .await?;
        let call = lock(&bridge.0.state)
            .calls
            .get(&peer.id)
            .cloned()
            .ok_or("missing audio call")?;
        assert!(call.track.is_none());
        bridge.close().await
    }
}
