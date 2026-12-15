//! The scripted voice peer with an additional video callback.
use super::{MockRealtimeProvider, MockRealtimeProviderOptions, lock};
use crate::{RealtimeAudioVideoProvider, RealtimeVideoCallback};
use roomkit::{video::VideoFrame, voice::VoiceSession};
use std::{
    fmt,
    ops::Deref,
    sync::{Arc, Mutex},
};

/// Model identity of a simulated audio/video peer.
#[derive(Clone, Debug, Default)]
pub struct MockRealtimeAudioVideoProviderOptions {
    /// Override the provider name reported as the model.
    pub model: Option<String>,
}

/// In-memory provider for exercising synchronized video and speech.
#[derive(Default)]
pub struct MockRealtimeAudioVideoProvider {
    voice: MockRealtimeProvider,
    callbacks: Mutex<Vec<RealtimeVideoCallback>>,
}
impl fmt::Debug for MockRealtimeAudioVideoProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockRealtimeAudioVideoProvider")
            .field("voice", &self.voice)
            .finish_non_exhaustive()
    }
}
impl Deref for MockRealtimeAudioVideoProvider {
    type Target = MockRealtimeProvider;
    fn deref(&self) -> &Self::Target {
        &self.voice
    }
}
impl MockRealtimeAudioVideoProvider {
    /// Create a provider without opening any device.
    pub fn new(options: MockRealtimeAudioVideoProviderOptions) -> Self {
        Self {
            voice: MockRealtimeProvider::new(MockRealtimeProviderOptions {
                model: options.model,
                ..Default::default()
            }),
            callbacks: Mutex::default(),
        }
    }
    /// Deliver a frame to every subscriber of this peer.
    pub fn simulate_video(
        &self,
        session: &Arc<VoiceSession>,
        video_frame: VideoFrame,
    ) -> impl Future<Output = ()> + Send {
        let callbacks = lock(&self.callbacks).clone();
        let session = Arc::clone(session);
        async move {
            for callback in callbacks {
                callback(Arc::clone(&session), video_frame.clone());
            }
        }
    }
}
impl RealtimeAudioVideoProvider for MockRealtimeAudioVideoProvider {
    fn on_video(&self, callback: RealtimeVideoCallback) {
        lock(&self.callbacks).push(callback);
    }
}

// The voice-only test double can be plugged into an AV channel without frames.
impl RealtimeAudioVideoProvider for MockRealtimeProvider {}
