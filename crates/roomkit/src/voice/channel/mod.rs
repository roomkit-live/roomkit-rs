//! A room transport that recognizes speech and speaks room replies (RFC §12.2).
mod delivery;
mod idle;
mod input;
mod interruption;
mod session;
pub use idle::WaitPlaybackDoneOptions;
pub use session::VoiceChannelSession;

use super::{SttProvider, TtsProvider, VoiceBackend, VoiceSession};
use crate::{
    ChannelError, ConversationStore, FrameworkAwareChannel, InMemoryStore, RoomKitError,
    WeakRoomKit,
    model::{ChannelBinding, ChannelId, RoomId},
};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
};
use tokio::sync::{mpsc, watch};

/// Settings of a cascaded voice channel (RFC §12.2, continuous recognition).
#[derive(Clone)]
pub struct VoiceChannelOptions {
    /// Recognize incoming audio.
    pub stt: Option<Arc<dyn SttProvider>>,
    /// Speak text delivered by the room.
    pub tts: Option<Arc<dyn TtsProvider>>,
    /// Transport for microphone input and speaker output.
    pub backend: Option<Arc<dyn VoiceBackend>>,
    /// Let incoming speech interrupt a response.
    pub enable_barge_in: bool,
    /// TTS voice keyed by the channel that generated the reply.
    pub voice_map: HashMap<String, String>,
    /// Close the speech providers when the channel closes.
    pub close_providers: bool,
}

impl Default for VoiceChannelOptions {
    fn default() -> Self {
        Self {
            stt: None,
            tts: None,
            backend: None,
            enable_barge_in: true,
            voice_map: HashMap::new(),
            close_providers: true,
        }
    }
}

impl fmt::Debug for VoiceChannelOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VoiceChannelOptions")
            .field("stt", &self.stt.as_ref().map(|p| p.name()))
            .field("tts", &self.tts.as_ref().map(|p| p.name()))
            .field("backend", &self.backend.as_ref().map(|p| p.name()))
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A bidirectional voice transport. Register it with [`crate::framework_aware`]
/// so recognized turns enter the same room as the attached intelligence channels.
pub struct VoiceChannel<S: ConversationStore = InMemoryStore>(Arc<Inner<S>>);

struct Inner<S: ConversationStore> {
    id: ChannelId,
    options: VoiceChannelOptions,
    kit: OnceLock<WeakRoomKit<S>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    closed: bool,
    sessions: HashMap<String, Arc<Bound>>,
    unsubscribe: Vec<Box<dyn FnOnce() + Send>>,
}

struct Bound {
    session: Arc<VoiceSession>,
    binding: Mutex<ChannelBinding>,
    audio: Mutex<Option<mpsc::Sender<super::AudioChunk>>>,
    finished: watch::Sender<Option<Result<(), String>>>,
    stopped: watch::Sender<bool>,
    cut: watch::Sender<u64>,
    playback: idle::SessionPlayback,
    playback_start: Mutex<Option<std::time::Duration>>,
    echo_tail: Mutex<Option<(String, tokio::time::Instant)>>,
    duration: Mutex<Option<std::time::Duration>>,
    words: Mutex<String>,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<S: ConversationStore> Clone for VoiceChannel<S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}
impl<S: ConversationStore> fmt::Debug for VoiceChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VoiceChannel")
            .field("channel_id", &self.0.id)
            .field("options", &self.0.options)
            .finish_non_exhaustive()
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Create a voice channel. Devices and providers are used when a session binds.
    ///
    /// # Errors
    /// This continuous channel requires a streaming recognizer and cannot yet
    /// carry diarized speakers into the room (RFC §12.2.3).
    pub fn new(channel_id: ChannelId, options: VoiceChannelOptions) -> Result<Self, ChannelError> {
        if let Some(stt) = &options.stt {
            if stt.supports_diarization() {
                return Err("voice channel does not support diarizing STT".into());
            }
            if !stt.supports_streaming() {
                return Err("continuous voice input requires streaming STT".into());
            }
        }
        Ok(Self(Arc::new(Inner {
            id: channel_id,
            options,
            kit: OnceLock::new(),
            state: Mutex::default(),
        })))
    }

    /// Transport shared by this channel's sessions.
    pub fn backend(&self) -> Option<&Arc<dyn VoiceBackend>> {
        self.0.options.backend.as_ref()
    }

    /// Bind an accepted transport session to its room and start continuous recognition.
    ///
    /// # Errors
    /// The binding belongs to a different room or channel, the session id is in use,
    /// the channel has closed, or recognition needs a registered framework.
    pub fn bind_session(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
    ) -> Result<VoiceChannelSession, ChannelError> {
        if session.room_id != *room_id
            || binding.room_id != *room_id
            || binding.channel_id != self.0.id
            || session.channel_id != self.0.id
        {
            return Err("voice session and binding must belong to this channel and room".into());
        }
        let mut state = lock(&self.0.state);
        if state.closed {
            return Err("voice channel is closed".into());
        }
        if state.sessions.contains_key(&session.id) {
            return Err("voice session is already bound".into());
        }
        let (audio, rx) = mpsc::channel(128);
        let bound = Arc::new(Bound {
            session,
            binding: Mutex::new(binding),
            audio: Mutex::new(Some(audio)),
            finished: watch::channel(None).0,
            stopped: watch::channel(false).0,
            cut: watch::channel(0).0,
            playback: idle::SessionPlayback::default(),
            playback_start: Mutex::default(),
            echo_tail: Mutex::default(),
            duration: Mutex::default(),
            words: Mutex::default(),
            worker: Mutex::default(),
        });
        if let Some(stt) = self.0.options.stt.as_ref() {
            let kit = self
                .0
                .kit
                .get()
                .ok_or("register the voice channel with framework_aware before binding STT")?;
            let worker = input::start(
                kit.clone(),
                Arc::clone(stt),
                Arc::clone(&bound),
                rx,
                self.0.options.enable_barge_in,
                self.0.options.backend.clone(),
            );
            *lock(&bound.worker) = Some(worker);
        }
        if self.0.options.stt.is_none() {
            bound.finished.send_replace(Some(Ok(())));
        }
        state
            .sessions
            .insert(bound.session.id.clone(), Arc::clone(&bound));
        Ok(VoiceChannelSession(bound))
    }

    /// Unbind only this session and cancel its input and playback.
    pub fn unbind_session(&self, session: &VoiceSession) {
        let bound = {
            let mut state = lock(&self.0.state);
            state
                .sessions
                .get(&session.id)
                .is_some_and(|b| std::ptr::eq(b.session.as_ref(), session))
                .then(|| state.sessions.remove(&session.id))
                .flatten()
        };
        if let Some(bound) = bound {
            self.stop(&bound);
        }
    }

    fn stop(&self, bound: &Bound) {
        bound.stopped.send_replace(true);
        lock(&bound.audio).take();
        bound.cut.send_modify(|v| *v = v.wrapping_add(1));
        if let Some(backend) = &self.0.options.backend {
            backend.interrupt(&bound.session);
        }
        if let Some(tts) = &self.0.options.tts {
            tts.release_context(&bound.session.id);
        }
    }

    fn sessions(&self, room: &RoomId) -> Vec<Arc<Bound>> {
        lock(&self.0.state)
            .sessions
            .values()
            .filter(|b| &b.session.room_id == room)
            .cloned()
            .collect()
    }

    async fn shutdown(&self) {
        let (sessions, unsubscribe) = {
            let mut state = lock(&self.0.state);
            if state.closed {
                return;
            }
            state.closed = true;
            (
                std::mem::take(&mut state.sessions),
                std::mem::take(&mut state.unsubscribe),
            )
        };
        for remove in unsubscribe {
            remove();
        }
        for bound in sessions.values() {
            self.stop(bound);
        }
        for bound in sessions.into_values() {
            let worker = lock(&bound.worker).take();
            if let Some(worker) = worker
                && tokio::task::try_id() != Some(worker.id())
            {
                let _finished = worker.await;
            }
        }
        let o = &self.0.options;
        if o.close_providers {
            if let Some(stt) = &o.stt
                && let Err(error) = stt.close().await
            {
                tracing::warn!(%error, "closing voice STT");
            }
            if let Some(tts) = &o.tts
                && let Err(error) = tts.close().await
            {
                tracing::warn!(%error, "closing voice TTS");
            }
        }
        if let Some(backend) = &o.backend
            && let Err(error) = backend.close().await
        {
            tracing::warn!(%error, "closing voice backend");
        }
    }
}

impl<S: ConversationStore> FrameworkAwareChannel<S> for VoiceChannel<S> {
    fn set_framework(&self, framework: WeakRoomKit<S>) -> Result<(), RoomKitError> {
        self.0
            .kit
            .set(framework)
            .map_err(|_| RoomKitError::Value("voice channel already registered".into()))?;
        self.subscribe();
        Ok(())
    }
}
