//! A room transport that recognizes speech and speaks room replies (RFC §12.2).
pub(crate) mod av;
mod avatar;
mod batch;
mod capture;
mod delivery;
mod dialogue;
mod join;
mod media;
pub use dialogue::TtsContextConfig;
pub use join::JoinOptions;
mod diarization;
mod direct_cut;
pub use direct_cut::{InterruptAllOptions, InterruptOptions};
mod distribution;
mod dsp;
mod ending;
mod formats;
mod history;
mod idle;
pub use ending::HangUpOptions;
mod input;
mod interruption;
mod language;
mod native_report;
pub(in crate::voice) mod output;
mod pcm_chunks;
mod recording;
mod say;
mod segmented;
mod sentences;
mod session;
mod signals;
mod speakers;
mod transfer;
mod unheard;
mod wav;
pub use batch::FlushSttOptions;
pub(super) use idle::SessionPlayback;
pub use idle::WaitPlaybackDoneOptions;
pub use say::{PlayOptions, SendDtmfOptions};
pub use session::VoiceChannelSession;
pub use speakers::SpeakerChangeEvent;
pub use wav::WavSource;

use super::pipeline::{AudioPipelineConfig, PipelineDebugTaps, VadProvider};
use super::{
    StreamingSttAdapter, StreamingTtsAdapter, SttMode, SttProvider, TtsMode, TtsProvider,
    VoiceBackend, VoiceSession,
};
use crate::{
    ChannelError, ConversationStore, FrameworkAwareChannel, InMemoryStore, RoomKitError,
    WeakRoomKit,
    model::{ChannelBinding, ChannelId, RoomId},
};
use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{mpsc, watch};

/// Settings of a cascaded voice channel (RFC §12.2, continuous recognition).
#[derive(Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent options mirror VoiceChannel's Python constructor"
)]
pub struct VoiceChannelOptions {
    /// Room audio is included unless an explicit configuration opts out (RFC §12.11).
    pub recording: Option<crate::recorder::ChannelRecordingConfig>,
    /// Deliver replies over the live transport (default true). Offline storage is unsupported.
    pub streaming: bool,
    /// Drop excess input frames in each per-session one-second window.
    pub max_audio_frames_per_second: Option<usize>,
    /// Limit the spoken copy of a room reply, after sentence hooks.
    pub max_sentences: Option<usize>,
    /// Optional automatic silence, unanswered and absolute deadlines.
    pub session_ending: Option<super::SessionEnding>,
    /// Recognize incoming audio.
    pub stt: Option<Arc<dyn SttProvider>>,
    /// Recognition policy, independent of streaming reply delivery.
    pub stt_mode: SttMode,
    /// Automatically select and release recognition languages per session.
    pub stt_language_lock: Option<Arc<super::SttLanguageLock>>,
    /// Accumulate processed microphone audio until the application calls `flush_stt`.
    pub batch_mode: bool,
    /// Speak text delivered by the room.
    pub tts: Option<Arc<dyn TtsProvider>>,
    /// Delivery of streamed text to the synthesizer. Defaults to automatic.
    pub tts_mode: TtsMode,
    /// Session history offered to synthesizers that request context. Audio is opt-in.
    pub tts_context: TtsContextConfig,
    /// Optional filter applied to the spoken copy of each reply (RFC §12.2).
    pub tts_filter: Option<Arc<dyn super::TtsStreamFilter>>,
    /// Transport for microphone input and speaker output.
    pub backend: Option<Arc<dyn VoiceBackend>>,
    /// Optional forwarding or mixing for the channel's rooms.
    pub bridge: Option<super::AudioBridgeConfig>,
    /// Optional audio processing (RFC §12.3). A VAD supplies local speech boundaries.
    pub pipeline: Option<AudioPipelineConfig>,
    /// Name plain STT transcripts from the dominant pipeline speaker (RFC §12.2.3).
    pub pipeline_speakers: bool,
    /// Let incoming speech interrupt a response.
    pub enable_barge_in: bool,
    /// Minimum played milliseconds before a legacy immediate interruption (default 200).
    pub barge_in_threshold_ms: u32,
    /// Explicit interruption strategy, overriding the pipeline and `enable_barge_in`.
    pub interruption: Option<super::InterruptionConfig>,
    /// TTS voice keyed by the channel that generated the reply.
    pub voice_map: HashMap<String, String>,
    /// Close the speech providers when the channel closes.
    pub close_providers: bool,
}

impl VoiceChannelOptions {
    fn interruption_config(&self) -> Option<&super::InterruptionConfig> {
        self.interruption
            .as_ref()
            .or_else(|| self.pipeline.as_ref()?.interruption.as_ref())
    }

    fn barge_in_enabled(&self) -> bool {
        self.interruption_config()
            .map_or(self.enable_barge_in, |config| {
                config.strategy != super::InterruptionStrategy::Disabled
            })
    }

    fn played_threshold(&self) -> std::time::Duration {
        let ms = self
            .interruption_config()
            .map_or(self.barge_in_threshold_ms, |c| c.allow_during_first_ms);
        std::time::Duration::from_millis(u64::from(ms))
    }

    fn native_aec_taps(&self, transport: Option<&dyn VoiceBackend>) -> bool {
        transport.is_some_and(VoiceBackend::feeds_aec_reference)
            && self
                .pipeline
                .as_ref()
                .and_then(|p| p.debug_taps.as_ref())
                .is_some_and(PipelineDebugTaps::wants_aec_input)
    }

    fn capture_stages(&self, stream: &str) -> capture::CaptureStages {
        let capabilities = self
            .backend
            .as_ref()
            .map_or(super::VoiceCapability::NONE, |backend| {
                backend.capabilities()
            });
        let taps = self.pipeline.as_ref().and_then(|p| {
            let native_aec = self
                .backend
                .as_ref()
                .is_some_and(|b| b.feeds_aec_reference());
            p.debug_taps
                .as_ref()?
                .channel_session(stream, native_aec, p.vad.is_some())
        });
        capture::CaptureStages::new(self.pipeline.as_ref(), capabilities, stream, None, taps)
    }

    fn select_tts(&mut self) -> Result<(), ChannelError> {
        let Some(tts) = &self.tts else {
            if self.tts_mode != TtsMode::Auto {
                return Err("tts_mode requires a TTS provider".into());
            }
            return Ok(());
        };
        let native = tts.supports_streaming_input();
        let adapt = match self.tts_mode {
            TtsMode::Auto => !native && tts.supports_sentence_synthesis(),
            TtsMode::Native if !native => {
                return Err("native TTS requires streaming text input".into());
            }
            TtsMode::Adapted => true,
            TtsMode::Native | TtsMode::Batch => false,
        };
        if adapt {
            self.tts = Some(Arc::new(StreamingTtsAdapter::new(Arc::clone(tts))?));
        }
        Ok(())
    }

    fn select_stt(&mut self) -> Result<(), ChannelError> {
        let mode = self.stt_mode;
        let Some(stt) = &self.stt else {
            if mode != SttMode::Auto {
                return Err("stt_mode requires an STT provider".into());
            }
            return Ok(());
        };
        if self.batch_mode {
            if !matches!(mode, SttMode::Auto | SttMode::Batch) {
                return Err("batch_mode requires auto or batch STT".into());
            }
            return Ok(());
        }
        let vad = self.pipeline.as_ref().is_some_and(|p| p.vad.is_some());
        let native = stt.supports_streaming();
        let eligible = vad && !native && !stt.supports_diarization();
        let adapt = match mode {
            SttMode::Auto => eligible && stt.supports_batch_previews(),
            SttMode::Native if !native || (vad && stt.supports_diarization()) => {
                return Err("native STT requires a streaming recognizer for this input".into());
            }
            SttMode::Batch if !vad => {
                return Err("batch STT requires a local VAD or batch_mode=true".into());
            }
            SttMode::Adapted if !eligible => {
                return Err("adapted STT requires a local VAD and a plain batch recognizer".into());
            }
            SttMode::Adapted => true,
            SttMode::Native | SttMode::Batch => false,
        };
        if adapt {
            self.stt = Some(Arc::new(StreamingSttAdapter::new(
                Arc::clone(stt),
                super::StreamingSttAdapterOptions::default(),
            )?));
        }
        Ok(())
    }

    fn recognizer_for_binding(&self, local: bool) -> Result<BoundRecognizer, ChannelError> {
        let Some(stt) = &self.stt else {
            return Ok(BoundRecognizer::default());
        };
        let native = stt.supports_diarization();
        let recognizer = if local && native {
            stt.open_diarization_session()?
        } else {
            Arc::clone(stt)
        };
        // A diarizing recognizer behind a local VAD receives complete segments.
        let streams_words =
            !(self.batch_mode || self.stt_mode == SttMode::Batch || local && native)
                && recognizer.supports_streaming();
        Ok(BoundRecognizer {
            provider: Some(recognizer),
            diarizes: native,
            streams_words,
        })
    }
}

impl Default for VoiceChannelOptions {
    fn default() -> Self {
        Self {
            recording: None,
            streaming: true,
            max_audio_frames_per_second: None,
            max_sentences: None,
            stt: None,
            stt_mode: SttMode::Auto,
            session_ending: None,
            stt_language_lock: None,
            batch_mode: false,
            tts: None,
            tts_mode: TtsMode::Auto,
            tts_filter: None,
            tts_context: TtsContextConfig::default(),
            backend: None,
            bridge: None,
            pipeline: None,
            pipeline_speakers: false,
            enable_barge_in: true,
            barge_in_threshold_ms: 200,
            interruption: None,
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
    traces: crate::ChannelTraces,
    avatar: OnceLock<Arc<avatar::Avatar>>,
    video: OnceLock<crate::VideoChannel>,
    media: Arc<media::Media>,
    voices: Mutex<HashMap<String, String>>,
    output: Option<Arc<output::Output>>,
    judgments: Arc<tokio::sync::RwLock<()>>,
    id: ChannelId,
    dsp: dsp::Inbound,
    options: VoiceChannelOptions,
    kit: OnceLock<WeakRoomKit<S>>,
    state: Mutex<State>,
    recording_reports: recording::Reports,
}

#[derive(Default)]
struct State {
    backends: Vec<Arc<dyn VoiceBackend>>,
    ready_on_activation: Vec<std::sync::Weak<dyn VoiceBackend>>,
    closed: bool,
    sessions: HashMap<String, Arc<Bound>>,
    transfers: HashMap<String, transfer::Handoff>,
    unsubscribe: Vec<Box<dyn FnOnce() + Send>>,
}

#[derive(Default)]
struct BoundRecognizer {
    provider: Option<Arc<dyn SttProvider>>,
    diarizes: bool,
    streams_words: bool,
}

#[derive(PartialEq, Eq)]
enum RecognitionMode {
    Sequential,
    Kept,
    Diarized,
}

impl BoundRecognizer {
    fn mode(&self, local: bool) -> RecognitionMode {
        if self.diarizes {
            RecognitionMode::Diarized
        } else if !local
            && self
                .provider
                .as_ref()
                .is_some_and(|p| p.keeps_stream_across_turns())
        {
            RecognitionMode::Kept
        } else {
            RecognitionMode::Sequential
        }
    }
}

struct Prepared<'a, S> {
    kit: Option<&'a WeakRoomKit<S>>,
    recognizer: BoundRecognizer,
    stages: Stages,
}

struct Stages {
    admitted: Arc<AtomicBool>,
    capture: capture::CaptureStages,
    recording: Option<Arc<recording::Recording>>,
    stopped: watch::Sender<bool>,
    output: Option<Arc<output::OutputStream>>,
    monitor: Option<native_report::Monitor>,
    dsp: bool,
    needs_release_runtime: bool,
}

struct Bound {
    room_id: RoomId,
    admitted: Arc<AtomicBool>,
    channel_type: crate::model::ChannelType,
    video: OnceLock<av::Track>,
    room_audio: OnceLock<crate::recorder::SessionAudio>,
    readiness: Mutex<signals::Readiness>,
    bridge_converter: Mutex<Option<super::pipeline::pcm_stream::PcmStream>>,
    media: Arc<media::Media>,
    backend: Option<Arc<dyn VoiceBackend>>,
    activity: ending::Activity,
    hooks: Option<crate::turns::ChannelTurnHooks>,
    digits: signals::Digits,
    levels: signals::Levels,
    language: language::Language,
    frame_limit: Option<session::FrameLimit>,
    dsp: dsp::Inbound,
    metrics: super::pipeline::metrics::Metrics,
    session_span: Mutex<Option<crate::telemetry::OpenSpan>>,
    unheard: unheard::Unheard,
    native_report: Option<native_report::Monitor>,
    batch: Option<Mutex<batch::Buffer>>,
    recording: Option<Arc<recording::Recording>>,
    output: Option<Arc<output::OutputStream>>,
    capture: Mutex<capture::CaptureStages>,
    native_inputs: Option<Mutex<capture::NativeInputs>>,
    filters_audio: bool,
    speech_taps: Option<super::pipeline::DebugTapSession>,
    input_format: Option<super::AudioFormat>,
    feed_order: tokio::sync::Mutex<()>,
    diarization: Option<Arc<diarization::Stage>>,
    pipeline_speakers: bool,
    recognition: RecognitionMode,
    speakers: Mutex<speakers::SpeakerTracker>,
    played_threshold: std::time::Duration,
    release_runtime: Option<tokio::runtime::Handle>,
    vad: Option<Mutex<Arc<dyn VadProvider>>>,
    session: Arc<VoiceSession>,
    binding: Mutex<ChannelBinding>,
    audio: Mutex<Option<mpsc::Sender<capture::Input>>>,
    finished: watch::Sender<Option<Result<(), String>>>,
    stopped: watch::Sender<bool>,
    released: watch::Sender<bool>,
    cut: watch::Sender<u64>,
    speaker_replies: Mutex<
        HashMap<crate::model::EventId, tokio::sync::oneshot::Sender<interruption::SpeakerCut>>,
    >,
    playing: Mutex<interruption::Playback>,
    dialogue: dialogue::Dialogue,
    playback_history: history::History,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    probes: OnceLock<mpsc::Sender<tokio::sync::oneshot::Sender<()>>>,
}

impl State {
    fn check_can_bind(&self, session_id: &str) -> Result<(), ChannelError> {
        if self.closed {
            return Err("voice channel is closed".into());
        }
        if self.sessions.contains_key(session_id) {
            return Err("voice session is already bound".into());
        }
        Ok(())
    }
}

impl Bound {
    fn concurrent(&self) -> bool {
        self.recognition != RecognitionMode::Sequential
    }
    fn diarized(&self) -> bool {
        self.recognition == RecognitionMode::Diarized
    }

    fn protects_reply(&self, id: u64) -> bool {
        self.unheard.enabled()
            && !self.session.playback.is_direct(id)
            && lock(&self.playing).waiting_for_audio(id, &self.unheard)
    }

    fn admitted(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }

    fn publish(&self) -> Result<(), ChannelError> {
        self.session.admit_room(&self.room_id)?;
        self.admitted.store(true, Ordering::Release);
        Ok(())
    }

    fn accepts_microphone(&self) -> bool {
        let binding = lock(&self.binding);
        self.admitted() && !binding.muted && binding.access.writes()
    }

    fn input_open(&self) -> bool {
        lock(&self.audio)
            .as_ref()
            .is_some_and(|sender| !sender.is_closed())
    }

    fn filters_audio(&self) -> bool {
        self.filters_audio
    }
    fn release_stages(&self) {
        lock(&self.bridge_converter).take();
        if let Some(stage) = &self.diarization {
            stage.release(&self.session.id);
        }
        if let Some(output) = &self.output {
            output.finish();
        }
        if let Some(vad) = &self.vad {
            lock(vad).reset(&self.session.id);
        }
        lock(&self.capture).finish(&self.session.id);
        let span = lock(&self.session_span).take();
        if let Some(span) = span {
            span.end(crate::model::Metadata::new());
        }
    }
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
    /// Continuous input requires streaming STT. Batch input requires a plain STT and no VAD. Speaker labels require a continuous streaming recognizer.
    /// Transport output must be 16-bit PCM. Format and VAD errors are reported before opening the microphone.
    pub fn new(
        channel_id: ChannelId,
        mut options: VoiceChannelOptions,
    ) -> Result<Self, ChannelError> {
        if let Some(pipeline) = &mut options.pipeline {
            formats::prepare(pipeline)?;
            pipeline.prepare_gain()?;
        }
        batch::validate(&options)?;
        options.select_stt()?;
        options.select_tts()?;
        if let Some(limits) = options.session_ending {
            limits.validate()?;
        }
        if options.stt_language_lock.is_some()
            && options
                .stt
                .as_ref()
                .is_none_or(|s| !s.supports_language_override())
        {
            return Err("stt_language_lock requires STT with language override support".into());
        }
        if options.max_sentences == Some(0) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "max_sentences must be at least 1",
            )
            .into());
        }
        options.tts_context.validate()?;
        let pipeline = options.pipeline.as_ref();
        if options.pipeline_speakers && pipeline.is_none_or(|p| p.diarization.is_none()) {
            return Err("pipeline_speakers requires a diarization stage".into());
        }
        let vad = pipeline.and_then(|p| p.vad.as_ref());
        if let Some(taps) = pipeline.and_then(|p| p.debug_taps.as_ref()) {
            taps.validate()?;
        }
        if let Some(stt) = &options.stt {
            if !options.batch_mode && vad.is_none() && stt.requires_stream_end() {
                return Err("this STT provider requires a local VAD or batch mode".into());
            }
            if stt.supports_diarization()
                && ((vad.is_some() && !stt.supports_segmented_diarization())
                    || (vad.is_none() && !stt.supports_streaming()))
            {
                return Err(
                    "diarizing STT requires continuous streaming or session-scoped recognition with a local VAD".into(),
                );
            }
            if !options.batch_mode && !stt.supports_streaming() && vad.is_none() {
                return Err("continuous voice input requires streaming STT".into());
            }
        }
        if let Some((vad, config)) = vad.zip(pipeline.and_then(|p| p.vad_config.as_ref())) {
            vad.configure(config)?;
        }
        if let Some(detector) = pipeline.and_then(|p| p.turn_detector.as_ref()) {
            detector.warmup()?;
        }
        let output = pipeline.and_then(|p| {
            let echo = super::pipeline::echo::EchoRouting::configured(
                p,
                super::VoiceCapability::NONE,
                false,
            );
            output::Output::with_echo(p, echo)
        });
        let unsubscribe = output
            .as_ref()
            .zip(options.backend.as_deref())
            .and_then(|(out, backend)| out.subscribe_playback(backend));
        Ok(Self(Arc::new(Inner {
            traces: crate::ChannelTraces::default(),
            dsp: dsp::Inbound::new(pipeline.and_then(|p| p.inbound_dsp_threads))?,
            output,
            judgments: Arc::default(),
            id: channel_id,
            media: Arc::new(media::Media::new(options.bridge.clone())),
            voices: Mutex::new(std::mem::take(&mut options.voice_map)),
            options,
            avatar: OnceLock::new(),
            video: OnceLock::new(),
            kit: OnceLock::new(),
            recording_reports: recording::Reports::default(),
            state: Mutex::new(State {
                unsubscribe: unsubscribe.into_iter().collect(),
                ..Default::default()
            }),
        })))
    }

    /// Merge per-agent voice IDs for subsequent replies, replacing existing entries by channel ID.
    pub fn update_voice_map(&self, entries: HashMap<String, String>) {
        lock(&self.0.voices).extend(entries);
    }

    /// Transport shared by this channel's sessions.
    pub fn backend(&self) -> Option<&Arc<dyn VoiceBackend>> {
        self.0.options.backend.as_ref()
    }

    fn bind_output(
        &self,
        session: &VoiceSession,
        capture: &mut capture::CaptureStages,
        backend: Option<&dyn VoiceBackend>,
    ) -> Result<Option<Arc<output::OutputStream>>, ChannelError> {
        let output = self
            .0
            .output
            .as_ref()
            .map(|p| p.for_transport(session, backend))
            .transpose()?;
        if let Some(out) = output.as_ref().filter(|out| out.observes_capture()) {
            capture.set_echo(Arc::<output::OutputStream>::clone(out));
        }
        Ok(output)
    }

    fn framework_for_input(&self, active: bool) -> Result<Option<&WeakRoomKit<S>>, ChannelError> {
        if !active {
            return Ok(None);
        }
        let kit =
            self.0.kit.get().ok_or(
                "register the voice channel with framework_aware before binding voice input",
            )?;
        Ok(Some(kit))
    }

    fn check_binding(
        &self,
        session: &VoiceSession,
        room_id: &RoomId,
        binding: &ChannelBinding,
        moving: bool,
    ) -> Result<(), ChannelError> {
        if session.state() == super::VoiceSessionState::Ended {
            return Err("cannot bind an ended voice session".into());
        }
        if (!moving && !session.accepts_room(room_id))
            || binding.room_id != *room_id
            || binding.channel_id != self.0.id
            || (session.routing_channel() != &self.0.id && self.0.video.get().is_none())
        {
            return Err("voice session and binding must belong to this channel and room".into());
        }
        Ok(())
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
        self.bind_using(session, room_id, binding, None, None, None)
    }
    /// Bind an incoming session to an explicit transport instead of inferring it.
    ///
    /// # Errors
    /// The same validation and room limits apply as for [`Self::bind_session`].
    pub fn bind_session_with_backend(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
        backend: Arc<dyn VoiceBackend>,
    ) -> Result<VoiceChannelSession, ChannelError> {
        self.bind_using(session, room_id, binding, Some(backend), None, None)
    }

    fn bind_using(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
        backend: Option<Arc<dyn VoiceBackend>>,
        joining: Option<&WeakRoomKit<S>>,
        mut moving: Option<transfer::Transfer>,
    ) -> Result<VoiceChannelSession, ChannelError> {
        lock(&self.0.state).check_handoff(&session.id, moving.as_ref())?;
        self.check_binding(&session, room_id, &binding, moving.is_some())?;
        if moving.is_none() {
            self.release_ended(&session)?;
        }
        let mut options = self.0.options.clone();
        options.backend = backend.or_else(|| self.backend_for(&session));
        let mut pending = moving.as_mut().and_then(|m| m.video.take());
        let track = av::Track::reserve(
            self.0.video.get().filter(|_| {
                self.backend()
                    .zip(options.backend.as_ref())
                    .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
            }),
            &session,
            &binding,
            moving.as_ref().and_then(|m| m.previous.video.get()),
            pending.as_mut(),
        )?;
        if session.routing_channel() != &self.0.id && track.is_none() {
            return Err("no matching video connection on the requested channel".into());
        }
        let mut state = lock(&self.0.state);
        state.check_can_bind(&session.id)?;
        state.check_handoff(&session.id, moving.as_ref())?;
        let (audio, rx) = mpsc::channel(500);
        let prepared = self.prepare_session(&session, room_id, &options, joining)?;
        if moving.is_some() {
            state.transfers.remove(&session.id);
            session.move_to(room_id);
        }
        let kit = prepared.kit;
        let recognizer = prepared.recognizer;
        let bound = self.build_session(
            session,
            binding,
            options,
            prepared.stages,
            &recognizer,
            audio,
        );
        if let Some(old) = moving.as_ref().map(|m| &m.previous)
            && matches!(
                *lock(&old.readiness),
                signals::Readiness::Announced | signals::Readiness::Announcing
            )
        {
            *lock(&bound.readiness) = signals::Readiness::Announced;
        }
        if let Some(track) = track {
            drop(bound.video.set(track));
        }
        self.start_worker(kit, &bound, recognizer, rx);
        state
            .sessions
            .insert(bound.session.id.clone(), Arc::clone(&bound));
        drop(state);
        if joining.is_none() {
            self.activate(&bound).inspect_err(|_| self.stop(&bound))?;
        }
        Ok(VoiceChannelSession(bound))
    }

    fn prepare_session<'a>(
        &'a self,
        session: &Arc<VoiceSession>,
        room_id: &RoomId,
        options: &VoiceChannelOptions,
        joining: Option<&'a WeakRoomKit<S>>,
    ) -> Result<Prepared<'a, S>, ChannelError> {
        let vad = self.0.options.pipeline.as_ref().and_then(|p| p.vad.clone());
        let mut capture = options.capture_stages(&session.id);
        let pipeline = self.0.options.pipeline.as_ref();
        let diarizer = pipeline.and_then(|p| p.diarization.clone());
        let recognizer = self.0.options.recognizer_for_binding(vad.is_some())?;
        let dsp = self.0.media.observes()
            || capture.filters_audio()
            || self.0.output.as_ref().is_some_and(|o| o.runs_aec());
        let (stopped, stop_signal) = watch::channel(false);
        let recording = pipeline.and_then(|p| recording::Recording::configured(p, stop_signal));
        let speech_taps = capture.speech_taps().cloned();
        let needs_release_runtime = self.0.output.is_some()
            || (vad.is_some() && self.0.dsp.offloads_vad())
            || dsp
            || speech_taps.is_some()
            || diarizer.is_some()
            || recording.is_some();
        let monitor =
            native_report::Monitor::configured(options, &session.id, recognizer.streams_words);
        let active = monitor.is_some()
            || pipeline.is_some_and(|p| p.contract.is_some())
            || recognizer.provider.is_some()
            || vad.is_some()
            || diarizer.is_some()
            || dsp
            || recording.is_some();
        // Recording can start while a join awaits the transport. Keep an
        // input worker even on a phone that has no other audio stages.
        let kit = self
            .framework_for_input(active)?
            .or_else(|| joining.filter(|_| options.recording.as_ref().is_none_or(|c| c.audio)));
        // Reserve capacity immediately, but keep both media and transcripts private
        // until the recorder has accepted both tracks of a combined call.
        let admitted = Arc::new(AtomicBool::new(
            self.0.video.get().is_none() && &session.routing_room() == room_id,
        ));
        if let (Some(bridge), Some(backend)) = (&self.0.media.bridge, &options.backend) {
            bridge.reserve(
                Arc::clone(session),
                room_id,
                Arc::clone(backend),
                Arc::clone(&admitted),
            )?;
        }
        capture.reset(&session.id);
        if let Some(v) = &vad {
            v.reset(&session.id);
        }
        let output = self
            .bind_output(session, &mut capture, options.backend.as_deref())
            .inspect_err(|_| self.0.media.remove(session))?;
        Ok(Prepared {
            kit,
            recognizer,
            stages: Stages {
                admitted,
                capture,
                recording,
                stopped,
                output,
                monitor,
                dsp,
                needs_release_runtime,
            },
        })
    }

    fn build_session(
        &self,
        session: Arc<VoiceSession>,
        binding: ChannelBinding,
        options: VoiceChannelOptions,
        stages: Stages,
        recognizer: &BoundRecognizer,
        audio: mpsc::Sender<capture::Input>,
    ) -> Arc<Bound> {
        let Stages {
            admitted,
            capture,
            recording,
            stopped,
            output,
            monitor,
            dsp,
            needs_release_runtime,
        } = stages;
        let pipeline = self.0.options.pipeline.as_ref();
        let vad = pipeline.and_then(|p| p.vad.clone());
        let diarizer = pipeline.and_then(|p| p.diarization.clone());
        let naming = self.0.options.pipeline_speakers && !recognizer.diarizes;
        let speech_taps = capture.speech_taps().cloned();
        let native_taps = options.native_aec_taps(options.backend.as_deref());
        let kit = self.0.kit.get();
        let room_id = &binding.room_id;
        Arc::new(Bound {
            room_id: room_id.clone(),
            admitted,
            channel_type: crate::Channel::channel_type(self),
            video: OnceLock::new(),
            room_audio: OnceLock::new(),
            readiness: Mutex::default(),
            bridge_converter: Mutex::default(),
            media: Arc::clone(&self.0.media),
            backend: options.backend,
            activity: ending::Activity::new(
                self.0
                    .kit
                    .get()
                    .and_then(WeakRoomKit::upgrade)
                    .map(|k| k.inner.wiring()),
            ),
            hooks: self.0.kit.get().and_then(WeakRoomKit::upgrade).map(|kit| {
                kit.inner.wiring().channel_hooks(
                    room_id,
                    &self.0.id,
                    &crate::Channel::channel_type(self),
                )
            }),
            digits: signals::Digits::default(),
            levels: signals::Levels::default(),
            language: language::Language::new(
                self.0.options.stt_language_lock.clone(),
                &session.id,
            ),
            frame_limit: self
                .0
                .options
                .max_audio_frames_per_second
                .map(session::FrameLimit::new),
            dsp: self.0.dsp.clone(),
            metrics: capture.metrics.clone(),
            session_span: Mutex::new(self.0.options.capture_span(&session, room_id, kit)),
            unheard: self.unheard(kit, recognizer, vad.is_some()),
            native_report: monitor,
            batch: self.0.options.batch_mode.then(Mutex::default),
            output,
            recording,
            played_threshold: self.0.options.played_threshold(),
            release_runtime: needs_release_runtime
                .then(tokio::runtime::Handle::try_current)
                .and_then(Result::ok),
            diarization: diarizer
                .map(|p| Arc::new(diarization::Stage::new(p, &session.id, naming))),
            pipeline_speakers: naming,
            recognition: recognizer.mode(vad.is_some()),
            speakers: Mutex::default(),
            vad: vad.map(Mutex::new),
            capture: Mutex::new(capture),
            native_inputs: native_taps.then(Mutex::default),
            filters_audio: dsp,
            speech_taps,
            input_format: pipeline
                .and_then(|p| p.contract.as_ref())
                .map(|c| c.transport_inbound_format.clone()),
            feed_order: tokio::sync::Mutex::default(),
            session,
            binding: Mutex::new(binding),
            audio: Mutex::new(Some(audio)),
            finished: watch::channel(None).0,
            stopped,
            released: watch::channel(false).0,
            cut: watch::channel(0).0,
            speaker_replies: Mutex::default(),
            playing: Mutex::default(),
            dialogue: dialogue::Dialogue::new(&self.0.options),
            playback_history: history::History::new(
                &self.0.options,
                self.0
                    .kit
                    .get()
                    .and_then(WeakRoomKit::upgrade)
                    .map(|kit| kit.inner.sends.clock()),
            ),
            worker: Mutex::default(),
            probes: OnceLock::new(),
        })
    }

    fn start_worker(
        &self,
        kit: Option<&WeakRoomKit<S>>,
        bound: &Arc<Bound>,
        recognizer: BoundRecognizer,
        rx: mpsc::Receiver<capture::Input>,
    ) {
        if let Some(kit) = kit {
            let worker = input::start(
                kit.clone(),
                &self.0.options,
                recognizer,
                Arc::clone(bound),
                rx,
                Arc::clone(&self.0.judgments),
            );
            *lock(&bound.worker) = Some(worker);
        } else {
            bound.finished.send_replace(Some(Ok(())));
        }
    }

    fn unheard(
        &self,
        kit: Option<&WeakRoomKit<S>>,
        recognizer: &BoundRecognizer,
        local: bool,
    ) -> unheard::Unheard {
        let clock = kit
            .filter(|_| local && recognizer.provider.is_some() && self.0.options.tts.is_some())
            .and_then(WeakRoomKit::upgrade)
            .map(|k| k.inner.sends.clock());
        unheard::Unheard::new(clock, self.0.options.interruption_config())
    }

    fn activate(&self, bound: &Arc<Bound>) -> Result<(), ChannelError> {
        bound.session.admit_channel(&self.0.id)?;
        let kit = self.0.kit.get();
        if let Some(kit) = kit {
            self.when_ready(kit, bound)?;
        } else {
            bound.publish()?;
        }
        if let Some(video) = bound.video.get() {
            video.activate(self.0.avatar.get());
        }
        self.schedule_end(bound, None);
        self.start_recording(bound, kit);
        Ok(())
    }

    fn start_recording(&self, bound: &Bound, kit: Option<&WeakRoomKit<S>>) {
        let Some(recording) = &bound.recording else {
            return;
        };
        let Some(kit) = kit.and_then(WeakRoomKit::upgrade) else {
            return;
        };
        let hooks = kit.inner.wiring().channel_hooks(
            &bound.room_id,
            &self.0.id,
            &crate::Channel::channel_type(self),
        );
        recording.start(bound, hooks, Arc::clone(&kit.inner.tasks));
    }

    /// Unbind only this session and cancel its input and playback.
    /// Its id stays reserved until its audio stages release their stream state.
    pub fn unbind_session(&self, session: &VoiceSession) {
        if let Some(bound) = self.take_binding(session) {
            self.stop(&bound);
        }
    }

    fn stop(&self, bound: &Arc<Bound>) {
        self.retire(bound, false, false);
    }

    fn retire(&self, bound: &Arc<Bound>, moving: bool, synchronous: bool) -> bool {
        if bound.stopped.send_replace(true) {
            return false;
        }
        if let Some(video) = bound.video.get() {
            video.release(moving);
        }
        lock(&bound.audio).take();
        if let Some(buffer) = &bound.batch {
            *lock(buffer) = batch::Buffer::default();
        }
        bound.cut.send_modify(|v| *v = v.wrapping_add(1));
        self.0.media.remove(&bound.session);
        if let Some(audio) = bound.room_audio.get() {
            audio.close();
        }
        if let Some(backend) = &bound.backend {
            backend.interrupt(&bound.session);
        }
        if let Some(tts) = &self.0.options.tts {
            bound.dialogue.release();
            tts.release_context(&bound.session.id);
        }
        // Native inference can outlive cancellation. Allow other microphones to
        // run on a single-thread executor while this id remains reserved.
        if let Some(runtime) = &bound.release_runtime
            && !synchronous
        {
            let channel = self.clone();
            let bound = Arc::clone(bound);
            runtime.spawn_blocking(move || channel.release(&bound, moving));
        } else {
            self.release(bound, moving);
        }
        true
    }

    fn release(&self, bound: &Bound, moving: bool) {
        if let Some(result) = bound.recording.as_ref().and_then(|r| r.stop())
            && let Some(kit) = self.0.kit.get().and_then(WeakRoomKit::upgrade)
        {
            let hooks = kit.inner.wiring().channel_hooks(
                &bound.room_id,
                &self.0.id,
                &crate::Channel::channel_type(self),
            );
            if let Some(task) = kit
                .inner
                .tasks
                .spawn_recording_report(recording::announce_stop(
                    bound.room_id.clone(),
                    Arc::clone(&bound.session),
                    result,
                    hooks,
                    kit.inner.tasks.phases(),
                ))
            {
                self.0.recording_reports.track(task);
            }
        }
        if !moving {
            bound.announce_end();
        }
        bound.language.forget(&bound.session.id);
        bound.release_stages();
        lock(&self.0.state).sessions.remove(&bound.session.id);
        bound.released.send_replace(true);
    }

    fn sessions(&self, room: &RoomId) -> Vec<Arc<Bound>> {
        lock(&self.0.state)
            .sessions
            .values()
            .filter(|b| &b.room_id == room)
            .cloned()
            .collect()
    }

    async fn shutdown(&self) -> Result<(), ChannelError> {
        let (sessions, unsubscribe) = {
            let mut state = lock(&self.0.state);
            if state.closed {
                return Ok(());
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
            drop(
                bound
                    .released
                    .subscribe()
                    .wait_for(|released| *released)
                    .await,
            );
            let worker = lock(&bound.worker).take();
            if let Some(worker) = worker
                && tokio::task::try_id() != Some(worker.id())
            {
                let _finished = worker.await;
            }
        }
        if self
            .0
            .kit
            .get()
            .and_then(WeakRoomKit::upgrade)
            .is_none_or(|kit| !kit.inner.tasks.is_closing())
        {
            self.0.recording_reports.finish().await;
        }
        if let Some(output) = &self.0.output {
            output.close().await;
        }
        self.close_audio_pipeline().await;
        if let Some(avatar) = self.0.avatar.get() {
            avatar.close().await;
        }
        let result = match self.0.video.get() {
            Some(video) => video.close().await,
            None => Ok(()),
        };
        self.close_transports().await;
        result
    }

    async fn close_audio_pipeline(&self) {
        let o = &self.0.options;
        if let Some(provider) = o.pipeline.as_ref().and_then(|p| p.recorder.clone()) {
            let _closed = tokio::task::spawn_blocking(move || provider.close()).await;
        }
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
        if let Some(agc) = o.pipeline.as_ref().and_then(|p| p.agc.as_ref()) {
            agc.close();
        }
        if let Some(d) = o.pipeline.as_ref().and_then(|p| p.denoiser.as_ref()) {
            d.close();
        }
        let pipeline = o.pipeline.as_ref();
        if let Some(detector) = pipeline.and_then(|p| p.dtmf.as_ref()) {
            detector.close();
        }
        if let Some(resampler) = pipeline.and_then(|p| p.resampler.as_ref()) {
            resampler.close();
        }
        if let Some(stage) = pipeline.and_then(|p| p.diarization.as_ref()) {
            stage.close();
        }
        let interruption = o
            .interruption
            .as_ref()
            .or_else(|| pipeline?.interruption.as_ref());
        if let Some(detector) = pipeline
            .and_then(|p| p.backchannel_detector.as_ref())
            .or_else(|| interruption?.backchannel_detector.as_ref())
        {
            detector.close();
        }
        if let Some(vad) = o.pipeline.as_ref().and_then(|p| p.vad.as_ref()) {
            vad.close();
        }
        if let Some(detector) = o.pipeline.as_ref().and_then(|p| p.turn_detector.as_ref()) {
            // A cancelled session can still have a native evaluation in flight.
            let _drained = self.0.judgments.write().await;
            detector.close();
        }
    }

    async fn close_transports(&self) {
        if let Some(bridge) = &self.0.media.bridge {
            bridge.close();
        }
        let extra = std::mem::take(&mut lock(&self.0.state).backends);
        for backend in extra {
            if let Err(error) = backend.close().await {
                tracing::warn!(%error,"closing additional voice backend");
            }
        }
        if let Some(backend) = &self.0.options.backend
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
        self.wire_bridge();
        if let Some(backend) = self.backend() {
            self.subscribe(backend);
        }
        let extra = lock(&self.0.state).backends.clone();
        for backend in extra {
            self.subscribe(&backend);
        }
        Ok(())
    }
}
