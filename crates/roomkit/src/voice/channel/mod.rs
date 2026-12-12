//! A room transport that recognizes speech and speaks room replies (RFC §12.2).
mod batch;
mod capture;
mod delivery;
mod dialogue;
pub use dialogue::TtsContextConfig;
mod diarization;
mod direct_cut;
mod distribution;
mod dsp;
mod formats;
mod history;
mod idle;
mod input;
mod interruption;
mod native_report;
pub(in crate::voice) mod output;
mod pcm_chunks;
mod recording;
mod say;
mod segmented;
mod sentences;
mod session;
mod speakers;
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
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent options mirror VoiceChannel's Python constructor"
)]
pub struct VoiceChannelOptions {
    /// Recognize incoming audio.
    pub stt: Option<Arc<dyn SttProvider>>,
    /// Accumulate processed microphone audio until the application calls `flush_stt`.
    pub batch_mode: bool,
    /// Speak text delivered by the room.
    pub tts: Option<Arc<dyn TtsProvider>>,
    /// Session history offered to synthesizers that request context. Audio is opt-in.
    pub tts_context: TtsContextConfig,
    /// Optional filter applied to the spoken copy of each reply (RFC §12.2).
    pub tts_filter: Option<Arc<dyn super::TtsStreamFilter>>,
    /// Transport for microphone input and speaker output.
    pub backend: Option<Arc<dyn VoiceBackend>>,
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

    fn native_aec_taps(&self) -> bool {
        self.backend
            .as_ref()
            .is_some_and(|b| b.feeds_aec_reference())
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
            !(self.batch_mode || local && native) && recognizer.supports_streaming();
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
            stt: None,
            batch_mode: false,
            tts: None,
            tts_filter: None,
            tts_context: TtsContextConfig::default(),
            backend: None,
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
    closed: bool,
    sessions: HashMap<String, Arc<Bound>>,
    unsubscribe: Vec<Box<dyn FnOnce() + Send>>,
}

#[derive(Default)]
struct BoundRecognizer {
    provider: Option<Arc<dyn SttProvider>>,
    diarizes: bool,
    streams_words: bool,
}

struct Bound {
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
    speakers_enabled: bool,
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
    fn protects_reply(&self, id: u64) -> bool {
        self.unheard.enabled()
            && !self.session.playback.is_direct(id)
            && lock(&self.playing).waiting_for_audio(id, &self.unheard)
    }

    fn accepts_microphone(&self) -> bool {
        let binding = lock(&self.binding);
        !binding.muted && binding.access.writes()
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
            let backend = options.backend.as_deref();
            let capabilities =
                backend.map_or(super::VoiceCapability::NONE, VoiceBackend::capabilities);
            let echo = super::pipeline::echo::EchoRouting::configured(
                p,
                capabilities,
                backend.is_some_and(VoiceBackend::feeds_aec_reference),
            );
            output::Output::with_echo(p, echo)
        });
        let unsubscribe = output
            .as_ref()
            .zip(options.backend.as_deref())
            .and_then(|(out, backend)| out.subscribe_playback(backend));
        Ok(Self(Arc::new(Inner {
            dsp: dsp::Inbound::new(pipeline.and_then(|p| p.inbound_dsp_threads))?,
            output,
            judgments: Arc::default(),
            id: channel_id,
            options,
            kit: OnceLock::new(),
            recording_reports: recording::Reports::default(),
            state: Mutex::new(State {
                unsubscribe: unsubscribe.into_iter().collect(),
                ..Default::default()
            }),
        })))
    }

    /// Transport shared by this channel's sessions.
    pub fn backend(&self) -> Option<&Arc<dyn VoiceBackend>> {
        self.0.options.backend.as_ref()
    }

    fn bind_output(
        &self,
        session: &VoiceSession,
        capture: &mut capture::CaptureStages,
    ) -> Result<Option<Arc<output::OutputStream>>, ChannelError> {
        let output = self
            .0
            .output
            .as_ref()
            .map(|p| p.for_session(session))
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
    ) -> Result<(), ChannelError> {
        if session.room_id != *room_id
            || binding.room_id != *room_id
            || binding.channel_id != self.0.id
            || session.channel_id != self.0.id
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
        self.check_binding(&session, room_id, &binding)?;
        let mut state = lock(&self.0.state);
        state.check_can_bind(&session.id)?;
        let (audio, rx) = mpsc::channel(128);
        let vad = self.0.options.pipeline.as_ref().and_then(|p| p.vad.clone());
        let mut capture = self.0.options.capture_stages(&session.id);
        let pipeline = self.0.options.pipeline.as_ref();
        let diarizer = pipeline.and_then(|p| p.diarization.clone());
        let recognizer = self.0.options.recognizer_for_binding(vad.is_some())?;
        let naming = self.0.options.pipeline_speakers && !recognizer.diarizes;
        let dsp = capture.filters_audio() || self.0.output.as_ref().is_some_and(|o| o.runs_aec());
        let (stopped, stop_signal) = watch::channel(false);
        let recording = pipeline.and_then(|p| recording::Recording::configured(p, stop_signal));
        let speech_taps = capture.speech_taps().cloned();
        let release_stages = self.0.output.is_some()
            || (vad.is_some() && self.0.dsp.offloads_vad())
            || dsp
            || speech_taps.is_some()
            || diarizer.is_some()
            || recording.is_some();
        let monitor = native_report::Monitor::configured(
            &self.0.options,
            &session.id,
            recognizer.streams_words,
        );
        let active = monitor.is_some()
            || pipeline.is_some_and(|p| p.contract.is_some())
            || recognizer.provider.is_some()
            || vad.is_some()
            || diarizer.is_some()
            || dsp
            || recording.is_some();
        let kit = self.framework_for_input(active)?;
        capture.reset(&session.id);
        if let Some(v) = &vad {
            v.reset(&session.id);
        }
        let output = self.bind_output(&session, &mut capture)?;
        let bound = Arc::new(Bound {
            dsp: self.0.dsp.clone(),
            metrics: capture.metrics.clone(),
            session_span: Mutex::new(self.0.options.capture_span(&session, kit)),
            unheard: self.unheard(kit, &recognizer, vad.is_some()),
            native_report: monitor,
            batch: self.0.options.batch_mode.then(Mutex::default),
            output,
            recording,
            played_threshold: self.0.options.played_threshold(),
            release_runtime: release_stages
                .then(tokio::runtime::Handle::try_current)
                .and_then(Result::ok),
            diarization: diarizer
                .map(|p| Arc::new(diarization::Stage::new(p, &session.id, naming))),
            pipeline_speakers: naming,
            speakers_enabled: recognizer.diarizes,
            speakers: Mutex::default(),
            vad: vad.map(Mutex::new),
            capture: Mutex::new(capture),
            native_inputs: self.0.options.native_aec_taps().then(Mutex::default),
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
        });
        self.start_worker(kit, &bound, recognizer, rx);
        state
            .sessions
            .insert(bound.session.id.clone(), Arc::clone(&bound));
        drop(state);
        self.start_recording(&bound, kit);
        if let Some(kit) = self.0.kit.get() {
            Self::when_ready(kit, &bound);
        }
        Ok(VoiceChannelSession(bound))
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

    // The transport can become ready either before or after binding. A waiter
    // must never hold the kit open or delay the drain of unrelated room hooks.
    fn when_ready(kit: &WeakRoomKit<S>, bound: &Bound) {
        use super::VoiceSessionState::{Active, Ended};
        let mut ready = bound.session.readiness.subscribe();
        let state = *ready.borrow_and_update();
        if state == Active {
            if let Some(kit) = kit.upgrade() {
                Self::announce_start(&kit, &bound.session);
            }
        } else if state != Ended {
            let kit = kit.clone();
            let session = Arc::clone(&bound.session);
            let mut stopped = bound.stopped.subscribe();
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(|done| *done) => {},
                    result = ready.wait_for(|state| matches!(state, Active | Ended)) => {
                        let active = result.is_ok_and(|state| *state == Active);
                        if active && let Some(kit) = kit.upgrade() {
                            Self::announce_start(&kit, &session);
                        }
                    }
                }
            });
        }
    }

    fn announce_start(kit: &crate::RoomKit<S>, session: &Arc<VoiceSession>) {
        use crate::model::ChannelType;
        let hooks = kit.inner.wiring().channel_hooks(
            &session.room_id,
            &session.channel_id,
            &ChannelType::VOICE,
        );
        let inner = Arc::clone(&kit.inner);
        let session = Arc::clone(session);
        hooks.spawn(Box::pin(async move {
            inner.observe_voice_start(session, ChannelType::VOICE).await;
        }));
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

    fn start_recording(&self, bound: &Bound, kit: Option<&WeakRoomKit<S>>) {
        let Some(recording) = &bound.recording else {
            return;
        };
        let Some(kit) = kit.and_then(WeakRoomKit::upgrade) else {
            return;
        };
        let hooks = kit.inner.wiring().channel_hooks(
            &bound.session.room_id,
            &self.0.id,
            &crate::model::ChannelType::VOICE,
        );
        recording.start(bound, hooks, Arc::clone(&kit.inner.tasks));
    }

    /// Unbind only this session and cancel its input and playback.
    /// Its id stays reserved until its audio stages release their stream state.
    pub fn unbind_session(&self, session: &VoiceSession) {
        let bound = lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .cloned();
        if let Some(bound) = bound {
            self.stop(&bound);
        }
    }

    fn stop(&self, bound: &Arc<Bound>) {
        if bound.stopped.send_replace(true) {
            return;
        }
        lock(&bound.audio).take();
        if let Some(buffer) = &bound.batch {
            *lock(buffer) = batch::Buffer::default();
        }
        bound.cut.send_modify(|v| *v = v.wrapping_add(1));
        if let Some(backend) = &self.0.options.backend {
            backend.interrupt(&bound.session);
        }
        if let Some(tts) = &self.0.options.tts {
            bound.dialogue.release();
            tts.release_context(&bound.session.id);
        }
        // Native inference can outlive cancellation. Allow other microphones to
        // run on a single-thread executor while this id remains reserved.
        if let Some(runtime) = &bound.release_runtime {
            let channel = self.clone();
            let bound = Arc::clone(bound);
            runtime.spawn_blocking(move || channel.release(&bound));
        } else {
            self.release(bound);
        }
    }

    fn release(&self, bound: &Bound) {
        if let Some(result) = bound.recording.as_ref().and_then(|r| r.stop())
            && let Some(kit) = self.0.kit.get().and_then(WeakRoomKit::upgrade)
        {
            let hooks = kit.inner.wiring().channel_hooks(
                &bound.session.room_id,
                &self.0.id,
                &crate::model::ChannelType::VOICE,
            );
            if let Some(task) = kit
                .inner
                .tasks
                .spawn_recording_report(recording::announce_stop(
                    Arc::clone(&bound.session),
                    result,
                    hooks,
                    kit.inner.tasks.phases(),
                ))
            {
                self.0.recording_reports.track(task);
            }
        }
        bound.release_stages();
        lock(&self.0.state).sessions.remove(&bound.session.id);
        bound.released.send_replace(true);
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
