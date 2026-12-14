//! Frame processing for applications that own their audio streams.
mod activity;
mod callbacks;
mod dispatch;
mod inbound;
mod operation;
mod recording;
mod recordings;
mod reference;
mod session;
mod streams;
use super::{
    AudioPipelineConfig, RecordingMode, ResamplerProvider, SincResamplerProvider, outbound,
    pcm_stream::PcmStream,
};
use crate::{
    ChannelError,
    voice::{AudioFrame, VoiceCapability, VoiceSession},
};
use operation::Change;
pub use session::PipelineSession;
use std::sync::{Arc, PoisonError, atomic::Ordering};
use streams::EndAction;

/// Transport capabilities supplied when constructing a standalone pipeline.
#[derive(Clone, Copy, Debug, Default)]
pub struct AudioPipelineOptions {
    /// Processing supplied by the backend itself.
    pub backend_capabilities: VoiceCapability,
    /// The backend feeds the echo reference in playback time.
    pub backend_feeds_aec_reference: bool,
}

#[derive(Default)]
struct Stream {
    parent_span: Option<String>,
    dispatch: dispatch::Dispatch,
    echo: Option<Arc<super::echo::EchoStream>>,
    speaking: bool,
    last_speaker: Option<String>,
    output: Option<PcmStream>,
    capture: Option<super::capture_stages::CaptureStages>,
    taps: Option<super::DebugTapSession>,
    recorder: Option<Arc<recording::Recording>>,
    ended: Arc<std::sync::atomic::AtomicBool>,
}

type DtmfCallback = dyn Fn(&VoiceSession, &super::DtmfEvent) + Send + Sync;

/// Process decoded audio independently of a voice channel's PCM16 transport.
/// A standalone output stream retains its filter history until its session ends.
pub struct AudioPipeline {
    owns_providers: bool,
    dtmf_callbacks: std::sync::Mutex<Vec<Arc<DtmfCallback>>>,
    processed_listeners: Arc<callbacks::ProcessedListeners>,
    speech_listeners: Arc<callbacks::SpeechListeners>,
    recording_listeners: Arc<recording::Listeners>,
    recordings: recordings::OpenRecordings,
    recording_provider: std::sync::Mutex<Option<Arc<recording::Provider>>>,
    callback_home: Option<tokio::runtime::Handle>,
    config: AudioPipelineConfig,
    options: AudioPipelineOptions,
    streams: streams::Streams,
    echo: Option<Arc<super::echo::EchoRouting>>,
    outbound_resampler: Option<Arc<dyn ResamplerProvider>>,
}

impl AudioPipeline {
    /// Build the configured stages. A format contract enables the default sinc converter.
    ///
    /// # Errors
    /// The gain configuration or the diagnostic WAV directory is invalid.
    pub fn new(
        config: AudioPipelineConfig,
        options: AudioPipelineOptions,
    ) -> Result<Self, ChannelError> {
        Self::with_ownership(config, true, options)
    }

    pub(crate) fn with_ownership(
        mut config: AudioPipelineConfig,
        owns_providers: bool,
        options: AudioPipelineOptions,
    ) -> Result<Self, ChannelError> {
        if let Some(taps) = &config.debug_taps {
            taps.validate()?;
        }
        config.prepare_gain()?;
        if let Some(vad_config) = &config.vad_config {
            if let Some(vad) = &config.vad {
                vad.configure(vad_config)?;
            } else {
                tracing::warn!("vad_config has no VAD provider to configure");
            }
        }
        let mut outbound_resampler = config.resampler.clone();
        if config.contract.is_some() {
            outbound_resampler.get_or_insert_with(|| Arc::new(SincResamplerProvider::default()));
            config
                .resampler
                .get_or_insert_with(|| Arc::new(SincResamplerProvider::default()));
        }
        let echo = super::echo::EchoRouting::configured(
            &config,
            options.backend_capabilities,
            options.backend_feeds_aec_reference,
        );
        Ok(Self {
            owns_providers,
            echo,
            recordings: recordings::OpenRecordings::default(),
            recording_provider: std::sync::Mutex::new(
                config
                    .recorder
                    .clone()
                    .map(|p| Arc::new(recording::Provider(p, owns_providers))),
            ),
            config,
            options,
            dtmf_callbacks: std::sync::Mutex::default(),
            processed_listeners: Arc::default(),
            speech_listeners: Arc::default(),
            recording_listeners: Arc::default(),
            callback_home: tokio::runtime::Handle::try_current().ok(),
            streams: streams::Streams::default(),
            outbound_resampler,
        })
    }

    /// Open the recording when the standalone application admits a session.
    /// Pass a reference to an `Arc<VoiceSession>` for a recording with observers.
    /// The pipeline retains that session for the stop notification, even on close.
    ///
    /// # Errors
    /// The pipeline is closed, the recorder failed to start, or a configured
    /// recording has callbacks and the session is only borrowed.
    pub fn on_session_active(&self, session: &impl PipelineSession) -> Result<(), ChannelError> {
        if operation::changing_here(self) {
            return Err("audio pipeline is being reset or closed".into());
        }
        let shared = session.shared_session();
        if shared.is_none()
            && self.config.recorder.is_some()
            && self.config.recording_config.is_some()
            && self.recording_listeners.has_observers()
        {
            return Err("recording callbacks need a shared session: pass &Arc<VoiceSession> to on_session_active".into());
        }
        self.activate(shared.map_or_else(|| session.borrow(), Arc::as_ref), shared)
    }

    fn activate(
        &self,
        session: &VoiceSession,
        shared: Option<&Arc<VoiceSession>>,
    ) -> Result<(), ChannelError> {
        let epoch = self.recordings.generation();
        let recording = self.with_stream(&session.id, |slot, ended| {
            ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .forget(&session.id);
            if let Some(previous) = slot.take() {
                self.finish(&session.id, previous, EndAction::ReleaseLane);
            }
            let state = slot.insert(self.new_stream(&session.id));
            state.dispatch.activate();
            state.recorder = self.open_recording(session, shared, ended, epoch)?;
            if let Some(taps) = self
                .config
                .debug_taps
                .as_ref()
                .and_then(|t| t.standalone_session(&session.id))
            {
                let mut admission = ended.lock().unwrap_or_else(PoisonError::into_inner);
                if admission.activate_taps(&session.id, &taps) {
                    state.taps = Some(taps);
                }
            }
            Ok(state.recorder.clone())
        })?;
        if let Some(recording) = recording {
            recording.announce();
        }
        Ok(())
    }

    /// Write a transport-produced frame to an active session's selected diagnostic stage.
    /// Submit the microphone before native AEC as `transport_raw` and the corresponding
    /// playback reference as `aec_reference`. Call from a worker: WAV writes are synchronous.
    pub fn debug_tap(&self, session_id: &str, stage: &str, frame: &AudioFrame) {
        if self.config.debug_taps.is_some()
            && let Some(taps) = self.streams.taps(session_id)
        {
            taps.tap(stage, frame);
        }
    }

    /// Process one frame through the output stages, recording tap and final format conversion.
    ///
    /// # Errors
    /// The pipeline is closed, or its input or converted frame is invalid.
    pub fn process_outbound(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<AudioFrame, ChannelError> {
        self.process_output(session, frame, false)
    }

    /// Keep PCM16 at the realtime transport boundary when there is no converter.
    #[doc(hidden)]
    pub fn process_realtime_output(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<AudioFrame, ChannelError> {
        self.process_output(session, frame, self.config.contract.is_none())
    }

    fn process_output(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
        require_pcm16: bool,
    ) -> Result<AudioFrame, ChannelError> {
        frame.validate()?;
        if self.preparing_here(&session.id) {
            return Ok(frame.clone());
        }
        self.with_stream(&session.id, |slot, ended| {
            let status = ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&session.id);
            if status == Some(true) {
                let mut ephemeral = Stream::default();
                let result = self.output(&mut ephemeral, session, frame, None, require_pcm16);
                self.finish(&session.id, ephemeral, EndAction::ReleaseLane);
                return result;
            }
            let state = slot.get_or_insert_with(|| self.new_lane(&session.id));
            let reference = if status.is_none() {
                state.echo.clone()
            } else {
                None
            };
            self.output(state, session, frame, reference.as_deref(), require_pcm16)
        })
    }

    fn output(
        &self,
        state: &mut Stream,
        session: &VoiceSession,
        frame: &AudioFrame,
        reference: Option<&super::echo::EchoStream>,
        require_pcm16: bool,
    ) -> Result<AudioFrame, ChannelError> {
        let recording = state.recorder.as_deref().filter(|r| r.admitted());
        let frame = outbound::postprocess(
            &self.config.postprocessors,
            frame.clone(),
            &session.id,
            if require_pcm16 {
                outbound::OutputFormat::Realtime
            } else {
                outbound::OutputFormat::Flexible
            },
            state.taps.as_ref(),
            || false,
        )?;
        if let (Some(handle), Some(recorder), Some(settings)) = (
            recording.and_then(|r| r.handle_in(self.recordings.generation())),
            &self.config.recorder,
            &self.config.recording_config,
        ) && settings.mode != RecordingMode::InboundOnly
            && let Err(error) = recorder.tap_outbound(handle, &frame)
        {
            tracing::warn!(%error, "recording standalone pipeline output");
        }
        if let Some(echo) = reference {
            echo.feed(&frame, false);
        }
        let (Some(contract), Some(provider)) = (&self.config.contract, &self.outbound_resampler)
        else {
            return Ok(frame);
        };
        let converter = state.output.get_or_insert_with(|| {
            let key = format!("{}:{}>out", session.id.chars().count(), session.id);
            provider.reset(Some(&key));
            PcmStream::new(
                Arc::clone(provider),
                key,
                contract.transport_outbound_format.clone(),
            )
        });
        converter.convert(&frame)
    }

    /// Retire the realtime reply's conversion history without resetting capture.
    #[doc(hidden)]
    pub fn end_outbound(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        self.with_stream(&session.id, |slot, _| {
            if let Some(state) = slot {
                state.output = None;
            }
            Ok(())
        })
    }

    /// Stop admitting inbound frames while the last audio and recording can drain.
    pub fn on_session_ending(&self, session: &VoiceSession) {
        self.with_reports(|finish| self.streams.end(&session.id, false, finish));
    }

    /// Release session state and ignore late input. A frame already inside a
    /// stage releases its remaining state as it leaves the pipeline.
    pub fn on_session_ended(&self, session: &VoiceSession) {
        self.with_reports(|finish| self.streams.end(&session.id, true, finish));
    }

    fn with_stream<T>(
        &self,
        id: &str,
        action: impl FnOnce(
            &mut Option<Stream>,
            &std::sync::Mutex<streams::Ended>,
        ) -> Result<T, ChannelError>,
    ) -> Result<T, ChannelError> {
        self.with_reports(|finish| self.streams.with(id, action, finish))
    }

    /// Attach future speech segments to a voice session span. Set this after
    /// session activation, which clears all state from the previous session.
    ///
    /// # Errors
    /// The pipeline has already closed.
    pub fn set_parent_span(&self, session_id: &str, span_id: &str) -> Result<(), ChannelError> {
        if self.config.telemetry.is_none() || self.preparing_here(session_id) {
            return Ok(());
        }
        self.with_stream(session_id, |slot, ended| {
            if !ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .rejects_input(session_id)
            {
                let stream = slot.get_or_insert_with(|| self.new_lane(session_id));
                stream.parent_span = Some(span_id.to_owned());
            }
            Ok(())
        })
    }

    /// Release all stage state for a lane.
    pub fn release_stream(&self, stream: &str) {
        self.with_reports(|finish| self.streams.release_lane(stream, finish));
    }

    fn new_lane(&self, key: &str) -> Stream {
        let mut stream = self.new_stream(key);
        stream.taps = self.config.debug_taps.as_ref().and_then(|t| t.session(key));
        stream
    }

    fn new_stream(&self, key: &str) -> Stream {
        let _guard = self.streams.prepare(key);
        let echo = self.echo.as_ref().map(|route| route.stream(key));
        super::capture_stages::CaptureStages::reset_config(&self.config, key);
        self.reset_observers_and_output(key);
        if let Some(provider) = &self.config.resampler {
            provider.reset(Some(key));
        }
        Stream {
            echo,
            ..Stream::default()
        }
    }

    fn reset_observers_and_output(&self, key: &str) {
        if let Some(vad) = &self.config.vad {
            vad.reset(key);
        }
        if let Some(diarization) = &self.config.diarization {
            diarization.reset(key);
        }
        for stage in &self.config.postprocessors {
            stage.reset(key);
        }
    }

    fn preparing_here(&self, key: &str) -> bool {
        self.streams.preparing_here(key) || operation::changing_here(self)
    }

    // Streams can finish while holding their DSP slot. Deliver application
    // callbacks after returning from that operation so they can reenter it.
    fn with_reports<T>(&self, work: impl FnOnce(&dyn Fn(&str, Stream, EndAction)) -> T) -> T {
        self.run_operation(None, work)
    }

    fn run_operation<T>(
        &self,
        change: Option<Change>,
        work: impl FnOnce(&dyn Fn(&str, Stream, EndAction)) -> T,
    ) -> T {
        let reports = std::cell::RefCell::new(Vec::new());
        let (result, pending) = operation::run(self, change, || {
            work(&|key, state, action| {
                if let Some(report) = self.finish(key, state, action) {
                    reports.borrow_mut().push(report);
                }
            })
        });
        match pending {
            Some(Change::Reset) => self.reset(),
            Some(Change::Close) => self.close(),
            None => {}
        }
        for report in reports.into_inner() {
            report.deliver();
        }
        result
    }

    fn finish(&self, key: &str, mut state: Stream, action: EndAction) -> Option<recording::Report> {
        let _guard = self.streams.prepare(key);
        self.streams.invalidate(key);
        state.ended.store(true, Ordering::Release);
        if let Some(echo) = &state.echo {
            echo.finish();
        }
        let converted_input = state.capture.is_some() && self.config.contract.is_some();
        if let Some(capture) = &mut state.capture {
            if action == EndAction::Teardown {
                capture.metrics.cancel();
            }
            capture.finish(key);
        } else {
            super::capture_stages::CaptureStages::reset_config(&self.config, key);
        }
        if !converted_input && let Some(provider) = &self.config.resampler {
            provider.reset(Some(key));
        }
        self.reset_observers_and_output(key);
        let report_stop = matches!(action, EndAction::Finalize | EndAction::Teardown);
        self.recordings.finish(key, &state.recorder?, report_stop)
    }

    /// Release every stream's DSP state and finish open recordings. Providers
    /// and listeners remain available for the next capture (RFC §12.3.1).
    pub fn reset(&self) {
        self.recordings.invalidate();
        if operation::defer(self, Change::Reset) {
            return;
        }
        self.run_operation(Some(Change::Reset), |finish| {
            self.streams
                .reset(|| self.for_each_resampler(|p| p.reset(None)), finish);
        });
        self.recordings.report_invalidated();
    }

    fn for_each_resampler(&self, visit: impl Fn(&(dyn ResamplerProvider + 'static))) {
        if let Some(input) = &self.config.resampler {
            visit(input.as_ref());
        }
        if let Some(output) = &self.outbound_resampler
            && self
                .config
                .resampler
                .as_ref()
                .is_none_or(|input| !Arc::ptr_eq(input, output))
        {
            visit(output.as_ref());
        }
    }

    /// Release all standalone output streams and the providers they use.
    pub fn close(&self) {
        self.recordings.invalidate();
        if operation::defer(self, Change::Close)
            || !self.run_operation(Some(Change::Close), |finish| self.streams.close(finish))
        {
            return;
        }
        self.recordings.report_invalidated();
        if !self.owns_providers {
            return;
        }
        if let Some(route) = &self.echo {
            route.close();
        }
        if let Some(detector) = &self.config.dtmf {
            detector.close();
        }
        if let Some(agc) = &self.config.agc {
            agc.close();
        }
        if let Some(denoiser) = &self.config.denoiser {
            denoiser.close();
        }
        if let Some(vad) = &self.config.vad {
            vad.close();
        }
        if let Some(diarization) = &self.config.diarization {
            diarization.close();
        }
        for stage in &self.config.postprocessors {
            stage.close();
        }
        self.for_each_resampler(ResamplerProvider::close);
        let provider = self
            .recording_provider
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(provider);
    }
}

impl Drop for AudioPipeline {
    fn drop(&mut self) {
        self.close();
    }
}

/// What the inbound stages produced for one frame on an application-owned lane.
#[derive(Clone, Debug)]
pub struct InboundResult {
    /// The frame after capture processing.
    pub frame: AudioFrame,
    /// What the configured VAD observed.
    pub vad_event: Option<super::VadEvent>,
}

impl std::fmt::Debug for AudioPipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AudioPipeline")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
