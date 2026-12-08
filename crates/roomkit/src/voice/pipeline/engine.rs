//! Frame processing for applications that own their audio streams.
mod activity;
mod callbacks;
mod dispatch;
mod inbound;
mod recording;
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
pub use session::PipelineSession;
use std::sync::{Arc, PoisonError};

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
    dispatch: dispatch::Dispatch,
    echo: Option<Arc<super::echo::EchoStream>>,
    speaking: bool,
    last_speaker: Option<String>,
    output: Option<PcmStream>,
    capture: Option<super::capture_stages::CaptureStages>,
    recorder: Option<Arc<recording::Recording>>,
    ended: Arc<std::sync::atomic::AtomicBool>,
}

type DtmfCallback = dyn Fn(&VoiceSession, &super::DtmfEvent) + Send + Sync;

/// Process decoded audio independently of a voice channel's PCM16 transport.
/// A standalone output stream retains its filter history until its session ends.
pub struct AudioPipeline {
    dtmf_callbacks: std::sync::Mutex<Vec<Arc<DtmfCallback>>>,
    processed_listeners: Arc<callbacks::ProcessedListeners>,
    speech_listeners: Arc<callbacks::SpeechListeners>,
    recording_listeners: Arc<recording::Listeners>,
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
    /// The provided gain configuration is invalid.
    pub fn new(
        mut config: AudioPipelineConfig,
        options: AudioPipelineOptions,
    ) -> Result<Self, ChannelError> {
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
            echo,
            recording_provider: std::sync::Mutex::new(
                config
                    .recorder
                    .clone()
                    .map(|p| Arc::new(recording::Provider(p))),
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
        let recording = self.with_stream(&session.id, |slot, ended| {
            ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .forget(&session.id);
            if let Some(previous) = slot.take() {
                self.finish(&session.id, previous, false);
            }
            let state = slot.insert(self.new_stream(&session.id));
            state.dispatch.activate();
            let (Some(provider), Some(config)) = (
                self.recording_provider
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone(),
                &self.config.recording_config,
            ) else {
                return Ok(None);
            };
            let handle = provider.0.start(session, config)?;
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .released(&session.id)
            {
                let _guard = self.streams.prepare(&session.id);
                if let Err(error) = provider.0.stop(&handle) {
                    tracing::warn!(%error, "discarding a recording opened after its session ended");
                }
                return Ok(None);
            }
            let recording = recording::Recording::new(
                handle,
                provider,
                shared.cloned(),
                Arc::clone(&self.recording_listeners),
                tokio::runtime::Handle::try_current()
                    .ok()
                    .or_else(|| self.callback_home.clone()),
            );
            state.recorder = Some(Arc::clone(&recording));
            Ok(Some(recording))
        })?;
        if let Some(recording) = recording {
            recording.announce();
        }
        Ok(())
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
        frame.validate()?;
        if self.streams.preparing_here(&session.id) {
            return Ok(frame.clone());
        }
        self.with_stream(&session.id, |slot, ended| {
            let status = ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&session.id);
            if status == Some(true) {
                let mut ephemeral = Stream::default();
                let result = self.output(&mut ephemeral, session, frame, None);
                self.finish(&session.id, ephemeral, false);
                return result;
            }
            let state = slot.get_or_insert_with(|| self.new_stream(&session.id));
            let reference = if status.is_none() {
                state.echo.clone()
            } else {
                None
            };
            self.output(state, session, frame, reference.as_deref())
        })
    }

    fn output(
        &self,
        state: &mut Stream,
        session: &VoiceSession,
        frame: &AudioFrame,
        reference: Option<&super::echo::EchoStream>,
    ) -> Result<AudioFrame, ChannelError> {
        let recording = state.recorder.as_ref().and_then(|r| r.admitted());
        let frame = outbound::postprocess(
            &self.config.postprocessors,
            frame.clone(),
            &session.id,
            false,
            || false,
        )?;
        if let (Some(handle), Some(recorder), Some(settings)) = (
            recording,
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

    /// Release all stage state for a lane.
    pub fn release_stream(&self, stream: &str) {
        self.with_reports(|finish| self.streams.release_lane(stream, finish));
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

    // Streams can finish while holding their DSP slot. Deliver application
    // callbacks after returning from that operation so they can reenter it.
    fn with_reports<T>(&self, work: impl FnOnce(&dyn Fn(&str, Stream, bool)) -> T) -> T {
        let reports = std::cell::RefCell::new(Vec::new());
        let result = work(&|key, state, report_stop| {
            if let Some(report) = self.finish(key, state, report_stop) {
                reports.borrow_mut().push(report);
            }
        });
        for report in reports.into_inner() {
            report.deliver();
        }
        result
    }

    fn finish(&self, key: &str, mut state: Stream, report_stop: bool) -> Option<recording::Report> {
        let _guard = self.streams.prepare(key);
        self.streams.invalidate(key);
        state
            .ended
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(echo) = &state.echo {
            echo.finish();
        }
        let converted_input = state.capture.is_some() && self.config.contract.is_some();
        if let Some(capture) = &mut state.capture {
            capture.finish(key);
        } else {
            super::capture_stages::CaptureStages::reset_config(&self.config, key);
        }
        if !converted_input && let Some(provider) = &self.config.resampler {
            provider.reset(Some(key));
        }
        self.reset_observers_and_output(key);
        state.recorder?.finish(report_stop)
    }

    /// Release all standalone output streams and the providers they use.
    pub fn close(&self) {
        if !self.with_reports(|finish| self.streams.close(finish)) {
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
        if let Some(output) = &self.outbound_resampler
            && self
                .config
                .resampler
                .as_ref()
                .is_none_or(|input| !Arc::ptr_eq(input, output))
        {
            output.close();
        }
        if let Some(provider) = &self.config.resampler {
            provider.close();
        }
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
