//! Frame processing for applications that own their audio streams.
mod reference;
mod streams;
use super::{
    AudioPipelineConfig, RecordingHandle, RecordingMode, ResamplerProvider, SincResamplerProvider,
    outbound, pcm_stream::PcmStream,
};
use crate::{
    ChannelError,
    voice::{AudioFrame, VoiceCapability, VoiceSession},
};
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
    echo: Option<Arc<super::echo::EchoStream>>,
    speaking: bool,
    output: Option<PcmStream>,
    capture: Option<super::capture_stages::CaptureStages>,
    recorder: Option<RecordingHandle>,
}

/// Process decoded audio independently of a voice channel's PCM16 transport.
/// A standalone output stream retains its filter history until its session ends.
pub struct AudioPipeline {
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
            config,
            options,
            streams: streams::Streams::default(),
            outbound_resampler,
        })
    }

    /// Open the recording when the standalone application admits a session.
    ///
    /// # Errors
    /// The pipeline is closed or its recorder failed to start.
    pub fn on_session_active(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        self.streams.with(&session.id, |slot, ended| {
            ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .forget(&session.id);
            if let Some(previous) = slot.take() {
                self.finish(&session.id, previous);
            }
            let state = slot.insert(Stream::default());
            self.ensure_echo(state, &session.id);
            if state.recorder.is_none()
                && let (Some(recorder), Some(config)) =
                    (&self.config.recorder, &self.config.recording_config)
            {
                state.recorder = Some(recorder.start(session, config)?);
            }
            Ok(())
        })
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
        self.streams.with(&session.id, |slot, ended| {
            let status = ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&session.id);
            if status == Some(true) {
                let mut ephemeral = Stream::default();
                let result = self.output(&mut ephemeral, session, frame, None);
                self.finish(&session.id, ephemeral);
                return result;
            }
            let state = slot.get_or_insert_with(Stream::default);
            let reference = if status.is_none() {
                self.ensure_echo(state, &session.id);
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
        let frame = outbound::postprocess(
            &self.config.postprocessors,
            frame.clone(),
            &session.id,
            false,
            || false,
        )?;
        if let (Some(handle), Some(recorder), Some(settings)) = (
            &state.recorder,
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
            PcmStream::new(
                Arc::clone(provider),
                format!("{}:{}>out", session.id.chars().count(), session.id),
                contract.transport_outbound_format.clone(),
            )
        });
        converter.convert(&frame)
    }

    /// Process a lane's frame and return the final audio and VAD observation.
    ///
    /// # Errors
    /// The pipeline is closed, an audio frame is invalid, or a detector fails.
    pub fn process_inbound_stream(
        &self,
        stream: &str,
        frame: &AudioFrame,
    ) -> Result<InboundResult, ChannelError> {
        self.streams.with(stream, |slot, _| {
            self.inbound(slot.get_or_insert_with(Stream::default), stream, frame)
        })
    }

    /// Working capture rate for decoded input at `transport_rate`.
    pub fn inbound_sample_rate(&self, transport_rate: u32) -> u32 {
        self.config
            .contract
            .as_ref()
            .map_or(transport_rate, |contract| {
                contract.internal_format.sample_rate
            })
    }

    /// Process a session frame through the inbound stages.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
    pub fn process_frame(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        self.process_inbound(session, frame)
    }

    /// Submit one captured frame from a standalone session.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
    pub fn process_inbound(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        self.streams.with(&session.id, |slot, ended| {
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&session.id)
                .is_none()
            {
                self.inbound(slot.get_or_insert_with(Stream::default), &session.id, frame)?;
            }
            Ok(())
        })
    }

    fn inbound(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: &AudioFrame,
    ) -> Result<InboundResult, ChannelError> {
        frame.validate()?;
        self.ensure_echo(state, stream);
        let capture = state.capture.get_or_insert_with(|| {
            super::capture_stages::CaptureStages::new(
                Some(&self.config),
                self.options.backend_capabilities,
                stream,
                state
                    .echo
                    .clone()
                    .map(|e| -> Arc<dyn super::echo::EchoCapture> { e }),
            )
        });
        let frame = if self.config.contract.is_some() {
            capture.normalize(frame.clone())?
        } else {
            frame.clone()
        };
        if let (Some(handle), Some(recorder), Some(settings)) = (
            &state.recorder,
            &self.config.recorder,
            &self.config.recording_config,
        ) && settings.mode != RecordingMode::OutboundOnly
            && let Err(error) = recorder.tap_inbound(handle, &frame)
        {
            tracing::warn!(%error,"recording standalone pipeline input");
        }
        let mut frame = capture.process(stream, frame);
        let vad_event = self
            .config
            .vad
            .as_ref()
            .map(|vad| vad.process(&frame, stream))
            .transpose()?
            .flatten();
        super::vad::annotate(&mut frame, &mut state.speaking, vad_event.as_ref());
        if let Some(provider) = &self.config.diarization
            && let Some(label) = provider.process(&frame, stream)?
        {
            frame.metadata.insert(
                "diarization".into(),
                serde_json::json!({"speaker_id":label.speaker_id,"confidence":label.confidence}),
            );
        }
        Ok(InboundResult { frame, vad_event })
    }

    /// Stop admitting inbound frames while the last audio and recording can drain.
    pub fn on_session_ending(&self, session: &VoiceSession) {
        drop(self.streams.with(&session.id, |_, ended| {
            ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .mark(&session.id, false);
            Ok(())
        }));
    }

    /// Release the session's recording and filter history and ignore late input.
    pub fn on_session_ended(&self, session: &VoiceSession) {
        drop(self.streams.with(&session.id, |slot, ended| {
            ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .mark(&session.id, true);
            if let Some(stream) = slot.take() {
                self.finish(&session.id, stream);
            }
            Ok(())
        }));
    }

    /// Release all stage state for a lane.
    pub fn release_stream(&self, stream: &str) {
        drop(self.streams.with(stream, |slot, _| {
            if let Some(state) = slot.take() {
                self.finish(stream, state);
            }
            Ok(())
        }));
    }

    fn finish(&self, key: &str, mut state: Stream) {
        if let Some(echo) = &state.echo {
            echo.finish();
        }
        if let Some(capture) = &mut state.capture {
            capture.finish(key);
        }
        if let Some(vad) = &self.config.vad {
            vad.reset(key);
        }
        if let Some(diarization) = &self.config.diarization {
            diarization.reset(key);
        }
        if let (Some(handle), Some(recorder)) = (state.recorder, &self.config.recorder)
            && let Err(error) = recorder.stop(&handle)
        {
            tracing::warn!(%error, "finalizing standalone pipeline recording");
        }
        for stage in &self.config.postprocessors {
            stage.reset(key);
        }
    }

    /// Release all standalone output streams and the providers they use.
    pub fn close(&self) {
        if !self.streams.close(|key, state| self.finish(key, state)) {
            return;
        }
        if let Some(route) = &self.echo {
            route.close();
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
        if let Some(recorder) = &self.config.recorder {
            recorder.close();
        }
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
