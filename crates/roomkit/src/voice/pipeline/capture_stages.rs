//! Frame stages shared by channel capture and application-owned audio streams.
use super::{
    AgcProvider, AudioPipelineConfig, DebugTapSession, DenoiserProvider, pcm_stream::PcmStream,
};
use crate::{
    ChannelError,
    voice::{AudioFrame, VoiceCapability},
};
use std::sync::Arc;
/// Providers and writers for one capture stream. The same lock serializes processing
/// with reset on disconnect, even when a blocking call outlives its async worker.
pub(in crate::voice) struct CaptureStages {
    pub(in crate::voice) metrics: super::metrics::Metrics,
    dtmf: Option<Arc<dyn super::DtmfDetector>>,
    redaction: Option<super::DtmfRedaction>,
    echo: Option<Arc<dyn super::echo::EchoCapture>>,
    agc: Option<Arc<dyn AgcProvider>>,
    native_gain: bool,
    converter: Option<PcmStream>,
    recording_epoch: Option<(u64, bool)>,
    denoiser: Option<Arc<dyn DenoiserProvider>>,
    taps: Option<DebugTapSession>,
}

impl CaptureStages {
    pub(in crate::voice) fn new(
        pipeline: Option<&AudioPipelineConfig>,
        capabilities: VoiceCapability,
        stream: &str,
        echo: Option<Arc<dyn super::echo::EchoCapture>>,
        taps: Option<DebugTapSession>,
    ) -> Self {
        let agc = pipeline.and_then(|p| p.agc.clone());
        let native_gain = capabilities & VoiceCapability::NATIVE_AGC == VoiceCapability::NATIVE_AGC;
        Self {
            metrics: super::metrics::Metrics::new(pipeline, capabilities, stream),
            dtmf: pipeline.and_then(|p| p.dtmf.clone()),
            redaction: pipeline.and_then(|p| p.dtmf_redaction.clone()),
            echo,
            agc,
            native_gain,
            recording_epoch: None,
            converter: pipeline.and_then(|p| {
                Some(PcmStream::new(
                    p.resampler.clone()?,
                    stream.into(),
                    p.contract.as_ref()?.internal_format.clone(),
                ))
            }),
            denoiser: pipeline.and_then(|p| p.denoiser.clone()),
            taps,
        }
    }

    // A transport converter can retain part of a microphone block.
    // Room and session recorders can gain consent independently.
    pub(in crate::voice) fn normalize_capture(
        &mut self,
        frame: AudioFrame,
        epoch: u64,
        session_admitted: bool,
    ) -> Result<AudioFrame, ChannelError> {
        let admission = (epoch, session_admitted);
        if self
            .recording_epoch
            .replace(admission)
            .is_some_and(|old| old != admission)
            && let Some(converter) = &self.converter
        {
            converter.reset();
        }
        self.normalize(frame)
    }

    pub(in crate::voice) fn normalize(
        &self,
        mut frame: AudioFrame,
    ) -> Result<AudioFrame, ChannelError> {
        let converter = self.converter.as_ref().ok_or("capture stream has ended")?;
        frame
            .metadata
            .insert("original_sample_rate".into(), frame.sample_rate.into());
        frame
            .metadata
            .insert("original_channels".into(), frame.channels.into());
        self.metrics
            .timed("resampler", || converter.convert(&frame))
    }

    pub(in crate::voice) fn set_echo(&mut self, echo: Arc<dyn super::echo::EchoCapture>) {
        self.echo = Some(echo);
    }

    pub(in crate::voice) fn filters_audio(&self) -> bool {
        self.metrics.enabled()
            || self.dtmf.is_some()
            || self.echo.is_some()
            || (self.agc.is_some() && !self.native_gain)
            || self.denoiser.is_some()
            || self.taps.as_ref().is_some_and(|taps| taps.capture_frames)
    }

    pub(in crate::voice) fn reset(&self, stream: &str) {
        reset_filters(
            stream,
            self.dtmf.as_deref(),
            self.agc.as_deref(),
            self.denoiser.as_deref(),
        );
    }

    pub(super) fn reset_config(config: &AudioPipelineConfig, stream: &str) {
        reset_filters(
            stream,
            config.dtmf.as_deref(),
            config.agc.as_deref(),
            config.denoiser.as_deref(),
        );
    }

    pub(in crate::voice) fn finish(&mut self, stream: &str) {
        self.reset(stream);
        self.metrics.release();
        self.converter = None;
        self.dtmf = None;
        self.agc = None;
        self.denoiser = None;
        if let Some(taps) = self.taps.take() {
            taps.close();
        }
    }

    pub(in crate::voice) fn speech_taps(&self) -> Option<&DebugTapSession> {
        self.taps
            .as_ref()
            .filter(|t| t.segments || t.captures_output())
    }

    pub(in crate::voice) fn detect(
        &self,
        stream: &str,
        input: &mut AudioFrame,
    ) -> Result<Option<super::dtmf::ObservedTone>, ChannelError> {
        let Some(detector) = &self.dtmf else {
            return Ok(None);
        };
        let event = self
            .metrics
            .timed("dtmf", || detector.process(input, stream))?;
        Ok(event.map(|event| {
            super::dtmf::ObservedTone::annotate(input, event, self.redaction.as_ref())
        }))
    }

    pub(in crate::voice) fn process(
        &mut self,
        stream: &str,
        input: AudioFrame,
        native: Option<&(AudioFrame, AudioFrame)>,
    ) -> AudioFrame {
        self.metrics.frame(input.data.len());
        let echo = self
            .echo
            .as_ref()
            .and_then(|stage| self.metrics.timed("aec", || stage.capture(&input)));
        let clean = echo.as_ref().unwrap_or(&input);
        let gained = self
            .agc
            .as_ref()
            .filter(|_| !self.native_gain)
            .and_then(|agc| {
                filtered(
                    "agc",
                    agc.name(),
                    clean,
                    self.metrics.timed("agc", || agc.process(clean, stream)),
                )
            });
        let current = gained.as_ref().unwrap_or(clean);
        let denoised = self.denoiser.as_ref().and_then(|d| {
            filtered(
                "denoiser",
                d.name(),
                current,
                self.metrics
                    .timed("denoiser", || d.process(current, stream)),
            )
        });
        if let Some(taps) = &mut self.taps {
            taps.record(
                &input,
                clean,
                current,
                denoised.as_ref().unwrap_or(current),
                native,
            );
        }
        let Some(mut output) = denoised.or(gained).or(echo) else {
            return input;
        };
        // Filters may return fresh frames. Preserve the detector's masked
        // annotation so the TTS history never retains the audio of a tone.
        if let Some(tone) = input.metadata.get("dtmf") {
            output.metadata.insert("dtmf".into(), tone.clone());
        }
        output
    }
}

fn reset_filters(
    key: &str,
    dtmf: Option<&dyn super::DtmfDetector>,
    agc: Option<&dyn AgcProvider>,
    denoiser: Option<&dyn DenoiserProvider>,
) {
    if let Some(dtmf) = dtmf {
        dtmf.reset(key);
    }
    if let Some(agc) = agc {
        agc.reset(key);
    }
    if let Some(denoiser) = denoiser {
        denoiser.reset(key);
    }
}

fn filtered(
    stage: &'static str,
    provider: &str,
    frame: &AudioFrame,
    result: Result<AudioFrame, ChannelError>,
) -> Option<AudioFrame> {
    match result {
        Ok(mut out)
            if out.sample_rate == frame.sample_rate
                && out.channels == frame.channels
                && out.sample_width == frame.sample_width
                && out.timestamp_ms == frame.timestamp_ms
                && out.data.len() == frame.data.len() =>
        {
            out.metadata.insert(stage.into(), provider.into());
            Some(out)
        }
        Ok(_) => {
            tracing::warn!(
                stage,
                provider,
                "audio stage changed the frame format or length, forwarding input"
            );
            None
        }
        Err(error) => {
            tracing::warn!(stage, provider, %error, "audio stage failed, forwarding input");
            None
        }
    }
}

#[cfg(test)]
mod segment_tests {
    use super::*;
    use crate::voice::pipeline::PipelineDebugTaps;

    #[test]
    fn a_segment_only_tap_leaves_individual_microphone_frames_on_the_fast_path() {
        let config = PipelineDebugTaps {
            output_dir: "capture".into(),
            stages: vec!["post_vad_speech".into()],
            ..Default::default()
        };
        for (local_vad, expected) in [(true, true), (false, false)] {
            let taps = config.channel_session("caller", false, local_vad);
            let stages = CaptureStages::new(None, VoiceCapability::NONE, "caller", None, taps);
            assert!(!stages.filters_audio());
            assert_eq!(stages.speech_taps().is_some(), expected);
        }
    }
}
