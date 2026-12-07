//! Run frame processing off the async executor and preserve microphone order.
use super::{Bound, VoiceChannelOptions, lock};
use crate::voice::{
    VoiceCapability,
    pipeline::{AgcProvider, DebugTapSession, DenoiserProvider},
};
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioFrame, AudioFrameOptions},
};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(super) async fn relay(
    bound: &Arc<Bound>,
    mut input: mpsc::Receiver<AudioChunk>,
    output: mpsc::Sender<AudioChunk>,
) -> Result<(), ChannelError> {
    while let Some(mut chunk) = input.recv().await {
        if !chunk.data.is_empty() {
            chunk.data = frame(bound, &chunk).await?.data;
        }
        if output.send(chunk).await.is_err() {
            break;
        }
    }
    Ok(())
}

pub(super) async fn frame(
    bound: &Arc<Bound>,
    chunk: &AudioChunk,
) -> Result<AudioFrame, ChannelError> {
    let frame = to_frame(chunk)?;
    if !bound.filters_audio() {
        return Ok(frame);
    }
    let bound = Arc::clone(bound);
    Ok(tokio::task::spawn_blocking(move || process(&bound, frame)).await?)
}

/// Providers and writers for one capture stream. The same lock serializes processing
/// with reset on disconnect, even when a blocking call outlives its async worker.
pub(super) struct CaptureStages {
    agc: Option<Arc<dyn AgcProvider>>,
    native_gain: bool,
    denoiser: Option<Arc<dyn DenoiserProvider>>,
    taps: Option<DebugTapSession>,
}

impl CaptureStages {
    pub(super) fn new(options: &VoiceChannelOptions, stream: &str) -> Self {
        let pipeline = options.pipeline.as_ref();
        let agc = pipeline.and_then(|p| p.agc.clone());
        let native_gain = agc.is_some()
            && options.backend.as_ref().is_some_and(|b| {
                b.capabilities() & VoiceCapability::NATIVE_AGC == VoiceCapability::NATIVE_AGC
            });
        Self {
            agc,
            native_gain,
            denoiser: pipeline.and_then(|p| p.denoiser.clone()),
            taps: pipeline
                .and_then(|p| p.debug_taps.as_ref())
                .and_then(|t| t.session(stream)),
        }
    }

    pub(super) fn filters_audio(&self) -> bool {
        (self.agc.is_some() && !self.native_gain) || self.denoiser.is_some() || self.taps.is_some()
    }

    pub(super) fn reset(&self, stream: &str) {
        if let Some(agc) = &self.agc {
            agc.reset(stream);
        }
        if let Some(denoiser) = &self.denoiser {
            denoiser.reset(stream);
        }
    }

    pub(super) fn finish(&mut self, stream: &str) {
        self.reset(stream);
        self.agc = None;
        self.denoiser = None;
        self.taps = None;
    }

    fn process(&mut self, stream: &str, input: AudioFrame) -> AudioFrame {
        let gained = self
            .agc
            .as_ref()
            .filter(|_| !self.native_gain)
            .and_then(|agc| filtered("agc", agc.name(), &input, agc.process(&input, stream)));
        let current = gained.as_ref().unwrap_or(&input);
        let denoised = self
            .denoiser
            .as_ref()
            .and_then(|d| filtered("denoiser", d.name(), current, d.process(current, stream)));
        if let Some(taps) = &mut self.taps {
            taps.record(&input, current, denoised.as_ref().unwrap_or(current));
        }
        denoised.or(gained).unwrap_or(input)
    }
}

fn process(bound: &Bound, frame: AudioFrame) -> AudioFrame {
    let mut stages = lock(&bound.capture);
    if *bound.stopped.borrow() {
        return frame;
    }
    stages.process(&bound.session.id, frame)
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
pub(super) fn to_frame(chunk: &AudioChunk) -> Result<AudioFrame, ChannelError> {
    if !matches!(chunk.format.as_str(), "pcm_s16le" | "pcm") {
        return Err("local audio processing expects PCM16 audio".into());
    }
    Ok(AudioFrame::new(
        chunk.data.clone(),
        AudioFrameOptions {
            sample_rate: chunk.sample_rate,
            channels: chunk.channels,
            #[expect(
                clippy::cast_precision_loss,
                reason = "audio timestamps in milliseconds fit the frame clock"
            )]
            timestamp_ms: chunk.timestamp_ms.map(|ts| ts as f64),
            ..Default::default()
        },
    )?)
}
