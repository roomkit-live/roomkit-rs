//! Run frame processing off the async executor and preserve microphone order.
use super::{Bound, lock};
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
    if bound.dsp_runtime.is_none() {
        return Ok(frame);
    }
    let bound = Arc::clone(bound);
    Ok(tokio::task::spawn_blocking(move || process(&bound, frame)).await?)
}

fn process(bound: &Bound, frame: AudioFrame) -> AudioFrame {
    let stage = lock(&bound.denoiser);
    if *bound.stopped.borrow() {
        return frame;
    }
    let out = stage
        .as_ref()
        .and_then(|s| filter(s.as_ref(), &bound.session.id, &frame));
    if let Some(taps) = &bound.taps {
        lock(taps).record(&frame, out.as_ref().unwrap_or(&frame));
    }
    out.unwrap_or(frame)
}

fn filter(
    stage: &dyn crate::voice::pipeline::DenoiserProvider,
    stream: &str,
    frame: &AudioFrame,
) -> Option<AudioFrame> {
    match stage.process(frame, stream) {
        Ok(mut out)
            if out.sample_rate == frame.sample_rate
                && out.channels == frame.channels
                && out.sample_width == frame.sample_width
                && out.timestamp_ms == frame.timestamp_ms
                && out.data.len() == frame.data.len() =>
        {
            out.metadata.insert("denoiser".into(), stage.name().into());
            return Some(out);
        }
        Ok(_) => tracing::warn!(
            provider = stage.name(),
            "denoiser changed the frame format or length, forwarding input"
        ),
        Err(error) => {
            tracing::warn!(provider=stage.name(), %error, "denoiser failed, forwarding input");
        }
    }
    None
}
fn to_frame(chunk: &AudioChunk) -> Result<AudioFrame, ChannelError> {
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
