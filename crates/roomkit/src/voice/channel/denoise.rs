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
    if lock(&bound.denoiser).is_none() {
        return Ok(frame);
    }
    let bound = Arc::clone(bound);
    Ok(tokio::task::spawn_blocking(move || process(&bound, frame)).await?)
}

fn process(bound: &Bound, frame: AudioFrame) -> AudioFrame {
    let stage = lock(&bound.denoiser);
    if !*bound.stopped.borrow()
        && let Some(stage) = stage.as_ref()
    {
        match stage.process(&frame, &bound.session.id) {
            Ok(mut out)
                if out.sample_rate == frame.sample_rate
                    && out.channels == frame.channels
                    && out.sample_width == frame.sample_width
                    && out.timestamp_ms == frame.timestamp_ms
                    && out.data.len() == frame.data.len() =>
            {
                out.metadata.insert("denoiser".into(), stage.name().into());
                return out;
            }
            Ok(_) => tracing::warn!(
                provider = stage.name(),
                "denoiser changed the frame format or length, forwarding input"
            ),
            Err(error) => {
                tracing::warn!(provider=stage.name(), %error, "denoiser failed, forwarding input");
            }
        }
    }
    frame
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
