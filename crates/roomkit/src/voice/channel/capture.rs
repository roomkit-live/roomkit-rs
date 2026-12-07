//! Run frame processing off the async executor and preserve microphone order.
use super::{Bound, lock};
pub(super) use crate::voice::pipeline::capture_stages::CaptureStages;
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioFrame, AudioFrameOptions},
};
use std::sync::Arc;

/// When a contract is in use, keep the normalized frame and its annotations
/// alongside the chunk passed to recognition.
pub(super) struct Input {
    pub(super) chunk: AudioChunk,
    pub(super) normalized: Option<AudioFrame>,
}

pub(super) async fn relay(
    bound: &Arc<Bound>,
    mut input: tokio::sync::mpsc::Receiver<Input>,
    output: tokio::sync::mpsc::Sender<Input>,
) -> Result<(), ChannelError> {
    while let Some(mut input) = input.recv().await {
        if !input.chunk.data.is_empty() {
            input.chunk.data = frame(bound, &input).await?.data;
            input.normalized = None;
        }
        if output.send(input).await.is_err() {
            break;
        }
    }
    Ok(())
}

pub(super) async fn frame(bound: &Arc<Bound>, input: &Input) -> Result<AudioFrame, ChannelError> {
    let frame = match &input.normalized {
        Some(frame) => frame.clone(),
        None => to_frame(&input.chunk)?,
    };
    if !bound.filters_audio() {
        return Ok(frame);
    }
    let bound = Arc::clone(bound);
    Ok(tokio::task::spawn_blocking(move || process(&bound, frame)).await?)
}

fn process(bound: &Bound, frame: AudioFrame) -> AudioFrame {
    let mut stages = lock(&bound.capture);
    if *bound.stopped.borrow() {
        return frame;
    }
    stages.process(&bound.session.id, frame)
}

pub(super) fn to_frame(chunk: &AudioChunk) -> Result<AudioFrame, ChannelError> {
    let sample_width = super::formats::sample_width(&chunk.format).ok_or_else(|| {
        format!(
            "local audio processing expects decoded PCM, got {}",
            chunk.format
        )
    })?;
    Ok(AudioFrame::new(
        chunk.data.clone(),
        AudioFrameOptions {
            sample_rate: chunk.sample_rate,
            channels: chunk.channels,
            sample_width,
            #[expect(
                clippy::cast_precision_loss,
                reason = "audio timestamps in milliseconds fit the frame clock"
            )]
            timestamp_ms: chunk.timestamp_ms.map(|ts| ts as f64),
            ..Default::default()
        },
    )?)
}
