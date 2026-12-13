//! Run frame processing off the async executor and preserve microphone order.
use super::{Bound, lock};
pub(super) use crate::voice::pipeline::capture_stages::CaptureStages;
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    model::ChannelType,
    voice::{AudioChunk, AudioFrame, AudioFrameOptions},
};
use std::sync::Arc;

/// Keep the transport pair until the corresponding processed PCM is admitted.
#[derive(Default)]
pub(super) struct NativeInputs {
    raw: Option<AudioFrame>,
    reference: Option<AudioFrame>,
}

impl NativeInputs {
    pub(super) fn receive(&mut self, stage: &str, frame: &AudioFrame) {
        if stage == "transport_raw" {
            self.raw = None;
            self.reference = None;
        }
        if let Err(error) = frame.validate() {
            tracing::warn!(stage, %error, "invalid native AEC debug frame");
            return;
        }
        match stage {
            "transport_raw" => self.raw = Some(frame.clone()),
            "aec_reference" => self.reference = Some(frame.clone()),
            _ => {}
        }
    }

    pub(super) fn take(&mut self) -> Option<Arc<(AudioFrame, AudioFrame)>> {
        self.raw.take().zip(self.reference.take()).map(Arc::new)
    }
}

/// Keep the capture inputs alongside the chunk until the pipeline processes it.
pub(super) struct Input {
    pub(super) epoch: u64,
    pub(super) buffered: Option<tokio::sync::oneshot::Sender<()>>,
    pub(super) native: Option<Arc<(AudioFrame, AudioFrame)>>,
    pub(super) chunk: AudioChunk,
    pub(super) normalized: Option<AudioFrame>,
}

pub(super) async fn relay<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    mut input: tokio::sync::mpsc::Receiver<Input>,
    output: tokio::sync::mpsc::Sender<Input>,
) -> Result<(), ChannelError> {
    while let Some(mut input) = input.recv().await {
        if !input.chunk.data.is_empty() {
            let processed = frame(kit, bound, &input).await?;
            input.chunk.data = processed.data.clone();
            input.normalized = Some(processed);
            input.native = None;
        }
        if bound.media.bridge.is_some() {
            // A recognizer may stall indefinitely. Keep routing the live call and
            // bound the unconsumed STT input even when inference falls behind.
            match output.try_send(input) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    tracing::warn!("dropping a voice recognition frame while the bridge is live");
                }
            }
        } else if output.send(input).await.is_err() {
            break;
        }
    }
    Ok(())
}

pub(super) async fn frame<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    input: &Input,
) -> Result<AudioFrame, ChannelError> {
    let frame = processed(kit, bound, input).await?;
    if !frame.data.is_empty() && !*bound.stopped.borrow() {
        bound.media.received(bound, &frame, input.epoch);
    }
    Ok(frame)
}
async fn processed<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    input: &Input,
) -> Result<AudioFrame, ChannelError> {
    let frame = match &input.normalized {
        Some(frame) => frame.clone(),
        None => to_frame(&input.chunk)?,
    };
    if !bound.filters_audio() {
        return Ok(frame);
    }
    let native = input.native.clone();
    let worker = Arc::clone(bound);
    let (frame, tone) = bound
        .dsp
        .run(move || {
            let mut stages = lock(&worker.capture);
            let mut frame = frame;
            if *worker.stopped.borrow() {
                return Ok((frame, None));
            }
            let tone = stages.detect(&worker.session.id, &mut frame)?;
            if tone.is_none() {
                frame = stages.process(&worker.session.id, frame, native.as_deref());
            }
            Ok::<_, ChannelError>((frame, tone))
        })
        .await??;
    let Some(tone) = tone else {
        return Ok(frame);
    };
    if !*bound.stopped.borrow()
        && let Some(kit) = kit.upgrade()
    {
        let hooks = kit.inner.wiring().channel_hooks(
            &bound.session.room_id,
            &bound.session.channel_id,
            &ChannelType::VOICE,
        );
        bound
            .digits
            .report(&hooks, tone.for_session(Arc::clone(&bound.session)))
            .await;
    }
    let native = input.native.clone();
    let worker = Arc::clone(bound);
    bound
        .dsp
        .run(move || {
            let mut stages = lock(&worker.capture);
            if *worker.stopped.borrow() {
                frame
            } else {
                stages.process(&worker.session.id, frame, native.as_deref())
            }
        })
        .await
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
