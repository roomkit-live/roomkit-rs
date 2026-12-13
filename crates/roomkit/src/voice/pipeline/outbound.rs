//! Ordered operations on an outbound frame, also used before a channel's transport handoff.
use super::{AudioPostProcessor, DebugTapSession};
use crate::{ChannelError, voice::AudioFrame};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(in crate::voice) enum OutputFormat {
    Flexible,
    Pcm16,
    Realtime,
}

impl OutputFormat {
    fn accepts(self, previous: &AudioFrame, next: &AudioFrame) -> bool {
        match self {
            Self::Flexible => true,
            Self::Pcm16 => next.sample_width == 2,
            // The realtime transport receives bytes without per-frame metadata.
            Self::Realtime => {
                next.sample_width == 2
                    && next.channels == 1
                    && next.sample_rate == previous.sample_rate
            }
        }
    }
}

pub(in crate::voice) fn postprocess(
    stages: &[Arc<dyn AudioPostProcessor>],
    mut frame: AudioFrame,
    stream: &str,
    format: OutputFormat,
    taps: Option<&DebugTapSession>,
    cancelled: impl Fn() -> bool,
) -> Result<AudioFrame, ChannelError> {
    if cancelled() {
        return Err("voice playback was interrupted".into());
    }
    if let Some(taps) = taps {
        taps.before_postprocessors(&frame);
    }
    for stage in stages {
        match stage.process(&frame, stream) {
            Ok(out) if format.accepts(&frame, &out) && out.validate().is_ok() => {
                frame = out;
            }
            Ok(out) if !format.accepts(&frame, &out) => tracing::warn!(
                stage = stage.name(),
                sample_width = out.sample_width,
                channels = out.channels,
                sample_rate = out.sample_rate,
                "postprocessor has no transport converter, keeping the previous PCM16 frame"
            ),
            Ok(_) => tracing::warn!(
                stage = stage.name(),
                "postprocessor returned an invalid PCM frame"
            ),
            Err(error) => {
                tracing::warn!(stage = stage.name(), %error, "outbound audio stage failed");
            }
        }
        if cancelled() {
            return Err("voice playback was interrupted".into());
        }
    }
    if let Some(taps) = taps {
        taps.after_postprocessors(&frame);
    }
    Ok(frame)
}
