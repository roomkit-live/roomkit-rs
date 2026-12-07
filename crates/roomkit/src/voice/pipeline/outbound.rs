//! Ordered operations on an outbound frame, also used before a channel's transport handoff.
use super::AudioPostProcessor;
use crate::{ChannelError, voice::AudioFrame};
use std::sync::Arc;

pub(in crate::voice) fn postprocess(
    stages: &[Arc<dyn AudioPostProcessor>],
    mut frame: AudioFrame,
    stream: &str,
    require_pcm16: bool,
    cancelled: impl Fn() -> bool,
) -> Result<AudioFrame, ChannelError> {
    for stage in stages {
        if cancelled() {
            return Err("voice playback was interrupted".into());
        }
        match stage.process(&frame, stream) {
            Ok(out) if (!require_pcm16 || out.sample_width == 2) && out.validate().is_ok() => {
                frame = out;
            }
            Ok(out) if require_pcm16 && out.sample_width != 2 => tracing::warn!(
                stage = stage.name(),
                sample_width = out.sample_width,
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
    }
    Ok(frame)
}
