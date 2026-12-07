//! Decoded PCM at the capture and playback boundaries.
use crate::{
    ChannelError,
    voice::{
        AudioChunk, AudioFrame,
        pipeline::{AudioPipelineConfig, SincResamplerProvider},
    },
};
use std::sync::Arc;

pub(super) fn prepare(config: &mut AudioPipelineConfig) -> Result<(), ChannelError> {
    let Some(contract) = &config.contract else {
        return Ok(());
    };
    let width = contract.transport_outbound_format.sample_width;
    if width != 2 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
            format!("VoiceChannel requires 16-bit PCM transport output (sample_width=2), got sample_width={width}")
        ).into());
    }
    config
        .resampler
        .get_or_insert_with(|| Arc::new(SincResamplerProvider::default()));
    Ok(())
}

pub(super) fn sample_width(format: &str) -> Option<u16> {
    match format {
        "pcm_s8" => Some(1),
        "pcm_s16le" | "pcm" => Some(2),
        "pcm_s32le" => Some(4),
        _ => None,
    }
}

pub(super) fn encoding(width: u16) -> Result<&'static str, ChannelError> {
    match width {
        1 => Ok("pcm_s8"),
        2 => Ok("pcm_s16le"),
        4 => Ok("pcm_s32le"),
        _ => Err(format!("unsupported decoded PCM sample_width={width}").into()),
    }
}

pub(super) fn write_frame(chunk: &mut AudioChunk, frame: &AudioFrame) -> Result<(), ChannelError> {
    chunk.data = frame.data.clone();
    chunk.channels = frame.channels;
    chunk.sample_rate = frame.sample_rate;
    chunk.format = encoding(frame.sample_width)?.into();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "chunk timestamps use whole milliseconds"
    )]
    {
        chunk.timestamp_ms = frame.timestamp_ms.map(|ms| ms as i64);
    }
    Ok(())
}
