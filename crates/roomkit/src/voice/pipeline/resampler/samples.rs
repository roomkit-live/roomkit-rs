//! Signed little-endian PCM, deinterleaved while the per-channel filters run.
use crate::{ChannelError, voice::AudioFrame};
use bytes::Bytes;

fn maximum(width: u16) -> f64 {
    match width {
        1 => f64::from(i8::MAX),
        2 => f64::from(i16::MAX),
        _ => f64::from(i32::MAX),
    }
}

fn sample(bytes: &[u8]) -> Result<f64, ChannelError> {
    match *bytes {
        [a] => Ok(f64::from(i8::from_le_bytes([a]))),
        [a, b] => Ok(f64::from(i16::from_le_bytes([a, b]))),
        [a, b, c, d] => Ok(f64::from(i32::from_le_bytes([a, b, c, d]))),
        _ => Err("invalid PCM sample width".into()),
    }
}

pub(super) fn decode(
    frame: &AudioFrame,
    channels: u16,
    width: u16,
) -> Result<Vec<Vec<f64>>, ChannelError> {
    let scale = maximum(width) / maximum(frame.sample_width);
    let step = usize::from(frame.sample_width);
    let mut data = vec![Vec::new(); usize::from(channels)];
    for pair in frame.data.chunks_exact(step * usize::from(frame.channels)) {
        let (first, second) = pair.split_at(step);
        let left = sample(first)? * scale;
        let right = if second.is_empty() {
            left
        } else {
            sample(second)? * scale
        };
        match data.as_mut_slice() {
            [mono] => mono.push(left.midpoint(right)),
            [a, b] => {
                a.push(left);
                b.push(right);
            }
            _ => return Err("invalid output channel count".into()),
        }
    }
    Ok(data)
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "PCM output rounds to nearest and saturates to its signed sample width"
)]
pub(super) fn encode(
    channels: &[Vec<f64>],
    source_width: u16,
    width: u16,
) -> Result<Bytes, ChannelError> {
    let scale = maximum(width) / maximum(source_width);
    let mut data = Vec::new();
    let count = channels.first().map_or(0, Vec::len);
    for i in 0..count {
        for channel in channels {
            let value = channel.get(i).ok_or("unaligned resampler channels")?;
            let value = (value * scale).round_ties_even();
            match width {
                1 => data.extend_from_slice(&(value as i8).to_le_bytes()),
                2 => data.extend_from_slice(&(value as i16).to_le_bytes()),
                4 => data.extend_from_slice(&(value as i32).to_le_bytes()),
                _ => return Err("invalid output sample width".into()),
            }
        }
    }
    Ok(data.into())
}
