use crate::model::Metadata;
use bytes::Bytes;
use thiserror::Error;

/// A chunk of outbound audio (RFC §12.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioChunk {
    /// Decoded audio bytes.
    pub data: Bytes,
    /// Samples per second.
    pub sample_rate: u32,
    /// Channel count.
    pub channels: u16,
    /// PCM encoding.
    pub format: String,
    /// Presentation time in milliseconds.
    pub timestamp_ms: Option<i64>,
    /// Whether this is the last chunk.
    pub is_final: bool,
}

impl AudioChunk {
    /// A mono, signed 16-bit PCM chunk at 16 kHz.
    pub fn new(data: Bytes) -> Self {
        Self {
            data,
            sample_rate: 16000,
            channels: 1,
            format: "pcm_s16le".into(),
            timestamp_ms: None,
            is_final: false,
        }
    }
}

/// Audio parameters for a transport or processing stage (RFC §12.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioFormat {
    /// Sample rate in Hz.
    pub sample_rate: u32,
    /// Number of audio channels.
    pub channels: u16,
    /// Bytes per sample.
    pub sample_width: u16,
    /// Codec name.
    pub codec: String,
}

impl Default for AudioFormat {
    fn default() -> Self {
        Self {
            sample_rate: 16000,
            channels: 1,
            sample_width: 2,
            codec: "pcm_s16le".into(),
        }
    }
}

/// The frame format or byte count is invalid (RFC §12.2).
#[derive(Debug, Error)]
#[error("invalid audio frame: {0}")]
pub struct AudioFrameError(&'static str);

/// A frame of inbound audio (RFC §12.2).
#[derive(Clone, Debug, PartialEq)]
pub struct AudioFrame {
    /// The frame's PCM bytes.
    pub data: Bytes,
    /// Sample rate in Hz.
    pub sample_rate: u32,
    /// One or two audio channels.
    pub channels: u16,
    /// Bytes per sample.
    pub sample_width: u16,
    /// Relative session time, in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Processing-stage annotations.
    pub metadata: Metadata,
}

/// Optional parameters of a PCM frame (RFC §12.2).
#[derive(Clone, Debug)]
pub struct AudioFrameOptions {
    /// Samples per second.
    pub sample_rate: u32,
    /// Number of PCM channels.
    pub channels: u16,
    /// Bytes per sample.
    pub sample_width: u16,
    /// Relative timestamp, in milliseconds.
    pub timestamp_ms: Option<f64>,
    /// Processing annotations.
    pub metadata: Metadata,
}
impl Default for AudioFrameOptions {
    fn default() -> Self {
        Self {
            sample_rate: 16_000,
            channels: 1,
            sample_width: 2,
            timestamp_ms: None,
            metadata: Metadata::new(),
        }
    }
}

impl AudioFrame {
    /// Construct a frame using the same bounds and alignment as the Python model.
    ///
    /// # Errors
    /// Returns an error for an invalid format or a partial sample frame.
    pub fn new(data: Bytes, options: AudioFrameOptions) -> Result<Self, AudioFrameError> {
        let frame = Self {
            data,
            sample_rate: options.sample_rate,
            channels: options.channels,
            sample_width: options.sample_width,
            timestamp_ms: options.timestamp_ms,
            metadata: options.metadata,
        };
        frame.validate()?;
        Ok(frame)
    }

    pub(super) fn validate(&self) -> Result<(), AudioFrameError> {
        if !(1..=192_000).contains(&self.sample_rate) {
            return Err(AudioFrameError("sample rate"));
        }
        if !matches!(self.channels, 1 | 2) {
            return Err(AudioFrameError("channel count"));
        }
        if !matches!(self.sample_width, 1 | 2 | 4) {
            return Err(AudioFrameError("sample width"));
        }
        if !self
            .data
            .len()
            .is_multiple_of(usize::from(self.channels * self.sample_width))
        {
            return Err(AudioFrameError("unaligned data"));
        }
        Ok(())
    }
}
