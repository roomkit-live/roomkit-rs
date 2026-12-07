//! PCM format conversion at the two boundaries of the audio pipeline (RFC §12.3.3).
use super::sinc::PcmRateConverter;
use crate::{
    ChannelError,
    voice::{AudioFormat, AudioFrame},
};
use std::{
    fmt::Debug,
    sync::{Arc, Mutex},
};

/// Audio received from the transport, returned to it, and used within the pipeline.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AudioPipelineContract {
    /// Decoded input supplied by the transport.
    pub transport_inbound_format: AudioFormat,
    /// Output format expected by the transport.
    pub transport_outbound_format: AudioFormat,
    /// Working format after inbound conversion and before outbound conversion.
    pub internal_format: AudioFormat,
}

impl AudioPipelineContract {
    /// Alias for the format decoded from the transport.
    pub fn input_format(&self) -> &AudioFormat {
        &self.transport_inbound_format
    }
    /// Alias for the format sent to the transport.
    pub fn output_format(&self) -> &AudioFormat {
        &self.transport_outbound_format
    }
}

/// A converter can serve several streams. Buffers and phase belong to their stream.
pub trait ResamplerProvider: Debug + Send + Sync {
    /// Name reported in diagnostics.
    fn name(&self) -> &str;

    /// Convert one frame while preserving its timestamp and metadata.
    ///
    /// # Errors
    /// The frame, target format or conversion is invalid.
    fn resample(
        &self,
        frame: &AudioFrame,
        target_rate: u32,
        target_channels: u16,
        target_width: u16,
        stream: &str,
    ) -> Result<AudioFrame, ChannelError>;

    /// Return any delayed audio at the end of this stream.
    ///
    /// # Errors
    /// The requested output format is invalid or the converter fails.
    fn flush(
        &self,
        _target_rate: u32,
        _target_channels: u16,
        _target_width: u16,
        _stream: &str,
    ) -> Result<Option<AudioFrame>, ChannelError> {
        Ok(None)
    }

    /// Drop the buffered samples for one stream, or every stream with `None`.
    fn reset(&self, _stream: Option<&str>) {}

    /// Release provider resources.
    fn close(&self) {}
}

#[derive(Debug, Eq, PartialEq)]
struct Conversion {
    stream: String,
    source_rate: u32,
    target_rate: u32,
    channels: u16,
}

type Channels = Arc<Mutex<Vec<PcmRateConverter>>>;

/// Streaming windowed-sinc PCM converter with independent history per stream.
#[derive(Debug)]
pub struct SincResamplerProvider {
    taps: u32,
    streams: Mutex<Vec<(Conversion, Channels)>>,
}

/// Sinc filter design parameters.
#[derive(Clone, Copy, Debug)]
pub struct SincResamplerProviderOptions {
    /// Reach on either side in samples of the lower rate.
    pub taps: u32,
}
impl Default for SincResamplerProviderOptions {
    fn default() -> Self {
        Self { taps: 16 }
    }
}

impl Default for SincResamplerProvider {
    fn default() -> Self {
        Self {
            taps: SincResamplerProviderOptions::default().taps,
            streams: Mutex::default(),
        }
    }
}

impl SincResamplerProvider {
    /// Set the kernel reach in samples of the lower rate (default 16).
    ///
    /// # Errors
    /// The kernel needs at least one tap.
    pub fn new(options: SincResamplerProviderOptions) -> Result<Self, ChannelError> {
        let taps = options.taps;
        if taps == 0 {
            return Err("taps must be at least 1".into());
        }
        Ok(Self {
            taps,
            ..Self::default()
        })
    }

    fn channels(&self, key: Conversion) -> Result<Channels, ChannelError> {
        let mut streams = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, channels)) = streams.iter().find(|(id, _)| *id == key) {
            return Ok(Arc::clone(channels));
        }
        let filters = (0..key.channels)
            .map(|_| PcmRateConverter::with_taps(key.source_rate, key.target_rate, self.taps))
            .collect::<Result<Vec<_>, _>>()?;
        let channels = Arc::new(Mutex::new(filters));
        streams.push((key, Arc::clone(&channels)));
        Ok(channels)
    }
}

impl ResamplerProvider for SincResamplerProvider {
    fn name(&self) -> &'static str {
        "sinc"
    }

    fn resample(
        &self,
        frame: &AudioFrame,
        target_rate: u32,
        target_channels: u16,
        target_width: u16,
        stream: &str,
    ) -> Result<AudioFrame, ChannelError> {
        frame.validate()?;
        if !(1..=192_000).contains(&target_rate)
            || !matches!(target_channels, 1 | 2)
            || !matches!(target_width, 1 | 2 | 4)
        {
            return Err("invalid target PCM format".into());
        }
        if (frame.sample_rate, frame.channels, frame.sample_width)
            == (target_rate, target_channels, target_width)
        {
            return Ok(frame.clone());
        }
        // Use a stable amplitude scale for samples kept across frame boundaries.
        let working_width = if target_rate == frame.sample_rate {
            target_width
        } else {
            2
        };
        let mut samples = samples::decode(frame, target_channels, working_width)?;
        if target_rate != frame.sample_rate && !frame.data.is_empty() {
            let channels = self.channels(Conversion {
                stream: stream.into(),
                source_rate: frame.sample_rate,
                target_rate,
                channels: target_channels,
            })?;
            let mut filters = channels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (channel, filter) in samples.iter_mut().zip(&mut *filters) {
                *channel = filter.convert_samples(channel)?;
            }
        }
        Ok(AudioFrame {
            data: samples::encode(&samples, working_width, target_width)?,
            sample_rate: target_rate,
            channels: target_channels,
            sample_width: target_width,
            ..frame.clone()
        })
    }

    fn flush(
        &self,
        target_rate: u32,
        target_channels: u16,
        target_width: u16,
        stream: &str,
    ) -> Result<Option<AudioFrame>, ChannelError> {
        if !matches!(target_width, 1 | 2 | 4) {
            return Err("invalid output sample width".into());
        }
        let mut streams = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(index) = streams.iter().position(|(key, _)| {
            key.stream == stream
                && key.target_rate == target_rate
                && key.channels == target_channels
        }) else {
            return Ok(None);
        };
        let (_, channels) = streams.remove(index);
        drop(streams);
        let values: Vec<_> = channels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter_mut()
            .map(PcmRateConverter::flush_samples)
            .collect();
        let data = samples::encode(&values, 2, target_width)?;
        Ok((!data.is_empty()).then(|| AudioFrame {
            data,
            sample_rate: target_rate,
            channels: target_channels,
            sample_width: target_width,
            timestamp_ms: None,
            metadata: crate::model::Metadata::new(),
        }))
    }

    fn reset(&self, stream: Option<&str>) {
        let mut streams = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match stream {
            Some(stream) => streams.retain(|(key, _)| key.stream != stream),
            None => streams.clear(),
        }
    }

    fn close(&self) {
        self.reset(None);
    }
}

mod samples;

#[cfg(test)]
mod tests;
