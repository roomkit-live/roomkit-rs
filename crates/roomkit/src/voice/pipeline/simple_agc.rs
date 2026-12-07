//! Adaptive RMS gain for signed 16-bit little-endian microphone input.
use super::{AgcConfig, AgcProvider};
use crate::{ChannelError, voice::AudioFrame};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
};

/// Optional configuration of the built-in microphone gain controller.
#[derive(Clone, Debug, Default)]
pub struct SimpleAgcProviderOptions {
    /// Omit to use the default AGC settings.
    pub config: Option<AgcConfig>,
}

/// Stream-local gain control with a silence floor and a peak limiter.
#[derive(Debug)]
pub struct SimpleAgcProvider {
    config: AgcConfig,
    silence_threshold_dbfs: f64,
    min_gain_db: f64,
    warned_formats: Mutex<HashSet<(u32, u16, u16)>>,
    // None marks a closed provider. A late frame cannot recreate a stream.
    streams: Mutex<Option<HashMap<String, f64>>>,
}

impl Default for SimpleAgcProvider {
    fn default() -> Self {
        Self {
            config: AgcConfig::default(),
            silence_threshold_dbfs: -60.0,
            min_gain_db: -30.0,
            warned_formats: Mutex::default(),
            streams: Mutex::new(Some(HashMap::new())),
        }
    }
}

impl SimpleAgcProvider {
    /// Create a PCM16 controller. Metadata may set `silence_threshold_dbfs`
    /// (default −60) and `min_gain_db` (default −30).
    ///
    /// # Errors
    /// Returns an error for invalid gain settings or non-finite thresholds.
    pub fn new(options: SimpleAgcProviderOptions) -> Result<Self, ChannelError> {
        let Some(config) = options.config else {
            return Ok(Self::default());
        };
        config.validate()?;
        let setting = |name: &str, default: f64| -> Result<f64, ChannelError> {
            let Some(value) = config.metadata.get(name) else {
                return Ok(default);
            };
            value
                .as_f64()
                .filter(|v| v.is_finite() && *v <= 0.0)
                .ok_or_else(|| format!("{name} must be a finite number at most 0").into())
        };
        Ok(Self {
            silence_threshold_dbfs: setting("silence_threshold_dbfs", -60.0)?,
            min_gain_db: setting("min_gain_db", -30.0)?,
            config,
            ..Self::default()
        })
    }

    fn gain(&self, stream: &str, level_dbfs: f64, duration_ms: f64, peak: f64) -> Option<f64> {
        let mut state = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let streams = state.as_mut()?;
        if peak == 0.0 || level_dbfs < self.silence_threshold_dbfs {
            return Some(0.0);
        }
        let previous = if let Some(value) = streams.get_mut(stream) {
            value
        } else {
            streams.entry(stream.to_owned()).or_default()
        };
        let desired = (self.config.target_level_dbfs - level_dbfs)
            .clamp(self.min_gain_db, self.config.max_gain_db);
        let time = if desired > *previous {
            self.config.attack_ms
        } else {
            self.config.release_ms
        };
        let alpha = if time > 0.0 {
            -(-duration_ms / time).exp_m1()
        } else {
            1.0
        };
        let limiter = 20.0 * (32767.0 / peak).log10();
        *previous = (*previous + alpha * (desired - *previous)).min(limiter);
        Some(*previous)
    }
}

impl AgcProvider for SimpleAgcProvider {
    fn name(&self) -> &'static str {
        "simple_agc"
    }

    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        if frame.sample_width != 2
            || frame.sample_rate == 0
            || frame.channels == 0
            || !frame
                .data
                .len()
                .is_multiple_of(2 * usize::from(frame.channels))
        {
            let format = (frame.sample_rate, frame.channels, frame.sample_width);
            if self
                .warned_formats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(format)
            {
                tracing::warn!(?format, "simple AGC needs aligned PCM16; forwarding input");
            }
            return Ok(frame.clone());
        }
        let (samples, _) = frame.data.as_chunks::<2>();
        let (energy, peak) = samples
            .iter()
            .map(|s| f64::from(i16::from_le_bytes(*s)))
            .fold((0.0, 0.0_f64), |(sum, max), sample| {
                (sum + sample * sample, max.max(sample.abs()))
            });
        #[expect(
            clippy::cast_precision_loss,
            reason = "an audio block fits within the exact integer range of f64"
        )]
        let count = samples.len() as f64;
        let level = if peak > 0.0 {
            20.0 * ((energy / count).sqrt() / 32768.0).log10()
        } else {
            f64::NEG_INFINITY
        };
        let duration_ms =
            count * 1000.0 / (f64::from(frame.channels) * f64::from(frame.sample_rate));
        let mut out = frame.clone();
        if let Some(db) = self.gain(stream, level, duration_ms, peak) {
            out.metadata.insert("gain_applied_db".into(), db.into());
            if db != 0.0 {
                let gain = 10.0_f64.powf(db / 20.0);
                out.data = samples
                    .iter()
                    .flat_map(|sample| scaled_sample(*sample, gain))
                    .collect::<Vec<_>>()
                    .into();
            }
        }
        Ok(out)
    }

    fn reset(&self, stream: &str) {
        if let Some(streams) = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
        {
            streams.remove(stream);
        }
    }
    fn close(&self) {
        *self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "rounded and clamped to PCM16"
)]
fn scaled_sample(bytes: [u8; 2], gain: f64) -> [u8; 2] {
    let sample = f64::from(i16::from_le_bytes(bytes)) * gain;
    (sample.round_ties_even().clamp(-32768.0, 32767.0) as i16).to_le_bytes()
}

#[cfg(test)]
#[path = "simple_agc_tests.rs"]
mod tests;
