//! Local playback supplied by a host, independently of the outbound AEC.
mod band;
mod filter;
use super::DenoiserProvider;
use crate::{ChannelError, voice::AudioFrame};
use filter::{Filter, Plans};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, Mutex, PoisonError},
};

/// Gain after suppressing correlated stereo playback (RFC §12.3.2, RK-12.3.2-005).
#[derive(Debug, Clone, Copy)]
pub struct PlaybackDenoiserProviderOptions {
    /// Gain in decibels, from 0 through 24. Defaults to 12.
    pub gain_db: f64,
}
impl Default for PlaybackDenoiserProviderOptions {
    fn default() -> Self {
        Self { gain_db: 12.0 }
    }
}
type Reference = dyn Fn(&AudioFrame, &str) -> Option<AudioFrame> + Send + Sync;
type Streams = HashMap<String, Arc<Mutex<Filter>>>;

/// Process 20 ms of 16 kHz mono PCM16LE per call with a fixed 60 ms delay.
///
/// RFC §12.3.2 (RK-12.3.2-004 through RK-12.3.2-006) keeps the reference
/// local and preserves the delayed microphone at unity gain on reference loss.
pub struct PlaybackDenoiserProvider {
    reference: Box<Reference>,
    plans: Arc<Plans>,
    gain: f64,
    warned: Mutex<HashSet<(u32, u16, u16, usize)>>,
    streams: Mutex<Option<Streams>>,
}
impl fmt::Debug for PlaybackDenoiserProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlaybackDenoiserProvider")
            .field("gain", &self.gain)
            .finish_non_exhaustive()
    }
}
impl PlaybackDenoiserProvider {
    /// The host returns one time-paired stereo block or None without blocking.
    /// Exclude playback already supplied to an assistant echo canceller.
    ///
    /// # Errors
    /// Gain outside 0–24 dB or non-finite.
    pub fn new(
        reference: impl Fn(&AudioFrame, &str) -> Option<AudioFrame> + Send + Sync + 'static,
        options: PlaybackDenoiserProviderOptions,
    ) -> Result<Self, ChannelError> {
        if !(0.0..=24.0).contains(&options.gain_db) {
            return Err("gain_db must be between 0 and 24".into());
        }
        Ok(Self {
            reference: Box::new(reference),
            plans: Arc::new(Plans::new()),
            gain: 10_f64.powf(options.gain_db / 20.),
            warned: Mutex::default(),
            streams: Mutex::new(Some(HashMap::new())),
        })
    }
}
impl DenoiserProvider for PlaybackDenoiserProvider {
    fn name(&self) -> &'static str {
        "playback"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        let format = (
            frame.sample_rate,
            frame.channels,
            frame.sample_width,
            frame.data.len(),
        );
        if format != (16000, 1, 2, 640) {
            if self
                .warned
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(format)
            {
                tracing::warn!(?format, "unsupported playback denoiser input format");
            }
            self.reset(stream);
            return Ok(frame.clone());
        }
        let state = {
            let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(map) = streams.as_mut() else {
                return Ok(frame.clone());
            };
            Arc::clone(
                map.entry(stream.to_owned())
                    .or_insert_with(|| Arc::new(Mutex::new(Filter::new(Arc::clone(&self.plans))))),
            )
        };
        let paired = (self.reference)(frame, stream).filter(|r| {
            (r.sample_rate, r.channels, r.sample_width, r.data.len()) == (16000, 2, 2, 1280)
        });
        let data = state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .process(
                paired.as_ref().map(|f| f.data.as_ref()),
                &frame.data,
                self.gain,
            );
        Ok(AudioFrame {
            data: data.into(),
            ..frame.clone()
        })
    }
    fn reset(&self, stream: &str) {
        if let Some(streams) = self
            .streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            streams.remove(stream);
        }
    }
    fn close(&self) {
        *self.streams.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

#[cfg(test)]
mod tests;
