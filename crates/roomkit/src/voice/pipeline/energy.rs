//! PCM16 energy-based speech detection (RFC §12.3.8).
use super::{VadConfig, VadEvent, VadEventType, VadProvider};
use crate::{ChannelError, voice::AudioFrame};
use bytes::{Bytes, BytesMut};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, PoisonError},
};

/// Constructor arguments of the energy detector, in PCM16 amplitude and milliseconds.
#[derive(Clone, Debug)]
pub struct EnergyVadProviderOptions {
    /// Minimum RMS amplitude of a speech frame.
    pub energy_threshold: f64,
    /// Consecutive trailing silence required.
    pub silence_threshold_ms: f64,
    /// Minimum accepted segment duration including trailing silence.
    pub min_speech_duration_ms: f64,
    /// Retained audio before speech.
    pub speech_pad_ms: f64,
    /// Force an utterance to end at this duration.
    pub max_speech_duration_ms: f64,
}
impl Default for EnergyVadProviderOptions {
    fn default() -> Self {
        Self {
            energy_threshold: 300.0,
            silence_threshold_ms: 500.0,
            min_speech_duration_ms: 200.0,
            speech_pad_ms: 300.0,
            max_speech_duration_ms: 60_000.0,
        }
    }
}

/// Detect speech with a PCM energy threshold and no external model.
#[derive(Debug, Default)]
pub struct EnergyVadProvider {
    settings: Mutex<EnergyVadProviderOptions>,
    streams: Mutex<HashMap<String, Speech>>,
}

impl EnergyVadProvider {
    /// Construct a detector; streams acquire state only when they receive audio.
    pub fn new(options: EnergyVadProviderOptions) -> Self {
        Self {
            settings: Mutex::new(options),
            streams: Mutex::default(),
        }
    }
}

#[derive(Debug, Default)]
struct Speech {
    leading: VecDeque<(Bytes, f64)>,
    leading_ms: f64,
    audio: Option<BytesMut>,
    duration: f64,
    silence: f64,
}
impl Speech {
    fn process(
        &mut self,
        frame: &AudioFrame,
        ms: f64,
        voiced: bool,
        c: &EnergyVadProviderOptions,
    ) -> Option<VadEvent> {
        let Some(audio) = &mut self.audio else {
            self.leading.push_back((frame.data.clone(), ms));
            self.leading_ms += ms;
            while self.leading_ms > c.speech_pad_ms && self.leading.len() > 1 {
                if let Some((_, duration)) = self.leading.pop_front() {
                    self.leading_ms -= duration;
                }
            }
            if !voiced {
                return None;
            }
            let mut audio = BytesMut::new();
            for (data, _) in self.leading.drain(..) {
                audio.extend_from_slice(&data);
            }
            self.leading_ms = 0.0;
            self.duration = ms;
            let mut event = VadEvent::new(VadEventType::SpeechStart);
            event.audio_bytes = Some(Bytes::copy_from_slice(&audio));
            event.confidence = Some(1.0);
            self.audio = Some(audio);
            return Some(event);
        };
        audio.extend_from_slice(&frame.data);
        self.duration += ms;
        self.silence = if voiced { 0.0 } else { self.silence + ms };
        if self.silence < c.silence_threshold_ms && self.duration < c.max_speech_duration_ms {
            return None;
        }
        let ended = std::mem::take(self);
        if ended.duration < c.min_speech_duration_ms {
            return Some(VadEvent::new(VadEventType::SpeechEnd));
        }
        let mut event = VadEvent::new(VadEventType::SpeechEnd);
        event.audio_bytes = ended.audio.map(BytesMut::freeze);
        event.duration_ms = Some(ended.duration);
        Some(event)
    }
}
impl VadProvider for EnergyVadProvider {
    fn name(&self) -> &'static str {
        "EnergyVADProvider"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        Ok(self
            .process_with_rejections(frame, stream)?
            .filter(|event| event.r#type != VadEventType::SpeechEnd || event.audio_bytes.is_some()))
    }
    fn process_with_rejections(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<VadEvent>, ChannelError> {
        if frame.sample_width != 2
            || frame.sample_rate == 0
            || !matches!(frame.channels, 1 | 2)
            || !frame
                .data
                .len()
                .is_multiple_of(2 * usize::from(frame.channels))
        {
            return Err("energy VAD requires aligned PCM16 audio".into());
        }
        if frame.data.is_empty() {
            return Ok(None);
        }
        let samples = frame.data.as_chunks::<2>().0;
        let energy: f64 = samples
            .iter()
            .map(|&s| f64::from(i16::from_le_bytes(s)).powi(2))
            .sum();
        let count = f64::from(u32::try_from(samples.len())?);
        let duration = 1000.0 * count / f64::from(frame.sample_rate) / f64::from(frame.channels);
        let settings = self
            .settings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let voiced = (energy / count).sqrt() >= settings.energy_threshold;
        let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(streams
            .entry(stream.to_owned())
            .or_default()
            .process(frame, duration, voiced, &settings))
    }
    fn configure(&self, config: &VadConfig) -> Result<(), ChannelError> {
        let mut settings = self.settings.lock().unwrap_or_else(PoisonError::into_inner);
        let mut c = settings.clone();
        let keys = [
            "energy_threshold",
            "silence_threshold_ms",
            "min_speech_duration_ms",
            "speech_pad_ms",
            "max_speech_duration_ms",
        ];
        for (key, value) in &config.settings(self.name(), &keys)? {
            let field = match key.as_str() {
                "energy_threshold" => &mut c.energy_threshold,
                "silence_threshold_ms" => &mut c.silence_threshold_ms,
                "min_speech_duration_ms" => &mut c.min_speech_duration_ms,
                "speech_pad_ms" => &mut c.speech_pad_ms,
                "max_speech_duration_ms" => &mut c.max_speech_duration_ms,
                _ => return Err(format!("EnergyVADProvider has no VAD setting {key}").into()),
            };
            *field = value
                .as_f64()
                .ok_or_else(|| format!("EnergyVADProvider setting {key} must be a number"))?;
        }
        *settings = c;
        Ok(())
    }
    fn reset(&self, stream: &str) {
        self.streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(stream);
    }
    fn close(&self) {
        self.streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::AudioFrameOptions;

    fn block(sample: i16) -> AudioFrame {
        AudioFrame::new(
            sample.to_le_bytes().repeat(1600).into(),
            AudioFrameOptions::default(),
        )
        .unwrap()
    }

    #[test]
    fn streams_do_not_share_silence_and_reset_discards_only_one_speaker() {
        let vad = EnergyVadProvider::new(EnergyVadProviderOptions {
            silence_threshold_ms: 100.0,
            ..Default::default()
        });
        let quiet = block(0);
        let voice = block(400);
        for speaker in ["alice", "bob"] {
            assert_eq!(
                vad.process(&voice, speaker).unwrap().unwrap().r#type,
                VadEventType::SpeechStart
            );
        }
        vad.reset("alice");
        assert!(vad.process(&quiet, "alice").unwrap().is_none());
        let end = vad.process(&quiet, "bob").unwrap().unwrap();
        assert_eq!(end.r#type, VadEventType::SpeechEnd);
        assert_eq!(
            end.audio_bytes.unwrap().len(),
            voice.data.len() + quiet.data.len()
        );
    }

    #[test]
    fn named_settings_override_extra_and_invalid_config_is_atomic() {
        let vad = EnergyVadProvider::default();
        let mut config = VadConfig {
            silence_threshold_ms: Some(100),
            ..Default::default()
        };
        config
            .extra
            .insert("silence_threshold_ms".into(), "ignored".into());
        config.extra.insert("energy_threshold".into(), 400.into());
        vad.configure(&config).unwrap();
        config
            .extra
            .insert("silence_threshold_ms".into(), serde_json::Value::Null);
        config.extra.insert("energy_threshold".into(), 20.into());
        assert!(vad.configure(&config).is_err());
        assert!(vad.process(&block(399), "alice").unwrap().is_none());
        assert!(vad.process(&block(400), "alice").unwrap().is_some());
        assert_eq!(
            vad.process(&block(0), "alice").unwrap().unwrap().r#type,
            VadEventType::SpeechEnd
        );
    }
}
