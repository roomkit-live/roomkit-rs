//! Scripted VAD and diarization observations, replayed independently for each stream.
use super::{AudioFrame, ChannelError, STANDARD, field, lock, speech::KINDS};
use base64::Engine;
use roomkit::voice::pipeline::{DiarizationProvider, DiarizationResult, VadEvent, VadProvider};
use serde_json::Value;
use std::{collections::HashMap, sync::Mutex};

#[derive(Debug)]
pub(in super::super) struct Detector<T> {
    events: Vec<Option<T>>,
    cursors: Mutex<HashMap<String, usize>>,
}
impl Detector<VadEvent> {
    pub(in super::super) fn from_steps(steps: &[Value]) -> Result<Self, ChannelError> {
        let events = steps
            .iter()
            .map(|step| {
                if step.is_null() {
                    return Ok(None);
                }
                let (_, kind) = KINDS
                    .iter()
                    .find(|(name, _)| step["type"] == *name)
                    .ok_or("unknown VAD event type")?;
                let mut event = VadEvent::new(*kind);
                event.audio_bytes = step["audio_bytes"]
                    .as_str()
                    .map(|v| STANDARD.decode(v))
                    .transpose()?
                    .map(Into::into);
                event.confidence = step["confidence"].as_f64();
                event.duration_ms = step["duration_ms"].as_f64();
                event.level_db = step["level_db"].as_f64();
                Ok::<_, ChannelError>(Some(event))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self::new(events))
    }
}
impl VadProvider for Detector<VadEvent> {
    fn name(&self) -> &'static str {
        "scripted VAD"
    }
    fn process(&self, _: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        Ok(self.next(stream))
    }
    fn reset(&self, stream: &str) {
        self.restart(stream);
    }
}

impl<T: Clone> Detector<T> {
    pub(in super::super) fn new(events: Vec<Option<T>>) -> Self {
        Self {
            events,
            cursors: Mutex::default(),
        }
    }

    pub(in super::super) fn next(&self, stream: &str) -> Option<T> {
        let mut cursors = lock(&self.cursors);
        let index = cursors.entry(stream.to_owned()).or_default();
        let event = self.events.get(*index).cloned().flatten();
        *index += 1;
        event
    }

    pub(in super::super) fn restart(&self, stream: &str) {
        lock(&self.cursors).remove(stream);
    }
}

impl Detector<DiarizationResult> {
    pub(in super::super) fn from_speakers(steps: &[Value]) -> Result<Self, ChannelError> {
        let events = steps
            .iter()
            .map(|step| {
                if step.is_null() {
                    return Ok(None);
                }
                Ok(Some(DiarizationResult {
                    speaker_id: field(step, "speaker_id")?,
                    confidence: field(step, "confidence")?,
                    is_new_speaker: field(step, "is_new_speaker")?,
                }))
            })
            .collect::<Result<_, ChannelError>>()?;
        Ok(Self::new(events))
    }
}
impl DiarizationProvider for Detector<DiarizationResult> {
    fn name(&self) -> &'static str {
        "scripted diarizer"
    }

    fn process(
        &self,
        _: &AudioFrame,
        stream: &str,
    ) -> Result<Option<DiarizationResult>, ChannelError> {
        Ok(self.next(stream))
    }

    fn reset(&self, stream: &str) {
        self.restart(stream);
    }
}
