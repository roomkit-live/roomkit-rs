//! Per-stream detector observations and the public callbacks that receive them.
use super::{AudioFrame, AudioPipeline, ChannelError, STANDARD, VoiceSession, lock};
use base64::Engine;
use roomkit::voice::pipeline::{VadEvent, VadEventType, VadProvider};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::runtime::Handle;

const KINDS: [(&str, VadEventType); 4] = [
    ("speech_start", VadEventType::SpeechStart),
    ("speech_end", VadEventType::SpeechEnd),
    ("audio_level", VadEventType::AudioLevel),
    ("silence", VadEventType::Silence),
];

#[derive(Debug)]
pub(super) struct Detector {
    events: Vec<Option<VadEvent>>,
    cursors: Mutex<HashMap<String, usize>>,
}
impl Detector {
    pub(super) fn from_steps(steps: &[Value]) -> Result<Self, ChannelError> {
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
        Ok(Self {
            events,
            cursors: Mutex::default(),
        })
    }
}
impl VadProvider for Detector {
    fn name(&self) -> &'static str {
        "scripted VAD"
    }
    fn process(&self, _: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        let mut cursors = lock(&self.cursors);
        let index = cursors.entry(stream.to_owned()).or_default();
        let event = self.events.get(*index).cloned().flatten();
        *index += 1;
        Ok(event)
    }
    fn reset(&self, stream: &str) {
        lock(&self.cursors).remove(stream);
    }
}

pub(super) fn event_record(event: &VadEvent) -> Value {
    let Some((name, _)) = KINDS.iter().find(|(_, kind)| *kind == event.r#type) else {
        unreachable!()
    };
    let mut row = json!({"type":name});
    if let Some(audio) = &event.audio_bytes {
        row["audio_bytes"] = json!(STANDARD.encode(audio));
    }
    for (key, val) in [
        ("duration_ms", event.duration_ms),
        ("confidence", event.confidence),
        ("level_db", event.level_db),
    ] {
        if let Some(v) = val {
            row[key] = json!(v);
        }
    }
    row
}

pub(super) fn observe(pipeline: &AudioPipeline, worker: bool) -> Arc<Mutex<Vec<Value>>> {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let trace = Arc::clone(&rows);
    let home = Handle::current().id();
    let record = move |session: &VoiceSession, mut row: Value| {
        row["session"] = json!(session.id);
        if worker {
            row["on_session_runtime"] = json!(Handle::try_current().is_ok_and(|h| h.id() == home));
        }
        lock(&trace).push(row);
    };
    let event = record.clone();
    pipeline.on_vad_event(move |s, e| event(s, json!({"kind":"vad","event":event_record(e)})));
    let frame = record.clone();
    pipeline.on_speech_frame(move |s, f| {
        frame(
            s,
            json!({"kind":"speech_frame","data":STANDARD.encode(&f.data)}),
        );
    });
    let end = record.clone();
    pipeline.on_speech_end(move |s, data| {
        end(s, json!({"kind":"speech_end","data":STANDARD.encode(data)}));
    });
    pipeline.on_processed_frame(move |s, f| {
        record(
            s,
            json!({"kind":"processed","data":STANDARD.encode(&f.data)}),
        );
    });
    rows
}
