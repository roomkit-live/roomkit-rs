//! Per-stream detector observations and the public callbacks that receive them.
use super::{AudioPipeline, STANDARD, VoiceSession, lock};
use base64::Engine;
use roomkit::voice::pipeline::{VadEvent, VadEventType};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;

pub(super) const KINDS: [(&str, VadEventType); 4] = [
    ("speech_start", VadEventType::SpeechStart),
    ("speech_end", VadEventType::SpeechEnd),
    ("audio_level", VadEventType::AudioLevel),
    ("silence", VadEventType::Silence),
];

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
    let speaker = record.clone();
    pipeline.on_speaker_change(move |s, r| {
        speaker(s, json!({"kind":"speaker_change","result":{
            "speaker_id":r.speaker_id,"confidence":r.confidence,"is_new_speaker":r.is_new_speaker
        }}));
    });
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
