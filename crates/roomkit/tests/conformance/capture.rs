//! Drive public capture sources and subscribers through the shared §12.12 scenarios.
use crate::{
    calls::{Called, Unreadable, field, optional},
    errors::named,
    run::{Run, lock},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use roomkit::voice::{
    AudioCaptureSource, CaptureMark, CaptureOptions, CaptureSubscription, MockCaptureSource,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub(crate) const OPTIONS: &[&str] = &[
    "id",
    "sample_rate",
    "channels",
    "block_duration_ms",
    "backlog_seconds",
    "max_backlog_bytes",
];
pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "capture.mark" => &["source_id", "mark"],
        "capture.feed" => &["source_id", "frames"],
        "capture.subscribe" => &[
            "source_id",
            "subscriber",
            "since",
            "raises",
            "captures_during_replay",
        ],
        "capture.unsubscribe" => &["subscriber"],
        "capture.read" | "capture.start" | "capture.stop" => &["source_id"],
        _ => return None,
    })
}
#[derive(Default)]
pub(crate) struct Sources {
    devices: Mutex<HashMap<String, Arc<MockCaptureSource>>>,
    marks: Mutex<HashMap<String, CaptureMark>>,
    subscribers: Mutex<HashMap<String, Observer>>,
}
struct Observer {
    source: String,
    records: Arc<Mutex<Records>>,
    subscription: CaptureSubscription,
}
#[derive(Default)]
struct Records {
    frames: Vec<Value>,
    raised: usize,
}
impl Sources {
    pub(crate) fn setup(&self, specs: &Value) -> Result<(), String> {
        for spec in specs.as_array().into_iter().flatten() {
            let defaults = CaptureOptions::default();
            let source = MockCaptureSource::new(CaptureOptions {
                sample_rate: optional(spec, "sample_rate")?.unwrap_or(defaults.sample_rate),
                channels: optional(spec, "channels")?.unwrap_or(defaults.channels),
                block_duration_ms: optional(spec, "block_duration_ms")?
                    .unwrap_or(defaults.block_duration_ms),
                backlog_seconds: optional(spec, "backlog_seconds")?
                    .unwrap_or(defaults.backlog_seconds),
                max_backlog_bytes: optional(spec, "max_backlog_bytes")?,
                ..defaults
            })
            .map_err(|e| e.to_string())?;
            source.start().map_err(|e| e.to_string())?;
            lock(&self.devices).insert(field(spec, "id")?, Arc::new(source));
        }
        Ok(())
    }
    pub(crate) fn source(&self, id: &str) -> Result<Arc<MockCaptureSource>, String> {
        lock(&self.devices)
            .get(id)
            .cloned()
            .ok_or_else(|| format!("no capture source {id}"))
    }
    pub(crate) fn mark(&self, name: &str) -> Result<CaptureMark, String> {
        lock(&self.marks)
            .get(name)
            .copied()
            .ok_or_else(|| format!("no capture mark {name}"))
    }
    fn subscribe(
        &self,
        id: String,
        source: &Arc<MockCaptureSource>,
        spec: &Value,
    ) -> Result<Called, Unreadable> {
        let name: String = field(spec, "subscriber")?;
        let mut observers = lock(&self.subscribers);
        if observers.contains_key(&name) {
            return Err(format!("a subscriber named {name} already subscribed"));
        }
        let since = optional::<String>(spec, "since")?
            .map(|id| self.mark(&id))
            .transpose()?;
        let raises = optional(spec, "raises")?.unwrap_or(false);
        let replay_frames = Arc::new(Mutex::new(frames(spec, "captures_during_replay")?));
        let during = Arc::clone(&replay_frames);
        let records = Arc::new(Mutex::new(Records::default()));
        let log = Arc::clone(&records);
        let mic = Arc::downgrade(source);
        let callback = Arc::new(move |frame: &roomkit::voice::AudioFrame| {
            lock(&log).frames.push(json!({"data":BASE64_STANDARD.encode(&frame.data),
                "sample_rate":frame.sample_rate,"channels":frame.channels,"sample_width":frame.sample_width}));
            let pending = std::mem::take(&mut *lock(&during));
            if since.is_some() && !pending.is_empty() {
                let mic = mic.upgrade().unwrap();
                std::thread::spawn(move || {
                    for bytes in pending {
                        mic.feed(bytes).unwrap();
                    }
                })
                .join()
                .unwrap();
            }
            if raises {
                lock(&log).raised += 1;
                #[expect(
                    clippy::panic,
                    reason = "exercise subscriber panic isolation in the capture contract"
                )]
                {
                    panic!("the scripted subscriber raises");
                }
            }
        });
        let Ok(subscription) = source.subscribe(
            callback,
            roomkit::voice::CaptureSubscribeOptions {
                since,
                name: Some(name.clone()),
            },
        ) else {
            return Ok(Err(named("invalid_argument")));
        };
        lock(&replay_frames).clear();
        observers.insert(
            name,
            Observer {
                source: id,
                records,
                subscription,
            },
        );
        Ok(Ok(Value::Null))
    }
    fn read(&self, id: &str, source: &MockCaptureSource) -> Value {
        let mut results = serde_json::Map::new();
        for (name, observer) in lock(&self.subscribers)
            .iter()
            .filter(|(_, o)| o.source == id)
        {
            let sub = &observer.subscription;
            let records = lock(&observer.records);
            results.insert(name.clone(),json!({"frames":records.frames,"raised":records.raised,
                "active":sub.active(),"truncated":sub.truncated,"replayed_bytes":sub.replayed_bytes}));
        }
        json!({"started": source.started(), "start_count": source.start_count(), "subscribers":results})
    }
}
fn frames(spec: &Value, key: &str) -> Result<Vec<Bytes>, String> {
    optional::<Vec<String>>(spec, key)?
        .unwrap_or_default()
        .iter()
        .map(|v| {
            BASE64_STANDARD
                .decode(v)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        })
        .collect()
}
pub(crate) async fn call(run: &Run, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let sources = &run.capture;
    if name == "capture.unsubscribe" {
        let name: String = field(spec, "subscriber")?;
        lock(&sources.subscribers)
            .get(&name)
            .ok_or_else(|| format!("no subscriber {name}"))?
            .subscription
            .unsubscribe();
        return Ok(Ok(Value::Null));
    }
    let id: String = field(spec, "source_id")?;
    let source = sources.source(&id)?;
    match name {
        "capture.mark" => {
            lock(&sources.marks).insert(field(spec, "mark")?, source.mark());
        }
        "capture.read" => return Ok(Ok(sources.read(&id, &source))),
        "capture.subscribe" => return sources.subscribe(id, &source, spec),
        "capture.start" => source.start().map_err(|e| e.to_string())?,
        "capture.stop" => source.stop(),
        "capture.feed" => {
            let transports: Vec<_> = lock(&run.voice_channels)
                .values()
                .map(|f| Arc::clone(&f.transport))
                .filter(|t| t.captures(&source))
                .collect();
            for bytes in frames(spec, "frames")? {
                source.feed(bytes).map_err(|e| e.to_string())?;
                for transport in &transports {
                    transport.deliver().await.map_err(|e| e.to_string())?;
                }
            }
        }
        _ => return Err(format!("unknown capture call {name}")),
    }
    Ok(Ok(Value::Null))
}
