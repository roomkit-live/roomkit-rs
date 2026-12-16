//! Scenario operations use the channel and the emitter installed on its transport.
use crate::{
    calls::{Called, Unreadable, field, optional},
    run::{Run, lock},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::{
    OnTraceOptions,
    model::{ChannelId, Metadata, ProtocolTrace},
};
use serde_json::{Value, json};
use std::sync::Arc;

pub(crate) type Emitter = Arc<dyn Fn(Metadata) + Send + Sync>;

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "channel.on_trace" => &["channel_id", "callback", "async", "gate", "protocols"],
        "channel.trace_enabled" => &["channel_id"],
        "emit_protocol_trace" => &["trace"],
        "voice.trace" => &["channel_id", "participant_id", "trace"],
        "realtime.trace" => &["channel_id", "session_id", "trace"],
        _ => return None,
    })
}

pub(crate) fn record(mut value: Value) -> Value {
    if value["raw"].is_array()
        && let Ok(raw) = serde_json::from_value::<Vec<u8>>(value["raw"].clone())
    {
        value["raw"] = json!({"base64":STANDARD.encode(raw)});
    }
    value
}

fn decoded(spec: &Value) -> Result<Value, String> {
    let mut value = spec["trace"].clone();
    if let Some(data) = value["raw"]["base64"].as_str() {
        value["raw"] = json!(STANDARD.decode(data).map_err(|e| e.to_string())?);
    }
    Ok(value)
}

pub(crate) fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: ChannelId = field(
        if name == "emit_protocol_trace" {
            &spec["trace"]
        } else {
            spec
        },
        "channel_id",
    )?;
    let channel = run
        .kit()
        .get_channel(&id)
        .ok_or_else(|| format!("no channel {id}"))?;
    match name {
        "channel.trace_enabled" => return Ok(Ok(json!(channel.trace_enabled()))),
        "channel.on_trace" => observer(run, spec, channel.as_ref())?,
        "emit_protocol_trace" => {
            channel.emit_trace(serde_json::from_value(decoded(spec)?).map_err(|e| e.to_string())?);
        }
        _ => {
            let (emit, session) = transport(run, &id, name, spec)?;
            let mut trace = decoded(spec)?;
            trace["session_id"] = json!(session);
            emit(serde_json::from_value(trace).map_err(|e| e.to_string())?);
        }
    }
    Ok(Ok(Value::Null))
}

fn transport(
    run: &Run,
    id: &ChannelId,
    name: &str,
    spec: &Value,
) -> Result<(Emitter, String), Unreadable> {
    if name == "voice.trace" {
        let participant: String = field(spec, "participant_id")?;
        return lock(&run.recording_channels)
            .get(id.as_str())
            .and_then(|f| crate::voice_recording::trace_emitter(f, &participant))
            .ok_or_else(|| "voice trace emitter missing".to_owned());
    }
    let emit = lock(&run.voice_channels)
        .get(&(optional(spec, "kit")?, id.to_string()))
        .and_then(|f| lock(&f.transport.trace).clone())
        .ok_or("realtime trace emitter missing")?;
    Ok((emit, run.realtime_session_id(field(spec, "session_id")?)))
}

fn observer(
    run: &Arc<Run>,
    spec: &Value,
    channel: &dyn roomkit::RegisteredChannel,
) -> Result<(), Unreadable> {
    let name: String = field(spec, "callback")?;
    let gate: Option<String> = optional(spec, "gate")?;
    let scheduled = optional(spec, "async")?.unwrap_or(false);
    if !scheduled && gate.is_some() {
        return Err("a gate needs an async callback".into());
    }
    if lock(&run.observed)
        .trace_callbacks
        .insert(name.clone(), Vec::new())
        .is_some()
    {
        return Err("duplicate trace callback".into());
    }
    let weak = Arc::downgrade(run);
    channel.on_trace(
        Arc::new(move |trace: ProtocolTrace| {
            let run = weak.upgrade()?;
            let name = name.clone();
            let push = move || {
                lock(&run.observed)
                    .trace_callbacks
                    .entry(name)
                    .or_default()
                    .push(record(json!(trace)));
            };
            if scheduled {
                let gate = gate.clone();
                let run = weak.upgrade()?;
                Some(Box::pin(async move {
                    if let Some(gate) = gate {
                        run.gates.hold(&gate).await;
                    }
                    push();
                }))
            } else {
                push();
                None
            }
        }),
        OnTraceOptions {
            protocols: optional::<Option<Vec<String>>>(spec, "protocols")?.flatten(),
        },
    );
    Ok(())
}
