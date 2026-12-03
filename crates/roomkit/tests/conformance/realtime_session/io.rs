//! Scripted input and observations through the public mock peers.
use super::{Fixture, Run, lock};
use crate::calls::{Called, Unreadable, field, optional};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use roomkit_realtime::{
    MockRealtimeProvider, RealtimeVoiceProvider, SimulateTranscriptionOptions, WaitIdleOptions,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub(super) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "realtime.audio" => &["channel_id", "room_id", "source", "frames"],
        "realtime.image" => &["channel_id", "image", "mime_type", "prompt", "silent"],
        "realtime.inject" => &["channel_id", "text", "role"],
        "realtime.speech" | "realtime.response" => &["channel_id", "edge"],
        "realtime.transcribe" => &["channel_id", "text", "role", "is_final"],
        "realtime.usage" => &["channel_id", "input_tokens", "output_tokens", "details"],
        "realtime.wait_idle" => &["channel_id", "room_id", "timeout_ms"],
        _ => return None,
    })
}

pub(super) fn observe_usage(
    provider: &MockRealtimeProvider,
    run: &Arc<Run>,
    config: &Value,
) -> Result<Arc<Mutex<Vec<Value>>>, Unreadable> {
    let reports = Arc::new(Mutex::new(Vec::new()));
    if let Some(spec) = config.get("on_usage") {
        let gate: Option<String> = optional(spec, "gate")?;
        let fails: Option<String> = optional(spec, "fails")?;
        let run = Arc::downgrade(run);
        let records = Arc::clone(&reports);
        provider.on_usage(Arc::new(move |session,usage| {
            let (run,records,gate,fails) = (run.upgrade(),Arc::clone(&records),gate.clone(),fails.clone());
            Box::pin(async move {
                lock(&records).push(json!({"session":{"room_id":session.room_id,"participant_id":session.participant_id},"usage":usage}));
                if let (Some(run),Some(gate)) = (run,gate) { run.gates.hold(&gate).await; }
                if let Some(message) = fails { return Err(message.into()); }
                Ok(())
            })
        }));
    }
    Ok(reports)
}

pub(super) async fn call(f: &Fixture, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    if name == "realtime.wait_idle" {
        let options = WaitIdleOptions {
            timeout: Duration::from_millis(field(spec, "timeout_ms")?),
            ..Default::default()
        };
        return Ok(Ok(json!(
            f.channel
                .wait_idle(&field(spec, "room_id")?, &options)
                .await
                .is_ok()
        )));
    }
    let session = match optional(spec, "room_id")? {
        Some(room) => f.channel.get_room_sessions(&room).into_iter().next(),
        None => f.session(),
    }
    .ok_or_else(|| "no session for scripted realtime operation".to_owned())?;
    let provider = &f.provider.mock;
    match name {
        "realtime.image" => return image(f, &session, spec).await,
        "realtime.inject" => {
            let options = roomkit_realtime::SessionInjectTextOptions {
                role: field(spec, "role")?,
                ..Default::default()
            };
            f.channel
                .inject_text(&session, &field::<String>(spec, "text")?, &options)
                .await
                .map_err(|err| err.to_string())?;
        }
        "realtime.audio" => {
            let source: String = field(spec, "source")?;
            for frame in field::<Vec<String>>(spec, "frames")? {
                let data = Bytes::from(
                    BASE64_STANDARD
                        .decode(frame)
                        .map_err(|err| err.to_string())?,
                );
                match source.as_str() {
                    "provider" => provider.simulate_audio(&session, data).await,
                    "transport" => f.transport.mock.simulate_client_audio(&session, data).await,
                    _ => return Err(format!("unsupported audio source: {source}")),
                }
                .map_err(|e| e.to_string())?;
            }
        }
        "realtime.usage" => {
            provider
                .simulate_usage(
                    &session,
                    field(spec, "input_tokens")?,
                    field(spec, "output_tokens")?,
                    roomkit_realtime::SimulateUsageOptions {
                        details: optional(spec, "details")?,
                    },
                )
                .await;
        }
        "realtime.transcribe" => {
            let options = SimulateTranscriptionOptions {
                role: field(spec, "role")?,
                is_final: optional(spec, "is_final")?.unwrap_or(true),
            };
            provider
                .simulate_transcription(&session, &field::<String>(spec, "text")?, options)
                .await
                .map_err(|e| e.to_string())?;
        }
        _ => {
            match (name, spec["edge"].as_str()) {
                ("realtime.speech", Some("start")) => {
                    provider.simulate_speech_start(&session).await
                }
                ("realtime.speech", Some("end")) => provider.simulate_speech_end(&session).await,
                ("realtime.response", Some("start")) => {
                    provider.simulate_response_start(&session).await
                }
                ("realtime.response", Some("end")) => {
                    provider.simulate_response_end(&session).await
                }
                _ => return Err(format!("unsupported realtime boundary: {spec}")),
            }
            .map_err(|e| e.to_string())?;
        }
    }
    Ok(Ok(Value::Null))
}

impl Fixture {
    pub(crate) async fn drain_playback(&self) {
        let sessions = lock(&self.started).clone();
        for session in sessions {
            self.channel.drain_media(&session).await;
        }
    }
}

async fn image(
    f: &Fixture,
    session: &roomkit::voice::VoiceSession,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let data = BASE64_STANDARD
        .decode(field::<String>(spec, "image")?)
        .map_err(|e| e.to_string())?;
    let mut options = roomkit_realtime::InjectImageOptions::default();
    if let Some(mime) = optional(spec, "mime_type")? {
        options.mime_type = mime;
    }
    if let Some(prompt) = optional(spec, "prompt")? {
        options.prompt = prompt;
    }
    if let Some(silent) = optional(spec, "silent")? {
        options.silent = silent;
    }
    lock(&f.provider.image).take();
    f.channel
        .inject_image(session, Bytes::from(data), &options)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Ok(lock(&f.provider.image).take().unwrap_or(Value::Null)))
}
