//! One scripted provider and transport behind a registered realtime voice channel (§12.4).
pub(crate) mod hooks;
mod io;
use crate::calls::{Called, Unreadable, field, optional};
use crate::errors::{error_of, named};
use crate::run::{Run, lock};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use roomkit::RoomKitError;
use roomkit::model::ChannelId;
use roomkit::voice::{VoiceFuture, VoiceSession};
use roomkit_realtime::{
    ConnectOptions, MockCall, MockRealtimeProvider, MockRealtimeTransport, RealtimeErrorCallback,
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions, RealtimeVoiceProvider, StartSessionOptions,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, Weak};

pub(crate) fn validate(channel: &Value, path: &str, found: &mut Vec<String>) {
    let Some(config) = channel.get("realtime") else {
        return;
    };
    crate::shape::members(
        config,
        &["reconnects_on_reconfigure", "on_usage", "system_prompt"],
        &format!("{path}.realtime"),
        found,
    );
    if let Some(script) = config.get("on_usage") {
        crate::shape::members(
            script,
            &["gate", "fails"],
            &format!("{path}.realtime.on_usage"),
            found,
        );
    }
    if config
        .get("reconnects_on_reconfigure")
        .is_some_and(|value| !value.is_boolean())
    {
        found.push(format!(
            "{path}.realtime.reconnects_on_reconfigure: expected a boolean"
        ));
    }
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "realtime.start" => &[
            "channel_id",
            "room_id",
            "participant_id",
            "organization_id",
            "fail",
            "gate",
        ],
        "realtime.end" | "realtime.read" => &["channel_id"],
        "realtime.set_state" => &["channel_id", "state"],
        "realtime.error" => &["channel_id", "code", "message"],
        "realtime.reconfigure" => &["channel_id", "system_prompt", "gate"],
        _ => return io::arguments(call),
    })
}

#[derive(Debug, thiserror::Error)]
#[error("scripted connection failure: {0}")]
struct ConnectFailure(String);

struct Provider {
    mock: MockRealtimeProvider,
    run: Weak<Run>,
    // Observed on entry, before the gate or a scripted connection failure.
    connecting: Mutex<Option<Arc<VoiceSession>>>,
    connects: Mutex<Vec<Value>>,
    injections: Mutex<Vec<Value>>,
    gate: Mutex<Option<String>>,
    failure: Mutex<Option<String>>,
}

impl RealtimeVoiceProvider for Provider {
    fn name(&self) -> &str {
        self.mock.name()
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            *lock(&self.connecting) = Some(Arc::clone(&session));
            lock(&self.connects).push(json!({ "session_id": session.id, "room_id": session.room_id, "server_vad": options.server_vad, "system_prompt": options.system_prompt, "voice": options.voice }));
            let gate = lock(&self.gate).take();
            if let (Some(gate), Some(run)) = (gate, self.run.upgrade()) {
                run.gates.hold(&gate).await;
            }
            if let Some(fail) = lock(&self.failure).take() {
                return Err(ConnectFailure(fail).into());
            }
            self.mock.connect(session, options).await
        })
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        self.mock.send_audio(session, audio)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a roomkit_realtime::InjectTextOptions,
    ) -> VoiceFuture<'a, Option<roomkit_realtime::VoiceInjectionResult>> {
        Box::pin(async move {
            lock(&self.injections).push(json!({"session_id":session.id, "text":text, "role":options.role, "silent":options.silent}));
            self.mock.inject_text(session, text, options).await
        })
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        self.mock.submit_tool_result(session, call_id, result)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(session)
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.disconnect(session)
    }
    fn on_audio(&self, cb: roomkit_realtime::RealtimeAudioCallback) {
        self.mock.on_audio(cb);
    }
    fn on_transcription(&self, cb: roomkit_realtime::RealtimeTranscriptionCallback) {
        self.mock.on_transcription(cb);
    }
    fn on_speech_start(&self, cb: roomkit_realtime::RealtimeSpeechStartCallback) {
        self.mock.on_speech_start(cb);
    }
    fn on_speech_end(&self, cb: roomkit_realtime::RealtimeSpeechEndCallback) {
        self.mock.on_speech_end(cb);
    }
    fn on_response_start(&self, cb: roomkit_realtime::RealtimeResponseStartCallback) {
        self.mock.on_response_start(cb);
    }
    fn on_response_end(&self, cb: roomkit_realtime::RealtimeResponseEndCallback) {
        self.mock.on_response_end(cb);
    }
    fn on_usage(&self, cb: roomkit_realtime::RealtimeUsageCallback) {
        self.mock.on_usage(cb);
    }
    fn on_error(&self, callback: RealtimeErrorCallback) {
        self.mock.on_error(callback);
    }
}

pub(crate) struct Fixture {
    pub(crate) channel: RealtimeVoiceChannel,
    provider: Arc<Provider>,
    transport: Arc<MockRealtimeTransport>,
    started: Mutex<Vec<Arc<VoiceSession>>>,
    reconnects: bool,
    reports: Arc<Mutex<Vec<Value>>>,
}

impl Fixture {
    pub(crate) fn new(
        id: ChannelId,
        config: &Value,
        run: &Arc<Run>,
    ) -> Result<Arc<Self>, Unreadable> {
        let provider = Arc::new(Provider {
            mock: MockRealtimeProvider::default(),
            run: Arc::downgrade(run),
            connects: Mutex::default(),
            injections: Mutex::default(),
            connecting: Mutex::default(),
            gate: Mutex::default(),
            failure: Mutex::default(),
        });
        let reports = io::observe_usage(&provider.mock, run, config)?;
        let transport = Arc::new(MockRealtimeTransport::new());
        let channel = RealtimeVoiceChannel::new(
            id,
            Arc::<Provider>::clone(&provider),
            Arc::<MockRealtimeTransport>::clone(&transport),
            RealtimeVoiceChannelOptions {
                system_prompt: optional(config, "system_prompt")?,
                ..Default::default()
            },
        )
        .map_err(|error| error.to_string())?;
        Ok(Arc::new(Self {
            channel,
            provider,
            transport,
            started: Mutex::default(),
            reports,
            reconnects: optional(config, "reconnects_on_reconfigure")?.unwrap_or(false),
        }))
    }
    fn session(&self) -> Option<Arc<VoiceSession>> {
        lock(&self.started)
            .first()
            .cloned()
            .or_else(|| lock(&self.provider.connecting).clone())
    }
    fn read(&self) -> Value {
        let disconnections = |calls: Vec<MockCall>| {
            calls
                .into_iter()
                .filter(|call| call.method == "disconnect")
                .map(|call| json!({"call": call.method}))
                .collect::<Vec<_>>()
        };
        json!({
            "injections": *lock(&self.provider.injections),
            "usage_reports": *lock(&self.reports),
            "last_usage": self.session().map(|s| s.last_usage()).filter(|map| !map.is_empty()),
            "transport_audio": self.transport.sent_audio().into_iter().map(|(_,audio)| BASE64_STANDARD.encode(audio)).collect::<Vec<_>>(),
            "state": self.session().map(|session| session.state()),
            "connects": *lock(&self.provider.connects),
            "provider_audio": self.provider.mock.sent_audio().into_iter().map(|(_, audio)| BASE64_STANDARD.encode(&audio)).collect::<Vec<_>>(),
            "provider_calls": disconnections(self.provider.mock.calls()),
            "transport_calls": disconnections(self.transport.calls()),
        })
    }
    async fn start(&self, spec: &Value) -> Result<Called, Unreadable> {
        *lock(&self.provider.gate) = optional(spec, "gate")?;
        *lock(&self.provider.failure) = optional(spec, "fail")?;
        let options = StartSessionOptions {
            organization_id: optional(spec, "organization_id")?,
            ..Default::default()
        };
        match self
            .channel
            .start_session(
                field(spec, "room_id")?,
                field(spec, "participant_id")?,
                Arc::new(()),
                options,
            )
            .await
        {
            Ok(session) => {
                lock(&self.started).push(session);
                Ok(Ok(Value::Null))
            }
            Err(error) if error.is::<ConnectFailure>() => Ok(Err(named("provider_failed"))),
            Err(error) => error
                .downcast_ref::<RoomKitError>()
                .and_then(error_of)
                .map(Err)
                .ok_or_else(|| format!("unexpected start error: {error}")),
        }
    }
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: String = field(spec, "channel_id")?;
    let fixture = lock(&run.voice_channels)
        .get(&id)
        .cloned()
        .ok_or_else(|| format!("no scripted realtime channel {id}"))?;
    match name {
        "realtime.start" => return fixture.start(spec).await,
        "realtime.read" => return Ok(Ok(fixture.read())),
        _ => {}
    }
    if io::arguments(name).is_some() {
        return io::call(&fixture, name, spec).await;
    }
    let session = fixture
        .session()
        .ok_or_else(|| format!("{id} has no session"))?;
    match name {
        "realtime.end" => fixture.channel.end_session(&session).await,
        "realtime.set_state" => {
            if session.set_state(field(spec, "state")?).is_err() {
                return Ok(Err(named("session_ended")));
            }
        }
        "realtime.error" => fixture.provider.mock.simulate_error(
            &session,
            &field::<String>(spec, "code")?,
            &field::<String>(spec, "message")?,
        ),
        "realtime.reconfigure" if fixture.reconnects => {
            *lock(&fixture.provider.gate) = optional(spec, "gate")?;
            let config = roomkit_realtime::ReconfigureSessionOptions {
                system_prompt: optional(spec, "system_prompt")?,
                ..Default::default()
            };
            fixture
                .channel
                .reconfigure_session(&session, &config)
                .await
                .map_err(|error| error.to_string())?;
        }
        _ => return Err(format!("unsupported scripted realtime operation: {name}")),
    }
    Ok(Ok(Value::Null))
}
