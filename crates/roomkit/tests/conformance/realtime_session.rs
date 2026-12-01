//! One scripted provider and transport behind a registered realtime voice channel (§12.4).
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
        &["reconnects_on_reconfigure"],
        &format!("{path}.realtime"),
        found,
    );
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
        _ => return None,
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
        self.mock.inject_text(session, text, options)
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
    fn on_error(&self, callback: RealtimeErrorCallback) {
        self.mock.on_error(callback);
    }
}

pub(crate) struct Fixture {
    pub(crate) channel: RealtimeVoiceChannel,
    provider: Arc<Provider>,
    transport: Arc<MockRealtimeTransport>,
    first: Mutex<Option<Arc<VoiceSession>>>,
    reconnects: bool,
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
            connecting: Mutex::default(),
            gate: Mutex::default(),
            failure: Mutex::default(),
        });
        let transport = Arc::new(MockRealtimeTransport::new());
        let channel = RealtimeVoiceChannel::new(
            id,
            Arc::<Provider>::clone(&provider),
            Arc::<MockRealtimeTransport>::clone(&transport),
            RealtimeVoiceChannelOptions::default(),
        )
        .map_err(|error| error.to_string())?;
        Ok(Arc::new(Self {
            channel,
            provider,
            transport,
            first: Mutex::default(),
            reconnects: optional(config, "reconnects_on_reconfigure")?.unwrap_or(false),
        }))
    }
    fn session(&self) -> Option<Arc<VoiceSession>> {
        lock(&self.first)
            .clone()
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
                lock(&self.first).get_or_insert(session);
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
