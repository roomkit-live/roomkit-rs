//! One scripted provider and transport behind a registered realtime voice channel (§12.4).
mod agent;
#[cfg(test)]
mod delegation_tests;
pub(crate) mod hooks;
mod io;
pub(crate) mod meeting;
#[cfg(test)]
mod pipeline_tests;
mod provider;
mod reasoning;
#[cfg(test)]
mod reasoning_tests;
#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod reservation_tests;
mod tools;
pub(crate) mod transport;
use crate::calls::{Called, Unreadable, field, optional};
use crate::errors::{error_of, named};
use crate::run::{Run, lock};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use provider::{ConnectFailure, Provider};
use roomkit::RoomKitError;
use roomkit::model::ChannelId;
use roomkit::voice::{VoiceFuture, VoiceSession};
use roomkit_realtime::{
    ConnectOptions, MockRealtimeProvider, RealtimeErrorCallback, RealtimeVoiceChannel,
    RealtimeVoiceChannelOptions, RealtimeVoiceProvider, StartSessionOptions,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, Weak};
use transport::RecordingTransport;

fn validate_pipeline(config: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(stages) = config.get("pipeline") {
        crate::shape::members(
            stages,
            &[
                "vad",
                "aec",
                "denoiser",
                "agc",
                "speakers",
                "recorder",
                "inbound_dsp_threads",
                "contract",
                "postprocessors",
            ],
            &format!("{path}.realtime.pipeline"),
            found,
        );
    }
}

pub(crate) fn validate(channel: &Value, path: &str, found: &mut Vec<String>) {
    let Some(config) = channel.get("realtime") else {
        return;
    };
    crate::shape::members(
        config,
        &[
            "accepts_images",
            "reconnects_on_reconfigure",
            "on_usage",
            "system_prompt",
            "human_input",
            "server_instructions",
            "voice",
            "tools",
            "tool_handler",
            "tool_policy",
            "tool_search",
            "tool_search_pinned",
            "tool_search_threshold",
            "supports_mid_session_reconfigure",
            "supports_context_preservation",
            "tool_result_images",
            "skills",
            "script_executor",
            "recording",
            "skill_delivery_mode",
            "native_tools",
            "mcp_servers",
            "supports_tools",
            "mute_on_tool_call",
            "session_ending",
            "full_duplex",
            "pipeline",
            "capture_source",
            "inject_result",
            "inject_script",
            "reasoning",
            "reasoning_error",
            "reasoning_timeout_ms",
            "tool_result_max_length",
            "tool_recovery",
            "tool_timeout_ms",
            "tool_timeouts_ms",
            "tool_concurrency",
            "tool_invalidation",
            "submit_gate",
            "submit_error",
        ],
        &format!("{path}.realtime"),
        found,
    );
    if let Some(ending) = config.get("session_ending") {
        crate::shape::members(
            ending,
            &[
                "silence_seconds",
                "unanswered_seconds",
                "max_duration_seconds",
            ],
            &format!("{path}.realtime.session_ending"),
            found,
        );
    }
    validate_pipeline(config, path, found);
    if let Some(policy) = config.get("tool_policy") {
        crate::shape::tool_policy(policy, &format!("{path}.realtime.tool_policy"), found);
    }
    crate::shape::mcp_servers(&config["mcp_servers"], &format!("{path}.realtime"), found);
    tools::validate(config, path, found);
    provider::validate_injections(config, &format!("{path}.realtime"), found);
    if config
        .get("full_duplex")
        .is_some_and(|value| !value.is_boolean())
    {
        found.push(format!("{path}.realtime.full_duplex: expected a boolean"));
    }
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

/// A duration written in seconds; `None` when absent or null.
fn seconds(spec: &Value, name: &str) -> Result<Option<std::time::Duration>, Unreadable> {
    optional::<f64>(spec, name)?
        .map(std::time::Duration::try_from_secs_f64)
        .transpose()
        .map_err(|error| format!("{name}: {error}"))
}

fn session_ending(spec: &Value) -> Result<roomkit::voice::SessionEnding, Unreadable> {
    Ok(roomkit::voice::SessionEnding {
        silence_seconds: seconds(spec, "silence_seconds")?,
        unanswered_seconds: seconds(spec, "unanswered_seconds")?,
        max_duration_seconds: seconds(spec, "max_duration_seconds")?,
    })
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "realtime.vision" => &["channel_id", "room_id", "context_prefix"],
        "realtime.start" => &[
            "channel_id",
            "room_id",
            "participant_id",
            "session_id",
            "organization_id",
            "capture_since",
            "tools",
            "system_prompt",
            "voice",
            "fail",
            "gate",
        ],
        "realtime.read" => &["channel_id", "calls", "stages"],
        "realtime.end" => &["channel_id", "session_id"],
        "realtime.hang_up" => &["channel_id", "within"],
        "realtime.cancel" => &["channel_id", "call_ids"],
        "realtime.delegate" => &["channel_id", "delegation_id", "target"],
        "realtime.set_state" => &["channel_id", "state"],
        "realtime.error" => &["channel_id", "code", "message", "reconnect"],
        "realtime.reconfigure" => &[
            "channel_id",
            "room_id",
            "system_prompt",
            "voice",
            "tools",
            "gate",
        ],
        "realtime.configure" => &["channel_id", "system_prompt", "voice", "tools"],
        "realtime.tool_call" => &[
            "channel_id",
            "session_id",
            "call_id",
            "name",
            "arguments",
            "arguments_text",
        ],
        _ => return io::arguments(call),
    })
}

pub(crate) type Channels = std::collections::HashMap<(Option<String>, String), Arc<Fixture>>;

/// A live goodbye has a timer between polls. Once it ends, its teardown
/// may wait at a scripted gate and no longer owes the clock a timer.
pub(crate) fn pending_goodbyes(run: &Run) -> usize {
    lock(&run.voice_channels)
        .values()
        .map(|fixture| {
            lock(&fixture.goodbyes)
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|s| s.state() != roomkit::voice::VoiceSessionState::Ended)
                .count()
        })
        .sum()
}

pub(crate) struct Fixture {
    stages: crate::voice_recording::RealtimeStages,
    pub(crate) channel: RealtimeVoiceChannel,
    provider: Arc<Provider>,
    pub(crate) transport: Arc<RecordingTransport>,
    started: Mutex<Vec<Arc<VoiceSession>>>,
    goodbyes: Mutex<Vec<Weak<VoiceSession>>>,
    tools: tools::Scripts,
    reasoning: Arc<reasoning::Script>,
    reports: Arc<Mutex<Vec<Value>>>,
}

/// The scripted provider's traits the `realtime` spec names (README,
/// `full_duplex`, `tool_result_images`).
fn mock_options(config: &Value) -> roomkit_realtime::MockRealtimeProviderOptions {
    let flag = |key: &str| config.get(key).and_then(Value::as_bool).unwrap_or(false);
    roomkit_realtime::MockRealtimeProviderOptions {
        full_duplex: flag("full_duplex"),
        tool_result_images: flag("tool_result_images"),
        ..roomkit_realtime::MockRealtimeProviderOptions::default()
    }
}

fn recording(config: &Value) -> Result<Option<roomkit::recorder::ChannelRecordingConfig>, String> {
    Ok(
        optional(config, "recording")?.map(|audio| roomkit::recorder::ChannelRecordingConfig {
            audio,
            ..Default::default()
        }),
    )
}

fn scripted_provider(config: &Value, run: &Arc<Run>) -> Arc<Provider> {
    Arc::new(Provider {
        mock: MockRealtimeProvider::new(mock_options(config)),
        config: config.clone(),
        declared: Mutex::default(),
        answers: Mutex::default(),
        nameless: Mutex::default(),
        reconfigures: Mutex::default(),
        run: Arc::downgrade(run),
        connects: Mutex::default(),
        outstanding: Mutex::default(),
        image: Mutex::default(),
        injections: Mutex::default(),
        inject_calls: Mutex::default(),
        connecting: Mutex::default(),
        gate: Mutex::default(),
        failure: Mutex::default(),
    })
}

impl Fixture {
    pub(crate) fn new(
        id: ChannelId,
        config: &Value,
        run: &Arc<Run>,
        process: Option<&str>,
        skills: Option<roomkit_ai::SkillRegistry>,
        audio_video: bool,
    ) -> Result<Arc<Self>, crate::agents::Unbuilt> {
        let provider = scripted_provider(config, run);
        let tools = tools::Scripts::new(config, run)?;
        let (declarations, handler) =
            tools.with_servers(config, process, &run.mcp.of(id.as_str()))?;
        let reports = io::observe_usage(&provider.mock, run, config)?;
        let source = optional::<String>(config, "capture_source")?
            .map(|id| run.capture.source(&id))
            .transpose()?;
        let transport = Arc::new(RecordingTransport::new(source));
        let skills = if let Some(given) = skills {
            Some(given)
        } else if let Some(local) = config.get("skills") {
            Some(run.skills.registry(local, &Value::Null)?)
        } else {
            None
        };
        let executor = run.skills.executor_for(config, id.as_str())?;
        let mode = match config.get("skill_delivery_mode").and_then(Value::as_str) {
            Some("inline_full") => Some(roomkit_realtime::SkillDeliveryMode::InlineFull),
            Some("on_demand") => Some(roomkit_realtime::SkillDeliveryMode::OnDemand),
            Some(other) => return Err(format!("unknown skill delivery mode {other}").into()),
            None => None,
        };
        let reasoning = Arc::new(reasoning::Script::new(config, run)?);
        let backend = if let Some(spec) = config["reasoning"].get("agent") {
            Some(agent::backend(spec, run, process.is_some())?)
        } else {
            reasoning
                .configured()
                .then(|| -> Arc<dyn roomkit_realtime::ReasoningBackend> {
                    Arc::<reasoning::Script>::clone(&reasoning)
                })
        };
        let stages = crate::voice_recording::RealtimeStages::default();
        let pipeline = config
            .get("pipeline")
            .map(|spec| stages.build(run, spec))
            .transpose()
            .map_err(|e| e.to_string())?;
        let options = RealtimeVoiceChannelOptions {
            recording: recording(config)?,
            pipeline,
            server_instructions: crate::agents::server_instructions(config)?,
            human_input_handler: config
                .get("human_input")
                .map(crate::agents::human_input)
                .transpose()?,
            reasoning_backend: backend,
            reasoning_timeout_s: std::time::Duration::from_millis(
                optional(config, "reasoning_timeout_ms")?.unwrap_or(120_000),
            ),
            tool_result_max_length: optional(config, "tool_result_max_length")?.unwrap_or(16384),
            voice: optional(config, "voice")?,
            tools: Some(declarations),
            tool_policy: optional(config, "tool_policy")?,
            skills: skills.map(Arc::new),
            script_executor: executor,
            skill_delivery_mode: mode,
            tool_search: optional(config, "tool_search")?,
            tool_search_threshold: optional(config, "tool_search_threshold")?.unwrap_or(20),
            tool_search_pinned: optional(config, "tool_search_pinned")?.unwrap_or_default(),
            tool_recovery: optional(config, "tool_recovery")?.unwrap_or(true),
            mute_on_tool_call: optional(config, "mute_on_tool_call")?.unwrap_or(false),
            session_ending: config
                .get("session_ending")
                .map(session_ending)
                .transpose()?,
            tool_handler: handler,
            system_prompt: optional(config, "system_prompt")?,
            ..tools::execution_options(config)?
        };
        let backend = Arc::<RecordingTransport>::clone(&transport);
        let engine = Arc::<Provider>::clone(&provider);
        let channel = if audio_video {
            roomkit_realtime::RealtimeAudioVideoChannel::new(
                id,
                engine,
                backend,
                roomkit_realtime::RealtimeAudioVideoChannelOptions {
                    kwargs: options,
                    ..Default::default()
                },
            )
            .map(|av| (*av).clone())
        } else {
            RealtimeVoiceChannel::new(id, engine, backend, options)
        }
        .map_err(|error| crate::agents::Unbuilt::Refused(error.to_string()))?;
        Ok(Arc::new(Self {
            channel,
            stages,
            provider,
            transport,
            started: Mutex::default(),
            goodbyes: Mutex::default(),
            reports,
            reasoning,
            tools,
        }))
    }
    fn follow_goodbye(&self, session: &Arc<VoiceSession>) {
        let mut goodbyes = lock(&self.goodbyes);
        let next = Arc::downgrade(session);
        if !goodbyes.iter().any(|s| s.ptr_eq(&next)) {
            goodbyes.push(next);
        }
    }

    fn session(&self) -> Option<Arc<VoiceSession>> {
        lock(&self.started)
            .first()
            .cloned()
            .or_else(|| lock(&self.provider.connecting).clone())
    }
    fn read(&self, stages: &[Value]) -> Value {
        let calls = self.provider.mock.calls();
        let delegation_outputs: Vec<_> = self
            .provider
            .mock
            .delegation_outputs()
            .into_iter()
            .map(|(_, id, text, spoken)| json!({"delegation_id":id,"text":text,"spoken":spoken}))
            .collect();
        json!({
            "stages": stages,
            "backend_requests": self.reasoning.requests(),
            "backend_calls": self.reasoning.calls(),
            "delegation_outputs": delegation_outputs,
            "handlers": *lock(&self.tools.log),
            "declared": *lock(&self.provider.declared),
            "declared_nameless": *lock(&self.provider.nameless),
            "reconfigures": *lock(&self.provider.reconfigures),
            "results": lock(&self.provider.answers).clone(),
            "injections": *lock(&self.provider.injections),
            "inject_calls": *lock(&self.provider.inject_calls),
            "usage_reports": *lock(&self.reports),
            "last_usage": self.session().map(|s| s.last_usage()).filter(|map| !map.is_empty()),
            "input_muted": self.transport.mock.calls().into_iter().filter(|c| c.method == "set_input_muted").filter_map(|c| c.args.get("muted").cloned()).collect::<Vec<_>>(),
            "transport_audio": self.transport.mock.sent_audio().into_iter().map(|(_,audio)| BASE64_STANDARD.encode(audio)).collect::<Vec<_>>(),
            "state": self.session().map(|session| session.state()),
            "end_reason": self.session().and_then(|session| session.end_reason()),
            "connects": *lock(&self.provider.connects),
            "provider_audio": self.provider.mock.sent_audio().into_iter().map(|(_, audio)| BASE64_STANDARD.encode(&audio)).collect::<Vec<_>>(),
            "provider_calls": transport::provider_calls(&calls),
            "transport_calls": self.transport.calls(),
        })
    }
    async fn report_error(
        &self,
        session: &Arc<VoiceSession>,
        spec: &Value,
    ) -> Result<(), Unreadable> {
        if spec["reconnect"] == true {
            let once = Mutex::new(Some(Arc::downgrade(&self.provider)));
            self.provider.on_error(Arc::new(move |session, _, _| {
                let Some(weak) = once.lock().unwrap().take() else {
                    return;
                };
                let provider = weak.upgrade().unwrap();
                session.renegotiate();
                let options = ConnectOptions::default();
                let mut connect = provider.connect(session, &options);
                // The fixture must finish within this callback, without yielding.
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(matches!(
                    connect.as_mut().poll(&mut cx),
                    std::task::Poll::Ready(Ok(()))
                ));
            }));
            self.provider
                .disconnect(session)
                .await
                .map_err(|err| err.to_string())?;
        }
        self.provider.mock.simulate_error(
            session,
            &field::<String>(spec, "code")?,
            &field::<String>(spec, "message")?,
        );
        Ok(())
    }

    async fn cancel(&self, session: &Arc<VoiceSession>, spec: &Value) -> Result<(), Unreadable> {
        let ids: Vec<String> = field(spec, "call_ids")?;
        lock(&self.provider.outstanding).retain(|id| !ids.contains(id));
        self.provider
            .mock
            .simulate_tool_call_cancellation(session, &ids)
            .await
            .map_err(|error| error.to_string())
    }

    async fn delegate(&self, session: &Arc<VoiceSession>, spec: &Value) -> Result<(), Unreadable> {
        let id: String = field(spec, "delegation_id")?;
        let options = roomkit_realtime::SimulateDelegationOptions {
            target: field(spec, "target")?,
        };
        self.provider
            .mock
            .simulate_delegation(session, &id, options)
            .await
            .map_err(|error| error.to_string())
    }

    fn named_session(
        &self,
        run: &Run,
        spec: &Value,
        default: Arc<VoiceSession>,
    ) -> Result<Arc<VoiceSession>, Unreadable> {
        let Some(name) = spec["session_id"].as_str() else {
            return Ok(default);
        };
        let obs = lock(&run.observed);
        lock(&self.started)
            .iter()
            .find(|session| {
                obs.realtime_sessions
                    .get(&session.id)
                    .is_some_and(|alias| alias == name)
            })
            .cloned()
            .ok_or_else(|| format!("no session named {name}"))
    }

    async fn start(&self, run: &Run, spec: &Value) -> Result<Called, Unreadable> {
        *lock(&self.provider.gate) = optional(spec, "gate")?;
        *lock(&self.provider.failure) = optional(spec, "fail")?;
        let mut metadata = roomkit::model::Metadata::new();
        if let Some(name) = optional::<String>(spec, "capture_since")? {
            metadata.insert("capture_since".into(), json!(run.capture.mark(&name)?));
        }
        for key in ["system_prompt", "voice"] {
            if let Some(value) = optional::<String>(spec, key)? {
                metadata.insert(key.into(), value.into());
            }
        }
        if let Some(tools) = self.tools.selected(spec)? {
            metadata.insert("tools".into(), json!(tools));
        }
        let options = StartSessionOptions {
            metadata,
            organization_id: optional(spec, "organization_id")?,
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
                if let (Some(name), Some(run)) =
                    (spec["session_id"].as_str(), self.provider.run.upgrade())
                {
                    let mut obs = lock(&run.observed);
                    if obs.realtime_sessions.values().any(|n| n == name) {
                        return Err(format!("a session is named {name} already"));
                    }
                    obs.realtime_sessions
                        .insert(session.id.clone(), name.to_owned());
                }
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

fn configure_vision(run: &Run, spec: &Value) -> Result<Called, Unreadable> {
    let mut options = roomkit::video::SetupRealtimeVisionOptions::default();
    if let Some(prefix) = optional(spec, "context_prefix")? {
        options.context_prefix = prefix;
    }
    roomkit::video::setup_realtime_vision(
        run.kit(),
        field(spec, "room_id")?,
        field(spec, "channel_id")?,
        options,
    )
    .map_err(|e| e.to_string())?;
    Ok(Ok(Value::Null))
}

fn configure(fixture: &Fixture, spec: &Value) -> Result<Called, Unreadable> {
    let result = fixture
        .channel
        .configure(roomkit_realtime::ConfigureOptions {
            system_prompt: optional(spec, "system_prompt")?,
            voice: optional(spec, "voice")?,
            tools: fixture.tools.selected(spec)?,
        });
    Ok(result
        .map(|()| Value::Null)
        .map_err(|_| named("invalid_argument")))
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: String = field(spec, "channel_id")?;
    let fixture = lock(&run.voice_channels)
        .get(&(spec["kit"].as_str().map(str::to_owned), id.clone()))
        .cloned()
        .ok_or_else(|| format!("no scripted realtime channel {id}"))?;
    match name {
        "realtime.vision" => return configure_vision(run, spec),
        "realtime.start" => return fixture.start(run, spec).await,
        "realtime.read" => return Ok(Ok(fixture.read(&fixture.stages.read(spec)?))),
        "realtime.configure" => return configure(&fixture, spec),
        _ => {}
    }
    if io::arguments(name).is_some() {
        return io::call(&fixture, name, spec).await;
    }
    let session = fixture
        .session()
        .ok_or_else(|| format!("{id} has no session"))?;
    let session = fixture.named_session(run, spec, session)?;
    match name {
        "realtime.end" => fixture.channel.end_session(&session).await,
        "realtime.hang_up" => {
            let mut options = roomkit_realtime::HangUpOptions::default();
            if let Some(within) = seconds(spec, "within")? {
                options.within = within;
            }
            fixture.channel.hang_up(&session, options).await;
            fixture.follow_goodbye(&session);
        }
        "realtime.cancel" => fixture.cancel(&session, spec).await?,
        "realtime.delegate" => fixture.delegate(&session, spec).await?,
        "realtime.set_state" => {
            if session.set_state(field(spec, "state")?).is_err() {
                return Ok(Err(named("session_ended")));
            }
        }
        "realtime.error" => fixture.report_error(&session, spec).await?,
        "realtime.tool_call" => {
            lock(&fixture.provider.outstanding).insert(field::<String>(spec, "call_id")?);
            let args = if let Some(text) = optional(spec, "arguments_text")? {
                roomkit_realtime::RealtimeToolArguments::Text(text)
            } else {
                roomkit_realtime::RealtimeToolArguments::Object(
                    optional(spec, "arguments")?.unwrap_or_default(),
                )
            };
            fixture
                .provider
                .mock
                .simulate_tool_call(
                    &session,
                    &field::<String>(spec, "call_id")?,
                    &field::<String>(spec, "name")?,
                    Some(args),
                )
                .await
                .map_err(|e| e.to_string())?;
        }
        "realtime.reconfigure" => {
            let session = match spec.get("room_id").and_then(Value::as_str) {
                Some(id) => lock(&fixture.started)
                    .iter()
                    .find(|s| s.room_id.as_str() == id)
                    .cloned()
                    .ok_or_else(|| format!("no session in {id}"))?,
                None => session,
            };
            *lock(&fixture.provider.gate) = optional(spec, "gate")?;
            let config = roomkit_realtime::ReconfigureSessionOptions {
                system_prompt: optional(spec, "system_prompt")?,
                voice: optional(spec, "voice")?,
                tools: fixture.tools.selected(spec)?,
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
