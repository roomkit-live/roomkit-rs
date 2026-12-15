//! The scripted provider records its wire before entering any declared gate.
use super::*;

pub(super) fn validate_injections(config: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(result) = config.get("inject_result") {
        validate_result(result, &format!("{path}.inject_result"), found);
    }
    let Some(script) = config.get("inject_script") else {
        return;
    };
    let Some(steps) = script.as_array().filter(|s| !s.is_empty()) else {
        found.push(format!("{path}.inject_script: expected a nonempty list"));
        return;
    };
    for (index, step) in steps.iter().enumerate() {
        let path = format!("{path}.inject_script[{index}]");
        crate::shape::members(step, &["gate", "fails", "result"], &path, found);
        for key in ["gate", "fails"] {
            if step.get(key).is_some_and(|v| !v.is_string()) {
                found.push(format!("{path}.{key}: expected a string"));
            }
        }
        if let Some(result) = step.get("result") {
            validate_result(result, &format!("{path}.result"), found);
        }
    }
}

fn validate_result(result: &Value, path: &str, found: &mut Vec<String>) {
    if result.is_null() {
        return;
    }
    crate::shape::members(result, &["status", "reason", "retryable"], path, found);
    if let Err(error) =
        serde_json::from_value::<roomkit_realtime::VoiceInjectionResult>(result.clone())
    {
        found.push(format!("{path}: {error}"));
    }
}

#[derive(Debug, thiserror::Error)]
#[error("scripted connection failure: {0}")]
pub(super) struct ConnectFailure(String);

pub(super) struct Provider {
    pub(super) outstanding: Mutex<std::collections::BTreeSet<String>>,
    pub(super) mock: MockRealtimeProvider,
    pub(super) run: Weak<Run>,
    pub(super) config: Value,
    pub(super) declared: Mutex<Vec<Value>>,
    /// Each result the provider received, in order: its text, or the parts
    /// `submit_tool_parts` was handed (README, `results`).
    pub(super) answers: Mutex<Vec<Value>>,
    pub(super) nameless: Mutex<Vec<Vec<Value>>>,
    pub(super) reconfigures: Mutex<Vec<Value>>,
    // Observed on entry, before the gate or a scripted connection failure.
    pub(super) connecting: Mutex<Option<Arc<VoiceSession>>>,
    pub(super) connects: Mutex<Vec<Value>>,
    pub(super) image: Mutex<Option<Value>>,
    pub(super) injections: Mutex<Vec<Value>>,
    pub(super) inject_calls: Mutex<Vec<Value>>,
    pub(super) gate: Mutex<Option<String>>,
    pub(super) failure: Mutex<Option<String>>,
}

impl Provider {
    fn record_tools(&self, declared: Option<&[Value]>) {
        lock(&self.declared).push(tools::names(declared));
        lock(&self.nameless).push(
            declared
                .into_iter()
                .flatten()
                .filter(|tool| {
                    tool.get("name")
                        .and_then(Value::as_str)
                        .is_none_or(str::is_empty)
                })
                .cloned()
                .collect(),
        );
    }
}

impl roomkit_realtime::RealtimeAudioVideoProvider for Provider {}
impl RealtimeVoiceProvider for Provider {
    fn supports_integrator_delegation(&self) -> bool {
        self.mock.supports_integrator_delegation()
    }
    fn submit_delegation_output<'a>(
        &'a self,
        session: &'a VoiceSession,
        id: &'a str,
        text: &'a str,
        spoken: bool,
    ) -> VoiceFuture<'a> {
        self.mock
            .submit_delegation_output(session, id, text, spoken)
    }
    fn on_delegation(&self, callback: roomkit_realtime::RealtimeDelegationCallback) {
        self.mock.on_delegation(callback);
    }
    fn full_duplex(&self) -> bool {
        self.mock.full_duplex()
    }

    fn supports_context_preservation(&self) -> bool {
        self.config
            .get("supports_context_preservation")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
    fn supports_mid_session_reconfigure(&self) -> bool {
        self.config
            .get("supports_mid_session_reconfigure")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    }
    fn supports_tools(&self) -> bool {
        self.config["supports_tools"].as_bool().unwrap_or(true)
    }
    fn supports_tool_result_images(&self) -> bool {
        self.mock.supports_tool_result_images()
    }
    fn on_tool_call_cancelled(
        &self,
        callback: roomkit_realtime::RealtimeToolCallCancelledCallback,
    ) {
        self.mock.on_tool_call_cancelled(callback);
    }
    fn on_tool_call(&self, callback: roomkit_realtime::RealtimeToolCallCallback) {
        self.mock.on_tool_call(callback);
    }
    fn reconfigure<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a roomkit_realtime::ReconfigureOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.reconfigures).push(json!({"session_id": session.id, "room_id": session.room_id, "system_prompt":options.system_prompt, "voice":options.voice}));
            if self.config["reconnects_on_reconfigure"] == true {
                self.disconnect(&session).await?;
                session.renegotiate();
                self.connect(
                    Arc::clone(&session),
                    &ConnectOptions::reconnect(&session, options),
                )
                .await?;
            } else if options.tools.is_some() {
                self.record_tools(options.tools.as_deref());
            }
            let ids = std::mem::take(&mut *lock(&self.outstanding))
                .into_iter()
                .collect::<Vec<_>>();
            self.mock
                .simulate_tool_call_cancellation(&session, &ids)
                .await?;
            Ok(())
        })
    }
    fn name(&self) -> &str {
        self.mock.name()
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.record_tools(options.tools.as_deref());
            *lock(&self.connecting) = Some(Arc::clone(&session));
            if self.config["meeting"] == true {
                return self.meeting_connect(session, options).await;
            }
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
    fn inject_image<'a>(
        &'a self,
        session: &'a VoiceSession,
        data: Bytes,
        o: &'a roomkit_realtime::InjectImageOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if self.config.get("accepts_images").and_then(Value::as_bool) != Some(true) {
                return self.mock.inject_image(session, data, o).await;
            }
            *lock(&self.image) = Some(
                json!({"image":BASE64_STANDARD.encode(data),"mime_type":o.mime_type,"prompt":o.prompt,"silent":o.silent}),
            );
            Ok(())
        })
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a roomkit_realtime::InjectTextOptions,
    ) -> VoiceFuture<'a, Option<roomkit_realtime::VoiceInjectionResult>> {
        Box::pin(async move {
            let index = {
                let mut calls = lock(&self.inject_calls);
                let index = calls.len();
                calls.push(json!({"session_id":session.id,"text":text}));
                index
            };
            let default = self.mock.inject_text(session, text, options).await?;
            let result = if let Some(script) = self.config["inject_script"].as_array() {
                let step = script
                    .get(index)
                    .or_else(|| script.last())
                    .ok_or("empty injection script")?;
                if let (Some(gate), Some(run)) = (step["gate"].as_str(), self.run.upgrade()) {
                    run.gates.hold(gate).await;
                }
                if let Some(failure) = step["fails"].as_str() {
                    return Err(ConnectFailure(failure.to_owned()).into());
                }
                match step.get("result") {
                    Some(value) => serde_json::from_value(value.clone())?,
                    None => Some(roomkit_realtime::VoiceInjectionResult::new(
                        roomkit_realtime::InjectionStatus::Sent,
                    )),
                }
            } else if let Some(value) = self.config.get("inject_result") {
                serde_json::from_value(value.clone())?
            } else {
                default
            };
            if result
                .as_ref()
                .is_none_or(|answer| answer.status != roomkit_realtime::InjectionStatus::NotSent)
            {
                lock(&self.injections).push(json!({"session_id":session.id,"text":text,"role":options.role,"silent":options.silent}));
            }
            Ok(result)
        })
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let (Some(gate), Some(run)) =
                (self.config["submit_gate"].as_str(), self.run.upgrade())
            {
                run.gates.hold(gate).await;
            }
            if let Some(error) = self.config["submit_error"].as_str() {
                return Err(ConnectFailure(error.to_owned()).into());
            }
            lock(&self.outstanding).remove(call_id);
            self.mock
                .submit_tool_result(session, call_id, result)
                .await?;
            lock(&self.answers).push(json!({"call_id": call_id, "result": result}));
            Ok(())
        })
    }
    fn submit_tool_parts<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        parts: &'a [roomkit_ai::ToolResultPart],
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let (Some(gate), Some(run)) =
                (self.config["submit_gate"].as_str(), self.run.upgrade())
            {
                run.gates.hold(gate).await;
            }
            if let Some(error) = self.config["submit_error"].as_str() {
                return Err(ConnectFailure(error.to_owned()).into());
            }
            lock(&self.outstanding).remove(call_id);
            self.mock.submit_tool_parts(session, call_id, parts).await?;
            let parts =
                crate::agents::result_content(&roomkit_ai::ToolResult::Parts(parts.to_vec()));
            lock(&self.answers).push(json!({"call_id": call_id, "parts": parts}));
            Ok(())
        })
    }
    fn send_activity_start<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.send_activity_start(session)
    }
    fn send_activity_end<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.send_activity_end(session)
    }
    fn truncate_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio_end_ms: u64,
    ) -> VoiceFuture<'a> {
        self.mock.truncate_audio(session, audio_end_ms)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(session)
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        match self.config["test_disconnect"].as_str() {
            Some("fail") => Box::pin(async { Err("refused".into()) }),
            Some("stall") => Box::pin(std::future::pending()),
            _ => self.mock.disconnect(session),
        }
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async {
            if self.config["test_close"] == "blocked"
                && let Some(run) = self.run.upgrade()
            {
                run.gates.hold("closing").await;
                return Err("provider refused shutdown".into());
            }
            if self.config["test_close"] == "fail" {
                return Err("provider failed to close".into());
            }
            Ok(())
        })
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
impl Provider {
    pub(super) async fn meeting_connect(
        &self,
        session: Arc<VoiceSession>,
        options: &ConnectOptions,
    ) -> Result<(), roomkit::ChannelError> {
        let script = {
            let mut log = lock(&self.connects);
            let script = self.config["connects"]
                .get(log.len())
                .cloned()
                .unwrap_or_default();
            let tools: Vec<_> = options.tools.iter().flatten().map(|t| &t["name"]).collect();
            log.push(json!({"session":session.id,"room_id":session.room_id,"input_sample_rate":options.input_sample_rate,"system_prompt":options.system_prompt,"tools":tools,"failed":script.get("fail").is_some()}));
            script
        };
        if let (Some(gate), Some(run)) = (script["gate"].as_str(), self.run.upgrade()) {
            run.gates.hold(gate).await;
        }
        if let Some(fail) = script["fail"].as_str() {
            if let Some(code) = script["error_type"].as_str() {
                self.mock.simulate_error(&session, code, fail);
            }
            return Err(ConnectFailure(fail.to_owned()).into());
        }
        self.mock.connect(session, options).await
    }
}
