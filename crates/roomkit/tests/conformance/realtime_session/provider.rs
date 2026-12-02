//! The scripted provider records its wire before entering any declared gate.
use super::*;

#[derive(Debug, thiserror::Error)]
#[error("scripted connection failure: {0}")]
pub(super) struct ConnectFailure(String);

pub(super) struct Provider {
    pub(super) mock: MockRealtimeProvider,
    pub(super) run: Weak<Run>,
    pub(super) config: Value,
    pub(super) declared: Mutex<Vec<Value>>,
    pub(super) reconfigures: Mutex<Vec<Value>>,
    // Observed on entry, before the gate or a scripted connection failure.
    pub(super) connecting: Mutex<Option<Arc<VoiceSession>>>,
    pub(super) connects: Mutex<Vec<Value>>,
    pub(super) injections: Mutex<Vec<Value>>,
    pub(super) gate: Mutex<Option<String>>,
    pub(super) failure: Mutex<Option<String>>,
}

impl RealtimeVoiceProvider for Provider {
    fn supports_tools(&self) -> bool {
        self.config["supports_tools"].as_bool().unwrap_or(true)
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
                self.connect(session, &ConnectOptions::from(options))
                    .await?;
            } else if options.tools.is_some() {
                lock(&self.declared).push(tools::names(options.tools.as_deref()));
            }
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
            lock(&self.declared).push(tools::names(options.tools.as_deref()));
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
        Box::pin(async move {
            if let (Some(gate), Some(run)) =
                (self.config["submit_gate"].as_str(), self.run.upgrade())
            {
                run.gates.hold(gate).await;
            }
            if let Some(error) = self.config["submit_error"].as_str() {
                return Err(ConnectFailure(error.to_owned()).into());
            }
            self.mock.submit_tool_result(session, call_id, result).await
        })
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
