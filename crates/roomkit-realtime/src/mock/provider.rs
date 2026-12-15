//! In-memory provider implementing the upstream realtime contract.
use super::{MockCall, lock, record};
use crate::{ConnectOptions, RealtimeErrorCallback, RealtimeVoiceProvider};
use bytes::Bytes;
use roomkit::model::Metadata;
use roomkit::voice::{VoiceFuture, VoiceSession, VoiceSessionState};
use roomkit_ai::ToolResultPart;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

/// Scriptable speech-to-speech provider with in-memory observations.
#[derive(Default)]
pub struct MockRealtimeProvider {
    model: Option<String>,
    full_duplex: bool,
    calls: Mutex<Vec<MockCall>>,
    sent_audio: Mutex<Vec<(String, Bytes)>>,
    errors: Mutex<Vec<RealtimeErrorCallback>>,
    pub(super) notifications: super::notifications::Notifications,
    injected_texts: Mutex<Vec<(String, String, String)>>,
    tool_results: Mutex<Vec<(String, String, String)>>,
    tool_result_images: bool,
    tool_parts: Mutex<Vec<(String, String, Vec<ToolResultPart>)>>,
    delegation_outputs: Mutex<Vec<(String, String, String, bool)>>,
}

/// Constructor keywords for the in-memory provider.
#[derive(Clone, Debug, Default)]
pub struct MockRealtimeProviderOptions {
    /// The model name the mock reports.
    pub model: Option<String>,
    /// Whether this model works in full duplex.
    pub full_duplex: bool,
    /// Whether the model reads the images of a tool's result, which then
    /// come through `submit_tool_parts` (RFC §12.4).
    pub tool_result_images: bool,
}

impl std::fmt::Debug for MockRealtimeProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockRealtimeProvider")
            .field("model", &self.model)
            .field("full_duplex", &self.full_duplex)
            .finish_non_exhaustive()
    }
}

impl MockRealtimeProvider {
    /// Create a mock with an optional model name and full-duplex support.
    pub fn new(options: MockRealtimeProviderOptions) -> Self {
        Self {
            model: options.model,
            full_duplex: options.full_duplex,
            tool_result_images: options.tool_result_images,
            ..Self::default()
        }
    }
    /// Recorded method calls in observation order.
    pub fn calls(&self) -> Vec<MockCall> {
        lock(&self.calls).clone()
    }
    /// Audio sent to the upstream provider, by session.
    pub fn sent_audio(&self) -> Vec<(String, Bytes)> {
        lock(&self.sent_audio).clone()
    }
    /// Texts submitted to the upstream session, with their roles.
    pub fn injected_texts(&self) -> Vec<(String, String, String)> {
        lock(&self.injected_texts).clone()
    }
    /// Tool results submitted to the upstream session, by call identifier.
    pub fn tool_results(&self) -> Vec<(String, String, String)> {
        lock(&self.tool_results).clone()
    }
    /// Tool results of text and images submitted through `submit_tool_parts`,
    /// as session ID, call ID and parts.
    pub fn tool_parts(&self) -> Vec<(String, String, Vec<ToolResultPart>)> {
        lock(&self.tool_parts).clone()
    }
    /// Each backend output recorded as session ID, delegation ID, text and spoken intent.
    pub fn delegation_outputs(&self) -> Vec<(String, String, String, bool)> {
        lock(&self.delegation_outputs).clone()
    }
    /// Report a recoverable or terminal error to every subscriber.
    pub fn simulate_error(&self, session: &Arc<VoiceSession>, code: &str, message: &str) {
        let callbacks = lock(&self.errors).clone();
        for callback in callbacks {
            callback(Arc::clone(session), code.to_owned(), message.to_owned());
        }
    }
}

// Both mock providers have the same voice behavior and observations.
macro_rules! voice_provider {
    ($($method:item)*) => {
        impl RealtimeVoiceProvider for MockRealtimeProvider {
            fn name(&self) -> &'static str { "MockRealtimeProvider" }
            $($method)*
        }
        impl RealtimeVoiceProvider for super::MockRealtimeAudioVideoProvider {
            fn name(&self) -> &'static str { "MockRealtimeAudioVideoProvider" }
            $($method)*
        }
    }
}

voice_provider! {
    fn model_name(&self) -> &str {
        self.model
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| self.name())
    }
    fn full_duplex(&self) -> bool {
        self.full_duplex
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            session.set_state(VoiceSessionState::Active)?;
            *lock(&session.provider_session_id) = Some(format!("mock-{}", session.id));
            if let Value::Object(mut args) = serde_json::to_value(options)? {
                args.shift_remove("provider_config");
                record(&self.calls, "connect", &session, args);
            }
            Ok(())
        })
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        Box::pin(async move {
            let size = audio.len();
            lock(&self.sent_audio).push((session.id.clone(), audio));
            record(
                &self.calls,
                "send_audio",
                session,
                Metadata::from_iter([("size".into(), json!(size))]),
            );
            Ok(())
        })
    }
    fn supports_tool_result_images(&self) -> bool {
        self.tool_result_images
    }
    fn supports_integrator_delegation(&self) -> bool {
        true
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a crate::InjectTextOptions,
    ) -> VoiceFuture<'a, Option<crate::VoiceInjectionResult>> {
        Box::pin(async move {
            lock(&self.injected_texts).push((
                session.id.clone(),
                text.into(),
                options.role.clone(),
            ));
            record(
                &self.calls,
                "inject_text",
                session,
                Metadata::from_iter([
                    ("text".into(), json!(text)),
                    ("role".into(), json!(options.role)),
                ]),
            );
            Ok(Some(crate::VoiceInjectionResult::new(
                crate::InjectionStatus::Sent,
            )))
        })
    }
    fn submit_delegation_output<'a>(
        &'a self,
        session: &'a VoiceSession,
        id: &'a str,
        text: &'a str,
        spoken: bool,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.delegation_outputs).push((
                session.id.clone(),
                id.into(),
                text.into(),
                spoken,
            ));
            record(
                &self.calls,
                "submit_delegation_output",
                session,
                Metadata::from_iter([
                    ("delegation_id".into(), json!(id)),
                    ("text".into(), json!(text)),
                    ("spoken".into(), json!(spoken)),
                ]),
            );
            Ok(())
        })
    }
    fn submit_tool_parts<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        parts: &'a [ToolResultPart],
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.tool_parts).push((session.id.clone(), call_id.into(), parts.to_vec()));
            record(
                &self.calls,
                "submit_tool_parts",
                session,
                Metadata::from_iter([
                    ("call_id".into(), json!(call_id)),
                    (
                        "parts".into(),
                        roomkit_ai::ToolResult::Parts(parts.to_vec()).into_value(),
                    ),
                ]),
            );
            Ok(())
        })
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.tool_results).push((session.id.clone(), call_id.into(), result.into()));
            record(
                &self.calls,
                "submit_tool_result",
                session,
                Metadata::from_iter([
                    ("call_id".into(), json!(call_id)),
                    ("result".into(), json!(result)),
                ]),
            );
            Ok(())
        })
    }
    fn send_activity_start<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            record(&self.calls, "send_activity_start", session, Metadata::new());
            Ok(())
        })
    }
    fn send_activity_end<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            record(&self.calls, "send_activity_end", session, Metadata::new());
            Ok(())
        })
    }
    fn truncate_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio_end_ms: u64,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            record(
                &self.calls,
                "truncate_audio",
                session,
                Metadata::from_iter([("audio_end_ms".into(), json!(audio_end_ms))]),
            );
            Ok(())
        })
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            record(&self.calls, "interrupt", session, Metadata::new());
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            session.set_state(VoiceSessionState::Ended)?;
            record(&self.calls, "disconnect", session, Metadata::new());
            Ok(())
        })
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.notifications.close().await;
            lock(&self.calls).push(MockCall {
                method: "close".into(),
                args: Metadata::new(),
            });
            Ok(())
        })
    }
    fn on_audio(&self, cb: crate::RealtimeAudioCallback) {
        lock(&self.notifications.audio).push(cb);
    }
    fn on_transcription(&self, cb: crate::RealtimeTranscriptionCallback) {
        lock(&self.notifications.transcription).push(cb);
    }
    fn on_speech_start(&self, cb: crate::RealtimeSpeechStartCallback) {
        lock(&self.notifications.speech_start).push(cb);
    }
    fn on_speech_end(&self, cb: crate::RealtimeSpeechEndCallback) {
        lock(&self.notifications.speech_end).push(cb);
    }
    fn on_response_start(&self, cb: crate::RealtimeResponseStartCallback) {
        lock(&self.notifications.response_start).push(cb);
    }
    fn on_response_end(&self, cb: crate::RealtimeResponseEndCallback) {
        lock(&self.notifications.response_end).push(cb);
    }
    fn on_usage(&self, cb: crate::RealtimeUsageCallback) {
        lock(&self.notifications.usage).push(cb);
    }
    fn on_delegation(&self, callback: crate::RealtimeDelegationCallback) {
        lock(&self.notifications.delegations).push(callback);
    }
    fn on_tool_call_cancelled(&self, callback: crate::RealtimeToolCallCancelledCallback) {
        lock(&self.notifications.cancelled).push(callback);
    }
    fn on_tool_call(&self, cb: crate::RealtimeToolCallCallback) {
        lock(&self.notifications.tool_calls).push(cb);
    }
    fn on_error(&self, callback: RealtimeErrorCallback) {
        lock(&self.errors).push(callback);
    }
}
