//! Realtime provider operations and session configuration (RFC §12.4).

use bytes::Bytes;
use roomkit::model::Metadata;
use roomkit::voice::{VoiceFuture, VoiceInfo, VoiceSession};
use roomkit_ai::{ModelInfo, ToolResultPart};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// The keyword arguments of a provider connection (RFC §12.4).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectOptions {
    /// Prompt for the model.
    pub system_prompt: Option<String>,
    /// Provider-specific voice.
    pub voice: Option<String>,
    /// Tool declarations for this session.
    pub tools: Option<Vec<serde_json::Value>>,
    /// Sampling temperature.
    pub temperature: Option<f64>,
    /// Sample rate of incoming PCM.
    pub input_sample_rate: u32,
    /// Sample rate of outgoing PCM.
    pub output_sample_rate: u32,
    /// Whether to use server-side voice activity detection.
    pub server_vad: bool,
    /// Additional options passed through to the provider.
    pub provider_config: Option<Metadata>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            system_prompt: None,
            voice: None,
            tools: None,
            temperature: None,
            input_sample_rate: 16000,
            output_sample_rate: 24000,
            server_vad: true,
            provider_config: None,
        }
    }
}

/// Keyword arguments shared by the provider and channel reconfiguration calls (§12.4).
#[derive(Clone, Debug, Default, Serialize)]
pub struct ReconfigureOptions {
    /// Updated system instructions.
    pub system_prompt: Option<String>,
    /// Upstream voice identifier.
    pub voice: Option<String>,
    /// Updated tool declarations.
    pub tools: Option<Vec<serde_json::Value>>,
    /// Updated sampling temperature.
    pub temperature: Option<f64>,
    /// Provider-specific settings.
    pub provider_config: Option<Metadata>,
}

/// The channel passes the same five settings to its provider.
pub use ReconfigureOptions as ReconfigureSessionOptions;

impl From<&ReconfigureOptions> for ConnectOptions {
    fn from(value: &ReconfigureOptions) -> Self {
        Self {
            system_prompt: value.system_prompt.clone(),
            voice: value.voice.clone(),
            tools: value.tools.clone(),
            temperature: value.temperature,
            provider_config: value.provider_config.clone(),
            ..Self::default()
        }
    }
}

impl ConnectOptions {
    /// Restore the audio contract even when reconfiguration reconnects the provider.
    #[doc(hidden)]
    pub fn reconnect(session: &VoiceSession, options: &ReconfigureOptions) -> Self {
        let mut config = Self::from(options);
        if let Some(binding) = session.realtime.get() {
            config.input_sample_rate = binding.input_sample_rate;
            config.output_sample_rate = binding.output_sample_rate;
            config.server_vad = binding.server_vad;
        }
        config
    }
}

pub use roomkit::voice::{InjectionStatus, VoiceInjectionResult};

/// The intent of an event the application reports (RFC §12.4, A reported
/// event), which [`placed_intent`] places. Python's `EVENT_INTENT`, in
/// `roomkit/voice/realtime/provider.py`, which its package does not
/// export: the providers read it.
#[doc(hidden)]
pub const EVENT_INTENT: &str = roomkit::voice::EVENT_INTENT;

/// The intent `provider` takes `role` as (RFC §12.4): the
/// [`EVENT_INTENT`] where its wire takes information
/// ([`RealtimeVoiceProvider::event_role`]), any other intent as it is. A
/// provider reads it at the top of its `inject_text`. Python's
/// `placed_intent`, which its package does not export: the providers read
/// it.
#[doc(hidden)]
pub fn placed_intent<'a, P: RealtimeVoiceProvider + ?Sized>(
    provider: &'a P,
    role: &'a str,
) -> &'a str {
    if role == EVENT_INTENT {
        provider.event_role()
    } else {
        role
    }
}
/// Optional arguments to an image injection (RFC §12.4).
#[derive(Clone, Debug)]
pub struct InjectImageOptions {
    /// Media type of the image bytes.
    pub mime_type: String,
    /// Text sent alongside the image.
    pub prompt: String,
    /// Add context without requesting an answer.
    pub silent: bool,
}
impl Default for InjectImageOptions {
    fn default() -> Self {
        Self {
            mime_type: "image/png".into(),
            prompt: String::new(),
            silent: false,
        }
    }
}
/// Keyword arguments to a provider text injection.
#[derive(Clone, Debug)]
pub struct InjectTextOptions {
    /// User, system or assistant intent, or the event intent of a reported
    /// event (RFC §12.4), which each provider places.
    pub role: String,
    /// Add context without requesting a response.
    pub silent: bool,
}
impl Default for InjectTextOptions {
    fn default() -> Self {
        Self {
            role: "user".into(),
            silent: false,
        }
    }
}

/// An observer of provider errors, receiving the session, the code and the message.
pub type RealtimeErrorCallback = Arc<dyn Fn(Arc<VoiceSession>, String, String) + Send + Sync>;

mod catalog {
    use super::{RealtimeVoiceProvider, VoiceInfo};

    // Recover the concrete type's offline catalog through a provider trait object.
    pub trait Catalog {
        fn curated_realtime_voices(&self) -> Vec<VoiceInfo>;
    }

    impl<T: RealtimeVoiceProvider> Catalog for T {
        fn curated_realtime_voices(&self) -> Vec<VoiceInfo> {
            T::available_voices()
        }
    }
}

/// A speech-to-speech model connection (RFC §12.4). Each session is independent.
pub trait RealtimeVoiceProvider: Send + Sync + catalog::Catalog + 'static {
    /// Models known offline, without a connection or credentials.
    fn available_models() -> Vec<ModelInfo>
    where
        Self: Sized,
    {
        Vec::new()
    }

    /// Voices known offline, identified by the ids accepted at connection.
    fn available_voices() -> Vec<VoiceInfo>
    where
        Self: Sized,
    {
        Vec::new()
    }

    /// Live voices when supported, otherwise the provider's offline catalog.
    fn list_voices(&self) -> VoiceFuture<'_, Vec<VoiceInfo>> {
        Box::pin(async move { Ok(self.curated_realtime_voices()) })
    }

    /// Name reported to the framework.
    fn name(&self) -> &str;
    /// Model identifier if available, otherwise the provider name.
    fn model_name(&self) -> &str {
        self.name()
    }
    /// Whether the service models both sides of the conversation simultaneously.
    fn full_duplex(&self) -> bool {
        false
    }
    /// Where the provider places the [`EVENT_INTENT`], an event the
    /// application reports (RFC §12.4): the intent its wire takes
    /// information as rather than an instruction, read by
    /// [`placed_intent`] at the top of its `inject_text`. `"system"` for a
    /// wire with no such place, the marking of the event's text saying what
    /// it is. Python's class attribute `event_role`, which its signature
    /// snapshot omits.
    #[doc(hidden)]
    fn event_role(&self) -> &'static str {
        "system"
    }
    /// Whether the provider can safely apply a mid-session configuration.
    fn supports_mid_session_reconfigure(&self) -> bool {
        true
    }
    /// Whether the service can call tools directly (RFC §12.4). An active
    /// reasoning backend can still use session tools when this is false.
    fn supports_tools(&self) -> bool {
        true
    }
    /// Whether this mode supports integrator reasoning handoffs.
    fn supports_integrator_delegation(&self) -> bool {
        false
    }
    /// Whether configurations requesting verbatim context can be honored.
    fn supports_context_preservation(&self) -> bool {
        false
    }
    /// Whether the model reads the images of a tool's result, which then
    /// reach it through [`Self::submit_tool_parts`] (RFC §12.4).
    fn supports_tool_result_images(&self) -> bool {
        false
    }
    /// Open the upstream connection.
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a>;
    /// Send one block of input audio.
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a>;
    /// Send a raw JSON object on the provider's protocol, if supported.
    fn send_event<'a>(&'a self, _session: &'a VoiceSession, _event: Metadata) -> VoiceFuture<'a> {
        Box::pin(async move {
            Err(roomkit::ClassedError::new(
                "NotImplementedError",
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    format!("{} does not support send_event()", self.name()),
                ),
            )
            .into())
        })
    }
    /// Prime the upstream audio path before an outbound greeting, when needed.
    fn start_audio_stream<'a>(&'a self, _session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Submit text to the upstream session with its role and response preference.
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>>;
    /// Add an image to the session. Providers without vision report an unsupported operation.
    fn inject_image<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _image_data: Bytes,
        _options: &'a InjectImageOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async { Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into()) })
    }
    /// Return a tool result to the provider.
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a>;
    /// Return a tool result of text and images (RFC §12.4), for a model that
    /// reads them ([`Self::supports_tool_result_images`]): each image must
    /// reach the model before it answers the call. By default, their text
    /// through [`Self::submit_tool_result`], one part per line, each image an
    /// `[image]` mark (RFC §21.5).
    fn submit_tool_parts<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        parts: &'a [ToolResultPart],
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            let text = parts_text(parts);
            self.submit_tool_result(session, call_id, &text).await
        })
    }
    /// Whether a generation is in progress for this session (RFC §12.4).
    fn is_responding(&self, _session_id: &str) -> bool {
        false
    }
    /// Open a local VAD turn when the model relies on explicit activity (RFC §12.4).
    fn send_activity_start<'a>(&'a self, _session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Close a local VAD turn (RFC §12.4).
    fn send_activity_end<'a>(&'a self, _session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Trim the prior answer to the estimated playback position (RFC §12.4).
    fn truncate_audio<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _audio_end_ms: u64,
    ) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Interrupt the upstream session's response.
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Disconnect one upstream session.
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Submit a refusal or failure. Providers can mark it on their wire.
    fn submit_tool_error<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        self.submit_tool_result(session, call_id, result)
    }
    /// Return an integrator backend's output to the model. Required in integrator mode.
    fn submit_delegation_output<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _delegation_id: &'a str,
        _text: &'a str,
        _spoken: bool,
    ) -> VoiceFuture<'a> {
        Box::pin(async {
            Err("This provider does not accept integrator delegation outputs".into())
        })
    }
    /// Register an observer for calls the model no longer awaits.
    fn on_tool_call_cancelled(&self, _callback: crate::RealtimeToolCallCancelledCallback) {}
    /// Register an observer for reasoning delegated by the model (RFC §12.4.1).
    fn on_delegation(&self, _callback: crate::RealtimeDelegationCallback) {}
    /// Register a subscriber for the model's tool calls.
    fn on_tool_call(&self, _callback: crate::RealtimeToolCallCallback) {}
    /// Subscribe to generated PCM.
    fn on_audio(&self, _callback: crate::RealtimeAudioCallback) {}
    /// Subscribe to partial and final transcripts.
    fn on_transcription(&self, _callback: crate::RealtimeTranscriptionCallback) {}
    /// Subscribe to server-detected speech starts.
    fn on_speech_start(&self, _callback: crate::RealtimeSpeechStartCallback) {}
    /// Subscribe to server-detected speech ends.
    fn on_speech_end(&self, _callback: crate::RealtimeSpeechEndCallback) {}
    /// Subscribe to the start of each generated response.
    fn on_response_start(&self, _callback: crate::RealtimeResponseStartCallback) {}
    /// Subscribe to the end of each generated response.
    fn on_response_end(&self, _callback: crate::RealtimeResponseEndCallback) {}
    /// Subscribe to usage reports from this provider.
    fn on_usage(&self, _callback: crate::RealtimeUsageCallback) {}
    /// Subscribe to errors reported by the provider. Use
    /// `roomkit_realtime::notify_realtime_error` to notify subscribers as a group.
    fn on_error(&self, callback: RealtimeErrorCallback);
    /// Apply a new configuration, reconnecting by default (RFC §12.2).
    fn reconfigure<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ReconfigureOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.disconnect(&session).await?;
            session.renegotiate();
            let config = ConnectOptions::reconnect(&session, options);
            self.connect(session, &config).await
        })
    }
    /// Release resources owned by the provider.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// A tool's parts as a model that reads no image reads them: their texts and
/// an `[image]` mark for each image, one per line (RFC §21.5).
fn parts_text(parts: &[ToolResultPart]) -> String {
    parts
        .iter()
        .map(|part| match part {
            ToolResultPart::Text(text) => text.text.as_str(),
            ToolResultPart::Image(_) => "[image]",
        })
        .collect::<Vec<_>>()
        .join("\n")
}
