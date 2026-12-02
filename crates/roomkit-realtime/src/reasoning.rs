//! Application reasoning for realtime voice delegations (RFC §12.4.1).
mod agent;
use crate::TranscriptionRole;
pub use agent::{
    AIProviderReasoningBackend, AIProviderReasoningBackendOptions, AgentReasoningBackend,
    AgentReasoningBackendOptions,
};
use futures_core::Stream;
use roomkit::{
    ChannelError,
    model::Metadata,
    voice::{VoiceFuture, VoiceSession},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    pin::Pin,
    sync::Arc,
};

/// A reasoning turn ended before it could deliver a final answer.
#[derive(Debug)]
pub struct ReasoningCutShortError {
    /// Delegation whose reasoning was interrupted.
    pub delegation_id: String,
    /// The underlying agent's stop reason.
    pub reason: Option<String>,
}

impl ReasoningCutShortError {
    /// Record the delegation and the loop's stop reason.
    pub fn new(delegation_id: impl Into<String>, reason: Option<String>) -> Self {
        Self {
            delegation_id: delegation_id.into(),
            reason,
        }
    }
}
impl std::fmt::Display for ReasoningCutShortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Reasoning turn for delegation {} ended {}",
            self.delegation_id,
            self.reason.as_deref().unwrap_or("None")
        )
    }
}
impl std::error::Error for ReasoningCutShortError {}

/// One speaker's words since the previous handover.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct TranscriptLine {
    /// Speaker of this line.
    pub role: TranscriptionRole,
    /// The speaker's consecutive transcript fragments.
    pub text: String,
}

/// Default instruction after the voice model's conversation.
const DEFAULT_TRANSCRIPT_INSTRUCTION: &str =
    "Act on the user's most recent request in the conversation above.";

/// Optional instruction following the voice conversation rendered for a text model.
#[derive(Clone, Debug)]
pub struct RenderTranscriptRequestOptions {
    /// Instruction to append after the transcript.
    pub instruction: String,
}

impl Default for RenderTranscriptRequestOptions {
    fn default() -> Self {
        Self {
            instruction: DEFAULT_TRANSCRIPT_INSTRUCTION.to_owned(),
        }
    }
}

/// Render the voice conversation as one user message for a separate text model.
pub fn render_transcript_request(
    transcript: &[TranscriptLine],
    first: bool,
    options: &RenderTranscriptRequestOptions,
) -> String {
    let mut lines = Vec::new();
    if !transcript.is_empty() {
        lines.push(
            if first {
                "Voice conversation so far:"
            } else {
                "Voice conversation since the previous delegation:"
            }
            .into(),
        );
        for line in transcript
            .iter()
            .filter(|line| !line.text.trim().is_empty())
        {
            let speaker = match line.role {
                TranscriptionRole::User => "USER",
                TranscriptionRole::Assistant => "ASSISTANT",
            };
            let words = roomkit_core::rules::transcript::quoted(&line.text, 4000);
            lines.push(format!("{speaker}: {words}"));
        }
        lines.push(String::new());
    }
    lines.push(options.instruction.clone());
    lines.join("\n")
}

/// An answer or progress update to return to the voice model.
#[derive(Clone, Debug)]
pub struct ReasoningOutput {
    /// Text to append to the model's conversation.
    pub text: String,
    /// Ask the voice model to relay this output aloud.
    pub spoken: bool,
    /// Whether the backend considers this its final answer.
    pub is_final: bool,
}

impl Default for ReasoningOutput {
    fn default() -> Self {
        Self {
            text: String::new(),
            spoken: true,
            is_final: false,
        }
    }
}

impl ReasoningOutput {
    /// A spoken progress update. Set `is_final` on the answer.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Default::default()
        }
    }
}
/// One session tool's model-facing outcome.
#[derive(Clone, Debug, Default)]
pub struct ToolCallResult {
    /// Bounded result or error as the backend's model reads it.
    pub text: String,
    /// Whether the call failed, was cancelled or was refused.
    pub is_error: bool,
    /// Whether the gate or a handler refused to serve the call.
    pub refused: bool,
}

impl ToolCallResult {
    /// A successful tool result.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Default::default()
        }
    }
}

type Execute<T> = Arc<dyn Fn(String, Metadata) -> VoiceFuture<'static, T> + Send + Sync>;
type Report<T> = Arc<dyn Fn(String, Metadata, String, T) -> VoiceFuture<'static> + Send + Sync>;

/// Outcome of a backend call refused or cut before reaching the session's gate.
#[derive(Clone, Debug)]
pub struct ReportRefusalOptions {
    /// Report cancellation in preference to a refusal.
    pub cancelled: bool,
    /// Report a refusal (the default). False reports an ordinary failure.
    pub refused: bool,
    /// Diagnostic information for the room's observers.
    pub detail: Option<String>,
}
impl Default for ReportRefusalOptions {
    fn default() -> Self {
        Self {
            cancelled: false,
            refused: true,
            detail: None,
        }
    }
}

/// Outcome of a call executed by the backend's own provider.
#[derive(Clone, Debug, Default)]
pub struct ReportCallOptions {
    /// True for a call that failed at the provider.
    pub is_error: bool,
    /// Diagnostic information for the room's observers.
    pub detail: Option<String>,
    /// Identifier assigned by the backend's model.
    pub tool_call_id: Option<String>,
}

/// The session, words and tools handed to an application backend.
#[derive(Clone)]
pub struct ReasoningRequest {
    /// The session that delegated this work.
    pub session: Arc<VoiceSession>,
    /// Provider-assigned identifier echoed with each output.
    pub delegation_id: String,
    /// Partial transcript fragments assembled since the previous successful handover.
    pub transcript: Vec<TranscriptLine>,
    /// True for the first request delivered to the backend in this session.
    pub first: bool,
    /// Application tools admitted at handover.
    pub tools: Vec<serde_json::Value>,
    /// Unavailable tool names with the gate's explanation.
    pub unavailable: BTreeMap<String, String>,
    /// Role read at handover. Calls consult the current role.
    pub participant_role: Option<String>,
    /// Execute a tool through the session's gate and read its bounded text result.
    pub execute_tool: Option<Execute<String>>,
    /// Execute a tool through the same gate with its error and refusal flags.
    pub execute_tool_call: Option<Execute<ToolCallResult>>,
    /// Report a call the backend refused, failed or cancelled before it reached the gate.
    pub report_refusal: Option<Report<ReportRefusalOptions>>,
    /// Report the outcome of a call served by the backend's own provider.
    pub report_call: Option<Report<ReportCallOptions>>,
}

impl ReasoningRequest {
    /// Construct a request with no tools or callbacks.
    pub fn new(
        session: Arc<VoiceSession>,
        delegation_id: impl Into<String>,
        transcript: Vec<TranscriptLine>,
        first: bool,
    ) -> Self {
        Self {
            session,
            delegation_id: delegation_id.into(),
            transcript,
            first,
            tools: Vec::new(),
            unavailable: BTreeMap::new(),
            participant_role: None,
            execute_tool: None,
            execute_tool_call: None,
            report_call: None,
            report_refusal: None,
        }
    }
}

impl std::fmt::Debug for ReasoningRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReasoningRequest")
            .field("delegation_id", &self.delegation_id)
            .field("session_id", &self.session.id)
            .field("first", &self.first)
            .field("transcript_lines", &self.transcript.len())
            .finish_non_exhaustive()
    }
}

/// Stream of progress and answer outputs, including errors encountered after yielding progress.
pub type ReasoningStream<'a> =
    Pin<Box<dyn Stream<Item = Result<ReasoningOutput, ChannelError>> + Send + 'a>>;

/// The application serving integrator-side delegations.
pub trait ReasoningBackend: Send + Sync + 'static {
    /// Concrete implementation named in a session's reasoning error event.
    #[doc(hidden)]
    fn backend_name(&self) -> &'static str {
        let name = std::any::type_name::<Self>()
            .split('<')
            .next()
            .unwrap_or("ReasoningBackend");
        name.rsplit("::").next().unwrap_or(name)
    }
    /// Serve the request and yield outputs as they become available.
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_>;
    /// Tool names the backend's own model serves outside the session.
    fn served_names(&self) -> BTreeSet<String> {
        BTreeSet::new()
    }
    /// Release state owned by one session.
    fn session_ended<'a>(&'a self, _session_id: &'a str) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Release resources owned by this backend.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}
