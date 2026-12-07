//! What an MCP server asks before it answers, and the host's answers (RFC
//! §21.2): the reference implementation's `_mcp_questions`.
//!
//! On a connection of MCP 2026-07-28, a server may answer a tool call or a
//! resource read with `resultType: "input_required"` in the place of its
//! result: what it wants to know (`inputRequests`), a state of its own
//! (`requestState`), or both. The client makes the request again, with the
//! answers and the state as it came, until the server gives its result
//! ([`settling`]).
//!
//! A question is an elicitation: a form to fill in, or a page to open. The
//! host answers it with the provider's `question_handler`, and a client
//! declares the capability only with one, so a server that keeps to the
//! protocol asks nothing of a host that does not answer.

pub(crate) mod settling;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use roomkit::model::Metadata;
use roomkit_ai::ToolError;

/// What an MCP server asks before it answers a tool call or a resource read:
/// a form to fill in ([`schema`](Self::schema)) or a page to open
/// ([`url`](Self::url)). Python's `MCPQuestion`.
///
/// Its words are the server's: show them as such, and say which server asks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpQuestion {
    /// The provider's `label`; without one, its URL's host or its command,
    /// whose path, query and arguments may hold secrets.
    pub server: String,
    /// What the server says it needs, and why.
    pub message: String,
    /// The tool called, as the server names it; `None` for a resource read.
    pub tool: Option<String>,
    /// The URI of the resource read; `None` for a tool call.
    pub resource: Option<String>,
    /// The form's JSON Schema: an object of texts, numbers, booleans and
    /// choices. `None` for a page to open.
    pub schema: Option<Metadata>,
    /// The page to open, `http` or `https`, normalized. Show it whole and
    /// have the person agree before opening it; never fetch it. `None` for a
    /// form.
    pub url: Option<String>,
}

impl McpQuestion {
    /// The question `server` asks with `message`, Python's defaults for the
    /// other fields: for a test of a host's handler.
    pub fn new(server: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            message: message.into(),
            tool: None,
            resource: None,
            schema: None,
            url: None,
        }
    }
}

/// How an [`McpQuestion`] is answered: the `Literal` of Python's
/// `MCPAnswer.action`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpAnswerAction {
    /// The form filled in, or the page opened.
    Accept,
    /// The person refuses to answer.
    Decline,
    /// The person left without choosing.
    Cancel,
}

impl McpAnswerAction {
    /// The action as the server reads it.
    fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::Decline => "decline",
            Self::Cancel => "cancel",
        }
    }
}

/// The answer to an [`McpQuestion`]: [`accept`](Self::accept),
/// [`decline`](Self::decline) or [`cancel`](Self::cancel). Python's
/// `MCPAnswer`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpAnswer {
    /// How the question is answered.
    pub action: McpAnswerAction,
    /// The form's values by name, of an accepted form.
    pub content: Option<Metadata>,
}

impl McpAnswer {
    /// An answer without content.
    pub fn new(action: McpAnswerAction) -> Self {
        Self {
            action,
            content: None,
        }
    }

    /// The form filled in, its values by name; or, without `content`, the
    /// page opened. The server goes on at once: for a page, answer once the
    /// person is done there, where the host can know.
    pub fn accept(content: Option<Metadata>) -> Self {
        Self {
            content,
            ..Self::new(McpAnswerAction::Accept)
        }
    }

    /// The person refuses to answer.
    pub fn decline() -> Self {
        Self::new(McpAnswerAction::Decline)
    }

    /// The person left without choosing.
    pub fn cancel() -> Self {
        Self::new(McpAnswerAction::Cancel)
    }
}

/// What a question handler's call is: a future of its answer.
type AnswerFuture = Pin<Box<dyn Future<Output = Result<McpAnswer, ToolError>> + Send>>;

/// Answers what an MCP server asks, in the task of the call it asks for:
/// Python's `MCPQuestionHandler`, an `async (question) -> MCPAnswer`.
///
/// [`roomkit_ai::current_tool_call`] says in it whose call it is, and a call
/// dropped drops it. An error it returns fails the call, as an exception
/// Python's raises.
///
/// ```
/// use roomkit_mcp::{FromCommandOptions, McpAnswer, McpQuestionHandler};
///
/// let options = FromCommandOptions {
///     label: Some("orders".into()),
///     question_handler: Some(McpQuestionHandler::new(|question| async move {
///         println!("{} asks: {}", question.server, question.message);
///         Ok(McpAnswer::decline())
///     })),
///     ..FromCommandOptions::default()
/// };
/// # let _ = options;
/// ```
#[derive(Clone)]
pub struct McpQuestionHandler(Arc<dyn Fn(McpQuestion) -> AnswerFuture + Send + Sync>);

impl McpQuestionHandler {
    /// The handler answering each question with `handler`.
    pub fn new<F, Answer>(handler: F) -> Self
    where
        F: Fn(McpQuestion) -> Answer + Send + Sync + 'static,
        Answer: Future<Output = Result<McpAnswer, ToolError>> + Send + 'static,
    {
        Self(Arc::new(move |question| Box::pin(handler(question))))
    }

    /// The answer to `question`.
    fn call(&self, question: McpQuestion) -> AnswerFuture {
        (self.0)(question)
    }
}

impl fmt::Debug for McpQuestionHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("McpQuestionHandler")
    }
}
