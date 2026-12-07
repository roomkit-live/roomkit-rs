//! What connecting to or configuring an MCP server fails with.

use std::time::Duration;

/// A connection, host configuration or call failure. A failed connection stops and
/// waits for its server before returning (RFC §21.2). A configuration error
/// on a cloned handle leaves the other handles' connection open. Server text
/// in an error is bounded and has terminal controls removed (see
/// [`Handshake`](Self::Handshake)); it can still contain private server data,
/// so hosts should classify errors before showing or recording them.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum McpError {
    /// An HTTP transport failure, with no URL, headers or response body.
    #[error("MCP HTTP connection failed: {reason} (status {status:?})")]
    Http {
        /// HTTP status when a response was received.
        status: Option<u16>,
        /// Safe category supplied by the transport, never server text.
        reason: &'static str,
    },
    /// A host label, transport option or explicit tool selection is invalid (RFC §21.2).
    #[error("invalid MCP tool configuration: {reason}")]
    Configuration {
        /// The violated rule; never server content or credentials.
        reason: &'static str,
    },
    /// The host cancelled connecting. Its subprocess or HTTP workers have ended.
    #[error("MCP connection cancelled")]
    Cancelled,
    /// The command cannot start a process: an empty program, or an
    /// environment variable whose name holds `=` or a NUL, or
    /// whose value holds a NUL.
    #[error("the MCP server's command is invalid: {reason}")]
    Command {
        /// What is wrong with it.
        reason: String,
    },
    /// The program could not be started: no such file, say.
    #[error("the MCP server {program:?} could not be started: {source}")]
    Spawn {
        /// The program, without its arguments, which may hold secrets.
        program: String,
        /// Why.
        #[source]
        source: std::io::Error,
    },
    /// The server did not answer the MCP handshake (`initialize`) as the
    /// protocol says: it exited, closed its output, or answered something
    /// else.
    #[error("the MCP server {program:?} failed its handshake: {message}")]
    Handshake {
        /// The program.
        program: String,
        /// What failed, bounded, then the last lines the server wrote on
        /// its standard error, when it wrote any, each indented on a line
        /// of its own: 20 lines and 4 KiB at most. The server's words are
        /// harmless where they are shown: their control characters, line
        /// separators and bidi controls replaced, a line break they hold
        /// indented.
        message: String,
    },
    /// The server's `tools/list` failed.
    #[error("the MCP server {program:?} could not list its tools: {message}")]
    Listing {
        /// The program.
        program: String,
        /// What failed, bounded, then the last lines the server wrote on
        /// its standard error, as [`Handshake`](Self::Handshake)'s.
        message: String,
    },
    /// The provider is not connected: Python's `RuntimeError`, raised by
    /// what reads a server before `async with` connects it or after it
    /// closes.
    #[error("MCPToolProvider is not connected: connect it first")]
    NotConnected,
    /// The provider is connected already: Python's `RuntimeError`, raised
    /// by an `async with` entered twice.
    #[error("MCPToolProvider is already connected: close it before connecting again")]
    AlreadyConnected,
    /// The server answered a call with an error, or its connection failed
    /// the call: the MCP SDK's `McpError`.
    #[error("the MCP call failed: {message}")]
    Call {
        /// What failed, bounded.
        message: String,
    },
    /// A call got no answer within its bound: Python's `TimeoutError`.
    #[error("the MCP call of {tool} got no answer within {} ms", .after.as_millis())]
    CallTimeout {
        /// The tool called.
        tool: String,
        /// The bound.
        after: Duration,
    },
    /// The handshake and the listing did not end within the command's
    /// connect bound.
    #[error(
        "the MCP server {program:?} did not connect within {} ms{}",
        .after.as_millis(),
        stderr_ending(.stderr)
    )]
    Timeout {
        /// The program.
        program: String,
        /// The bound.
        after: Duration,
        /// The last lines the server wrote on its standard error before it
        /// was stopped, oldest first, as [`Handshake`](Self::Handshake)'s
        /// message ends with them; empty when it wrote none.
        stderr: Vec<String>,
    },
    /// A successful result of a tool listed with an output schema carried
    /// no structured content, broke the schema, or the schema is invalid
    /// (RFC §21.2): the MCP SDK's `RuntimeError`, in its words (`Tool …
    /// has an output schema but did not return structured content`,
    /// `Invalid structured content returned by tool …`, `Invalid schema for
    /// tool …`), what the schema checker says bounded.
    #[error("{message}")]
    OutputSchema {
        /// The words, bounded.
        message: String,
    },
    /// Before it gives a tool call's or a resource read's result, the server
    /// asks for what the host does not answer (no `question_handler`, or
    /// neither a form nor a page), wrongly, or without end (RFC §21.2):
    /// Python's `RuntimeError`, in its words.
    #[error("{message}")]
    InputRequired {
        /// The words, bounded.
        message: String,
    },
    /// The host's answer to a server's question is not sent: it breaks the
    /// form's schema, or fills in a page to open (RFC §21.2). Python's
    /// `RuntimeError`, in its words, which name the field and the rule, never
    /// the value.
    #[error("{message}")]
    AnswerRefused {
        /// The words, bounded.
        message: String,
    },
    /// The server cancelled the task it ran a tool call as, or gives one the
    /// protocol does not have (RFC §21.2): Python's `RuntimeError`, in its
    /// words.
    #[error("{message}")]
    Task {
        /// The words, bounded.
        message: String,
    },
    /// The host's `question_handler` failed, and so did the call: what
    /// Python's handler raises.
    #[error(transparent)]
    QuestionHandler(roomkit_ai::ToolError),
    /// A host request's parameters or result, or a resource value, violate
    /// the public model: Python's Pydantic `ValidationError`. No server
    /// payload is included.
    #[error("invalid MCP value: {reason}")]
    Validation {
        /// The model constraint that failed.
        reason: &'static str,
    },
}

/// What ends the error of a connection whose server wrote `stderr`, its
/// last lines of standard error: nothing when it wrote none, else each
/// line indented on a line of its own, so that none starts a log line.
pub(crate) fn stderr_ending(stderr: &[String]) -> String {
    if stderr.is_empty() {
        return String::new();
    }
    let mut ending = "; its standard error ended with:".to_owned();
    for line in stderr {
        ending.push_str("\n  ");
        ending.push_str(line);
    }
    ending
}
