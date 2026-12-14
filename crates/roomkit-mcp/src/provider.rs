//! Python's `roomkit.tools.MCPToolProvider`: an MCP server's tools, its
//! connection the host opens and closes (RFC §21.2).

mod construction;
mod options;

#[cfg(feature = "http")]
pub use options::FromUrlOptions;
pub use options::{FromCommandOptions, McpToolProviderOptions};

use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use rmcp::model::CallToolResult;
use roomkit::model::Metadata;
use roomkit_ai::{
    AiTool, ToolError, ToolHandler, ToolResult, alias_server, served_tool_name, turn_admits_alias,
};
use roomkit_core::rules::python_repr;
use tokio::sync::RwLock;

use crate::command::McpCommand;
use crate::error::McpError;
use crate::listing::ToolFilter;
use crate::protocol::Protocol;
use crate::questions::settling::{Questions, ServerTime, Subject};
use crate::results;
use crate::server::{McpServer, check_label};
use crate::tasks::Called;
use crate::texts::bounded_message;

/// Python checks the label before any transport-specific option (RFC §21.2).
fn check_provider_label(label: Option<&str>) -> Result<(), McpError> {
    if let Some(label) = label {
        check_label(label)?;
    }
    Ok(())
}

/// What [`McpToolProvider::as_tool_handler`] takes: Python's
/// `*, gate_discovery=True`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AsToolHandlerOptions {
    /// Serve only the tools the connection listed; `false` forwards every
    /// name to the server, for a gateway serving tools it never listed,
    /// and declines only an alias naming another server than the label.
    pub gate_discovery: bool,
}

impl Default for AsToolHandlerOptions {
    fn default() -> Self {
        Self {
            gate_discovery: true,
        }
    }
}

/// What [`McpToolProvider::call_tool`] takes: Python's `*, timeout=30.0`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallToolOptions {
    /// How long the call may take.
    pub timeout: Duration,
}

impl Default for CallToolOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
        }
    }
}

/// What [`McpToolProvider::call_tool_result`] takes: Python's
/// `*, timeout=30.0`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallToolResultOptions {
    /// How long the call may take.
    pub timeout: Duration,
}

impl Default for CallToolResultOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
        }
    }
}

/// How a provider reaches its server.
#[derive(Clone)]
enum Target {
    Command {
        command: McpCommand,
        environment: Option<crate::McpEnvironment>,
    },
    #[cfg(feature = "http")]
    Url {
        url: String,
        headers: crate::McpHeaders,
        timeout: Duration,
        legacy: bool,
    },
}

/// An MCP server's tools (RFC §21.2): Python's `MCPToolProvider`. Built
/// with [`new`](Self::new), [`from_command`](Self::from_command) or
/// [`from_url`](Self::from_url), it does nothing until the host
/// [`connect`](Self::connect)s it, Python's `async with`, which starts the
/// server, shakes hands and lists its tools; the host closes it
/// ([`close`](Self::close)), and dropping the last clone of a connected
/// provider stops a command's process group all the same. An AI channel
/// serves its tools through [`get_tools`](Self::get_tools) and
/// [`as_tool_handler`](Self::as_tool_handler), the tools as listed when it
/// connected; or, given the provider itself among its tools as a
/// [`roomkit_ai::ToolSource`], reads [`current_tools`](Self::current_tools)
/// at the start of each turn. Its close does not close the provider.
#[derive(Clone)]
pub struct McpToolProvider {
    inner: Arc<Inner>,
}

struct Inner {
    target: Target,
    tool_filter: Option<ToolFilter>,
    label: Option<String>,
    server: RwLock<Option<McpServer>>,
    discover: bool,
    protocol: Protocol,
    /// Who answers what the server asks before it gives a result.
    questions: Questions,
}

impl McpToolProvider {
    /// The server `command` runs, its tools listed over its standard input
    /// and output once connected: Python's `MCPToolProvider.from_command`.
    ///
    /// The program and its arguments are passed as a list, never through a
    /// shell. The server inherits only `HOME`, `LOGNAME`, `PATH`, `SHELL`,
    /// `TERM` and `USER` of the host's environment (on Windows, the
    /// variables a program needs to run), and the variables of
    /// [`env`](FromCommandOptions::env): pass what it needs, an API key
    /// say, there. On Unix it leads a process group of its own, stopped
    /// whole at the close, so that what it starts (the real server, behind
    /// `npx` or `uvx`) goes with it; in its own group it no longer receives
    /// a terminal's Ctrl+C, which a handler closing the provider covers.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::Configuration`] for a label that cannot name the
    /// server in an alias, a `protocol` neither `"auto"` nor `"legacy"`, or
    /// `client_extensions` that cannot be declared as given, and
    /// [`McpError::Command`] for an empty command. Other process options are
    /// checked when connecting, as in Python.
    pub fn from_command(
        command: impl Into<OsString>,
        options: FromCommandOptions,
    ) -> Result<Self, McpError> {
        Self::new(
            None,
            McpToolProviderOptions {
                transport: "stdio".to_owned(),
                command: Some(command.into()),
                args: options.args,
                env: options.env,
                cwd: options.cwd,
                tool_filter: options.tool_filter,
                label: options.label,
                connect_timeout: Some(options.connect_timeout),
                discover: options.discover,
                protocol: options.protocol,
                propagate_trace_context: options.propagate_trace_context,
                client_extensions: options.client_extensions,
                question_handler: options.question_handler,
                ..Default::default()
            },
        )
    }

    /// The server at `url`, over Streamable HTTP by default or legacy SSE:
    /// Python's `MCPToolProvider.from_url`.
    ///
    /// Its negotiation and tool discovery are bounded by `connect_timeout`
    /// (60 seconds), as a command's: past them, [`connect`](Self::connect)
    /// fails after HTTP workers drain. Streamable HTTP deletes its negotiated
    /// session; legacy SSE closes its reader and writer. Legacy SSE is
    /// deprecated by the MCP 2026-07-28 revision: building a provider on it
    /// logs a warning.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::Configuration`] for a label that cannot name the
    /// server in an alias, a `protocol` neither `"auto"` nor `"legacy"`, a
    /// URL that is no HTTP(S) endpoint or carries credentials or a fragment,
    /// a header that is invalid or the transport's own, and an extension
    /// whose identifier is not `<reverse-DNS prefix>/<name>` or whose
    /// settings are not an object.
    #[cfg(feature = "http")]
    pub fn from_url(url: &str, options: FromUrlOptions) -> Result<Self, McpError> {
        Self::new(
            Some(url),
            McpToolProviderOptions {
                transport: options.transport,
                headers: options.headers,
                tool_filter: options.tool_filter,
                label: options.label,
                connect_timeout: Some(options.connect_timeout),
                discover: options.discover,
                protocol: options.protocol,
                propagate_trace_context: options.propagate_trace_context,
                client_extensions: options.client_extensions,
                question_handler: options.question_handler,
                ..Default::default()
            },
        )
    }

    /// Python's common constructor, selecting stdio, Streamable HTTP or legacy
    /// SSE (RFC §21.2). Construction does no I/O and checks the label first.
    ///
    /// # Errors
    /// Returns the existing configuration/command refusal for unsupported or
    /// crossed transport options, a `protocol` neither `"auto"` nor
    /// `"legacy"`, a missing endpoint/command, invalid HTTP settings, or
    /// `client_extensions` that cannot be declared as given. HTTP transports
    /// require the `http` feature; stdio does not.
    pub fn new(url: Option<&str>, options: McpToolProviderOptions) -> Result<Self, McpError> {
        check_provider_label(options.label.as_deref())?;
        let (target, protocol) = construction::target(url, &options)?;
        // Python checks the extensions last, a copy kept (RFC §21.2).
        let protocol = protocol
            .declaring(construction::client_extensions(options.client_extensions)?)
            .answering(options.question_handler.is_some());
        let questions = Questions {
            server: construction::named(options.label.as_deref(), &target),
            handler: options.question_handler,
        };
        Ok(Self {
            inner: Arc::new(Inner {
                target,
                tool_filter: options.tool_filter,
                label: options.label,
                server: RwLock::new(None),
                discover: options.discover,
                protocol,
                questions,
            }),
        })
    }

    /// Connects the server: starts it, agrees on the MCP revision with it
    /// (its discovery, or the handshake) and lists its tools, Python's
    /// `__aenter__`. A provider closed connects again.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::AlreadyConnected`] for a provider connected
    /// already, and the [`McpError`] the start, the negotiation or the
    /// listing failed with.
    pub async fn connect(&self) -> Result<(), McpError> {
        self.connect_until(std::future::pending()).await
    }

    /// Connects the server, as [`connect`](Self::connect), unless
    /// `cancelled` ends first: what the connection started is then cleaned
    /// up before the call returns [`McpError::Cancelled`], a command's
    /// process stopped, HTTP workers ended and any Streamable HTTP session
    /// deleted. Where Python's cancelled
    /// task cleans up as it unwinds, a dropped Rust future cannot wait.
    ///
    /// # Errors
    ///
    /// As [`connect`](Self::connect), and [`McpError::Cancelled`].
    #[doc(hidden)]
    pub async fn connect_until(
        &self,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<(), McpError> {
        let mut held = self.inner.server.write().await;
        if held.as_ref().is_some_and(McpServer::is_connected) {
            return Err(McpError::AlreadyConnected);
        }
        let server = match &self.inner.target {
            Target::Command {
                command,
                environment,
            } => {
                let command = construction::command_at_entry(command, environment.as_ref());
                Box::pin(command.connect_until(
                    cancelled,
                    self.inner.tool_filter.clone(),
                    self.inner.discover,
                    self.inner.protocol.clone(),
                ))
                .await?
            }
            #[cfg(feature = "http")]
            Target::Url {
                url,
                headers,
                timeout,
                legacy,
            } => {
                let http = crate::http::McpHttp::configured(url, headers.get(), *timeout, *legacy)?;
                Box::pin(http.connect_until(
                    cancelled,
                    self.inner.tool_filter.clone(),
                    self.inner.discover,
                    self.inner.protocol.clone(),
                ))
                .await?
            }
        };
        *held = Some(server);
        Ok(())
    }

    /// Closes the server, Python's `__aexit__`: a command's process stops,
    /// within a grace of two seconds, as Python's SDK gives it, once the
    /// cancellations of the requests given up are written, five seconds at
    /// most (RFC §21.2). A provider never connected, or closed already, has
    /// nothing to close.
    pub async fn close(&self) {
        let server = self.inner.server.read().await.as_ref().cloned();
        if let Some(server) = server {
            server.close().await;
        }
    }

    /// Whether the server is connected: Python's `connected`.
    pub fn connected(&self) -> bool {
        self.server().is_some_and(|server| server.is_connected())
    }

    /// What the server published, when it connected, on how to use its
    /// tools, as it sent it: Python's `instructions`. Hand it to a
    /// channel's `server_instructions`, which sets it apart and bounds it,
    /// rather than into a prompt.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected.
    pub fn instructions(&self) -> Result<Option<String>, McpError> {
        let server = self.connected_server()?;
        Ok(server.instructions().map(str::to_owned))
    }

    /// The server's tools the filter admits, as the server names them:
    /// Python's `get_tools()`. Those a model may be offered: not a tool an
    /// MCP App alone calls (a `_meta.ui.visibility` naming no `"model"`),
    /// which [`tool_meta`](Self::tool_meta) still holds and
    /// [`call_tool`](Self::call_tool) still reaches.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected.
    pub fn get_tools(&self) -> Result<Vec<AiTool>, McpError> {
        Ok(self.catalogue(&self.connected_server()?))
    }

    /// The tools a model may be offered now, as [`get_tools`](Self::get_tools)
    /// gives them, the server's listing taken again first when the one held
    /// is stale (RFC §21.2): Python's `current_tools`, what a channel given
    /// the provider as a [`roomkit_ai::ToolSource`] reads at the start of
    /// each turn.
    ///
    /// A listing is stale once a change the server announced arrived
    /// (`notifications/tools/list_changed`), one arriving while it was read
    /// included, or, on MCP 2026-07-28, once its `ttlMs` elapsed. A `ttlMs`
    /// of 0 makes it stale as soon as it is taken, unless the provider was
    /// listening for the server's announcements when it took it and still
    /// is: with a server that declares `tools.listChanged` it opens a
    /// `subscriptions/listen` stream at its first read, which therefore
    /// lists once more (the listing taken at connect came before the
    /// stream), then lists again on an announcement alone. A stream lost is
    /// opened again at the next read, which lists again; a stream the server
    /// refuses, ends, leaves unacknowledged within `connect_timeout` or
    /// acknowledges without the tools' changes is not asked for again, the
    /// listing then read by its time. On an earlier revision a listing stays
    /// as taken until the server announces a change. A listing taken again
    /// is bounded by `connect_timeout`; one that fails keeps the tools held,
    /// with a warning, and is tried again at the next read: a server gone
    /// since it connected leaves the tools held, as MCP lets a client serve
    /// a stale response on a server's downtime. With `discover` false there
    /// are none. The stream closes with the provider, before its connection.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider never connected, or
    /// closed.
    pub async fn current_tools(&self) -> Result<Vec<AiTool>, McpError> {
        // Not `connected_server`: a server gone keeps the listing held,
        // where Python's provider stays connected until its exit.
        let server = self
            .server()
            .filter(|server| !server.is_closed())
            .ok_or(McpError::NotConnected)?;
        if !self.inner.discover {
            return Ok(Vec::new());
        }
        server.refresh().await;
        Ok(self.catalogue(&server))
    }

    /// The names of [`get_tools`](Self::get_tools): Python's `tool_names`.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected.
    pub fn tool_names(&self) -> Result<Vec<String>, McpError> {
        let tools = self.get_tools()?;
        Ok(tools.into_iter().map(|tool| tool.name).collect())
    }

    /// The handler serving the provider's tools, for an AI channel's
    /// `tool_handler`: Python's `as_tool_handler()`.
    ///
    /// It has no bound of its own: a channel bounds each call
    /// (`tool_timeouts`, 30 seconds by default for an AI channel). Code that
    /// calls it outside a channel bounds it itself.
    ///
    /// An MCP alias `mcp__<server>__<tool>` runs `<tool>`. A provider with
    /// a label serves only the aliases naming it, and declines one naming
    /// another server ([`ToolError::UnservedToolCall`]), for the next
    /// handler of a channel's chain; one without serves an alias whatever
    /// server it names. A labelled provider declines a bare name when the
    /// turn's tool policy names its server to keep it out (a deny pattern
    /// covering its alias `mcp__<label>__<tool>`, or allow patterns naming
    /// aliases of which none covers it), so a bare name runs on the first
    /// server of the chain the policy does not keep out (RFC §21.2).
    /// With `gate_discovery`, it declines a tool its
    /// connection did not list; with or without, a name the listing gives
    /// its MCP App alone (a `_meta.ui.visibility` naming no `"model"`),
    /// whatever the filter says, unless the model is offered the definition
    /// of it the listing kept: the host relays the app's calls with
    /// [`call_tool`](Self::call_tool). A result that says `isError` is a
    /// failed call ([`ToolError::Failed`]) whose words the model reads.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected.
    pub fn as_tool_handler(&self, options: AsToolHandlerOptions) -> Result<ToolHandler, McpError> {
        self.connected_server()?;
        let provider = self.clone();
        Ok(ToolHandler::new(move |name, arguments| {
            let provider = provider.clone();
            async move { provider.serve(&name, arguments, options).await }
        }))
    }

    /// Calls the tool `name`, as the server names it, with `arguments`,
    /// within `options.timeout`, and answers its result: Python's
    /// `call_tool_result`, for a host relaying it (an MCP App's frame
    /// calling its server). The result is what Python's SDK models of the
    /// server's (`CallToolResult`), as JSON: `_meta`, `content`,
    /// `structuredContent`, `isError` and `resultType`, a member the server
    /// left out at the model's default (`null`, `false`, `"complete"`) and
    /// one the model does not have left out; each part of `content` with the
    /// members its kind has, the same way (HITL 9727e774).
    ///
    /// A failure is the result's `isError`, not an error:
    /// [`call_tool`](Self::call_tool) renders it into its error envelope,
    /// the tool handler fails the call ([`ToolError::Failed`]). A
    /// successful result's structured content is published to the tool
    /// call in progress, when there is one (the model's own calls).
    ///
    /// Like [`call_tool`](Self::call_tool), it calls any tool the server
    /// has: the filter shapes what is offered to a model, not what the host
    /// may call (an app-only tool the frame calls, say); the host
    /// authorizes the call. A successful result of a tool listed with an
    /// output schema is checked against it (RFC §21.2, RK-21.2-062); a tool
    /// the listing did not name is called as it is, since no call lists the
    /// server's tools, and a provider connected without discovery checks
    /// none.
    ///
    /// A server of MCP 2026-07-28 may ask something before it gives the
    /// result: the provider's `question_handler` answers, and the call is
    /// made again with its answers, ten times at most. `options.timeout`
    /// bounds the server's time, from the call or from the last answer, not
    /// the handler's. An answer that breaks its form is not sent.
    ///
    /// Such a server may also give a task for the call: the call goes on until
    /// the task ends, the server asked where it stands at the interval it
    /// gives, and returns the result the task ends with. `options.timeout`
    /// covers it: give more to a tool that takes long. A question of the task
    /// goes to `question_handler` too. A call that ends before its task (its
    /// bound, a future dropped, a question not answered) has the server told
    /// to cancel it.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected,
    /// [`McpError::Call`] when the server answers with an error, the task it
    /// gives fails or the connection does, [`McpError::CallTimeout`] past the
    /// bound, [`McpError::InputRequired`], [`McpError::AnswerRefused`] or
    /// [`McpError::QuestionHandler`] when what the server asks first gets no
    /// answer, [`McpError::Task`] when the server cancelled the task or gives a
    /// wrong one, and [`McpError::OutputSchema`] for a successful result that
    /// carries no structured content or breaks the output schema its tool was
    /// listed with, or when that schema is invalid.
    pub async fn call_tool_result(
        &self,
        name: &str,
        arguments: Metadata,
        options: CallToolResultOptions,
    ) -> Result<Metadata, McpError> {
        let result = self.call_result(name, arguments, options.timeout).await?;
        Ok(crate::tool_result::modelled(&result))
    }

    /// Calls the tool `name`, as the server names it, with `arguments`,
    /// within `options.timeout`: Python's `call_tool`. It calls any tool
    /// the server has: the filter shapes what is offered to a model, not
    /// what the host may call.
    ///
    /// Answers the result's text: one text part as itself, several as a
    /// JSON array, a note for what is not text; a result that says
    /// `isError` answers `{"error": "<its words>"}`. A successful result is
    /// checked, what the server asks first answered and the task it gives
    /// followed, as [`call_tool_result`](Self::call_tool_result) does.
    ///
    /// # Errors
    ///
    /// Returns [`McpError::NotConnected`] for a provider not connected,
    /// [`McpError::Call`] when the server answers with an error or the
    /// connection fails, [`McpError::CallTimeout`] past the bound, and the
    /// others as [`call_tool_result`](Self::call_tool_result) returns them.
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: Metadata,
        options: CallToolOptions,
    ) -> Result<String, McpError> {
        let result = self.call_result(name, arguments, options.timeout).await?;
        Ok(results::text(&result))
    }

    /// The same provider, its command's server given `grace` to exit at its
    /// close, where Python's SDK gives two seconds: for a test, which does
    /// not wait the seconds. Before it is connected only.
    #[doc(hidden)]
    #[must_use]
    pub fn with_close_grace(self, grace: Duration) -> Self {
        self.retargeted(|target| match target {
            Target::Command {
                command,
                environment,
            } => Target::Command {
                command: command.close_grace(grace),
                environment,
            },
            #[cfg(feature = "http")]
            other @ Target::Url { .. } => other,
        })
    }

    /// The same provider, its connection bounded by `bound`, where a
    /// command's and an HTTP server's take 60 seconds: for a test. Before it
    /// is connected only.
    #[doc(hidden)]
    #[must_use]
    pub fn with_connect_timeout(self, bound: Duration) -> Self {
        self.retargeted(|target| match target {
            Target::Command {
                command,
                environment,
            } => Target::Command {
                command: command.connect_timeout(bound),
                environment,
            },
            #[cfg(feature = "http")]
            Target::Url {
                url,
                headers,
                legacy,
                ..
            } => Target::Url {
                url,
                headers,
                timeout: bound,
                legacy,
            },
        })
    }

    /// Whether the listing held is stale (RFC §21.2): for a test that
    /// waits for what the server sent on its own stream.
    #[doc(hidden)]
    pub fn listing_is_stale(&self) -> bool {
        self.server()
            .is_some_and(|server| server.listing_is_stale())
    }

    /// The server's process id, while it runs: for a test of its lifetime.
    #[doc(hidden)]
    pub fn process_id(&self) -> Option<u32> {
        self.server().and_then(|server| server.process_id())
    }

    /// The same provider, its target changed by `change`.
    fn retargeted(self, change: impl FnOnce(Target) -> Target) -> Self {
        let Ok(inner) = Arc::try_unwrap(self.inner) else {
            unreachable_clone()
        };
        let Inner {
            target,
            tool_filter,
            label,
            server,
            discover,
            protocol,
            questions,
        } = inner;
        Self {
            inner: Arc::new(Inner {
                target: change(target),
                tool_filter,
                label,
                server,
                discover,
                protocol,
                questions,
            }),
        }
    }

    /// A call of `name` as the handler serves it (Python's `_handler`).
    async fn serve(
        &self,
        name: &str,
        arguments: Metadata,
        options: AsToolHandlerOptions,
    ) -> Result<ToolResult, ToolError> {
        if let (Some(server), Some(label)) = (alias_server(name), &self.inner.label)
            && server != label
        {
            return Err(ToolError::unserved(format!(
                "tool {} names another server",
                python_repr(name)
            )));
        }
        let lookup = served_tool_name(name);
        if self.server().is_some_and(|server| server.app_only(lookup)) && !self.listed(lookup) {
            // MCP Apps: the host relays the app's calls, never the model's.
            return Err(ToolError::unserved(format!(
                "tool {} is its MCP App's alone",
                python_repr(name)
            )));
        }
        if options.gate_discovery && !self.listed(lookup) {
            return Err(ToolError::unserved(format!(
                "tool {} is not served here",
                python_repr(name)
            )));
        }
        if let (None, Some(label)) = (alias_server(name), &self.inner.label)
            && !turn_admits_alias(&format!("mcp__{label}__{lookup}"))
        {
            return Err(ToolError::unserved(format!(
                "tool {} is refused on this server",
                python_repr(name)
            )));
        }
        // No bound of its own: the channel's for this tool is the one the
        // host sets, shorter or longer (RFC §21.6).
        let result = self
            .call_result(lookup, arguments, Duration::MAX)
            .await
            .map_err(|error| raised(&error))?;
        results::read(lookup, &result)
    }

    /// Who answers what the server asks before it gives a result.
    pub(crate) fn questions(&self) -> &Questions {
        &self.inner.questions
    }

    /// The server's result of a call of `name`, what it asks first answered
    /// and the task it gives followed to its end, its own time bounded by
    /// `timeout`.
    async fn call_result(
        &self,
        name: &str,
        arguments: Metadata,
        timeout: Duration,
    ) -> Result<CallToolResult, McpError> {
        let server = self.connected_server()?;
        let late = || McpError::CallTimeout {
            tool: name.to_owned(),
            after: timeout,
        };
        let call = |retry, left| {
            let arguments = arguments.clone();
            async move {
                // It may have closed while the host was asked.
                let server = self.connected_server()?;
                within(server.call(name, arguments, retry), left, late).await
            }
        };
        let subject = Subject::Tool(name.to_owned());
        let questions = self.questions();
        let mut time = ServerTime::new(timeout);
        let result = match questions.settled(call, &subject, &mut time).await? {
            Called::Result(result) => *result,
            Called::Task { server, given } => {
                server
                    .task_s_result(given, questions, &subject, &mut time)
                    .await?
            }
        };
        checked(&server, name, &result).await?;
        crate::structured::publish(&result);
        Ok(result)
    }

    /// Whether the connection listed `name` and the filter admits it, the
    /// listing kept after a close, as Python keeps its tools.
    fn listed(&self, name: &str) -> bool {
        self.server()
            .is_some_and(|server| self.catalogue(&server).iter().any(|tool| tool.name == name))
    }

    /// The tools `server` listed that the filter admits.
    fn catalogue(&self, server: &McpServer) -> Vec<AiTool> {
        server
            .listed()
            .into_iter()
            .filter(|tool| self.admits(&tool.name))
            .collect()
    }

    /// The server, while it is connected.
    pub(crate) fn connected_server(&self) -> Result<McpServer, McpError> {
        self.server()
            .filter(McpServer::is_connected)
            .ok_or(McpError::NotConnected)
    }

    /// The server last connected, when there is one.
    fn server(&self) -> Option<McpServer> {
        self.inner
            .server
            .try_read()
            .ok()
            .and_then(|held| held.as_ref().cloned())
    }

    /// Whether the filter admits the tool `name`.
    fn admits(&self, name: &str) -> bool {
        self.inner
            .tool_filter
            .as_ref()
            .is_none_or(|filter| filter(name))
    }
}

/// What `exchange`, one request and its answer, gives within `left`; `late`
/// past it. With no time at all it never starts: neither the request nor its
/// cancellation goes out, as with Python's provider.
pub(crate) async fn within<T>(
    exchange: impl Future<Output = Result<T, McpError>>,
    left: Duration,
    late: impl FnOnce() -> McpError,
) -> Result<T, McpError> {
    if left.is_zero() {
        return Err(late());
    }
    match tokio::time::timeout(left, exchange).await {
        Ok(answered) => answered,
        Err(_elapsed) => Err(late()),
    }
}

/// Checks `result`, the server's answer to a call of `name`, against the
/// output schema the listing `server` holds gave the tool, when it gave
/// one and the result is a success (RFC §21.2, RK-21.2-030): Python's
/// `check_structured_content`, the schema read once per listing, on a
/// thread of its own.
async fn checked(server: &McpServer, name: &str, result: &CallToolResult) -> Result<(), McpError> {
    if result.is_error == Some(true) {
        return Ok(());
    }
    let Some(schema) = server.output_schema(name) else {
        return Ok(());
    };
    schema
        .check(name, result.structured_content.as_ref())
        .await
        .map_err(|message| McpError::OutputSchema {
            message: bounded_message(&message),
        })
}

/// `error` as the tool handler raises it, of the kind Python's raises:
/// `RuntimeError` for a provider not connected, a server's question not
/// answered or an output schema broken, `TimeoutError` past the bound, the
/// question handler's own as it is, the SDK's `McpError` otherwise.
fn raised(error: &McpError) -> ToolError {
    let kind = match error {
        McpError::QuestionHandler(raised) => return raised.clone(),
        McpError::NotConnected
        | McpError::AlreadyConnected
        | McpError::OutputSchema { .. }
        | McpError::InputRequired { .. }
        | McpError::AnswerRefused { .. }
        | McpError::Task { .. } => "RuntimeError",
        McpError::CallTimeout { .. } => "TimeoutError",
        McpError::Validation { .. } => "ValidationError",
        McpError::Call { .. }
        | McpError::Http { .. }
        | McpError::Configuration { .. }
        | McpError::Cancelled
        | McpError::Command { .. }
        | McpError::Spawn { .. }
        | McpError::Handshake { .. }
        | McpError::Listing { .. }
        | McpError::Timeout { .. } => "McpError",
    };
    ToolError::raised_as(kind, error.to_string())
}

impl fmt::Debug for McpToolProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpToolProvider")
            .field("label", &self.inner.label)
            .field("connected", &self.connected())
            .finish_non_exhaustive()
    }
}

/// A provider cloned before a test hook changes it: a test's mistake.
#[expect(clippy::panic, reason = "a hidden test hook, misused only by a test")]
fn unreachable_clone() -> ! {
    panic!("a test hook changes the provider before it is cloned")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A command's arguments and its variables' values may hold secrets:
    /// the options' Debug shows neither.
    #[test]
    fn the_command_options_debug_shows_no_secret() {
        let options = FromCommandOptions {
            args: vec!["--token".into(), "s3cret".into()],
            env: Some(std::collections::BTreeMap::from([("API_KEY".into(), "k3y".into())]).into()),
            ..FromCommandOptions::default()
        };
        let shown = format!("{options:?}");
        assert!(
            !shown.contains("s3cret") && !shown.contains("k3y"),
            "{shown}"
        );
    }
}
