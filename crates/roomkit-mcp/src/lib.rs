//! The tools of MCP servers for a RoomKit AI channel, over stdio or the
//! optional `http` feature for Streamable HTTP or legacy SSE (RFC §21.2), in the Python
//! implementation's shape.
//!
//! - [`McpToolProvider`]: Python's `MCPToolProvider`, a server the host
//!   connects and closes. [`from_command`](McpToolProvider::from_command)
//!   starts a program with its arguments as a list, never through a shell,
//!   with an environment of its own; [`from_url`](McpToolProvider::from_url)
//!   (feature `http`) reaches a remote endpoint, with explicit headers,
//!   a bounded start, and a host-selected HTTP transport. Streamable HTTP
//!   accepts JSON or SSE responses and deletes its session at close; legacy
//!   SSE keeps a GET reader and sends messages to its announced POST address.
//!   Its TCP/TLS connects and complete writes each have five seconds; reads
//!   have 300 seconds between progress, separately from opening/call bounds.
//!   Deprecated by the MCP 2026-07-28 revision, it warns at construction and
//!   reads an SSE event of 1 MiB at most.
//!   [`new`](McpToolProvider::new) accepts either transport or stdio.
//! - A connection agrees on the MCP revision with its server: with
//!   [`protocol`](FromCommandOptions::protocol) `"auto"` (the default) it
//!   probes MCP 2026-07-28's discovery over stdio and Streamable HTTP, and
//!   speaks that revision with a server that answers it, the `initialize`
//!   handshake of the earlier ones with any other; `"legacy"` and legacy SSE
//!   go straight to the handshake.
//! - A channel serves its tools through
//!   [`get_tools`](McpToolProvider::get_tools) and
//!   [`as_tool_handler`](McpToolProvider::as_tool_handler); its
//!   [`label`](FromCommandOptions::label) is the `<server>` of the MCP
//!   aliases `mcp__<server>__<tool>` its handler serves. The channel's tool
//!   policy governs its tools as any other, the alias and the tool it runs
//!   both (RFC §21.1).
//! - Given among a channel's tools as a [`roomkit_ai::ToolSource`]
//!   (`ToolEntry::Source`), a provider is read at the start of each turn,
//!   [`current_tools`](McpToolProvider::current_tools): it lists its
//!   server's tools again when the listing held is stale (its `ttlMs`
//!   elapsed, or a change the server announced), so a tool the server adds
//!   is offered from the next turn on (RFC §21.2).
//! - A tool listed with an output schema has each successful result's
//!   structured content checked against it, whichever way it is called
//!   (RFC §21.2): the model's call through the handler,
//!   [`call_tool`](McpToolProvider::call_tool), or
//!   [`call_tool_result`](McpToolProvider::call_tool_result), which answers
//!   the result itself for a host relaying it (an MCP App's frame). A result
//!   that breaks the schema, or carries no structured content, fails the
//!   call ([`McpError::OutputSchema`]). Three readings are left to the
//!   schema engine and may differ from the reference implementation's (RFC
//!   RK-21.2-062): a format the Draft 4 to 7 meta-schemas give `$id` or a
//!   nested `$schema`, a subschema or an embedded resource naming another
//!   dialect than the root's, and whether a document not held is reached
//!   under `not`, `anyOf` or `contains`.
//! - A server of MCP 2026-07-28 may ask something before it gives a tool
//!   call's or a resource read's result: a form to fill in, a page to open.
//!   The provider's [`question_handler`](FromCommandOptions::question_handler)
//!   answers ([`McpQuestion`], [`McpAnswer`]), and the request is made again
//!   with its answers (RFC §21.2). Without one, the client declares that no
//!   one answers, and a server that asks all the same fails the call.
//! - Such a server may run a long tool call as a task: the provider follows it
//!   to its result, and has the server told to cancel it when the call ends
//!   first (RFC §21.2). A model's call lasts as long as its channel lets it
//!   (`tool_timeouts`), and the provider adds no bound of its own.
//!
//! A server's process stops, with the processes it started (its process
//! group, on Unix), when the host closes the provider, or when the last
//! handle on it is dropped; neither the channel's close nor the kit's
//! closes it. A connection that fails part-way releases it before the
//! error is returned. What a server sends is bounded: its messages, its
//! listing, its tools' names and descriptions, a call's result.
//!
//! ```no_run
//! use roomkit::RoomKit;
//! use roomkit::model::ChannelId;
//! use roomkit_ai::{AiChannel, AiChannelOptions, MockAiProvider, MockAiProviderOptions, ToolEntry};
//! use roomkit_mcp::{AsToolHandlerOptions, FromCommandOptions, McpToolProvider};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let options = FromCommandOptions {
//!     args: ["-y", "@modelcontextprotocol/server-filesystem", "/srv/shop"]
//!         .map(Into::into)
//!         .into(),
//!     label: Some("files".into()),
//!     ..FromCommandOptions::default()
//! };
//! let files = McpToolProvider::from_command("npx", options)?;
//! files.connect().await?;
//! let model = MockAiProvider::new(MockAiProviderOptions::default());
//! let options = AiChannelOptions {
//!     tools: files.get_tools()?.into_iter().map(ToolEntry::from).collect(),
//!     tool_handler: Some(files.as_tool_handler(AsToolHandlerOptions::default())?),
//!     server_instructions: vec![("files".into(), files.instructions()?)],
//!     ..AiChannelOptions::default()
//! };
//! let agent = AiChannel::new(ChannelId::new("assistant")?, model, options)?;
//! let kit = RoomKit::new(Default::default());
//! kit.register_channel(agent)?;
//! // ...
//! kit.close().await?;
//! files.close().await; // the server's process stops
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "http")]
mod http;

mod bounded;
mod command;
mod error;
mod freshness;
mod group;
mod host;
mod listing;
mod maps;
mod negotiation;
mod output_schema;
mod param_headers;
mod process;
mod protocol;
mod provider;
mod questions;
mod raw;
mod raw_stdio;
mod resources;
mod results;
mod server;
mod skills;
mod source;
mod structured;
mod tasks;
mod texts;
mod tool_dicts;
mod tool_result;
mod trace;
mod wire;

pub use self::error::McpError;
pub use self::maps::{McpEnvironment, McpHeaders};
#[cfg(feature = "http")]
pub use self::provider::FromUrlOptions;
pub use self::provider::{
    AsToolHandlerOptions, CallToolOptions, CallToolResultOptions, FromCommandOptions,
    McpToolProvider, McpToolProviderOptions,
};

pub use self::host::{ReadResourceOptions, RequestOptions};
pub use self::questions::{McpAnswer, McpAnswerAction, McpQuestion, McpQuestionHandler};
