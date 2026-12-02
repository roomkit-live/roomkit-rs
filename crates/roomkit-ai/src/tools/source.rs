//! The tools a channel reads again at the start of each turn (RFC §21.2):
//! Python's `ToolSource` protocol, and the host's tools as a channel was
//! given them, definitions and tool sources in their order (Python's
//! `channels/_tool_sources.py`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use roomkit::ChannelError;

use super::handler::serving;
use super::{AiTool, AiToolHandle, DynToolset, ToolHandler};
use crate::error::AiError;
use crate::stream::join_all;

/// Tools a channel reads again at the start of each turn (RFC §21.2):
/// Python's `ToolSource` protocol.
///
/// Given among a channel's tools ([`ToolEntry::Source`](super::ToolEntry::Source)),
/// a source is asked for its tools as the turn starts,
/// [`current_tools`](Self::current_tools), and the calls of those tools go
/// to its [`as_tool_handler`](Self::as_tool_handler). roomkit-mcp's
/// `McpToolProvider` is one: it lists its server's tools again when the
/// listing it holds is stale, so a tool the server adds is offered from
/// the next turn on.
///
/// Its tools are the turn's: a tool under a name the channel serves itself,
/// or one given twice, is left out of the turn with a warning, as are the
/// tools a turn brings (RFC §21.1). The source whose definition the turn
/// kept serves the calls of that name, through its own handler, before any
/// handler the host gave, the channel's or a turn's. A source whose
/// [`current_tools`](Self::current_tools) fails gives the turn none of its
/// tools, with a warning naming its place in the channel's tools.
///
/// ```
/// use std::future::{Future, ready};
/// use std::pin::Pin;
///
/// use roomkit::ChannelError;
/// use roomkit_ai::{AiTool, ToolHandler, ToolResult, ToolSource};
///
/// /// The tools of a catalogue that may change between turns.
/// struct Catalogue;
///
/// impl ToolSource for Catalogue {
///     fn current_tools(
///         &self,
///     ) -> Pin<Box<dyn Future<Output = Result<Vec<AiTool>, ChannelError>> + Send + '_>> {
///         Box::pin(async { Ok(vec![AiTool::new("lookup", "Looks an order up")?]) })
///     }
///
///     fn as_tool_handler(&self) -> Result<ToolHandler, ChannelError> {
///         Ok(ToolHandler::new(|name, _arguments| {
///             ready(Ok(ToolResult::Text(format!("{name} ran"))))
///         }))
///     }
/// }
/// ```
pub trait ToolSource: Send + Sync + 'static {
    /// The tools to offer the turn starting now: Python's `current_tools`.
    ///
    /// # Errors
    ///
    /// What the source failed with: the turn then declares none of its
    /// tools, and goes on with the others.
    fn current_tools(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AiTool>, ChannelError>> + Send + '_>>;

    /// The handler that serves the calls of the tools it gives: Python's
    /// `as_tool_handler`, asked once, when the channel is built.
    ///
    /// # Errors
    ///
    /// What the source failed with, which fails the channel's construction.
    fn as_tool_handler(&self) -> Result<ToolHandler, ChannelError>;
}

/// One of the host's tools, as the channel was given it.
#[derive(Clone)]
enum HostEntry {
    /// A definition, read from its handle as each turn starts.
    Definition(AiToolHandle),
    /// A tool source, its place among the channel's tools, and the toolset
    /// serving the names it gives.
    Source {
        source: Arc<dyn ToolSource>,
        position: usize,
        served: Arc<dyn DynToolset>,
    },
}

/// The host's tools in the order given: each a definition, or a source
/// (Python's `HostTools`).
#[derive(Clone, Default)]
pub(crate) struct HostTools {
    pub(crate) composed: Option<ToolHandler>,
    entries: Vec<HostEntry>,
    channel: String,
}

impl std::fmt::Debug for HostTools {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HostTools")
            .field("entries", &self.entries.len())
            .finish_non_exhaustive()
    }
}

/// The host's tools for one turn: each in order, with the index among
/// `sources` of the source that gave it; and the toolset of each source
/// read, which serves the names the turn declares from it.
#[derive(Default)]
pub(crate) struct TurnHostTools {
    pub(crate) tools: Vec<(AiTool, Option<usize>)>,
    pub(crate) sources: Vec<Arc<dyn DynToolset>>,
}

/// One of the host's tools as given to the channel: a definition's place
/// among the definitions, or a source at its place in `tools`.
pub(crate) enum Given {
    Definition,
    Source(usize, Arc<dyn ToolSource>),
}

impl HostTools {
    /// The host's tools of `channel`, in the order `given` says: each
    /// definition's handle taken in turn from `definitions`, each source's
    /// handler asked for now, as Python's constructor asks for it.
    ///
    /// # Errors
    ///
    /// [`AiError::ToolSourceHandler`] for a source that gives no handler.
    pub(crate) fn new(
        channel: &str,
        given: Vec<Given>,
        definitions: &[AiToolHandle],
        composed: Option<ToolHandler>,
    ) -> Result<Self, AiError> {
        let mut kept = definitions.iter();
        let mut entries = Vec::with_capacity(given.len());
        for entry in given {
            match entry {
                Given::Definition => {
                    if let Some(handle) = kept.next() {
                        entries.push(HostEntry::Definition(handle.clone()));
                    }
                }
                Given::Source(position, source) => {
                    let handler =
                        source
                            .as_tool_handler()
                            .map_err(|error| AiError::ToolSourceHandler {
                                reason: error.to_string(),
                            })?;
                    entries.push(HostEntry::Source {
                        source,
                        position,
                        served: serving(handler),
                    });
                }
            }
        }
        Ok(Self {
            composed,
            entries,
            channel: channel.to_owned(),
        })
    }

    /// The handles of the host's definitions, in the order given.
    pub(crate) fn handles(&self) -> Vec<AiToolHandle> {
        self.entries
            .iter()
            .filter_map(|entry| match entry {
                HostEntry::Definition(handle) => Some(handle.clone()),
                HostEntry::Source { .. } => None,
            })
            .collect()
    }

    /// Whether the host gave a tool source.
    pub(crate) fn has_sources(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| matches!(entry, HostEntry::Source { .. }))
    }

    /// The host's definitions alone, no source read: what the channel
    /// serves outside a turn.
    pub(crate) fn definitions(&self) -> TurnHostTools {
        let tools = self
            .entries
            .iter()
            .filter_map(|entry| match entry {
                HostEntry::Definition(handle) => Some((handle.get(), None)),
                HostEntry::Source { .. } => None,
            })
            .collect();
        TurnHostTools {
            tools,
            sources: Vec::new(),
        }
    }

    /// The host's tools for the turn starting now: each source read, at
    /// once, its tools where it stands. A source that fails to answer gives
    /// none, with a warning: the turn goes on with the others.
    pub(crate) async fn for_turn(&self) -> TurnHostTools {
        if !self.has_sources() {
            return self.definitions();
        }
        let reads = join_all(
            self.entries
                .iter()
                .filter_map(|entry| match entry {
                    HostEntry::Source { source, .. } => Some(source.current_tools()),
                    HostEntry::Definition(_) => None,
                })
                .collect(),
        )
        .await;
        let mut reads = reads.into_iter();
        let mut turn = TurnHostTools::default();
        for entry in &self.entries {
            match entry {
                HostEntry::Definition(handle) => turn.tools.push((handle.get(), None)),
                HostEntry::Source {
                    position, served, ..
                } => match reads.next() {
                    Some(Ok(tools)) => {
                        let at = turn.sources.len();
                        turn.sources.push(Arc::clone(served));
                        turn.tools
                            .extend(tools.into_iter().map(|tool| (tool, Some(at))));
                    }
                    Some(Err(error)) => tracing::warn!(
                        target: "roomkit::ai",
                        channel = %self.channel,
                        position,
                        error = %error,
                        "Channel {}: the tool source at tools[{position}] gave no tools for the turn ({error})",
                        self.channel
                    ),
                    None => {}
                },
            }
        }
        turn
    }
}
