//! Tool Search (RFC §6.4, §21.1): past a threshold, an agent declares a few
//! tools and hides the rest of its catalogue behind `find_tools` and
//! `list_tools`, which it serves itself: a tool `find_tools` names enters the
//! declaration of the next round, and of the room's later turns.
//!
//! - this module: whether a turn hides its catalogue, and what it keeps
//!   declared, Python's `should_activate_tool_search` and the rest of
//!   `_collapse_behind_tool_search`;
//! - `catalogue`: the search and its answers (`_tool_search.py`);
//! - `turn`: the turn's reveal window, and the two tools it serves
//!   (`_ai_tools.py`, `_ai_policy.py`);
//! - `texts`: its words (`_tool_search_constants.py`).
//!
//! A `RealtimeVoiceChannel`'s Tool Search comes with voice.

mod catalogue;
#[doc(hidden)]
pub mod discovery;
mod texts;
mod turn;

use std::collections::HashSet;
use std::sync::Arc;

use roomkit::model::RoomId;

pub use self::texts::{TOOL_FIND_TOOLS, TOOL_LIST_TOOLS, TOOL_SEARCH_INFRA_TOOL_NAMES};
pub(crate) use self::texts::{TOOL_SEARCH_PREAMBLE, search_tool_defs};
pub(crate) use self::turn::TurnSearch;
use crate::error::AiError;
use crate::memory::estimate_tool_tokens;
use crate::provider::{ProviderError, ProviderErrorOptions};
use crate::tool_usage::ToolUsageMemory;
use crate::tools::AiTool;
use crate::tools::toolbox::Toolbox;

/// The tool count past which a catalogue is hidden when the model's window is
/// unknown, and the most matches a search returns. Python's
/// `DEFAULT_TOOL_SEARCH_THRESHOLD`.
pub(crate) const DEFAULT_TOOL_SEARCH_THRESHOLD: usize = 20;

/// The share of the model's window, in percent, past which a catalogue is
/// hidden. Python's `DEFAULT_TOOL_SEARCH_THRESHOLD_PCT`.
pub(crate) const DEFAULT_TOOL_SEARCH_THRESHOLD_PCT: f64 = 10.0;

/// The schema tokens past which a catalogue is hidden whatever the window: a
/// large catalogue re-sent at every round costs more than a round of discovery.
/// Python's `DEFAULT_TOOL_SEARCH_THRESHOLD_TOKENS`.
pub(crate) const DEFAULT_TOOL_SEARCH_THRESHOLD_TOKENS: u64 = 8000;

/// What decides a turn's Tool Search: the channel's `tool_search*` options.
#[derive(Clone, Debug)]
pub(crate) struct ToolSearch {
    mode: Option<bool>,
    pinned: HashSet<String>,
    threshold: usize,
    threshold_pct: f64,
    miss_hint: Option<String>,
    threshold_tokens: Option<u64>,
}

impl ToolSearch {
    /// The channel's `tool_search*` options as it holds them, its thresholds
    /// the tool count, the share of the window and the token cap.
    ///
    /// # Errors
    ///
    /// [`AiError::ToolSearchThresholdTokens`] for a token cap of zero, as
    /// Python's `checked_threshold_tokens` raises `ValueError`.
    pub(crate) fn checked(
        mode: Option<bool>,
        pinned: Vec<String>,
        (threshold, threshold_pct, threshold_tokens): (usize, f64, Option<u64>),
        miss_hint: Option<String>,
    ) -> Result<Self, AiError> {
        if threshold_tokens == Some(0) {
            return Err(AiError::ToolSearchThresholdTokens);
        }
        Ok(Self {
            mode,
            pinned: pinned.into_iter().collect(),
            threshold,
            threshold_pct,
            miss_hint,
            threshold_tokens,
        })
    }

    /// The tools the host pins, which Tool Search never hides.
    pub(crate) fn pinned(&self) -> &HashSet<String> {
        &self.pinned
    }

    /// Whether the channel may serve the discovery tools, whose names no host
    /// tool may then take (RFC §21.1): unless `tool_search` is `Some(false)`.
    pub(crate) fn reserves_names(&self) -> bool {
        self.mode != Some(false)
    }

    /// The Tool Search of a turn on `toolbox`, on a model of `window` tokens
    /// whose provider accepts the tools of `limit` in one request, in `room`,
    /// active when it hides the catalogue. A turn that stands alone reads
    /// none of the room's memory of the tools it used (RFC §10.1.1).
    pub(crate) fn open(
        self: &Arc<Self>,
        toolbox: &Toolbox,
        (window, limit): (Option<u64>, &ToolLimit),
        room: &RoomId,
        (memory, stands_alone): (&Arc<ToolUsageMemory>, bool),
    ) -> Arc<TurnSearch> {
        let active = self.activates(&toolbox.deferrable(), window, limit);
        let mut never = toolbox.never_hidden();
        never.extend(TOOL_SEARCH_INFRA_TOOL_NAMES.map(str::to_owned));
        // The re-read of stored results, the agent's own: listed once a round
        // declares it, never named by `find_tools` (Python's
        // `ToolTraits(deferrable=False)` of `read_stored_result`).
        never.extend(toolbox.reread().map(|tool| tool.name.clone()));
        let mut sticky = HashSet::new();
        if active {
            let names = toolbox.names();
            let held = names
                .iter()
                .filter(|name| never.contains(*name) || self.pinned.contains(*name));
            tracing::info!(
                target: "roomkit::ai",
                deferred = names.len(),
                pinned = held.count(),
                window = window
                    .filter(|window| *window != 0)
                    .map_or_else(|| "unknown".to_owned(), |window| window.to_string()),
                "Tool Search active: tools deferred behind find_tools/list_tools"
            );
            if !stands_alone {
                sticky.extend(
                    memory
                        .tool_names(room)
                        .into_iter()
                        .filter(|name| names.contains(name)),
                );
            }
        }
        Arc::new(TurnSearch::new(
            Arc::clone(self),
            (room.clone(), Arc::clone(memory)),
            active,
            (never, sticky),
        ))
    }

    /// Whether a turn hides its catalogue: as its settings decide
    /// ([`hides`](Self::hides)), or because its tools pass the most its
    /// provider accepts in one request, whatever they say (RFC §6.4). Warns
    /// when the maximum alone turns it on.
    fn activates(&self, catalogue: &[&AiTool], window: Option<u64>, limit: &ToolLimit) -> bool {
        let by_settings = self.hides(catalogue, window);
        if !limit.passed() {
            return by_settings;
        }
        if !by_settings {
            tracing::warn!(
                target: "roomkit::ai",
                declared = limit.declared,
                max_tools = limit.max_tools,
                provider = %limit.provider,
                "Tool Search on for this turn: its tools pass the most its provider accepts in one request"
            );
        }
        true
    }

    /// Whether a catalogue of `catalogue`, what Tool Search may hide, is hidden
    /// on a model of `window` tokens: forced by `tool_search`, else past the
    /// token cap, else past its share of the window, else, the window unknown
    /// or nothing, past the tool count. A pinned tool counts toward the tool
    /// count alone. Python's `should_activate_tool_search()`.
    #[expect(
        clippy::cast_precision_loss,
        reason = "Python compares an int with a float; token counts stay far under 2^52"
    )]
    fn hides(&self, catalogue: &[&AiTool], window: Option<u64>) -> bool {
        if let Some(forced) = self.mode {
            return forced;
        }
        let tokens: usize = catalogue
            .iter()
            .filter(|tool| !self.pinned.contains(&tool.name))
            .map(|tool| estimate_tool_tokens(tool))
            .sum();
        let tokens = tokens as u64;
        if self.threshold_tokens.is_some_and(|cap| tokens > cap) {
            return true;
        }
        match window.filter(|window| *window != 0) {
            Some(window) => tokens as f64 > window as f64 * self.threshold_pct / 100.0,
            None => catalogue.len() > self.threshold,
        }
    }
}

/// Whether `declared` tools pass `max_tools`, the most a provider accepts in
/// one request (RFC §6.4): `None` states none, never passed. Python's
/// `past_max_tools`.
pub(crate) fn past_max_tools(declared: usize, max_tools: Option<usize>) -> bool {
    max_tools.is_some_and(|max_tools| declared > max_tools)
}

/// The tools a turn may declare, against the most its provider accepts in one
/// request (RFC §6.4): the tools its policy admits, a skill-gated one
/// included, and the re-read of stored results when declared; Tool Search's
/// own aside.
#[derive(Clone, Debug)]
pub(crate) struct ToolLimit {
    /// The provider, by its name.
    pub(crate) provider: String,
    /// The most tools it accepts in one request, when it states one.
    pub(crate) max_tools: Option<usize>,
    /// The tools the turn may declare.
    pub(crate) declared: usize,
}

impl ToolLimit {
    /// Whether the turn's tools pass the maximum.
    pub(crate) fn passed(&self) -> bool {
        past_max_tools(self.declared, self.max_tools)
    }

    /// The failure of a turn past the maximum whose own tools hold `taken`,
    /// names of Tool Search's tools, which only a channel whose
    /// `tool_search` is off admits: it cannot run under Tool Search, and no
    /// request is made (RFC §6.4). Python's `discovery_names_taken`.
    pub(crate) fn names_taken(&self, taken: &[&str]) -> ProviderError {
        let names: Vec<String> = taken.iter().map(|name| format!("'{name}'")).collect();
        before_request(
            format!(
                "{} accepts at most {} tools in one request, and the turn's {} need Tool Search, \
                 whose {} a tool of the turn already names",
                self.provider,
                self.max_tools.unwrap_or_default(),
                self.declared,
                names.join(", ")
            ),
            &self.provider,
        )
    }
}

/// The failure of a request declaring `declared` tools to `provider`, which
/// accepts at most `max_tools` in one: never made, and not worth another try
/// (RFC §6.4). Python's `max_tools_refusal`.
pub(crate) fn max_tools_refusal(
    provider: &str,
    max_tools: usize,
    declared: usize,
) -> ProviderError {
    before_request(
        format!(
            "{provider} accepts at most {max_tools} tools in one request; the request declares \
             {declared}"
        ),
        provider,
    )
}

/// A failure raised before any request, no refusal of the content, not
/// worth another try.
fn before_request(message: String, provider: &str) -> ProviderError {
    ProviderError::new(
        message,
        ProviderErrorOptions {
            provider: provider.to_owned(),
            context_overflow: Some(false),
            before_request: true,
            ..ProviderErrorOptions::default()
        },
    )
}

#[cfg(test)]
mod tests;
