//! The AI channel (RFC §6.4, Appendix A.9): Python's `AIChannel`, an
//! intelligence channel whose turn runs the tool loop over a provider.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::{self, Future};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use roomkit::human_input::CloseOptions;
use roomkit::model::{
    ChannelBinding, ChannelCapabilities, ChannelCategory, ChannelId, ChannelOutput, ChannelType,
    EventDirection, EventSource, EventType, InboundMessage, Participant, RetryPolicy, RoomContext,
    RoomEvent, RoomId, STANDALONE, SteeringDirective, Visibility,
};
use roomkit::{
    Channel, ChannelDeclaration, ChannelError, ClassedError, TurnRecord, current_turn_host,
};
use roomkit_core::rules::edits::opens_no_turn;
use roomkit_core::rules::instructions::kept_instruction;
use roomkit_core::rules::transcript::{
    Replayed, TurnConversation, TurnMemory, conversation_with_input, earlier_turns,
    people_taking_part,
};
use serde_json::{Map, Value};

use crate::ContinuationPolicy;
use crate::agent::ConfigOnly;
use crate::agent::{IdentityPrompt, room_language};
use crate::author_images::{
    AuthorImages, DEFAULT_MAX_AUTHOR_IMAGES, ImageResolver, RefusedImages, Resolver, SentImages,
    author_images, unseen_images, with_attached_media,
};
use crate::error::AiError;
use crate::human_input::HumanInputToolHandler;
use crate::memory::{
    IngestOptions, MemoryProvider, MemoryResult, RetrieveOptions, SlidingWindowMemory,
    SlidingWindowMemoryOptions, TurnFootprint, ending_texts, measured, runtime_or_cleaned,
    split_copies_cut, with_ending_texts,
};
use crate::planning::TaskPlanner;
use crate::provider::{AiMessage, AiProvider, DynAiProvider, check_portable_schema};
use crate::router::{AiRouter, RouteRequest, Routed};
use crate::sandbox::{SANDBOX_PREAMBLE, SandboxExecutor, tools::SandboxTools};
use crate::server_instructions::ServerInstructions;
use crate::skills::tools::{SkillTools, SkillTurn};
use crate::skills::{ScriptExecutor, SkillRegistry};
use crate::steering::{Loops, SteerOptions};
use crate::tool_eviction::{DEFAULT_EVICT_THRESHOLD_TOKENS, Reread, ToolEviction};
use crate::tool_loop::TurnTelemetry;
use crate::tool_loop::{
    Adopted, Bounds, Loop, RepeatGuard, Resilience, TextPublication, ThinkingPublication,
};
use crate::tool_search::{
    DEFAULT_TOOL_SEARCH_THRESHOLD, DEFAULT_TOOL_SEARCH_THRESHOLD_PCT,
    DEFAULT_TOOL_SEARCH_THRESHOLD_TOKENS, TOOL_SEARCH_INFRA_TOOL_NAMES, TOOL_SEARCH_PREAMBLE,
    ToolLimit, ToolSearch, TurnSearch,
};
use crate::tool_usage::{ToolUsageMemory, TurnMedia, used_tools};
use crate::tools::source::{Given, HostTools, TurnHostTools};
use crate::tools::toolbox::Toolbox;
use crate::tools::{
    AiTool, DynToolset, ExternalToolHandler, ToolContext, ToolEntry, ToolError, ToolHandler,
    ToolPolicy, served_by,
};
use crate::transcript_content::{Describer, TurnReader};
use crate::turn_budget::{TurnBudget, check_budgets, refuse_unpositive, turn_budget};
use crate::turn_config::{AiChannelTurnConfig, TurnConfigFuture, TurnConfigs, base_tools};
use crate::turn_settings::{ReasoningLevels, TurnSettings, VALUE_ERROR};

mod context;
mod driven;
mod voice;
pub(crate) use driven::DrivenHost;
pub use driven::{DrivenTurn, DrivenTurnEvent, DrivenTurnObserver};
mod mind;
pub(crate) mod speaking;
mod targets;
mod tasks_note;
mod thinking;

/// How a local tool participates in one model round (RFC §6.4).
#[derive(Clone, Debug, Default)]
pub enum ToolConcurrency {
    /// Run alongside independent calls.
    #[default]
    Parallel,
    /// Wait for earlier calls in this round and finish before later ones start.
    Sequential,
    /// Run one call at a time across all turns sharing this group.
    Exclusive(Arc<tokio::sync::Mutex<()>>),
}

impl ToolConcurrency {
    /// Make a fresh group. Clone it for tools or channels sharing a resource.
    #[must_use]
    pub fn exclusive() -> Self {
        Self::Exclusive(Arc::default())
    }
}

/// Decide when repeated tool activity indicates a stalled turn.
#[derive(Clone, Copy, Debug, Default)]
pub enum ToolRepeatPolicy {
    /// The default per-call guard, including the stricter tool-search limit.
    #[default]
    PerCall,
    /// Compare consecutive complete rounds after execution. Warn after three
    /// unchanged rounds and stop after eight. A change in calls, answers or
    /// incoming steering resets the count. A tool marked as changing state
    /// retains a pre-execution limit on consecutive identical changes.
    ConsecutiveRounds {
        /// Identify successful waits for external progress. The callback
        /// receives tool name, actual arguments and elapsed call time.
        is_wait: fn(&str, &roomkit::model::Metadata, Duration) -> bool,
    },
}

/// What [`AiChannel::new`] takes beside its id and its provider, and
/// [`AiChannel::routed`] beside its id and its router: Python's `AIChannel`
/// keywords for the features this implementation has, with Python's
/// defaults.
#[derive(Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Python's keywords, each a switch of its own"
)]
pub struct AiChannelOptions {
    /// What every turn's system prompt opens with, unless the channel's
    /// binding in the room says its own (`system_prompt` in its metadata).
    pub system_prompt: Option<String>,
    /// How freely the model samples, handed to the provider: Python's
    /// `float`, 0.7 by default. A model that takes no temperature is the
    /// provider's to know (its configuration's `supports_custom_temperature`).
    pub temperature: f64,
    /// The most tokens a generation writes; `None` leaves it to the
    /// provider's configuration.
    pub max_tokens: Option<u32>,
    /// The tokens the model may reason with (RFC §6.7), 0 stating off, under
    /// the one a binding's metadata or the turn's configuration sets:
    /// Python's `thinking_budget`; `None` sets none.
    pub thinking_budget: Option<i64>,
    /// Whether the model reasons (RFC §6.7), under the one a binding's
    /// metadata or the turn's configuration sets, a false turning off a
    /// budget a less specific level set: Python's `enable_thinking`; `None`
    /// sets none.
    pub enable_thinking: Option<bool>,
    /// Serve `plan_tasks` and carry each room's plan in later turn input notes
    /// (RFC §6.4, §9.2). Python's `enable_planning`, false by default.
    pub enable_planning: bool,
    /// Admission policy, consulted before memory ingestion. None always answers.
    pub speak_policy: Option<Arc<dyn crate::SpeakPolicy>>,
    /// Maximum policy wait, positive, two seconds by default.
    pub speak_timeout: Duration,
    /// Thinks on silent events, one call at a time per room; needs a policy.
    pub thinker: Option<Arc<dyn crate::Thinker>>,
    /// How long a silent event waits for its thought, 1500 ms by default.
    pub think_wait: Duration,
    /// How long, in milliseconds, a model's reasoning deltas batch into one
    /// `THINKING_DELTA` publish; 0 publishes each. Python's
    /// `thinking_coalesce_ms`, 80 by default.
    pub thinking_coalesce_ms: f64,
    /// How many characters batch into one `THINKING_DELTA` publish. Python's
    /// `thinking_coalesce_chars`, 256 by default.
    pub thinking_coalesce_chars: usize,
    /// How long, in milliseconds, an answer's text batches into one
    /// `TEXT_DELTA` publish; 0 publishes each piece. Python's
    /// `text_coalesce_ms`, 80 by default.
    pub text_coalesce_ms: f64,
    /// How many characters batch into one `TEXT_DELTA` publish. Python's
    /// `text_coalesce_chars`, 256 by default.
    pub text_coalesce_chars: usize,
    /// Whether the channel publishes its answer's text as it is written, one
    /// `TEXT_DELTA` per window, for the code that delegated a task (RFC
    /// §6.4). The kit publishes it only for a turn read as a delegated task's
    /// trace: `BEFORE_BROADCAST` does not see this stream, so no turn it
    /// judges has its text published (RFC §23.3). Python's
    /// `publish_text_deltas`, off by default.
    pub publish_text_deltas: bool,
    /// Whether a room's realtime subscribers read the model's reasoning text.
    /// It repeats what the model read and the channel has no visibility gate:
    /// by default they read its length and its round alone. Python's
    /// `publish_thinking_text`.
    pub publish_thinking_text: bool,
    /// Whether a room's realtime subscribers read each tool call's arguments
    /// (`TOOL_CALL_START`) and its result's preview (`TOOL_CALL_END`). No
    /// hook judges an ephemeral, so what a `BEFORE_BROADCAST` hook blocks on
    /// the call's rows would reach them in clear: by default they read each
    /// call's id, tool, status and intent alone (RFC §8.4). Python's
    /// `publish_tool_call_text`.
    pub publish_tool_call_text: bool,
    /// The window of the default memory: how many of the room's latest
    /// events a turn reads, its own among them (RFC §20.3).
    pub max_context_events: usize,
    /// Where a turn reads its history (RFC §20): Python's `memory`; `None`
    /// is a [`SlidingWindowMemory`] of `max_context_events`.
    pub memory: Option<Arc<dyn MemoryProvider>>,
    /// The handler serving the calls of the tools `tools` defines.
    pub tool_handler: Option<ToolHandler>,
    /// The tools the model may call: definitions the handler serves, tools
    /// serving themselves, and tool sources, read at the start of each turn
    /// and serving the tools they give (RFC §21.2).
    pub tools: Vec<ToolEntry>,
    /// The most rounds of calls a turn runs (Appendix A.9).
    pub max_tool_rounds: u32,
    /// How long a turn's tool loop may run, read between its rounds
    /// (Appendix A.9): past it, the loop ends `timeout` before the round's
    /// calls run. `None`, or zero, sets no deadline.
    pub tool_loop_timeout: Option<Duration>,
    /// After how many rounds of calls the loop logs that it is still
    /// running.
    pub tool_loop_warn_after: u32,
    /// How many times a turn tries again a round that ended with no call to
    /// run: an empty answer after a round of calls, or a call the provider
    /// could not hand over (RFC §6.4).
    pub max_empty_retries: u32,
    /// A host policy for natural text answers with tools declared (RFC §6.4).
    /// `None` ends the turn; even an empty instruction asks for another try,
    /// sharing `max_empty_retries`. A failure ends the turn without provider retry.
    pub continuation: Option<ContinuationPolicy>,
    /// Decides provider-side calls and reports provider outcomes (RFC §9.3).
    /// Registration wires its hooks; `AIChannel` does not start or stop its service.
    pub external_tool_handler: Option<Arc<dyn ExternalToolHandler>>,
    /// How a generation its provider refused as worth another try
    /// ([`ProviderError::retryable`](crate::ProviderError::retryable)),
    /// before it handed anything, is tried again (RFC §6.4): Python's
    /// `retry_policy`, its `retryable_errors` unread, as Python's AI channel
    /// leaves it; `None` tries nothing again. Once a routed channel's
    /// retries are spent, its router may hand the generation to another
    /// provider ([`AiChannel::routed`]).
    pub retry_policy: Option<RetryPolicy>,
    /// The longest a tool's call may take (RFC §21.6), more than zero;
    /// `None` bounds nothing.
    pub tool_timeout: Option<Duration>,
    /// A bound per tool name, above `tool_timeout` and above a tool's own
    /// bound (a person's answer), more than zero; `None` leaves that tool
    /// unbounded (RFC §21.6). Python's `tool_timeouts`.
    pub tool_timeouts: BTreeMap<String, Option<Duration>>,
    /// Schedule local calls by tool name (RFC §6.4). Unlisted tools run in
    /// parallel. Clone one [`ToolConcurrency::exclusive`] group for tools
    /// sharing a resource across rooms and channels.
    pub tool_concurrency: BTreeMap<String, ToolConcurrency>,
    /// Additional per-call barriers in a model round. A pure predicate of the
    /// original arguments returns true to run the call alone. This can only
    /// strengthen the static policy. Calls subject to a predicate never start
    /// early. If repair or a hook would require a new barrier, the call is refused.
    pub tool_barriers: BTreeMap<String, fn(&roomkit::model::Metadata) -> bool>,
    /// How this channel handles repeated tool requests.
    pub tool_repeat_policy: ToolRepeatPolicy,
    /// Read-only tools allowed to start during structured generation (RFC §6.4).
    /// Empty by default. A later cancellation cannot undo a completed read.
    pub early_tools: HashSet<String>,
    /// Served local writers and the reads they invalidate for later model
    /// requests in this turn. Empty by default (RFC §6.4).
    pub tool_invalidation: BTreeMap<String, HashSet<String>>,
    /// Request-only host view sampled once per generation (RFC §6.4).
    pub observations: Option<crate::ObservationPolicy>,
    /// The turn's budget of billed tokens (its input, output, cache and
    /// image tokens, as its generations report them), more than zero: past
    /// it, the loop ends `budget_exceeded` at its next round boundary (RFC
    /// §6.4). Python's `turn_budget_tokens`, under the one a binding's
    /// metadata sets; `None` sets none.
    pub turn_budget_tokens: Option<u64>,
    /// The turn's cost budget, above 0: each generation's usage priced as
    /// one response at the catalogue price of the model the turn started on
    /// ([`ModelPricing::cost_for`](crate::ModelPricing::cost_for)), a
    /// generation a router handed to another model included; past it, the
    /// loop ends `budget_exceeded` at its next round boundary (RFC §6.4). A
    /// model with no price refuses it: at construction for a channel's own
    /// provider, at the turn's start for the one a router picks. Python's
    /// `turn_budget_usd`, under the one a binding's metadata sets; `None`
    /// sets none.
    pub turn_budget_usd: Option<f64>,
    /// How hard a reasoning model thinks on the agent's turns (RFC §6.7),
    /// under the effort a binding's metadata sets and over the provider's
    /// configured one: Python's `reasoning_effort`; `None` sets none.
    pub reasoning_effort: Option<String>,
    /// The JSON Schema each turn's answer satisfies (RFC §6.7), under the one
    /// a binding's metadata or the turn's configuration sets: within the
    /// portable subset of [`check_portable_schema`](crate::check_portable_schema),
    /// on a provider that takes one (beside the turn's tools when it has
    /// some). The turn's answer is then one JSON document, held until the
    /// provider checked it, or the turn fails with a
    /// [`ResponseSchemaError`](crate::ResponseSchemaError). Python's
    /// `response_schema`; `None` sets none.
    pub response_schema: Option<Map<String, Value>>,
    /// What configures each turn (RFC Appendix A.9, per-turn settings):
    /// called with the turn's binding and room context at the start of
    /// every turn, its [`AiChannelTurnConfig`]'s settings sit under the
    /// binding's metadata and over the channel's own, its tools replace
    /// those the binding's metadata declares, and its handler serves the
    /// host's tools for that turn; `None` from it configures nothing, and
    /// its error fails the turn. Python's `config_provider`.
    pub config_provider:
        Option<Arc<dyn Fn(ChannelBinding, RoomContext) -> TurnConfigFuture + Send + Sync>>,
    /// What the turn's transcript says of an event whose content reads as
    /// nothing in it (a captionless upload that is no image, for a model
    /// that does not see; an empty text): a text, or `None` to leave the
    /// event out, a lone media then reading as its label (RFC §6.4).
    /// Python's `describe_empty_event`.
    #[expect(
        clippy::type_complexity,
        reason = "Python's Callable[[RoomEvent], str | None]"
    )]
    pub describe_empty_event: Option<Arc<dyn Fn(&RoomEvent) -> Option<String> + Send + Sync>>,
    /// How many of the newest author images a turn sends as images, its
    /// history and its input counted together, an older one read as an
    /// earlier image not shown (RFC §6.4); `None` bounds nothing. Python's
    /// `max_author_images`, 4 by default.
    pub max_author_images: Option<usize>,
    /// Replay inline tool images saved in visible history at their original result.
    /// Useful for local engines whose KV cache relies on an unchanged prefix.
    pub replay_stored_tool_images: bool,
    /// The estimated tokens (a quarter of the characters, plus one) past
    /// which an outcome of a call reaches the model as a preview of its
    /// first and last lines, its whole text stored in the room for
    /// `read_stored_result` to page through or search (RFC §21.5). Python's
    /// `evict_threshold_tokens`, 5000 by default.
    pub evict_threshold_tokens: u64,
    /// The skills the channel serves (RFC §24). A registry with no skill
    /// serves none, and lets a turn's configuration give its own (RFC §24.3).
    pub skills: Option<SkillRegistry>,
    /// Whether the system prompt lists the skills; without, the host lists
    /// them in its own prompt, and the active skills' instructions are
    /// carried all the same.
    pub skills_in_prompt: bool,
    /// Optional host catalogue guidance. Enables verified capability updates (RFC §6.4).
    pub capability_prompt: Option<String>,
    /// Host-owned local script execution (RFC §24.6); absent by default.
    pub script_executor: Option<Arc<dyn ScriptExecutor>>,
    /// Host sandbox commands, policy governed; no executor is supplied by default.
    pub sandbox: Option<Arc<dyn SandboxExecutor>>,
    /// Which tools the model may call (RFC §21.1); `None` allows every
    /// tool.
    pub tool_policy: Option<ToolPolicy>,
    /// The instructions MCP servers published, each under the host's label
    /// for its server, in order (RFC §21.2).
    pub server_instructions: Vec<(String, Option<String>)>,
    /// Whether the model writes with each call one short sentence for the
    /// person, saying what the call does (RFC §6.4).
    pub tool_call_intents: bool,
    /// Whether that sentence is required in the schemas shown to the model.
    pub tool_call_intents_required: bool,
    /// The tools that ask for that sentence; the others are shown as they
    /// are. `None` asks every tool. Python's `tool_call_intents_only`.
    pub tool_call_intents_only: Option<Vec<String>>,
    /// What resolves the room's image references on every turn (RFC §6.4).
    pub image_resolver: Option<Arc<dyn ImageResolver>>,
    /// Whether the channel's turns in a room run one after the other, each
    /// reading the answers before it (RFC §6.4): Python's
    /// `serialize_room_turns`.
    pub serialize_room_turns: bool,
    /// Whether a message for a room where the channel's turn runs is handed
    /// to that turn, which reads it at its next stop, rather than a turn of
    /// its own (RFC §6.4, §21.3); it implies `serialize_room_turns`.
    /// Python's `steer_room_turns`.
    pub steer_room_turns: bool,
    /// The tools that ask a person (RFC §9.3): Python's
    /// `human_input_handler`. The channel declares its tools and serves its
    /// names itself, before the tool handler, under its own timeout rather
    /// than `tool_timeout`; each request fires the kit's
    /// `ON_USER_INPUT_REQUIRED` hooks, and the channel's close settles the
    /// requests still open.
    pub human_input_handler: Option<HumanInputToolHandler>,
    /// Whether a turn hides its catalogue behind `find_tools` and `list_tools`,
    /// which reveal tools into the next round (RFC §6.4): `Some(true)` always,
    /// `Some(false)` never, which frees those two names for a host's tool;
    /// `None` when its tools would cost more than `tool_search_threshold_tokens`,
    /// more than `tool_search_threshold_pct` of the model's window, or, with the
    /// window unknown, count past `tool_search_threshold`. Python's `tool_search`.
    pub tool_search: Option<bool>,
    /// The tools Tool Search never hides, and whose schemas it does not count
    /// (RFC §6.4). Python's `tool_search_pinned`.
    pub tool_search_pinned: Vec<String>,
    /// The tool count past which a catalogue is hidden when the model's window
    /// is unknown, and the most matches a search returns. Python's
    /// `tool_search_threshold`, 20 by default.
    pub tool_search_threshold: usize,
    /// The share of the model's window, in percent, past which a catalogue's
    /// schemas are hidden. Python's `tool_search_threshold_pct`, 10.0 by
    /// default.
    pub tool_search_threshold_pct: f64,
    /// What a search that finds nothing adds to its answer: where to look
    /// instead, a pinned inventory tool it never names, say. Python's
    /// `tool_search_miss_hint`.
    pub tool_search_miss_hint: Option<String>,
    /// The schema tokens past which a catalogue is hidden whatever the window,
    /// more than zero; `None` sets no cap. Python's
    /// `tool_search_threshold_tokens`, 8000 by default.
    pub tool_search_threshold_tokens: Option<u64>,
}

/// What an agent asks its model to write with its calls (RFC §6.4).
#[derive(Clone, Debug)]
struct Intents {
    on: bool,
    required: bool,
    /// The tools that ask for one; `None` asks every tool.
    only: Option<HashSet<String>>,
}

impl Intents {
    fn of(on: bool, required: bool, only: Option<Vec<String>>) -> Self {
        let only = only.map(|names| names.into_iter().collect());
        Self { on, required, only }
    }
}

impl Default for AiChannelOptions {
    fn default() -> Self {
        Self {
            system_prompt: None,
            temperature: 0.7,
            max_tokens: None,
            thinking_budget: None,
            enable_thinking: None,
            enable_planning: false,
            speak_policy: None,
            speak_timeout: Duration::from_secs(2),
            thinker: None,
            think_wait: Duration::from_millis(1500),
            thinking_coalesce_ms: 80.0,
            thinking_coalesce_chars: 256,
            text_coalesce_ms: 80.0,
            text_coalesce_chars: 256,
            publish_text_deltas: false,
            publish_thinking_text: false,
            publish_tool_call_text: false,
            max_context_events: 50,
            memory: None,
            tool_handler: None,
            tools: Vec::new(),
            max_tool_rounds: 50,
            tool_loop_timeout: Some(Duration::from_secs(300)),
            tool_loop_warn_after: 25,
            max_empty_retries: 1,
            continuation: None,
            external_tool_handler: None,
            retry_policy: None,
            tool_timeout: Some(Duration::from_secs(30)),
            tool_timeouts: BTreeMap::new(),
            tool_concurrency: BTreeMap::new(),
            tool_barriers: BTreeMap::new(),
            tool_repeat_policy: ToolRepeatPolicy::default(),
            early_tools: HashSet::new(),
            tool_invalidation: BTreeMap::new(),
            observations: None,
            turn_budget_tokens: None,
            turn_budget_usd: None,
            reasoning_effort: None,
            response_schema: None,
            config_provider: None,
            describe_empty_event: None,
            max_author_images: Some(DEFAULT_MAX_AUTHOR_IMAGES),
            replay_stored_tool_images: false,
            evict_threshold_tokens: DEFAULT_EVICT_THRESHOLD_TOKENS,
            skills: None,
            skills_in_prompt: true,
            capability_prompt: None,
            script_executor: None,
            sandbox: None,
            tool_policy: None,
            server_instructions: Vec::new(),
            tool_call_intents: false,
            tool_call_intents_required: false,
            tool_call_intents_only: None,
            image_resolver: None,
            serialize_room_turns: false,
            steer_room_turns: false,
            human_input_handler: None,
            tool_search: None,
            tool_search_pinned: Vec::new(),
            tool_search_threshold: DEFAULT_TOOL_SEARCH_THRESHOLD,
            tool_search_threshold_pct: DEFAULT_TOOL_SEARCH_THRESHOLD_PCT,
            tool_search_miss_hint: None,
            tool_search_threshold_tokens: Some(DEFAULT_TOOL_SEARCH_THRESHOLD_TOKENS),
        }
    }
}

impl fmt::Debug for AiChannelOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AiChannelOptions")
            .field("system_prompt", &self.system_prompt)
            .field("tools", &self.tools)
            .field("tool_policy", &self.tool_policy)
            .finish_non_exhaustive()
    }
}

/// An AI channel (RFC §6.4, Appendix A.9): an intelligence channel whose
/// turn sends the conversation the room hands it to a model through its
/// provider, runs the tools the model calls, and answers with what the
/// model said. Python's `AIChannel`.
///
/// Each turn is one tool loop, the same for every provider (RFC §6.4 "One
/// loop, streamed or not"):
/// - each round declares the tools the [`ToolPolicy`] permits, in the
///   order the options give them, those Tool Search leaves when it hides a
///   catalogue;
/// - a round schedules its local calls by [`AiChannelOptions::tool_concurrency`]
///   (parallel by default), each through its gate
///   (RFC §21.1: a call cut short, a tool the turn does not carry, the
///   policy, the arguments' schema, then the kit's `BEFORE_TOOL_USE`
///   hooks) and within the bound per call (RFC §21.6, 30 seconds by
///   default), then hands their results to the next round;
/// - the loop ends when the model answers without calling, or at the
///   generation past its round bound (50 by default), whose calls never run;
/// - past its deadline (300 seconds by default), read between rounds, the
///   loop ends `timeout`, the round's calls left unrun;
/// - an empty answer after a round of calls, or a call the provider could
///   not hand over, is tried again with a word to the model, once by
///   default (`max_empty_retries`).
///
/// A call goes to the tool handler first, then to each tool serving itself,
/// the first that serves it winning, as Python's `compose_tool_handlers`.
///
/// Run by a kit, the turn answers with a stream (RFC §6.1
/// `response_stream`), which the kit reads once the event's delivery set
/// is over: nothing of the loop runs but as it is read. The kit stores each
/// row as it ends: each round's text as a MESSAGE, a `TOOL_CALL_START` per
/// call, then the round's `TOOL_CALL_END` rows in call order; the last
/// MESSAGE carries the turn's record. A later turn's history replays each
/// round at its place, from those rows (RFC §6.4). Called outside a kit,
/// the turn returns the same rows at its end, buffered.
///
/// Past a threshold, a turn declares its pinned tools and hides the rest
/// behind `find_tools` and `list_tools`, which it serves itself (RFC §6.4,
/// [`AiChannelOptions::tool_search`]).
///
/// With MCP servers' instructions, each turn's system prompt carries them
/// after the channel's own (RFC §21.2); with skills, it then lists them,
/// and carries the instructions of those active in the room (RFC §24.4).
/// Built with a router ([`AiChannel::routed`]), each turn runs on the
/// provider the router picks at its start (RFC §6.4).
///
/// Its close leaves open the provider or the router it was handed: each is
/// its owner's, who may share it with other channels and closes it once
/// nothing uses it (RFC §6.4); the host also closes what serves its tools,
/// as Python's.
///
/// It answers a message or an instruction, never its own events, and takes
/// no inbound message. Cloning it shares its provider, its tools, its
/// skills, its system prompt, its running loops and the author images its
/// provider refused.
///
/// Choose exactly one way to serve a turn (§6.4). Both invalid calls
/// are rejected before a channel can be registered.
///
/// ```compile_fail,E0061
/// # use roomkit::model::ChannelId;
/// # use roomkit_ai::{AiChannel, AiChannelOptions, MockAiProvider};
/// # fn missing(id: ChannelId) {
/// AiChannel::<MockAiProvider>::new(id, AiChannelOptions::default());
/// # }
/// ```
///
/// ```compile_fail,E0061
/// # use roomkit::model::ChannelId;
/// # use roomkit_ai::{AiChannel, AiChannelOptions, AiRouter, MockAiProvider};
/// # fn both(id: ChannelId, model: MockAiProvider, router: impl AiRouter) {
/// AiChannel::new(id, model, router, AiChannelOptions::default());
/// # }
/// ```
pub struct AiChannel<P> {
    traces: roomkit::ChannelTraces,
    owner: Arc<RwLock<ChannelOwner>>,
    channel_id: ChannelId,
    capabilities: ChannelCapabilities,
    /// Its provider; `None` for a channel a router serves, whose router
    /// sits in `resilience`.
    provider: Option<Arc<P>>,
    toolbox: Arc<Toolbox>,
    /// The host's tools in the order given: its definitions' handles
    /// (`extra_tools`), and its tool sources, read at the start of each
    /// turn (RFC §21.2).
    host_tools: Arc<HostTools>,
    /// The host's handler, which the setter replaces.
    tool_handler: Arc<RwLock<Option<ToolHandler>>>,
    policy: ToolPolicy,
    speech: Arc<speaking::Speech>,
    bounds: Bounds,
    schedule: Arc<crate::execution::ToolSchedule>,
    observations: Option<crate::ObservationPolicy>,
    repeat_policy: ToolRepeatPolicy,
    continuation: Option<ContinuationPolicy>,
    external_tool_handler: Option<Arc<dyn ExternalToolHandler>>,
    /// The turn's budget of billed tokens, under its binding's.
    turn_budget_tokens: Option<u64>,
    /// The turn's cost budget, under its binding's.
    turn_budget_usd: Option<f64>,
    resilience: Resilience,
    system_prompt: Arc<RwLock<Option<String>>>,
    temperature: f64,
    max_tokens: Option<u32>,
    thinking: (Option<i64>, Option<bool>),
    thinking_coalesce: (f64, usize),
    /// `text_coalesce_ms` and `text_coalesce_chars`, when
    /// `publish_text_deltas` asks for its text.
    text_deltas: Option<(f64, usize)>,
    publish_thinking_text: bool,
    publish_tool_call_text: bool,
    reasoning_effort: Option<String>,
    response_schema: Option<Map<String, Value>>,
    /// What configures each turn (RFC Appendix A.9).
    turn_configs: TurnConfigs,
    server_instructions: ServerInstructions,
    capability_prompt: Option<String>,
    memory: Arc<dyn MemoryProvider>,
    /// How its turns read their authors' media (RFC §6.4).
    media: MediaReading,
    skills: Option<Arc<SkillTools>>,
    /// Room-scoped task plans, shared by channel clones.
    planner: Option<Arc<TaskPlanner>>,
    script_executor: Option<Arc<dyn ScriptExecutor>>,
    sandbox: Option<Arc<SandboxTools>>,
    intents: Intents,
    /// The turns' running loops, which steering reaches (RFC §21.3).
    loops: Arc<Loops>,
    /// How it takes a room's turns (RFC §6.4).
    room_turns: RoomTurns,
    /// The tools that ask a person, and the token of the channel's
    /// registration on their handler, taken when a kit registers it; 0
    /// before.
    human_input: Option<(HumanInputToolHandler, Arc<AtomicU64>)>,
    /// What decides a turn's Tool Search (RFC §6.4).
    tool_search: Arc<ToolSearch>,
    /// The results of its calls stored for re-reading, per room (RFC §21.5).
    eviction: Arc<ToolEviction>,
    /// The identity block an [`Agent`](crate::Agent) writes at the end of
    /// its turns' system prompt.
    identity: Option<IdentityPrompt>,
}

/// How an AI channel reads its authors' media and its tools' images (RFC
/// §6.4): Python's `_media_resolver`, `_max_author_images`,
/// `_describe_empty_event`, `_refused_images` and `_tool_usage`'s images.
#[derive(Clone, Default)]
struct MediaReading {
    resolver: Option<Arc<dyn ImageResolver>>,
    max_author_images: Option<usize>,
    replay_stored_tool_images: bool,
    describer: Option<Describer>,
    refused: Arc<RefusedImages>,
    tool_usage: Arc<ToolUsageMemory>,
}

impl MediaReading {
    /// What the channel's options say, nothing refused or returned yet.
    fn take_from(options: &mut AiChannelOptions) -> Self {
        Self {
            resolver: options.image_resolver.take(),
            max_author_images: options.max_author_images,
            replay_stored_tool_images: options.replay_stored_tool_images,
            describer: options.describe_empty_event.take(),
            ..Self::default()
        }
    }
}

/// The kit's readers of an author's media a turn reads (RFC §6.4), none
/// outside the kit: what Python's kit wires into the channel.
#[derive(Default)]
struct KitMedia {
    resolver: Option<roomkit::MediaResolver>,
    attached: Option<roomkit::AttachedMedia>,
}

impl KitMedia {
    /// The readers of the kit whose turn `turn` is.
    fn of(turn: Option<&roomkit::TurnHost>) -> Self {
        turn.map(|turn| Self {
            resolver: turn.media_resolver(),
            attached: turn.attached_media(),
        })
        .unwrap_or_default()
    }
}

/// What a turn read of the room through its memory (RFC §20.2): its
/// history, the messages the memory built, and its notes and speakers.
struct Recalled {
    history: RoomContext,
    messages: Vec<AiMessage>,
    memory: TurnMemory,
}

/// How an AI channel takes a room's turns (RFC §6.4).
#[derive(Clone, Copy, Debug)]
struct RoomTurns {
    /// One after the other.
    serialized: bool,
    /// A message during a turn handed to it, the turns serialized.
    steered: bool,
}

impl RoomTurns {
    /// What the channel's two settings ask: steering takes the room's turns
    /// one at a time as well (RFC §21.3).
    fn of(serialize_room_turns: bool, steer_room_turns: bool) -> Self {
        Self {
            serialized: serialize_room_turns || steer_room_turns,
            steered: steer_room_turns,
        }
    }
}

impl<P> Clone for AiChannel<P> {
    fn clone(&self) -> Self {
        Self {
            channel_id: self.channel_id.clone(),
            capabilities: self.capabilities.clone(),
            provider: self.provider.clone(),
            toolbox: Arc::clone(&self.toolbox),
            host_tools: Arc::clone(&self.host_tools),
            owner: Arc::clone(&self.owner),
            traces: self.traces.clone(),
            tool_handler: Arc::clone(&self.tool_handler),
            policy: self.policy.clone(),
            speech: Arc::clone(&self.speech),
            bounds: self.bounds.clone(),
            observations: self.observations.clone(),
            schedule: Arc::clone(&self.schedule),
            repeat_policy: self.repeat_policy,
            continuation: self.continuation.clone(),
            external_tool_handler: self.external_tool_handler.clone(),
            turn_budget_tokens: self.turn_budget_tokens,
            turn_budget_usd: self.turn_budget_usd,
            resilience: self.resilience.clone(),
            system_prompt: Arc::clone(&self.system_prompt),
            temperature: self.temperature,
            max_tokens: self.max_tokens,
            thinking: self.thinking,
            thinking_coalesce: self.thinking_coalesce,
            text_deltas: self.text_deltas,
            publish_thinking_text: self.publish_thinking_text,
            publish_tool_call_text: self.publish_tool_call_text,
            reasoning_effort: self.reasoning_effort.clone(),
            response_schema: self.response_schema.clone(),
            turn_configs: self.turn_configs.clone(),
            server_instructions: self.server_instructions.clone(),
            capability_prompt: self.capability_prompt.clone(),
            memory: Arc::clone(&self.memory),
            media: self.media.clone(),
            skills: self.skills.clone(),
            planner: self.planner.clone(),
            script_executor: self.script_executor.clone(),
            sandbox: self.sandbox.clone(),
            intents: self.intents.clone(),
            loops: Arc::clone(&self.loops),
            room_turns: self.room_turns,
            human_input: self.human_input.clone(),
            tool_search: Arc::clone(&self.tool_search),
            eviction: Arc::clone(&self.eviction),
            identity: self.identity.clone(),
        }
    }
}

/// What serves an AI channel's turns: one provider, or a router that picks
/// one per turn (RFC §6.4), never both, as Python's constructor checks.
enum Serving<P> {
    Provider(P),
    Router(Arc<dyn AiRouter>),
    /// Neither: a configuration-only agent's channel (RFC §19.1).
    Nothing,
}

impl<P> Serving<P> {
    /// The channel's provider, or its router, or neither.
    fn split(self) -> (Option<Arc<P>>, Option<Arc<dyn AiRouter>>) {
        match self {
            Self::Provider(provider) => (Some(Arc::new(provider)), None),
            Self::Router(router) => (None, Some(router)),
            Self::Nothing => (None, None),
        }
    }
}

/// What a turn of a configuration-only agent fails with: Python's null
/// provider's `RuntimeError` (RFC §19.1). It asks no model.
const NO_PROVIDER: &str = "This Agent has no AI provider. Config-only agents are used with \
                           RealtimeVoiceChannel for speech-to-speech orchestration.";

/// Python's class of a configuration-only agent's turn failure.
const RUNTIME_ERROR: &str = "builtins:RuntimeError";

/// A configuration-only agent's turn failure: [`NO_PROVIDER`].
#[derive(Debug)]
struct NoProvider;

impl fmt::Display for NoProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(NO_PROVIDER)
    }
}

impl std::error::Error for NoProvider {}

impl AiChannel<ConfigOnly> {
    /// The channel of a configuration-only agent (RFC §19.1): no provider
    /// and no router, so that its turns ask no model and fail as Python's
    /// null provider does.
    pub(crate) fn config_only(
        channel_id: ChannelId,
        options: AiChannelOptions,
    ) -> Result<Self, AiError> {
        Self::built(channel_id, Serving::Nothing, options)
    }
}

/// `provider` as an object.
fn as_dyn<P: AiProvider>(provider: &P) -> &dyn DynAiProvider {
    provider
}

#[derive(Default)]
struct ChannelOwner {
    wiring: Option<roomkit::turns::TurnWiring>,
    reasoning_backend: bool,
}

/// What a turn runs on (RFC §6.4): its provider, what the router was asked
/// for it (none without a router), and the turn's budget, priced at that
/// provider's rate.
struct Started {
    provider: Arc<dyn DynAiProvider>,
    asked: Option<RouteRequest>,
    budget: Option<TurnBudget>,
}

impl AiChannel<Routed> {
    /// The channel `channel_id`, each turn answering through the provider
    /// `router` picks at its start, as `options` configure it: Python's
    /// `AIChannel(channel_id, router=router, ...)`, whose `provider` is
    /// `None` (RFC §6.4).
    ///
    /// The router is asked again, [`RouteReason::Retry`](crate::RouteReason::Retry),
    /// once a generation's retries are spent before it handed anything; the
    /// provider it names gets one attempt, and the turn's later rounds stay
    /// on the provider that served the round before. A cost budget is
    /// checked at each turn's start, on the model the router picks. The
    /// channel's close leaves the router open, its owner's (RFC §6.4).
    ///
    /// # Errors
    ///
    /// As [`AiChannel::new`]'s, but a cost budget on a model with no price,
    /// which fails the turn instead.
    pub fn routed(
        channel_id: ChannelId,
        router: impl AiRouter,
        options: AiChannelOptions,
    ) -> Result<Self, AiError> {
        Self::built(channel_id, Serving::Router(Arc::new(router)), options)
    }
}

impl<P: AiProvider> AiChannel<P> {
    /// The channel `channel_id`, answering through `provider`, as `options`
    /// configure it: Python's `AIChannel(channel_id, provider, ...)`.
    ///
    /// # Errors
    ///
    /// Returns, in Python's order: what its `ToolPolicy`, `RetryPolicy` and
    /// `AITool` refuse as they are built, before its constructor runs,
    /// [`AiError::ToolPattern`] for a policy pattern holding a bracket (RFC
    /// §21.1), [`AiError::RetryPolicy`], and [`AiError::ToolName`] for a tool
    /// whose name no vendor accepts (RFC §6.7); then what its constructor
    /// raises `ValueError` for: [`AiError::TurnBudgetTokens`] for a token
    /// budget of zero, [`AiError::TurnBudgetUsd`] for a cost budget not above
    /// zero and [`AiError::UnpricedModel`] for one on a model with no
    /// catalogue price (RFC §6.4); [`AiError::ServerLabel`] for a server
    /// label that is no identifier and [`AiError::DuplicateServer`] for one
    /// given twice; [`AiError::ResponseSchema`] for a response schema outside
    /// the portable subset (RFC §6.7); [`AiError::ToolTimeout`] for a tool's call bounded by zero
    /// (RFC §21.6); [`AiError::DuplicateTool`] for a tool given twice, or one
    /// under a skill tool's name (RFC §21.1); [`AiError::ToolSourceHandler`]
    /// for a tool source that gives no handler (RFC §21.2).
    pub fn new(
        channel_id: ChannelId,
        provider: P,
        options: AiChannelOptions,
    ) -> Result<Self, AiError> {
        Self::built(channel_id, Serving::Provider(provider), options)
    }

    /// Writers that invalidate a view cannot start as speculative reads.
    fn take_schedule(options: &mut AiChannelOptions) -> Arc<crate::execution::ToolSchedule> {
        if let Some(policy) = &options.observations {
            options
                .early_tools
                .retain(|name| !policy.invalidate_after.contains(name));
        }
        Arc::new(crate::execution::ToolSchedule {
            concurrency: std::mem::take(&mut options.tool_concurrency),
            barriers: std::mem::take(&mut options.tool_barriers),
            early: std::mem::take(&mut options.early_tools),
            invalidation: std::mem::take(&mut options.tool_invalidation),
            ..Default::default()
        })
    }

    /// The channel `channel_id`, as `options` configure it, serving each
    /// turn on what `serving` gives: its provider, or the provider its
    /// router picks.
    fn built(
        channel_id: ChannelId,
        serving: Serving<P>,
        mut options: AiChannelOptions,
    ) -> Result<Self, AiError> {
        // Python's ToolPolicy, RetryPolicy and AITool refuse as they are
        // built, before its constructor runs.
        let policy = checked_policy(options.tool_policy.take().unwrap_or_default())?;
        let speech = speaking::Speech::new(&options)?;
        let media = MediaReading::take_from(&mut options);
        let (provider, router) = serving.split();
        let resilience = Resilience::checked(options.retry_policy.take(), router)?;
        refuse_tool_names(&options.tools)?;
        // Then in the order Python's constructor stores them.
        let own = provider.as_deref().map(as_dyn);
        check_budgets(options.turn_budget_tokens, options.turn_budget_usd, own)?;
        let instructions = instructions_of(&options.server_instructions)?;
        options.response_schema.as_ref().map(portable).transpose()?;
        refuse_zero_bounds(options.tool_timeout, &options.tool_timeouts)?;
        let schedule = Self::take_schedule(&mut options);
        let search = take_search(&mut options)?;
        let mut surface = tool_surface(
            (&channel_id, &search, options.evict_threshold_tokens),
            options.tool_handler,
            options.tools,
            options.human_input_handler,
            (
                options.skills,
                options.skills_in_prompt,
                options.script_executor.clone(),
            ),
            options.enable_planning,
        )?;
        let sandbox = SandboxTools::install(&mut surface.toolbox, options.sandbox)?;
        Ok(Self {
            capabilities: ai_channel_capabilities(),
            channel_id,
            provider,
            toolbox: Arc::new(surface.toolbox),
            host_tools: Arc::new(surface.host_tools),
            owner: Arc::default(),
            traces: roomkit::ChannelTraces::default(),
            tool_handler: surface.tool_handler,
            policy,
            speech: Arc::new(speech),
            repeat_policy: options.tool_repeat_policy,
            observations: options.observations,
            schedule,
            bounds: loop_bounds(
                (
                    options.max_tool_rounds,
                    options.tool_loop_timeout,
                    options.tool_loop_warn_after,
                ),
                options.max_empty_retries,
                (options.tool_timeout, options.tool_timeouts),
            ),
            continuation: options.continuation,
            external_tool_handler: options.external_tool_handler,
            turn_budget_tokens: options.turn_budget_tokens,
            turn_budget_usd: options.turn_budget_usd,
            resilience,
            system_prompt: Arc::new(RwLock::new(
                options.system_prompt.filter(|text| !text.is_empty()),
            )),
            temperature: options.temperature,
            max_tokens: options.max_tokens,
            thinking: (options.thinking_budget, options.enable_thinking),
            thinking_coalesce: (
                options.thinking_coalesce_ms,
                options.thinking_coalesce_chars,
            ),
            text_deltas: options
                .publish_text_deltas
                .then_some((options.text_coalesce_ms, options.text_coalesce_chars)),
            publish_thinking_text: options.publish_thinking_text,
            publish_tool_call_text: options.publish_tool_call_text,
            reasoning_effort: options.reasoning_effort,
            response_schema: options.response_schema,
            turn_configs: TurnConfigs::new(options.config_provider),
            server_instructions: instructions,
            capability_prompt: options.capability_prompt,
            memory: options
                .memory
                .unwrap_or_else(|| sliding_window(options.max_context_events)),
            media,
            skills: surface.skills,
            planner: surface.planner,
            script_executor: options.script_executor,
            sandbox,
            intents: Intents::of(
                options.tool_call_intents,
                options.tool_call_intents_required,
                options.tool_call_intents_only,
            ),
            loops: Arc::default(),
            room_turns: RoomTurns::of(options.serialize_room_turns, options.steer_room_turns),
            human_input: surface.human_input,
            tool_search: Arc::new(search),
            eviction: surface.eviction,
            identity: None,
        })
    }

    /// The same channel, its turns' system prompt ending with `identity`'s
    /// block: an [`Agent`](crate::Agent)'s.
    pub(crate) fn with_identity(mut self, identity: Option<IdentityPrompt>) -> Self {
        self.identity = identity;
        self
    }

    /// Whether the channel thinks on events its policy leaves silent.
    pub fn thinks_while_listening(&self) -> bool {
        self.speech.thinker.is_some()
    }

    /// The provider the channel was given: Python's `provider`; `None` for
    /// a channel a router serves, which picks one per turn. The provider
    /// that served an answer is on its message, as `ai_provider` and
    /// `ai_model` (RFC §6.4).
    pub fn provider(&self) -> Option<&P> {
        self.provider.as_deref()
    }

    /// The router that picks each turn's provider, if the channel has one:
    /// Python's `router`.
    pub fn router(&self) -> Option<&dyn AiRouter> {
        self.resilience.router.as_deref()
    }

    /// What a turn answering `event` on `binding` runs on (RFC §6.4): the
    /// channel's own provider, or the one its router picks, asked before the
    /// turn's context is built, then the turn's budget, read from `settings`
    /// and the binding and priced at that provider's rate (Python's
    /// `_route_turn`, then `_turn_budget`).
    ///
    /// # Errors
    ///
    /// Python's `ValueError` for a router that names no provider, then
    /// [`Self::budget_of`]'s.
    async fn start_turn(
        &self,
        request: impl FnOnce() -> RouteRequest,
        binding: &ChannelBinding,
        settings: &mut TurnSettings,
    ) -> Result<Started, ChannelError> {
        let (provider, asked): (Arc<dyn DynAiProvider>, _) = match &self.resilience.router {
            None => {
                let Some(own) = self.provider.clone() else {
                    // A configuration-only agent's turn asks no model (RFC
                    // §19.1): Python's null provider refuses to generate.
                    return Err(Box::new(ClassedError::new(RUNTIME_ERROR, NoProvider)));
                };
                (own, None)
            }
            Some(router) => {
                let request = request();
                let Some(provider) = router.route(request.clone()).await else {
                    let router = router.name().to_owned();
                    let error = AiError::RouterNamedNone { router };
                    return Err(Box::new(ClassedError::new(VALUE_ERROR, error)));
                };
                (provider, Some(request))
            }
        };
        settings.read_budgets(&binding.metadata)?;
        let budget = Self::budget_of(settings, &*provider)?;
        Ok(Started {
            provider,
            asked,
            budget,
        })
    }

    /// What every turn's system prompt opens with: Python's
    /// `system_prompt`.
    pub fn system_prompt(&self) -> Option<String> {
        self.system_prompt
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Opens every turn from the next with `prompt`, as Python's
    /// `set_system_prompt`; `None` or an empty text opens none. Clones of
    /// the channel share it.
    pub fn set_system_prompt(&self, prompt: Option<String>) {
        *self
            .system_prompt
            .write()
            .unwrap_or_else(PoisonError::into_inner) = prompt.filter(|prompt| !prompt.is_empty());
    }

    /// The host's tool definitions, in constructor order (RFC §10.6.5).
    /// The returned vector is independent; its handles share their definitions
    /// with this channel and its clones. Owner and infrastructure tools are
    /// absent, and so are a tool source's, read at the start of each turn
    /// (RFC §21.2).
    pub fn extra_tools(&self) -> Vec<crate::AiToolHandle> {
        self.host_tools.handles()
    }

    /// `base` with the host's definitions as their handles read now: what
    /// the channel serves outside a turn, no tool source read.
    fn host_toolbox(&self, base: &Toolbox) -> Arc<Toolbox> {
        self.with_host(base, self.host_tools.definitions())
    }

    /// `base` with `host`, the host's tools for a turn (RFC §21.1, §21.2).
    fn with_host(&self, base: &Toolbox, host: TurnHostTools) -> Arc<Toolbox> {
        Arc::new(base.with_host_tools(
            host,
            self.channel_id.as_str(),
            self.turn_configs.collisions(),
        ))
    }

    /// The host's handler, serving the tools the options define that
    /// neither the channel nor its own tools serve (RFC §21.1): Python's
    /// `tool_handler`.
    pub fn tool_handler(&self) -> Option<ToolHandler> {
        self.tool_handler
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replaces the host's handler with `handler`, from the next call on,
    /// `None` taking it away: Python's `tool_handler` setter. The channel's
    /// own tools, and the tools that serve themselves, keep being served;
    /// a call to a tool no turn declares still reaches no handler (RFC
    /// §6.4). Clones of the channel share it.
    pub fn set_tool_handler(&self, handler: Option<ToolHandler>) {
        *self
            .tool_handler
            .write()
            .unwrap_or_else(PoisonError::into_inner) = handler;
    }

    /// The skills active in the room `room_id`, least recently used first:
    /// Python's `active_skill_names`.
    pub fn active_skill_names(&self, room_id: &RoomId) -> Vec<String> {
        self.skills
            .as_ref()
            .map(|skills| skills.active_names(room_id))
            .unwrap_or_default()
    }

    /// Queues `directive` for the running tool loops `options` address
    /// (RFC §21.3): Python's `steer(directive, *, loop_id=None,
    /// room_id=None, turn_id=None)`. Safe to call from anywhere; a `Cancel`
    /// also stops the loop's generation at its next event, and its round's
    /// calls announced but not run.
    ///
    /// One channel serves every room it is bound to, so a host names
    /// exactly one of the loop, the room or the turn it acts for: a
    /// `Cancel` reaches every loop of the room (or of the turn `turn_id`),
    /// any other directive the most recent one, never a loop of another
    /// room. A loop is reachable once its turn's stream is read, until it
    /// has read its queue for the last time: at its end, or once the model
    /// answered with no message steered in meanwhile.
    ///
    /// Returns how many loops the directive reached.
    ///
    /// # Errors
    ///
    /// Returns [`AiError::SteerAddress`], Python's `ValueError`, when not
    /// exactly one of `loop_id`, `room_id` and `turn_id` is given.
    pub fn steer(
        &self,
        directive: impl Into<SteeringDirective>,
        options: SteerOptions,
    ) -> Result<usize, AiError> {
        self.loops.steer(&directive.into(), options)
    }

    /// Whether the channel takes a turn on `event`: one that opens a turn,
    /// a message or an instruction, never one of its own (RFC §6.4).
    fn answers(&self, event: &RoomEvent) -> bool {
        event.source.channel_id != self.channel_id && !opens_no_turn(event)
    }

    /// What a turn with `settings` may spend, priced at the rate of
    /// `provider`, the one the turn starts on (Python's `_turn_budget`).
    ///
    /// # Errors
    ///
    /// Python's `ValueError` for a cost budget on a model with no price,
    /// before the turn reads anything.
    fn budget_of(
        settings: &TurnSettings,
        provider: &dyn DynAiProvider,
    ) -> Result<Option<TurnBudget>, ChannelError> {
        let (tokens, usd) = (settings.turn_budget_tokens, settings.turn_budget_usd);
        refuse_unpositive(tokens, usd)
            .and_then(|()| turn_budget(tokens, usd, Some(provider)))
            .map_err(|error| -> ChannelError { Box::new(ClassedError::new(VALUE_ERROR, error)) })
    }

    /// The settings of a turn on `binding`: each its binding's metadata's,
    /// else `configured`'s, else the channel's own (Python's
    /// `_turn_settings`, `_turn_source`).
    ///
    /// # Errors
    ///
    /// As [`TurnSettings::read`].
    fn turn_settings(
        &self,
        binding: &ChannelBinding,
        configured: Option<&AiChannelTurnConfig>,
    ) -> Result<TurnSettings, ChannelError> {
        let tokens = configured.and_then(|turn| turn.turn_budget_tokens);
        let usd = configured.and_then(|turn| turn.turn_budget_usd);
        TurnSettings::read(
            &binding.metadata,
            configured
                .and_then(|turn| turn.temperature)
                .unwrap_or(self.temperature),
            configured
                .and_then(|turn| turn.max_tokens)
                .or(self.max_tokens),
            (
                tokens.or(self.turn_budget_tokens),
                usd.or(self.turn_budget_usd),
            ),
            configured
                .and_then(|turn| turn.reasoning_effort.as_deref())
                .or(self.reasoning_effort.as_deref()),
            configured
                .and_then(|turn| turn.response_schema.as_ref())
                .or(self.response_schema.as_ref()),
            ReasoningLevels {
                budget: (
                    configured.and_then(|turn| turn.thinking_budget),
                    self.thinking.0,
                ),
                enabled: (
                    configured.and_then(|turn| turn.enable_thinking),
                    self.thinking.1,
                ),
            },
        )
    }

    /// The tools of a turn on `binding` (RFC Appendix A.9): `configured`'s,
    /// else those its binding's metadata declares, before `toolbox`'s, the
    /// channel's own and its room's owner's, the host's served by
    /// `configured`'s handler, else the channel's (Python's
    /// `_turn_base_tools`), and the skills the turn reads, their tools among
    /// them.
    ///
    /// # Errors
    ///
    /// A binding's `tools` that is no list of definitions.
    fn turn_toolbox(
        &self,
        toolbox: Arc<Toolbox>,
        configured: Option<&AiChannelTurnConfig>,
        binding: &ChannelBinding,
    ) -> Result<(Arc<Toolbox>, Option<Arc<SkillTools>>), ChannelError> {
        let base = base_tools(configured, &binding.metadata)?;
        let (toolbox, skills) = self.turn_skills(toolbox, configured);
        let handler = configured.and_then(|turn| turn.tool_handler.clone());
        if base.is_empty() && handler.is_none() {
            return Ok((toolbox, skills));
        }
        let handler = match handler {
            None => None,
            Some(handler) => served_by(Some(handler), Vec::new())?.map(|(toolset, _)| toolset),
        };
        let collisions = (self.channel_id.as_str(), self.turn_configs.collisions());
        let turn = toolbox.for_turn(base, handler, collisions);
        Ok((Arc::new(turn), skills))
    }

    fn warn_unoffered_human_tools(&self, tools: &Toolbox) {
        if let Some((human, _)) = &self.human_input {
            self.turn_configs
                .human_input_warnings()
                .check(self.channel_id.as_str(), human, tools);
        }
    }

    /// The skills a turn `configured` reads (RFC §24.3), and `toolbox` with
    /// their tools: the registry its configuration gave it, under the channel's
    /// record of each room's active skills, else the channel's own. A channel
    /// built without a registry declares no skill tools for a turn's to use: it
    /// ignores it, and says so (Python's `_given_turn_skills`, `_turn_skills`).
    fn turn_skills(
        &self,
        toolbox: Arc<Toolbox>,
        configured: Option<&AiChannelTurnConfig>,
    ) -> (Arc<Toolbox>, Option<Arc<SkillTools>>) {
        let given = configured.and_then(|turn| turn.skills.as_ref());
        let Some(own) = &self.skills else {
            if given.is_some() {
                tracing::warn!(target: "roomkit::ai", channel = %self.channel_id, "the channel was built without skills: the turn's skill registry is ignored (build the channel with a registry, an empty one will do)");
            }
            return (toolbox, None);
        };
        let skills = Arc::new(match given {
            Some(given) => own.of_turn(given.clone()),
            None => own.for_turn(),
        });
        let served: Arc<dyn DynToolset> = Arc::<SkillTools>::clone(&skills);
        let with_skills = toolbox.with_skills(served, skills.declared());
        (Arc::new(with_skills), Some(skills))
    }

    /// How a turn answering `event` publishes its model's reasoning.
    fn thinking_publication(&self, event: &RoomEvent) -> ThinkingPublication {
        ThinkingPublication {
            coalesce_ms: self.thinking_coalesce.0,
            coalesce_chars: self.thinking_coalesce.1,
            publishes_text: self.publish_thinking_text,
            publishes_tool_call_text: self.publish_tool_call_text,
            answers_room: event
                .response_visibility
                .as_ref()
                .is_none_or(|scope| *scope == Visibility::All),
        }
    }

    /// How a turn answering `event` publishes its answer's text.
    fn text_publication(&self, event: &RoomEvent) -> TextPublication {
        TextPublication {
            window: self.text_deltas,
            answers_room: event
                .response_visibility
                .as_ref()
                .is_none_or(|scope| *scope == Visibility::All),
        }
    }

    /// The turn's toolbox and its Tool Search on `toolbox` (RFC §6.4), the
    /// tools it serves among the toolbox's when it hides the catalogue: the
    /// tools the room used stay declared unless the turn stands alone. Within a
    /// kit they are read from the room's stored rows the first time; a channel
    /// driven directly has no store to read, as Python's has no loader.
    ///
    /// Past the most tools the turn's provider accepts in one request, the
    /// tools `policy` admits counted, it hides the catalogue whatever the
    /// channel's `tool_search` says; off, the channel serves its discovery
    /// tools for this turn, and a tool of the turn under one of their names
    /// fails it before any request (RFC §6.4).
    fn turn_search(
        &self,
        toolbox: Arc<Toolbox>,
        (context, provider, policy): (&RoomContext, &dyn DynAiProvider, &ToolPolicy),
        (stands_alone, in_kit): (bool, bool),
    ) -> Result<(Arc<Toolbox>, Arc<TurnSearch>), ChannelError> {
        let memory = &self.media.tool_usage;
        if in_kit {
            let rows = self
                .tool_memory_rows(context)
                .iter()
                .filter(|past| self.is_own_tool_row(past));
            let used = used_tools(rows, self.tool_search.pinned())
                .filter(|name| self.toolbox.in_tool_memory(name));
            memory.hydrate(&context.room.id, used);
        }
        let window = provider.dyn_context_window();
        let room = &context.room.id;
        let admitted = toolbox.declared(policy).len();
        let reread = toolbox.reread().is_some()
            && (admitted > 0 || self.eviction.has_evicted(room.as_str()));
        let limit = ToolLimit {
            provider: provider.dyn_name().to_owned(),
            max_tools: provider.dyn_max_tools(),
            declared: admitted + usize::from(reread),
        };
        let search =
            self.tool_search
                .open(&toolbox, (window, &limit), room, (memory, stands_alone));
        if !search.active() {
            return Ok((toolbox, search));
        }
        if limit.passed() && !self.tool_search.reserves_names() {
            let names = toolbox.names();
            let taken: Vec<&str> = TOOL_SEARCH_INFRA_TOOL_NAMES
                .into_iter()
                .filter(|name| names.contains(*name))
                .collect();
            if !taken.is_empty() {
                return Err(Box::new(limit.names_taken(&taken)));
            }
        }
        let own: Arc<dyn DynToolset> = Arc::<TurnSearch>::clone(&search);
        let with_tools = toolbox.with_discovery(own)?;
        Ok((Arc::new(with_tools), search))
    }

    /// The system prompt of a turn in `context`'s room: its binding's
    /// `system_prompt`, else `configured`'s, else the channel's own
    /// (Python's `_turn_settings`, binding metadata first; a `null` there,
    /// or a value that is no text, is not set), then the instruction a strategy gives this one turn
    /// ([`with_turn_instruction`]), then the MCP
    /// servers' instructions (RFC §21.2), then what the turn's `skills` add
    /// (RFC §6.4, §24.4), the sandbox preamble when policy permits one of its
    /// commands, then Tool Search's preamble when it is `searching`. Returns
    /// that same resolved policy for the turn's calls.
    fn turn_prompt_and_policy(
        &self,
        binding: &ChannelBinding,
        (configured, skills): (Option<&AiChannelTurnConfig>, Option<&SkillTools>),
        context: &RoomContext,
        (stands_alone, searching, toolbox): (bool, bool, &Toolbox),
        role: Option<&str>,
    ) -> Result<(ToolPolicy, Option<String>, Option<Value>), ChannelError> {
        let policy = self.turn_policy(role)?;
        // An empty one lifts the channel's prompt for the room (RFC
        // Appendix A.9), the turn then sending none.
        let set = binding
            .metadata
            .get("system_prompt")
            .and_then(Value::as_str)
            .or_else(|| configured.and_then(|turn| turn.system_prompt.as_deref()));
        let own = match set {
            Some(set) => Some(set.to_owned()).filter(|set| !set.is_empty()),
            None => self.system_prompt(),
        };
        let own = with_turn_instruction(own, binding);
        let start = own.as_deref().unwrap_or_default().len();
        let own = match self.capability_prompt.as_deref() {
            Some(text) if !text.is_empty() => {
                Some(format!("{}\n\n{text}", own.unwrap_or_default()))
            }
            _ => own,
        };
        let prompt = self.server_instructions.after(own.as_deref());
        let prompt = match skills {
            None => prompt,
            Some(skills) => {
                let turn = SkillTurn {
                    room: &context.room.id,
                    agent: &self.channel_id,
                    history: self.tool_memory_rows(context),
                    stands_alone,
                    scripts_allowed: policy.is_allowed("run_skill_script"),
                };
                skills.system_prompt(prompt.as_deref(), turn)?
            }
        };
        let prompt = if toolbox.sandbox_allowed(&policy) {
            Some(format!(
                "{}\n\n{SANDBOX_PREAMBLE}",
                prompt.unwrap_or_default()
            ))
        } else {
            prompt
        };
        let prompt = if searching {
            let before = prompt.unwrap_or_default();
            Some(format!("{before}\n\n{TOOL_SEARCH_PREAMBLE}"))
        } else {
            prompt
        };
        let end = prompt.as_deref().unwrap_or_default().len();
        let prompt = self.with_identity_block(prompt, context);
        let layout = self
            .capability_prompt
            .as_ref()
            .filter(|_| !stands_alone)
            .map(|_| {
                use sha2::{Digest, Sha256};
                use std::fmt::Write as _;
                let mut digest = String::with_capacity(64);
                for byte in Sha256::digest(prompt.as_deref().unwrap_or_default().as_bytes()) {
                    let _ = write!(digest, "{byte:02x}");
                }
                serde_json::json!({"channel": self.channel_id.as_str(), "start": start, "end": end, "sha256": digest})
            });
        Ok((policy, prompt, layout))
    }

    /// `prompt`, an [`Agent`](crate::Agent)'s identity block after it, in
    /// the room's language when its conversation state sets one (Python's
    /// `_prompt_identity`, written last).
    fn with_identity_block(&self, prompt: Option<String>, context: &RoomContext) -> Option<String> {
        let Some(block) = self
            .identity
            .as_ref()
            .and_then(|identity| identity.block(room_language(&context.room)))
        else {
            return prompt;
        };
        Some(prompt.unwrap_or_default() + &block)
    }

    /// Hands `event` to the memory as it reaches the channel, whether the
    /// channel answers it or not (Python's `_ingest`): never one of its
    /// own, a tool call's row, or an instruction, which is the
    /// application's and not the conversation's (RFC §10.1.1). A failure
    /// is logged, and the turn goes on.
    async fn ingest(&self, event: &RoomEvent, context: &RoomContext) {
        let skipped = event.source.channel_id == self.channel_id
            || matches!(
                event.r#type,
                EventType::ToolCallStart | EventType::ToolCallEnd
            );
        if skipped {
            return;
        }
        self.learn(&context.room.id, event).await;
    }

    /// Hands `event` of `room_id` to the memory, but an instruction, which
    /// is the application's and not the conversation's (RFC §10.1.1): what
    /// Python's `_ingest` does. A failure is logged.
    async fn learn(&self, room_id: &RoomId, event: &RoomEvent) {
        if event.r#type == EventType::Instruction {
            return;
        }
        let options = IngestOptions {
            channel_id: Some(self.channel_id.clone()),
        };
        if let Err(error) = self.memory.ingest(room_id, event, options).await {
            tracing::warn!(target: "roomkit::ai", room_id = %room_id, %error, "memory ingestion failed");
        }
    }

    /// What a turn on `event` reads of the room (RFC §20.1): `context` with
    /// its history as the memory retrieved it from the channel's view, the
    /// channel's own tool rows kept beside it for the rounds it replays
    /// (RFC §6.4), and what else the memory answered; nothing of the memory
    /// for an instruction that stands alone, which reads none of the room
    /// (RFC §10.1.1 rule 7), the kit's `attached` reader asked of none of
    /// its events (Python's `_visible_memory` returns before it reads them).
    /// The memory reads the room within the turn's
    /// `footprint` ([`crate::memory::current_turn_footprint`]).
    ///
    /// The memory reads the room's messages and the turn's event, as
    /// Python's turn context holds them: the channel's earlier rounds are
    /// read apart, so that they take none of its window. It reads each
    /// message as the model does, the media the kit's `attached` reader
    /// names among its parts (RFC §6.4), so that it measures and
    /// summarizes what the turn sends.
    async fn recalled(
        &self,
        event: &RoomEvent,
        context: &RoomContext,
        (stands_alone, footprint): (bool, TurnFootprint),
        attached: Option<&roomkit::AttachedMedia>,
    ) -> Result<Recalled, ChannelError> {
        let (rows, viewed): (Vec<&RoomEvent>, Vec<&RoomEvent>) = context
            .recent_events
            .iter()
            .partition(|past| self.is_own_tool_row(past) || self.is_own_instruction(past));
        let MemoryResult {
            messages,
            events,
            notes,
            speakers,
        } = if stands_alone {
            MemoryResult::default()
        } else {
            let viewed = RoomContext {
                recent_events: viewed
                    .into_iter()
                    .filter(|past| {
                        !roomkit_core::rules::transcript::voice_cut_record(
                            past,
                            &self.channel_id,
                            context,
                        )
                    })
                    .map(|past| with_attached_media(past, attached))
                    .collect(),
                ..context.clone()
            };
            let options = RetrieveOptions {
                channel_id: Some(self.channel_id.clone()),
            };
            // Called within the footprint's scope: a memory may read it
            // before it returns its future.
            let read = async {
                self.memory
                    .retrieve(&event.room_id, event, &viewed, options)
                    .await
            };
            measured(footprint, read).await?
        };
        let mut recent_events = events;
        recent_events.retain(|e| {
            !roomkit_core::rules::transcript::voice_cut_record(e, &self.channel_id, context)
        });
        recent_events.extend(rows.into_iter().cloned());
        // A copy of a mark split over its consecutive user messages is cut,
        // and so, by the conversation, is one running from the user messages
        // it ends on into the turns after them (RFC §6.4).
        let messages = split_copies_cut(messages.into_iter().map(runtime_or_cleaned).collect());
        Ok(Recalled {
            history: RoomContext {
                recent_events,
                ..context.clone()
            },
            memory: TurnMemory {
                notes,
                speakers,
                ends_on: ending_texts(&messages),
                ..TurnMemory::default()
            },
            messages,
        })
    }

    /// Who takes part besides the agent in `context`'s room, by their
    /// labels (RFC §6.4); no one for an instruction that stands alone,
    /// which reads none of the room (RFC §10.1.1 rule 7). Python's
    /// `AIChannel._people`.
    fn people(&self, context: &RoomContext, stands_alone: bool) -> Vec<String> {
        if stands_alone {
            return Vec::new();
        }
        people_taking_part(context, &self.channel_id)
    }

    /// What the turn's history replays of the channel's earlier turns in
    /// `context`, each piece as its messages: their rounds of tool calls
    /// (RFC §6.4), then the instructions they read (RFC §10.1.1); none for
    /// an instruction that stands alone, which reads none of the room (rule
    /// 7). Python's `EarlierTurns`, as `_measure_turn` counts it.
    fn replayed(&self, context: &RoomContext, stands_alone: bool) -> Vec<Replayed> {
        if stands_alone {
            return Vec::new();
        }
        let rows: Vec<RoomEvent> = context
            .recent_events
            .iter()
            .filter(|past| self.is_own_tool_row(past) || self.is_own_instruction(past))
            .cloned()
            .collect();
        let room = context.room.id.as_str();
        earlier_turns(&rows, &self.channel_id, &|placeholder| {
            self.eviction.holds(room, placeholder)
        })
    }

    /// The images this channel's tool calls in `room` returned that ride
    /// the turn's input (RFC §6.4); none for a turn that `stands_alone` or
    /// a model that does not see (`vision`). Python's `_turn_images`.
    fn turn_media(&self, room: &RoomId, stands_alone: bool, vision: bool) -> TurnMedia {
        if stands_alone || !vision {
            return TurnMedia::default();
        }
        self.media.tool_usage.media(room)
    }

    /// Drops what the channel keeps for `room` (RFC §6.4, §10.6.3): the
    /// author images its provider refused there, its tools' images, and
    /// the skills active there, which its next turn reads again from the
    /// store, its stored tool results and task plan. Python's `_forget_room`.
    fn forget_room(&self, room: &RoomId) {
        self.media.refused.forget(room);
        self.media.tool_usage.forget(room);
        self.eviction.forget(room.as_str());
        if let Some(planner) = &self.planner {
            planner.forget(room);
        }
        if let Some(skills) = &self.skills {
            skills.forget(room);
        }
    }

    /// What the images the turn's `history` and its input `event` carry
    /// become (RFC §6.4); for a model that does not see, a mention that it
    /// does not see them. A reference resolves through the agent's own
    /// resolver, else the `kit`'s. Python's `_author_images`.
    async fn author_images(
        &self,
        (event, history): (&RoomEvent, &RoomContext),
        kit: &KitMedia,
        vision: bool,
    ) -> AuthorImages {
        let events: Vec<&RoomEvent> = history.recent_events.iter().chain([event]).collect();
        if !vision {
            return unseen_images(&events);
        }
        let room = &history.room.id;
        let resolver = Resolver::of(self.media.resolver.as_deref(), kit.resolver.as_ref());
        let refused = self.media.refused.of(room);
        let limit = self.media.max_author_images;
        author_images(&events, room, resolver, limit, &refused).await
    }

    /// `context`'s events from the channel's 60th latest tool-call row on,
    /// a start and an end for each of its 30 latest calls, which its tool
    /// memory and its skills' activations are rebuilt from, whole when it
    /// holds fewer: Python's usage loader reads those (`TOOL_MEMORY_CALLS`),
    /// where the turn's history reads every round since its first message.
    fn tool_memory_rows<'a>(&self, context: &'a RoomContext) -> &'a [RoomEvent] {
        let events = &context.recent_events;
        let from = events
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, past)| self.is_own_tool_row(past))
            .nth(TOOL_MEMORY_ROWS - 1)
            .map_or(0, |(at, _)| at);
        events.get(from..).unwrap_or_default()
    }

    /// Whether `event` is one of the channel's own copies of an instruction
    /// its turn read (RFC §10.1.1), which its history replays and no memory
    /// reads.
    fn is_own_instruction(&self, event: &RoomEvent) -> bool {
        event.source.channel_id == self.channel_id && event.r#type == EventType::InstructionRead
    }

    /// Whether `event` is one of the channel's tool-call rows.
    fn is_own_tool_row(&self, event: &RoomEvent) -> bool {
        event.source.channel_id == self.channel_id
            && matches!(
                event.r#type,
                EventType::ToolCallStart | EventType::ToolCallEnd
            )
    }

    /// The source of the channel's rows.
    fn source(&self) -> EventSource {
        EventSource {
            direction: EventDirection::Outbound,
            ..EventSource::new(self.channel_id.clone(), ChannelType::AI)
        }
    }
}

/// What an AI channel takes: text, rich content and media whatever its
/// model sees, each media read by the channel itself, so that the event a
/// turn answers reads as the same event does in its history (RFC §6.4).
/// Python's `ai_channel_capabilities`.
fn ai_channel_capabilities() -> ChannelCapabilities {
    let mut capabilities = ChannelCapabilities::default();
    capabilities.media_types.extend([
        roomkit::model::ChannelMediaType::Rich,
        roomkit::model::ChannelMediaType::Media,
    ]);
    capabilities.supports_rich_text = true;
    capabilities.supports_media = true;
    capabilities
}

/// Serves the person's tools `human` defines, and the names it serves that
/// `toolbox` declares already, before their own toolset (RFC §9.3): the
/// tools, and the token of the channel's registration on their handler, 0
/// until a kit registers the channel.
///
/// # Errors
///
/// [`AiError::DuplicateTool`] for a definition under a name the channel
/// serves already, or given twice (RFC §21.1).
fn serve_human_input(
    toolbox: &mut Toolbox,
    human: HumanInputToolHandler,
) -> Result<(HumanInputToolHandler, Arc<AtomicU64>), AiError> {
    let toolset = human.toolset();
    let defined = human.tools();
    let declared_elsewhere: Vec<String> = human
        .tool_names()
        .iter()
        .filter(|name| !defined.iter().any(|tool| &tool.name == *name))
        .cloned()
        .collect();
    toolbox.add_person(Arc::clone(&toolset), defined)?;
    toolbox.intercept(toolset, &declared_elsewhere);
    Ok((human, Arc::default()))
}

/// The handler that serves a call with the host's handler `host` holds at
/// the time of the call; with none, it declines the call, which the
/// channel's own tools may serve.
fn host_handler(host: &Arc<RwLock<Option<ToolHandler>>>) -> ToolHandler {
    let host = Arc::clone(host);
    ToolHandler::new(move |name, arguments| {
        let current = host.read().unwrap_or_else(PoisonError::into_inner).clone();
        async move {
            match current {
                Some(handler) => handler.call(name, arguments).await,
                None => Err(ToolError::unserved(format!(
                    "no tool handler serves {name}"
                ))),
            }
        }
    })
}

/// The participant whose event woke the turn, as its tools read it
/// (Python's `actor_id`): the event's participant, but none when that id
/// names a participant the room reached through other channels only, as
/// Python's `People.names_another` reads it (RFC §5.5).
fn turn_actor(event: &RoomEvent, participants: &[Participant]) -> Option<String> {
    let id = event.source.participant_id.as_ref()?.as_str();
    let channel = &event.source.channel_id;
    let known = participants.iter().any(|record| record.id.as_str() == id);
    let named_directly = participants.iter().any(|record| {
        let names = record.id.as_str() == id
            || record
                .identity_id
                .as_ref()
                .is_some_and(|identity| identity.as_str() == id);
        names && record.connected_via.contains(channel)
    });
    (!known || named_directly).then(|| id.to_owned())
}

/// Refuses a tool `toolbox` serves under one of the names a channel given
/// skills keeps for its own.
fn reserve_skill_names(toolbox: &Toolbox) -> Result<(), AiError> {
    match toolbox
        .declared(&ToolPolicy::default())
        .into_iter()
        .find(|tool| SkillTools::RESERVED_NAMES.contains(&tool.name.as_str()))
    {
        Some(tool) => Err(AiError::DuplicateTool { name: tool.name }),
        None => Ok(()),
    }
}

/// The MCP servers' instructions the channel's turns write after their
/// prompt (RFC §21.2), each under its server's label.
fn instructions_of(servers: &[(String, Option<String>)]) -> Result<ServerInstructions, AiError> {
    let mut instructions = ServerInstructions::default();
    for (label, published) in servers {
        instructions.add(label, published.as_deref())?;
    }
    Ok(instructions)
}

/// How many of the channel's latest tool-call rows its tool memory is
/// rebuilt from: a start and an end for each of the 30 calls Python's usage
/// loader reads (`TOOL_MEMORY_CALLS`).
const TOOL_MEMORY_ROWS: usize = 60;

/// The default memory: a window of the room's `max_events` latest events.
fn sliding_window(max_events: usize) -> Arc<dyn MemoryProvider> {
    Arc::new(SlidingWindowMemory::new(SlidingWindowMemoryOptions {
        max_events,
    }))
}

/// The skill tools a registry given serves, added to `toolbox`: one with no
/// skill declares none, and a turn's own registry may still be read (Python's
/// constructor, RFC §24.3).
fn serve_skills(
    toolbox: &mut Toolbox,
    skills: Option<SkillRegistry>,
    in_prompt: bool,
    executor: Option<Arc<dyn ScriptExecutor>>,
) -> Result<Option<Arc<SkillTools>>, AiError> {
    let Some(skills) = skills else {
        return Ok(None);
    };
    let skill_tools = Arc::new(SkillTools::new(skills, in_prompt, executor));
    let own: Arc<dyn DynToolset> = Arc::<SkillTools>::clone(&skill_tools);
    toolbox.add_skills(own, skill_tools.declared(), &SkillTools::RESERVED_NAMES)?;
    Ok(Some(skill_tools))
}

/// Refuses a bound of zero: a call's (`tool_timeout`), a tool's own
/// (`tool_timeouts`, RFC §21.6), as Python's constructor raises
/// `ValueError` for each.
fn refuse_zero_bounds(
    tool_timeout: Option<Duration>,
    tool_timeouts: &BTreeMap<String, Option<Duration>>,
) -> Result<(), AiError> {
    if tool_timeout.is_some_and(|bound| bound.is_zero()) {
        return Err(AiError::ToolTimeout);
    }
    if let Some((name, _)) = tool_timeouts
        .iter()
        .find(|(_, bound)| bound.is_some_and(|bound| bound.is_zero()))
    {
        return Err(AiError::ToolTimeoutOf { name: name.clone() });
    }
    Ok(())
}

/// Refuses a tool definition whose name no vendor accepts (RFC §6.7), as
/// Python's `AITool` refuses as it is built.
fn refuse_tool_names(tools: &[ToolEntry]) -> Result<(), AiError> {
    tools.iter().try_for_each(|entry| match entry {
        ToolEntry::Definition(definition) => AiTool::checked(&definition.name),
        // Python reads a `Tool`'s definition in its constructor's tool
        // surface, as `served_by` does here; a source's tools are read at
        // each turn.
        ToolEntry::Tool(_) | ToolEntry::Schema(_) | ToolEntry::Source(_) => Ok(()),
    })
}

/// What an AI channel declares and what serves it: Python's
/// `_init_tool_surface`.
struct ToolSurface {
    toolbox: Toolbox,
    tool_handler: Arc<RwLock<Option<ToolHandler>>>,
    host_tools: HostTools,
    human_input: Option<(HumanInputToolHandler, Arc<AtomicU64>)>,
    skills: Option<Arc<SkillTools>>,
    planner: Option<Arc<TaskPlanner>>,
    /// The store of large results the re-read serves (RFC §21.5).
    eviction: Arc<ToolEviction>,
}

/// The channel's tool surface, the re-read of stored results reserved
/// first, then the host's tools, a person's and the skills'.
///
/// # Errors
///
/// [`AiError::DuplicateTool`] for a tool given twice, or one under a tool
/// the channel serves itself, [`AiError::ToolSearchName`] for one under a name
/// Tool Search keeps (RFC §21.1).
fn tool_surface(
    (channel_id, search, evict_threshold_tokens): (&ChannelId, &ToolSearch, u64),
    tool_handler: Option<ToolHandler>,
    tools: Vec<ToolEntry>,
    human_input_handler: Option<HumanInputToolHandler>,
    (skills, skills_in_prompt, executor): (
        Option<SkillRegistry>,
        bool,
        Option<Arc<dyn ScriptExecutor>>,
    ),
    planning: bool,
) -> Result<ToolSurface, AiError> {
    let mut toolbox = Toolbox::default();
    // The re-read of stored results, which no tool may take (RFC §21.5).
    let eviction = Arc::new(ToolEviction::new(evict_threshold_tokens));
    toolbox.add_reread(channel_id.as_str(), Arc::new(Reread(Arc::clone(&eviction))));
    // The names Tool Search keeps for itself, before any tool takes one.
    if search.reserves_names() {
        let names = TOOL_SEARCH_INFRA_TOOL_NAMES.map(str::to_owned);
        toolbox.reserve(channel_id.as_str(), names);
    }
    // The host's handler is read at each call, so that a handler set
    // later serves the next calls (Python's `tool_handler` setter).
    let tool_handler = Arc::new(RwLock::new(tool_handler));
    // Always a slot for the host's handler: it serves the tools a
    // generation hook adds, a handler set later included (RFC §6.4).
    let application = host_handler(&tool_handler);
    let (given, tools) = host_entries(tools);
    let (definitions, extracted) = crate::extract_tools(tools)?;
    for tool in &definitions {
        AiTool::checked(&tool.name)?;
    }
    let composed = extracted
        .map(|handler| crate::compose_tool_handlers(vec![application.clone(), handler]))
        .transpose()?;
    let serving = composed.clone().unwrap_or(application);
    let handles = definitions
        .iter()
        .cloned()
        .map(crate::AiToolHandle::new)
        .collect::<Vec<_>>();
    toolbox.add_handler(crate::tools::serving(serving), definitions)?;
    let host_tools = HostTools::new(channel_id.as_str(), given, &handles, composed)?;
    // A registry given, an empty one too, reserves the skill tools' names
    // against the host's tools, then a person's, as Python's constructor does.
    if skills.is_some() {
        reserve_skill_names(&toolbox)?;
    }
    let human_input = human_input_handler
        .map(|human| serve_human_input(&mut toolbox, human))
        .transpose()?;
    if skills.is_some() {
        reserve_skill_names(&toolbox)?;
    }
    let skills = serve_skills(&mut toolbox, skills, skills_in_prompt, executor)?;
    let planner = planning.then(|| Arc::new(TaskPlanner::default()));
    if let Some(planner) = &planner {
        toolbox.add_planner(Arc::clone(planner))?;
    }
    Ok(ToolSurface {
        toolbox,
        tool_handler,
        host_tools,
        human_input,
        skills,
        planner,
        eviction,
    })
}

/// The host's `tools` as given, each a definition or a tool source at its
/// place, and the definitions and tools serving themselves alone, which
/// the host's handler serves (Python's `host_tools`).
fn host_entries(tools: Vec<ToolEntry>) -> (Vec<Given>, Vec<ToolEntry>) {
    let mut given = Vec::with_capacity(tools.len());
    let mut others = Vec::with_capacity(tools.len());
    for (position, entry) in tools.into_iter().enumerate() {
        match entry {
            ToolEntry::Source(source) => given.push(Given::Source(position, source)),
            ToolEntry::Definition(_) | ToolEntry::Tool(_) | ToolEntry::Schema(_) => {
                given.push(Given::Definition);
                others.push(entry);
            }
        }
    }
    (given, others)
}

/// Refuses a pattern of `policy` holding a bracket, which a pattern reads
/// as itself (RFC §21.1): a rule written as a character class would cover
/// none of the names it was written for.
fn checked_policy(policy: ToolPolicy) -> Result<ToolPolicy, AiError> {
    match policy
        .allow
        .iter()
        .chain(&policy.deny)
        .find(|pattern| pattern.contains(['[', ']']))
    {
        Some(pattern) => Err(AiError::ToolPattern {
            pattern: pattern.clone(),
        }),
        None => Ok(policy),
    }
}

impl<P: AiProvider> AiChannel<P> {
    /// The conversation a turn reads of `read`, its event as the model reads
    /// it, and of `history`, with what `memory` adds.
    fn conversation(
        &self,
        (read, history): (&RoomEvent, &RoomContext),
        memory: &TurnMemory,
        images: &AuthorImages,
        (vision, thinking): (bool, bool),
    ) -> TurnConversation {
        let reader = TurnReader {
            images,
            vision,
            describer: self.media.describer.as_ref(),
        };
        // A replayed placeholder offers its id only while the room still
        // stores its result (RFC §6.4).
        let room = history.room.id.as_str();
        let resolves: &dyn Fn(&str) -> bool =
            &|placeholder: &str| self.eviction.holds(room, placeholder);
        let reading = (|said: &RoomEvent| reader.read(said), resolves);
        if thinking {
            roomkit_core::rules::transcript::conversation_for_thought(
                &self.channel_id,
                read,
                history,
                memory,
                reading,
            )
        } else {
            conversation_with_input(&self.channel_id, read, history, usize::MAX, memory, reading)
        }
    }

    /// Measure the turn before memory reads the room, using the notes
    /// captured for the same request and the history it may replay.
    fn measure_turn(
        &self,
        looped: &Loop,
        context: &RoomContext,
        stands_alone: bool,
        notes: &[String],
    ) -> TurnFootprint {
        let people = self.people(context, stands_alone);
        let replayed = self.replayed(context, stands_alone);
        looped.footprint(&replayed, &people, notes)
    }

    /// What the calls of a turn answering `event` in `context`'s room read:
    /// the room, the kit's `turn`, whether it stands alone, and who acts.
    fn tool_context(
        &self,
        (event, context): (&RoomEvent, &RoomContext),
        turn: Option<roomkit::TurnHost>,
        stands_alone: bool,
    ) -> ToolContext {
        let callbacks = self.channel_callbacks(&context.room.id, turn.as_ref());
        let mut tools = ToolContext::new(context.room.id.clone(), self.channel_id.clone())
            .reading_room(&context.room.metadata)
            .within(turn)
            .standing_alone(stands_alone)
            .acting_for(turn_actor(event, &context.participants))
            .opened_by(roomkit_core::rules::reports::event_report(event));
        tools.callbacks = callbacks;
        tools
    }

    /// The turn's work within its `record`: its settings, its memory, its
    /// generation hooks, then its loop, as a stream within the kit.
    async fn prepare_turn(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
        record: TurnRecord,
        (role, added_notes, thinking): (Option<&str>, Vec<String>, bool),
    ) -> Result<(Loop, Vec<roomkit_core::rules::transcript::Message>), ChannelError> {
        let binding = without_former_vision(binding);
        let (mut looped, context, settings) = self
            .prepare_loop(&event, &binding, context, record, role, None)
            .await?;
        let stands_alone = stands_alone(&event);
        let vision = looped.provider.dyn_supports_vision();
        // Measured as the first round sends it, before the memory reads the
        // room (RFC §20).
        let mut notes = self.own_notes(&event, &context, looped.turn.as_ref()).await;
        notes.extend(worker_notes(&binding));
        notes.extend(added_notes);
        let messages = self
            .read_turn(
                &mut looped,
                (&event, &context, &settings),
                (stands_alone, vision, thinking),
                notes,
            )
            .await?;
        Ok((looped, messages))
    }

    /// Prepare the agent's loop with the catalogue supplied by its host for this turn.
    async fn prepare_loop(
        &self,
        event: &RoomEvent,
        binding: &ChannelBinding,
        context: RoomContext,
        record: TurnRecord,
        role: Option<&str>,
        host: Option<(TurnHostTools, &str)>,
    ) -> Result<(Loop, RoomContext, TurnSettings), ChannelError> {
        let turn = host.is_none().then(current_turn_host).flatten();
        // The tools the room's owner serves this turn join the agent's own
        // (RFC §10.6.5), before the turn's own, none of which is declared
        // under their names (RFC §21.1).
        let live = self.admission_toolbox()?;
        let owned = crate::tools::owner::with_owner_tools(&live, turn.as_ref())?;
        let (supplied, transcript) = host.unzip();
        let configured = if supplied.is_none() {
            self.turn_configs.resolve(binding, &context).await?
        } else {
            None
        };
        let context = self.wired_rows(event, context, turn.as_ref()).await;
        let host = match supplied {
            Some(tools) => tools,
            None => self.host_tools.for_turn().await,
        };
        let owned = self.with_host(&owned, host);
        let configured = configured.as_ref();
        let mut settings = self.turn_settings(binding, configured)?;
        let (toolbox, skills) = self.turn_toolbox(owned, configured, binding)?;
        self.warn_unoffered_human_tools(&toolbox);
        // The context is built for the provider the turn runs on (RFC §6.4).
        let request = || RouteRequest::for_input(event, &binding.room_id, transcript);
        let started = self.start_turn(request, binding, &mut settings).await?;
        let bounds = crate::turn_config::turn_bounds(&self.bounds, configured)?;
        let toolbox = self.sandbox_definitions(toolbox)?;
        let stands_alone = stands_alone(event);
        let vision = started.provider.dyn_supports_vision();
        let admits = self.turn_policy(role)?;
        let window = (&context, &*started.provider, &admits);
        let (toolbox, search) =
            self.turn_search(toolbox, window, (stands_alone, turn.is_some()))?;
        let shown = (stands_alone, search.active(), &*toolbox);
        let (policy, system_prompt, adopted) = if transcript.is_some() {
            let prompt = self
                .server_instructions
                .after(self.system_prompt().as_deref());
            (self.turn_policy(role)?, prompt, Adopted::default())
        } else {
            let (policy, prompt, layout) = self.turn_prompt_and_policy(
                binding,
                (configured, skills.as_deref()),
                &context,
                shown,
                role,
            )?;
            let mut adopted = self.provider_room(&context);
            if let Some(layout) = layout {
                adopted.metadata.insert("capability_prompt".into(), layout);
            }
            (policy, prompt, adopted)
        };
        let looped = Loop {
            views: crate::observations::Cursor::new(self.observations.clone()),
            driven: None,
            schedule: Arc::clone(&self.schedule),
            unavailable: BTreeMap::new(),
            record: record.clone(),
            provider: started.provider,
            route_request: started.asked,
            toolbox,
            policy,
            skill_gates: crate::tool_loop::SkillGates::new(skills),
            bounds,
            external_tool_handler: self.external_tool_handler.clone(),
            continuation: self.continuation.clone(),
            budget: started.budget,
            resilience: self.resilience.clone(),
            system_prompt,
            temperature: settings.temperature,
            max_tokens: settings.max_tokens,
            thinking_budget: settings.thinking_budget,
            enable_thinking: settings.enable_thinking,
            thinking_publication: self.thinking_publication(event),
            text_publication: self.text_publication(event),
            reasoning_effort: settings.reasoning_effort.clone(),
            response_schema: settings.response_schema.clone(),
            turn: turn.clone(),
            context: self.tool_context((event, &context), turn.clone(), stands_alone),
            intents: self.intents.on,
            intents_required: self.intents.required,
            intents_only: self.intents.only.clone(),
            remembered: Vec::new(),
            memory: Arc::clone(&self.memory),
            loops: Arc::clone(&self.loops),
            adopted,
            deferred: crate::tool_loop::DeferredTools::default(),
            sent_images: None,
            tool_usage: Arc::clone(&self.media.tool_usage),
            media: self.turn_media(&context.room.id, stands_alone, vision),
            telemetry: TurnTelemetry::current(),
            turn_span: None,
            search,
            said: HashMap::new(),
            repeat_guard: RepeatGuard::new(self.repeat_policy),
            reread_shown: self.eviction.has_evicted(context.room.id.as_str()),
            instruction: kept_instruction(event),
            eviction: Arc::clone(&self.eviction),
        };
        looped.resolve_tool_catalogue();
        Ok((looped, context, settings))
    }
}

/// A schema the channel is built with, refused outside the portable subset
/// (RFC §6.7), as Python's constructor raises `ValueError`.
fn portable(schema: &Map<String, Value>) -> Result<(), AiError> {
    check_portable_schema(&Value::Object(schema.clone()))
}

fn take_search(options: &mut AiChannelOptions) -> Result<ToolSearch, AiError> {
    ToolSearch::checked(
        options.tool_search,
        std::mem::take(&mut options.tool_search_pinned),
        (
            options.tool_search_threshold,
            options.tool_search_threshold_pct,
            options.tool_search_threshold_tokens,
        ),
        options.tool_search_miss_hint.take(),
    )
}

/// The bounds of a channel's loops: its round bound, its deadline (none for
/// zero) and when it warns it still runs, how many times a round with no call
/// is tried again, and its calls' bounds.
fn loop_bounds(
    (max_rounds, loop_timeout, warn_after): (u32, Option<Duration>, u32),
    max_empty_retries: u32,
    (tool_timeout, tool_timeouts): (Option<Duration>, BTreeMap<String, Option<Duration>>),
) -> Bounds {
    Bounds {
        max_rounds,
        loop_timeout: loop_timeout.filter(|timeout| !timeout.is_zero()),
        warn_after,
        max_empty_retries,
        tool_timeout,
        tool_timeouts,
    }
}

impl<P> AiChannel<P> {
    fn registered_wiring(&self) -> Option<roomkit::turns::TurnWiring> {
        self.owner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .wiring
            .clone()
    }

    /// The notes the channel adds to the turn's input (RFC §6.4): its plan,
    /// background tasks, the latest view, then the discussion's turn on `event`.
    /// Python's `_own_notes` and `discussion_notes`.
    async fn own_notes(
        &self,
        event: &RoomEvent,
        context: &RoomContext,
        turn: Option<&roomkit::TurnHost>,
    ) -> Vec<String> {
        let standalone = stands_alone(event);
        let mut notes = self.planner.as_ref().map_or_else(Vec::new, |planner| {
            planner.notes(&context.room.id, standalone)
        });
        let wiring = self.registered_wiring();
        notes.extend(tasks_note::tasks_notes(turn, wiring.as_ref(), context, standalone).await);
        if !standalone {
            notes.extend(vision_note(turn, wiring.as_ref(), context).await);
        }
        notes.extend(roomkit::discussion_notes(event));
        notes
    }
}

/// Load the owner's view once when building a turn. If the owner is
/// unreachable the conversation can still continue without the camera.
async fn vision_note(
    turn: Option<&roomkit::TurnHost>,
    wiring: Option<&roomkit::turns::TurnWiring>,
    context: &RoomContext,
) -> Option<String> {
    match roomkit::turns::TurnWiring::read_room_vision(turn, wiring, context).await {
        Ok(note) => note,
        Err(error) => {
            tracing::warn!(%error, "could not read the room's view for the turn");
            None
        }
    }
}

/// `memory`, with the channel's own `notes` (RFC §6.4) and a discussion's
/// turn on `event` read at its place (RFC §19.7.5). Python's `own_notes` and
/// `_answered_position`.
fn with_discussion_turn(event: &RoomEvent, memory: TurnMemory, notes: Vec<String>) -> TurnMemory {
    TurnMemory {
        turn_notes: notes,
        in_place: roomkit::discussion_turn(event),
        ..memory
    }
}

impl<P: AiProvider> Channel for AiChannel<P> {
    fn set_turn_wiring(&self, wiring: roomkit::turns::TurnWiring) {
        self.owner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .wiring = Some(wiring);
    }
    fn turn_wiring(&self) -> Option<roomkit::turns::TurnWiring> {
        self.registered_wiring()
    }

    fn external_tool_bridge(&self) -> Option<roomkit::external_tools::ExternalToolBridge> {
        self.external_tool_handler
            .as_ref()
            .map(|handler| handler.state().bridge())
    }

    fn channel_traces(&self) -> Option<&roomkit::ChannelTraces> {
        Some(&self.traces)
    }
    fn channel_id(&self) -> ChannelId {
        self.channel_id.clone()
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn capabilities(&self) -> ChannelCapabilities {
        self.capabilities.clone()
    }

    /// Its provider's name, or its router's with a router (Python's
    /// `provider_name`).
    fn provider_name(&self) -> Option<String> {
        if let Some(router) = &self.resilience.router {
            return Some(router.name().to_owned());
        }
        Some(self.provider.as_ref()?.name().to_owned())
    }

    /// How many turns it is running right now, each counted from its first
    /// round to its end, its stream dropped included: the tool loops that
    /// joined its steering registry, as Python's `active_turns` counts them.
    /// A caller retiring the channel waits for zero before closing it.
    fn active_turns(&self) -> usize {
        self.loops.running()
    }

    /// The events a turn reads: Python's `recent_events_window`, its
    /// memory's.
    fn recent_events_window(&self) -> usize {
        self.memory.recent_events_window()
    }

    /// An AI channel takes no inbound message, as Python's refuses one: a
    /// message sent on its channel is refused before anything enters the
    /// room, so that nothing is stored under its id that it did not write.
    fn handle_inbound(
        &self,
        _message: InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        future::ready(Err("AI channel does not accept inbound messages".into()))
    }

    /// A room the channel joins starts from nothing it kept for an earlier
    /// room of the same id (RFC §6.4, §10.6.3): Python's
    /// `on_room_attached`, its `_forget_room`.
    async fn on_room_attached(
        &self,
        room_id: RoomId,
        _binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        self.forget_thought(&room_id).await;
        if let Some(policy) = &self.speech.policy {
            policy.forget_room(room_id.as_str())?;
        }
        self.forget_room(&room_id);
        Ok(())
    }

    /// What the channel keeps for the room goes with the binding (RFC
    /// §6.4, §10.6.3): the images its provider refused there, the images
    /// its tools returned there, which it replays no more, and the skills
    /// active there, and its stored tool results. Python's `on_room_detached`,
    /// its `_forget_room`.
    async fn on_room_detached(&self, room_id: RoomId) -> Result<(), ChannelError> {
        self.forget_thought(&room_id).await;
        if let Some(policy) = &self.speech.policy {
            policy.forget_room(room_id.as_str())?;
        }
        self.forget_room(&room_id);
        Ok(())
    }

    /// A committed event of `room_id` for the memory, a discussion's (RFC
    /// §19.7.5 rule 3), wherever the channel runs.
    async fn on_room_event(&self, room_id: RoomId, event: RoomEvent) -> Result<(), ChannelError> {
        self.learn(&room_id, &event).await;
        Ok(())
    }

    /// An intelligence channel is not delivered to: its turn is its
    /// `on_event()`.
    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        future::ready(Ok(ChannelOutput::empty()))
    }

    async fn on_event(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        let scope =
            roomkit::turns::DirectPrompt::of(&context.room, &event, &self.channel_id, &binding);
        Box::pin(scope.run(self.admitted(event, binding, context))).await
    }

    /// Whether its turns in a room run one after the other
    /// (`serialize_room_turns`, or `steer_room_turns`).
    fn serializes_room_turns(&self) -> bool {
        self.room_turns.serialized
    }

    /// Whether a message that comes while its turn runs in the room is read
    /// by that turn (`steer_room_turns`).
    fn steers_room_turns(&self) -> bool {
        self.room_turns.steered
    }

    /// Steers the loops of the turn `turn_id` (RFC §10.6.8), as the kit's
    /// turn executor applies a `steer`.
    fn steer_turn(&self, directive: &SteeringDirective, turn_id: &str) -> Option<usize> {
        let options = SteerOptions {
            turn_id: Some(turn_id.to_owned()),
            ..SteerOptions::default()
        };
        Some(self.loops.steer(directive, options).unwrap_or(0))
    }

    /// What the room's owner knows of the channel (RFC §10.6.2), its turns
    /// declaring the tools the owner serves (RFC §10.6.5), as Python's
    /// `AIChannel.declaration()` says.
    fn declaration(&self) -> ChannelDeclaration {
        ChannelDeclaration {
            channel_id: self.channel_id(),
            channel_type: ChannelType::AI,
            category: ChannelCategory::Intelligence,
            capabilities: self.capabilities(),
            takes_owner_tools: true,
            recent_events_window: self.recent_events_window(),
            serializes_room_turns: Channel::serializes_room_turns(self),
            steers_room_turns: Channel::steers_room_turns(self),
            thinks_while_listening: self.thinks_while_listening(),
            identity: None,
        }
    }

    /// The names of the tools the channel serves itself, which a tool its
    /// kit sets up on it may not take (RFC §21.1), as Python's registry's
    /// `own_names`.
    fn own_tool_names(&self) -> Vec<String> {
        self.host_toolbox(&self.toolbox)
            .own_names()
            .cloned()
            .collect()
    }

    /// Cuts the running turns' calls and waits up to five seconds for their
    /// loops, sparing the caller's own loop and call (RFC §9.3). Then closes
    /// its memory, as Python's `close()`, and settles the requests its
    /// person's tools still have open. The provider or the router it was
    /// handed stays open, its owner's (RFC §6.4), as what serves its other
    /// tools is the host's to close.
    async fn close(&self) {
        self.loops.end_running_turns().await;
        self.close_minds().await;
        self.memory.close().await;
        if let Some((human, registration)) = &self.human_input {
            let registration = registration.load(Ordering::Acquire);
            let options = CloseOptions {
                channel_id: Some(self.channel_id.to_string()),
                registration: (registration != 0).then_some(registration),
            };
            human.handler().close(options).await;
        }
        if let Some(executor) = &self.script_executor {
            executor.close().await;
        }
        if let Some(sandbox) = &self.sandbox {
            sandbox.0.close().await;
        }
    }

    /// The handler its person's tools keep their requests in, which the
    /// kit wires at registration, as Python's `_wire_ai_channel`.
    fn human_input_handler(&self) -> Option<roomkit::human_input::HumanInputHandler> {
        Some(self.human_input.as_ref()?.0.handler().clone())
    }

    /// Keeps the token of its registration on its handler, which the kit
    /// takes once it registered the channel: the one a kit registered last
    /// owns its id's requests, and its close names it (RMK-1201).
    fn human_input_registered(&self, registration: u64) {
        if let Some((_, kept)) = &self.human_input {
            kept.store(registration, Ordering::Release);
        }
    }
}

/// Whether `event` is an instruction that stands alone, which reads none
/// of the room's working state (RFC §10.1.1 rule 7).
fn stands_alone(event: &RoomEvent) -> bool {
    event.r#type == EventType::Instruction
        && event.metadata.get(STANDALONE) == Some(&Value::Bool(true))
}

impl<P> fmt::Debug for AiChannel<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiChannel")
            .field("channel_id", &self.channel_id)
            .field("toolbox", &self.toolbox)
            .field("policy", &self.policy)
            .field("bounds", &self.bounds)
            .field("turn_budget_tokens", &self.turn_budget_tokens)
            .field("turn_budget_usd", &self.turn_budget_usd)
            .field("skills", &self.skills.is_some())
            .field("tool_call_intents", &self.intents.on)
            .finish_non_exhaustive()
    }
}

/// Restore a persisted binding's own instructions before resolving turn
/// configuration. A camera description is never an instruction (RFC §12.8.7).
fn without_former_vision(mut binding: ChannelBinding) -> ChannelBinding {
    if let Some(base) = binding.metadata.shift_remove("_base_system_prompt") {
        let prompt = if base.as_str().is_some_and(|text| !text.is_empty()) {
            base
        } else {
            Value::Null
        };
        binding.metadata.insert("system_prompt".into(), prompt);
    }
    binding
}

/// The binding metadata key of an instruction a strategy gives one turn of
/// the channel: the supervisor's task-formulation pass (RFC §19.7.3).
/// Python's `TURN_INSTRUCTION`, which roomkit's supervisor writes.
const TURN_INSTRUCTION: &str = "_turn_instruction";

/// The binding metadata key of the results of the workers a strategy ran on
/// the images of the message this one turn answers (RFC §19.7.3). Python's
/// `WORKER_NOTES`, which roomkit's supervisor writes.
const WORKER_NOTES: &str = "_worker_notes";

/// The workers' results `binding` carries for its turn, a note beside what
/// the author sent: a copy of a runtime mark a worker wrote is replaced
/// (RFC §6.4).
fn worker_notes(binding: &ChannelBinding) -> Option<String> {
    binding
        .metadata
        .get(WORKER_NOTES)
        .and_then(Value::as_str)
        .filter(|notes| !notes.is_empty())
        .map(roomkit_core::rules::transcript::without_mark_copies)
}

/// `prompt`, then the instruction `binding` carries for its turn, a blank
/// line between them (Python's `with_turn_instruction`).
fn with_turn_instruction(prompt: Option<String>, binding: &ChannelBinding) -> Option<String> {
    let Some(instruction) = binding
        .metadata
        .get(TURN_INSTRUCTION)
        .and_then(Value::as_str)
        .filter(|instruction| !instruction.is_empty())
    else {
        return prompt;
    };
    Some(match prompt.filter(|prompt| !prompt.is_empty()) {
        Some(prompt) => format!("{prompt}\n\n{instruction}"),
        None => instruction.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use pretty_assertions::assert_eq;
    use roomkit::model::Metadata;

    use super::*;
    use crate::provider::AiImagePart;
    use crate::testing::ScriptedProvider;
    use crate::{ToolResult, ToolResultPart};

    // Python: tests/orchestration/test_turn_instruction_isolation.py::test_the_instruction_follows_the_prompt_the_turn_would_have_had
    // Python: tests/orchestration/test_turn_instruction_isolation.py::test_two_rooms_in_parallel_never_share_the_instruction
    // (the instruction rides one turn's binding, never the channel)
    #[test]
    fn a_turn_s_instruction_follows_the_prompt_it_would_have_had() {
        let room = RoomId::new("r1").unwrap_or_else(|error| panic!("{error}"));
        let channel = ChannelId::new("sup").unwrap_or_else(|error| panic!("{error}"));
        let mut binding = ChannelBinding::new(channel, room, ChannelType::AI);
        let prompt = Some("Per-room persona.".to_owned());
        assert_eq!(with_turn_instruction(prompt.clone(), &binding), prompt);
        binding
            .metadata
            .insert(TURN_INSTRUCTION.to_owned(), Value::from("Name the topic."));
        assert_eq!(
            with_turn_instruction(prompt, &binding).as_deref(),
            Some("Per-room persona.\n\nName the topic.")
        );
        assert_eq!(
            with_turn_instruction(None, &binding).as_deref(),
            Some("Name the topic.")
        );
    }

    /// RFC §6.4, §10.6.3: a detach alone, as an executor discarding a stale
    /// room calls it, drops the room's refused images, its tools' images
    /// and its active skills, and no other room's.
    // Python: tests/test_turns_channel_control.py::test_detaching_an_ai_channel_drops_everything_it_kept_for_the_room,
    // of what roomkit-rs keeps.
    #[tokio::test]
    async fn a_detach_forgets_what_the_room_kept_alone() {
        let id = ChannelId::new("ai1").unwrap();
        let mut agent =
            AiChannel::new(id, ScriptedProvider::new([]), AiChannelOptions::default()).unwrap();
        let skills = Arc::new(SkillTools::new(SkillRegistry::default(), false, None));
        agent.skills = Some(Arc::clone(&skills));
        let (room, other) = (RoomId::new("r1").unwrap(), RoomId::new("r2").unwrap());
        let image = ToolResult::Parts(vec![ToolResultPart::Image(AiImagePart {
            url: "data:image/png;base64,AAAA".to_owned(),
            mime_type: Some("image/png".to_owned()),
        })]);
        for at in [&room, &other] {
            let refused = HashSet::from([("data:image/png;base64,AQID".to_owned(), 0)]);
            agent.media.refused.add(at, &refused);
            agent
                .media
                .tool_usage
                .record(at, "draw", &Metadata::new(), &image, None);
            skills.activated(at, "doc-helper");
        }
        Channel::on_room_detached(&agent, room.clone())
            .await
            .unwrap();
        let kept = |at: &RoomId| {
            let images = agent.media.tool_usage.media(at);
            let active = skills.active_names(at);
            (
                agent.media.refused.of(at).len(),
                images.replayed().is_empty(),
                active.len(),
            )
        };
        assert_eq!((kept(&room), kept(&other)), ((0, true, 0), (1, false, 1)));
    }
}
