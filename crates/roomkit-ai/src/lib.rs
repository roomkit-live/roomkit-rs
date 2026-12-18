//! The AI channel of RoomKit, over any model provider (RFC §6.4, §6.7,
//! Appendix A.9), in the Python implementation's shape.
//!
//! - [`AiChannel`]: Python's `AIChannel`, an intelligence channel whose
//!   turn runs one tool loop, the same for every provider (step 4,
//!   decision 6): generate, run the tools the model calls, hand back their
//!   results, generate again. [`AiChannelOptions`] holds Python's keywords.
//! - [`AiProvider`]: a model, Python's provider contract: an
//!   [`AiContext`] in, an [`AiResponse`] out, or its structured stream of
//!   [`StreamEvent`]s (text, calls, the end), which the tool loop reads.
//!   The vendors' providers implement it outside this repository
//!   (roomkit-providers); [`MockAiProvider`], Python's `MockAIProvider`,
//!   answers from a list.
//! - [`AiTool`], [`ToolHandler`], [`Tool`], [`ToolSource`] and
//!   [`ToolEntry`]: the tools a channel declares, the handler serving them
//!   by name, the tools that serve themselves, and the sources it reads
//!   again at each turn; an MCP server gives its tools and its handler, or
//!   is a source itself (`roomkit-mcp`).
//! - [`ToolPolicy`]: which tools the model may call (RFC §21.1).
//! - [`AiRouter`]: what picks each turn's provider, for a channel built with
//!   [`AiChannel::routed`] (RFC §6.4); [`FallbackRouter`] hands a
//!   generation whose retries are spent to another provider.
//! - [`image`]: image generation (RFC §25), Python's
//!   `roomkit.providers.image`: an [`ImageResult`](image::ImageResult)
//!   is a `data:` URI an [`AiImagePart`] takes as it is.
//! - [`knowledge`]: the knowledge sources a retrieval memory searches
//!   (RFC §20.2), Python's `roomkit.knowledge`.
//! - [`memory`]: where a turn reads its history (RFC §20), Python's
//!   `roomkit.memory`: [`MemoryProvider`](memory::MemoryProvider), and
//!   [`SlidingWindowMemory`](memory::SlidingWindowMemory), the default.
//! - [`SkillRegistry`]: the skills of the host's directories (RFC §24),
//!   which the channel lists in its system prompt and the model activates.
//! - The instructions an MCP server publishes, which the system prompt
//!   carries under the host's label for the server, in a block they cannot
//!   close ([`AiChannelOptions::server_instructions`], RFC §21.2).
//!
//! A call runs through its gate (RFC §21.1), then the kit's tool hooks
//! (RFC §9.3), which the channel reaches through its turn
//! ([`roomkit::current_turn_host`]): `BEFORE_TOOL_USE` before it runs,
//! `ON_TOOL_CALL` once it ended. A handler reads the call it serves with
//! [`current_tool_call`].
//!
//! ```
//! use roomkit::RoomKit;
//! use roomkit::model::ChannelId;
//! use roomkit_ai::{
//!     AiChannel, AiChannelOptions, AiTool, MockAiProvider, MockAiProviderOptions, ToolHandler,
//!     ToolPolicy, ToolResult,
//! };
//! use serde_json::json;
//!
//! let lookup = AiTool {
//!     parameters: json!({ "type": "object", "properties": { "order": { "type": "string" } } }),
//!     ..AiTool::new("lookup_order", "Find an order by its number")?
//! };
//! let handler = ToolHandler::new(|_name, _arguments| async {
//!     Ok(ToolResult::Json(json!({ "status": "shipped" })))
//! });
//! let model = MockAiProvider::new(MockAiProviderOptions {
//!     responses: vec!["Hello.".into()],
//!     ..MockAiProviderOptions::default()
//! });
//! let options = AiChannelOptions {
//!     system_prompt: Some("You answer a shop's customers.".into()),
//!     tools: vec![lookup.into()],
//!     tool_handler: Some(handler),
//!     tool_policy: Some(ToolPolicy::new(roomkit_ai::ToolPolicyOptions {
//!         deny: vec!["admin_*".into()],
//!         ..Default::default()
//!     })?),
//!     ..AiChannelOptions::default()
//! };
//! let agent = AiChannel::new(ChannelId::new("assistant")?, model, options)?;
//! let kit = RoomKit::new(Default::default());
//! kit.register_channel(agent)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod agent;
mod author_images;
mod channel;
mod classifier_dispatch;
pub mod classifiers;
pub use classifier_dispatch::{ClassifierDispatchPolicy, ClassifierDispatchPolicyOptions};
mod continuation;
mod decimal_digits;
mod numeric_literal;
#[doc(hidden)]
pub use numeric_literal::numeric_literal;
mod error;
mod human_input;
pub mod image;
pub mod knowledge;
mod loop_events;
pub mod memory;
mod mock;
pub mod orchestration;
mod planning;
mod provider;
mod tool_name_rule;

pub use self::tool_name_rule::ToolNameRule;
mod router;
pub mod tasks;
pub use author_images::ImageResolver;
mod handoff;
mod rows;
pub mod sandbox;
pub mod scoring;
mod server_instructions;
#[doc(hidden)]
pub use server_instructions::ServerInstructions;
pub mod vision;
mod voice_stage;
#[doc(hidden)]
pub use voice_stage::VoiceAgent;
mod shared;
mod shared_context;
mod turn_wiring;
pub use turn_wiring::TurnWiringExt;
mod shutdown;
#[doc(hidden)]
pub use shutdown::ToolCallOrigin;
#[doc(hidden)]
pub mod execution;
mod observations;
pub use self::observations::{ModelObservation, ObservationPolicy, ObservationRequest};
mod skills;
pub mod speaking;
mod steering;
mod stream;
#[doc(hidden)]
pub mod testing;
#[doc(hidden)]
pub mod texts;
mod tool_eviction;
mod tool_loop;
mod tool_search;
mod tool_usage;
mod tools;
#[doc(hidden)]
pub use tools::owner_tool_result;
mod transcript_content;
mod turn_budget;
mod turn_config;
mod turn_notes;
mod turn_settings;
mod user_text;

pub use self::agent::{Agent, AgentOptions, BuildIdentityBlockOptions, ConfigOnly};
pub use self::channel::{
    AiChannel, AiChannelOptions, DrivenTurn, DrivenTurnEvent, DrivenTurnObserver, ToolConcurrency,
    ToolRepeatPolicy,
};
#[doc(inline)]
pub use self::classifiers::{
    Answers, ChoiceAnswer, ChoiceQuestion, Classifier, ClassifierError, MockClassifier,
    MockClassifierOptions, ScoreAnswer, ScoreQuestion, YesNoAnswer, YesNoQuestion,
};
pub use self::continuation::ContinuationPolicy;
pub use self::error::AiError;
pub use self::handoff::{SetupHandoffOptions, setup_handoff};
pub use self::human_input::{AskOptions, HumanInputToolHandler, HumanInputToolHandlerOptions};
pub use self::loop_events::{
    AiGenerationEvent, AiResponseEvent, DeclaredTool, FromToolOptions, GenerationPurpose,
    RESPONSE_SEGMENT_SEPARATOR, ThinkingEvent, ToolDeclarationOrigin, ToolRoundEvent,
    response_transcript,
};
pub use self::mock::{MockAiProvider, MockAiProviderOptions};
pub use self::provider::{
    API_KEY_METADATA_KEY, AiContentPart, AiContext, AiImagePart, AiMessage, AiMessageContent,
    AiProvider, AiResponse, AiRole, AiTextPart, AiThinkingPart, AiToolCall, AiToolCallPart,
    AiToolResultPart, CallIds, Date, DynAiProvider, FinishReason, ModelInfo, ModelPricing,
    ProviderError, ProviderErrorOptions, ProviderStream, RoundTranscript, SPEECH_CAPABILITY,
    ServedCall, StreamDone, StreamEvent, StreamTextDelta, StreamThinkingDelta, StreamToolCall,
    StreamToolCallDelta, StreamUsage, TRANSCRIPTION_CAPABILITY, TextStream, ThinkingBlocks,
    is_context_overflow_message, round_parts, speech_tags, stream_call_of, thinking_parts_of,
    tool_arguments, tool_call_of, with_speech_tags,
};
pub use self::provider::{
    CallCutOptions, CallGarbledOptions, CallPartialOptions, call_cut, call_garbled, call_partial,
    chat_tool_declarations, declared_parameters, is_truncation, some_vendor_accepts_tool_name,
    unreadable_arguments,
};
pub use self::provider::{ChatDialect, ChatDialectOptions, OPENAI_CHAT, chat_messages};
#[doc(hidden)]
pub use self::provider::{FirstToken, listing, read_tool_calls};
pub use self::provider::{
    ResponseSchemaError, ResponseSchemaErrorOptions, ResponseSchemaFailure, SchemaMismatchOptions,
    check_portable_schema, schema_mismatch,
};
#[doc(hidden)]
pub use self::provider::{check_schema_answer, checked_stream, schema_for_generate};
pub use self::provider::{image_part_base64, image_part_payload, image_part_uri};
pub use self::router::{
    AiRouter, AiRouterFuture, FallbackRouter, RouteReason, RouteRequest, Routed,
};
pub use self::shared_context::SharedAiContext;
#[doc(hidden)]
pub use self::skills::dumps;
#[doc(hidden)]
pub use self::skills::voice as voice_skills;
pub use self::skills::{
    AddMcpServerOptions, ApproveExecution, CopyOptions, DiscoverOptions, LoadedSkill,
    MAX_RESOURCES_PER_SKILL, MAX_TOTAL_SIZE, McpSkill, McpSkillOptions, McpSkillServer,
    McpSkillServerError, McpSkillServerFuture, RequiresMatch, RunSkillScriptTool, SKILLS_EXTENSION,
    ScriptExecutor, ScriptResult, ServedOrigin, Skill, SkillEntry, SkillEntryKeyError, SkillError,
    SkillExecutionRequest, SkillFileError, SkillMetadata, SkillPathError, SkillRegistry,
    SkillRegistryOptions, SkillResource, SkillResourceSize, SkillResources, SkillToolNames,
    missing_required_tools, parse_entry, parse_frontmatter, parse_tool_names, safe_join_filename,
    serves_exactly, verify_frontmatter, verify_skill_resource,
};
#[doc(inline)]
pub use self::speaking::{
    AlwaysSpeak, AnswerOnly, ClassifierSpeakPolicy, ClassifierSpeakPolicyOptions, CutReply,
    LlmThinker, LlmThinkerOptions, MockSpeakPolicy, MockSpeakPolicyOptions, MockThinker,
    MockThinkerOptions, SpeakDecision, SpeakDecisionEvent, SpeakDecisionOptions, SpeakPolicy,
    SpeakTurn, Thinker, Thought, ThoughtEvent,
};
pub use self::steering::{SteerOptions, wait_for_steering};
pub use self::texts::{cut_call_error, partial_call_error, unreadable_call_error};
#[doc(hidden)]
pub use self::tool_search::discovery;
pub use self::tool_search::{TOOL_FIND_TOOLS, TOOL_LIST_TOOLS, TOOL_SEARCH_INFRA_TOOL_NAMES};
pub use self::tools::{
    AiTool, AiToolHandle, BeforeToolDecision, ExternalToolFuture, ExternalToolHandler,
    ExternalToolHandlerState, FireBeforeHookOptions, FireOnToolHookOptions, OnToolCancelledOptions,
    OnToolRefusedOptions, OnToolResultOptions, PolicyExternalToolHandler,
    PolicyExternalToolHandlerOptions, ProcessToolCallOptions, RoleOverride, RoleOverrideMode,
    RoleOverrideOptions, Tool, ToolCallContext, ToolDecision, ToolEntry, ToolError, ToolFuture,
    ToolHandler, ToolPolicy, ToolPolicyOptions, ToolResult, ToolResultPart, ToolSource,
    ToolStructuredContent, ToolTurnContextOptions, compose_tool_handlers,
    current_response_metadata, current_tool_actor_id, current_tool_allowed_names,
    current_tool_call, current_tool_chain_depth, current_tool_report, current_tool_requester,
    current_tool_room, current_tool_room_id, extract_tools, set_session_tool_policy,
    tool_turn_context, turn_report_claim,
};
#[doc(hidden)]
pub use self::tools::{
    ToolContext, Tools, alias_server, arguments, served_tool_name, turn_admits_alias,
    within_delegated_tool_policy,
};
#[doc(hidden)]
pub use self::tools::{
    call_admitted, is_unknown_tool_answer, repaired_arguments, tool_schema_mismatch,
};
pub use self::turn_config::AiChannelTurnConfig;
pub use self::turn_notes::{add_turn_note, split_turn_notes};
#[doc(inline)]
pub use roomkit::turns::{PlanTaskHandle, PlanUpdatedEvent};
pub use roomkit_core::rules::transcript::TURN_NOTES_HEADER;
#[doc(inline)]
pub use sandbox::{SandboxExecutor, SandboxResult};
