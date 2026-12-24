//! The members a scenario may hold, so the runner never ignores one it does
//! not know. roomkit-specs `conformance/scenario.schema.json` is the
//! scenario's grammar; this is its skeleton, checked before a run: a member
//! the runner would not read (a misspelled expectation, a step of no known
//! kind) fails the scenario rather than pass unread. Records in the RFC's
//! serialized form (messages, contents, templates, capabilities) are the
//! implementation's to read, and open here.

use serde_json::{Value, json};

// `rules` and `requirements` cite the RFC for the checker; the runner ignores them.
const TOP: &[&str] = &[
    "$schema",
    "id",
    "title",
    "rules",
    "requirements",
    "requires_features",
    "reentrancy",
    "notes",
    "setup",
    "steps",
    "expect",
];
const SETUP: &[&str] = &[
    "sources",
    "kit",
    "channels",
    "rooms",
    "hooks",
    "identity_hooks",
    "identities",
    "strategies",
    "session_auditor",
    "capture_sources",
    "audit_files",
    "processes",
    "executors",
    "event_handlers",
    "virtual_clock",
];
const PROCESS: &[&str] = &["id", "verification_policy", "store", "close_grace_ms"];
const EVENT_HANDLER: &[&str] = &["event", "reactions"];
const EVENT_HANDLER_REACTION: &[&str] = &["when", "repeat", "registers", "spawn", "gate", "do"];
const KIT: &[&str] = &[
    "scoring",
    "error_classes",
    "telemetry",
    "max_chain_depth",
    "process_timeout_ms",
    "close_grace_ms",
    "turn_timeouts",
    "router",
    "identity_resolver",
    "identity_channel_types",
    "identity_timeout_ms",
    "delivery_backend",
    "delivery_strategy",
    "verification_policy",
    "media_resolver",
    "attached_media",
    "orchestration",
    "delivery_gap_timeout_ms",
    "lock_manager",
    "realtime",
    "inbound_rate_limit",
    "persistence_policy",
    "store_faults",
    "store_voice_reservations",
    "store_spans",
    "injects_context",
    "store_owner",
    "task_runner",
    "shared_realtime",
    "turn_backend_faults",
    "executor_catalogue",
    "turn_backend_contract_only",
];
const RATE_LIMIT: &[&str] = &["max_per_second", "max_per_minute", "max_per_hour"];
const PERSISTENCE_POLICY: &[&str] = &["persist_types", "exclude_types"];
const MEDIA_RESOLVER: &[&str] = &["media"];
const ATTACHED_MEDIA: &[&str] = &["key", "fails_on"];
const REFUSES: &[&str] = &[
    "status",
    "message",
    "context_overflow",
    "provider",
    "retryable",
];
const RETRY_POLICY: &[&str] = &[
    "max_retries",
    "base_delay_ms",
    "max_delay_ms",
    "exponential_base",
];
const RESOLVER: &[&str] = &["answers"];
const RESOLVER_ANSWER: &[&str] = &["when", "repeat", "gate", "fail", "result"];
const RESOLVER_WHEN: &[&str] = &["sender_id", "channel_id", "room_id", "text"];
const IDENTITY_HOOK: &[&str] = &[
    "name",
    "trigger",
    "channel_types",
    "channel_ids",
    "directions",
    "reactions",
];
const IDENTITY_REACTION: &[&str] = &["when", "repeat", "gate", "fail", "result"];
const DELIVERY_BACKEND: &[&str] = &[
    "retry_delay_ms",
    "max_retry_delay_ms",
    "max_queue_size",
    "redelivers_acknowledged",
    "max_dead_letter_size",
];
const CHANNEL: &[&str] = &[
    "websocket",
    "realtime",
    "declared",
    "takes_owner_tools",
    "id",
    "type",
    "category",
    "direction",
    "capabilities",
    "recipient_key",
    "parse",
    "on_event",
    "deliver",
    "streams",
    "default_deliver_stream",
    "deliver_cut",
    "steers_room_turns",
    "serializes_room_turns",
    "reads_usage",
    "reads_loop_end",
    "deliver_stream",
    "on_room_attached",
    "on_room_detached",
    "close",
    "update_binding",
    "model",
    "acp",
    "mcp_servers",
    "server_instructions",
    "tools",
    "tool_handler",
    "tool_policy",
    "max_tool_rounds",
    "max_empty_retries",
    "continuation",
    "external_tool_handler",
    "max_context_events",
    "tool_loop_timeout_ms",
    "tool_timeout_ms",
    "tool_timeouts_ms",
    "tool_concurrency",
    "early_tools",
    "failing_callbacks",
    "tool_barriers",
    "tool_repeat_policy",
    "tool_invalidation",
    "observations",
    "turn_budget_tokens",
    "reasoning_effort",
    "response_schema",
    "turn_budget_usd",
    "system_prompt",
    "temperature",
    "max_tokens",
    "config_provider",
    "skills",
    "script_executor",
    "sandbox",
    "skills_requires_match",
    "skills_in_prompt",
    "capability_prompt",
    "thinking_budget",
    "enable_thinking",
    "enable_planning",
    "thinking_coalesce_ms",
    "thinking_coalesce_chars",
    "speak_policy",
    "speak_timeout_ms",
    "thinker",
    "think_wait_ms",
    "publish_thinking_text",
    "publish_tool_call_text",
    "text_coalesce_ms",
    "text_coalesce_chars",
    "publish_text_deltas",
    "tool_call_intents",
    "tool_call_intents_required",
    "tool_call_intents_only",
    "retry_policy",
    "fallback_model",
    "router",
    "serving",
    "max_author_images",
    "evict_threshold_tokens",
    "describe_empty_event",
    "serialize_room_turns",
    "steer_room_turns",
    "human_input",
    "kit_tools",
    "tool_search",
    "tool_search_pinned",
    "tool_search_threshold",
    "tool_search_threshold_pct",
    "tool_search_miss_hint",
    "tool_search_threshold_tokens",
    "audit",
    "addresses",
    "addressing",
    "platform",
    "streams_in",
    "recent_events_window",
    "sender_is_participant",
    "memory",
    "agent",
    "holds_end",
    "verbs",
];
const ADDRESSES: &[&str] = &["normalizes", "conversation_key", "recipient_at"];
const ADDRESSING: &[&str] = &["country_code"];
const AGENT: &[&str] = &[
    "name",
    "role",
    "description",
    "purpose",
    "scope",
    "voice",
    "language",
    "identity_in_prompt",
    "greeting",
    "auto_greet",
];
const HUMAN_INPUT: &[&str] = &["tool_names", "timeout_ms", "tools"];
const TURN_CONFIG: &[&str] = &[
    "tool_timeouts_ms",
    "system_prompt",
    "thinking_budget",
    "enable_thinking",
    "tools",
    "temperature",
    "max_tokens",
    "reasoning_effort",
    "response_schema",
    "turn_budget_tokens",
    "turn_budget_usd",
    "tool_handler",
    "skills",
    "skills_requires_match",
];
const TURN_TOOL: &[&str] = &["name", "description", "parameters"];
const SKILL: &[&str] = &[
    "in_memory",
    "name",
    "description",
    "instructions",
    "references",
    "scripts",
    "allowed_tools",
    "requires",
    "unavailable",
    "unlisted",
];
const HUMAN_TOOL: &[&str] = &["name", "description", "parameters"];
const MODEL: &[&str] = &[
    "rounds",
    "streaming",
    "vision",
    "pricing",
    "context_window",
    "max_tools",
    "fails_once_closed",
    "name",
    "provider",
    "chat_dialect",
    "deferred_tools",
    "response_schema",
    "response_schema_with_tools",
    "stream_text_only",
    "refuses_images",
];
const MODEL_ROUND: &[&str] = &[
    "text",
    "deltas",
    "thinking",
    "calls",
    "finish_reason",
    "usage",
    "usage_at_start",
    "fails",
    "done",
    "gate",
    "refuses",
    "failure_after_calls",
    "before_done_gate",
    "failure_after_done",
    "stream",
    "whole_response",
];
const MODEL_CALL: &[&str] = &["id", "name", "arguments", "cut", "metadata", "served"];
const TOOL: &[&str] = &[
    "name",
    "description",
    "parameters",
    "tags",
    "changes_state",
    "wait_for_steering",
    "returns",
    "raises",
    "raises_native",
    "fails",
    "refuses",
    "declines",
    "hangs",
    "gate",
    "declared",
    "returns_json",
    "returns_allowed_names",
    "returns_requester",
    "returns_report",
    "returns_actor",
    "posts_progress",
    "report_claim_probe",
    "host_calls",
    "writes_record",
    "writes_structured_content",
    "returns_parts",
];
const RAISES: &[&str] = &["kind", "message"];
/// A deliver reaction's `raises`: also the `retryable` it declares (README,
/// Reactions).
const REACTION_RAISES: &[&str] = &["kind", "message", "retryable"];
const POLICY: &[&str] = &["allow", "deny", "role_overrides"];
const ROLE_OVERRIDE: &[&str] = &["allow", "deny", "mode"];
const MCP_SERVER: &[&str] = &[
    "label",
    "gate_discovery",
    "declare",
    "tools",
    "server_name",
    "instructions",
    "propagate_trace_context",
    "protocol",
    "ttl_ms",
    "list_changed",
    "process",
];
const MCP_TOOL: &[&str] = &[
    "name",
    "description",
    "input_schema",
    "returns",
    "is_error",
    "output_schema",
    "content",
    "structured_content",
    "changes_tools",
];
const MEMORY: &[&str] = &[
    "max_events",
    "returns_current_event",
    "messages",
    "notes",
    "speakers",
    "compacts",
    "writes_record",
    "budget_aware",
    "compacting",
    "summarizing",
    "summarizer",
    "retrieval",
    "handoff",
    "records_footprint",
    "ingest_gate",
];
const MEMORY_MESSAGE: &[&str] = &["role", "text", "parts"];
const MEMORY_COMPACTION: &[&str] = &["messages", "keep", "fails"];
const BUDGET_AWARE: &[&str] = &[
    "max_context_tokens",
    "safety_margin_ratio",
    "min_events",
    "reserved_tokens",
];
const COMPACTING: &[&str] = &[
    "max_context_tokens",
    "summary_ratio",
    "safety_margin_ratio",
    "min_events",
    "summary_cache_ttl_ms",
];
const RETRIEVAL: &[&str] = &["sources", "max_results", "min_query_length"];
const SOURCE: &[&str] = &["name", "results", "fails", "indexes"];
const SOURCE_RESULT: &[&str] = &["content", "score", "source"];
const SUMMARIZING: &[&str] = &[
    "max_context_tokens",
    "tier1_ratio",
    "tier2_ratio",
    "truncate_chars",
    "summary_max_tokens",
    "min_events",
    "summary_cache_ttl_ms",
];
const ROOM: &[&str] = &[
    "id",
    "organization_id",
    "metadata",
    "store_metadata",
    "timers",
    "bindings",
    "participants",
    "status",
];
const BINDING: &[&str] = &[
    "channel_id",
    "category",
    "access",
    "muted",
    "output_muted",
    "visibility",
    "metadata",
    "participant_id",
];
const HOOK: &[&str] = &[
    "name",
    // In place of a name: a hook registered with none, recorded under it.
    "as",
    "trigger",
    "execution",
    "priority",
    "timeout_ms",
    "channel_types",
    "channel_ids",
    "directions",
    "fail_closed",
    "needs_lock",
    "reactions",
    "router",
];
const REACTION: &[&str] = &[
    "when",
    "repeat",
    "gate",
    "after_do_gate",
    "delay_ms",
    "holds_cpu_ms",
    "do",
    "fail",
    "respond",
    "output",
    "result",
    "invalid_result",
    "stop_after",
    "stop_after_rows",
    "close_while_reading",
    "hold_after",
    "hold_gate",
    "writes_record",
    "parsed",
    "unchecked",
    "refuse",
    "raises",
    "after_turn",
    "on_cut",
    "spawn",
];
/// A task the call starts and does not wait for (README, Reactions).
const SPAWN: &[&str] = &["gate", "delay_ms", "do", "after_do_gate"];
const REFUSE: &[&str] = &["error", "code", "retryable", "provider_message_id"];
/// The built-in errors a reaction's `raises` and a tool's `raises_native`
/// name (README, Reactions; Scripted agents).
const RAISED_KINDS: &[&str] = &["TimeoutError"];
/// A tool's `raises_native`: a built-in class's `kind` and a `message`
/// (README, "Scripted agents").
fn raises_native(native: &Value, tool_path: &str, found: &mut Vec<String>) {
    optional(native, RAISES, &format!("{tool_path}.raises_native"), found);
    if !native.is_null()
        && !native["kind"]
            .as_str()
            .is_some_and(|kind| RAISED_KINDS.contains(&kind))
    {
        found.push(format!(
            "{tool_path}.raises_native.kind: not a built-in class the runner raises"
        ));
    }
}

const WHEN: &[&str] = &[
    "room_id",
    "text",
    "type",
    "source_channel_id",
    "chain_depth",
];
const OUTPUT: &[&str] = &[
    "tasks",
    "observations",
    "metadata_updates",
    "response_metadata",
    "error",
    "provider_result",
    "responded",
];
const PROVIDER_RESULT: &[&str] = &["success", "provider_message_id", "error", "metadata"];
const RESULT: &[&str] = &[
    "action",
    "event",
    "reason",
    "injected_events",
    "tasks",
    "observations",
    "metadata",
];
const INJECTED: &[&str] = &["event", "target_channel_ids"];
const OUTCOME: &[&str] = &["result", "error"];
const ERROR: &[&str] = &["name", "reason"];
const EXPECT: &[&str] = &[
    "sources",
    "source_emits",
    "timeline",
    "rooms",
    "bindings",
    "framework_events",
    "ai_events",
    "media_events",
    "voice_events",
    "hooks",
    "hook_order",
    "channel_closes",
    "deliveries",
    "provider_sends",
    "contexts",
    "turns",
    "ingested",
    "compacted",
    "dispatch_turns",
    "observations",
    "thinking_events",
    "presence_events",
    "tool_events",
    "custom_events",
    "subscribers",
    "status_subscribers",
    "custom_conditions",
    "footprints",
    "text_events",
    "tasks",
    "actions",
    "lifecycle",
    "models",
    "continuations",
    "speak_turns",
    "thinker_calls",
    "websocket_sends",
    "trace_callbacks",
    "classifier_calls",
    "external_handlers",
    "executors",
    "turn_ends",
    "reserved_turns",
    "killed_owner_frames",
    "script_executors",
    "sandbox_executors",
    "acp_wire",
    "processes",
    "mcp_calls",
    "mcp_listings",
    "acp_permissions",
    "acp_handlers",
    "acp_prompts",
    "acp_mcp_requests",
    "acp_context_requests",
    "streamed",
    "room_callbacks",
    "participants",
    "resolver",
    "router_calls",
    "ai_routes",
    "media_resolver",
    "tool_audit",
    "session_audit",
    "own_audit",
    "completions",
];
const NEW_ROOM: &[&str] = &["id", "organization_id", "metadata", "timers"];
const STEPS: &[(&str, &[&str])] = &[
    ("await", &["await", "expect"]),
    ("cancel", &["cancel"]),
    ("close_while_pending", &["close_while_pending", "as"]),
    ("close_cut_at", &["close_cut_at"]),
    ("concurrent", &["concurrent"]),
    ("wait_for", &["wait_for", "after", "pending", "times"]),
    ("open", &["open"]),
    ("idle", &["idle"]),
    ("wait_for_lock", &["wait_for_lock", "waiters"]),
    ("lock_releases", &["lock_releases"]),
    ("acp_disconnect", &["acp_disconnect"]),
    ("restart_process", &["restart_process"]),
    ("under_lock", &["under_lock", "do", "until"]),
    (
        "store_fault",
        &["store_fault", "fail", "gate", "in_place", "room_id"],
    ),
];

/// Each call's arguments, beside `call` and `organization_id`.
fn arguments(call: &str) -> Option<&'static [&'static str]> {
    if call == "skill_registry_session" {
        return Some(&["servers", "operations", "files"]);
    }
    crate::channel_provider::arguments(call)
        .or_else(|| crate::platform::arguments(call))
        .or_else(|| crate::below_kit::arguments(call))
        .or_else(|| crate::delivery_strategy::arguments(call))
        .or_else(|| crate::video::arguments(call))
        .or_else(|| crate::conference::arguments(call))
        .or_else(|| crate::sources::arguments(call))
        .or_else(|| base_arguments(call))
}

/// A `deliver` call's members (README, "Calls").
const DELIVER: &[&str] = &[
    "room_id",
    "content",
    "channel_id",
    "strategy",
    "metadata",
    "addressed_to",
    "idempotency_key",
    "session_id",
    "chain_depth",
    "instruction",
    "report",
    "silent",
    "buffer_ms",
    "playback_timeout_ms",
    "separator",
];

const CHANNEL_CALL: &[&str] = &[
    "channel_id",
    "room_id",
    "verb",
    "arguments",
    "capture_error",
];

fn base_arguments(call: &str) -> Option<&'static [&'static str]> {
    if let Some(arguments) = crate::websocket::arguments(call) {
        return Some(arguments);
    }
    if let Some(arguments) = crate::calls::media_arguments(call) {
        return Some(arguments);
    }
    Some(match call {
        "close"
        | "enter"
        | "kit_executor.close"
        | "kit_executor.closed"
        | "kit_executor.executor_id"
        | "executors" => &[],
        "parse_voice_session" => &["session", "channel_id", "metadata"],
        "process_inbound" => &["message", "room_id", "defer_delivery"],
        "delivery.cancel" => &["of", "reason", "timeout_ms"],
        "delivery.wait" => &["of"],
        "clock.advance" => &["ms", "waiters"],
        "regenerate_response" => &["room_id", "trigger_id"],
        "send_event" => &[
            "room_id",
            "channel_id",
            "content",
            "event_type",
            "participant_id",
            "visibility",
            "response_visibility",
            "addressed_to",
            "parent_event_id",
            "idempotency_key",
            "metadata",
            "chain_depth",
            "standalone",
        ],
        "post" => &[
            "room_id",
            "content",
            "participant_id",
            "addressed_to",
            "metadata",
            "channel_id",
            "idempotency_key",
            "chain_depth",
        ],
        "commit_event" => &["room_id", "event"],
        "update_event" => &["room_id", "event_id", "content", "source", "metadata"],
        "delete_event" => &["room_id", "event_id", "cascade_replies"],
        "create_room" => &["room", "orchestration", "recorders"],
        "pause_room" | "resume_room" | "reopen_room" | "close_room" | "archive_room"
        | "check_timers" | "regenerate_target" | "agent_presence" => {
            &["room_id", "wait_for_online"]
        }
        "set_room_timers" => &["room_id", "timers"],
        "set_agent_response_policy" => &["room_id", "policy"],
        "send_greeting" => &["room_id", "channel_id", "agent_id", "greeting"],
        "stt.duplex_turn" => &["updates"],
        "stt.played_prefix" => &["text", "marks", "played_ms"],
        "stt.committed_deltas" => &["hypotheses"],
        "stt.transcribe_stream" => &["reply", "language"],
        "register_channel" => &["channel"],
        "unregister_channel" | "acp.close" | "release_channel" => &["channel_id"],
        "register_hook" | "kit_executor.hook" | "kit_executor.room_hook" => &["hook"],
        "kit_executor.remove_room_hook" => &["name"],
        "enable_room_hook" | "disable_room_hook" | "remove_room_hook" => &["room_id", "name"],
        "add_room_hook" | "hook_engine.add_room_hook" | "kit_executor.add_owner_room_hook" => {
            &["room_id", "hook"]
        }
        "subscribe_room" => &["room_id", "subscriber", "types", "gate", "hold_gate"],
        "channel.publish" => &["executor", "channel_id", "room_id", "kind", "data", "gate"],
        "publish_typing" => &["room_id", "user_id", "is_typing"],
        "process_delivery_status" => &["status"],
        "process_webhook" => &["meta", "channel_id"],
        "deliver" => DELIVER,
        "telemetry.spans" => &["site", "kind", "attributes", "name", "distinct"],
        "telemetry.reset" => &["site"],
        "session_audit.record" => &["entry"],
        "channel_call" => CHANNEL_CALL,
        "cancel_delivery" => &["key", "reason"],
        "steer" => &["channel_id", "directive", "room_id"],
        "agent.direct_prompt" => &["room_id", "channel_id", "event"],
        "acp.cancel" => &["channel_id", "room_id"],
        other => {
            return crate::kit_executor::fixture_arguments(other)
                .or_else(|| crate::mcp_host::arguments(other))
                .or_else(|| binding_arguments(other))
                .or_else(|| crate::room_queries::arguments(other))
                .or_else(|| crate::extra_tools::arguments(other))
                .or_else(|| crate::host_verbs::arguments(other))
                .or_else(|| crate::task_calls::arguments(other))
                .or_else(|| crate::store_calls::arguments(other))
                .or_else(|| crate::member_calls::arguments(other))
                .or_else(|| crate::input_calls::arguments(other))
                .or_else(|| crate::verification_calls::arguments(other))
                .or_else(|| crate::strategy_calls::arguments(other))
                .or_else(|| crate::routing_calls::arguments(other))
                .or_else(|| crate::handoff_calls::arguments(other))
                .or_else(|| crate::delegate_calls::arguments(other))
                .or_else(|| crate::discussion_calls::arguments(other));
        }
    })
}

fn binding_arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "attach_channel" => &[
            "room_id",
            "channel_id",
            "category",
            "access",
            "visibility",
            "muted",
            "output_muted",
            "metadata",
            "participant_id",
        ],
        "detach_channel" | "mute" | "unmute" | "mute_output" | "unmute_output" => {
            &["room_id", "channel_id"]
        }
        "set_access" => &["room_id", "channel_id", "access"],
        "update_binding_metadata" => &["room_id", "channel_id", "metadata"],
        "set_visibility" => &["room_id", "channel_id", "visibility"],
        _ => return None,
    })
}

fn executor_setup(setup: &Value, found: &mut Vec<String>) {
    for (i, source) in items(&setup["capture_sources"]) {
        members(
            source,
            crate::capture::OPTIONS,
            &format!("setup.capture_sources[{i}]"),
            found,
        );
    }
    for (position, executor) in items(&setup["executors"]) {
        let path = format!("setup.executors[{position}]");
        members(
            executor,
            &[
                "id",
                "hosts",
                "host_predicate",
                "kit",
                "organizations",
                "telemetry",
                "error_classes",
                "started",
                "answers",
                "gate",
                "builds",
                "max_channels",
                "scoring",
                "media_resolver",
                "attached_media",
                "hooks",
                "room_hooks",
                "own_process",
            ],
            &path,
            found,
        );
        optional(
            &executor["media_resolver"],
            MEDIA_RESOLVER,
            &format!("{path}.media_resolver"),
            found,
        );
        optional(
            &executor["attached_media"],
            ATTACHED_MEDIA,
            &format!("{path}.attached_media"),
            found,
        );
        // An executor defines its hooks by name (RFC §10.6.6).
        let named: Vec<&str> = HOOK
            .iter()
            .copied()
            .filter(|field| *field != "as")
            .collect();
        for name in ["hooks", "room_hooks"] {
            for (index, spec) in items(&executor[name]) {
                hook_of(spec, &named, &format!("{path}.{name}[{index}]"), found);
            }
        }
    }
}

/// Every member of `scenario` the runner does not know, as `path: member`.
pub(crate) fn unknown_members(scenario: &Value) -> Vec<String> {
    let mut found = Vec::new();
    members(scenario, TOP, "$", &mut found);
    let setup = &scenario["setup"];
    optional(setup, SETUP, "setup", &mut found);
    optional(&setup["kit"], KIT, "setup.kit", &mut found);
    optional(
        &setup["kit"]["turn_timeouts"],
        &[
            "heartbeat_interval_ms",
            "heartbeat_timeout_ms",
            "accept_ms",
            "cancel_ms",
        ],
        "setup.kit.turn_timeouts",
        &mut found,
    );
    identity(setup, &mut found);
    strategies(setup, &mut found);
    executor_setup(setup, &mut found);
    for (position, process) in items(&setup["processes"]) {
        members(
            process,
            PROCESS,
            &format!("setup.processes[{position}]"),
            &mut found,
        );
    }
    optional(
        &setup["kit"]["delivery_backend"],
        DELIVERY_BACKEND,
        "setup.kit.delivery_backend",
        &mut found,
    );
    let kit = &setup["kit"];
    crate::delivery_strategy::setup_shape(setup, &mut found);
    optional(
        &kit["task_runner"],
        crate::task_runner::TASK_RUNNER,
        "setup.kit.task_runner",
        &mut found,
    );
    optional(
        &kit["inbound_rate_limit"],
        RATE_LIMIT,
        "setup.kit.inbound_rate_limit",
        &mut found,
    );
    optional(
        &kit["persistence_policy"],
        PERSISTENCE_POLICY,
        "setup.kit.persistence_policy",
        &mut found,
    );
    optional(
        &kit["media_resolver"],
        MEDIA_RESOLVER,
        "setup.kit.media_resolver",
        &mut found,
    );
    optional(
        &kit["attached_media"],
        ATTACHED_MEDIA,
        "setup.kit.attached_media",
        &mut found,
    );
    for (position, channel) in items(&setup["channels"]) {
        self::channel(channel, &format!("setup.channels[{position}]"), &mut found);
    }
    for (position, room) in items(&setup["rooms"]) {
        let path = format!("setup.rooms[{position}]");
        members(room, ROOM, &path, &mut found);
        for (index, binding) in items(&room["bindings"]) {
            members(
                binding,
                BINDING,
                &format!("{path}.bindings[{index}]"),
                &mut found,
            );
        }
    }
    for (position, hook) in items(&setup["hooks"]) {
        self::hook(hook, &format!("setup.hooks[{position}]"), &mut found);
    }
    event_handlers(setup, &mut found);
    for (position, step) in items(&scenario["steps"]) {
        self::step(step, &format!("steps[{position}]"), &mut found);
    }
    let expect = &scenario["expect"];
    optional(expect, EXPECT, "expect", &mut found);
    for (label, outcomes) in expect["actions"].as_object().into_iter().flatten() {
        let listed = outcomes.get("$unordered").unwrap_or(outcomes);
        for (index, outcome) in items(listed) {
            self::outcome(
                outcome,
                &format!("expect.actions.{label}[{index}]"),
                &mut found,
            );
        }
    }
    found
}

/// The members of the framework-event handlers, and of their reactions
/// (RFC §8.2).
fn event_handlers(setup: &Value, found: &mut Vec<String>) {
    for (position, handler) in items(&setup["event_handlers"]) {
        event_handler(handler, &format!("setup.event_handlers[{position}]"), found);
    }
}

/// The members of one framework-event handler, of its reactions, and of
/// the handlers they register.
fn event_handler(handler: &Value, path: &str, found: &mut Vec<String>) {
    members(handler, EVENT_HANDLER, path, found);
    for (index, reaction) in items(&handler["reactions"]) {
        let at = format!("{path}.reactions[{index}]");
        members(reaction, EVENT_HANDLER_REACTION, &at, found);
        optional(
            &reaction["when"],
            &["room_id"],
            &format!("{at}.when"),
            found,
        );
        for (number, registered) in items(&reaction["registers"]) {
            event_handler(registered, &format!("{at}.registers[{number}]"), found);
        }
        if let Some(spawn) = reaction.get("spawn") {
            members(spawn, SPAWN, &format!("{at}.spawn"), found);
            for (number, action) in items(&spawn["do"]) {
                call(
                    action,
                    &["as", "expect"],
                    &format!("{at}.spawn.do[{number}]"),
                    found,
                );
            }
        }
        for (number, action) in items(&reaction["do"]) {
            call(
                action,
                &["as", "expect"],
                &format!("{at}.do[{number}]"),
                found,
            );
        }
    }
}

/// The members of the scripted strategies, and of their install and
/// uninstall (RFC §19.7).
fn strategies(setup: &Value, found: &mut Vec<String>) {
    use crate::discussion_calls::DISCUSSION;
    use crate::strategy_calls::{
        LOOP, PIPELINE, STRATEGY, STRATEGY_STEP, STRATEGY_UNINSTALL, SUPERVISOR, SWARM,
    };
    for (position, strategy) in items(&setup["strategies"]) {
        let path = format!("setup.strategies[{position}]");
        members(strategy, STRATEGY, &path, found);
        optional(&strategy["loop"], LOOP, &format!("{path}.loop"), found);
        let team = format!("{path}.supervisor");
        optional(&strategy["supervisor"], SUPERVISOR, &team, found);
        optional(&strategy["swarm"], SWARM, &format!("{path}.swarm"), found);
        optional(
            &strategy["discussion"],
            DISCUSSION,
            &format!("{path}.discussion"),
            found,
        );
        optional(
            &strategy["discussion"]["dispatch"],
            if strategy["discussion"]["dispatch"]
                .get("classifier")
                .is_some()
            {
                &["classifier", "threshold", "max_agents", "recent"]
            } else {
                crate::discussion_calls::DISPATCH
            },
            &format!("{path}.discussion.dispatch"),
            found,
        );
        optional(
            &strategy["pipeline"],
            PIPELINE,
            &format!("{path}.pipeline"),
            found,
        );
        for (member, known) in [
            ("install", STRATEGY_STEP),
            ("uninstall", STRATEGY_UNINSTALL),
        ] {
            let at = format!("{path}.{member}");
            optional(&strategy[member], known, &at, found);
            for (index, action) in items(&strategy[member]["do"]) {
                call(
                    action,
                    &["as", "expect"],
                    &format!("{at}.do[{index}]"),
                    found,
                );
            }
        }
    }
}

/// The members of the scripted resolver and the identity hooks (RFC §11).
fn identity(setup: &Value, found: &mut Vec<String>) {
    let resolver = &setup["kit"]["identity_resolver"];
    if !resolver.is_null() {
        let path = "setup.kit.identity_resolver";
        members(resolver, RESOLVER, path, found);
        for (index, answer) in items(&resolver["answers"]) {
            let at = format!("{path}.answers[{index}]");
            members(answer, RESOLVER_ANSWER, &at, found);
            optional(&answer["when"], RESOLVER_WHEN, &format!("{at}.when"), found);
        }
    }
    for (position, hook) in items(&setup["identity_hooks"]) {
        let path = format!("setup.identity_hooks[{position}]");
        members(hook, IDENTITY_HOOK, &path, found);
        for (index, reaction) in items(&hook["reactions"]) {
            let at = format!("{path}.reactions[{index}]");
            members(reaction, IDENTITY_REACTION, &at, found);
            optional(&reaction["when"], WHEN, &format!("{at}.when"), found);
        }
    }
}

fn items(value: &Value) -> impl Iterator<Item = (usize, &Value)> {
    value.as_array().into_iter().flatten().enumerate()
}

/// The members of `value`, an object, that `known` does not list.
pub(crate) fn members(value: &Value, known: &[&str], path: &str, found: &mut Vec<String>) {
    let Some(object) = value.as_object() else {
        found.push(format!("{path}: not an object"));
        return;
    };
    found.extend(
        object
            .keys()
            .filter(|member| !known.contains(&member.as_str()))
            .map(|member| format!("{path}: {member}")),
    );
}

/// As [`members`], for a member the scenario may leave out.
fn optional(value: &Value, known: &[&str], path: &str, found: &mut Vec<String>) {
    if !value.is_null() {
        members(value, known, path, found);
    }
}

/// A scripted ACP agent's members (README, "Scripted ACP agents").
fn scripted_acp(acp: &Value, path: &str, found: &mut Vec<String>) {
    use crate::acp_agents::{ACP, AFTER_REPLY, AGENT, INITIALIZE, PROCESS, PROMPT, SESSION_REPLY};
    optional(acp, ACP, path, found);
    optional(&acp["process"], PROCESS, &format!("{path}.process"), found);
    if acp
        .get("reach")
        .is_some_and(|reach| reach != "both" && reach != "neither")
    {
        found.push(format!("{path}.reach: expected both or neither"));
    }
    acp_directories(acp, path, found);
    crate::acp_agents::mcp::validate(acp, path, found);
    crate::acp_agents::context::validate(acp, path, found);
    crate::acp_agents::handler::validate(acp, path, found);
    crate::acp_agents::thinking::validate(acp, path, found);
    crate::acp_agents::tool_text::validate(acp, path, found);
    let transport = &acp["transport"];
    optional(
        transport,
        &["refuse_prompt", "provides_usage_metadata"],
        &format!("{path}.transport"),
        found,
    );
    if transport
        .get("provides_usage_metadata")
        .is_some_and(|v| !v.is_boolean())
    {
        found.push(format!(
            "{path}.transport.provides_usage_metadata: expected a boolean"
        ));
    }
    for (index, refusal) in items(&transport["refuse_prompt"]) {
        optional(
            refusal,
            &["reason", "recovery_authorized", "after_prompt"],
            &format!("{path}.transport.refuse_prompt[{index}]"),
            found,
        );
    }
    let agent = &acp["agent"];
    optional(agent, AGENT, &format!("{path}.agent"), found);
    optional(
        &agent["initialize"],
        INITIALIZE,
        &format!("{path}.agent.initialize"),
        found,
    );
    for kind in ["new_sessions", "set_config_options", "close_sessions"] {
        for (index, reply) in items(&agent[kind]) {
            optional(
                reply,
                SESSION_REPLY,
                &format!("{path}.agent.{kind}[{index}]"),
                found,
            );
        }
    }
    for (index, prompt) in items(&agent["prompts"]) {
        if prompt.get("meta").is_some_and(|v| !v.is_object()) {
            found.push(format!(
                "{path}.agent.prompts[{index}].meta: expected an object"
            ));
        }
        crate::acp_agents::permissions::validate(
            prompt,
            &format!("{path}.agent.prompts[{index}]"),
            found,
        );
        optional(
            prompt,
            PROMPT,
            &format!("{path}.agent.prompts[{index}]"),
            found,
        );
        let after = &prompt["after_reply"];
        let after_path = format!("{path}.agent.prompts[{index}].after_reply");
        crate::acp_agents::permissions::validate(after, &after_path, found);
        optional(after, AFTER_REPLY, &after_path, found);
    }
}

fn acp_directories(acp: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(value) = acp.get("additional_directories")
        && !value
            .as_array()
            .is_some_and(|values| values.iter().all(Value::is_string))
    {
        found.push(format!(
            "{path}.additional_directories: expected an array of strings"
        ));
    }
}

/// A scripted agent's `mcp_servers` and their tools (README, "Scripted
/// agents").
pub(crate) fn mcp_servers(servers: &Value, path: &str, found: &mut Vec<String>) {
    for (index, server) in items(servers) {
        let server_path = format!("{path}.mcp_servers[{index}]");
        members(server, MCP_SERVER, &server_path, found);
        if let Some(fixture) = server.get("process") {
            members(fixture, &["args"], &format!("{server_path}.process"), found);
            if server.get("label").is_none() {
                found.push(format!("{server_path}.process: needs a label"));
            }
        }
        for (position, tool) in items(&server["tools"]) {
            let tool_path = format!("{server_path}.tools[{position}]");
            members(tool, MCP_TOOL, &tool_path, found);
        }
    }
}

fn binding_update(channel: &Value, path: &str, found: &mut Vec<String>) {
    let Some(control) = channel.get("update_binding") else {
        return;
    };
    let path = format!("{path}.update_binding");
    if !control.is_object() {
        found.push(format!("{path}: expected an object"));
        return;
    }
    members(control, &["fail"], &path, found);
    if control.get("fail").is_some_and(|value| !value.is_string()) {
        found.push(format!("{path}.fail: expected a string"));
    }
}

fn planning(channel: &Value, path: &str, found: &mut Vec<String>) {
    if channel
        .get("enable_planning")
        .is_some_and(|value| !value.is_boolean())
    {
        found.push(format!("{path}.enable_planning: expected a boolean"));
    }
}

const VERB: &[&str] = &[
    "keeps",
    "reads",
    "result",
    "forgets",
    "gate",
    "fail",
    "do",
    "raises_class",
];

fn channel(channel: &Value, path: &str, found: &mut Vec<String>) {
    crate::websocket::check(channel, path, found);
    crate::continuation::check(channel, path, found);
    crate::speaking::check(channel, path, found);
    crate::acp_agents::handler::validate(channel, path, found);
    if let Some(verbs) = channel["verbs"].as_object() {
        for (name, verb) in verbs {
            members(verb, VERB, &format!("{path}.verbs.{name}"), found);
            for (index, action) in items(&verb["do"]) {
                call(
                    action,
                    &["as", "expect"],
                    &format!("{path}.verbs.{name}.do[{index}]"),
                    found,
                );
            }
        }
    }

    members(channel, CHANNEL, path, found);
    crate::realtime_session::validate(channel, path, found);
    crate::channel_declarations::check(channel, path, found);
    planning(channel, path, found);
    binding_update(channel, path, found);
    let human = &channel["human_input"];
    optional(human, HUMAN_INPUT, &format!("{path}.human_input"), found);
    for (index, tool) in items(&human["tools"]) {
        members(
            tool,
            HUMAN_TOOL,
            &format!("{path}.human_input.tools[{index}]"),
            found,
        );
    }
    for kind in [
        "parse",
        "on_event",
        "deliver",
        "deliver_stream",
        "deliver_cut",
        "on_room_attached",
        "on_room_detached",
        "close",
    ] {
        for (index, reaction) in items(&channel[kind]) {
            let records = unchecked_records(kind);
            self::reaction(reaction, &format!("{path}.{kind}[{index}]"), found, records);
        }
    }
    for kind in ["model", "fallback_model"] {
        scripted_model(&channel[kind], &format!("{path}.{kind}"), found);
    }
    ai_router(&channel["router"], &format!("{path}.router"), found);
    scripted_acp(&channel["acp"], &format!("{path}.acp"), found);
    optional(
        &channel["retry_policy"],
        RETRY_POLICY,
        &format!("{path}.retry_policy"),
        found,
    );
    for (index, tool) in items(&channel["tools"]) {
        let tool_path = format!("{path}.tools[{index}]");
        members(tool, TOOL, &tool_path, found);
        crate::host_verbs::tool_shape(
            &tool["host_calls"],
            &format!("{tool_path}.host_calls"),
            found,
        );
        optional(
            &tool["raises"],
            RAISES,
            &format!("{tool_path}.raises"),
            found,
        );
        raises_native(&tool["raises_native"], &tool_path, found);
    }
    if let Some(policy) = channel.get("tool_policy") {
        tool_policy(policy, &format!("{path}.tool_policy"), found);
    }
    mcp_servers(&channel["mcp_servers"], path, found);
    for (member, known) in [("addresses", ADDRESSES), ("addressing", ADDRESSING)] {
        optional(&channel[member], known, &format!("{path}.{member}"), found);
    }
    if channel.get("platform").is_some() {
        crate::platform::problems(channel, path, found);
    }
    optional(&channel["agent"], AGENT, &format!("{path}.agent"), found);
    memory(&channel["memory"], &format!("{path}.memory"), found);
    for (room, config) in channel["config_provider"].as_object().into_iter().flatten() {
        let at = format!("{path}.config_provider.{room}");
        match config.as_array() {
            Some(turns) => {
                for (turn, given) in turns.iter().enumerate() {
                    turn_config(given, &format!("{at}[{turn}]"), found);
                }
            }
            None => turn_config(config, &at, found),
        }
    }
    skills(&channel["skills"], &format!("{path}.skills"), found);
    execution_backends(channel, path, found);
}

fn execution_backends(channel: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(sandbox) = channel.get("sandbox") {
        crate::sandbox::shape(sandbox, &format!("{path}.sandbox"), found);
    }
    if let Some(executor) = channel.get("script_executor") {
        script_executor(executor, &format!("{path}.script_executor"), found);
    }
}

fn skills(skills: &Value, path: &str, found: &mut Vec<String>) {
    for (index, skill) in items(skills) {
        members(skill, SKILL, &format!("{path}[{index}]"), found);
        if skill
            .get("in_memory")
            .is_some_and(|value| !value.is_boolean())
        {
            found.push(format!("{path}[{index}].in_memory: expected a boolean"));
        }
    }
}

fn turn_config(config: &Value, path: &str, found: &mut Vec<String>) {
    optional(config, TURN_CONFIG, path, found);
    turn_tool_bounds(
        &config["tool_timeouts_ms"],
        &format!("{path}.tool_timeouts_ms"),
        found,
    );
    for (index, tool) in items(&config["tools"]) {
        members(tool, TURN_TOOL, &format!("{path}.tools[{index}]"), found);
    }
    for (index, tool) in items(&config["tool_handler"]) {
        let tool_path = format!("{path}.tool_handler[{index}]");
        members(tool, TOOL, &tool_path, found);
        crate::host_verbs::tool_shape(
            &tool["host_calls"],
            &format!("{tool_path}.host_calls"),
            found,
        );
    }
    skills(&config["skills"], &format!("{path}.skills"), found);
}

fn turn_tool_bounds(bounds: &Value, path: &str, found: &mut Vec<String>) {
    if bounds.is_null() {
        return;
    }
    let Some(bounds) = bounds.as_object() else {
        found.push(format!("{path}: expected an object or null"));
        return;
    };
    for (name, bound) in bounds {
        if !bound.is_null() && bound.as_u64().is_none() {
            found.push(format!(
                "{path}.{name}: expected nonnegative integer milliseconds or null"
            ));
        }
    }
}

fn memory(memory: &Value, path: &str, found: &mut Vec<String>) {
    optional(memory, MEMORY, path, found);
    for (index, message) in items(&memory["messages"]) {
        members(
            message,
            &["role", "text", "parts", "metadata"],
            &format!("{path}.messages[{index}]"),
            found,
        );
        if message
            .get("metadata")
            .is_some_and(|value| !value.is_object())
        {
            found.push(format!(
                "{path}.messages[{index}].metadata: expected an object"
            ));
        }
    }
    for (index, answer) in items(&memory["compacts"]) {
        let at = format!("{path}.compacts[{index}]");
        optional(answer, MEMORY_COMPACTION, &at, found);
        for (message_at, message) in items(&answer["messages"]) {
            members(
                message,
                MEMORY_MESSAGE,
                &format!("{at}.messages[{message_at}]"),
                found,
            );
        }
    }
    optional(
        &memory["budget_aware"],
        BUDGET_AWARE,
        &format!("{path}.budget_aware"),
        found,
    );
    optional(
        &memory["compacting"],
        COMPACTING,
        &format!("{path}.compacting"),
        found,
    );
    optional(
        &memory["summarizing"],
        SUMMARIZING,
        &format!("{path}.summarizing"),
        found,
    );
    let retrieval = &memory["retrieval"];
    optional(retrieval, RETRIEVAL, &format!("{path}.retrieval"), found);
    for (index, source) in items(&retrieval["sources"]) {
        let source_path = format!("{path}.retrieval.sources[{index}]");
        members(source, SOURCE, &source_path, found);
        for (position, result) in items(&source["results"]) {
            members(
                result,
                SOURCE_RESULT,
                &format!("{source_path}.results[{position}]"),
                found,
            );
        }
    }
    scripted_model(&memory["summarizer"], &format!("{path}.summarizer"), found);
}

fn hook(hook: &Value, path: &str, found: &mut Vec<String>) {
    hook_of(hook, HOOK, path, found);
}

/// A hook added for one room: it declares no filter and no timeout.
fn room_hook(hook: &Value, path: &str, found: &mut Vec<String>) {
    let known: Vec<&str> = HOOK
        .iter()
        .copied()
        .filter(|member| {
            !["timeout_ms", "channel_types", "channel_ids", "directions"].contains(member)
        })
        .collect();
    hook_of(hook, &known, path, found);
}

fn hook_of(hook: &Value, known: &[&str], path: &str, found: &mut Vec<String>) {
    crate::speaking::hook(hook, path, found);
    members(hook, known, path, found);
    for (index, reaction) in items(&hook["reactions"]) {
        reaction_with_return(
            reaction,
            &format!("{path}.reactions[{index}]"),
            found,
            invalid_return_kinds(hook),
            &["event"],
        );
    }
    if let Some(router) = hook.get("router") {
        self::router(router, &format!("{path}.router"), found);
    }
}

/// A conversation router's members, its rules' and their conditions'.
fn router(router: &Value, path: &str, found: &mut Vec<String>) {
    use crate::routing_calls::{CONDITIONS, CUSTOM, ROUTER, ROUTING_RULE};
    members(router, ROUTER, path, found);
    for (index, rule) in items(&router["rules"]) {
        let path = format!("{path}.rules[{index}]");
        members(rule, ROUTING_RULE, &path, found);
        let conditions = format!("{path}.conditions");
        optional(&rule["conditions"], CONDITIONS, &conditions, found);
        let custom = &rule["conditions"]["custom"];
        optional(custom, CUSTOM, &format!("{conditions}.custom"), found);
    }
}

/// The unusable returns a hook's reaction may script: both on a SYNC
/// `BEFORE_BROADCAST` hook, a MODIFY with no payload alone on a SYNC
/// `ON_TOOL_CALL` or `AFTER_TOOL_ROUND` one, whose typed callback returns no
/// other (README, Reactions).
fn invalid_return_kinds(hook: &Value) -> &'static [&'static str] {
    if hook.get("execution").is_some_and(|mode| mode != "sync") || hook.get("router").is_some() {
        return &[];
    }
    match hook["trigger"].as_str() {
        Some("before_broadcast") => &["no_result", "missing_payload"],
        Some("on_tool_call" | "after_tool_round") => &["missing_payload"],
        _ => &[],
    }
}

/// The records a channel's reaction of `kind` builds, which its `unchecked`
/// may name (README, Reactions): the event its parse builds, the responses
/// it answers.
fn unchecked_records(kind: &str) -> &'static [&'static str] {
    match kind {
        "parse" => &["event"],
        "on_event" | "deliver" => &["respond"],
        _ => &[],
    }
}

fn reaction(reaction: &Value, path: &str, found: &mut Vec<String>, records: &[&str]) {
    reaction_with_return(reaction, path, found, &[], records);
}

/// A reaction's members; `records`, those its `unchecked` may name, the
/// records it builds (README, Reactions).
fn reaction_with_return(
    reaction: &Value,
    path: &str,
    found: &mut Vec<String>,
    kinds: &[&str],
    records: &[&str],
) {
    for name in reaction["unchecked"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, _)| name)
    {
        if !records.contains(&name.as_str()) {
            found.push(format!(
                "{path}.unchecked.{name}: no record this reaction builds"
            ));
        }
    }
    if let Some(abandon) = reaction.get("close_while_reading") {
        let at = format!("{path}.close_while_reading");
        members(abandon, &["running", "closed"], &at, found);
        for key in ["running", "closed"] {
            if !abandon[key].is_string() {
                found.push(format!("{at}.{key}: expected a gate name"));
            }
        }
    }
    if let Some(invalid) = reaction.get("invalid_result") {
        invalid_return(reaction, invalid, path, found, kinds);
    }
    if let Some(spawn) = reaction.get("spawn") {
        members(spawn, SPAWN, &format!("{path}.spawn"), found);
        for (index, action) in items(&spawn["do"]) {
            call(
                action,
                &["as", "expect"],
                &format!("{path}.spawn.do[{index}]"),
                found,
            );
        }
    }
    members(reaction, REACTION, path, found);
    if let Some(gate) = reaction.get("after_do_gate")
        && !gate.is_string()
    {
        found.push(format!("{path}.after_do_gate: expected a gate name"));
    }
    optional(&reaction["when"], WHEN, &format!("{path}.when"), found);
    optional(
        &reaction["refuse"],
        REFUSE,
        &format!("{path}.refuse"),
        found,
    );
    optional(
        &reaction["raises"],
        REACTION_RAISES,
        &format!("{path}.raises"),
        found,
    );
    if let Some(kind) = reaction.get("raises").map(|raises| &raises["kind"])
        && !kind
            .as_str()
            .is_some_and(|kind| RAISED_KINDS.contains(&kind))
    {
        found.push(format!("{path}.raises.kind: {kind}"));
    }
    // A boolean, or another value, which says nothing (README, Reactions).
    if reaction
        .get("raises")
        .and_then(|raises| raises.get("retryable"))
        .is_some_and(|retryable| retryable.is_array() || retryable.is_object())
    {
        found.push(format!("{path}.raises.retryable: not a scalar"));
    }
    optional(
        &reaction["output"],
        OUTPUT,
        &format!("{path}.output"),
        found,
    );
    let result = &reaction["result"];
    provider_result(&reaction["output"], &format!("{path}.output"), found);
    optional(result, RESULT, &format!("{path}.result"), found);
    for (index, item) in items(&result["injected_events"]) {
        members(
            item,
            INJECTED,
            &format!("{path}.result.injected_events[{index}]"),
            found,
        );
    }
    for member in ["do", "after_turn", "on_cut"] {
        for (index, action) in items(&reaction[member]) {
            call(
                action,
                &["as", "expect", "own_task", "kit"],
                &format!("{path}.{member}[{index}]"),
                found,
            );
        }
    }
}

fn step(step: &Value, path: &str, found: &mut Vec<String>) {
    if step.get("call").is_some() {
        call(
            step,
            &["as", "after_gate", "background", "expect", "kit"],
            path,
            found,
        );
        return;
    }
    let kinds: Vec<&(&str, &[&str])> = STEPS
        .iter()
        .filter(|(kind, _)| step.get(*kind).is_some())
        .collect();
    let [(kind, known)] = kinds.as_slice() else {
        let keys: Vec<&String> = step
            .as_object()
            .into_iter()
            .flatten()
            .map(|(key, _)| key)
            .collect();
        found.push(format!("{path}: a step of no known kind: {keys:?}"));
        return;
    };
    members(step, known, path, found);
    if *kind == "await" && step.get("expect").is_some() {
        outcome(&step["expect"], &format!("{path}.expect"), found);
    }
    for (index, concurrent) in items(&step["concurrent"]) {
        call(
            concurrent,
            &["as", "expect", "kit"],
            &format!("{path}.concurrent[{index}]"),
            found,
        );
    }
    for (index, locked) in items(&step["do"]) {
        call(
            locked,
            &["as", "expect", "kit"],
            &format!("{path}.do[{index}]"),
            found,
        );
    }
}

fn call(call: &Value, extra: &[&str], path: &str, found: &mut Vec<String>) {
    let name = call["call"].as_str().unwrap_or_default();
    let Some(arguments) = arguments(name) else {
        found.push(format!("{path}: no call {name:?}"));
        return;
    };
    let known: Vec<&str> = arguments
        .iter()
        .chain(extra)
        .chain(&["call", "organization_id"])
        .copied()
        .collect();
    members(call, &known, path, found);
    if call.get("expect").is_some() {
        outcome(&call["expect"], &format!("{path}.expect"), found);
    }
    match name {
        "connect_websocket" | "websocket.register_connection" => {
            crate::websocket::validate(call, path, found);
        }
        "mcp_session" => crate::mcp_host::validate(call, path, found),
        "skill_registry_session" => {
            crate::skill_registry::validate(call, path, found);
            for (i, operation) in call["operations"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                let at = format!("{path}.operations[{i}]");
                if operation["method"] == "install_channel" {
                    channel(&operation["channel"], &format!("{at}.channel"), found);
                }
                if operation["method"] == "room_call"
                    && operation["action"]["call"] != "skill_registry_session"
                {
                    self::call(&operation["action"], &[], &format!("{at}.action"), found);
                }
            }
        }
        "declare_host_verb" => {
            crate::host_verbs::handler_shape(&call["handler"], &format!("{path}.handler"), found);
        }
        "create_room" => members(&call["room"], NEW_ROOM, &format!("{path}.room"), found),
        "delegate" => optional(
            &call["on_complete"],
            crate::task_runner::ON_COMPLETE,
            &format!("{path}.on_complete"),
            found,
        ),
        "register_channel" => channel(&call["channel"], &format!("{path}.channel"), found),
        "register_hook" => hook(&call["hook"], &format!("{path}.hook"), found),
        "kit_executor.hook" | "kit_executor.room_hook" => {
            let known: Vec<&str> = HOOK
                .iter()
                .copied()
                .filter(|field| {
                    !["as", "router", "needs_lock"].contains(field)
                        && (name != "kit_executor.room_hook"
                            || !["channel_ids", "channel_types", "directions"].contains(field))
                })
                .collect();
            hook_of(&call["hook"], &known, &format!("{path}.hook"), found);
        }
        "add_room_hook" | "hook_engine.add_room_hook" | "kit_executor.add_owner_room_hook" => {
            room_hook(&call["hook"], &format!("{path}.hook"), found);
        }
        "save_conversation_state" => {
            for (index, transition) in items(&call["transitions"]) {
                let path = format!("{path}.transitions[{index}]");
                members(transition, crate::routing_calls::TRANSITION, &path, found);
            }
        }
        _ => {}
    }
}

fn outcome(outcome: &Value, path: &str, found: &mut Vec<String>) {
    members(outcome, OUTCOME, path, found);
    if outcome["error"].is_object() {
        members(&outcome["error"], ERROR, &format!("{path}.error"), found);
    }
}

/// A scripted agent's router (README, `router`): the models it adds, and
/// its picks.
fn ai_router(router: &Value, path: &str, found: &mut Vec<String>) {
    optional(router, &["models", "turns", "retries", "name"], path, found);
    for (name, model) in router["models"].as_object().into_iter().flatten() {
        scripted_model(model, &format!("{path}.models.{name}"), found);
    }
}

/// A scripted model's members, at `path`, and its rounds'.
fn scripted_model(model: &Value, path: &str, found: &mut Vec<String>) {
    optional(model, MODEL, path, found);
    if model
        .get("streaming")
        .is_some_and(|flag| !flag.is_boolean())
    {
        found.push(format!("{path}.streaming: expected a boolean"));
    }
    crate::channel_declarations::text_stream(model, path, found);
    for (index, round) in items(&model["rounds"]) {
        let round_path = format!("{path}.rounds[{index}]");
        members(round, MODEL_ROUND, &round_path, found);
        if model["streaming"] == false {
            for field in [
                "deltas",
                "thinking",
                "stream",
                "done",
                "usage_at_start",
                "failure_after_calls",
                "before_done_gate",
                "failure_after_done",
            ] {
                if round.get(field).is_some() {
                    found.push(format!("{round_path}.{field}: requires streaming"));
                }
            }
            if round.get("whole_response").is_some()
                && (round.get("fails").is_some() || round.get("refuses").is_some())
            {
                found.push(format!("{round_path}: whole_response cannot also fail"));
            }
        }
        optional(
            &round["refuses"],
            REFUSES,
            &format!("{round_path}.refuses"),
            found,
        );
        for (position, event) in items(&round["stream"]) {
            if let Some(call) = event.get("call") {
                model_call(
                    call,
                    &format!("{round_path}.stream[{position}].call"),
                    found,
                );
            }
        }
        for (position, call) in items(&round["calls"]) {
            model_call(call, &format!("{round_path}.calls[{position}]"), found);
        }
    }
}

/// A deliberate bad return is not a malformed or silently ignored fixture.
fn invalid_return(
    reaction: &Value,
    value: &Value,
    path: &str,
    found: &mut Vec<String>,
    kinds: &[&str],
) {
    let at = format!("{path}.invalid_result");
    members(
        value,
        &["kind", "tasks", "observations", "injected_events"],
        &at,
        found,
    );
    if kinds.is_empty() || reaction.get("result").is_some() || reaction.get("fail").is_some() {
        found.push(format!(
            "{at}: requires a SYNC BEFORE_BROADCAST or ON_TOOL_CALL hook without result or fail"
        ));
    } else if kinds == ["missing_payload"] && *value != json!({"kind": "missing_payload"}) {
        found.push(format!(
            "{at}: an ON_TOOL_CALL hook returns a bare missing_payload alone"
        ));
    }
    if !matches!(
        value["kind"].as_str(),
        Some("no_result" | "missing_payload")
    ) {
        found.push(format!("{at}: unknown or missing kind"));
    }
    if value["kind"] == "no_result" && value.as_object().is_none_or(|object| object.len() != 1) {
        found.push(format!("{at}: no_result cannot carry side effects"));
    }
    for member in ["tasks", "observations", "injected_events"] {
        if value.get(member).is_some_and(|value| !value.is_array()) {
            found.push(format!("{at}.{member}: not an array"));
        }
    }
    for (index, item) in items(&value["injected_events"]) {
        members(
            item,
            INJECTED,
            &format!("{at}.injected_events[{index}]"),
            found,
        );
    }
}

/// Refuse malformed receipts before delivery can turn a bad fixture into an outcome.
fn provider_result(output: &Value, path: &str, found: &mut Vec<String>) {
    let Some(value) = output.get("provider_result").filter(|v| !v.is_null()) else {
        return;
    };
    let at = format!("{path}.provider_result");
    members(value, PROVIDER_RESULT, &at, found);
    let Some(receipt) = value.as_object() else {
        return;
    };
    if !receipt.get("success").is_some_and(Value::is_boolean) {
        found.push(format!("{at}.success: a boolean is required"));
    }
    for key in ["provider_message_id", "error"] {
        if receipt
            .get(key)
            .is_some_and(|v| !v.is_null() && !v.is_string())
        {
            found.push(format!("{at}.{key}: not a string or null"));
        }
    }
    if receipt.get("metadata").is_some_and(|v| !v.is_object()) {
        found.push(format!("{at}.metadata: not an object"));
    }
}

fn script_executor(executor: &Value, path: &str, found: &mut Vec<String>) {
    members(executor, &["result", "raises"], path, found);
    if let Some(result) = executor.get("result") {
        members(
            result,
            &["exit_code", "stdout", "stderr", "success", "metadata"],
            &format!("{path}.result"),
            found,
        );
    }
    if let Some(raises) = executor.get("raises") {
        members(
            raises,
            &["kind", "message"],
            &format!("{path}.raises"),
            found,
        );
    }
}

pub(crate) fn tool_policy(policy: &Value, path: &str, found: &mut Vec<String>) {
    members(policy, POLICY, path, found);
    let Some(overrides) = policy.get("role_overrides") else {
        return;
    };
    let Some(overrides) = overrides.as_object() else {
        found.push(format!("{path}.role_overrides: not an object"));
        return;
    };
    for (role, value) in overrides {
        members(
            value,
            ROLE_OVERRIDE,
            &format!("{path}.role_overrides.{role}"),
            found,
        );
    }
}

/// Validate a call at both model fixture doors, including its provider marker.
fn model_call(call: &Value, path: &str, found: &mut Vec<String>) {
    members(call, MODEL_CALL, path, found);
    let Some(served) = call.get("served").filter(|value| !value.is_null()) else {
        return;
    };
    let at = format!("{path}.served");
    if !served.is_object() {
        found.push(format!("{at}: expected an object or null"));
        return;
    }
    members(served, &["result", "is_error"], &at, found);
    if served.get("result").is_some_and(|value| !value.is_string()) {
        found.push(format!("{at}.result: expected a string"));
    }
    if served
        .get("is_error")
        .is_some_and(|value| !value.is_boolean())
    {
        found.push(format!("{at}.is_error: expected a boolean"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Python: tests/conformance/test_scenario_shape.py::test_a_channel_s_unchecked_names_a_record_its_door_builds
    #[test]
    fn a_channel_s_unchecked_names_a_record_its_door_builds() {
        for (door, record, problems) in [
            ("parse", "event", Vec::<&str>::new()),
            ("on_event", "respond", vec![]),
            ("deliver", "respond", vec![]),
            (
                "parse",
                "respond",
                vec!["setup.channels[0].parse[0].unchecked.respond"],
            ),
            (
                "deliver",
                "event",
                vec!["setup.channels[0].deliver[0].unchecked.event"],
            ),
            (
                "close",
                "event",
                vec!["setup.channels[0].close[0].unchecked.event"],
            ),
        ] {
            let reaction = json!({"unchecked": {record: {"channel_data": {"thread_id": 5}}}});
            let scenario = json!({"setup": {"channels": [
                {"id": "c", "type": "websocket", door: [reaction]}
            ]}});
            let found = unknown_members(&scenario);
            let named: Vec<&str> = found
                .iter()
                .map(|problem| problem.split(':').next().unwrap_or_default())
                .collect();
            assert_eq!(named, problems, "{door} {record}");
        }
    }

    // Python: tests/conformance/test_scenario_shape.py::test_requirement_citations_pass_and_unknown_members_do_not
    #[test]
    fn requirement_citations_pass_and_unknown_members_do_not() {
        for (member, problems) in [
            ("requirements", Vec::<String>::new()),
            ("requirement", vec!["$: requirement".to_owned()]),
        ] {
            let scenario = json!({"id": "x", "rules": ["§10.4"], member: ["RK-10.4-003"]});
            assert_eq!(unknown_members(&scenario), problems);
        }
    }

    // Python: tests/conformance/test_turn_bounds_fixture.py
    #[test]
    fn turn_bounds_are_checked_without_hiding_zero_from_the_public_api() {
        for (bounds, accepted) in [
            (json!([]), false),
            (json!(""), false),
            (json!({"slow": true}), false),
            (json!({"slow": -1}), false),
            (json!({"slow": 1.5}), false),
            (Value::Null, true),
            (json!({}), true),
            (json!({"slow": null}), true),
            (json!({"slow": 0}), true),
            (json!({"slow": 20}), true),
        ] {
            let scenario = json!({"setup":{"channels":[{"id":"ai","type":"ai",
                "config_provider":{"room":{"tool_timeouts_ms":bounds}}
            }]}});
            assert_eq!(unknown_members(&scenario).is_empty(), accepted);
        }
    }

    // Python: tests/conformance/test_binding_fixture.py::test_binding_callback_controls_are_synchronous_and_explicit
    #[test]
    fn binding_callback_controls_are_synchronous_and_explicit() {
        for control in [
            Value::Null,
            json!([]),
            json!({"fail": false}),
            json!({"gate": "wait"}),
        ] {
            let scenario = json!({"setup":{"channels":[{"id":"sms","type":"sms",
                "update_binding":control
            }]}});
            assert_ne!(unknown_members(&scenario), Vec::<String>::new());
        }
    }

    // Python: tests/conformance/test_memory_fixture.py::test_memory_metadata_requires_an_object
    #[test]
    fn test_memory_metadata_requires_an_object() {
        for metadata in [Value::Null, json!([]), json!(""), json!(false)] {
            let scenario = json!({"setup":{"channels":[{"id":"ai","type":"ai",
                "memory":{"messages":[{"role":"user","text":"text","metadata":metadata}]}
            }]}});
            assert!(
                unknown_members(&scenario)
                    .iter()
                    .any(|problem| problem.contains("metadata: expected an object"))
            );
        }
    }

    // Python: tests/conformance/test_skill_fixture.py::test_the_in_memory_control_requires_a_boolean
    #[test]
    fn test_the_in_memory_control_requires_a_boolean() {
        for value in [json!(null), json!(1), json!("true"), json!([]), json!({})] {
            let scenario = json!({"setup":{"channels":[{"id":"agent","type":"ai",
                "skills":[{"name":"local","description":"Stored","in_memory":value}]
            }]}});
            assert!(
                unknown_members(&scenario)
                    .iter()
                    .any(|problem| problem.contains("in_memory: expected a boolean"))
            );
        }
    }

    // Python: tests/conformance/test_acp_fixture.py::test_directory_fixture_rejects_malformed_lists
    #[test]
    fn test_directory_fixture_rejects_malformed_lists() {
        for directories in [
            json!(null),
            json!("/srv/shared"),
            json!({}),
            json!([1]),
            json!(["/srv/shared", false]),
        ] {
            let scenario = json!({"setup":{"channels":[{"id":"agent","type":"ai","acp":{
                "cwd":"/srv/project", "agent":{}, "additional_directories":directories
            }}]}});
            assert!(
                unknown_members(&scenario)
                    .iter()
                    .any(|problem| problem.contains("additional_directories"))
            );
        }
    }

    #[test]
    fn malformed_provider_receipts_are_refused_before_execution() {
        for receipt in [
            json!({}),
            json!({"success": "yes"}),
            json!({"success": 1}),
            json!({"success": true, "provider_id": "typo"}),
            json!({"success": true, "metadata": []}),
            json!({"success": true, "error": 5}),
            json!({"success": true, "provider_message_id": false}),
            json!([]),
            json!("bad"),
        ] {
            let input = json!({"setup": {"channels": [{"id": "out", "type": "sms", "deliver": [{"output": {"provider_result": receipt}}]}]}});
            assert!(!unknown_members(&input).is_empty(), "{receipt}");
        }
    }

    #[test]
    fn provider_receipts_are_supported_outputs() {
        for receipt in [
            Value::Null,
            json!({"success": true}),
            json!({"success": true, "provider_message_id": "m1", "error": null, "metadata": {"accepted": true}}),
        ] {
            let input = json!({"setup": {"channels": [{"id": "out", "type": "sms", "deliver": [{"output": {"provider_result": receipt}}]}]}});
            assert!(unknown_members(&input).is_empty(), "{receipt}");
        }
    }

    fn scenario(reaction: &Value) -> Value {
        json!({"setup": {"hooks": [{"name": "check", "trigger": "before_broadcast", "reactions": [reaction]}]}})
    }

    #[test]
    fn malformed_invalid_returns_are_not_silently_accepted() {
        for reaction in [
            json!({"invalid_result": {"kind": "typo"}}),
            json!({"invalid_result": {"kind": "no_result", "tasks": []}}),
            json!({"invalid_result": {"kind": "missing_payload", "task": []}}),
            json!({"invalid_result": {"kind": "no_result"}, "result": {"action": "allow"}}),
            json!({"invalid_result": {"kind": "no_result"}, "fail": "error"}),
        ] {
            assert_ne!(unknown_members(&scenario(&reaction)), Vec::<String>::new());
        }
        for member in ["tasks", "observations", "injected_events"] {
            for value in [json!({}), json!(""), json!(5)] {
                let reaction =
                    json!({"invalid_result": {"kind": "missing_payload", member: value}});
                assert_ne!(unknown_members(&scenario(&reaction)), Vec::<String>::new());
            }
        }
    }

    #[test]
    fn invalid_returns_on_unhandled_callbacks_are_refused() {
        let reaction = json!({"invalid_result": {"kind": "no_result"}});
        let mut after = scenario(&reaction);
        after["setup"]["hooks"][0]["trigger"] = json!("after_broadcast");
        let mut observer = scenario(&reaction);
        observer["setup"]["hooks"][0]["execution"] = json!("async");
        let channel =
            json!({"setup": {"channels": [{"id": "sms", "type": "sms", "deliver": [reaction]}]}});
        for invalid in [after, observer, channel] {
            assert_ne!(unknown_members(&invalid), Vec::<String>::new());
        }
    }

    // Python: test_hook_returns.py::test_an_on_tool_call_hook_returns_a_bare_missing_payload_alone
    #[test]
    fn an_on_tool_call_hook_returns_a_bare_missing_payload_alone() {
        for (invalid, execution, refused) in [
            (json!({"kind": "missing_payload"}), "sync", false),
            (json!({"kind": "no_result"}), "sync", true),
            (
                json!({"kind": "missing_payload", "tasks": []}),
                "sync",
                true,
            ),
            (json!({"kind": "missing_payload"}), "async", true),
        ] {
            let scenario = json!({"setup": {"hooks": [{
                "name": "check",
                "trigger": "on_tool_call",
                "execution": execution,
                "reactions": [{"invalid_result": invalid}],
            }]}});
            assert_eq!(
                !unknown_members(&scenario).is_empty(),
                refused,
                "{invalid} on {execution}"
            );
        }
    }

    // Python: test_scenario_shape.py::test_a_spawned_task_takes_a_gate_a_delay_actions_and_an_after_gate
    #[test]
    fn a_spawned_task_takes_a_gate_a_delay_actions_and_an_after_gate() {
        for (spawn, problems) in [
            (
                json!({"gate": "go", "delay_ms": 5, "do": [], "after_do_gate": "done"}),
                vec![],
            ),
            (
                json!({"fail": "boom"}),
                vec!["setup.hooks[0].reactions[0].spawn: fail"],
            ),
            (
                json!({"do": [{"call": "send_event", "room_id": "$room", "typo": 1}]}),
                vec!["setup.hooks[0].reactions[0].spawn.do[0]: typo"],
            ),
        ] {
            let scenario = json!({"setup": {"hooks": [{
                "name": "h",
                "trigger": "before_broadcast",
                "reactions": [{"spawn": spawn}],
            }]}});
            assert_eq!(unknown_members(&scenario), problems);
        }
    }

    // Python: test_scenario_shape.py::test_a_hook_left_unnamed_is_labelled_where_it_is_registered_for_the_kit_or_a_room
    #[test]
    fn a_hook_left_unnamed_is_labelled_where_it_is_registered_for_the_kit_or_a_room() {
        for (call, problems) in [
            ("register_hook", vec![]),
            ("add_room_hook", vec![]),
            ("hook_engine.add_room_hook", vec![]),
            ("kit_executor.add_owner_room_hook", vec![]),
            ("kit_executor.hook", vec!["steps[0].hook: as"]),
        ] {
            let mut step =
                json!({"call": call, "hook": {"as": "first", "trigger": "after_broadcast"}});
            if call != "register_hook" && call != "kit_executor.hook" {
                step["room_id"] = json!("room-1");
            }
            assert_eq!(
                unknown_members(&json!({"steps": [step]})),
                problems,
                "{call}"
            );
        }
    }

    // Python: test_scenario_shape.py::test_an_executor_defines_its_hooks_by_name
    #[test]
    fn an_executor_defines_its_hooks_by_name() {
        for member in ["hooks", "room_hooks"] {
            let scenario = json!({"setup": {"executors": [
                {"id": "w1", member: [{"as": "audit", "trigger": "on_tool_call"}]}
            ]}});
            assert_eq!(
                unknown_members(&scenario),
                vec![format!("setup.executors[0].{member}[0]: as")]
            );
        }
    }

    // Python: test_scripted_models.py::test_role_policy_controls_are_not_silently_ignored
    #[test]
    fn role_policy_controls_are_not_silently_ignored() {
        for policy in [
            json!(null),
            json!({"role_overrides": []}),
            json!({"role_overrides": {"observer": null}}),
            json!({"role_overrides": {"observer": {"denny": ["*"]}}}),
        ] {
            let scenario = json!({"setup": {"channels": [
                {"id": "agent", "type": "ai", "tool_policy": policy}
            ]}});
            assert!(
                unknown_members(&scenario)
                    .iter()
                    .any(|problem| problem.contains("tool_policy"))
            );
        }
    }
}

#[cfg(test)]
mod planning_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn planning_fixture_accepts_only_boolean_options() {
        for value in [
            Value::Null,
            json!(0),
            json!(1),
            json!("true"),
            json!([]),
            json!({}),
        ] {
            let scenario = json!({"setup":{"channels":[{"id":"agent", "type":"ai", "enable_planning":value}]}});
            assert!(
                unknown_members(&scenario)
                    .iter()
                    .any(|message| message.contains("enable_planning: expected a boolean"))
            );
        }
        for value in [false, true] {
            let scenario = json!({"setup":{"channels":[{"id":"agent", "type":"ai", "enable_planning":value}]}});
            assert_eq!(unknown_members(&scenario), Vec::<String>::new());
        }
    }
}
