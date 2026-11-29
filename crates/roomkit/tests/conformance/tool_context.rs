//! `tool_context.read` (roomkit-specs `conformance/README.md`, "Calls"): the
//! per-call tool context's accessors, read where the runner runs the call,
//! outside every turn and tool call (RFC §21.4), null where each answers its
//! empty value, `chain_depth` 0.

use serde_json::{Value, json};

/// What each accessor answers where the call runs.
pub(crate) fn read() -> Value {
    let names = roomkit_ai::current_tool_allowed_names().map(|names| {
        let mut names: Vec<_> = names.into_iter().collect();
        names.sort();
        names
    });
    json!({
        "room_id": roomkit_ai::current_tool_room_id(),
        "room": roomkit_ai::current_tool_room().map(|room| room.id.clone()),
        "actor_id": roomkit_ai::current_tool_actor_id(),
        "allowed_names": names,
        "call": roomkit_ai::current_tool_call().map(|call| call.tool_call_id),
        "chain_depth": roomkit_ai::current_tool_chain_depth(),
        "requester": roomkit_ai::current_tool_requester(),
        "response_metadata": roomkit_ai::current_response_metadata()
            .map(|record| Value::Object(record.to_metadata().into_iter().collect())),
        "turn_host": roomkit::current_turn_host().map(|_| true),
    })
}
