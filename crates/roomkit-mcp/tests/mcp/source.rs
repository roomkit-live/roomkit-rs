//! A provider as a tool source: when it lists its server again (RFC
//! §21.2), Python's `tests/test_mcp_tool_source.py`. The cases the shared
//! scenarios (conformance `mcp/`) do not reach: a listing taken again that
//! fails, a server that refuses to be listened to, a stream the server
//! ends, two reads at once. The server (`fixtures/source.rs`) speaks
//! 2026-07-28 and counts the listings and the listen requests it receives.

use std::sync::Arc;
use std::time::Duration;

use pretty_assertions::assert_eq;
use roomkit::model::{Metadata, ToolCallOutcome};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{AiChannel, AiChannelOptions, ToolEntry, ToolSource};
use roomkit_mcp::{CallToolOptions, McpError, McpToolProvider};
use serde_json::{Value, json};

use super::support::{Fake, PidFile, Room, channel, fake, gone_within};

#[path = "../../../roomkit/tests/support/warnings.rs"]
mod warnings;

/// The server as `spec` says: `ttl_ms`, and `listen` (`"serve"`,
/// `"refuse"`, or none).
fn server(spec: &Value) -> Fake {
    fake("source").arg("--source").arg(spec.to_string())
}

/// The provider of that server, connected.
async fn provider(spec: &Value) -> McpToolProvider {
    server(spec).connect().await.unwrap()
}

/// Calls `name` with `arguments`.
async fn call(provider: &McpToolProvider, name: &str, arguments: &Value) -> String {
    let arguments: Metadata = arguments.as_object().cloned().unwrap_or_default();
    provider
        .call_tool(name, arguments, CallToolOptions::default())
        .await
        .unwrap()
}

/// The listings and the listen requests the server has received.
async fn counts(provider: &McpToolProvider) -> Value {
    serde_json::from_str(&call(provider, "count", &json!({})).await).unwrap()
}

/// Waits for what the server sent to make the listing stale: it arrives on
/// its own stream, after the call that caused it was answered. Polled, as
/// nothing public can be awaited.
async fn until_stale(provider: &McpToolProvider) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !provider.listing_is_stale() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

/// The names of the tools a read gives.
async fn current(provider: &McpToolProvider) -> Vec<String> {
    let tools = provider.current_tools().await.unwrap();
    tools.into_iter().map(|tool| tool.name).collect()
}

const DAY: u64 = 86_400_000;

// Python: tests/test_mcp_tool_source.py::test_a_failed_listing_keeps_the_tools_held_and_stays_stale
#[tokio::test]
async fn a_failed_listing_keeps_the_tools_held_and_stays_stale() {
    let mcp = provider(&json!({ "listen": "serve", "ttl_ms": DAY })).await;
    current(&mcp).await;
    call(&mcp, "fail_listing", &json!({})).await;
    call(&mcp, "grow", &json!({ "name": "b" })).await;
    until_stale(&mcp).await;
    let (warnings, _capture) = warnings::Warnings::capture();
    let held = current(&mcp).await;
    assert!(!held.contains(&"b".to_owned()), "{held:?}");
    let failed = warnings.containing("listing its tools again failed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(failed[0].contains("listing unavailable"), "{failed:?}");
    call(&mcp, "mend_listing", &json!({})).await;
    assert!(current(&mcp).await.contains(&"b".to_owned()));
    assert_eq!(counts(&mcp).await, json!({ "listings": 3, "listens": 1 }));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_a_stream_lost_then_opened_again_lists_what_changed_meanwhile
#[tokio::test]
async fn a_stream_lost_then_opened_again_lists_what_changed_meanwhile() {
    for (ttl_ms, listings) in [(0, 3), (DAY, 2)] {
        let mcp = provider(&json!({ "listen": "serve", "ttl_ms": ttl_ms })).await;
        current(&mcp).await;
        call(&mcp, "drop_stream", &json!({})).await;
        until_stale(&mcp).await;
        // Changed while nothing listened, announced to nobody.
        call(&mcp, "grow_silently", &json!({ "name": "b" })).await;
        assert!(
            current(&mcp).await.contains(&"b".to_owned()),
            "ttl {ttl_ms}"
        );
        assert_eq!(
            counts(&mcp).await,
            json!({ "listings": listings, "listens": 2 }),
            "ttl {ttl_ms}"
        );
        mcp.close().await;
    }
}

// Python: tests/test_mcp_tool_source.py::test_a_task_cancelled_while_listening_closes_the_connection:
// where Python's cancelled task closes the provider as it unwinds, a Rust
// host closes it, or drops it; either ends the stream, the connection and
// the server.
#[tokio::test]
async fn a_provider_closed_or_dropped_while_listening_ends_its_server() {
    for dropped in [false, true] {
        let pid = PidFile::new();
        let mcp = pid
            .on(server(&json!({ "listen": "serve" })))
            .connect()
            .await
            .unwrap();
        current(&mcp).await;
        let process = pid.pid();
        if dropped {
            drop(mcp);
        } else {
            mcp.close().await;
            assert!(!mcp.connected());
        }
        assert!(
            gone_within(process, Duration::from_secs(5)).await,
            "dropped: {dropped}"
        );
    }
}

// Python: tests/test_mcp_tool_source.py::test_a_change_announced_while_a_listing_is_read_leaves_it_stale
#[tokio::test]
async fn a_change_announced_while_a_listing_is_read_leaves_it_stale() {
    let mcp = provider(&json!({ "listen": "serve", "ttl_ms": DAY })).await;
    current(&mcp).await;
    call(&mcp, "slow_listing", &json!({})).await;
    call(&mcp, "grow", &json!({ "name": "b" })).await;
    until_stale(&mcp).await;
    let reading = tokio::spawn({
        let mcp = mcp.clone();
        async move { current(&mcp).await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while counts(&mcp).await["listings"].as_u64().unwrap() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // The server took its listing; this change comes after it.
    call(&mcp, "grow", &json!({ "name": "c" })).await;
    assert!(!reading.await.unwrap().contains(&"c".to_owned()));
    assert!(current(&mcp).await.contains(&"c".to_owned()));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_a_server_refusing_to_be_listened_to_is_listed_at_each_read
#[tokio::test]
async fn a_server_refusing_to_be_listened_to_is_listed_at_each_read() {
    let mcp = provider(&json!({ "listen": "refuse" })).await;
    current(&mcp).await;
    current(&mcp).await;
    // Asked once: a refusal is not asked again, the listing read by its time (0).
    assert_eq!(counts(&mcp).await, json!({ "listings": 3, "listens": 1 }));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_a_stream_the_server_ends_leaves_the_listing_to_its_time
#[tokio::test]
async fn a_stream_the_server_ends_leaves_the_listing_to_its_time() {
    let mcp = provider(&json!({ "listen": "serve" })).await;
    current(&mcp).await;
    current(&mcp).await;
    assert_eq!(counts(&mcp).await, json!({ "listings": 2, "listens": 1 }));
    call(&mcp, "hang_up", &json!({})).await;
    until_stale(&mcp).await;
    current(&mcp).await;
    current(&mcp).await;
    assert_eq!(counts(&mcp).await, json!({ "listings": 4, "listens": 1 }));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_reads_at_once_after_an_announcement_list_once
#[tokio::test]
async fn reads_at_once_after_an_announcement_list_once() {
    let mcp = provider(&json!({ "listen": "serve", "ttl_ms": DAY })).await;
    current(&mcp).await;
    call(&mcp, "grow", &json!({ "name": "b" })).await;
    until_stale(&mcp).await;
    let (first, second) = tokio::join!(current(&mcp), current(&mcp));
    assert_eq!(first, second);
    assert!(mcp.tool_names().unwrap().contains(&"b".to_owned()));
    assert_eq!(counts(&mcp).await, json!({ "listings": 2, "listens": 1 }));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_without_discovery_a_provider_gives_no_tools
#[tokio::test]
async fn without_discovery_a_provider_gives_no_tools() {
    let mcp = server(&json!({})).discover(false).connect().await.unwrap();
    assert_eq!(mcp.current_tools().await.unwrap(), Vec::new());
    assert_eq!(counts(&mcp).await, json!({ "listings": 0, "listens": 0 }));
    mcp.close().await;
}

// Python: tests/test_mcp_tool_source.py::test_a_provider_not_connected_has_no_current_tools
#[tokio::test]
async fn a_provider_not_connected_has_no_current_tools() {
    let mcp = server(&json!({})).provider();
    assert!(matches!(
        mcp.current_tools().await,
        Err(McpError::NotConnected)
    ));
}

/// End to end, as `examples/mcp_tool_source.py` shows it in Python: an
/// agent given the provider among its tools offers, from the next turn on,
/// a tool its server adds and announces, and the provider serves its call.
#[tokio::test]
async fn an_agent_offers_a_tool_its_server_adds_from_the_next_turn() {
    let mcp = provider(&json!({ "listen": "serve" })).await;
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("call_1", "grow", r#"{"name": "refund"}"#)]),
        ScriptedRound::answering("Grown."),
        ScriptedRound::calling("", [("call_2", "refund", "{}")]),
        ScriptedRound::answering("Refunded."),
    ]);
    let source: Arc<dyn ToolSource> = Arc::new(mcp.clone());
    let options = AiChannelOptions {
        tools: vec![ToolEntry::Source(source)],
        ..AiChannelOptions::default()
    };
    let agent = AiChannel::new(channel("assistant"), model.clone(), options).unwrap();
    let room = Room::with(agent).await;
    room.says("Add the refund tool.").await;
    room.says("Refund order 42.").await;
    let declared: Vec<bool> = model
        .requests()
        .iter()
        .map(|request| request.tools.iter().any(|tool| tool.name == "refund"))
        .collect();
    assert_eq!(declared, [false, false, true, true]);
    let ends: Vec<(String, Option<ToolCallOutcome>)> = room
        .ends()
        .await
        .into_iter()
        .map(|row| (row.tool_name, row.outcome))
        .collect();
    assert_eq!(
        ends,
        [
            ("grow".to_owned(), Some(ToolCallOutcome::Served)),
            ("refund".to_owned(), Some(ToolCallOutcome::Served)),
        ]
    );
    room.kit.close().await.unwrap();
    mcp.close().await;
}

// RFC §21.2, RK-21.2-061, as Python's provider: a server gone after a read
// leaves the provider connected for its tool source, which serves the
// tools held (MCP lets a client serve a stale response on a server's
// downtime): the listing taken again fails, with a warning, and the
// channel's next turn still declares the tools held.
#[tokio::test]
async fn a_server_gone_after_a_read_leaves_the_tools_held() {
    let (warnings, _capture) = warnings::Warnings::capture();
    let pid = PidFile::new();
    let mcp = pid
        .on(server(&json!({ "listen": "serve" })))
        .connect()
        .await
        .unwrap();
    let model = ScriptedProvider::new([
        ScriptedRound::answering("First."),
        ScriptedRound::answering("Second."),
    ]);
    let source: Arc<dyn ToolSource> = Arc::new(mcp.clone());
    let options = AiChannelOptions {
        tools: vec![ToolEntry::Source(source)],
        ..AiChannelOptions::default()
    };
    let agent = AiChannel::new(channel("assistant"), model.clone(), options).unwrap();
    let room = Room::with(agent).await;
    room.says("Hello.").await;
    let held = current(&mcp).await;
    let process = pid.pid();
    let arguments = Metadata::new();
    let crashed = mcp
        .call_tool("crash", arguments, CallToolOptions::default())
        .await;
    assert!(crashed.is_err(), "{crashed:?}");
    assert!(gone_within(process, Duration::from_secs(5)).await);
    assert_eq!(current(&mcp).await, held);
    room.says("Hello again.").await;
    let declared: Vec<Vec<String>> = model
        .requests()
        .iter()
        .map(|request| request.tools.iter().map(|tool| tool.name.clone()).collect())
        .collect();
    assert_eq!(declared[1], declared[0]);
    assert!(declared[1].contains(&"grow".to_owned()), "{declared:?}");
    let failed = warnings.containing("listing its tools again failed");
    assert!(
        !failed.is_empty()
            && failed
                .iter()
                .all(|line| line.contains(&format!("keeping the {} held", held.len()))),
        "{failed:?}"
    );
    room.kit.close().await.unwrap();
    mcp.close().await;
}
