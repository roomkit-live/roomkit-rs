//! A tool call an MCP server answers with a task, beside what the conformance
//! scenarios `mcp-host/` pin: a call cut short, a provider that closes, the
//! bound of an agent's call and the words of a failure, over stdio (RFC §21.2,
//! RMK-2624). Python: `tests/tools/test_mcp_tasks.py`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pretty_assertions::assert_eq;
use roomkit::model::Metadata;
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{AiChannelOptions, ToolError};
use roomkit_mcp::{
    CallToolOptions, McpAnswer, McpError, McpQuestionHandler, McpToolProvider, RequestOptions,
};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::support::{Room, Scripted, serving};

const HOUR: u64 = 3_600_000;

/// A task's state: `status`, asked for again in a millisecond.
fn task(status: &str, more: &Value) -> Value {
    let mut result = json!({"resultType":"complete","status":status,"pollIntervalMs":1});
    let members = more.as_object().cloned().unwrap_or_default();
    result.as_object_mut().unwrap().extend(members);
    json!({ "result": result })
}

fn completed() -> Value {
    let result = json!({"content":[{"type":"text","text":"42 pages"}]});
    task("completed", &json!({ "result": result }))
}

fn asking() -> Value {
    let params = json!({"message":"Are you sure?","requestedSchema":{"type":"object"}});
    let question = json!({"method":"elicitation/create","params":params});
    task("input_required", &json!({"inputRequests":{"a":question}}))
}

/// What a 2026-07-28 server answers that runs each call of `report` as a task
/// asked for every `interval` milliseconds, `states` what it answers each
/// `tasks/get` with.
fn plan(interval: u64, states: &Value) -> Value {
    let schema = json!({"type":"object","properties":{"pages":{"type":"integer"}}});
    let tools = json!([
        {"name":"report","description":"Write it.","inputSchema":{"type":"object"}},
        {"name":"count","description":"Count.","inputSchema":{"type":"object"},
            "outputSchema":schema},
    ]);
    let acknowledged = json!({"result":{"resultType":"complete"}});
    json!({
        "server/discover": {"result":{"supportedVersions":["2026-07-28"],
            "capabilities":{"tools":{}}}},
        "tools/list": {"result":{"resultType":"complete","ttlMs":60_000,"cacheScope":"private",
            "tools":tools}},
        "tools/call": {"result":{"resultType":"task","taskId":"t","status":"working",
            "pollIntervalMs":interval}},
        "tasks/get": states,
        "tasks/update": acknowledged,
        "tasks/cancel": acknowledged,
    })
}

/// A provider of that server, `handler` answering what its tasks ask.
async fn office(
    scripted: &Scripted,
    interval: u64,
    states: &Value,
    handler: Option<McpQuestionHandler>,
) -> McpToolProvider {
    let mut server = scripted.server(&plan(interval, states));
    if let Some(handler) = handler {
        server = server.question_handler(handler);
    }
    server.connect().await.unwrap()
}

async fn called(server: &McpToolProvider, tool: &str) -> Result<String, McpError> {
    server
        .call_tool(tool, Metadata::new(), CallToolOptions::default())
        .await
}

fn calling(server: &McpToolProvider) -> JoinHandle<Result<String, McpError>> {
    let server = server.clone();
    tokio::spawn(async move { called(&server, "report").await })
}

/// Waits until the server has read a request of `method`, 5 seconds at most.
async fn asked_for(scripted: &Scripted, method: &str) {
    let read = async {
        while !scripted.methods().iter().any(|read| read == method) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let read = tokio::time::timeout(Duration::from_secs(5), read).await;
    assert!(read.is_ok(), "no {method} in {:?}", scripted.methods());
}

/// How many requests of `method` the server read.
fn times(scripted: &Scripted, method: &str) -> usize {
    let methods = scripted.methods();
    methods.iter().filter(|read| *read == method).count()
}

/// At once, not when the provider closes.
#[tokio::test]
async fn a_dropped_call_s_task_is_cancelled() {
    let scripted = Scripted::new();
    let server = office(&scripted, 1, &json!("silent"), None).await;
    let call = calling(&server);
    asked_for(&scripted, "tasks/get").await;
    call.abort();
    asked_for(&scripted, "tasks/cancel").await;
    server.close().await;
    assert_eq!(times(&scripted, "tasks/cancel"), 1);
    let cancel = scripted.received();
    let cancel = cancel
        .iter()
        .find(|read| read["method"] == "tasks/cancel")
        .unwrap();
    assert_eq!(cancel["params"]["taskId"], "t");
}

/// The connection's runtime sends the cancellation: the call's own is gone,
/// as when a blocking host runs one call on it.
#[test]
fn a_call_dropped_outside_its_runtime_cancels_its_task() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let calling = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let scripted = Scripted::new();
    let server = runtime.block_on(office(&scripted, 1, &json!("silent"), None));
    let mut call = Box::pin(called(&server, "report"));
    let ended = calling.block_on(async {
        tokio::select! {
            ended = &mut call => Some(ended),
            () = asked_for(&scripted, "tasks/get") => None,
        }
    });
    assert!(ended.is_none(), "{ended:?}");
    drop(calling);
    drop(call);
    runtime.block_on(asked_for(&scripted, "tasks/cancel"));
    runtime.block_on(server.close());
    assert_eq!(times(&scripted, "tasks/cancel"), 1);
}

#[tokio::test]
async fn a_call_dropped_while_a_person_is_asked_cancels_its_task() {
    let scripted = Scripted::new();
    let asked = Arc::new(Notify::new());
    let told = Arc::clone(&asked);
    let handler = McpQuestionHandler::new(move |_question| {
        told.notify_one();
        std::future::pending()
    });
    let server = office(&scripted, 1, &asking(), Some(handler)).await;
    let call = calling(&server);
    tokio::time::timeout(Duration::from_secs(5), asked.notified())
        .await
        .unwrap();
    call.abort();
    asked_for(&scripted, "tasks/cancel").await;
    server.close().await;
    assert_eq!(times(&scripted, "tasks/update"), 0);
}

#[tokio::test]
async fn a_handler_that_fails_fails_the_call_and_cancels_its_task() {
    let scripted = Scripted::new();
    let nobody = ToolError::raised_as("LookupError", "nobody is there");
    let failing = nobody.clone();
    let handler =
        McpQuestionHandler::new(move |_question| std::future::ready(Err(failing.clone())));
    let server = office(&scripted, 1, &asking(), Some(handler)).await;
    let failed = called(&server, "report").await.unwrap_err();
    assert!(
        matches!(&failed, McpError::QuestionHandler(error) if *error == nobody),
        "{failed:?}"
    );
    asked_for(&scripted, "tasks/cancel").await;
    server.close().await;
}

/// The server is told on the connection that closes, once, and the call ends
/// then, as one of a provider that is not connected.
#[tokio::test]
async fn a_provider_that_closes_cancels_the_tasks_it_follows() {
    let scripted = Scripted::new();
    let long = task("working", &json!({ "pollIntervalMs": HOUR }));
    let server = office(&scripted, 1, &long, None).await;
    let call = calling(&server);
    asked_for(&scripted, "tasks/get").await;
    // The answer is read, and the call waits an hour.
    tokio::time::sleep(Duration::from_millis(50)).await;
    server.close().await;
    let failed = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(failed, McpError::NotConnected), "{failed:?}");
    assert_eq!(times(&scripted, "tasks/cancel"), 1);
    assert_eq!(times(&scripted, "tasks/get"), 1);
}

/// The provider is closed and connected again while a person answers: the
/// connection that takes the answer gives the task.
#[tokio::test]
async fn a_task_is_followed_on_the_connection_that_gave_it() {
    let scripted = Scripted::new();
    let mut plan = plan(1, &completed());
    let question = asking()["result"]["inputRequests"].clone();
    let asks = json!({"result":{"resultType":"input_required","inputRequests":question}});
    // Each connection's server asks at its first call.
    plan["tools/call"] = json!({"each":[asks, plan["tools/call"]]});
    let (asked, entered) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let person = (Arc::clone(&asked), Arc::clone(&entered));
    let handler = McpQuestionHandler::new(move |_question| {
        let (asked, entered) = person.clone();
        async move {
            asked.notify_one();
            entered.notified().await;
            Ok(McpAnswer::decline())
        }
    });
    let server = scripted.server(&plan).question_handler(handler);
    let server = server.connect().await.unwrap();
    let call = calling(&server);
    asked.notified().await;
    server.close().await;
    server.connect().await.unwrap();
    entered.notify_one();
    asked.notified().await;
    entered.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(5), call).await;
    server.close().await;
    assert_eq!(result.unwrap().unwrap().unwrap(), "42 pages");
}

#[tokio::test]
async fn a_server_silent_about_a_cancel_does_not_hold_the_closing() {
    let scripted = Scripted::new();
    let mut silent = plan(HOUR, &completed());
    silent["tasks/cancel"] = json!("silent");
    let server = scripted.server(&silent).connect().await.unwrap();
    let call = calling(&server);
    asked_for(&scripted, "tools/call").await;
    // The answer is read, and the task followed.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let closing = tokio::spawn(async move { server.close().await });
    asked_for(&scripted, "tasks/cancel").await;
    // Two seconds at most are waited, then the server is stopped.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    let closed = tokio::time::timeout(Duration::from_secs(1), closing).await;
    assert!(closed.is_ok(), "the closing waits longer");
    assert!(matches!(call.await.unwrap(), Err(McpError::NotConnected)));
}

#[tokio::test]
async fn a_task_s_result_is_checked_against_the_tool_s_output_schema() {
    let scripted = Scripted::new();
    let result = json!({"content":[],"structuredContent":{"pages":"many"}});
    let broken = task("completed", &json!({ "result": result }));
    let server = office(&scripted, 1, &broken, None).await;
    let failed = called(&server, "count").await.unwrap_err();
    server.close().await;
    assert!(
        matches!(&failed, McpError::OutputSchema { message } if message.contains("many")),
        "{failed:?}"
    );
}

#[tokio::test]
async fn a_task_without_a_result_says_why() {
    let cancelled = "The MCP server cancelled the task of tool report";
    let wrong = "The MCP server gives a wrong task for tool report";
    for (state, words) in [
        (
            task(
                "cancelled",
                &json!({"statusMessage":"stopped by an operator"}),
            ),
            format!("{cancelled}: stopped by an operator"),
        ),
        (task("cancelled", &json!({})), cancelled.to_owned()),
        (
            task("completed", &json!({})),
            format!("{wrong}: it is completed without a result"),
        ),
        (
            task("completed", &json!({"result":{"structuredContent":{}}})),
            format!("{wrong}: its result is none of a tool"),
        ),
    ] {
        let scripted = Scripted::new();
        let server = office(&scripted, 1, &state, None).await;
        let failed = called(&server, "report").await.unwrap_err();
        server.close().await;
        assert_eq!(failed.to_string(), words);
        assert!(matches!(failed, McpError::Task { .. }), "{failed:?}");
        assert_eq!(times(&scripted, "tasks/cancel"), 0);
    }
}

/// A model that calls `report` once, in a channel that gives it `bound`.
fn reporting(
    server: &McpToolProvider,
    bound: Duration,
) -> (ScriptedProvider, roomkit_ai::AiChannel<ScriptedProvider>) {
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("call_1", "report", "{}")]),
        ScriptedRound::answering("Done."),
    ]);
    let agent = serving(&model, server, |options| AiChannelOptions {
        tool_timeouts: BTreeMap::from([("report".into(), Some(bound))]),
        tool_loop_timeout: None,
        ..options
    });
    (model, agent)
}

/// The `timeout` a host's own call has by default is not an agent's
/// (RMK-2623): the task is asked for an hour after it is given.
#[tokio::test]
async fn an_agent_s_call_lasts_as_long_as_its_channel_lets_it() {
    let scripted = Scripted::new();
    let server = office(&scripted, HOUR, &completed(), None).await;
    let (model, agent) = reporting(&server, Duration::from_millis(24 * HOUR));
    let room = Room::with(agent).await;
    let hours_pass = async {
        loop {
            // The server's answer is read, and the call waits.
            tokio::time::sleep(Duration::from_millis(50)).await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(HOUR + 1)).await;
            tokio::time::resume();
        }
    };
    tokio::select! {
        () = room.says("Write the report.") => {}
        () = hours_pass => {}
    }
    let ends = room.ends().await;
    room.kit.close().await.unwrap();
    server.close().await;
    assert_eq!(ends[0].result, json!("42 pages"));
    assert_eq!(model.requests().len(), 2);
}

#[tokio::test]
async fn the_channel_s_bound_on_a_tool_cancels_its_task() {
    let scripted = Scripted::new();
    let server = office(&scripted, HOUR, &completed(), None).await;
    let (model, agent) = reporting(&server, Duration::from_millis(300));
    let room = Room::with(agent).await;
    room.says("Write the report.").await;
    asked_for(&scripted, "tasks/cancel").await;
    room.ends().await;
    room.kit.close().await.unwrap();
    server.close().await;
    assert_eq!(model.requests().len(), 2);
    assert_eq!(times(&scripted, "tasks/get"), 0);
}

/// A host may ask about a task itself: nothing is followed for it.
#[tokio::test]
async fn a_host_s_own_request_about_a_task_is_sent_as_any_other() {
    let scripted = Scripted::new();
    let server = office(&scripted, 1, &task("working", &json!({})), None).await;
    let named = Metadata::from_iter([("taskId".to_owned(), json!("t"))]);
    let state = server
        .request("tasks/get", Some(&named), RequestOptions::default())
        .await
        .unwrap();
    server.close().await;
    assert_eq!(state["status"], "working");
    assert_eq!(times(&scripted, "tasks/cancel"), 0);
}
