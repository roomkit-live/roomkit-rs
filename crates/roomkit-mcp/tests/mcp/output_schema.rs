//! A tool's output schema, kept from the listing, and a successful result
//! checked against it on every path a call takes (RFC §21.2, RK-21.2-022,
//! RK-21.2-028 to RK-21.2-031, RK-21.2-062); the result a host relays
//! (`call_tool_result`). How a schema is read, case by case, is
//! `output_schema`'s unit test.

use pretty_assertions::assert_eq;
use roomkit::model::Metadata;
use roomkit_ai::ToolError;
use roomkit_mcp::{
    AsToolHandlerOptions, CallToolOptions, CallToolResultOptions, McpError, McpToolProvider,
};
use serde_json::{Value, json};

use super::support::{Fake, Scripted};
use super::warnings::Warnings;

/// A server of an earlier revision's handshake, answered as `initialize`.
fn handshake() -> Value {
    json!({"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
        "serverInfo":{"name":"counts","version":"1"}}})
}

/// The output schema whose `required` member is an integer.
fn counted(required: &str) -> Value {
    json!({"type":"object","properties":{required:{"type":"integer"}},"required":[required]})
}

/// A tool listed with `schema` as its output schema, none for `None`.
fn listed(name: &str, schema: Option<&Value>) -> Value {
    let mut tool = json!({"name":name,"description":"Count.","inputSchema":{"type":"object"}});
    if let Some(schema) = schema {
        let members = tool.as_object_mut().unwrap();
        members.insert("outputSchema".to_owned(), schema.clone());
    }
    tool
}

/// A call's answer: `text`, with `structured` as its structured content
/// when there is some.
fn answered(text: &str, structured: Option<Value>) -> Value {
    let mut result = json!({"content":[{"type":"text","text":text}]});
    if let Some(structured) = structured {
        let members = result.as_object_mut().unwrap();
        members.insert("structuredContent".to_owned(), structured);
    }
    json!({ "result": result })
}

/// The reference implementation's listing test server
/// (`tests/test_mcp_listing.py`): `add`, and four counts listed with the
/// output schema whose `n` is an integer, one answering a count that keeps
/// it, one that breaks it, one none, one an error; `unlisted` answers,
/// though the listing never names it.
fn counts() -> Value {
    let n = counted("n");
    json!({
        "initialize": handshake(),
        "tools/list": {"result": {"tools": [
            listed("add", None),
            listed("bad_count", Some(&n)),
            listed("bare_count", Some(&n)),
            listed("failed_count", Some(&n)),
            listed("good_count", Some(&n)),
        ]}},
        "tools/call": {"by_name": {
            "add": answered("4", None),
            "good_count": answered("1", Some(json!({"n": 1}))),
            "bad_count": answered("many", Some(json!({"n": "many"}))),
            "bare_count": answered("1", None),
            "failed_count": {"result": {"content": [{"type":"text","text":"no count"}], "isError": true}},
            "unlisted": answered("served", None),
        }},
    })
}

/// The scripted server answering as `plan` says, of the handshake's
/// revision, as `adjust` adjusts it, connected.
async fn connected(
    scripted: &Scripted,
    plan: &Value,
    adjust: impl FnOnce(Fake) -> Fake,
) -> McpToolProvider {
    adjust(scripted.server(plan).protocol("legacy"))
        .connect()
        .await
        .unwrap()
}

/// What `provider`'s `call_tool_result` answers for the tool `name`.
async fn relayed(provider: &McpToolProvider, name: &str) -> Result<Metadata, McpError> {
    provider
        .call_tool_result(name, Metadata::new(), CallToolResultOptions::default())
        .await
}

/// The words of an [`McpError::OutputSchema`], or what came instead.
fn refusal<T: std::fmt::Debug>(answer: Result<T, McpError>) -> String {
    match answer {
        Err(McpError::OutputSchema { message }) => message,
        other => format!("not an output schema's refusal: {other:?}"),
    }
}

// Python: tests/test_mcp_listing.py::test_a_listed_tool_that_breaks_its_output_schema_fails
/// RFC §21.2 (RK-21.2-030): a successful result that breaks the output
/// schema its tool was listed with, or carries no structured content,
/// fails the call, on the raw path and the text one alike, in the MCP
/// SDK's words; one that keeps it is answered.
#[tokio::test]
async fn a_listed_tool_that_breaks_its_output_schema_fails() {
    let scripted = Scripted::new();
    let provider = connected(&scripted, &counts(), |server| server).await;
    let good = relayed(&provider, "good_count").await.unwrap();
    let bad = relayed(&provider, "bad_count").await;
    let bare = relayed(&provider, "bare_count").await;
    let text = provider
        .call_tool("bad_count", Metadata::new(), CallToolOptions::default())
        .await;
    provider.close().await;

    assert_eq!(good["structuredContent"], json!({"n": 1}));
    let bad = refusal(bad);
    assert!(
        bad.starts_with("Invalid structured content returned by tool bad_count: "),
        "{bad}"
    );
    assert_eq!(
        refusal(bare),
        "Tool bare_count has an output schema but did not return structured content"
    );
    assert_eq!(refusal(text), bad);
}

// Python: tests/test_mcp_listing.py::test_the_handler_fails_on_a_broken_result_too
/// The tool handler fails such a call as Python's raises: a
/// `RuntimeError` the tool raised.
#[tokio::test]
async fn the_handler_fails_on_a_broken_result_too() {
    let scripted = Scripted::new();
    let provider = connected(&scripted, &counts(), |server| server).await;
    let handler = provider
        .as_tool_handler(AsToolHandlerOptions::default())
        .unwrap();
    let answer = handler.call("bad_count".into(), Metadata::new()).await;
    provider.close().await;

    assert!(
        matches!(
            &answer,
            Err(ToolError::Raised { kind, message })
                if kind == "RuntimeError" && message.starts_with("Invalid structured content")
        ),
        "{answer:?}"
    );
}

// Python: tests/test_mcp_listing.py::test_an_error_result_is_not_validated
/// A result that says `isError` is not checked: it is the result, the
/// failure the host reads.
#[tokio::test]
async fn an_error_result_is_not_validated() {
    let scripted = Scripted::new();
    let provider = connected(&scripted, &counts(), |server| server).await;
    let result = relayed(&provider, "failed_count").await;
    provider.close().await;

    assert_eq!(result.unwrap()["isError"], json!(true));
}

// Python: tests/test_mcp_listing.py::test_a_tool_the_filter_hides_is_still_validated
/// The schemas come from the whole listing: a host calls a tool the model
/// never saw, one the filter leaves out or one an MCP App alone calls, and
/// its result is checked all the same.
#[tokio::test]
async fn a_tool_the_filter_hides_is_still_validated() {
    let mut plan = counts();
    let mut app = listed("app_count", Some(&counted("n")));
    app["_meta"] = json!({"ui": {"visibility": ["app"]}});
    plan["tools/list"]["result"]["tools"]
        .as_array_mut()
        .unwrap()
        .push(app);
    plan["tools/call"]["by_name"]["app_count"] = answered("many", Some(json!({"n": "many"})));
    let scripted = Scripted::new();
    let provider = connected(&scripted, &plan, |server| {
        server.tools(&["add", "app_count"])
    })
    .await;
    let names = provider.tool_names().unwrap();
    let hidden = relayed(&provider, "bad_count").await;
    let apps = relayed(&provider, "app_count").await;
    provider.close().await;

    assert_eq!(names, ["add"]);
    for refused in [refusal(hidden), refusal(apps)] {
        assert!(
            refused.starts_with("Invalid structured content returned by tool "),
            "{refused}"
        );
    }
}

// Python: tests/test_mcp_listing.py::test_without_discovery_the_connection_lists_nothing
/// RFC §21.2 (RK-21.2-028): without discovery nothing is listed, so
/// nothing is checked: the broken result is answered.
#[tokio::test]
async fn without_discovery_nothing_is_validated() {
    let scripted = Scripted::new();
    let provider = connected(&scripted, &counts(), |server| server.discover(false)).await;
    let result = relayed(&provider, "bad_count").await;
    provider.close().await;

    assert_eq!(result.unwrap()["structuredContent"], json!({"n": "many"}));
    assert!(
        !scripted
            .methods()
            .iter()
            .any(|method| method == "tools/list")
    );
}

// Python: tests/test_mcp_listing.py::test_calls_never_list_again_listed_or_not
/// RFC §21.2 (RK-21.2-029, RK-21.2-031): a call never lists the server's
/// tools, whether the listing named the tool or not; a tool it did not name
/// is called as it is.
#[tokio::test]
async fn calls_never_list_again_listed_or_not() {
    let scripted = Scripted::new();
    let provider = connected(&scripted, &counts(), |server| server).await;
    let handler = provider
        .as_tool_handler(AsToolHandlerOptions {
            gate_discovery: false,
        })
        .unwrap();
    for _ in 0..3 {
        assert_eq!(
            relayed(&provider, "good_count").await.unwrap()["structuredContent"],
            json!({"n": 1})
        );
        assert_eq!(
            relayed(&provider, "unlisted").await.unwrap()["content"][0]["text"],
            json!("served")
        );
        assert!(
            handler
                .call("unlisted".into(), Metadata::new())
                .await
                .is_ok()
        );
    }
    provider.close().await;

    let listings = scripted
        .methods()
        .into_iter()
        .filter(|method| method == "tools/list")
        .count();
    assert_eq!(listings, 1);
}

// Python: tests/test_mcp_listing.py::test_a_name_listed_twice_keeps_its_first_output_schema
/// The first definition of a name listed twice stands, its output schema
/// with it: a result is checked against the schema the kept tool was
/// listed with (RFC §21.2, RMK-1001).
#[tokio::test]
async fn a_name_listed_twice_keeps_its_first_output_schema() {
    let plan = json!({
        "initialize": handshake(),
        "tools/list": {"result": {"tools": [
            listed("count", Some(&counted("n"))),
            listed("count", Some(&counted("m"))),
        ]}},
        "tools/call": answered("1", Some(json!({"n": 1}))),
    });
    let scripted = Scripted::new();
    let provider = connected(&scripted, &plan, |server| server).await;
    let result = relayed(&provider, "count").await;
    provider.close().await;

    assert_eq!(result.unwrap()["structuredContent"], json!({"n": 1}));
}

// Python: tests/test_mcp_listing.py::test_an_unknown_dialect_is_read_once_with_a_warning_not_a_deprecation
/// RFC §21.2 (RK-21.2-062): a schema naming an unknown dialect is read as
/// 2020-12, with a warning naming the tool, once per listing: the schema is
/// read at the tool's first result, then kept.
#[tokio::test]
async fn an_unknown_dialect_is_read_once_per_listing_with_a_warning() {
    let mut schema = counted("n");
    schema["$schema"] = json!("https://schemas.invalid/unknown-once");
    let plan = json!({
        "initialize": handshake(),
        "tools/list": {"result": {"tools": [listed("read_once", Some(&schema))]}},
        "tools/call": answered("1", Some(json!({"n": 1}))),
    });
    let scripted = Scripted::new();
    let provider = connected(&scripted, &plan, |server| server).await;
    let (warnings, _capturing) = Warnings::capture();
    for _ in 0..2 {
        relayed(&provider, "read_once").await.unwrap();
    }
    provider.close().await;

    let warned = warnings.containing("names an unknown dialect");
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(
        warned[0].contains(
            "MCP tool 'read_once': its output schema names an unknown dialect \
             ('https://schemas.invalid/unknown-once'); read as 2020-12"
        ),
        "{warned:?}"
    );
}

// Python: tools/mcp.py MCPToolProvider.call_tool_result, the SDK's CallToolResult
/// The result a host relays is what the reference implementation's SDK
/// models of the server's (HITL 9727e774): every member the model has, a
/// member left out at its default, a member it does not have dropped, each
/// part with the members its kind has. The expected JSON is Python's
/// `model_dump(by_alias=True, mode="json")` of the same answer.
#[tokio::test]
async fn the_raw_result_is_what_the_reference_sdk_models() {
    let rich = json!({"result": {
        "content": [
            {"type":"text","text":"first","annotations":{"priority":0.3,"audience":["user"]},"vendor":1},
            {"type":"image","data":"AAAA","mimeType":"image/png","_meta":{"k":null}},
            {"type":"audio","data":"AAAA","mimeType":"audio/wav"},
            {"type":"resource","resource":{"uri":"file:///a.bin","blob":"AAAA","mimeType":"application/octet-stream"}},
            {"type":"resource","resource":{"uri":"file:///a.txt","text":"resource text","extra":true}},
            {"type":"resource_link","uri":"file:///b.txt","name":"b","size":3,"icons":[{"src":"https://a.invalid/i.png"}]},
        ],
        "structuredContent": {"n": null},
        "_meta": {"trace": "t"},
        "vendor": {"x": 1},
    }});
    let plan = json!({
        "initialize": handshake(),
        "tools/list": {"result": {"tools": []}},
        "tools/call": {"by_name": {"rich": rich, "moved": answered("moved c1", None)}},
    });
    let scripted = Scripted::new();
    let provider = connected(&scripted, &plan, |server| server).await;
    let rich = relayed(&provider, "rich").await.unwrap();
    let moved = relayed(&provider, "moved").await.unwrap();
    provider.close().await;

    assert_eq!(
        Value::Object(rich).to_string(),
        json!({
            "_meta": {"trace": "t"},
            "content": [
                {"type": "text", "text": "first",
                 "annotations": {"audience": ["user"], "priority": 0.3, "lastModified": null},
                 "_meta": null},
                {"type": "image", "data": "AAAA", "mimeType": "image/png",
                 "annotations": null, "_meta": {"k": null}},
                {"type": "audio", "data": "AAAA", "mimeType": "audio/wav",
                 "annotations": null, "_meta": null},
                {"type": "resource",
                 "resource": {"uri": "file:///a.bin", "mimeType": "application/octet-stream",
                              "_meta": null, "blob": "AAAA"},
                 "annotations": null, "_meta": null},
                {"type": "resource",
                 "resource": {"uri": "file:///a.txt", "mimeType": null, "_meta": null,
                              "text": "resource text"},
                 "annotations": null, "_meta": null},
                {"name": "b", "title": null, "uri": "file:///b.txt", "description": null,
                 "mimeType": null, "size": 3,
                 "icons": [{"src": "https://a.invalid/i.png", "mimeType": null, "sizes": null,
                            "theme": null}],
                 "annotations": null, "_meta": null, "type": "resource_link"},
            ],
            "structuredContent": {"n": null},
            "isError": false,
            "resultType": "complete",
        })
        .to_string()
    );
    assert_eq!(
        Value::Object(moved),
        json!({
            "_meta": null,
            "content": [{"type": "text", "text": "moved c1", "annotations": null, "_meta": null}],
            "structuredContent": null,
            "isError": false,
            "resultType": "complete",
        })
    );
}
