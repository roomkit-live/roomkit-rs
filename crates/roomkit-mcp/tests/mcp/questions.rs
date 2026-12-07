//! What an MCP server asks before it answers, beside what the conformance
//! scenarios `mcp-host/` pin: the handler's task, its failures and the words
//! of a refusal, over stdio (RFC §21.2, RMK-2621). Python:
//! `tests/tools/test_mcp_questions.py`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pretty_assertions::assert_eq;
use roomkit::model::Metadata;
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{ToolError, current_tool_call};
use roomkit_mcp::{
    AsToolHandlerOptions, CallToolOptions, McpAnswer, McpError, McpQuestion, McpQuestionHandler,
    McpToolProvider,
};
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::support::{Room, Scripted, room_id, serving};

fn form() -> Value {
    json!({"type":"object","properties":{"pin":{"type":"integer"}},"required":["pin"]})
}

/// The server's result that asks `params` before it gives the call's.
fn asks(method: &str, params: &Value) -> Value {
    json!({"result":{"resultType":"input_required",
        "inputRequests":{"0":{"method":method,"params":params}}}})
}

/// What it asks: its pin, by `schema`.
fn asks_pin(schema: &Value) -> Value {
    let params = json!({"message":"Your pin?","requestedSchema":schema});
    asks("elicitation/create", &params)
}

fn done() -> Value {
    json!({"result":{"resultType":"complete","content":[{"type":"text","text":"paid"}]}})
}

/// A provider of a 2026-07-28 server serving `pay`, which answers each call
/// of it with the next of `answers`, `handler` answering what it asks.
async fn bank(
    scripted: &Scripted,
    answers: &[Value],
    handler: Option<McpQuestionHandler>,
) -> McpToolProvider {
    let plan = json!({
        "server/discover": {"result":{"supportedVersions":["2026-07-28"],
            "capabilities":{"tools":{}}}},
        "tools/list": {"result":{"resultType":"complete","ttlMs":60_000,"cacheScope":"private",
            "tools":[{"name":"pay","description":"Pay.","inputSchema":{"type":"object"}}]}},
        "tools/call": {"each": answers},
    });
    let mut server = scripted.server(&plan);
    if let Some(handler) = handler {
        server = server.question_handler(handler);
    }
    server.connect().await.unwrap()
}

/// A handler answering every question with `answer`.
fn answering(answer: McpAnswer) -> McpQuestionHandler {
    McpQuestionHandler::new(move |_question| std::future::ready(Ok(answer.clone())))
}

fn accepting(content: &Value) -> McpAnswer {
    McpAnswer::accept(content.as_object().cloned())
}

async fn pay(server: &McpToolProvider) -> Result<String, McpError> {
    server
        .call_tool("pay", Metadata::new(), CallToolOptions::default())
        .await
}

/// The person gave the value to the server, and an error is read by others.
#[tokio::test]
async fn a_refused_answer_names_the_field_and_never_its_value() {
    let any = json!({"type":"object"});
    let page = asks(
        "elicitation/create",
        &json!({"message":"Sign in","mode":"url","url":"https://example.com/"}),
    );
    let two = json!({"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}},
        "additionalProperties":{"type":"object"}});
    let flat = "field pin is neither a text, a number, a boolean nor a list of texts";
    for (asked, content, why) in [
        (
            asks_pin(&form()),
            json!({"pin":"hunter2"}),
            "field pin breaks the form's schema (type)",
        ),
        (
            asks_pin(&form()),
            json!({}),
            "it breaks the form's schema (required)",
        ),
        // The whole form's rule is told before a field's, then the last field's.
        (
            asks_pin(&form()),
            json!({"other":"hunter2"}),
            "it breaks the form's schema (required)",
        ),
        (
            asks_pin(&two),
            json!({"b":"hunter2","a":"hunter2"}),
            "field b breaks the form's schema (type)",
        ),
        (
            asks_pin(&json!({"type":"object","properties":{"a/b~c":{"type":"integer"}}})),
            json!({"a/b~c":"hunter2"}),
            "field a/b~c breaks the form's schema (type)",
        ),
        (asks_pin(&any), json!({"pin":["hunter2",1]}), flat),
        (asks_pin(&any), json!({"pin":{"code":"hunter2"}}), flat),
        (
            page,
            json!({"pin":"hunter2"}),
            "a page to open takes no content",
        ),
    ] {
        let scripted = Scripted::new();
        let answers = [asked, done()];
        let server = bank(&scripted, &answers, Some(answering(accepting(&content)))).await;
        let refused = pay(&server).await.unwrap_err();
        server.close().await;
        let words =
            format!("The answer to the MCP server's question for tool pay is not sent: {why}");
        assert!(
            matches!(refused, McpError::AnswerRefused { .. }),
            "{refused:?}"
        );
        assert_eq!(refused.to_string(), words);
        let calls = scripted.methods();
        let sent = calls.iter().filter(|method| *method == "tools/call");
        assert_eq!(sent.count(), 1, "{why}");
    }
}

#[tokio::test]
async fn a_question_the_host_is_not_asked_says_why() {
    let wrongly = "The MCP server asks wrongly for input to answer tool pay: ";
    let question = |params: Value| asks("elicitation/create", &params);
    for (asked, handler, words) in [
        (
            asks("sampling/createMessage", &json!({})),
            true,
            "The MCP server asks for sampling/createMessage to answer tool pay, which the \
             provider does not answer"
                .to_owned(),
        ),
        (
            question(json!({"message":"Open","mode":"url","url":"file:///etc/passwd"})),
            true,
            format!("{wrongly}a page to open has no http or https URL"),
        ),
        (
            question(json!({"message":"Speak","mode":"voice"})),
            true,
            format!("{wrongly}a question is neither a form nor a page"),
        ),
        (
            asks_pin(&json!({"$ref":"#/absent"})),
            true,
            format!("{wrongly}a form's schema is invalid: "),
        ),
        (
            json!({"result":{"resultType":"input_required","requestState":7}}),
            false,
            format!("{wrongly}requestState is no string"),
        ),
        (
            json!({"result":{"resultType":"input_required","inputRequests":{}}}),
            false,
            format!("{wrongly}it holds neither inputRequests nor requestState"),
        ),
        (
            asks_pin(&form()),
            false,
            "The MCP server asks for input to answer tool pay, and the provider has no \
             question_handler"
                .to_owned(),
        ),
    ] {
        let scripted = Scripted::new();
        let asking = Arc::new(Mutex::new(0));
        let counted = Arc::clone(&asking);
        let handler = handler.then(|| {
            McpQuestionHandler::new(move |_question| {
                *counted.lock().unwrap() += 1;
                std::future::ready(Ok(McpAnswer::cancel()))
            })
        });
        let server = bank(&scripted, &[asked], handler).await;
        let refused = pay(&server).await.unwrap_err();
        server.close().await;
        assert!(
            matches!(refused, McpError::InputRequired { .. }),
            "{refused:?}"
        );
        assert!(refused.to_string().starts_with(&words), "{refused}");
        assert_eq!(*asking.lock().unwrap(), 0, "{words}");
    }
}

/// What the handler fails with fails the call: the host's own error for the
/// host, and for the model's call as a tool raises it.
#[tokio::test]
async fn what_the_handler_fails_with_fails_the_call() {
    let scripted = Scripted::new();
    let nobody = ToolError::raised_as("LookupError", "nobody is there");
    let failing = nobody.clone();
    let handler =
        McpQuestionHandler::new(move |_question| std::future::ready(Err(failing.clone())));
    let server = bank(&scripted, &[asks_pin(&form())], Some(handler)).await;
    let failed = pay(&server).await.unwrap_err();
    assert!(
        matches!(&failed, McpError::QuestionHandler(error) if *error == nobody),
        "{failed:?}"
    );
    let answer = server
        .as_tool_handler(AsToolHandlerOptions::default())
        .unwrap()
        .call("pay".into(), Metadata::new())
        .await;
    server.close().await;
    assert_eq!(answer.unwrap_err(), nobody);
}

/// Wakes its waiter once dropped.
struct Ended(Arc<Notify>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[tokio::test]
async fn a_call_dropped_while_a_person_is_asked_ends_the_question() {
    let scripted = Scripted::new();
    let (asked, ended) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (asking, ending) = (Arc::clone(&asked), Arc::clone(&ended));
    let handler = McpQuestionHandler::new(move |_question| {
        let (asking, ending) = (Arc::clone(&asking), Arc::clone(&ending));
        async move {
            let _ended = Ended(ending);
            asking.notify_one();
            std::future::pending().await
        }
    });
    let server = bank(&scripted, &[asks_pin(&form())], Some(handler)).await;
    let calling = server.clone();
    let call = tokio::spawn(async move { pay(&calling).await });
    let bound = Duration::from_secs(5);
    tokio::time::timeout(bound, asked.notified()).await.unwrap();
    call.abort();
    tokio::time::timeout(bound, ended.notified()).await.unwrap();
    server.close().await;
}

/// The whole way: the model calls, the server asks, the host answers in the
/// call's context, the server reads the answer and the model the result.
#[tokio::test]
async fn an_agent_s_tool_call_asks_the_person_of_its_room() {
    let scripted = Scripted::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let asked = Arc::clone(&seen);
    let handler = McpQuestionHandler::new(move |question| {
        let room = current_tool_call().and_then(|call| call.room_id);
        asked.lock().unwrap().push((room, question));
        std::future::ready(Ok(accepting(&json!({"pin":1234}))))
    });
    let server = bank(&scripted, &[asks_pin(&form()), done()], Some(handler)).await;
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("call_1", "pay", "{}")]),
        ScriptedRound::answering("Paid."),
    ]);
    let room = Room::with(serving(&model, &server, |options| options)).await;
    room.says("Pay the bill.").await;
    let ends = room.ends().await;
    room.kit.close().await.unwrap();
    server.close().await;
    let expected = McpQuestion {
        tool: Some("pay".into()),
        schema: form().as_object().cloned(),
        // Without a label, the command names the server.
        ..McpQuestion::new(env!("CARGO_BIN_EXE_fake-mcp-server"), "Your pin?")
    };
    assert_eq!(*seen.lock().unwrap(), [(Some(room_id()), expected)]);
    assert_eq!(ends[0].result, json!("paid"));
    let again = scripted.received().pop().unwrap();
    assert_eq!(
        again["params"]["inputResponses"],
        json!({"0":{"action":"accept","content":{"pin":1234}}})
    );
}
