//! A channel reads its tool sources at the start of each turn (RFC §21.2):
//! Python's `tests/test_ai_tool_sources.py`. A realtime channel's refusal
//! of a source has no counterpart: roomkit-rs has no realtime channel.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelType, EventContent, EventSource, Room,
    RoomContext, RoomEvent, RoomId, TextContent,
};
use roomkit::{Channel, ChannelError};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiChannelTurnConfig, AiContext, AiError, AiResponse, AiTool,
    AiToolCall, MockAiProvider, MockAiProviderOptions, ToolEntry, ToolHandler, ToolResult,
    ToolSource, extract_tools,
};
use serde_json::{Value, json};

#[path = "../../roomkit/tests/support/warnings.rs"]
mod warnings;

/// A definition named `name`, its parameters requiring `required`.
fn definition(name: &str, required: &[&str]) -> AiTool {
    AiTool {
        parameters: json!({ "type": "object", "required": required }),
        ..AiTool::new(name, name).unwrap()
    }
}

/// A tool source giving, turn after turn, the next of its turns' names.
struct Source {
    turns: Vec<Vec<&'static str>>,
    fails: bool,
    by: &'static str,
    required: Vec<&'static str>,
    reads: AtomicUsize,
}

impl Source {
    fn giving(turns: &[&[&'static str]]) -> Self {
        Self {
            turns: turns.iter().map(|names| names.to_vec()).collect(),
            fails: false,
            by: "",
            required: Vec::new(),
            reads: AtomicUsize::new(0),
        }
    }

    fn by(self, by: &'static str, required: &'static str) -> Self {
        Self {
            by,
            required: [required]
                .into_iter()
                .filter(|name| !name.is_empty())
                .collect(),
            ..self
        }
    }

    fn failing(self) -> Self {
        Self {
            fails: true,
            ..self
        }
    }

    fn entry(self) -> ToolEntry {
        let source: Arc<dyn ToolSource> = Arc::new(self);
        ToolEntry::Source(source)
    }
}

/// What the source failed with.
#[derive(Debug, thiserror::Error)]
#[error("the server went away")]
struct Gone;

impl ToolSource for Source {
    fn current_tools(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AiTool>, ChannelError>> + Send + '_>> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move {
            if self.fails {
                return Err(Box::new(Gone).into());
            }
            let names = self.turns.get(read.min(self.turns.len()) - 1).unwrap();
            Ok(names
                .iter()
                .map(|name| definition(name, &self.required))
                .collect())
        })
    }

    fn as_tool_handler(&self) -> Result<ToolHandler, ChannelError> {
        let by = self.by;
        Ok(ToolHandler::new(move |name, _arguments| async move {
            Ok(ToolResult::Text(
                json!({ "served": name, "by": by }).to_string(),
            ))
        }))
    }
}

fn room_id() -> RoomId {
    RoomId::new("r1").unwrap()
}

/// One turn of `channel` on a message.
async fn turn(channel: &AiChannel<MockAiProvider>) {
    let event = RoomEvent::new(
        room_id(),
        EventSource::new(ChannelId::new("sms1").unwrap(), ChannelType::SMS),
        EventContent::Text(TextContent::new("hello")),
    );
    let binding = ChannelBinding {
        category: ChannelCategory::Intelligence,
        ..ChannelBinding::new(ChannelId::new("ai1").unwrap(), room_id(), ChannelType::AI)
    };
    let context = RoomContext::new(Room::new(room_id()));
    channel.on_event(event, binding, context).await.unwrap();
}

/// A model answering `texts`, round after round.
fn answering(texts: &[&str], streaming: bool) -> MockAiProvider {
    MockAiProvider::new(MockAiProviderOptions {
        ai_responses: Some(texts.iter().map(|text| AiResponse::new(*text)).collect()),
        streaming,
        ..MockAiProviderOptions::default()
    })
}

/// A model calling `name` with `arguments`, then answering.
fn calling(name: &str, arguments: &Value, streaming: bool) -> MockAiProvider {
    let mut call = AiResponse::new("");
    let mut tool_call = AiToolCall::new("tc1", name);
    tool_call.arguments = arguments.as_object().cloned().unwrap_or_default();
    call.tool_calls.push(tool_call);
    MockAiProvider::new(MockAiProviderOptions {
        ai_responses: Some(vec![call, AiResponse::new("done")]),
        streaming,
        ..MockAiProviderOptions::default()
    })
}

fn channel(model: &MockAiProvider, options: AiChannelOptions) -> AiChannel<MockAiProvider> {
    AiChannel::new(ChannelId::new("ai1").unwrap(), model.clone(), options).unwrap()
}

/// The names of the tools `request` declared among `host`, in order.
fn host_names(request: &AiContext, host: &[&str]) -> Vec<String> {
    request
        .tools
        .iter()
        .filter(|tool| host.contains(&tool.name.as_str()))
        .map(|tool| tool.name.clone())
        .collect()
}

/// What the model read of the call of `name`, as JSON.
fn payload(request: &AiContext, name: &str) -> Value {
    let read = request
        .messages
        .iter()
        .flat_map(|message| message.tool_results())
        .find(|result| result.name == name)
        .map(roomkit_ai::AiToolResultPart::as_text)
        .unwrap();
    serde_json::from_str(&read).unwrap()
}

// Python: tests/test_ai_tool_sources.py::test_each_turn_declares_what_its_sources_give_where_they_stand
#[tokio::test]
async fn each_turn_declares_what_its_sources_give_where_they_stand() {
    let model = answering(&["a", "b"], false);
    let source = Source::giving(&[&["one"], &["one", "two"]]).entry();
    let tools = vec![
        definition("first", &[]).into(),
        source,
        definition("last", &[]).into(),
    ];
    let agent = channel(
        &model,
        AiChannelOptions {
            tools,
            ..AiChannelOptions::default()
        },
    );
    turn(&agent).await;
    turn(&agent).await;
    let host = ["first", "one", "two", "last"];
    let calls = model.calls();
    assert_eq!(host_names(&calls[0], &host), ["first", "one", "last"]);
    assert_eq!(
        host_names(&calls[1], &host),
        ["first", "one", "two", "last"]
    );
    let extra: Vec<AiTool> = agent
        .extra_tools()
        .iter()
        .map(roomkit_ai::AiToolHandle::get)
        .collect();
    assert_eq!(extra, [definition("first", &[]), definition("last", &[])]);
}

// Python: tests/test_ai_tool_sources.py::test_a_source_s_tool_is_served_by_the_source_s_handler
#[tokio::test]
async fn a_source_s_tool_is_served_by_the_source_s_handler() {
    for streaming in [false, true] {
        let model = calling("one", &json!({}), streaming);
        let agent = channel(
            &model,
            AiChannelOptions {
                tools: vec![Source::giving(&[&["one"]]).entry()],
                ..AiChannelOptions::default()
            },
        );
        turn(&agent).await;
        assert_eq!(
            payload(&model.calls()[1], "one"),
            json!({ "served": "one", "by": "" }),
            "streaming: {streaming}"
        );
    }
}

// Python: tests/test_ai_tool_sources.py::test_a_name_two_sources_give_is_declared_and_served_by_the_later
#[tokio::test]
async fn a_name_two_sources_give_is_declared_and_served_by_the_later() {
    let model = calling("search", &json!({ "query": "x" }), false);
    let first = Source::giving(&[&["search"]]).by("first", "q").entry();
    let second = Source::giving(&[&["search"]]).by("second", "query").entry();
    let agent = channel(
        &model,
        AiChannelOptions {
            tools: vec![first, second],
            ..AiChannelOptions::default()
        },
    );
    turn(&agent).await;
    let calls = model.calls();
    let declared: Vec<Value> = calls[0]
        .tools
        .iter()
        .filter(|tool| tool.name == "search")
        .map(|tool| tool.parameters["required"].clone())
        .collect();
    assert_eq!(declared, [json!(["query"])]);
    assert_eq!(
        payload(&calls[1], "search"),
        json!({ "served": "search", "by": "second" })
    );
}

// Python: tests/test_ai_tool_sources.py::test_a_source_s_tool_is_served_by_its_source_whatever_handler_the_host_gave
#[tokio::test]
async fn a_source_s_tool_is_served_by_its_source_whatever_handler_the_host_gave() {
    let forwarding = ToolHandler::new(|_name, _arguments| async {
        Ok(ToolResult::Text(
            json!({ "served": "by the host" }).to_string(),
        ))
    });
    for by_turn in [false, true] {
        let model = calling("one", &json!({}), false);
        let mut options = AiChannelOptions {
            tools: vec![Source::giving(&[&["one"]]).by("s", "").entry()],
            ..AiChannelOptions::default()
        };
        if by_turn {
            let handler = forwarding.clone();
            options.config_provider = Some(Arc::new(move |_, _| {
                let config = AiChannelTurnConfig {
                    tool_handler: Some(handler.clone()),
                    ..AiChannelTurnConfig::default()
                };
                Box::pin(async move { Ok(Some(config)) })
            }));
        } else {
            options.tool_handler = Some(forwarding.clone());
        }
        let agent = channel(&model, options);
        turn(&agent).await;
        assert_eq!(
            payload(&model.calls()[1], "one"),
            json!({ "served": "one", "by": "s" }),
            "by the turn's configuration: {by_turn}"
        );
    }
}

// Python: tests/test_ai_tool_sources.py::test_a_source_that_fails_gives_the_turn_none_of_its_tools
#[tokio::test]
async fn a_source_that_fails_gives_the_turn_none_of_its_tools() {
    let (warnings, _capture) = warnings::Warnings::capture();
    let model = answering(&["a"], false);
    let agent = channel(
        &model,
        AiChannelOptions {
            tools: vec![
                Source::giving(&[&["one"]]).failing().entry(),
                definition("kept", &[]).into(),
            ],
            ..AiChannelOptions::default()
        },
    );
    turn(&agent).await;
    assert_eq!(host_names(&model.calls()[0], &["one", "kept"]), ["kept"]);
    let lines = warnings.containing("gave no tools for the turn");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("position=0") && lines[0].contains("the server went away"),
        "{lines:?}"
    );
}

/// A source whose handler cannot be had fails the channel's construction
/// with its words, as Python's constructor raises what the source raised;
/// `extract_tools` refuses a source, as Python's raises `TypeError`.
#[tokio::test]
async fn a_source_without_a_handler_fails_the_channel_and_is_never_extracted() {
    struct Unconnected;
    impl ToolSource for Unconnected {
        fn current_tools(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<AiTool>, ChannelError>> + Send + '_>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn as_tool_handler(&self) -> Result<ToolHandler, ChannelError> {
            Err("not connected".into())
        }
    }
    let unconnected: Arc<dyn ToolSource> = Arc::new(Unconnected);
    let built = AiChannel::new(
        ChannelId::new("ai1").unwrap(),
        answering(&["a"], false),
        AiChannelOptions {
            tools: vec![ToolEntry::Source(Arc::clone(&unconnected))],
            ..AiChannelOptions::default()
        },
    );
    assert_eq!(
        built.err(),
        Some(AiError::ToolSourceHandler {
            reason: "not connected".to_owned()
        })
    );
    assert_eq!(
        extract_tools(vec![ToolEntry::Source(unconnected)]).err(),
        Some(AiError::ToolSourceExtracted)
    );
}
