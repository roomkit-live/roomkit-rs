//! Python: `tests/test_cli_channel.py`, classic input and output.

mod lines;
mod renderer;

use std::sync::Mutex;

use super::*;
use crate::StreamItem;
use crate::model::{
    EventContent, EventSource, EventType, Participant, ParticipantId, Room, RoomId, TextContent,
    ToolCallContent, ToolCallStatus,
};

fn terminal() -> (CliChannel, Arc<Mutex<String>>) {
    let mut cli = CliChannel::new(CliChannelOptions {
        use_color: Some(false),
        ..CliChannelOptions::default()
    })
    .unwrap();
    let output = Arc::new(Mutex::new(String::new()));
    let capture = Arc::clone(&output);
    cli.output = Arc::new(move |text| {
        capture.lock().unwrap().push_str(text);
        Ok(())
    });
    (cli, output)
}

fn event(id: &str, text: &str) -> RoomEvent {
    RoomEvent::new(
        RoomId::new("room").unwrap(),
        EventSource::new(ChannelId::new(id).unwrap(), ChannelType::AI),
        TextContent::new(text),
    )
}

fn binding(cli: &CliChannel) -> ChannelBinding {
    ChannelBinding::new(
        cli.channel_id(),
        RoomId::new("room").unwrap(),
        ChannelType::CLI,
    )
}

fn context() -> RoomContext {
    RoomContext::new(Room::new(RoomId::new("room").unwrap()))
}

// Python: test_console_requires_optional_renderer, test_markdown_requires_optional_renderer
#[test]
fn an_unavailable_renderer_fails_at_configuration() {
    for console in [false, true] {
        assert!(
            CliChannel::new(CliChannelOptions {
                console,
                markdown: !console,
                ..CliChannelOptions::default()
            })
            .is_err()
        );
    }
}

// Python: test_creates_room_event, test_skips_own_messages, test_skips_empty_text
#[tokio::test]
async fn terminal_names_its_sender_without_echoing() {
    let (cli, output) = terminal();
    let mut input = InboundMessage::new(cli.channel_id(), "user", TextContent::new("hello"));
    input.provider_message_id = Some("wire".into());
    input.raw_payload.insert("a".into(), true.into());
    let received = cli.handle_inbound(input.clone(), context()).await.unwrap();
    assert_eq!(
        received.source.participant_id,
        Some(ParticipantId::new("user").unwrap())
    );
    assert_eq!(
        received.source.provider_message_id,
        input.provider_message_id
    );
    assert_eq!(received.source.raw_payload, input.raw_payload);
    cli.deliver(received.clone(), binding(&cli), context())
        .await
        .unwrap();
    cli.deliver_stream(
        vec!["echo".to_owned()].into(),
        received,
        binding(&cli),
        context(),
    )
    .await
    .unwrap();
    cli.deliver(event("ai", ""), binding(&cli), context())
        .await
        .unwrap();
    assert!(output.lock().unwrap().is_empty());
}

// Python: test_classic_output_filters_terminal_controls_only_on_display
#[tokio::test]
async fn classic_output_filters_terminal_controls_only_on_display() {
    let (mut cli, output) = terminal();
    cli.options.agent_label = Some(Arc::new(|_| "Writ\x1ber".into()));
    let body = "Bon\rjour\n\tQuébec\x07\u{9b}";
    let answer = event("ai", body);
    cli.deliver(answer.clone(), binding(&cli), context())
        .await
        .unwrap();
    assert_eq!(&*output.lock().unwrap(), "\nWriter: Bonjour\n\tQuébec\n\n");
    assert_eq!(CliChannel::extract_text(&answer), body);

    cli.color = true;
    cli.options.agent_color = "\x1b[36m".into();
    cli.deliver(answer, binding(&cli), context()).await.unwrap();
    assert!(
        output
            .lock()
            .unwrap()
            .ends_with("\n\x1b[36mWriter:\x1b[0m Bonjour\n\tQuébec\n\n")
    );
}

#[tokio::test]
async fn only_raw_empty_messages_skip_label_resolution() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (mut cli, output) = terminal();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    cli.options.agent_label = Some(Arc::new(move |_| {
        observed.fetch_add(1, Ordering::Relaxed);
        "Agent".into()
    }));
    for (body, count) in [("", 0), ("\x07", 1)] {
        cli.deliver(event("ai", body), binding(&cli), context())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), count);
    }
    assert!(output.lock().unwrap().is_empty());
}

// Python: test_classic_stream_filters_controls_in_each_delta_and_tool
#[tokio::test]
async fn classic_stream_filters_controls_in_each_delta_and_tool() {
    let (mut cli, output) = terminal();
    cli.options.show_thinking = true;
    cli.options.agent_label = Some(Arc::new(|_| "Writ\x1ber".into()));
    let mut tool = ToolCallContent::new("fi\x08nd", "id");
    tool.arguments.insert("query".into(), "a\u{9b}b".into());
    let mut row = event("ai", "");
    row.r#type = EventType::ToolCallStart;
    row.content = EventContent::ToolCall(tool);
    let stream = DeliveryStream::scripted(
        vec![
            Ok(StreamItem::Thinking("\x1b".into())),
            Ok(StreamItem::Thinking("  pl\x7fan".into())),
            Ok(StreamItem::Row(Box::new(row))),
            Ok(StreamItem::Text("\x1b".into())),
            Ok(StreamItem::Text("  Bon\r".into())),
            Ok(StreamItem::Text("jour\n\tQuébec\x07".into())),
        ],
        false,
    );
    cli.deliver_stream(stream, event("ai", ""), binding(&cli), context())
        .await
        .unwrap();
    assert_eq!(
        &*output.lock().unwrap(),
        "\n💭 plan\n\n🔧 find {\"query\": \"ab\"}\n\nWriter: Bonjour\n\tQuébec\n\n"
    );
}

// Python: test_a_delivered_answer_reads_as_its_agents_handle,
// test_a_streamed_answer_reads_as_its_agents_handle, test_custom_agent_label
#[tokio::test]
async fn labels_and_streamed_deltas_follow_the_room() {
    let (mut cli, output) = terminal();
    let mut room = context();
    room.room.metadata.insert("_discussion".into(), serde_json::json!({
        "agents": ["agent-code_review"], "handles": {"agent-code_review": "ResearchDesk"}, "max_depth": 5
    }));
    let answer = event("agent-code_review", "ready");
    assert_eq!(cli.speaker(&answer, &context()), "Code Review");
    cli.deliver(answer.clone(), binding(&cli), room.clone())
        .await
        .unwrap();
    cli.deliver_stream(
        vec!["  first".into(), " second".into()].into(),
        answer.clone(),
        binding(&cli),
        room.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        &*output.lock().unwrap(),
        "\nResearchDesk: ready\n\n\nResearchDesk: first second\n\n"
    );
    cli.options.agent_label = Some(Arc::new(|channel| format!("@{channel}")));
    assert_eq!(cli.speaker(&answer, &room), "@agent-code_review");
}

// Python: test_resolution_also_works_through_the_identity_id
#[test]
fn person_labels_use_the_participant_on_the_sending_channel() {
    let (cli, _) = terminal();
    let mut room = context();
    let mut line = event("sms", "hello");
    let mut marie = Participant::new(
        ParticipantId::new("p-1").unwrap(),
        room.room.id.clone(),
        line.source.channel_id.clone(),
    );
    marie.identity_id = Some(crate::model::IdentityId::new("identity-9").unwrap());
    marie.display_name = Some("Marie".into());
    let mut duplicate = marie.clone();
    duplicate.id = ParticipantId::new("p-2").unwrap();
    duplicate.display_name = Some("Second".into());
    room.participants.extend([duplicate, marie]);
    for id in ["p-1", "identity-9"] {
        line.source.participant_id = Some(ParticipantId::new(id).unwrap());
        assert_eq!(cli.speaker(&line, &room), "Marie · sms");
    }
    line.source.participant_id = Some(ParticipantId::new("ghost").unwrap());
    assert_eq!(cli.speaker(&line, &room), "Sms");
}

// Python: test_renders_tool_activity_inline, test_streams_chunks_to_stdout
#[test]
fn tools_and_thinking_do_not_duplicate_an_answer() {
    let (mut cli, output) = terminal();
    let mut hidden = render::Renderer::new(&cli, "Agent");
    render::push(
        &mut hidden,
        StreamItem::Thinking("hidden".into()),
        cli.options.show_thinking,
    )
    .unwrap();
    assert!(output.lock().unwrap().is_empty());
    cli.options.show_thinking = true;
    let mut stream = render::Renderer::new(&cli, "Agent");
    let mut push = |item| render::push(&mut stream, item, cli.options.show_thinking);
    let mut tool = ToolCallContent::new("search", "id");
    tool.arguments
        .insert("value".into(), serde_json::json!([0.00001]));
    tool.arguments.insert("city".into(), "Québec".into());
    let mut start = event("ai", "");
    start.r#type = EventType::ToolCallStart;
    start.content = EventContent::ToolCall(tool.clone());
    push(StreamItem::Thinking("\n  ".into())).unwrap();
    push(StreamItem::Thinking("  plan".into())).unwrap();
    push(StreamItem::Text(" ".into())).unwrap();
    push(StreamItem::Row(Box::new(start.clone()))).unwrap();
    tool.status = ToolCallStatus::Completed;
    tool.duration_ms = Some(42);
    start.r#type = EventType::ToolCallEnd;
    start.content = EventContent::ToolCall(tool);
    push(StreamItem::Row(Box::new(start))).unwrap();
    assert_eq!(
        &*output.lock().unwrap(),
        "\n💭 plan\n\n🔧 search {\"city\": \"Québec\", \"value\": [1e-05]}\n\n✓ search (42 ms)\n"
    );
    push(StreamItem::Text(" Done".into())).unwrap();
    assert!(output.lock().unwrap().ends_with("Agent: Done"));
    push(StreamItem::Row(Box::new(event("ai", "Done")))).unwrap();
    Box::new(stream).finish().unwrap();
    assert_eq!(output.lock().unwrap().matches("Done").count(), 1);
}
