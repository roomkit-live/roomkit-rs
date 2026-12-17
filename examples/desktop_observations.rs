//! Open Alice's contact and verify the new heading in one RoomKit turn (RFC §6.4).
//! Run `cargo run --example desktop_observations`. The model and desktop are
//! simulated locally. No credentials or desktop permissions are needed.

use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use roomkit::Channel;
use roomkit::model::{
    ChannelBinding, ChannelType, EventContent, EventSource, Room, RoomContext, RoomEvent,
    TextContent,
};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiMessage, AiTool, AiToolResultPart, ToolConcurrency, ToolError,
    ToolHandler, ToolResult,
};

fn main() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    tokio::runtime::Runtime::new()?.block_on(run())
}

async fn run() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    let model = ScriptedProvider::new([
        ScriptedRound::calling(
            "",
            [
                ("heading", "read_window", "{}"),
                ("number", "lookup", "{}"),
                ("open", "click", "{}"),
            ],
        ),
        // The scripted model explicitly asks for verification after the click.
        ScriptedRound::calling("", [("verify", "read_window", "{}")]),
        ScriptedRound::answering("Alice's contact is open."),
    ]);
    let mut click = AiTool::new("click", "Open Alice's contact.")?;
    click.changes_state = true;
    let agent = AiChannel::new(
        "assistant".parse()?,
        model.clone(),
        AiChannelOptions {
            tools: vec![
                AiTool::new("read_window", "Read the visible heading.")?.into(),
                AiTool::new("lookup", "Find Alice in the directory.")?.into(),
                click.into(),
            ],
            tool_handler: Some(desktop()),
            early_tools: ["read_window".into(), "lookup".into()].into(),
            tool_concurrency: [("click".into(), ToolConcurrency::Sequential)].into(),
            tool_invalidation: [("click".into(), ["read_window".into()].into())].into(),
            ..AiChannelOptions::default()
        },
    )?;
    let room = Room::new("demo".parse()?);
    let event = RoomEvent::new(
        room.id.clone(),
        EventSource::new("user".parse()?, ChannelType::SMS),
        TextContent::new("Open Alice's contact and verify its heading."),
    );
    let binding = ChannelBinding::new("assistant".parse()?, room.id.clone(), ChannelType::AI);
    let output = agent
        .on_event(event, binding, RoomContext::new(room))
        .await?;

    let mut checks = shared::Checks::default();
    checks.expect(
        "the tool event keeps the original heading 'Contacts'",
        output.response_events.iter().any(|event| {
            matches!(&event.content, EventContent::ToolCall(call) if call.result == "Contacts")
        }),
    );
    let requests = model.requests();
    let results = |index: usize| {
        requests
            .get(index)
            .into_iter()
            .flat_map(|request| &request.messages)
            .flat_map(AiMessage::tool_results)
            .map(AiToolResultPart::as_text)
            .collect::<Vec<_>>()
    };
    checks.expect(
        "the model sees an obsolete heading, Alice #42 and the click acknowledgement",
        matches!(results(1).as_slice(), [old, number, ack]
            if old.starts_with("[stale_tool_result]") && number == "Alice #42" && ack == "ack"),
    );
    checks.expect(
        "one new read confirms 'Alice' without repeating the click",
        matches!(results(2).as_slice(), [_, _, _, heading] if heading == "Alice"),
    );
    Ok(checks.finish())
}

fn desktop() -> ToolHandler {
    let opened = Arc::new(AtomicBool::new(false));
    ToolHandler::new(move |name, _| {
        let opened = Arc::clone(&opened);
        async move {
            let answer = match name.as_str() {
                "read_window" if opened.load(Ordering::SeqCst) => "Alice",
                "read_window" => "Contacts",
                "lookup" => "Alice #42",
                "click" => {
                    opened.store(true, Ordering::SeqCst);
                    "ack"
                }
                _ => return Err(ToolError::failed("Unknown desktop tool")),
            };
            Ok(ToolResult::Text(answer.into()))
        }
    })
}
