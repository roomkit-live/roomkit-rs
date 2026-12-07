//! A tool call an MCP server runs as a task (RFC §21.2).
//!
//! A server of MCP 2026-07-28 may answer a tool call with a task: the work
//! goes on at the server, and the client asks where it stands until it has the
//! result. The provider does it by itself: the agent's call lasts as long as
//! the task, and the model reads the tool's result only. What the host sets is
//! how long the call may last: the channel's `tool_timeouts` (30 s for each
//! tool by default), and `tool_loop_timeout` for the turn's tools. Past it, the
//! server is told to cancel the task. Here the report of two months is
//! written; the one of a year is past the bound, and the server drops it.
//!
//! Run `cargo run --example mcp_tasks`. The server is this program started
//! with `--reports-server`, and the model is scripted, so no key and no network
//! are needed.

#![expect(clippy::print_stdout, reason = "an example prints what it ran")]

#[path = "mcp_tasks/reports_server.rs"]
mod reports_server;

use std::collections::BTreeMap;
use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{ChannelId, InboundMessage, Metadata, RoomId, TextContent};
use roomkit::{
    AttachChannelOptions, CreateRoomOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{AiChannel, AiChannelOptions, ToolEntry};
use roomkit_mcp::{CallToolOptions, FromCommandOptions, McpToolProvider};
use shared::{Checks, SmsNumber};

/// Started as the server, the program serves; else it runs the example.
const SERVER: &str = "--reports-server";

fn main() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    if std::env::args().any(|argument| argument == SERVER) {
        reports_server::serve()?;
        return Ok(ExitCode::SUCCESS);
    }
    tokio::runtime::Runtime::new()?.block_on(run())
}

/// A model that asks for the report it is told about, then says what came of
/// it.
fn scripted_model() -> ScriptedProvider {
    let reports = [
        (r#"{"months": 2}"#, "Your report is ready."),
        (r#"{"months": 12}"#, "That report takes too long."),
    ];
    ScriptedProvider::new(reports.into_iter().flat_map(|(months, says)| {
        [
            ScriptedRound::calling("", [("call", "write_report", months)]),
            ScriptedRound::answering(says),
        ]
    }))
}

async fn run() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    let reports = McpToolProvider::from_command(
        std::env::current_exe()?,
        FromCommandOptions {
            args: vec![SERVER.into()],
            ..FromCommandOptions::default()
        },
    )?;
    reports.connect().await?;

    let model = scripted_model();
    // Seconds, to keep the example short: give a real report its minutes.
    let bound = Duration::from_secs(4);
    let agent = AiChannel::new(
        "analyst".parse()?,
        model.clone(),
        AiChannelOptions {
            tools: vec![ToolEntry::Source(Arc::new(reports.clone()))],
            tool_timeouts: BTreeMap::from([("write_report".into(), Some(bound))]),
            ..AiChannelOptions::default()
        },
    )?;
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(agent)?;
    customer_writes(&kit, &["The last two months, please", "And the year"]).await?;
    kit.close().await?;
    let at_the_server = reports
        .call_tool("list_reports", Metadata::new(), CallToolOptions::default())
        .await?;
    println!("at the server: {at_the_server}");
    reports.close().await;

    let mut checks = Checks::default();
    let read = format!("{:?}", model.requests());
    checks.expect(
        "the model reads the result the task ended with",
        read.contains("The report of the last 2 months is ready: 28 pages."),
    );
    checks.expect(
        "a call past its bound has its task cancelled",
        at_the_server == "2 months: completed, 12 months: cancelled",
    );
    Ok(checks.finish())
}

/// A room where the customer sends each of `texts` to the agent by SMS.
async fn customer_writes(
    kit: &RoomKit,
    texts: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (room, customer): (RoomId, ChannelId) = ("reports".parse()?, "sms".parse()?);
    kit.register_channel(SmsNumber::new(customer.clone()))?;
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await?;
    for channel in [&customer, &"analyst".parse()?] {
        kit.attach_channel(&room, channel, AttachChannelOptions::default())
            .await?;
    }
    for text in texts {
        println!("customer: {text}");
        let message = InboundMessage::new(customer.clone(), "+15550001", TextContent::new(*text));
        let options = ProcessInboundOptions {
            room_id: Some(room.clone()),
            ..Default::default()
        };
        kit.process_inbound(message, options).await?;
    }
    Ok(())
}
