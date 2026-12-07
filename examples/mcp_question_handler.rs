//! Answer what an MCP server asks before it runs a tool (RFC §21.2).
//!
//! A server of MCP 2026-07-28 may need something the model cannot give: a
//! choice, a confirmation, a page to sign in on. It asks, and the provider's
//! `question_handler` answers with an `McpAnswer`; the call then goes on, and
//! the model reads the tool's result only. Here `cancel_order` asks why, with
//! a form: the customer answers for the first order and declines for the
//! second. An application shows the question on its own interface: which
//! server asks, its message, and the form or the whole URL.
//!
//! Run `cargo run --example mcp_question_handler`. The server is this program
//! started with `--orders-server`; the model and the customer are scripted, so
//! no key and no network are needed.

#![expect(clippy::print_stdout, reason = "an example prints what it ran")]

#[path = "mcp_question_handler/orders_server.rs"]
mod orders_server;

use std::collections::BTreeMap;
use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{ChannelId, InboundMessage, RoomId, TextContent};
use roomkit::{
    AttachChannelOptions, CreateRoomOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{AiChannel, AiChannelOptions, ToolEntry, current_tool_call};
use roomkit_mcp::{
    FromCommandOptions, McpAnswer, McpQuestion, McpQuestionHandler, McpToolProvider,
};
use serde_json::json;
use shared::{Checks, Log, SmsNumber};

/// Started as the server, the program serves; else it runs the example.
const SERVER: &str = "--orders-server";

fn main() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    if std::env::args().any(|argument| argument == SERVER) {
        orders_server::serve()?;
        return Ok(ExitCode::SUCCESS);
    }
    tokio::runtime::Runtime::new()?.block_on(run())
}

/// Shows the customer what the server asks, and answers as they do: for the
/// first order they cancel, not for another.
fn ask_customer(asked: &Log<McpQuestion>, question: McpQuestion) -> McpAnswer {
    let room = current_tool_call().and_then(|call| call.room_id);
    let room = room.as_ref().map_or("no room", RoomId::as_str);
    println!("[{room}] {} asks: {}", question.server, question.message);
    asked.push(question);
    if asked.entries().len() > 1 {
        return McpAnswer::decline();
    }
    let form = json!({"reason": "wrong item", "note": "I ordered the blue one"});
    McpAnswer::accept(form.as_object().cloned())
}

/// A model that cancels the order it is told about, then says it is done.
fn scripted_model() -> ScriptedProvider {
    ScriptedProvider::new(["A-1042", "A-1043"].into_iter().flat_map(|order| {
        let arguments = json!({ "order": order }).to_string();
        [
            ScriptedRound::calling("", [(order, "cancel_order", arguments.as_str())]),
            ScriptedRound::answering("That is done."),
        ]
    }))
}

async fn run() -> Result<ExitCode, Box<dyn Error + Send + Sync>> {
    let asked = Log::new();
    let questions = asked.clone();
    let orders = McpToolProvider::from_command(
        std::env::current_exe()?,
        FromCommandOptions {
            args: vec![SERVER.into()],
            label: Some("orders".into()),
            question_handler: Some(McpQuestionHandler::new(move |question| {
                let questions = questions.clone();
                async move { Ok(ask_customer(&questions, question)) }
            })),
            ..FromCommandOptions::default()
        },
    )?;
    orders.connect().await?;

    let model = scripted_model();
    let ten_minutes = Duration::from_secs(600);
    let agent = AiChannel::new(
        "support".parse()?,
        model.clone(),
        AiChannelOptions {
            tools: vec![ToolEntry::Source(Arc::new(orders.clone()))],
            // A person answers in their own time: more than 30 s for the
            // tool, and more than 5 minutes for the turn's tools.
            tool_timeouts: BTreeMap::from([("cancel_order".into(), Some(ten_minutes))]),
            tool_loop_timeout: Some(ten_minutes + Duration::from_secs(300)),
            ..AiChannelOptions::default()
        },
    )?;
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(agent)?;
    customer_writes(&kit, &["Cancel order A-1042", "And A-1043"]).await?;
    kit.close().await?;
    orders.close().await;

    let mut checks = Checks::default();
    let messages: Vec<String> = asked.entries().into_iter().map(|q| q.message).collect();
    checks.expect(
        "the customer is asked about each order",
        messages
            == [
                "Why do you cancel order A-1042?",
                "Why do you cancel order A-1043?",
            ],
    );
    let read = format!("{:?}", model.requests());
    checks.expect(
        "the model reads what came of the answer",
        read.contains("Order A-1042 is cancelled (wrong item)."),
    );
    checks.expect(
        "a declined question reaches the server",
        read.contains("Order A-1043 is kept: no reason was given."),
    );
    checks.expect(
        "the customer's note goes to the server alone",
        !read.contains("the blue one"),
    );
    Ok(checks.finish())
}

/// A room where the customer sends each of `texts` to the agent by SMS.
async fn customer_writes(
    kit: &RoomKit,
    texts: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (room, customer): (RoomId, ChannelId) = ("orders".parse()?, "sms".parse()?);
    kit.register_channel(SmsNumber::new(customer.clone()))?;
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await?;
    for channel in [&customer, &"support".parse()?] {
        kit.attach_channel(&room, channel, AttachChannelOptions::default())
            .await?;
    }
    for text in texts {
        let message = InboundMessage::new(customer.clone(), "+15550001", TextContent::new(*text));
        let options = ProcessInboundOptions {
            room_id: Some(room.clone()),
            ..Default::default()
        };
        kit.process_inbound(message, options).await?;
    }
    Ok(())
}
