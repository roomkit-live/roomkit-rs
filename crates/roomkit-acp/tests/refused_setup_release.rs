//! A room session whose setup the agent refused, the first time or in a
//! rebuild, is closed before the room opens another, a cancel landing while
//! that close waits included (RFC §6.4, ACP agent channel, item 7). Closing
//! the room's session meanwhile does not wait for that close.
//! Python: `tests/test_channels/test_acp_session_setup.py::TestARefusedValueFailsClosed::test_a_cancel_during_the_refused_sessions_close_never_opens_the_next_first`
#![expect(clippy::unwrap_used, reason = "test fixtures and assertions")]
use agent_client_protocol_schema::v1::{
    AuthenticateRequest, AuthenticateResponse, CancelNotification, CloseSessionRequest,
    CloseSessionResponse, InitializeRequest, InitializeResponse, NewSessionRequest,
    NewSessionResponse, PromptRequest, PromptResponse, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, StopReason,
};
use roomkit::model::{ChannelId, ChannelType, InboundMessage, RoomId, TextContent};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, CreateRoomOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
};
use roomkit_acp::{
    AcpChannel, AcpChannelOptions, AcpClient, AcpConnection, AcpError, AcpSessionInvalidatedError,
    AcpSessionInvalidatedErrorOptions, AcpTransport,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

const PATIENCE: Duration = Duration::from_secs(10);

/// An agent that refuses the setup of the session `refused`, then holds its
/// close until told to answer, logging what it takes and answers in order.
/// With `rebuild`, the host finds `session-1` unusable at its first prompt.
struct Agent {
    refused: &'static str,
    rebuild: bool,
    log: Mutex<Vec<String>>,
    closing: Notify,
    answer: Notify,
}

impl Agent {
    fn note(&self, entry: String) {
        self.log.lock().unwrap().push(entry);
    }
    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

struct Transport(Arc<Agent>);
struct Connection(Arc<Agent>);

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the transport fixture answers immediately"
)]
impl AcpTransport for Transport {
    type Connection = Connection;
    fn name(&self) -> &'static str {
        "refused-setup"
    }
    async fn open(&self, _: Arc<dyn AcpClient>) -> Result<Connection, AcpError> {
        Ok(Connection(Arc::clone(&self.0)))
    }
    async fn close(&self) {}
}

impl AcpConnection for Connection {
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn initialize(&self, _: InitializeRequest) -> Result<InitializeResponse, AcpError> {
        Ok(serde_json::from_value(
            json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}),
        )
        .unwrap())
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn authenticate(&self, _: AuthenticateRequest) -> Result<AuthenticateResponse, AcpError> {
        Ok(AuthenticateResponse::new())
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn new_session(&self, _: NewSessionRequest) -> Result<NewSessionResponse, AcpError> {
        let opened = self
            .0
            .log()
            .iter()
            .filter(|e| e.starts_with("new "))
            .count();
        let session = format!("session-{}", opened + 1);
        self.0.note(format!("new {session}"));
        Ok(NewSessionResponse::new(session))
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn set_config_option(
        &self,
        request: SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, AcpError> {
        if request.session_id.0.as_ref() == self.0.refused {
            return Err(AcpError::Rpc {
                code: -32602,
                message: "Invalid params".to_owned(),
                data: None,
            });
        }
        Ok(SetSessionConfigOptionResponse::new(vec![]))
    }
    async fn close_session(
        &self,
        request: CloseSessionRequest,
    ) -> Result<CloseSessionResponse, AcpError> {
        let session = request.session_id.0.to_string();
        self.0.note(format!("close {session}"));
        if session == self.0.refused {
            self.0.closing.notify_one();
            self.0.answer.notified().await;
        }
        self.0.note(format!("closed {session}"));
        Ok(CloseSessionResponse::new())
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn cancel(&self, _: CancelNotification) -> Result<(), AcpError> {
        Ok(())
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the connection trait returns a future"
    )]
    async fn prompt(&self, request: PromptRequest) -> Result<PromptResponse, AcpError> {
        if self.0.rebuild && request.session_id.0.as_ref() == "session-1" {
            // The host refuses this prompt before it reaches the agent.
            return Err(AcpSessionInvalidatedError::new(
                "unusable",
                AcpSessionInvalidatedErrorOptions {
                    recovery_authorized: true,
                },
            )
            .into());
        }
        self.0.note(format!("prompt {}", request.session_id.0));
        Ok(PromptResponse::new(StopReason::EndTurn))
    }
}

async fn said(kit: &Arc<RoomKit>, text: &str) -> tokio::task::JoinHandle<()> {
    let kit = Arc::clone(kit);
    let message = InboundMessage::new(
        ChannelId::new("ws").unwrap(),
        "alice",
        TextContent::new(text),
    );
    let task = tokio::spawn(async move {
        let options = ProcessInboundOptions {
            room_id: Some(RoomId::new("r1").unwrap()),
            ..Default::default()
        };
        kit.process_inbound(message, options).await.unwrap();
    });
    tokio::task::yield_now().await;
    task
}

#[tokio::test(start_paused = true)]
async fn a_cancel_during_the_refused_sessions_close_never_opens_the_next_first() {
    let opened = ["new session-1", "close session-1"];
    let log = ["closed session-1", "new session-2", "prompt session-2"];
    refused_then_cancelled("session-1", false, &opened, &log).await;
}

#[tokio::test(start_paused = true)]
async fn a_cancel_during_the_refused_rebuilds_close_never_opens_the_next_first() {
    let opened = [
        "new session-1",
        "close session-1",
        "closed session-1",
        "new session-2",
        "close session-2",
    ];
    let log = ["closed session-2", "new session-3", "prompt session-3"];
    refused_then_cancelled("session-2", true, &opened, &log).await;
}

/// A first turn whose session `refused` is refused and cancelled while its
/// close is held; the log once that close is reached, then what follows it.
async fn refused_then_cancelled(
    refused: &'static str,
    rebuild: bool,
    opened: &[&str],
    then: &[&str],
) {
    let agent = Arc::new(Agent {
        refused,
        rebuild,
        log: Mutex::default(),
        closing: Notify::new(),
        answer: Notify::new(),
    });
    let channel = AcpChannel::new(
        ChannelId::new("claude").unwrap(),
        "/srv",
        AcpChannelOptions {
            transport: Some(Transport(Arc::clone(&agent))),
            session_config: Some([("mode".to_owned(), json!("plan"))].into_iter().collect()),
            ..Default::default()
        },
    )
    .unwrap();
    let kit = Arc::new(RoomKit::new(RoomKitOptions::default()));
    kit.register_channel(RecordingTransport::new(
        ChannelId::new("ws").unwrap(),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    ))
    .unwrap();
    kit.register_channel(channel.clone()).unwrap();
    let room = RoomId::new("r1").unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    for name in ["ws", "claude"] {
        kit.attach_channel(
            &room,
            &ChannelId::new(name).unwrap(),
            AttachChannelOptions::default(),
        )
        .await
        .unwrap();
    }

    let first = said(&kit, "hello").await;
    tokio::time::timeout(PATIENCE, agent.closing.notified())
        .await
        .unwrap();
    channel.cancel(&room).await.unwrap();
    tokio::time::timeout(PATIENCE, first)
        .await
        .unwrap()
        .unwrap();
    // The room has no session, and closing it does not wait for the held
    // close, which no opening holds (Python's `_releases`).
    let closing = channel.close_session(&room);
    assert!(!tokio::time::timeout(PATIENCE, closing).await.unwrap());

    let second = said(&kit, "again").await;
    // The paused clock moves only once no task can: the next turn waits.
    tokio::time::sleep(PATIENCE).await;
    assert_eq!(agent.log(), opened);
    agent.answer.notify_one();
    tokio::time::timeout(PATIENCE, second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(agent.log(), [opened, then].concat());
    kit.close().await.unwrap();
}
