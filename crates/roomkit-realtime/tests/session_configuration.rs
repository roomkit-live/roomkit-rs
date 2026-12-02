//! Provider declarations and failed client publication across the channel's public API.
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]
use bytes::Bytes;
use roomkit::model::{ChannelId, Metadata, ParticipantId, RoomId};
use roomkit::voice::{VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession};
use roomkit_realtime::{
    ConnectOptions, InjectTextOptions, MockRealtimeProvider, MockRealtimeTransport,
    RealtimeErrorCallback, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    RealtimeVoiceProvider, ReconfigureOptions, StartSessionOptions, VoiceInjectionResult,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

fn room() -> RoomId {
    RoomId::new("room").unwrap()
}

async fn start(
    channel: &RealtimeVoiceChannel,
    metadata: Metadata,
) -> Result<Arc<VoiceSession>, roomkit::ChannelError> {
    channel
        .start_session(
            room(),
            ParticipantId::new("alice")?,
            Arc::new(()),
            StartSessionOptions {
                metadata,
                ..Default::default()
            },
        )
        .await
}

struct BrokenNotification(MockRealtimeTransport);
impl VoiceBackend for BrokenNotification {
    fn name(&self) -> &'static str {
        "broken"
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        self.0.send_audio(session, audio)
    }
    fn send_message<'a>(&'a self, session: &'a VoiceSession, message: Metadata) -> VoiceFuture<'a> {
        if message.get("type").and_then(Value::as_str) == Some("session_started") {
            return Box::pin(async { Err("cannot notify client".into()) });
        }
        self.0.send_message(session, message)
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.0.disconnect(session)
    }
}

// Python: tests/test_realtime_voice.py::test_start_notification_failure_rolls_back_live_session.
#[tokio::test]
async fn start_notification_failure_rolls_back_live_session() {
    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(BrokenNotification(MockRealtimeTransport::default()));
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<BrokenNotification>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    assert!(
        start(&channel, Metadata::new())
            .await
            .unwrap_err()
            .to_string()
            .contains("cannot notify client")
    );
    assert_eq!(channel.get_room_sessions(&room()), []);
    for calls in [provider.calls(), transport.0.calls()] {
        assert_eq!(calls.iter().filter(|c| c.method == "disconnect").count(), 1);
    }
    channel.close().await;
}

#[derive(Default)]
struct Toolless {
    mock: MockRealtimeProvider,
    declarations: Mutex<Vec<Option<Vec<Value>>>>,
}

impl RealtimeVoiceProvider for Toolless {
    fn name(&self) -> &'static str {
        "toolless"
    }
    fn supports_tools(&self) -> bool {
        false
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        self.declarations
            .lock()
            .unwrap()
            .push(options.tools.clone());
        self.mock.connect(session, options)
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        self.mock.send_audio(session, audio)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        self.mock.inject_text(session, text, options)
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        self.mock.submit_tool_result(session, call_id, result)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(session)
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.disconnect(session)
    }
    fn on_tool_call(&self, callback: roomkit_realtime::RealtimeToolCallCallback) {
        self.mock.on_tool_call(callback);
    }
    fn on_error(&self, callback: RealtimeErrorCallback) {
        self.mock.on_error(callback);
    }
}

#[tokio::test]
async fn a_provider_that_cannot_call_tools_is_declared_none() {
    let provider = Arc::new(Toolless::default());
    let make = |tools| {
        RealtimeVoiceChannel::new(
            ChannelId::new("voice").unwrap(),
            Arc::<Toolless>::clone(&provider),
            Arc::new(MockRealtimeTransport::new()),
            RealtimeVoiceChannelOptions {
                tools: Some(tools),
                ..Default::default()
            },
        )
    };
    let lookup = json!({"name":"lookup"});
    assert!(
        make(vec![lookup.clone(), lookup.clone()])
            .unwrap_err()
            .to_string()
            .contains("given twice")
    );
    let invalid = json!({"name":"look up"});
    assert!(
        make(vec![invalid.clone()])
            .unwrap_err()
            .to_string()
            .contains("accepted by no provider")
    );
    let channel = make(vec![lookup.clone(), json!({"type":"native"})]).unwrap();
    let bad = Metadata::from_iter([("tools".into(), json!([invalid]))]);
    assert!(
        start(&channel, bad)
            .await
            .unwrap_err()
            .to_string()
            .contains("accepted by no provider")
    );
    let session = start(&channel, Metadata::new()).await.unwrap();
    channel
        .reconfigure_session(
            &session,
            &ReconfigureOptions {
                tools: Some(vec![lookup]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(*provider.declarations.lock().unwrap(), [None, None]);
    assert_eq!(
        session.metadata.lock().unwrap().get("tools"),
        Some(&json!([{"name":"lookup"}]))
    );
    channel.set_tool_handler(Some(roomkit_ai::ToolHandler::new(|_, _| async {
        Ok("from handler".into())
    })));
    provider
        .mock
        .simulate_tool_call(&session, "unexpected", "invented", None)
        .await
        .unwrap();
    channel.drain_media(&session).await;
    let rows = provider.mock.tool_results();
    let (_, _, answer) = rows.first().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(answer).unwrap(),
        json!({"error":"Tool 'invented' is not declared."})
    );
    channel.end_session(&session).await;
    let bad = ReconfigureOptions {
        tools: Some(vec![invalid]),
        ..Default::default()
    };
    assert!(
        channel
            .reconfigure_session(&session, &bad)
            .await
            .unwrap_err()
            .to_string()
            .contains("accepted by no provider")
    );
    channel.close().await;
}

#[test]
fn human_input_owns_its_name_at_construction_and_reconfiguration() {
    let human = roomkit_ai::HumanInputToolHandler::new(
        ["ask"],
        roomkit_ai::HumanInputToolHandlerOptions {
            tool_definitions: vec![roomkit_ai::AiTool::new("ask", "Ask the caller").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    let tools = Some(vec![json!({"name":"ask"})]);
    let channel = |tools| {
        RealtimeVoiceChannel::new(
            ChannelId::new("voice").unwrap(),
            Arc::new(MockRealtimeProvider::default()),
            Arc::new(MockRealtimeTransport::default()),
            RealtimeVoiceChannelOptions {
                human_input_handler: Some(human.clone()),
                tools,
                ..Default::default()
            },
        )
    };
    let initial = channel(tools.clone()).unwrap_err();
    let later = channel(None)
        .unwrap()
        .configure(roomkit_realtime::ConfigureOptions {
            tools,
            ..Default::default()
        })
        .unwrap_err();
    for error in [initial, later] {
        assert!(
            error
                .to_string()
                .contains("Tool 'ask' is a tool channel 'voice' serves itself")
        );
    }
}

#[tokio::test]
async fn a_human_answer_that_names_an_unknown_tool_is_returned_verbatim() {
    let human = roomkit_ai::HumanInputToolHandler::new(
        ["ask"],
        roomkit_ai::HumanInputToolHandlerOptions::default(),
    )
    .unwrap();
    let requests = human.handler().clone();
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::default()),
        RealtimeVoiceChannelOptions {
            human_input_handler: Some(human),
            tools: Some(vec![json!({"name":"ask"})]),
            ..Default::default()
        },
    )
    .unwrap();
    let session = start(&channel, Metadata::new()).await.unwrap();
    provider
        .simulate_tool_call(&session, "q", "ask", None)
        .await
        .unwrap();
    let answer = r#"{"error":"Unknown tool: scanner"}"#;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            for id in requests.pending().keys() {
                requests.resolve(id, answer);
            }
            if let Some((_, _, result)) = provider.tool_results().first() {
                assert_eq!(result, answer);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    channel.close().await;
}
