//! The registered channel receives real transcription callbacks and closes its recovered tool spans.
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]
use roomkit::{
    AttachChannelOptions, CreateRoomOptions, RoomKit, RoomKitOptions,
    model::{ChannelId, ParticipantId, RoomId},
    telemetry::{Attr, MockTelemetryProvider, SpanKind},
};
use roomkit_ai::{ToolError, ToolHandler};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    SimulateTranscriptionOptions, TranscriptionRole,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};

struct Fixture {
    _kit: RoomKit,
    channel: RealtimeVoiceChannel,
    provider: Arc<MockRealtimeProvider>,
    transport: Arc<MockRealtimeTransport>,
    trace: Arc<MockTelemetryProvider>,
    session: Arc<roomkit::voice::VoiceSession>,
}

impl Fixture {
    async fn new(recover: bool) -> Self {
        let trace = Arc::new(MockTelemetryProvider::default());
        let kit = RoomKit::new(RoomKitOptions {
            telemetry: Some(Arc::clone(&trace).into()),
            ..Default::default()
        });
        let provider = Arc::new(MockRealtimeProvider::default());
        let transport = Arc::new(MockRealtimeTransport::new());
        let channel_id = ChannelId::new("voice").unwrap();
        let options = RealtimeVoiceChannelOptions {
            tool_recovery: recover,
            tools: Some(
                ["lookup", "refuse", "fail"]
                    .map(|name| json!({"name":name,"parameters":{"type":"object","properties":{}}}))
                    .to_vec(),
            ),
            tool_handler: Some(ToolHandler::new(|name, _| async move {
                match name.as_str() {
                    "lookup" => Ok("abcde".into()),
                    "refuse" => Err(ToolError::refused("no")),
                    _ => Err(ToolError::Raised {
                        kind: "Error".into(),
                        message: "private message".into(),
                    }),
                }
            })),
            tool_result_max_length: 4,
            ..Default::default()
        };
        let channel = RealtimeVoiceChannel::new(
            channel_id.clone(),
            Arc::<MockRealtimeProvider>::clone(&provider),
            Arc::<MockRealtimeTransport>::clone(&transport),
            options,
        )
        .unwrap();
        kit.register_channel(channel.clone()).unwrap();
        let room_id = RoomId::new("room").unwrap();
        kit.create_room(CreateRoomOptions {
            room_id: Some(room_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        kit.attach_channel(&room_id, &channel_id, AttachChannelOptions::default())
            .await
            .unwrap();
        let session = channel
            .start_session(
                room_id,
                ParticipantId::new("alice").unwrap(),
                Arc::new(()),
                roomkit_realtime::StartSessionOptions::default(),
            )
            .await
            .unwrap();
        Self {
            _kit: kit,
            channel,
            provider,
            transport,
            trace,
            session,
        }
    }

    async fn say(&self, text: &str, role: TranscriptionRole, is_final: bool) {
        self.provider
            .simulate_transcription(
                &self.session,
                text,
                SimulateTranscriptionOptions { role, is_final },
            )
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            self.channel.drain_media(&self.session),
        )
        .await
        .unwrap();
    }

    fn transcripts(&self) -> Vec<String> {
        self.transport
            .sent_messages()
            .into_iter()
            .filter(|(_, m)| m.get("type").is_some_and(|t| t == "transcription"))
            .map(|(_, m)| m.get("text").unwrap().as_str().unwrap().to_owned())
            .collect()
    }
}

#[tokio::test]
async fn only_an_enabled_final_assistant_transcript_can_start_an_application_tool() {
    use TranscriptionRole::{Assistant, User};
    let said = "Checking. call:lookup{}";
    for enabled in [false, true] {
        let f = Fixture::new(enabled).await;
        f.say(said, User, true).await;
        f.say(said, Assistant, false).await;
        f.say("call:unknown{}", Assistant, true).await;
        f.say(said, Assistant, true).await;
        assert_eq!(
            f.transcripts(),
            [
                said,
                said,
                "call:unknown{}",
                if enabled { "Checking." } else { said }
            ]
        );
        let texts = f.provider.injected_texts();
        assert_eq!(texts.len(), usize::from(enabled));
        if enabled {
            assert_eq!(texts[0].2, "user");
            assert_eq!(
                texts[0].1,
                "[Tool lookup completed]\n<tool_result>\nabcd\n</tool_result>"
            );
        }
        assert_eq!(f.provider.tool_results(), []);
        f.channel.end_session(&f.session).await;
    }
}

#[tokio::test]
async fn a_recovered_tool_records_its_final_outcome_under_the_voice_session() {
    let f = Fixture::new(true).await;
    for name in ["lookup", "refuse", "fail"] {
        f.say(
            &format!("call:{name}{{}}"),
            TranscriptionRole::Assistant,
            true,
        )
        .await;
    }
    f.channel.end_session(&f.session).await;
    let sessions = f.trace.get_spans(SpanKind::RealtimeSession);
    let spans = f.trace.get_spans(SpanKind::RealtimeToolRecovery);
    assert_eq!((sessions.len(), spans.len()), (1, 3));
    for (span, name) in spans.iter().zip(["lookup", "refuse", "fail"]) {
        assert_eq!(span.parent_id.as_ref(), Some(&sessions[0].id));
        assert_eq!(span.name, format!("recovered_tool:{name}"));
        assert_eq!(span.attributes[Attr::REALTIME_TOOL_NAME], name);
        let suffix = span.attributes["tool_call_id"]
            .as_str()
            .unwrap()
            .strip_prefix("recovered-")
            .unwrap();
        assert_eq!(suffix.len(), 12);
        assert!(suffix.bytes().all(|c| c.is_ascii_hexdigit()));
    }
    assert_eq!(spans[0].status, "ok");
    assert_eq!(spans[1].status, "ok");
    assert_eq!(spans[1].attributes[Attr::REALTIME_TOOL_DENIED], true);
    assert_eq!(spans[2].status, "error");
    assert_eq!(spans[2].error_message.as_deref(), Some("tool fail failed"));
}

#[tokio::test]
async fn ending_the_session_cancels_a_recovered_handler_and_closes_its_span_once() {
    let f = Fixture::new(true).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&entered);
    f.channel
        .set_tool_handler(Some(ToolHandler::new(move |_, _| {
            signal.notify_one();
            std::future::pending()
        })));
    f.provider
        .simulate_transcription(
            &f.session,
            "call:lookup{}",
            SimulateTranscriptionOptions {
                role: TranscriptionRole::Assistant,
                is_final: true,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), f.channel.end_session(&f.session))
        .await
        .unwrap();
    assert_eq!(f.provider.injected_texts(), []);
    let spans = f.trace.get_spans(SpanKind::RealtimeToolRecovery);
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].status, "cancelled");
}
