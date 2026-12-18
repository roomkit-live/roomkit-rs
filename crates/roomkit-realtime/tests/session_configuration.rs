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

#[path = "session_configuration/availability.rs"]
mod availability;
#[path = "../../roomkit/tests/support/warnings.rs"]
mod warnings;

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
    integrator: bool,
    opened: Mutex<Vec<String>>,
    profiles: Mutex<Vec<(bool, u32, u32)>>,
    mock: MockRealtimeProvider,
    declarations: Mutex<Vec<Option<Vec<Value>>>>,
    images: Mutex<Vec<(String, Bytes, roomkit_realtime::InjectImageOptions)>>,
}

impl RealtimeVoiceProvider for Toolless {
    fn available_voices() -> Vec<roomkit::voice::VoiceInfo> {
        vec![roomkit::voice::VoiceInfo::new("speaker")]
    }

    fn available_models() -> Vec<roomkit_ai::ModelInfo> {
        vec![roomkit_ai::ModelInfo::new("live")]
    }

    fn start_audio_stream<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.opened.lock().unwrap().push(session.id.clone());
            Err("audio input unavailable".into())
        })
    }

    fn name(&self) -> &'static str {
        "toolless"
    }
    fn supports_tools(&self) -> bool {
        false
    }
    fn supports_integrator_delegation(&self) -> bool {
        self.integrator
    }
    fn on_transcription(&self, callback: roomkit_realtime::RealtimeTranscriptionCallback) {
        self.mock.on_transcription(callback);
    }
    fn on_delegation(&self, callback: roomkit_realtime::RealtimeDelegationCallback) {
        self.mock.on_delegation(callback);
    }
    fn submit_delegation_output<'a>(
        &'a self,
        session: &'a VoiceSession,
        id: &'a str,
        text: &'a str,
        spoken: bool,
    ) -> VoiceFuture<'a> {
        self.mock
            .submit_delegation_output(session, id, text, spoken)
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
        self.profiles.lock().unwrap().push((
            options.server_vad,
            options.input_sample_rate,
            options.output_sample_rate,
        ));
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
    fn inject_image<'a>(
        &'a self,
        session: &'a VoiceSession,
        image_data: Bytes,
        options: &'a roomkit_realtime::InjectImageOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if image_data.is_empty() {
                return Err("empty image".into());
            }
            self.images
                .lock()
                .unwrap()
                .push((session.id.clone(), image_data, options.clone()));
            Ok(())
        })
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
async fn reconnect_preserves_local_detection_and_audio_rates() {
    use roomkit::voice::pipeline::{AudioPipelineConfig, EnergyVadProvider};
    let provider = Arc::new(Toolless::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<Toolless>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions {
            input_sample_rate: 24_000,
            output_sample_rate: 16_000,
            pipeline: Some(AudioPipelineConfig {
                vad: Some(Arc::new(EnergyVadProvider::new(
                    roomkit::voice::pipeline::EnergyVadProviderOptions::default(),
                ))),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .unwrap();
    let session = start(&channel, Metadata::new()).await.unwrap();
    channel
        .reconfigure_session(
            &session,
            &ReconfigureOptions {
                voice: Some("new".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    channel.close().await;
    assert_eq!(
        *provider.profiles.lock().unwrap(),
        [(false, 24_000, 16_000); 2]
    );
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

// Python: tests/test_realtime_voice.py::test_inject_image_unsupported_provider_no_exception
#[tokio::test]
async fn a_provider_without_vision_keeps_the_session_open() {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let session = start(&channel, Metadata::new()).await.unwrap();
    let options = roomkit_realtime::InjectImageOptions::default();
    let bytes = Bytes::from_static(b"png");
    assert!(
        provider
            .inject_image(&session, bytes.clone(), &options)
            .await
            .is_err()
    );
    channel
        .inject_image(&session, bytes, &options)
        .await
        .unwrap();
    assert_eq!(channel.get_room_sessions(&room()).len(), 1);
    channel.close().await;
}

#[tokio::test]
async fn an_image_keeps_its_session_bytes_and_options_but_no_runtime_mark_copy() {
    let provider = Arc::new(Toolless::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<Toolless>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let session = start(&channel, Metadata::new()).await.unwrap();
    let mark =
        roomkit_core::rules::transcript::people_note(&["Alice".into(), "Bob".into()], &[]).unwrap();
    let options = roomkit_realtime::InjectImageOptions {
        mime_type: "image/jpeg".into(),
        prompt: format!("Inspect {mark}"),
        silent: true,
    };
    let data = Bytes::from_static(b"jpeg");
    channel
        .inject_image(&session, data.clone(), &options)
        .await
        .unwrap();
    let (id, received, actual) = provider.images.lock().unwrap().pop().unwrap();
    assert_eq!((id, received), (session.id.clone(), data));
    assert_eq!(actual.mime_type, "image/jpeg");
    assert!(actual.silent);
    assert_eq!(
        actual.prompt,
        roomkit_core::rules::transcript::without_mark_copies(&options.prompt)
    );
    assert_ne!(actual.prompt, options.prompt);
    assert_eq!(
        channel
            .inject_image(&session, Bytes::new(), &options)
            .await
            .unwrap_err()
            .to_string(),
        "empty image"
    );
    channel.close().await;
}

// Python: tests/test_providers/test_realtime_{models,voices}.py::test_base_available_*_is_empty.
#[tokio::test]
async fn realtime_catalogs_are_offline_and_survive_dynamic_dispatch() {
    assert_eq!(MockRealtimeProvider::available_models(), []);
    assert_eq!(MockRealtimeProvider::available_voices(), []);
    assert_eq!(Toolless::available_models()[0].id, "live");
    let provider: Arc<dyn RealtimeVoiceProvider> = Arc::new(Toolless::default());
    assert_eq!(
        provider.list_voices().await.unwrap(),
        Toolless::available_voices()
    );
}

// Python: RealtimeVoiceChannel.start_audio_stream and RealtimeVoiceProvider.send_event.
#[tokio::test]
async fn explicit_input_start_and_raw_events_never_inject_a_prompt()
-> Result<(), roomkit::ChannelError> {
    let provider = Arc::new(Toolless::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice")?,
        Arc::<Toolless>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions::default(),
    )?;
    let session = start(&channel, Metadata::new()).await?;
    let error = channel.start_audio_stream(&session).await.unwrap_err();
    assert_eq!(error.to_string(), "audio input unavailable");
    assert_eq!(
        provider.opened.lock().unwrap().as_slice(),
        std::slice::from_ref(&session.id)
    );
    let event = Metadata::from_iter([("type".into(), json!("session.update"))]);
    let error = provider.send_event(&session, event).await.unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<roomkit::ClassedError>()
            .unwrap()
            .class(),
        "NotImplementedError"
    );
    assert_eq!(error.to_string(), "toolless does not support send_event()");
    assert_eq!(provider.mock.injected_texts(), []);
    channel.close().await;
    Ok(())
}

#[tokio::test]
async fn admission_opens_the_realtime_session_through_the_channel_trait()
-> Result<(), roomkit::ChannelError> {
    use roomkit::{
        Channel,
        voice::{ParseVoiceSessionOptions, VoiceSessionOptions, parse_voice_session},
    };
    let kit = roomkit::RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        Arc::new(MockRealtimeProvider::default()),
        Arc::new(MockRealtimeTransport::default()),
        RealtimeVoiceChannelOptions::default(),
    )?;
    kit.register_channel(channel.clone())?;
    let room_id = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    kit.attach_channel(&room_id, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        "call".into(),
        room_id.clone(),
        ParticipantId::new("alice")?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    let message = parse_voice_session(session, id, ParseVoiceSessionOptions::default());
    let handle = message.session.clone().unwrap();
    kit.process_inbound(
        message,
        roomkit::ProcessInboundOptions {
            room_id: Some(room_id.clone()),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(channel.get_room_sessions(&room_id).len(), 1);
    Channel::disconnect_session(&channel, handle, room_id.clone()).await?;
    assert_eq!(channel.get_room_sessions(&room_id).len(), 0);
    kit.close().await?;
    Ok(())
}
