//! Direct speech through the same transport used for room replies.
use super::*;
use roomkit::{
    AttachChannelOptions, HookExecution, HookOptions, HookTrigger,
    model::{HookResult, RoomContext},
    voice::{TtsText, VoiceAudio, VoiceBackend},
};

#[derive(Default)]
struct Synthesizer(Mutex<Vec<(String, Option<String>)>>);
impl TtsProvider for Synthesizer {
    fn synthesize<'a>(&'a self, _: &'a str, _: Option<&'a str>) -> VoiceFuture<'a, AudioContent> {
        unreachable!()
    }
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
        _: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.0
            .lock()
            .unwrap()
            .push((text.to_owned(), voice.map(str::to_owned)));
        if text == "unavailable" {
            return futures_util::stream::once(async { Err("synthesizer offline".into()) }).boxed();
        }
        futures_util::stream::iter(text.split_whitespace().map(|word| {
            let mut bytes = format!("mock-audio-{word}").into_bytes();
            bytes.resize(bytes.len().next_multiple_of(2), 0);
            Ok(AudioChunk::new(bytes.into()))
        }))
        .boxed()
    }
}

#[derive(Default)]
struct Transport {
    chunks: Mutex<Vec<Value>>,
    transcripts: Mutex<Vec<(String, String, String)>>,
}

impl VoiceBackend for Transport {
    fn name(&self) -> &'static str {
        "headset"
    }
    fn send_transcription<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        role: Option<&'a str>,
    ) -> VoiceFuture<'a> {
        self.transcripts.lock().unwrap().push((
            session.id.clone(),
            text.into(),
            role.unwrap_or("user").into(),
        ));
        Box::pin(async { Ok(()) })
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            let VoiceAudio::Stream(mut chunks) = audio else {
                return Err("expected stream".into());
            };
            while let Some(chunk) = chunks.try_next().await? {
                self.chunks.lock().unwrap().push(json!([session.id, {
                    "data": STANDARD.encode(chunk.data), "sample_rate":chunk.sample_rate, "format":chunk.format
                }]));
            }
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

fn caller(id: &ChannelId, room: RoomId, name: &str) -> Result<Arc<VoiceSession>, ChannelError> {
    Ok(Arc::new(VoiceSession::new(
        name.into(),
        room,
        ParticipantId::new(name)?,
        id.clone(),
        VoiceSessionOptions::default(),
    )))
}

#[tokio::test]
async fn say_sends_the_synthesized_pcm_and_assistant_transcript_to_one_session()
-> Result<(), ChannelError> {
    let case: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/a-synthesized-pcm-reply-reaches-the-transport-as-synthesized.json"
    ))?;
    let steps = &case["steps"];
    let id = ChannelId::new(steps[0]["channel_id"].as_str().unwrap())?;
    let name = steps[1]["participant_id"].as_str().unwrap();
    let text = steps[1]["text"].as_str().unwrap();
    let session = caller(&id, RoomId::new("r1")?, name)?;
    let tts = Arc::new(Synthesizer::default());
    let speaker = Arc::new(Transport::default());
    let channel: VoiceChannel = VoiceChannel::new(
        id,
        VoiceChannelOptions {
            tts: Some(Arc::<Synthesizer>::clone(&tts)),
            backend: Some(Arc::<Transport>::clone(&speaker)),
            ..Default::default()
        },
    )?;
    channel.say(&session, text, Some("custom")).await?;
    let expected = &steps[3]["expect"]["result"];
    assert_eq!(
        tts.0.lock().unwrap().as_slice(),
        [(
            expected["synthesized"][0].as_str().unwrap().into(),
            Some("custom".into())
        )]
    );
    assert_eq!(
        speaker.transcripts.lock().unwrap().as_slice(),
        [(session.id.clone(), text.to_owned(), "assistant".to_owned())]
    );
    let expected: Vec<_> = expected["chunks"][name]
        .as_array()
        .unwrap()
        .iter()
        .map(|chunk| json!([name, chunk]))
        .collect();
    assert_eq!(*speaker.chunks.lock().unwrap(), expected);
    Ok(())
}

#[tokio::test]
async fn say_checks_configuration_before_taking_the_speaker() -> Result<(), ChannelError> {
    let id = ChannelId::new("phone")?;
    let session = caller(&id, RoomId::new("r1")?, "alice")?;
    let configured: Arc<dyn TtsProvider> = Arc::new(Speech);
    for (tts, message) in [
        (None, "No TTS provider configured"),
        (Some(configured), "No voice backend configured"),
    ] {
        let channel: VoiceChannel = VoiceChannel::new(
            id.clone(),
            VoiceChannelOptions {
                tts,
                ..Default::default()
            },
        )?;
        assert_eq!(
            channel
                .say(&session, "hi", None)
                .await
                .unwrap_err()
                .to_string(),
            message
        );
    }
    Ok(())
}

#[tokio::test]
async fn bound_say_runs_the_room_hooks_and_speaks_only_to_its_listener() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let speaker = Arc::new(Transport::default());
    let channel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            tts: Some(Arc::new(Speech)),
            backend: Some(Arc::<Transport>::clone(&speaker)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let alice = caller(&id, room.clone(), "alice")?;
    channel.bind_session(Arc::clone(&alice), &room, binding.clone())?;
    channel.bind_session(caller(&id, room.clone(), "bob")?, &room, binding)?;
    assert!(
        kit.hook(
            HookTrigger::BeforeTts,
            |_: roomkit::model::RoomEvent, _: RoomContext| async {},
            HookOptions::default()
        )
        .is_err()
    );
    kit.hook(
        HookTrigger::BeforeTts,
        |words: TtsText<true>, _: RoomContext| async move {
            if words.0 == "private" {
                HookResult::block("private", roomkit::model::hook::BlockOptions::default())
            } else {
                HookResult::modify(
                    TtsText(format!("{}!", words.0)),
                    roomkit::model::hook::ModifyOptions::default(),
                )
            }
        },
        HookOptions::default(),
    )?;
    let spoken = Arc::new(Mutex::new(Vec::new()));
    let after = Arc::clone(&spoken);
    kit.hook(
        HookTrigger::AfterTts,
        move |words: TtsText<false>, _: RoomContext| {
            let after = Arc::clone(&after);
            async move {
                tokio::task::yield_now().await;
                after.lock().unwrap().push(words.0);
            }
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let before = kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?;
    channel.say(&alice, "private", None).await?;
    channel.say(&alice, "Hello", None).await?;
    assert_eq!(
        speaker.transcripts.lock().unwrap().as_slice(),
        [("alice".into(), "Hello!".into(), "assistant".into())]
    );
    assert_eq!(spoken.lock().unwrap().as_slice(), ["Hello!"]);
    assert_eq!(
        kit.get_timeline(&room, roomkit::GetTimelineOptions::default())
            .await?,
        before
    );
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_failed_synthesis_reports_once_and_the_next_utterance_can_play()
-> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let tts = Arc::new(Synthesizer::default());
    let speaker = Arc::new(Transport::default());
    let channel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            tts: Some(Arc::<Synthesizer>::clone(&tts)),
            backend: Some(Arc::<Transport>::clone(&speaker)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let session = caller(&id, room.clone(), "alice")?;
    let (tx, mut errors) = tokio::sync::mpsc::unbounded_channel();
    kit.on("tts_error", move |event| {
        tx.send(event).unwrap();
        async {}
    })?;
    channel.say(&session, "unavailable", None).await?;
    let error = tokio::time::timeout(Duration::from_secs(1), errors.recv())
        .await?
        .unwrap();
    assert_eq!(error.room_id.as_ref(), Some(&room));
    assert_eq!(error.data["error"], "synthesizer offline");
    assert_eq!(error.data["session_id"], session.id);
    assert_eq!(error.data["provider"], "Synthesizer");
    channel.say(&session, "Welcome", None).await?;
    assert_eq!(speaker.chunks.lock().unwrap().len(), 1);
    assert!(errors.try_recv().is_err());
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn postprocessors_receive_the_previous_output_and_the_session_key() -> Result<(), ChannelError>
{
    use roomkit::voice::{AudioFrame, AudioPostProcessor, pipeline::AudioPipelineConfig};
    #[derive(Debug)]
    struct Stage {
        name: String,
        input: Mutex<Vec<(String, Vec<u8>)>>,
        output: Vec<u8>,
    }
    impl AudioPostProcessor for Stage {
        fn name(&self) -> &str {
            &self.name
        }
        fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
            self.input
                .lock()
                .unwrap()
                .push((stream.to_owned(), frame.data.to_vec()));
            Ok(AudioFrame {
                data: self.output.clone().into(),
                ..frame.clone()
            })
        }
    }
    let case: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/a-reply-walks-the-outbound-stages-in-their-order.json"
    ))?;
    let steps = &case["steps"];
    let mut stages = Vec::new();
    for stage in steps[0]["postprocessors"].as_array().unwrap() {
        stages.push(Arc::new(Stage {
            name: stage["name"].as_str().unwrap().into(),
            input: Mutex::default(),
            output: STANDARD.decode(stage["output"].as_str().unwrap())?,
        }));
    }
    let transport = Arc::new(Transport::default());
    let id = ChannelId::new("phone")?;
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let session = caller(&id, room.clone(), "s-alice")?;
    let voice: VoiceChannel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            tts: Some(Arc::new(Synthesizer::default())),
            backend: Some(Arc::<Transport>::clone(&transport)),
            pipeline: Some(AudioPipelineConfig {
                postprocessors: stages
                    .iter()
                    .cloned()
                    .map(|s| -> Arc<dyn AudioPostProcessor> { s })
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let binding = kit
        .attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    voice.bind_session(Arc::clone(&session), &room, binding)?;
    voice
        .say(&session, steps[2]["text"].as_str().unwrap(), None)
        .await?;
    for stage in &stages {
        let expected: Vec<_> = steps[4]["expect"]["result"]["stages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["stage"] == stage.name)
            .map(|s| {
                (
                    s["stream"].as_str().unwrap().to_owned(),
                    STANDARD
                        .decode(s["frame"]["data"].as_str().unwrap())
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(*stage.input.lock().unwrap(), expected);
    }
    assert_eq!(transport.chunks.lock().unwrap().len(), 2);
    for chunk in transport.chunks.lock().unwrap().iter() {
        assert_eq!(chunk[1]["data"], steps[0]["postprocessors"][1]["output"]);
    }
    kit.close().await?;
    Ok(())
}

#[test]
fn an_output_only_session_can_bind_before_the_async_runtime_starts() -> Result<(), ChannelError> {
    use roomkit::{
        model::{ChannelBinding, ChannelType},
        voice::{AudioFrame, AudioPostProcessor, pipeline::AudioPipelineConfig},
    };
    #[derive(Debug)]
    struct Pass;
    impl AudioPostProcessor for Pass {
        fn name(&self) -> &'static str {
            "pass"
        }
        fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            Ok(frame.clone())
        }
    }
    let id = ChannelId::new("headset")?;
    let room = RoomId::new("room")?;
    let session = caller(&id, room.clone(), "listener")?;
    let channel: VoiceChannel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                postprocessors: vec![Arc::new(Pass)],
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    let binding = ChannelBinding::new(id, room.clone(), ChannelType::VOICE);
    channel.bind_session(Arc::clone(&session), &room, binding)?;
    channel.unbind_session(&session);
    Ok(())
}

#[tokio::test]
async fn say_converts_pcm_for_the_transport_without_wire_encoding() -> Result<(), ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract, pipeline::AudioPipelineConfig};
    let id = ChannelId::new("phone")?;
    let session = caller(&id, RoomId::new("r1")?, "alice")?;
    let speaker = Arc::new(Transport::default());
    let channel: VoiceChannel = VoiceChannel::new(
        id,
        VoiceChannelOptions {
            backend: Some(Arc::<Transport>::clone(&speaker)),
            tts: Some(Arc::new(Synthesizer::default())),
            pipeline: Some(AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_outbound_format: AudioFormat {
                        channels: 2,
                        codec: "opus".into(),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    channel.say(&session, "a", None).await?;
    let expected: Vec<_> = b"mock-audio-a"
        .as_chunks::<2>()
        .0
        .iter()
        .flat_map(|sample| sample.repeat(2))
        .collect();
    let chunks = speaker.chunks.lock().unwrap();
    assert_eq!(chunks[0][1]["data"], STANDARD.encode(expected));
    assert_eq!(chunks[0][1]["format"], "pcm_s16le");
    Ok(())
}

#[test]
fn channel_configuration_identifies_the_unsupported_transport_width() -> Result<(), ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract, pipeline::AudioPipelineConfig};
    for width in [1, 4] {
        let options = VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_outbound_format: AudioFormat {
                        sample_width: width,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let result: Result<VoiceChannel, _> = VoiceChannel::new(ChannelId::new("voice")?, options);
        let error = result
            .err()
            .ok_or("non-PCM16 channel configuration was accepted")?
            .to_string();
        assert!(error.contains("16-bit PCM"));
        assert!(error.contains(&format!("got sample_width={width}")));
    }
    Ok(())
}

#[tokio::test]
async fn the_transport_and_binding_must_both_be_ready_before_the_start_hook()
-> Result<(), ChannelError> {
    use roomkit::voice::VoiceSessionState::{Active, Ended, Paused};
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("voice")?;
    let channel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::new(Transport::default())),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (started, mut events) = tokio::sync::mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnSessionStarted,
        move |event: roomkit::SessionStartedEvent, _| {
            if let Some(session) = event.session {
                started.send(session.id.clone()).unwrap();
            }
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let first = caller(&id, room.clone(), "first")?;
    let second = caller(&id, room.clone(), "second")?;
    channel.bind_session(Arc::clone(&first), &room, binding.clone())?;
    roomkit::testing::idle(&kit).await;
    assert!(events.try_recv().is_err());
    first.set_state(Active)?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await?
            .as_deref(),
        Some("first")
    );
    first.set_state(Paused)?;
    first.set_state(Active)?;
    second.set_state(Active)?;
    second.set_state(Paused)?;
    channel.bind_session(Arc::clone(&second), &room, binding.clone())?;
    roomkit::testing::idle(&kit).await;
    assert!(events.try_recv().is_err());
    second.set_state(Active)?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await?
            .as_deref(),
        Some("second")
    );
    let rebuilding = caller(&id, room.clone(), "rebuilding")?;
    rebuilding.set_state(Active)?;
    rebuilding.renegotiate();
    channel.bind_session(Arc::clone(&rebuilding), &room, binding.clone())?;
    roomkit::testing::idle(&kit).await;
    assert!(events.try_recv().is_err());
    rebuilding.set_state(Active)?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await?
            .as_deref(),
        Some("rebuilding")
    );
    let gone = caller(&id, room.clone(), "gone")?;
    channel.bind_session(Arc::clone(&gone), &room, binding)?;
    gone.set_state(Ended)?;
    kit.close().await?;
    assert!(events.try_recv().is_err());
    Ok(())
}
