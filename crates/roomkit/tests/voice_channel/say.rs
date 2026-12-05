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
