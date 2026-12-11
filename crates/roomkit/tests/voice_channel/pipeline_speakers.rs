//! Drive the shared pipeline attribution scenarios through a public voice session.
#![expect(
    clippy::indexing_slicing,
    reason = "missing fields in a conformance fixture fail its test"
)]
use super::*;
use roomkit::{
    HookExecution, HookOptions, HookTrigger,
    model::{HookResult, RoomContext, hook::ModifyOptions},
    voice::{
        AudioFrame, SpeakerChangeEvent, TranscriptionEvent,
        pipeline::{
            AudioPipelineConfig, DiarizationProvider, DiarizationResult, VadEvent, VadEventType,
            VadProvider,
        },
    },
};
use std::path::Path;

#[derive(Debug)]
struct Scripted(Mutex<VecDeque<Value>>);
impl Scripted {
    fn new(values: &Value) -> Self {
        Self(Mutex::new(
            values.as_array().cloned().unwrap_or_default().into(),
        ))
    }
    fn next(&self) -> Value {
        self.0.lock().unwrap().pop_front().unwrap_or(Value::Null)
    }
}
impl DiarizationProvider for Scripted {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<Option<DiarizationResult>, ChannelError> {
        let v = self.next();
        Ok(v.as_object().map(|_| DiarizationResult {
            speaker_id: v["speaker_id"].as_str().map(str::to_owned),
            confidence: v["confidence"].as_f64().unwrap(),
            is_new_speaker: v["is_new_speaker"].as_bool().unwrap(),
        }))
    }
}
impl VadProvider for Scripted {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        Ok(match self.next()["type"].as_str() {
            Some("speech_start") => Some(VadEvent::new(VadEventType::SpeechStart)),
            Some("speech_end") => {
                let mut end = VadEvent::new(VadEventType::SpeechEnd);
                end.audio_bytes = Some(frame.data.clone());
                Some(end)
            }
            _ => None,
        })
    }
}
impl SttProvider for Scripted {
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move { Ok(TranscriptionResult::new(self.next().as_str().unwrap())) })
    }
}

fn assert_members(actual: &Value, expected: &Value) {
    if let Some(fields) = expected.as_object() {
        if let Some(items) = expected["$unordered"].as_array() {
            let events = actual.as_array().unwrap();
            assert_eq!(events.len(), items.len());
            for item in items {
                let event = events
                    .iter()
                    .find(|e| e["voice"]["source"] == item["voice"]["source"])
                    .unwrap();
                assert_members(event, item);
            }
            return;
        }
        for (key, value) in fields {
            if value.get("$absent") == Some(&Value::Bool(true)) {
                assert!(actual.get(key).is_none(), "unexpected {key} in {actual}");
            } else {
                assert_members(&actual[key], value);
            }
        }
    } else if let Some(items) = expected.as_array() {
        assert_eq!(actual.as_array().unwrap().len(), items.len());
        for (i, v) in items.iter().enumerate() {
            assert_members(&actual[i], v);
        }
    } else {
        assert_eq!(actual, expected);
    }
}

async fn check_case(name: &str) -> Result<(), ChannelError> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/scenarios/voice")
        .join(format!("{name}.json"));
    let mut fixture: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    check_fixture(&fixture).await?;
    if fixture.pointer("/steps/0/stt/supports_diarization") == Some(&Value::Bool(true))
        && fixture.pointer("/steps/0/speakers").is_some()
    {
        fixture["steps"][0]["pipeline_speakers"] = true.into();
        check_fixture(&fixture).await?;
    }
    Ok(())
}

async fn check_fixture(fixture: &Value) -> Result<(), ChannelError> {
    let open = &fixture["steps"][0];
    let options = VoiceChannelOptions {
        stt: if open["stt"]["supports_segmented_diarization"] == true {
            Some(Arc::new(Passages(speakers::scripted_streams(fixture))))
        } else if open["stt"]["supports_diarization"] == true {
            Some(Arc::new(speakers::Streams(Mutex::new(
                speakers::scripted_streams(fixture),
            ))))
        } else {
            open["transcripts"]
                .as_array()
                .map(|_| -> Arc<dyn SttProvider> { Arc::new(Scripted::new(&open["transcripts"])) })
        },
        pipeline: Some(AudioPipelineConfig {
            diarization: open["speakers"]
                .as_array()
                .map(|_| -> Arc<dyn DiarizationProvider> {
                    Arc::new(Scripted::new(&open["speakers"]))
                }),
            vad: open["vad"]
                .as_array()
                .map(|_| -> Arc<dyn VadProvider> { Arc::new(Scripted::new(&open["vad"])) }),
            ..Default::default()
        }),
        pipeline_speakers: open["pipeline_speakers"].as_bool().unwrap_or_default(),
        ..Default::default()
    };
    check_timeline(fixture, options).await
}

async fn feed_step(
    handle: &roomkit::voice::VoiceChannelSession,
    step: &Value,
) -> Result<(), ChannelError> {
    if let Some(frames) = step["frames"].as_array() {
        for b in frames {
            handle
                .feed_audio(AudioChunk::new(
                    STANDARD.decode(b.as_str().unwrap())?.into(),
                ))
                .await?;
        }
    }
    Ok(())
}

async fn check_timeline(fixture: &Value, options: VoiceChannelOptions) -> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let channel = VoiceChannel::new(id.clone(), options)?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let changes = Arc::new(Mutex::new(vec![]));
    let observed = Arc::clone(&changes);
    kit.hook(HookTrigger::OnSpeakerChange, move |e: SpeakerChangeEvent,_:RoomContext| {
        observed.lock().unwrap().push(json!({"voice":{"speaker_id":e.speaker_id,"source":e.source,"speaker_epoch":e.speaker_epoch,"is_new_speaker":e.is_new_speaker,"confidence":e.confidence,"participant_id":e.session.participant_id.as_str()}}));
        async {}
    },HookOptions { execution: HookExecution::Async,..HookOptions::default() })?;
    let ends = Arc::new(Mutex::new(Vec::new()));
    let heard_ends = Arc::clone(&ends);
    kit.hook(
        HookTrigger::OnSpeechEnd,
        move |e: roomkit::voice::SpeechBoundary<false>, _: RoomContext| {
            heard_ends
                .lock()
                .unwrap()
                .push(json!({"voice":{"participant_id":e.0.participant_id.as_str()}}));
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let rename = fixture
        .pointer("/setup/hooks/0/reactions/0/result/event/sender_name")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let transcriptions = Arc::new(Mutex::new(vec![]));
    let heard = Arc::clone(&transcriptions);
    kit.hook(HookTrigger::OnTranscription, move |mut e:TranscriptionEvent,_:RoomContext| {
        heard.lock().unwrap().push(json!({"voice":{"text":e.text,"speaker":e.speaker,"speaker_epoch":e.speaker_epoch,"sender_name":e.sender_name}}));
        if let Some(name) = &rename {e.sender_name = Some(name.clone());}
        async move {HookResult::modify(e, ModifyOptions::default())}
    }, HookOptions::default())?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        "s-alice".into(),
        room.clone(),
        ParticipantId::new("alice")?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    let mut session = session;
    let mut handle = channel.bind_session(Arc::clone(&session), &room, binding.clone())?;
    for step in fixture["steps"].as_array().unwrap() {
        if step["call"] == "voice.leave" {
            handle.finish_input();
            handle.wait().await?;
            channel.unbind_session(&session);
        }
        if step["call"] == "voice.join" {
            session = Arc::new(VoiceSession::new(
                step["session_id"].as_str().unwrap().into(),
                room.clone(),
                ParticipantId::new(step["participant_id"].as_str().unwrap())?,
                id.clone(),
                VoiceSessionOptions::default(),
            ));
            handle = channel.bind_session(Arc::clone(&session), &room, binding.clone())?;
        }
        feed_step(&handle, step).await?;
    }
    handle.finish_input();
    handle.wait().await?;
    let mut timeline = vec![];
    for e in kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?
    {
        if e.source.channel_id == id
            && let EventContent::Text(text) = e.content
        {
            timeline.push(json!({"content":{"body":text.body},"metadata":e.metadata,"source":{"participant_id":e.source.participant_id}}));
        }
    }
    let change = changes.lock().unwrap().clone();
    let tx = transcriptions.lock().unwrap().clone();
    assert_members(
        &json!({"timeline":{"r1":timeline},"hooks":{"observer":change,"change":change,"tx":tx,"end":*ends.lock().unwrap()}}),
        &fixture["expect"],
    );
    kit.close().await?;
    Ok(())
}

struct Passages(VecDeque<Vec<TranscriptionResult>>);
impl SttProvider for Passages {
    fn supports_diarization(&self) -> bool {
        true
    }
    fn supports_segmented_diarization(&self) -> bool {
        true
    }
    fn open_diarization_session(&self) -> Result<Arc<dyn SttProvider>, ChannelError> {
        Ok(Arc::new(PassageSession(Mutex::new(self.0.clone()))))
    }
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        unreachable!("the shared provider has no binding-scoped labels")
    }
}
struct PassageSession(Mutex<VecDeque<Vec<TranscriptionResult>>>);
impl SttProvider for PassageSession {
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async { Ok(self.0.lock().unwrap().pop_front().unwrap().pop().unwrap()) })
    }
}

#[tokio::test]
async fn scoped_recognizer_keeps_speakers_across_vad_passages() -> Result<(), ChannelError> {
    check_case("a-scoped-recognizer-keeps-speakers-across-vad-passages").await
}

#[tokio::test]
async fn pipeline_speaker_scenarios() -> Result<(), ChannelError> {
    for scenario in [
        "diarization-reports-a-new-speaker",
        "the-stt-label-names-the-transcript-while-the-stage-keeps-firing",
        "a-stage-result-naming-nobody-changes-no-speaker",
        "a-stage-s-speaker-is-read-as-a-recognizer-label",
        "an-utterance-the-stage-gave-no-result-over-carries-no-speaker",
        "a-transcript-takes-the-voice-the-stage-heard-the-longest",
        "a-voice-the-stage-attributed-to-nobody-heard-the-longest-is-unknown",
        "the-stage-s-verdict-on-the-speech-end-frame-names-the-utterance",
    ] {
        check_case(scenario).await?;
    }
    Ok(())
}

#[test]
fn pipeline_speakers_require_a_stage() {
    assert!(
        VoiceChannel::<roomkit::InMemoryStore>::new(
            ChannelId::new("mic").unwrap(),
            VoiceChannelOptions {
                pipeline_speakers: true,
                ..Default::default()
            }
        )
        .is_err()
    );
}

#[tokio::test]
async fn pipeline_speakers_preserve_the_continuous_recognizers_endpoint() -> Result<(), ChannelError>
{
    let mut end = TranscriptionResult::new("");
    end.is_speech_end = true;
    let stt = Arc::new(Script {
        explicit: true,
        results: Mutex::new(
            [
                TranscriptionResult::new("good"),
                TranscriptionResult::new("morning"),
                end,
            ]
            .into(),
        ),
    });
    let pipeline = AudioPipelineConfig {
        diarization: Some(Arc::new(Scripted::new(
            &json!([{"speaker_id":"A","confidence":0.9,"is_new_speaker":true}]),
        ))),
        ..Default::default()
    };
    let (turns, _, calls) = replay_input(stt, Some(pipeline), vec![vec![0, 0]; 3]).await?;
    assert_eq!(turns, ["good morning"]);
    assert_eq!(calls, 1);
    Ok(())
}

#[tokio::test]
async fn the_same_speaker_label_cannot_merge_two_routed_participants() -> Result<(), ChannelError> {
    use roomkit::voice::pipeline::{TurnContext, TurnDecision, TurnDetector};
    use roomkit::{ConversationStore, model::Participant};
    #[derive(Debug)]
    struct Incomplete;
    impl TurnDetector for Incomplete {
        fn name(&self) -> &'static str {
            "incomplete"
        }
        fn evaluate(&self, _: &TurnContext) -> Result<TurnDecision, ChannelError> {
            Ok(TurnDecision::new(false))
        }
    }
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let mut second = TranscriptionResult::new("second");
    second.is_speech_end = true;
    let mut first = second.clone();
    first.text = "first".into();
    let label = json!({"speaker_id":"A","confidence":0.8,"is_new_speaker":false});
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Script {
                explicit: true,
                results: Mutex::new([first, second].into()),
            })),
            pipeline: Some(AudioPipelineConfig {
                diarization: Some(Arc::new(Scripted::new(&json!([label, label])))),
                turn_detector: Some(Arc::new(Incomplete)),
                turn_incomplete_wait_ms: 10.0,
                ..Default::default()
            }),
            pipeline_speakers: true,
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    kit.hook(
        HookTrigger::OnTranscription,
        |mut e: TranscriptionEvent, _: RoomContext| async move {
            e.participant_id = Some(e.text.clone());
            HookResult::modify(e, ModifyOptions::default())
        },
        HookOptions::default(),
    )?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    for person in ["first", "second"] {
        kit.store()
            .add_participant(Participant::new(
                ParticipantId::new(person)?,
                room.clone(),
                id.clone(),
            ))
            .await?;
    }
    let input = voice.bind_session(
        Arc::new(VoiceSession::new(
            "stream".into(),
            room.clone(),
            ParticipantId::new("owner")?,
            id.clone(),
            VoiceSessionOptions::default(),
        )),
        &room,
        binding,
    )?;
    for _ in 0..2 {
        input.feed_audio(AudioChunk::new(vec![0, 0].into())).await?;
    }
    input.finish_input();
    input.wait().await?;
    let people: Vec<_> = kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?
        .into_iter()
        .filter(|e| e.source.channel_id == id)
        .filter_map(|e| e.source.participant_id)
        .collect();
    assert_eq!(
        people,
        [ParticipantId::new("first")?, ParticipantId::new("second")?]
    );
    kit.close().await?;
    Ok(())
}

#[path = "diarization_stream.rs"]
mod concurrent;
