//! Follow the shared stream-epoch scenario through the public channel and timeline.
use super::*;
use roomkit::{
    HookExecution, HookOptions, HookTrigger,
    model::RoomContext,
    voice::{SpeakerChangeEvent, SpeakerSegment},
};
pub(super) struct Streams(pub(super) Mutex<VecDeque<Vec<TranscriptionResult>>>);
impl SttProvider for Streams {
    fn supports_diarization(&self) -> bool {
        true
    }
    fn supports_streaming(&self) -> bool {
        true
    }
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        unreachable!()
    }
    fn transcribe_stream<'a>(
        &'a self,
        _: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        futures_util::stream::iter(
            self.0
                .lock()
                .unwrap()
                .pop_front()
                .unwrap()
                .into_iter()
                .map(Ok),
        )
        .boxed()
    }
}
#[tokio::test]
async fn diarized_messages_and_changes_follow_the_shared_stream_epoch_scenario()
-> Result<(), ChannelError> {
    let scenario: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/a-diarizing-stream-lasts-until-its-provider-ends-it-and-labels-start-a-new-epoch.json"
    ))?;
    let streams = scripted_streams(&scenario);
    let expected_ends: usize = streams.iter().map(Vec::len).sum();
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let mic = ChannelId::new("voice")?;
    let chan = VoiceChannel::new(
        mic.clone(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Streams(Mutex::new(streams)))),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(chan.clone()))?;
    let changes = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&changes);
    kit.hook(HookTrigger::OnSpeakerChange,move |event:SpeakerChangeEvent,_:RoomContext|{
        observed.lock().unwrap().push(json!({"voice":{"speaker_id":event.speaker_id,"is_new_speaker":event.is_new_speaker,"speaker_epoch":event.speaker_epoch}}));
        async {}
    },HookOptions{execution:HookExecution::Async,..Default::default()})?;
    let ends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&ends);
    kit.hook(
        HookTrigger::OnSpeechEnd,
        move |_: roomkit::voice::SpeechBoundary<false>, _: RoomContext| {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &mic, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        "audio".into(),
        room.clone(),
        ParticipantId::new("alice")?,
        mic.clone(),
        VoiceSessionOptions::default(),
    ));
    let input = chan.bind_session(session, &room, binding)?;
    for _ in 0..2 {
        input.feed_audio(AudioChunk::new(vec![0, 0].into())).await?;
    }
    input.finish_input();
    input.wait().await?;
    assert_eq!(
        ends.load(std::sync::atomic::Ordering::Relaxed),
        expected_ends
    );
    assert_eq!(
        *changes.lock().unwrap(),
        scenario["expect"]["hooks"]["change"]
            .as_array()
            .unwrap()
            .clone()
    );
    let mut timeline = Vec::new();
    for event in kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?
    {
        if event.source.channel_id != mic {
            continue;
        }
        let EventContent::Text(text) = event.content else {
            panic!("expected transcript")
        };
        timeline.push(json!({
            "content": {"body": text.body},
            "metadata": {
                "speaker_label": event.metadata["speaker_label"],
                "sender_name": event.metadata["sender_name"],
                "speaker_epoch": event.metadata["speaker_epoch"]
            }
        }));
    }
    assert_eq!(
        timeline,
        scenario["expect"]["timeline"]["r1"]
            .as_array()
            .unwrap()
            .clone()
    );
    Ok(())
}

pub(super) fn scripted_streams(scenario: &Value) -> VecDeque<Vec<TranscriptionResult>> {
    scenario
        .pointer("/steps/0/stt/streams")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            s["results"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    let mut t = TranscriptionResult::new(r["text"].as_str().unwrap());
                    t.segments = r["segments"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|s| {
                            let mut segment = SpeakerSegment::new(
                                s["speaker"].as_str().map(str::to_owned),
                                s["text"].as_str().unwrap(),
                            );
                            segment.start_ms = s["start_ms"].as_i64();
                            segment.end_ms = s["end_ms"].as_i64();
                            segment
                        })
                        .collect();
                    t
                })
                .collect()
        })
        .collect()
}
