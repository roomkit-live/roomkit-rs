//! Admit the next speaker independently of an in-flight reply; suppress rendered echo.
use super::*;
use roomkit::voice::{PartialTranscriptionEvent, VoiceAudio, VoiceBackend};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

#[derive(Default)]
struct Speaker {
    started: Notify,
    resume: Notify,
    playing: AtomicBool,
    delivered: std::sync::atomic::AtomicUsize,
}
impl VoiceBackend for Speaker {
    fn name(&self) -> &'static str {
        "held"
    }
    fn feeds_aec_reference(&self) -> bool {
        true
    }
    fn is_playing(&self, _: &VoiceSession) -> bool {
        self.playing.load(Ordering::Relaxed)
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, audio: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let VoiceAudio::Stream(mut chunks) = audio {
                while let Some(chunk) = chunks.try_next().await? {
                    if !chunk.data.is_empty() {
                        self.delivered.fetch_add(1, Ordering::SeqCst);
                    }
                }
                self.playing.store(true, Ordering::Relaxed);
                self.started.notify_one();
                self.resume.notified().await;
                self.playing.store(false, Ordering::Relaxed);
            }
            Ok(())
        })
    }
    fn interrupt(&self, _: &VoiceSession) {
        self.playing.store(false, Ordering::Relaxed);
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

struct Call {
    kit: RoomKit,
    id: ChannelId,
    room: RoomId,
    speaker: Arc<Speaker>,
    input: roomkit::voice::VoiceChannelSession,
    partials: Arc<std::sync::atomic::AtomicUsize>,
    model: MockAiProvider,
    voice: VoiceChannel,
    session: Arc<VoiceSession>,
}
async fn open(script: Vec<TranscriptionResult>, barge_in: bool) -> Result<Call, ChannelError> {
    open_with_pipeline(script, barge_in, None).await
}

async fn open_with_pipeline(
    script: Vec<TranscriptionResult>,
    barge_in: bool,
    pipeline: Option<roomkit::voice::pipeline::AudioPipelineConfig>,
) -> Result<Call, ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let room = RoomId::new("voice")?;
    let speaker = Arc::new(Speaker::default());
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Script {
                explicit: true,
                results: Mutex::new(script.into()),
            })),
            tts: Some(Arc::new(Speech)),
            backend: Some(Arc::<Speaker>::clone(&speaker)),
            enable_barge_in: barge_in,
            pipeline,
            ..Default::default()
        },
    )?;
    let partials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&partials);
    kit.hook(
        roomkit::HookTrigger::OnPartialTranscription,
        move |_: PartialTranscriptionEvent, _: roomkit::model::RoomContext| {
            count.fetch_add(1, Ordering::Relaxed);
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let ai = ChannelId::new("assistant")?;
    let model = MockAiProvider::new(MockAiProviderOptions {
        responses: vec!["Good morning".into(), "Sure".into()],
        streaming: true,
        ..Default::default()
    });
    kit.register_channel(AiChannel::new(
        ai.clone(),
        model.clone(),
        AiChannelOptions::default(),
    )?)?;
    kit.create_room(roomkit::CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await?;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    kit.attach_channel(&room, &ai, roomkit::AttachChannelOptions::default())
        .await?;
    let s = Arc::new(VoiceSession::new(
        "s".into(),
        room.clone(),
        ParticipantId::new("p")?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    let input = voice.bind_session(Arc::clone(&s), &room, binding)?;
    Ok(Call {
        kit,
        id,
        room,
        speaker,
        input,
        partials,
        model,
        voice,
        session: s,
    })
}
fn word(text: &str) -> TranscriptionResult {
    TranscriptionResult {
        is_speech_end: true,
        ..TranscriptionResult::new(text)
    }
}
fn partial(text: &str) -> TranscriptionResult {
    TranscriptionResult {
        is_final: false,
        ..TranscriptionResult::new(text)
    }
}
#[tokio::test]
async fn another_turn_enters_the_room_while_speech_plays_and_echo_is_filtered()
-> Result<(), ChannelError> {
    let script = vec![
        word("Start"),
        partial("Good morning"),
        word("Good morning"),
        word("Another question"),
    ];
    let Call {
        kit,
        id,
        room,
        speaker,
        input,
        partials,
        model,
        ..
    } = open(script, false).await?;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    for _ in 0..3 {
        input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let events = kit
                .get_timeline(&room, roomkit::GetTimelineOptions::default())
                .await
                .unwrap();
            let words = events
                .iter()
                .filter(|e| e.source.channel_id == id)
                .filter_map(|e| {
                    if let EventContent::Text(t) = &e.content {
                        Some(t.body.as_str())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert!(!words.contains(&"Good morning"));
            if words.contains(&"Another question") {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(partials.load(Ordering::Relaxed), 0);
    speaker.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    speaker.resume.notify_one();
    input.finish_input();
    tokio::time::timeout(Duration::from_secs(3), input.wait()).await??;
    assert_eq!(model.calls().len(), 2);
    kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn delayed_echo_finishes_its_utterance_and_the_next_caller_can_repeat_it()
-> Result<(), ChannelError> {
    let script = vec![
        word("Start"),
        partial("Good morning"),
        word("Good morning"),
        TranscriptionResult {
            is_final: false,
            is_speech_start: true,
            ..TranscriptionResult::new("")
        },
        word("Good morning"),
    ];
    let Call {
        kit,
        id,
        room,
        speaker,
        input,
        model,
        ..
    } = open(script, false).await?;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    // Let the recognizer and the session consume the provisional echo.
    tokio::time::sleep(Duration::from_millis(1)).await;
    speaker.resume.notify_one();
    tokio::time::sleep(Duration::from_millis(900)).await;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(model.calls().len(), 1);
    for _ in 0..2 {
        input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    }
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    speaker.resume.notify_one();
    input.finish_input();
    tokio::time::timeout(Duration::from_secs(3), input.wait()).await??;
    let events = kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?;
    assert_eq!(
        events.iter().filter(|e| e.source.channel_id == id).count(),
        2
    );
    kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_expired_echo_segment_is_not_prepended_to_the_next_turn() -> Result<(), ChannelError> {
    let script = vec![
        word("Start"),
        TranscriptionResult::new("Good morning"),
        word("Another question"),
    ];
    let Call {
        kit,
        id,
        room,
        speaker,
        input,
        ..
    } = open(script, false).await?;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::sleep(Duration::from_millis(1)).await;
    speaker.resume.notify_one();
    tokio::time::sleep(Duration::from_millis(10100)).await;
    input.feed_audio(AudioChunk::new(vec![1].into())).await?;
    tokio::time::timeout(Duration::from_secs(3), speaker.started.notified()).await?;
    speaker.resume.notify_one();
    input.finish_input();
    tokio::time::timeout(Duration::from_secs(3), input.wait()).await??;
    let words = kit
        .get_timeline(&room, roomkit::GetTimelineOptions::default())
        .await?
        .into_iter()
        .filter(|e| e.source.channel_id == id)
        .filter_map(|e| {
            if let EventContent::Text(t) = e.content {
                Some(t.body)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(words, ["Start", "Another question"]);
    kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn greeting_echo_is_ignored_and_the_callers_first_words_interrupt() -> Result<(), ChannelError>
{
    let call = open(
        vec![
            word("Hello"),
            partial("What time"),
            word("What time is it?"),
        ],
        true,
    )
    .await?;
    let greet = call.voice.say(&call.session, "Hello", None);
    let caller = async {
        call.speaker.started.notified().await;
        call.input
            .feed_audio(AudioChunk::new(vec![1].into()))
            .await?;
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(call.speaker.is_playing(&call.session));
        assert_eq!(call.model.calls().len(), 0);
        call.input
            .feed_audio(AudioChunk::new(vec![2].into()))
            .await?;
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!call.speaker.is_playing(&call.session));
        call.input
            .feed_audio(AudioChunk::new(vec![3].into()))
            .await?;
        call.speaker.started.notified().await;
        call.speaker.resume.notify_one();
        call.input.finish_input();
        call.input.wait().await
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::try_join!(greet, caller)
    })
    .await??;
    assert_eq!(call.model.calls().len(), 1);
    call.kit.close().await?;
    Ok(())
}

#[path = "backchannel.rs"]
mod backchannel;

#[path = "recording.rs"]
mod recording;
