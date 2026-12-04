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
}
impl VoiceBackend for Speaker {
    fn name(&self) -> &str {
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
                while chunks.try_next().await?.is_some() {}
                self.playing.store(true, Ordering::Relaxed);
                self.started.notify_one();
                self.resume.notified().await;
                self.playing.store(false, Ordering::Relaxed);
            }
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn another_turn_enters_the_room_while_speech_plays_and_echo_is_filtered()
-> Result<(), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let room = RoomId::new("voice")?;
    let speaker = Arc::new(Speaker::default());
    let word = |text: &str| TranscriptionResult {
        is_speech_end: true,
        ..TranscriptionResult::new(text)
    };
    let script = vec![
        word("Start"),
        TranscriptionResult {
            is_final: false,
            ..TranscriptionResult::new("Good morning")
        },
        word("Good morning"),
        word("Another question"),
    ];
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Script {
                explicit: true,
                results: Mutex::new(script.into()),
            })),
            tts: Some(Arc::new(Speech)),
            backend: Some(Arc::<Speaker>::clone(&speaker)),
            enable_barge_in: false,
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
    let input = voice.bind_session(s, &room, binding)?;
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
