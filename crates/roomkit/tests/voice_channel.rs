//! Continuous speech through the public room transport, without external providers.
#![expect(clippy::unwrap_used, reason = "a broken fixture fails its test")]
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use roomkit::{
    ChannelError, RoomKit, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{AudioContent, ChannelId, EventContent, ParticipantId, RoomId},
    voice::{
        AudioChunk, SttAudio, SttProvider, TranscriptionResult, TtsContext, TtsProvider,
        VoiceFuture, VoiceSession, VoiceSessionOptions,
    },
};
use roomkit_ai::{AiChannel, AiChannelOptions, MockAiProvider, MockAiProviderOptions};
use roomkit_realtime::MockRealtimeTransport;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

struct Script {
    explicit: bool,
    results: Mutex<VecDeque<TranscriptionResult>>,
}
impl SttProvider for Script {
    fn supports_streaming(&self) -> bool {
        true
    }
    fn supports_speech_end(&self) -> bool {
        self.explicit
    }
    fn keeps_stream_across_turns(&self) -> bool {
        self.explicit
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
        audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        audio
            .map_ok(|_| self.results.lock().unwrap().pop_front().unwrap())
            .boxed()
    }
}
struct Speech;
impl TtsProvider for Speech {
    fn supports_streaming_input(&self) -> bool {
        true
    }
    fn synthesize<'a>(&'a self, _: &'a str, _: Option<&'a str>) -> VoiceFuture<'a, AudioContent> {
        unreachable!()
    }
    fn synthesize_stream_input<'a>(
        &'a self,
        text: BoxStream<'a, Result<String, ChannelError>>,
        _: Option<&'a str>,
        _: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        text.map_ok(|t| AudioChunk::new(t.into())).boxed()
    }
}

async fn replay(
    script: Vec<TranscriptionResult>,
    frames: Vec<Vec<u8>>,
    explicit: bool,
) -> Result<(Vec<String>, String, usize), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let room = RoomId::new("r1")?;
    let backend = Arc::new(MockRealtimeTransport::new());
    let model = MockAiProvider::new(MockAiProviderOptions {
        responses: vec!["Hello there".into(); 4],
        streaming: true,
        ..Default::default()
    });
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Script {
                explicit,
                results: Mutex::new(script.into()),
            })),
            tts: Some(Arc::new(Speech)),
            backend: Some(Arc::<MockRealtimeTransport>::clone(&backend)),
            enable_barge_in: false,
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let ai = ChannelId::new("assistant")?;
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
    let session = Arc::new(VoiceSession::new(
        "one".into(),
        room.clone(),
        ParticipantId::new("alice")?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    let input = voice.bind_session(Arc::clone(&session), &room, binding.clone())?;
    assert!(
        voice
            .bind_session(Arc::clone(&session), &room, binding)
            .is_err()
    );
    for frame in frames {
        backend
            .simulate_client_audio(&session, frame.into())
            .await?;
    }
    input.finish_input();
    tokio::time::timeout(Duration::from_secs(4), input.wait()).await??;
    let events = kit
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
        .collect();
    let audio = backend
        .sent_audio()
        .into_iter()
        .flat_map(|(_, data)| data.to_vec())
        .collect();
    voice.unbind_session(&session);
    backend
        .simulate_client_audio(&session, vec![0].into())
        .await?;
    kit.close().await?;
    Ok((events, String::from_utf8(audio)?, model.calls().len()))
}

#[tokio::test]
async fn stable_segments_and_duplicate_boundaries_create_one_reply() -> Result<(), ChannelError> {
    let boundary = TranscriptionResult {
        is_speech_end: true,
        ..TranscriptionResult::new("")
    };
    let script = vec![
        TranscriptionResult::new("good"),
        TranscriptionResult::new("morning"),
        boundary.clone(),
        boundary,
    ];
    let (words, audio, calls) = replay(script, vec![vec![1]; 4], true).await?;
    assert_eq!(words, ["good morning"]);
    assert_eq!(calls, 1);
    assert_eq!(audio, "Hello there");
    Ok(())
}

#[tokio::test]
async fn a_recognizer_without_boundaries_completes_each_final() -> Result<(), ChannelError> {
    let script = ["one", "two"].map(TranscriptionResult::new).to_vec();
    let (words, _, calls) = replay(script, vec![vec![1], vec![2]], false).await?;
    assert_eq!(calls, 2);
    assert_eq!(words, ["one", "two"]);
    Ok(())
}

#[tokio::test]
async fn provisional_terminal_words_belong_to_the_completed_turn() -> Result<(), ChannelError> {
    let script = vec![
        TranscriptionResult::new("hello"),
        TranscriptionResult {
            is_final: false,
            is_speech_end: true,
            ..TranscriptionResult::new("there")
        },
    ];
    let (words, _, calls) = replay(script, vec![vec![1], vec![2]], true).await?;
    assert_eq!(calls, 1);
    assert_eq!(words, ["hello there"]);
    Ok(())
}

#[path = "voice_channel/playback.rs"]
mod playback;

#[test]
fn a_channel_without_speaker_attribution_refuses_a_diarizing_provider() {
    struct Diarizing;
    impl SttProvider for Diarizing {
        fn supports_diarization(&self) -> bool {
            true
        }
        fn transcribe<'a>(
            &'a self,
            _: SttAudio,
            _: Option<&'a str>,
        ) -> VoiceFuture<'a, TranscriptionResult> {
            unreachable!()
        }
    }
    let result = VoiceChannel::<roomkit::InMemoryStore>::new(
        ChannelId::new("voice").unwrap(),
        VoiceChannelOptions {
            stt: Some(Arc::new(Diarizing)),
            ..Default::default()
        },
    );
    assert!(result.unwrap_err().to_string().contains("diarizing"));
}
