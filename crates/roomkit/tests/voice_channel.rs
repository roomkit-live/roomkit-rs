//! Continuous speech through the public room transport, without external providers.
#![expect(clippy::unwrap_used, reason = "a broken fixture fails its test")]
use base64::{Engine, engine::general_purpose::STANDARD};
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
use serde_json::{Value, json};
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
        // Only scripted microphone pulses advance the transcript. A kept
        // recognizer also receives silence while the microphone is stalled.
        audio
            .try_filter(|chunk| std::future::ready(chunk.data.iter().any(|b| *b != 0)))
            .map_ok(|_| self.results.lock().unwrap().pop_front().unwrap())
            .boxed()
    }
}
struct Speech;
impl TtsProvider for Speech {
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        _: Option<&'a str>,
        _: Option<&'a TtsContext>,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        futures_util::stream::iter([Ok(AudioChunk::new(text.as_bytes().to_vec().into()))]).boxed()
    }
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
        use futures_util::FutureExt;
        // A synthesizer is allowed to consume a ready token before returning its audio stream.
        let mut text = text;
        let first = text.next().now_or_never().flatten();
        futures_util::stream::iter(first)
            .chain(text)
            .map_ok(|t| AudioChunk::new(t.into()))
            .boxed()
    }
}

async fn replay(
    script: Vec<TranscriptionResult>,
    frames: Vec<Vec<u8>>,
    explicit: bool,
) -> Result<(Vec<String>, String, usize), ChannelError> {
    let stt = Arc::new(Script {
        explicit,
        results: Mutex::new(script.into()),
    });
    replay_input(stt, None, frames).await
}

async fn replay_input(
    stt: Arc<dyn SttProvider>,
    pipeline: Option<roomkit::voice::pipeline::AudioPipelineConfig>,
    frames: Vec<Vec<u8>>,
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
            stt: Some(stt),
            pipeline_speakers: pipeline.as_ref().is_some_and(|p| p.diarization.is_some()),
            pipeline,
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
async fn stable_segments_form_one_turn_at_the_recognizers_speech_end() -> Result<(), ChannelError> {
    let case: Value = serde_json::from_str(include_str!(
        "../../../conformance/scenarios/voice/stable-segments-form-one-turn-at-the-recognizer-s-speech-end.json"
    ))?;
    let steps = case["steps"].as_array().unwrap();
    let stt = &steps[0]["stt"];
    let script = stt["streams"][0]["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| TranscriptionResult {
            is_final: r["final"].as_bool().unwrap_or(true),
            is_speech_end: r["speech_end"].as_bool().unwrap_or(false),
            ..TranscriptionResult::new(r["text"].as_str().unwrap())
        })
        .collect();
    let frames = steps
        .iter()
        .filter_map(|s| s["frames"].as_array())
        .flatten()
        .map(|v| STANDARD.decode(v.as_str().unwrap()))
        .collect::<Result<Vec<_>, _>>()?;
    let (turns, audio, calls) = replay(
        script,
        frames,
        stt["supports_speech_end"].as_bool().unwrap(),
    )
    .await?;
    assert_eq!(
        json!(
            turns
                .iter()
                .map(|text| json!({"content":{"body":text}}))
                .collect::<Vec<_>>()
        ),
        case["expect"]["timeline"]["r1"]
    );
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

#[path = "voice_channel/join.rs"]
mod join;
#[path = "voice_channel/playback.rs"]
mod playback;

#[test]
fn a_batch_only_diarizing_provider_requires_continuous_streaming() {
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

#[path = "voice_channel/idle_delivery.rs"]
mod idle_delivery;

#[path = "voice_channel/say.rs"]
mod say;

#[path = "voice_channel/vad.rs"]
mod vad;

#[path = "voice_channel/text_filter.rs"]
mod text_filter;

#[path = "voice_channel/pipeline_speakers.rs"]
mod pipeline_speakers;
#[path = "voice_channel/speakers.rs"]
mod speakers;

#[path = "voice_channel/batch.rs"]
mod batch;

#[path = "voice_channel/kit.rs"]
mod kit;

#[path = "voice_channel/library.rs"]
mod library;
