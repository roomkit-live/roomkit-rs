//! Observe local segmentation through the same transport and room as continuous STT.
use super::*;
use futures_util::FutureExt;
use roomkit::{
    HookExecution, HookOptions, HookTrigger,
    model::RoomContext,
    voice::{
        AudioFrame, SpeechBoundary,
        pipeline::{
            AudioPipelineConfig, EnergyVadProvider, VadConfig, VadEvent, VadEventType, VadProvider,
        },
    },
};

#[derive(Default)]
struct Recorder {
    streaming: bool,
    fail_stream: bool,
    early: bool,
    batches: Mutex<Vec<Vec<u8>>>,
    streams: Mutex<Vec<Vec<u8>>>,
}
impl SttProvider for Recorder {
    fn supports_streaming(&self) -> bool {
        self.streaming
    }
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let SttAudio::Frame(f) = audio else {
                return Err("expected a framed utterance".into());
            };
            assert_eq!((f.sample_rate, f.channels, f.sample_width), (16_000, 1, 2));
            self.batches.lock().unwrap().push(f.data.to_vec());
            Ok(TranscriptionResult::new("batch"))
        })
    }
    fn transcribe_stream<'a>(
        &'a self,
        mut audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        futures_util::stream::once(async move {
            let mut bytes = Vec::new();
            while let Some(frame) = audio.try_next().await? {
                bytes.extend_from_slice(&frame.data);
                if self.early {
                    break;
                }
            }
            self.streams.lock().unwrap().push(bytes);
            if self.fail_stream {
                return Err("transport failed".into());
            }
            Ok(TranscriptionResult {
                is_final: false,
                ..TranscriptionResult::new("stream")
            })
        })
        .boxed()
    }
}

async fn segmentation(streaming: bool, fail_stream: bool) -> Result<(), ChannelError> {
    let stt = Arc::new(Recorder {
        streaming,
        fail_stream,
        early: false,
        batches: Mutex::default(),
        streams: Mutex::default(),
    });
    let dir = std::env::temp_dir().join(format!("roomkit-segments-{}", uuid::Uuid::new_v4()));
    let pipeline = AudioPipelineConfig {
        debug_taps: Some(roomkit::voice::pipeline::PipelineDebugTaps {
            output_dir: dir.to_string_lossy().into_owned(),
            stages: vec!["post_vad_speech".into()],
            session_scoped: false,
        }),
        vad: Some(Arc::new(EnergyVadProvider::default())),
        vad_config: Some(VadConfig {
            silence_threshold_ms: Some(100),
            speech_pad_ms: Some(200),
            ..Default::default()
        }),
        ..Default::default()
    };
    // Each block is 100 ms. The leading quiet block, onset and trailing
    // silence must reach both recognition paths once and in capture order.
    let frames: Vec<_> = [0i16, 450, 0, 0, 900, 0, 600]
        .map(|x| x.to_le_bytes().repeat(1600))
        .into();
    let expected = vec![
        frames.get(..3).unwrap().concat(),
        frames.get(3..6).unwrap().concat(),
    ];
    let (turns, _, calls) =
        replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames).await?;
    let text = if streaming && !fail_stream {
        "stream"
    } else {
        "batch"
    };
    assert_segment_wavs(&dir, &expected)?;
    assert_eq!(turns, [text, text]);
    assert_eq!(calls, 2);
    let batches = stt.batches.lock().unwrap();
    let streams = stt.streams.lock().unwrap();
    if streaming {
        assert_eq!(streams.get(..2).unwrap(), expected);
    } else {
        assert!(streams.is_empty());
    }
    if streaming && !fail_stream {
        assert!(batches.is_empty());
    } else {
        assert_eq!(*batches, expected);
    }
    Ok(())
}
fn assert_segment_wavs(dir: &std::path::Path, expected: &[Vec<u8>]) -> Result<(), ChannelError> {
    assert_eq!(std::fs::read_dir(dir)?.count(), expected.len());
    for (number, pcm) in (1..).zip(expected) {
        let wav = std::fs::read(dir.join(format!("05_post_vad_speech_{number:03}.wav")))?;
        assert_eq!(wav.get(44..), Some(pcm.as_slice()));
    }
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn two_local_turns_with_batch_stt() -> Result<(), ChannelError> {
    segmentation(false, false).await
}
#[tokio::test]
async fn two_local_turns_with_partial_only_streaming_stt() -> Result<(), ChannelError> {
    segmentation(true, false).await
}
#[tokio::test]
async fn a_failed_stream_retries_the_complete_local_utterance() -> Result<(), ChannelError> {
    segmentation(true, true).await
}

#[tokio::test]
async fn a_stream_that_reads_only_the_first_packet_retries_the_whole_utterance()
-> Result<(), ChannelError> {
    let stt = Arc::new(Recorder {
        streaming: true,
        early: true,
        ..Default::default()
    });
    let pipeline = AudioPipelineConfig {
        vad: Some(Arc::new(EnergyVadProvider::default())),
        ..Default::default()
    };
    let frames = vec![450i16.to_le_bytes().repeat(1600), vec![0; 16000]];
    let (turns, _, _) =
        replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames.clone()).await?;
    assert_eq!(turns, ["batch"]);
    assert_eq!(*stt.batches.lock().unwrap(), [frames.concat()]);
    Ok(())
}

struct Segments;
impl SttProvider for Segments {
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
        audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        let tail = TranscriptionResult {
            is_speech_end: true,
            is_final: false,
            ..TranscriptionResult::new("answer")
        };
        audio
            .try_collect::<Vec<_>>()
            .into_stream()
            .map_ok(move |_| {
                futures_util::stream::iter([Ok(TranscriptionResult::new("the")), Ok(tail.clone())])
            })
            .try_flatten()
            .boxed()
    }
}
#[tokio::test]
async fn local_speech_with_stable_and_terminal_words_keeps_both() -> Result<(), ChannelError> {
    let pipeline = AudioPipelineConfig {
        vad: Some(Arc::new(EnergyVadProvider::default())),
        ..Default::default()
    };
    let frames = vec![
        450i16.to_le_bytes().repeat(1600),
        vec![0; 16000],
        450i16.to_le_bytes().repeat(16000),
    ];
    let (turns, _, _) = replay_input(Arc::new(Segments), Some(pipeline), frames).await?;
    assert_eq!(turns, ["the answer"]);
    Ok(())
}

#[derive(Debug, Default)]
struct Detector {
    events: Mutex<VecDeque<VadEventType>>,
    calls: Mutex<Vec<Value>>,
}
impl VadProvider for Detector {
    fn name(&self) -> &'static str {
        "Scripted"
    }
    fn configure(&self, c: &VadConfig) -> Result<(), ChannelError> {
        self.calls
            .lock()
            .unwrap()
            .push(json!({"stage":"vad","call":"configure","config":{
                "silence_threshold_ms":c.silence_threshold_ms,"speech_pad_ms":c.speech_pad_ms,
                "min_speech_duration_ms":c.min_speech_duration_ms
            }}));
        Ok(())
    }
    fn reset(&self, stream: &str) {
        self.calls
            .lock()
            .unwrap()
            .push(json!({"stage":"vad","call":"reset","stream":stream}));
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        Ok(self.events.lock().unwrap().pop_front().map(|kind| {
            let mut e = VadEvent::new(kind);
            e.audio_bytes = Some(frame.data.clone());
            e
        }))
    }
}
#[tokio::test]
async fn a_detector_can_deliver_a_whole_utterance_without_onset() -> Result<(), ChannelError> {
    let detector = Detector::default();
    detector
        .events
        .lock()
        .unwrap()
        .push_back(VadEventType::SpeechEnd);
    let stt = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    let pipeline = AudioPipelineConfig {
        vad: Some(Arc::new(detector)),
        ..Default::default()
    };
    let frames = vec![vec![0, 2]];
    let (turns, _, _) =
        replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames.clone()).await?;
    assert_eq!(turns, ["batch"]);
    assert_eq!(*stt.batches.lock().unwrap(), frames);
    Ok(())
}
#[tokio::test]
async fn shared_local_speech_edges_and_pipeline_configuration() -> Result<(), ChannelError> {
    let edges: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/speech-edges-bracket-an-utterance.json"
    ))?;
    let config: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/the-pipeline-hands-its-vad-config-to-the-vad.json"
    ))?;
    let detector = Arc::new(Detector::default());
    for event in edges["steps"][0]["vad"].as_array().unwrap() {
        let kind = match event["type"].as_str() {
            Some("speech_start") => VadEventType::SpeechStart,
            Some("speech_end") => VadEventType::SpeechEnd,
            _ => return Err("unknown scenario event".into()),
        };
        detector.events.lock().unwrap().push_back(kind);
    }
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let channel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                vad: Some(Arc::<Detector>::clone(&detector)),
                vad_config: Some(VadConfig {
                    silence_threshold_ms: serde_json::from_value(
                        config["steps"][0]["vad_config"]["silence_threshold_ms"].clone(),
                    )?,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let order = Arc::new(Mutex::new(Vec::new()));
    let began = Arc::clone(&order);
    let ended = Arc::clone(&order);
    let hooks = HookOptions {
        execution: HookExecution::Async,
        ..Default::default()
    };
    kit.hook(
        HookTrigger::OnSpeechStart,
        move |e: SpeechBoundary<true>, _: RoomContext| {
            assert_eq!(e.0.participant_id.as_str(), "alice");
            began.lock().unwrap().push("began");
            async {}
        },
        hooks.clone(),
    )?;
    kit.hook(
        HookTrigger::OnSpeechEnd,
        move |e: SpeechBoundary<false>, _: RoomContext| {
            assert_eq!(e.0.participant_id.as_str(), "alice");
            ended.lock().unwrap().push("ended");
            async {}
        },
        hooks,
    )?;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        config["steps"][0]["session_ids"]["alice"]
            .as_str()
            .unwrap()
            .into(),
        room.clone(),
        ParticipantId::new("alice")?,
        id,
        VoiceSessionOptions::default(),
    ));
    let input = channel.bind_session(session, &room, binding)?;
    assert_eq!(
        json!(*detector.calls.lock().unwrap()),
        config["steps"][1]["expect"]["result"]["stages"]
    );
    for frame in edges["steps"][1]["frames"].as_array().unwrap() {
        input
            .feed_audio(AudioChunk::new(
                STANDARD.decode(frame.as_str().unwrap())?.into(),
            ))
            .await?;
    }
    input.finish_input();
    tokio::time::timeout(Duration::from_secs(4), input.wait()).await??;
    assert_eq!(json!(*order.lock().unwrap()), edges["expect"]["hook_order"]);
    kit.close().await?;
    Ok(())
}

#[path = "denoiser.rs"]
mod denoiser;

#[derive(Debug, Default)]
struct WaitForSecond(Mutex<Vec<roomkit::voice::pipeline::TurnContext>>);
impl roomkit::voice::pipeline::TurnDetector for WaitForSecond {
    fn name(&self) -> &'static str {
        "test endpoint"
    }
    fn evaluate(
        &self,
        context: &roomkit::voice::pipeline::TurnContext,
    ) -> Result<roomkit::voice::pipeline::TurnDecision, ChannelError> {
        self.0.lock().unwrap().push(context.clone());
        Ok(roomkit::voice::pipeline::TurnDecision::new(
            context.conversation_history.len() == 2,
        ))
    }
}

#[tokio::test]
async fn a_pause_joins_streamed_segments_and_the_model_receives_one_turn()
-> Result<(), ChannelError> {
    let detector = Arc::new(WaitForSecond::default());
    let pipeline = AudioPipelineConfig {
        turn_detector: Some(Arc::<WaitForSecond>::clone(&detector)),
        vad: Some(Arc::new(EnergyVadProvider::default())),
        vad_config: Some(VadConfig {
            silence_threshold_ms: Some(100),
            ..Default::default()
        }),
        ..Default::default()
    };
    let stt = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    let frames = [500i16, 0, 800, 0]
        .map(|v| v.to_le_bytes().repeat(1600))
        .to_vec();
    let (turns, _, calls) = replay_input(stt, Some(pipeline), frames).await?;
    assert_eq!(turns, ["stream stream"]);
    assert_eq!(calls, 1);
    let judged = detector.0.lock().unwrap();
    let last = judged.last().unwrap();
    assert_eq!(last.conversation_history.len(), 2);
    assert_eq!(last.audio_bytes.as_ref().unwrap().len(), 4 * 3200);
    Ok(())
}

#[tokio::test]
async fn an_incomplete_local_turn_is_released_in_silence() -> Result<(), ChannelError> {
    let pipeline = AudioPipelineConfig {
        turn_detector: Some(Arc::new(WaitForSecond::default())),
        turn_incomplete_wait_ms: 20.0,
        vad: Some(Arc::new(EnergyVadProvider::default())),
        ..Default::default()
    };
    let frames = vec![500i16.to_le_bytes().repeat(1600), vec![0; 16_000]];
    let (turns, _, calls) =
        replay_input(Arc::new(Recorder::default()), Some(pipeline), frames).await?;
    assert_eq!(turns, ["batch"]);
    assert_eq!(calls, 1);
    Ok(())
}

#[path = "agc.rs"]
mod agc;

// Python: tests/test_telemetry.py::test_a_bound_sessions_segments_hang_under_its_voice_session
// Python: tests/voice/test_inbound_offload.py::test_the_frame_to_stt_path_runs_through_the_pool
#[tokio::test]
async fn offloaded_segments_keep_their_session_parent_and_capture_order() -> Result<(), ChannelError>
{
    use roomkit::telemetry::{MockTelemetryProvider, SpanKind};
    let telemetry = Arc::new(MockTelemetryProvider::default());
    let pipeline = AudioPipelineConfig {
        telemetry: Some(Arc::<MockTelemetryProvider>::clone(&telemetry)),
        inbound_dsp_threads: Some(1),
        vad: Some(Arc::new(EnergyVadProvider::default())),
        vad_config: Some(VadConfig {
            silence_threshold_ms: Some(100),
            speech_pad_ms: Some(200),
            ..Default::default()
        }),
        ..Default::default()
    };
    let stt = Arc::new(Recorder::default());
    let frames = [0_i16, 450, 0, 0, 900, 0].map(|x| x.to_le_bytes().repeat(1600));
    let expected = vec![frames[..3].concat(), frames[3..].concat()];
    let (turns, _, _) =
        replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames.into()).await?;
    assert_eq!(turns, ["batch", "batch"]);
    assert_eq!(*stt.batches.lock().unwrap(), expected);
    let roots = telemetry.get_spans(SpanKind::VoiceSession);
    let segments = telemetry.get_spans(SpanKind::PipelineSpeechSegment);
    assert_eq!(roots.len(), 1);
    assert_eq!(segments.len(), 2);
    for segment in segments {
        assert_eq!(segment.parent_id.as_ref(), Some(&roots[0].id));
        assert_eq!(segment.session_id, roots[0].session_id);
    }
    assert_eq!(telemetry.get_active_spans().len(), 0);
    Ok(())
}
