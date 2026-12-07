//! A duplex recognizer can return an endpoint while awaiting the next microphone frame.
use super::*;

struct DuplexStt {
    entered: Arc<tokio::sync::Notify>,
    release: std::sync::mpsc::Sender<()>,
}
impl SttProvider for DuplexStt {
    fn keeps_stream_across_turns(&self) -> bool {
        true
    }
    fn supports_speech_end(&self) -> bool {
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
        audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        futures_util::stream::unfold((audio, 0), move |(mut audio, index)| async move {
            let text = match index {
                0 => {
                    audio.next().await?.unwrap();
                    tokio::select! {
                        () = self.entered.notified() => {},
                        _ = audio.next() => panic!("second frame must still be in inference"),
                    }
                    "one"
                }
                1 => {
                    self.release.send(()).unwrap();
                    audio.next().await?.unwrap();
                    "two"
                }
                _ => return None,
            };
            let mut words = TranscriptionResult::new(text);
            words.is_speech_end = true;
            Some((Ok(words), (audio, index + 1)))
        })
        .boxed()
    }
}

#[derive(Debug)]
struct SlowDiarizer {
    entered: Arc<tokio::sync::Notify>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl DiarizationProvider for SlowDiarizer {
    fn name(&self) -> &'static str {
        "two speakers"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        _: &str,
    ) -> Result<Option<DiarizationResult>, ChannelError> {
        let label = if frame.data.len() == 2 {
            "A"
        } else {
            self.entered.notify_one();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3))?;
            "B"
        };
        Ok(Some(DiarizationResult {
            speaker_id: Some(label.into()),
            confidence: 0.9,
            is_new_speaker: true,
        }))
    }
}

#[tokio::test]
async fn an_endpoint_only_counts_frames_delivered_to_its_recognizer() -> Result<(), ChannelError> {
    let entered = Arc::new(tokio::sync::Notify::new());
    let (send, receive) = std::sync::mpsc::channel();
    let options = VoiceChannelOptions {
        stt: Some(Arc::new(DuplexStt {
            entered: Arc::clone(&entered),
            release: send,
        })),
        pipeline: Some(AudioPipelineConfig {
            diarization: Some(Arc::new(SlowDiarizer {
                entered,
                release: Mutex::new(receive),
            })),
            ..Default::default()
        }),
        pipeline_speakers: true,
        ..Default::default()
    };
    let fixture = json!({
        "steps":[{"frames":[STANDARD.encode([0;2]),STANDARD.encode([0;32])]}],
        "expect":{"timeline":{"r1":[
            {"content":{"body":"one"},"metadata":{"speaker_label":"A"}},
            {"content":{"body":"two"},"metadata":{"speaker_label":"B"}}
        ]}}
    });
    check_timeline(&fixture, options).await
}
