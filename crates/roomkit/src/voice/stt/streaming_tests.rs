//! Same observable contract as `tests/test_streaming_stt.py`.
use super::*;
use crate::{VoiceChannel, VoiceChannelOptions, model::ChannelId};
use bytes::Bytes;
use futures_util::{TryStreamExt, stream};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::mpsc;

#[derive(Default)]
struct Decoder {
    calls: AtomicUsize,
    closed: AtomicUsize,
    warmed: AtomicUsize,
}

impl SttProvider for Decoder {
    fn supports_language_override(&self) -> bool {
        true
    }
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let SttAudio::Chunk(chunk) = audio else {
                return Err("expected PCM".into());
            };
            assert_eq!(chunk.format, "pcm");
            assert_eq!((chunk.sample_rate, chunk.channels), (8000, 2));
            assert_eq!(chunk.timestamp_ms, Some(17));
            assert_eq!(language, Some("fr"));
            let mut result = TranscriptionResult::new(chunk.data.len().to_string());
            result.confidence = Some(0.5);
            result.language = chunk.is_final.then(|| "fr-CA".into());
            Ok(result)
        })
    }
    fn close(&self) -> VoiceFuture<'_> {
        self.closed.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
    fn warmup(&self) -> VoiceFuture<'_> {
        self.warmed.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
}

fn block() -> AudioChunk {
    AudioChunk {
        data: Bytes::from(vec![1; 3200]),
        sample_rate: 8000,
        channels: 2,
        format: "pcm".into(),
        timestamp_ms: Some(17),
        is_final: false,
    }
}

fn input() -> (
    mpsc::Sender<AudioChunk>,
    BoxStream<'static, Result<AudioChunk, ChannelError>>,
) {
    let (tx, rx) = mpsc::channel(16);
    (
        tx,
        stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|c| (Ok(c), rx)) },
        )
        .boxed(),
    )
}

#[tokio::test]
async fn growing_prefixes_then_a_full_final() -> Result<(), ChannelError> {
    let decoder = Arc::new(Decoder::default());
    let config = StreamingSttConfig {
        interval_ms: 200,
        ..Default::default()
    };
    let stt = StreamingSttAdapter::new(
        Arc::<Decoder>::clone(&decoder),
        StreamingSttAdapterOptions {
            config: Some(config),
            ..Default::default()
        },
    )?;
    assert!(
        stt.supports_streaming() && stt.requires_stream_end() && stt.supports_language_override()
    );
    let (tx, audio) = input();
    let mut results = stt.transcribe_stream(audio, Some("fr"));
    for text in ["6400", "12800"] {
        tx.send(block()).await?;
        assert!(futures_util::poll!(results.next()).is_pending());
        tx.send(block()).await?;
        let words = results.try_next().await?.unwrap();
        assert!(!words.is_final && words.language.is_none());
        assert_eq!(words.text, text);
    }
    tx.send(AudioChunk {
        is_final: true,
        ..AudioChunk::new(Bytes::new())
    })
    .await?;
    let words = results.try_next().await?.unwrap();
    assert!(words.is_final);
    assert_eq!(words.text, "12800");
    assert_eq!(words.language.as_deref(), Some("fr-CA"));
    assert_eq!(words.confidence, Some(0.5));
    assert!(results.next().await.is_none());
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 3);
    Ok(())
}

struct Native;
impl SttProvider for Native {
    fn supports_streaming(&self) -> bool {
        true
    }
    fn supports_language_override(&self) -> bool {
        true
    }
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async { Err("no batch pass on preview".into()) })
    }
    fn transcribe_stream<'a>(
        &'a self,
        audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        language: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        assert_eq!(language, Some("fr"));
        audio
            .map_ok(|_| TranscriptionResult {
                is_speech_end: true,
                ..TranscriptionResult::new("preview")
            })
            .take(2)
            .chain(stream::once(async { Err("preview failed".into()) }))
            .boxed()
    }
}

#[tokio::test]
async fn native_finals_are_provisional_and_a_preview_failure_leaves_the_full_recording()
-> Result<(), ChannelError> {
    let decoder = Arc::new(Decoder::default());
    let stt = StreamingSttAdapter::new(
        Arc::<Decoder>::clone(&decoder),
        StreamingSttAdapterOptions {
            preview: Some(Arc::new(Native)),
            ..Default::default()
        },
    )?;
    let (tx, audio) = input();
    let mut results = stt.transcribe_stream(audio, Some("fr"));
    tx.send(block()).await?;
    let partial = results.try_next().await?.unwrap();
    assert_eq!(partial.text, "preview");
    assert!(!partial.is_final && !partial.is_speech_end);
    tx.send(block()).await?;
    assert!(futures_util::poll!(results.next()).is_pending());
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 0);
    tx.send(AudioChunk {
        is_final: true,
        ..block()
    })
    .await?;
    let words = results.try_next().await?.unwrap();
    assert_eq!(words.text, "9600");
    assert!(words.is_final);
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn invalid_input_fails_without_a_final_and_drop_cancels_capture() -> Result<(), ChannelError>
{
    let decoder = Arc::new(Decoder::default());
    let cfg = StreamingSttConfig {
        interval_ms: 200,
        max_segment_ms: 150,
    };
    let stt = StreamingSttAdapter::new(
        Arc::<Decoder>::clone(&decoder),
        StreamingSttAdapterOptions {
            config: Some(cfg),
            ..Default::default()
        },
    )?;
    for tail in [
        Err("input failed".into()),
        Ok(block()),
        Ok(AudioChunk {
            format: "opus".into(),
            ..block()
        }),
        Ok(AudioChunk {
            sample_rate: 16000,
            ..block()
        }),
        Ok(AudioChunk {
            channels: 1,
            ..block()
        }),
        Ok(AudioChunk {
            data: Bytes::from_static(b"x"),
            ..block()
        }),
    ] {
        let input = stream::iter([Ok(block()), tail]).boxed();
        let mut results = stt.transcribe_stream(input, Some("fr"));
        assert!(results.try_next().await.is_err());
        assert!(results.next().await.is_none());
    }
    let (tx, audio) = input();
    let mut results = stt.transcribe_stream(audio, Some("fr"));
    tx.send(block()).await?;
    assert!(futures_util::poll!(results.next()).is_pending());
    drop(results);
    assert!(tx.is_closed());
    assert!(
        stt.transcribe_stream(stream::empty().boxed(), None)
            .next()
            .await
            .is_none()
    );
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn settings_lifecycle_and_vad_requirement() -> Result<(), ChannelError> {
    let decoder = Arc::new(Decoder::default());
    let cfg = StreamingSttConfig::default();
    assert_eq!((cfg.interval_ms, cfg.max_segment_ms), (600, 30_000));
    assert!(
        StreamingSttAdapter::new(
            Arc::<Decoder>::clone(&decoder),
            StreamingSttAdapterOptions {
                preview: Some(Arc::new(Decoder::default())),
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(
        StreamingSttAdapter::new(
            Arc::<Decoder>::clone(&decoder),
            StreamingSttAdapterOptions {
                config: Some(StreamingSttConfig {
                    interval_ms: 0,
                    ..cfg
                }),
                ..Default::default()
            }
        )
        .is_err()
    );
    let stt = Arc::new(StreamingSttAdapter::new(
        Arc::<Decoder>::clone(&decoder),
        StreamingSttAdapterOptions::default(),
    )?);
    let opts = VoiceChannelOptions {
        stt: Some(Arc::<StreamingSttAdapter>::clone(&stt)),
        ..Default::default()
    };
    assert!(
        VoiceChannel::<crate::InMemoryStore>::new(ChannelId::new("voice")?, opts)
            .unwrap_err()
            .to_string()
            .contains("local VAD")
    );
    stt.warmup().await?;
    stt.close().await?;
    stt.close().await?;
    assert_eq!(decoder.closed.load(Ordering::Relaxed), 1);
    assert_eq!(decoder.warmed.load(Ordering::Relaxed), 1);
    Ok(())
}

#[derive(Default)]
struct SlowDecoder {
    release: tokio::sync::Notify,
    busy: tokio::sync::Mutex<()>,
}

impl SttProvider for SlowDecoder {
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let _busy = self.busy.try_lock().map_err(|_| "overlapping passes")?;
            let SttAudio::Chunk(chunk) = audio else {
                return Err("expected PCM".into());
            };
            match (chunk.is_final, chunk.data.len()) {
                (false, 3200) => self.release.notified().await,
                (false, 19200) => std::future::pending::<()>().await,
                (true, 22400) => {}
                _ => return Err("unexpected prefix".into()),
            }
            Ok(TranscriptionResult::new(chunk.data.len().to_string()))
        })
    }
}

#[tokio::test]
async fn a_slow_preview_skips_stale_prefixes_and_releases_the_decoder_at_eof()
-> Result<(), ChannelError> {
    let decoder = Arc::new(SlowDecoder::default());
    let stt = StreamingSttAdapter::new(
        Arc::<SlowDecoder>::clone(&decoder),
        StreamingSttAdapterOptions {
            config: Some(StreamingSttConfig {
                interval_ms: 100,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    let (tx, audio) = input();
    let mut results = stt.transcribe_stream(audio, None);
    tx.send(block()).await?;
    assert!(futures_util::poll!(results.next()).is_pending());
    assert!(decoder.busy.try_lock().is_err());
    for _ in 0..5 {
        tx.send(block()).await?;
    }
    decoder.release.notify_one();
    assert_eq!(results.try_next().await?.unwrap().text, "3200");
    assert!(futures_util::poll!(results.next()).is_pending());
    assert!(decoder.busy.try_lock().is_err());
    tx.send(block()).await?;
    drop(tx);
    let result = results.try_next().await?.unwrap();
    assert!(result.is_final);
    assert_eq!(result.text, "22400");
    Ok(())
}

#[tokio::test]
async fn cutting_a_preview_drains_one_decode_but_cancellation_drops_it() -> Result<(), ChannelError>
{
    let decoder = Arc::new(SlowDecoder::default());
    let stt = StreamingSttAdapter::new(
        Arc::<SlowDecoder>::clone(&decoder),
        StreamingSttAdapterOptions {
            config: Some(StreamingSttConfig {
                interval_ms: 100,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    for cancelled in [false, true] {
        let (tx, audio) = input();
        let cut = stream::once(async { Err("VAD stopped STT previews".into()) });
        let mut results = stt.transcribe_stream(audio.chain(cut).boxed(), None);
        tx.send(block()).await?;
        assert!(futures_util::poll!(results.next()).is_pending());
        tx.send(block()).await?;
        drop(tx);
        assert!(futures_util::poll!(results.next()).is_pending());
        assert!(decoder.busy.try_lock().is_err());
        if !cancelled {
            decoder.release.notify_one();
            assert!(results.try_next().await.is_err());
        }
        drop(results);
        assert!(decoder.busy.try_lock().is_ok());
    }
    Ok(())
}

#[tokio::test]
async fn the_preview_buffer_limit_does_not_truncate_the_vad_frame() -> Result<(), ChannelError> {
    struct Complete;
    impl SttProvider for Complete {
        fn transcribe<'a>(
            &'a self,
            audio: SttAudio,
            _: Option<&'a str>,
        ) -> VoiceFuture<'a, TranscriptionResult> {
            Box::pin(async move {
                let SttAudio::Frame(frame) = audio else {
                    return Err("expected the VAD segment".into());
                };
                Ok(TranscriptionResult::new(frame.data.len().to_string()))
            })
        }
    }
    let stt = StreamingSttAdapter::new(
        Arc::new(Complete),
        StreamingSttAdapterOptions {
            config: Some(StreamingSttConfig {
                interval_ms: 200,
                max_segment_ms: 150,
            }),
            ..Default::default()
        },
    )?;
    let frame = AudioFrame::new(
        Bytes::from(vec![0; 6400]),
        crate::voice::AudioFrameOptions::default(),
    )?;
    let result = stt.transcribe(SttAudio::Frame(frame), None).await?;
    assert_eq!(result.text, "6400");
    Ok(())
}
