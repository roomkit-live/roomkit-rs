use super::*;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct BatchRecognizer(AtomicUsize);

impl SttProvider for BatchRecognizer {
    fn transcribe<'a>(
        &'a self,
        _audio: SttAudio,
        _language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Err("recognition failed".into()) })
    }
}

#[tokio::test]
async fn a_source_failure_discards_the_partial_batch() {
    let provider = BatchRecognizer::default();
    let audio = stream::iter([
        Ok(AudioChunk::new(Bytes::new())),
        Err("capture stopped".into()),
    ])
    .boxed();
    let mut results = provider.transcribe_stream(audio, None);
    assert_eq!(
        results.next().await.unwrap().unwrap_err().to_string(),
        "capture stopped"
    );
    assert!(results.next().await.is_none());
    assert_eq!(provider.0.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn the_recognizers_error_reaches_the_stream_once() {
    let provider = BatchRecognizer::default();
    let mut results = provider.transcribe_stream(stream::empty().boxed(), None);
    assert_eq!(
        results.next().await.unwrap().unwrap_err().to_string(),
        "recognition failed"
    );
    assert!(results.next().await.is_none());
    assert_eq!(provider.0.load(Ordering::Relaxed), 1);
}

// Python: tests/voice/test_speaker_segments.py::TestProviderDefault
#[test]
fn a_batch_recognizer_claims_no_optional_capability() {
    let provider = BatchRecognizer::default();
    assert_eq!(provider.name(), "BatchRecognizer");
    assert!(!provider.supports_streaming());
    assert!(!provider.supports_language_override());
    assert!(!provider.supports_diarization());
    assert!(!provider.keeps_stream_across_turns());
}

struct InspectBatch(Vec<u8>, u32);

impl SttProvider for InspectBatch {
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let SttAudio::Chunk(chunk) = audio else {
                return Err("expected a chunk".into());
            };
            assert_eq!(&chunk.data[..], self.0);
            assert_eq!(chunk.sample_rate, self.1);
            assert_eq!(language, Some("fr"));
            let mut reply = TranscriptionResult::new("hello");
            reply.is_final = false;
            reply.confidence = Some(0.9);
            reply.language = Some("en".into());
            reply.is_speech_start = true;
            reply
                .segments
                .push(SpeakerSegment::new(Some("A".into()), "hello"));
            Ok(reply)
        })
    }
}

#[tokio::test]
async fn batch_fallback_joins_the_audio_and_yields_one_final_text_result() {
    for (blocks, bytes, rate) in [
        (vec![], vec![], 16_000),
        (vec![vec![1, 2], vec![3, 4]], vec![1, 2, 3, 4], 24_000),
    ] {
        let provider = InspectBatch(bytes, rate);
        let audio = stream::iter(blocks.into_iter().enumerate().map(|(i, data)| {
            let mut chunk = AudioChunk::new(data.into());
            chunk.sample_rate = if i == 0 { 24_000 } else { 48_000 };
            Ok(chunk)
        }))
        .boxed();
        let mut results = provider.transcribe_stream(audio, Some("fr"));
        let mut expected = TranscriptionResult::new("hello");
        expected.confidence = Some(0.9);
        expected.language = Some("en".into());
        assert_eq!(results.next().await.unwrap().unwrap(), expected);
        assert!(results.next().await.is_none());
    }
}

#[test]
fn final_words_do_not_imply_an_end_of_speech() {
    let result = TranscriptionResult::new("one segment");
    assert!(result.is_final);
    assert!(!result.is_speech_end);
}
