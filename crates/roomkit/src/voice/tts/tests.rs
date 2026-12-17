use super::*;
use futures_util::TryStreamExt;
use serde_json::Value;

const CATALOG_CASE: &str = include_str!(
    "../../../../../conformance/scenarios/voice/a-tts-without-a-voices-endpoint-lists-its-curated-catalog.json"
);
struct Batch;
impl TtsProvider for Batch {
    fn available_voices() -> Vec<VoiceInfo> {
        let case: Value = serde_json::from_str(CATALOG_CASE).unwrap();
        serde_json::from_value(case["steps"][0]["tts"]["voices"].clone()).unwrap()
    }
    fn synthesize<'a>(
        &'a self,
        text: &'a str,
        _voice: Option<&'a str>,
    ) -> VoiceFuture<'a, AudioContent> {
        Box::pin(async move {
            let mut audio = AudioContent::new("data:audio/pcm;base64,AAA=")?;
            audio.transcript = Some(text.into());
            Ok(audio)
        })
    }
}

// Python: TTSProvider.list_voices. Exercise the provider directly with the RFC catalog and assertions.
#[tokio::test]
async fn a_provider_filters_its_curated_catalog() {
    let case: Value = serde_json::from_str(CATALOG_CASE).unwrap();
    let steps = case["steps"].as_array().unwrap();
    let provider: &dyn TtsProvider = &Batch;
    assert_eq!(Batch::available_voices().len(), 4);
    let matching = provider
        .list_voices(Some("FR"), Some("female"), Some("warM"))
        .await
        .unwrap();
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].id, "claire");
    let english = provider.list_voices(Some("en"), None, None).await.unwrap();
    assert_eq!(
        english.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        ["ava"]
    );
    let calm = provider
        .list_voices(None, None, Some("narrator"))
        .await
        .unwrap();
    assert_eq!(
        calm.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        ["louis"]
    );
    for step in &steps[1..] {
        let actual = provider
            .list_voices(
                step["language"].as_str(),
                step["gender"].as_str(),
                step["query"].as_str(),
            )
            .await
            .unwrap();
        let expected = step["expect"]["result"]["voices"].as_array().unwrap();
        assert_eq!(actual.len(), expected.len());
        for (voice, fields) in actual.iter().zip(expected) {
            let observed = serde_json::to_value(voice).unwrap();
            for (name, value) in fields.as_object().unwrap() {
                assert_eq!(&observed[name], value);
            }
        }
    }
}

// Python: TTSProvider.synthesize_stream and synthesize_stream_input.
#[tokio::test]
async fn a_batch_provider_returns_a_clip_and_refuses_both_streaming_modes() {
    let provider: &dyn TtsProvider = &Batch;
    assert_eq!(
        provider
            .synthesize("Bonjour", None)
            .await
            .unwrap()
            .transcript
            .as_deref(),
        Some("Bonjour")
    );
    assert!(!provider.supports_streaming_input());
    assert_eq!(provider.context_level(), TtsContextLevel::None);
    assert_eq!(provider.default_voice(), None);
    let mut chunks = provider.synthesize_stream("Bonjour", None, None);
    let refused = chunks.try_next().await.unwrap_err();
    assert_eq!(
        refused
            .downcast_ref::<crate::ClassedError>()
            .unwrap()
            .class(),
        "NotImplementedError"
    );
    assert!(chunks.try_next().await.unwrap().is_none());
    let mut chunks = provider.synthesize_stream_input(Box::pin(stream::empty()), None, None);
    let refused = chunks.try_next().await.unwrap_err();
    assert_eq!(
        refused
            .downcast_ref::<crate::ClassedError>()
            .unwrap()
            .class(),
        "NotImplementedError"
    );
}

#[tokio::test]
async fn scripted_dialogue_is_opt_in_and_context_levels_use_the_rfc_names() {
    let provider = Batch;
    assert_eq!(provider.max_dialogue_speakers(), 0);
    assert!(!provider.supports_dialogue_streaming());
    let turns = [DialogueTurn::new("Alex", "Bonjour")];
    let err = provider
        .synthesize_dialogue(&turns, &std::collections::BTreeMap::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("does not synthesize dialogue"));
    assert_eq!(
        serde_json::to_string(&TtsContextLevel::SelfOnly).unwrap(),
        r#""self""#
    );
}

#[test]
fn dialogue_validation_preserves_the_error_class() {
    let turns = [DialogueTurn::new("alex", "Hello")];
    let voices = std::collections::BTreeMap::new();
    for error in [
        check_dialogue(&[], &voices, 1, "test").unwrap_err(),
        check_dialogue(&turns, &voices, 1, "test").unwrap_err(),
    ] {
        assert_eq!(
            error.downcast_ref::<crate::ClassedError>().unwrap().class(),
            "ValueError"
        );
    }
}

#[test]
fn dialogue_follows_first_appearance_and_keeps_every_line() {
    let turns = [
        DialogueTurn::new("Z", "One"),
        DialogueTurn::new("A", "Two"),
        DialogueTurn::new("Z", "Three"),
    ];
    let voices = [("A".into(), "a".into()), ("Z".into(), "z".into())].into();
    assert_eq!(
        check_dialogue(&turns, &voices, 2, "test").unwrap(),
        ["Z", "A"]
    );
    assert_eq!(dialogue_transcript(&turns), "Z: One\nA: Two\nZ: Three");
}

mod adapted {
    use super::*;
    use futures_util::StreamExt;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct Engine {
        calls: AtomicUsize,
        dropped: AtomicUsize,
        change_rate: bool,
    }

    struct Guard<'a>(&'a AtomicUsize);
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl TtsProvider for Engine {
        fn synthesize<'a>(
            &'a self,
            _: &'a str,
            _: Option<&'a str>,
        ) -> VoiceFuture<'a, AudioContent> {
            Box::pin(async { Err("unexpected replay".into()) })
        }
        fn synthesize_stream<'a>(
            &'a self,
            text: &'a str,
            voice: Option<&'a str>,
            context: Option<&'a TtsContext>,
        ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(text, ["One.", "Two."][call]);
            assert_eq!(voice, Some("fr"));
            assert_eq!(context.unwrap().next_turn_id, "turn");
            let guard = Guard(&self.dropped);
            let rate = if self.change_rate && call == 1 {
                16000
            } else {
                24000
            };
            stream::iter([Ok(AudioChunk {
                sample_rate: rate,
                is_final: true,
                ..AudioChunk::new(bytes::Bytes::from_static(b"ab"))
            })])
            .inspect(move |_| {
                let _ = &guard;
            })
            .boxed()
        }
    }

    fn render<'a>(
        adapter: &'a StreamingTtsAdapter,
        context: &'a TtsContext,
    ) -> BoxStream<'a, Result<AudioChunk, ChannelError>> {
        let input = stream::iter([" One. ", "  ", "Two."].map(|s| Ok(s.to_owned()))).boxed();
        adapter.synthesize_stream_input(input, Some("fr"), Some(context))
    }

    fn snapshot() -> TtsContext {
        TtsContext {
            context_id: "id".into(),
            turns: vec![],
            next_turn_id: "turn".into(),
        }
    }

    #[tokio::test]
    async fn cut_drops_active_audio_without_starting_the_next_sentence() {
        let engine = Arc::new(Engine::default());
        let adapter = StreamingTtsAdapter::new(Arc::<Engine>::clone(&engine)).unwrap();
        let context = snapshot();
        let mut chunks = render(&adapter, &context);
        let first = chunks.try_next().await.unwrap().unwrap();
        assert_eq!(&first.data[..], b"ab");
        assert!(!first.is_final);
        assert_eq!(engine.dropped.load(Ordering::Relaxed), 0);
        drop(chunks);
        assert_eq!(engine.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(engine.calls.load(Ordering::Relaxed), 1);
        assert!(StreamingTtsAdapter::new(Arc::new(adapter)).is_err());
    }

    #[tokio::test]
    async fn only_the_reply_ends_the_stream_and_its_format_is_constant() {
        for change_rate in [false, true] {
            let engine = Arc::new(Engine {
                change_rate,
                ..Engine::default()
            });
            let adapter = StreamingTtsAdapter::new(Arc::<Engine>::clone(&engine)).unwrap();
            let result = render(&adapter, &snapshot()).try_collect::<Vec<_>>().await;
            assert_eq!(engine.calls.load(Ordering::Relaxed), 2);
            if change_rate {
                assert!(result.is_err());
                continue;
            }
            let audio = result.unwrap();
            assert_eq!(audio.len(), 3);
            assert!(audio.iter().all(|a| a.sample_rate == 24000));
            assert!(!audio[0].is_final && !audio[1].is_final);
            assert!(audio[2].is_final && audio[2].data.is_empty());
        }
    }

    struct Clip(&'static str);
    impl TtsProvider for Clip {
        fn supports_sentence_synthesis(&self) -> bool {
            true
        }
        fn synthesize<'a>(
            &'a self,
            _: &'a str,
            _: Option<&'a str>,
        ) -> VoiceFuture<'a, AudioContent> {
            Box::pin(async { Ok(AudioContent::new(self.0)?) })
        }
    }

    #[tokio::test]
    async fn clips_require_inline_pcm16_wav() {
        for url in [
            "https://example.invalid/file.wav",
            "data:audio/ogg;base64,AA==",
            "data:audio/wav;base64,!?",
            "data:audio/wav;base64,AQID",
        ] {
            assert!(
                Clip(url)
                    .synthesize_stream("one", None, None)
                    .try_next()
                    .await
                    .is_err()
            );
        }
    }
}
