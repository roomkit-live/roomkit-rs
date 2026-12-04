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
        dialogue::check(&[], &voices, 1, "test").unwrap_err(),
        dialogue::check(&turns, &voices, 1, "test").unwrap_err(),
    ] {
        assert_eq!(
            error.downcast_ref::<crate::ClassedError>().unwrap().class(),
            "ValueError"
        );
    }
}
