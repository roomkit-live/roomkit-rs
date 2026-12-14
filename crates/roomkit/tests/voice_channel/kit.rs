//! Python: `tests/test_voice.py::TestRoomKitVoiceIntegration`.
use super::*;
use roomkit::{ClassedError, RoomKitOptions, SynthesizeOptions, voice::VoiceBackend};

struct FileSpeech;

impl SttProvider for FileSpeech {
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let SttAudio::Content(content) = audio else {
                return Err("expected the original file".into());
            };
            assert_eq!(content.url, "https://example.com/audio.wav");
            assert_eq!(language, None);
            let mut result = TranscriptionResult::new("Transcribed text");
            result.language = Some("en".into());
            Ok(result)
        })
    }
}

impl TtsProvider for FileSpeech {
    fn synthesize<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> VoiceFuture<'a, AudioContent> {
        Box::pin(async move {
            if text.is_empty() {
                return Err("empty script".into());
            }
            let mut audio = AudioContent::new("data:audio/wav;base64,bWFyaw==")?;
            audio.mime_type = "audio/wav".into();
            audio.transcript = Some(format!("{}: {text}", voice.unwrap_or("default")));
            Ok(audio)
        })
    }
}

// test_{stt,tts,voice}_property, test_transcribe_uses_stt_provider,
// test_synthesize_uses_tts_provider and test_synthesize_with_voice.
#[tokio::test]
async fn kit_forwards_the_file_and_voice_without_reencoding() -> Result<(), ChannelError> {
    let stt: Arc<dyn SttProvider> = Arc::new(FileSpeech);
    let tts: Arc<dyn TtsProvider> = Arc::new(FileSpeech);
    let transport = Arc::new(MockRealtimeTransport::new());
    let voice: Arc<dyn VoiceBackend> = Arc::<MockRealtimeTransport>::clone(&transport);
    let kit = RoomKit::new(RoomKitOptions {
        stt: Some(Arc::clone(&stt)),
        tts: Some(Arc::clone(&tts)),
        voice: Some(Arc::clone(&voice)),
        ..Default::default()
    });
    assert!(Arc::ptr_eq(kit.stt().unwrap(), &stt));
    assert!(Arc::ptr_eq(kit.tts().unwrap(), &tts));
    assert!(Arc::ptr_eq(kit.voice().unwrap(), &voice));
    let audio = AudioContent::new("https://example.com/audio.wav")?;
    let result = kit.transcribe(audio).await?;
    assert_eq!(result.text, "Transcribed text");
    assert_eq!(result.language.as_deref(), Some("en"));
    for voice in [None, Some("custom-voice")] {
        let options = SynthesizeOptions {
            voice: voice.map(str::to_owned),
        };
        assert_eq!(
            kit.synthesize("Hello", options).await?,
            tts.synthesize("Hello", voice).await?
        );
    }
    let failure = kit
        .synthesize("", SynthesizeOptions::default())
        .await
        .unwrap_err();
    assert_eq!(failure.to_string(), "empty script");
    kit.close().await?;
    kit.close().await?;
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|c| c.method == "close")
            .count(),
        1
    );
    Ok(())
}

// test_{properties,voice_property}_none_when_not_configured,
// test_transcribe_without_stt_raises and test_synthesize_without_tts_raises.
#[tokio::test]
async fn missing_file_providers_keep_the_configuration_error() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    assert!(kit.stt().is_none() && kit.tts().is_none() && kit.voice().is_none());
    let audio = AudioContent::new("https://example.com/audio.wav")?;
    for (error, kind) in [
        (kit.transcribe(audio).await.unwrap_err(), "STT"),
        (
            kit.synthesize("Hello", SynthesizeOptions::default())
                .await
                .unwrap_err(),
            "TTS",
        ),
    ] {
        assert_eq!(
            error.downcast_ref::<ClassedError>().unwrap().class(),
            "VoiceNotConfiguredError"
        );
        assert_eq!(error.to_string(), format!("No {kind} provider configured"));
    }
    kit.close().await?;
    Ok(())
}

struct BrokenClose;

impl VoiceBackend for BrokenClose {
    fn name(&self) -> &'static str {
        "test"
    }
    fn send_audio<'a>(
        &'a self,
        _: &'a VoiceSession,
        _: roomkit::voice::VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        unreachable!()
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        unreachable!()
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Err("transport close failed".into()) })
    }
}

#[tokio::test]
async fn all_callers_observe_a_standalone_voice_close_failure() {
    let kit = RoomKit::new(RoomKitOptions {
        voice: Some(Arc::new(BrokenClose)),
        ..Default::default()
    });
    let (first, second) = tokio::join!(kit.close(), kit.close());
    for result in [first, second] {
        assert!(
            matches!(result, Err(roomkit::RoomKitError::Runtime(msg)) if msg == "transport close failed")
        );
    }
}
