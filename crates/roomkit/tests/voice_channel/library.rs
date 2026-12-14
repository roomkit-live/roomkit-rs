//! RFC §12.2.4. Libraries are used directly without a transport or synthesis.
use roomkit::{
    ChannelError, ClassedError, CustomVoice, DesignVoiceOptions, ReplicateVoiceOptions,
    VoiceConsentError, VoiceLibrary,
    model::{AudioContent, Timestamp},
    voice::{VoiceFuture, VoiceInfo, VoiceLibraryAudio},
};
use std::path::Path;

struct Nothing;

impl VoiceLibrary for Nothing {
    fn get_voice<'a>(&'a self, _voice_id: &'a str) -> VoiceFuture<'a, Option<CustomVoice>> {
        Box::pin(async { Ok(None) })
    }

    fn delete_voice<'a>(&'a self, _voice_id: &'a str) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

// Python: tests/voice/test_voices.py::TestVoiceLibraryDefaults::test_the_base_refuses_what_it_does_not_announce
#[tokio::test]
async fn test_the_base_refuses_what_it_does_not_announce() -> Result<(), ChannelError> {
    let library: &dyn VoiceLibrary = &Nothing;
    assert_eq!(library.name(), "Nothing");
    assert!(!library.supports_design());
    assert!(!library.supports_replication());
    let design = library
        .design_voice("a voice", DesignVoiceOptions::default())
        .await;
    let replica = library
        .replicate_voice(
            VoiceLibraryAudio::Bytes(b"private sample"),
            VoiceLibraryAudio::Path(Path::new("private-consent.wav")),
            ReplicateVoiceOptions::default(),
        )
        .await;
    for (result, verb) in [(design, "design"), (replica, "replicate")] {
        let error = result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClassedError>().unwrap().class(),
            "NotImplementedError"
        );
        assert_eq!(error.to_string(), format!("Nothing does not {verb} voices"));
        assert!(!error.is::<VoiceConsentError>());
    }
    assert!(library.get_voice("missing").await?.is_none());
    library.delete_voice("missing").await?;
    library.close().await
}

struct Designer;

impl VoiceLibrary for Designer {
    fn supports_design(&self) -> bool {
        true
    }

    fn supports_replication(&self) -> bool {
        true
    }

    fn replicate_voice<'a>(
        &'a self,
        sample: VoiceLibraryAudio<'a>,
        consent: VoiceLibraryAudio<'a>,
        options: ReplicateVoiceOptions,
    ) -> VoiceFuture<'a, CustomVoice> {
        Box::pin(async move {
            assert!(matches!(sample, VoiceLibraryAudio::Content(_)));
            assert!(matches!(consent, VoiceLibraryAudio::Bytes(b"refused")));
            assert!(options.store);
            Err(VoiceConsentError.into())
        })
    }

    fn design_voice<'a>(
        &'a self,
        description: &'a str,
        options: DesignVoiceOptions,
    ) -> VoiceFuture<'a, CustomVoice> {
        Box::pin(async move {
            let mut voice = VoiceInfo::new("preview");
            voice.description = Some(description.to_owned());
            voice.name = options.name;
            let mut made = CustomVoice::new(voice, options.store);
            made.expires_at = Some(Timestamp::UNIX_EPOCH);
            made.sample = Some(AudioContent::new("https://example.com/preview.wav")?);
            Ok(made)
        })
    }

    fn get_voice<'a>(&'a self, _voice_id: &'a str) -> VoiceFuture<'a, Option<CustomVoice>> {
        Box::pin(async { Ok(None) })
    }

    fn delete_voice<'a>(&'a self, _voice_id: &'a str) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_preview_carries_a_synthesis_id_without_a_stored_record() -> Result<(), ChannelError> {
    let library: &dyn VoiceLibrary = &Designer;
    assert!(library.supports_design());
    let options = DesignVoiceOptions {
        store: false,
        name: Some("Demo".into()),
    };
    let voice = library.design_voice("quiet narrator", options).await?;
    assert!(!voice.stored);
    assert_eq!(voice.voice.id, "preview");
    assert_eq!(voice.voice.name.as_deref(), Some("Demo"));
    assert_eq!(voice.voice.description.as_deref(), Some("quiet narrator"));
    assert_eq!(voice.expires_at, Some(Timestamp::UNIX_EPOCH));
    assert_eq!(voice.sample.unwrap().url, "https://example.com/preview.wav");
    assert!(library.get_voice(&voice.voice.id).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn consent_refusal_is_distinct_and_recordings_are_redacted() -> Result<(), ChannelError> {
    let library: &dyn VoiceLibrary = &Designer;
    assert!(library.supports_replication());
    let audio = AudioContent::new("data:audio/wav;base64,QUJD")?;
    let sample = VoiceLibraryAudio::Content(&audio);
    let consent = VoiceLibraryAudio::Bytes(b"refused");
    let path = VoiceLibraryAudio::Path(Path::new("private-consent.wav"));
    for input in [sample, consent, path] {
        assert_eq!(format!("{input:?}"), "VoiceLibraryAudio(..)");
    }
    let error = library
        .replicate_voice(sample, consent, ReplicateVoiceOptions::default())
        .await
        .unwrap_err();
    assert!(error.is::<VoiceConsentError>());
    Ok(())
}
