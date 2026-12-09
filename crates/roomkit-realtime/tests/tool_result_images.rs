//! A tool's result of text and images on the provider contract (RFC §12.4).
use bytes::Bytes;
use roomkit::{
    model::{ChannelId, ParticipantId, RoomId},
    voice::{VoiceFuture, VoiceSession, VoiceSessionOptions},
};
use roomkit_ai::{AiImagePart, AiTextPart, ToolResultPart};
use roomkit_realtime::{
    ConnectOptions, InjectTextOptions, MockRealtimeProvider, MockRealtimeProviderOptions,
    RealtimeErrorCallback, RealtimeVoiceProvider, VoiceInjectionResult,
};
use std::sync::Arc;

fn session() -> Result<Arc<VoiceSession>, roomkit::ChannelError> {
    Ok(Arc::new(VoiceSession::new(
        "voice".into(),
        RoomId::new("room")?,
        ParticipantId::new("caller")?,
        ChannelId::new("voice")?,
        VoiceSessionOptions::default(),
    )))
}

fn screenshot() -> Vec<ToolResultPart> {
    vec![
        ToolResultPart::Text(AiTextPart::new("the screen")),
        ToolResultPart::Image(AiImagePart::new("data:image/png;base64,AAAA")),
    ]
}

/// A provider that implements only what the contract requires.
#[derive(Default)]
struct Plain {
    mock: MockRealtimeProvider,
}

impl RealtimeVoiceProvider for Plain {
    fn name(&self) -> &'static str {
        "plain"
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        self.mock.connect(session, options)
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        self.mock.send_audio(session, audio)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        self.mock.inject_text(session, text, options)
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        call_id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        self.mock.submit_tool_result(session, call_id, result)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(session)
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.disconnect(session)
    }
    fn on_tool_call(&self, callback: roomkit_realtime::RealtimeToolCallCallback) {
        self.mock.on_tool_call(callback);
    }
    fn on_error(&self, callback: RealtimeErrorCallback) {
        self.mock.on_error(callback);
    }
}

// Python: tests/test_realtime_provider_conformance.py::test_a_provider_s_default_reads_a_result_s_parts_as_text
#[tokio::test]
async fn a_provider_s_default_reads_a_result_s_parts_as_text() -> Result<(), roomkit::ChannelError>
{
    let provider = Plain::default();
    let session = session()?;
    assert!(!provider.supports_tool_result_images());

    provider
        .submit_tool_parts(&session, "c1", &screenshot())
        .await?;

    assert_eq!(
        provider.mock.tool_results(),
        vec![("voice".into(), "c1".into(), "the screen\n[image]".into())]
    );
    Ok(())
}

#[tokio::test]
async fn the_mock_records_the_parts_it_is_handed() -> Result<(), roomkit::ChannelError> {
    let provider = MockRealtimeProvider::new(MockRealtimeProviderOptions {
        tool_result_images: true,
        ..Default::default()
    });
    let session = session()?;
    assert!(provider.supports_tool_result_images());

    provider
        .submit_tool_parts(&session, "c1", &screenshot())
        .await?;

    assert_eq!(
        provider.tool_parts(),
        vec![("voice".into(), "c1".into(), screenshot())]
    );
    assert_eq!(provider.tool_results(), Vec::new());
    Ok(())
}
