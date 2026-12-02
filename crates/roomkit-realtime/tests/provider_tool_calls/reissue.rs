//! A vendor can send a new call while it is receiving the old call's result.
use super::*;
use bytes::Bytes;
use roomkit::voice::{VoiceFuture, VoiceSession};
use roomkit_realtime::{
    ConnectOptions, InjectTextOptions, RealtimeErrorCallback, RealtimeToolCallCallback,
    RealtimeVoiceProvider, VoiceInjectionResult,
};
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
struct Provider {
    mock: MockRealtimeProvider,
    session: OnceLock<Arc<VoiceSession>>,
    reissued: AtomicBool,
}

impl RealtimeVoiceProvider for Provider {
    fn name(&self) -> &'static str {
        "reissue"
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        self.session.get_or_init(|| Arc::clone(&session));
        self.mock.connect(session, options)
    }
    fn on_tool_call(&self, cb: RealtimeToolCallCallback) {
        self.mock.on_tool_call(cb);
    }
    fn on_error(&self, cb: RealtimeErrorCallback) {
        self.mock.on_error(cb);
    }
    fn inject_text<'a>(
        &'a self,
        s: &'a VoiceSession,
        text: &'a str,
        o: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        self.mock.inject_text(s, text, o)
    }
    fn send_audio<'a>(&'a self, s: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        self.mock.send_audio(s, audio)
    }
    fn interrupt<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(s)
    }
    fn disconnect<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.disconnect(s)
    }
    fn submit_tool_result<'a>(
        &'a self,
        s: &'a VoiceSession,
        id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if !self.reissued.swap(true, Ordering::AcqRel) {
                self.mock
                    .simulate_tool_call(self.session.get().unwrap(), id, "lookup", None)
                    .await?;
            }
            self.mock.submit_tool_result(s, id, result).await
        })
    }
}

#[tokio::test]
async fn a_provider_reissuing_an_id_during_submission_gets_both_results() {
    let provider = Arc::new(Provider::default());
    let options = RealtimeVoiceChannelOptions {
        tool_handler: Some(ToolHandler::new(|_, _| async { Ok("found".into()) })),
        ..Default::default()
    };
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("agent").unwrap(),
        Arc::<Provider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        options,
    )
    .unwrap();
    let session = channel
        .start_session(
            RoomId::new("room").unwrap(),
            ParticipantId::new("caller").unwrap(),
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await
        .unwrap();
    provider
        .mock
        .simulate_tool_call(&session, "c1", "lookup", None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), channel.drain_media(&session))
        .await
        .unwrap();
    let expected = (session.id.clone(), "c1".to_owned(), "found".to_owned());
    assert_eq!(
        provider.mock.tool_results(),
        vec![expected.clone(), expected]
    );
    channel.end_session(&session).await;
}
