//! A transport can call back while a session is still being admitted.
use roomkit::voice::{VoiceAudio, VoiceBackend, VoiceConnection, VoiceFuture, VoiceSession};
use roomkit_realtime::{
    InjectionStatus, MockRealtimeProvider, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    SessionInjectTextOptions, StartSessionOptions,
};
use std::sync::Arc;

struct EarlyGreeting;

impl VoiceBackend for EarlyGreeting {
    fn name(&self) -> &'static str {
        "transport"
    }

    fn accept<'a>(&'a self, session: &'a VoiceSession, handle: VoiceConnection) -> VoiceFuture<'a> {
        Box::pin(async move {
            let channel = handle.downcast_ref::<RealtimeVoiceChannel>().unwrap();
            let result = channel
                .inject_text(session, "early", &SessionInjectTextOptions::default())
                .await?
                .unwrap();
            assert_eq!(result.status, InjectionStatus::NotSent);
            assert_eq!(result.reason.as_deref(), Some("realtime_session_gone"));
            Ok(())
        })
    }

    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_transport_cannot_inject_until_its_session_is_published() {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        "rt".parse().unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(EarlyGreeting),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let session = channel
        .start_session(
            super::room(),
            super::alice(),
            Arc::new(channel.clone()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap();
    channel
        .inject_text(&session, "ready", &SessionInjectTextOptions::default())
        .await
        .unwrap();
    assert_eq!(
        provider.injected_texts(),
        [(session.id.clone(), "ready".into(), "user".into())]
    );
    channel.close().await;
}

struct RetainingTransport(std::sync::OnceLock<Arc<VoiceSession>>);

impl VoiceBackend for RetainingTransport {
    fn name(&self) -> &'static str {
        "retaining"
    }

    fn accept_shared(&self, session: Arc<VoiceSession>, _: VoiceConnection) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.0.set(session).map_err(|_| "accepted twice")?;
            Ok(())
        })
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn the_transport_retains_the_same_session_as_the_channel() {
    let transport = Arc::new(RetainingTransport(std::sync::OnceLock::new()));
    let channel = RealtimeVoiceChannel::new(
        "rt".parse().unwrap(),
        Arc::new(MockRealtimeProvider::default()),
        Arc::<RetainingTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let session = channel
        .start_session(
            super::room(),
            super::alice(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap();
    assert!(Arc::ptr_eq(transport.0.get().unwrap(), &session));
    channel.close().await;
}
