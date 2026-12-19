//! Controlled negotiation and teardown, without polling real time.
use super::{
    Arc, AtomicUsize, BridgeConnectOptions, Bytes, ChannelError, MockRealtimeTransport,
    RealtimeAVBridge, RealtimeAVBridgeOptions, Relaxed, bridge, frame, session,
};
use roomkit::{
    video::{AvatarProvider, AvatarStartOptions, FeedAudioOptions, VideoFrame, VideoFuture},
    voice::{VoiceFuture, VoiceSession},
};
use roomkit_realtime::{
    ConnectOptions, InjectTextOptions, MockRealtimeProvider, RealtimeAudioVideoProvider,
    RealtimeErrorCallback, RealtimeVoiceProvider, VoiceInjectionResult,
};
use std::sync::OnceLock;
use tokio::sync::Notify;

#[derive(Default)]
struct Gated {
    inner: MockRealtimeProvider,
    starts: AtomicUsize,
    flushing: OnceLock<Arc<VoiceSession>>,
    wait: Notify,
    release: Notify,
}
impl RealtimeAudioVideoProvider for Gated {}
impl RealtimeVoiceProvider for Gated {
    fn name(&self) -> &'static str {
        "gated"
    }
    fn connect<'a>(
        &'a self,
        session: Arc<VoiceSession>,
        options: &'a ConnectOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            if self.starts.fetch_add(1, Relaxed) == 0 {
                self.wait.notify_one();
                self.release.notified().await;
                return Err("negotiation failed".into());
            }
            self.inner.connect(session, options).await
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some(ending) = self.flushing.get() {
                self.inner
                    .simulate_transcription(
                        ending,
                        "final",
                        super::SimulateTranscriptionOptions::default(),
                    )
                    .await?;
            }
            self.inner.disconnect(session).await
        })
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, audio: Bytes) -> VoiceFuture<'a> {
        self.inner.send_audio(session, audio)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        opts: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        self.inner.inject_text(session, text, opts)
    }
    fn submit_tool_result<'a>(
        &'a self,
        session: &'a VoiceSession,
        id: &'a str,
        result: &'a str,
    ) -> VoiceFuture<'a> {
        self.inner.submit_tool_result(session, id, result)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        self.inner.interrupt(session)
    }
    fn on_transcription(&self, cb: roomkit_realtime::RealtimeTranscriptionCallback) {
        self.inner.on_transcription(cb);
    }
    fn on_error(&self, cb: RealtimeErrorCallback) {
        self.inner.on_error(cb);
    }
}
fn gated() -> (RealtimeAVBridge, Arc<Gated>) {
    let provider = Arc::new(Gated::default());
    let host = RealtimeAVBridge::new(
        Arc::<Gated>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAVBridgeOptions::default(),
    );
    (host, provider)
}
async fn start(host: RealtimeAVBridge, id: &str) -> Result<Arc<VoiceSession>, ChannelError> {
    host.connect(session(id)?, BridgeConnectOptions::default())
        .await
}

// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeSessionInUse::test_a_connect_of_a_session_whose_call_connects_is_refused
// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeOneConnectPerSession::test_a_connect_under_way_holds_up_no_other_session
#[tokio::test]
async fn a_negotiation_holds_only_its_own_id() -> Result<(), ChannelError> {
    let (host, provider) = gated();
    let connecting = tokio::spawn(start(host.clone(), "a"));
    provider.wait.notified().await;
    assert!(start(host.clone(), "a").await.is_err());
    start(host.clone(), "b").await?;
    provider.release.notify_one();
    assert!(connecting.await?.is_err());
    assert_eq!(
        provider
            .inner
            .calls()
            .iter()
            .filter(|c| c.method == "disconnect")
            .count(),
        1
    );
    start(host.clone(), "a").await?;
    host.close().await
}

// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeClose::test_a_close_while_the_provider_connects_refuses_the_call
#[tokio::test]
async fn closing_cancels_the_handshake_and_rolls_it_back_once() -> Result<(), ChannelError> {
    let (host, provider) = gated();
    let connecting = tokio::spawn(start(host.clone(), "a"));
    provider.wait.notified().await;
    let (a, b) = tokio::join!(host.close(), host.close());
    a?;
    b?;
    assert!(connecting.await?.is_err());
    assert_eq!(provider.inner.calls().len(), 1);
    assert_eq!(
        provider.inner.calls().first().ok_or("no rollback")?.method,
        "disconnect"
    );
    Ok(())
}

#[tokio::test]
async fn cancelling_the_waiter_releases_the_call_before_reuse() -> Result<(), ChannelError> {
    let (host, provider) = gated();
    let connecting = tokio::spawn(start(host.clone(), "a"));
    provider.wait.notified().await;
    connecting.abort();
    assert!(connecting.await.is_err());
    start(host.clone(), "a").await?;
    let calls = provider.inner.calls();
    assert_eq!(
        calls.iter().map(|c| c.method.as_str()).collect::<Vec<_>>(),
        ["disconnect", "connect"]
    );
    host.close().await
}

#[derive(Default)]
struct AsyncAvatar {
    sink: OnceLock<Arc<dyn Fn(VideoFrame) + Send + Sync>>,
    feeds: AtomicUsize,
}
impl AvatarProvider for AsyncAvatar {
    fn name(&self) -> &'static str {
        "async"
    }
    fn fps(&self) -> u32 {
        25
    }
    fn is_async(&self) -> bool {
        true
    }
    fn start<'a>(&'a self, _: &'a [u8], _: AvatarStartOptions) -> VideoFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> VideoFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    fn feed_audio(&self, _: &[u8], _: FeedAudioOptions) -> Result<Vec<VideoFrame>, ChannelError> {
        self.feeds.fetch_add(1, Relaxed);
        Ok(vec![])
    }
    fn on_video(&self, cb: Arc<dyn Fn(VideoFrame) + Send + Sync>) {
        assert!(self.sink.set(cb).is_ok());
    }
}

// Python: tests/voice/realtime/test_realtime_bridge.py::test_bridge_async_avatar_frames_never_reach_another_call
#[tokio::test]
async fn async_avatar_remains_exclusive_after_disconnect() -> Result<(), ChannelError> {
    let avatar = Arc::new(AsyncAvatar::default());
    let (host, provider, backend) = bridge(RealtimeAVBridgeOptions {
        avatar: Some(Arc::<AsyncAvatar>::clone(&avatar)),
        ..Default::default()
    });
    let (tx, rx) = std::sync::mpsc::channel();
    host.add_video_tap(Arc::new(move |s, _| {
        drop(tx.send(s.id.clone()));
    }));
    let first = start(host.clone(), "a").await?;
    let second = start(host.clone(), "b").await?;
    let show = avatar.sink.get().ok_or("callback missing")?;
    show(frame()?);
    assert_eq!(rx.try_recv()?, "a");
    for peer in [&first, &second] {
        provider
            .simulate_audio(peer, Bytes::from_static(&[1, 0, 2, 0]))
            .await?;
    }
    host.disconnect("a").await?;
    start(host.clone(), "a").await?;
    show(frame()?);
    assert!(rx.try_recv().is_err());
    assert_eq!(avatar.feeds.load(Relaxed), 1);
    assert_eq!(backend.sent_audio().len(), 2);
    host.close().await
}

// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeOneConnectPerSession::test_a_late_hang_up_of_a_call_found_gone_leaves_the_next_call_up
#[tokio::test]
async fn replacement_hangup_during_teardown_prevents_a_second_handshake() -> Result<(), ChannelError>
{
    for notification in [true, false] {
        replacement_hangup(notification).await?;
    }
    Ok(())
}

async fn replacement_hangup(notification: bool) -> Result<(), ChannelError> {
    let (host, provider, backend) = bridge(RealtimeAVBridgeOptions::default());
    let first = session("a")?;
    host.connect(Arc::clone(&first), BridgeConnectOptions::default())
        .await?;
    backend.simulate_client_disconnect(&first);
    let next = session("a")?;
    let mut joining = Box::pin(host.connect(Arc::clone(&next), BridgeConnectOptions::default()));
    assert!(futures_util::poll!(&mut joining).is_pending());
    if notification {
        backend.simulate_client_disconnect(&next);
    } else {
        next.set_state(roomkit::voice::VoiceSessionState::Ended)?;
    }
    assert!(joining.await.is_err());
    assert_eq!(
        provider
            .calls()
            .iter()
            .filter(|c| c.method == "connect")
            .count(),
        1
    );
    host.close().await
}

// Python: tests/voice/realtime/test_realtime_bridge.py::test_the_last_words_of_a_call_are_transcribed
#[tokio::test]
async fn only_the_disconnecting_call_can_flush_its_last_words() -> Result<(), ChannelError> {
    let provider = Arc::new(Gated::default());
    provider.starts.store(1, Relaxed);
    let (tx, rx) = std::sync::mpsc::channel();
    let host = RealtimeAVBridge::new(
        Arc::<Gated>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAVBridgeOptions {
            on_transcription: Some(Arc::new(move |_, text, _| {
                drop(tx.send(text));
                Box::pin(async { Ok(()) })
            })),
            ..Default::default()
        },
    );
    let old = start(host.clone(), "a").await?;
    assert!(provider.flushing.set(Arc::clone(&old)).is_ok());
    host.disconnect("a").await?;
    assert_eq!(rx.try_recv()?, "final");
    start(host.clone(), "a").await?;
    provider
        .inner
        .simulate_transcription(&old, "late", super::SimulateTranscriptionOptions::default())
        .await?;
    host.close().await?;
    assert!(rx.try_recv().is_err());
    Ok(())
}

// Python: tests/voice/realtime/test_realtime_bridge.py::test_an_audio_only_call_leaves_the_avatar_to_the_video_calls
#[tokio::test]
async fn audio_only_call_does_not_reserve_an_async_avatar() -> Result<(), ChannelError> {
    let voice: Arc<dyn super::VoiceBackend> = Arc::new(MockRealtimeTransport::new());
    let video = Arc::new(super::CallVideoBackend::new(Arc::downgrade(&voice)));
    let avatar = Arc::new(AsyncAvatar::default());
    let host = RealtimeAVBridge::new(
        Arc::new(super::Provider::default()),
        voice,
        RealtimeAVBridgeOptions {
            avatar: Some(Arc::<AsyncAvatar>::clone(&avatar)),
            video_backend: Some(Arc::<super::CallVideoBackend>::clone(&video)),
            ..Default::default()
        },
    );
    start(host.clone(), "a").await?;
    assert!(avatar.sink.get().is_none());
    let b = session("b")?;
    video.add(
        &b,
        Arc::new(super::VideoSession::new(
            b.id.clone(),
            b.room_id.clone(),
            b.participant_id.clone(),
            b.channel_id.clone(),
            super::VideoSessionOptions::default(),
        )),
    )?;
    host.connect(b, BridgeConnectOptions::default()).await?;
    assert!(avatar.sink.get().is_some());
    host.close().await
}

// Python: tests/voice/realtime/test_realtime_bridge.py::test_a_call_that_never_connected_gives_its_avatar_back
#[tokio::test]
async fn a_failed_handshake_without_audio_returns_the_avatar() -> Result<(), ChannelError> {
    let avatar = Arc::new(AsyncAvatar::default());
    let provider = Arc::new(Gated::default());
    let host = RealtimeAVBridge::new(
        Arc::<Gated>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAVBridgeOptions {
            avatar: Some(Arc::<AsyncAvatar>::clone(&avatar)),
            ..Default::default()
        },
    );
    let (tx, rx) = std::sync::mpsc::channel();
    host.add_video_tap(Arc::new(move |s, _| {
        drop(tx.send(s.id.clone()));
    }));
    provider.release.notify_one();
    assert!(start(host.clone(), "a").await.is_err());
    start(host.clone(), "b").await?;
    avatar.sink.get().ok_or("no callback")?(frame()?);
    assert_eq!(rx.try_recv()?, "b");
    host.close().await
}
