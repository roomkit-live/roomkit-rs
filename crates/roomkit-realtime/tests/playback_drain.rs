//! Playback sends and response markers remain ordered when a client reads slowly.
#![expect(
    clippy::unwrap_used,
    reason = "a fixture or timeout failure must fail the test"
)]
use bytes::Bytes;
use roomkit::{
    model::{ChannelId, ParticipantId, RoomId},
    voice::{VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession},
};
use roomkit_realtime::{
    MockRealtimeProvider, RealtimeVoiceChannel, RealtimeVoiceChannelOptions, StartSessionOptions,
    WaitIdleOptions,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

struct SlowClient {
    start: mpsc::UnboundedSender<()>,
    release: Semaphore,
    finished: Mutex<Vec<&'static str>>,
}
impl VoiceBackend for SlowClient {
    fn name(&self) -> &'static str {
        "SlowClient"
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async {
            self.start.send(())?;
            let permit = self.release.acquire().await?;
            permit.forget();
            self.finished.lock().unwrap().push("audio");
            Ok(())
        })
    }
    fn end_of_response(&self, _: &VoiceSession) {
        self.finished.lock().unwrap().push("end");
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async {
            self.finished.lock().unwrap().push("disconnect");
            Ok(())
        })
    }
}
async fn setup() -> (
    RealtimeVoiceChannel,
    Arc<MockRealtimeProvider>,
    Arc<SlowClient>,
    mpsc::UnboundedReceiver<()>,
    Arc<VoiceSession>,
) {
    let (send, rx) = mpsc::unbounded_channel();
    let client = Arc::new(SlowClient {
        start: send,
        release: Semaphore::new(0),
        finished: Mutex::default(),
    });
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<SlowClient>::clone(&client),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let s = channel
        .start_session(
            RoomId::new("r").unwrap(),
            ParticipantId::new("alice").unwrap(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap();
    (channel, provider, client, rx, s)
}
async fn response(provider: &MockRealtimeProvider, s: &Arc<VoiceSession>) {
    provider.simulate_response_start(s).await.unwrap();
    provider
        .simulate_audio(s, Bytes::from_static(b"ab"))
        .await
        .unwrap();
    provider.simulate_response_end(s).await.unwrap();
}
#[tokio::test]
async fn an_older_response_end_cannot_release_a_newer_responses_audio() {
    let (channel, provider, client, mut entered, s) = setup().await;
    let immediate = WaitIdleOptions {
        timeout: Duration::ZERO,
        session_ids: None,
    };
    response(&provider, &s).await;
    tokio::time::timeout(Duration::from_secs(2), entered.recv())
        .await
        .unwrap()
        .unwrap();
    response(&provider, &s).await;
    assert!(channel.wait_idle(&s.room_id, &immediate).await.is_err());
    client.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), entered.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*client.finished.lock().unwrap(), ["audio", "end"]);
    assert!(channel.wait_idle(&s.room_id, &immediate).await.is_err());
    client.release.add_permits(1);
    channel
        .wait_idle(&s.room_id, &WaitIdleOptions::default())
        .await
        .unwrap();
    assert_eq!(
        *client.finished.lock().unwrap(),
        ["audio", "end", "audio", "end"]
    );
    channel.close().await;
}
#[tokio::test]
async fn ending_a_session_cancels_a_blocked_transport_send_before_disconnect() {
    let (channel, provider, client, mut entered, s) = setup().await;
    response(&provider, &s).await;
    tokio::time::timeout(Duration::from_secs(2), entered.recv())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), channel.end_session(&s))
        .await
        .unwrap();
    client.release.add_permits(1);
    assert_eq!(*client.finished.lock().unwrap(), ["disconnect"]);
    channel.close().await;
}
