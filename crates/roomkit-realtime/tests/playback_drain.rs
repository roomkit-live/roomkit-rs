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
    fn send_message<'a>(
        &'a self,
        _: &'a VoiceSession,
        message: roomkit::model::Metadata,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            match message.get("type").and_then(serde_json::Value::as_str) {
                Some("clear_audio" | "transcription") => {
                    Err("client rejects captions and interrupts".into())
                }
                _ => Ok(()),
            }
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

#[tokio::test]
async fn muting_playback_suppresses_audio_already_queued_behind_a_blocked_send() {
    use roomkit::Channel;
    use roomkit::model::{ChannelBinding, ChannelType};
    let (channel, provider, client, mut entered, s) = setup().await;
    response(&provider, &s).await;
    tokio::time::timeout(Duration::from_secs(2), entered.recv())
        .await
        .unwrap()
        .unwrap();
    response(&provider, &s).await;
    let mut binding = ChannelBinding::new(
        s.channel_id.clone(),
        s.room_id.clone(),
        ChannelType::REALTIME_VOICE,
    );
    binding.output_muted = true;
    channel.update_binding(&s.room_id, &binding).unwrap();
    client.release.add_permits(2);
    channel
        .wait_idle(&s.room_id, &WaitIdleOptions::default())
        .await
        .unwrap();
    assert_eq!(*client.finished.lock().unwrap(), ["audio", "end", "end"]);
    channel.close().await;
}

#[tokio::test]
async fn a_client_that_rejects_indicators_still_fires_speech_and_partial_hooks() {
    use roomkit::{
        HookExecution, HookOptions, HookTrigger,
        voice::{BargeInEvent, PartialTranscriptionEvent, SpeechBoundary},
    };
    let (channel, provider, _, mut started, s) = setup().await;
    let kit = roomkit::RoomKit::new(roomkit::RoomKitOptions::default());
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(roomkit::CreateRoomOptions {
        room_id: Some(s.room_id.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    kit.attach_channel(
        &s.room_id,
        &s.channel_id,
        roomkit::AttachChannelOptions::default(),
    )
    .await
    .unwrap();
    let (tx, mut calls) = mpsc::unbounded_channel();
    macro_rules! observe {
        ($event:ty,$trigger:ident) => {{
            let tx = tx.clone();
            kit.hook(
                HookTrigger::$trigger,
                move |_: $event, _| {
                    tx.send(HookTrigger::$trigger).unwrap();
                    std::future::ready(Ok(roomkit::model::HookResult::allow(
                        roomkit::model::hook::AllowOptions::default(),
                    )))
                },
                HookOptions {
                    execution: HookExecution::Async,
                    ..Default::default()
                },
            )
            .unwrap();
        }};
    }
    observe!(BargeInEvent, OnBargeIn);
    observe!(SpeechBoundary<true>, OnSpeechStart);
    observe!(PartialTranscriptionEvent, OnPartialTranscription);
    provider
        .simulate_audio(&s, Bytes::from_static(b"ab"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), started.recv())
        .await
        .unwrap()
        .unwrap();
    provider.simulate_speech_start(&s).await.unwrap();
    provider
        .simulate_transcription(
            &s,
            "part",
            roomkit_realtime::SimulateTranscriptionOptions {
                is_final: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut observed = std::collections::BTreeSet::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        for _ in 0..3 {
            observed.insert(calls.recv().await.unwrap());
        }
    })
    .await
    .unwrap();
    assert_eq!(
        observed,
        std::collections::BTreeSet::from([
            HookTrigger::OnBargeIn,
            HookTrigger::OnSpeechStart,
            HookTrigger::OnPartialTranscription
        ])
    );
    kit.close().await.unwrap();
}
