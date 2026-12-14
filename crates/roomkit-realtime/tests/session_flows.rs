//! Public clients, providers and sessions exercise streaming and cancellation together.
#![expect(
    clippy::unwrap_used,
    reason = "fixture and operation failures fail the test"
)]
#[path = "session_flows/audio_hooks.rs"]
mod audio_hooks;
#[path = "session_flows/audio_pipeline.rs"]
mod audio_pipeline;
#[path = "session_flows/deferred_calls.rs"]
mod deferred_calls;
#[path = "session_flows/delegations.rs"]
mod delegations;
#[path = "session_flows/kit.rs"]
mod kit;
#[path = "session_flows/reference.rs"]
mod reference;
use bytes::Bytes;
use roomkit::voice::VoiceFuture;
use roomkit::{
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    voice::VoiceSession,
};
use roomkit_realtime::{
    ConnectOptions, InjectTextOptions, RealtimeAudioCallback, RealtimeErrorCallback,
    VoiceInjectionResult,
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    RealtimeVoiceProvider, SessionConnection, StartSessionOptions, WaitIdleOptions,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

type Peers = (
    RealtimeVoiceChannel,
    Arc<MockRealtimeProvider>,
    Arc<MockRealtimeTransport>,
);

fn peers(options: RealtimeVoiceChannelOptions) -> Peers {
    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(MockRealtimeTransport::new());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<MockRealtimeTransport>::clone(&transport),
        options,
    )
    .unwrap();
    (channel, provider, transport)
}
fn room() -> RoomId {
    RoomId::new("r").unwrap()
}

async fn start(channel: &RealtimeVoiceChannel, metadata: Metadata) -> Arc<VoiceSession> {
    channel
        .start_session(
            room(),
            ParticipantId::new("alice").unwrap(),
            Arc::new(()),
            StartSessionOptions {
                metadata,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

fn pcm(samples: impl IntoIterator<Item = i16>) -> Bytes {
    samples
        .into_iter()
        .flat_map(i16::to_le_bytes)
        .collect::<Vec<_>>()
        .into()
}

#[tokio::test]
async fn negotiated_outbound_pcm_matches_python_across_chunks_and_flush() {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions {
        output_sample_rate: 48000,
        ..Default::default()
    });
    let session = start(
        &channel,
        Metadata::from_iter([("transport_output_sample_rate".into(), json!(16000))]),
    )
    .await;
    let waveform: Vec<i16> = (0..90)
        .map(|i| i16::try_from((i * 293 + 19) % 2999 - 1499).unwrap())
        .collect();
    // Python SincResamplerProvider.resample on the two chunks, followed by flush.
    let first = pcm([0, 0, 1, -1, 1, -2, 2]);
    let second = pcm([
        -1, -1, 5, -11, 18, -25, 32, -35, 28, 9, -799, -846, 482, 838, -653, -267, 1037, -286,
        -777, 765, 271, -1047, 252,
    ]);
    let tail = pcm([
        639, -843, -519, 901, 410, -855, 355, 860, -767, -270, 944, -300, -870, 764, 154, -1020,
        118,
    ]);
    for turn in 0..2 {
        provider.simulate_response_start(&session).await.unwrap();
        provider
            .simulate_audio(&session, pcm(waveform[..21].iter().copied()))
            .await
            .unwrap();
        provider
            .simulate_audio(&session, pcm(waveform[21..].iter().copied()))
            .await
            .unwrap();
        provider.simulate_response_end(&session).await.unwrap();
        channel
            .wait_idle(&room(), &WaitIdleOptions::default())
            .await
            .unwrap();
        let received: Vec<_> = transport
            .sent_audio()
            .into_iter()
            .map(|(_, data)| data)
            .collect();
        assert_eq!(
            &received[3 * turn..],
            &[first.clone(), second.clone(), tail.clone()]
        );
    }
    channel.close().await;
}

#[tokio::test]
async fn malformed_negotiated_rate_rolls_back_both_peers() {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions::default());
    let options = StartSessionOptions {
        metadata: Metadata::from_iter([("transport_sample_rate".into(), json!(0))]),
        ..Default::default()
    };
    assert!(
        channel
            .start_session(
                room(),
                ParticipantId::new("alice").unwrap(),
                Arc::new(()),
                options
            )
            .await
            .is_err()
    );
    assert_eq!(channel.get_room_sessions(&room()), []);
    assert!(
        provider
            .calls()
            .iter()
            .any(|call| call.method == "disconnect")
    );
    assert!(
        transport
            .calls()
            .iter()
            .any(|call| call.method == "disconnect")
    );
}

#[tokio::test]
async fn a_pending_usage_observer_does_not_hold_reports_or_share_their_snapshots() {
    let (channel, provider, _) = peers(RealtimeVoiceChannelOptions::default());
    let session = start(&channel, Metadata::new()).await;
    let entered = Arc::new(AtomicUsize::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (count, blocking) = (Arc::clone(&entered), Arc::clone(&gate));
    provider.on_usage(Arc::new(move |_, usage| {
        let (count, gate) = (Arc::clone(&count), Arc::clone(&blocking));
        Box::pin(async move {
            count.fetch_add(1, Ordering::SeqCst);
            let permit = gate.acquire().await?;
            permit.forget();
            assert!(usage.contains_key("input_tokens"));
            Err("scripted observer failure".into())
        })
    }));
    let passed = Arc::new(AtomicUsize::new(0));
    let next = Arc::clone(&passed);
    provider.on_usage(Arc::new(move |_, _| {
        next.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }));
    provider
        .simulate_usage(
            &session,
            1,
            2,
            roomkit_realtime::SimulateUsageOptions::default(),
        )
        .await;
    provider
        .simulate_usage(
            &session,
            3,
            4,
            roomkit_realtime::SimulateUsageOptions {
                details: Some(Metadata::from_iter([("output_tokens".into(), json!(7))])),
            },
        )
        .await;
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    assert_eq!(session.last_usage()["output_tokens"], 7);
    gate.add_permits(2);
    tokio::time::timeout(Duration::from_secs(2), async {
        while passed.load(Ordering::SeqCst) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    channel.close().await;
}

// Python: test_realtime_deferred_connection.py::test_duplex_silence_during_ringing_does_not_delay_the_greeting.
#[tokio::test]
async fn duplex_silence_during_ringing_does_not_delay_the_greeting() {
    let ready = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(StartupProvider {
        mock: MockRealtimeProvider::new(roomkit_realtime::MockRealtimeProviderOptions {
            full_duplex: true,
            ..Default::default()
        }),
        script: HandshakeScript::Ringing(Arc::clone(&ready)),
    });
    let transport = Arc::new(MockRealtimeTransport::new());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        provider,
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let connection = SessionConnection::Deferred(Box::pin(async move {
        ready.notified().await;
        let handle: roomkit::voice::VoiceConnection = Arc::new(());
        Ok(handle)
    }));
    let start = channel.start_session(
        room(),
        ParticipantId::new("alice").unwrap(),
        connection,
        StartSessionOptions::default(),
    );
    tokio::time::timeout(Duration::from_secs(2), start)
        .await
        .unwrap()
        .unwrap();
    channel
        .wait_idle(&room(), &WaitIdleOptions::default())
        .await
        .unwrap();
    let frames: Vec<_> = transport
        .sent_audio()
        .into_iter()
        .map(|(_, data)| data)
        .collect();
    assert_eq!(frames, [pcm([4096]), pcm([8]), pcm([4096])]);
    channel.close().await;
}

#[tokio::test]
async fn deferred_provider_audio_is_discarded_on_startup_overflow() {
    let upstream = Arc::new(StartupProvider {
        mock: MockRealtimeProvider::default(),
        script: HandshakeScript::Overflow,
    });
    let transport = Arc::new(MockRealtimeTransport::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<StartupProvider>::clone(&upstream),
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let pending = SessionConnection::Deferred(Box::pin(std::future::pending()));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        channel.start_session(
            room(),
            ParticipantId::new("alice").unwrap(),
            pending,
            StartSessionOptions::default(),
        ),
    )
    .await
    .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("startup event buffer exceeded")
    );
    assert_eq!(transport.sent_audio(), []);
    assert!(
        upstream
            .mock
            .calls()
            .iter()
            .any(|c| c.method == "disconnect")
    );
    channel.close().await;
}

enum HandshakeScript {
    Overflow,
    Ringing(Arc<tokio::sync::Notify>),
    ToolCall(Arc<tokio::sync::Notify>),
    CallerFrames {
        transport: Arc<MockRealtimeTransport>,
        active: std::sync::Mutex<Option<Arc<VoiceSession>>>,
    },
    ClosingWords(std::sync::Mutex<Option<Arc<VoiceSession>>>),
}
struct StartupProvider {
    mock: MockRealtimeProvider,
    script: HandshakeScript,
}
impl RealtimeVoiceProvider for StartupProvider {
    fn full_duplex(&self) -> bool {
        self.mock.full_duplex()
    }

    fn name(&self) -> &'static str {
        "startup"
    }
    fn on_error(&self, cb: RealtimeErrorCallback) {
        self.mock.on_error(cb);
    }
    fn on_tool_call(&self, cb: roomkit_realtime::RealtimeToolCallCallback) {
        self.mock.on_tool_call(cb);
    }
    fn on_transcription(&self, cb: roomkit_realtime::RealtimeTranscriptionCallback) {
        self.mock.on_transcription(cb);
    }
    fn on_audio(&self, cb: RealtimeAudioCallback) {
        self.mock.on_audio(cb);
    }
    fn connect<'a>(&'a self, s: Arc<VoiceSession>, options: &'a ConnectOptions) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.mock.connect(Arc::clone(&s), options).await?;
            if let HandshakeScript::Ringing(ready) = &self.script {
                // More quiet frames than the startup journal can hold.
                for _ in 0..600 {
                    self.mock.simulate_audio(&s, pcm([8])).await?;
                }
                for sample in [4096, 8, 4096] {
                    self.mock.simulate_audio(&s, pcm([sample])).await?;
                }
                ready.notify_one();
                return Ok(());
            }
            if let HandshakeScript::ToolCall(issued) = &self.script {
                self.mock
                    .simulate_tool_call(&s, "early", "lookup", None)
                    .await?;
                issued.notify_one();
                return Ok(());
            }
            if let HandshakeScript::ClosingWords(flush) = &self.script {
                *flush.lock().unwrap() = Some(s);
                return Ok(());
            }
            if let HandshakeScript::CallerFrames { transport, active } = &self.script {
                *active.lock().unwrap() = Some(Arc::clone(&s));
                transport
                    .simulate_client_audio(&s, Bytes::from(vec![1; 1024 * 1024 - 2]))
                    .await?;
                transport
                    .simulate_client_audio(&s, Bytes::from_static(b"drop"))
                    .await?;
                return transport
                    .simulate_client_audio(&s, Bytes::from_static(b"ok"))
                    .await;
            }
            self.mock
                .simulate_audio(&s, Bytes::from(vec![0; 2 * 1024 * 1024]))
                .await?;
            self.mock
                .simulate_audio(&s, Bytes::from_static(&[0, 0]))
                .await
        })
    }
    fn send_audio<'a>(&'a self, s: &'a VoiceSession, b: Bytes) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.mock.send_audio(s, b).await?;
            if let HandshakeScript::CallerFrames { transport, active } = &self.script {
                let s = active.lock().unwrap().take();
                if let Some(s) = s {
                    transport
                        .simulate_client_audio(&s, Bytes::from_static(b"late"))
                        .await?;
                }
            }
            Ok(())
        })
    }
    fn inject_text<'a>(
        &'a self,
        s: &'a VoiceSession,
        text: &'a str,
        o: &'a InjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        self.mock.inject_text(s, text, o)
    }
    fn submit_tool_result<'a>(
        &'a self,
        s: &'a VoiceSession,
        id: &'a str,
        text: &'a str,
    ) -> VoiceFuture<'a> {
        self.mock.submit_tool_result(s, id, text)
    }
    fn interrupt<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        self.mock.interrupt(s)
    }
    fn disconnect<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            let active = match &self.script {
                HandshakeScript::ClosingWords(state) => state.lock().unwrap().take(),
                HandshakeScript::Overflow
                | HandshakeScript::Ringing(_)
                | HandshakeScript::ToolCall(_)
                | HandshakeScript::CallerFrames { .. } => None,
            };
            if let Some(active) = active {
                self.mock
                    .simulate_transcription(
                        &active,
                        "Goodbye.",
                        roomkit_realtime::SimulateTranscriptionOptions::default(),
                    )
                    .await?;
            }
            self.mock.disconnect(s).await
        })
    }
}

#[tokio::test]
async fn the_handshake_drops_only_excess_input_and_drains_reentrant_frames_in_order() {
    let transport = Arc::new(MockRealtimeTransport::default());
    let provider = Arc::new(StartupProvider {
        mock: MockRealtimeProvider::default(),
        script: HandshakeScript::CallerFrames {
            transport: Arc::clone(&transport),
            active: std::sync::Mutex::default(),
        },
    });
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<StartupProvider>::clone(&provider),
        transport,
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let session = tokio::time::timeout(Duration::from_secs(2), start(&channel, Metadata::new()))
        .await
        .unwrap();
    let frames = provider.mock.sent_audio();
    let received: Vec<_> = frames.iter().map(|(_, frame)| frame.len()).collect();
    assert_eq!(received, [1024 * 1024 - 2, 2, 4]);
    assert_eq!(frames.last().unwrap().1, Bytes::from_static(b"late"));
    channel.end_session(&session).await;
}

#[tokio::test]
async fn the_transport_receives_the_providers_closing_transcript() {
    let provider = Arc::new(StartupProvider {
        mock: MockRealtimeProvider::default(),
        script: HandshakeScript::ClosingWords(std::sync::Mutex::default()),
    });
    let transport = Arc::new(MockRealtimeTransport::default());
    let id = ChannelId::new("rt").unwrap();
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        provider,
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )
    .unwrap();
    let kit = roomkit::RoomKit::new(roomkit::RoomKitOptions::default());
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(roomkit::CreateRoomOptions {
        room_id: Some(room()),
        ..Default::default()
    })
    .await
    .unwrap();
    kit.attach_channel(&room(), &id, roomkit::AttachChannelOptions::default())
        .await
        .unwrap();
    start(&channel, Metadata::new()).await;
    tokio::time::timeout(Duration::from_secs(3), kit.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        transport
            .sent_messages()
            .iter()
            .any(|(_, msg)| msg.get("text") == Some(&json!("Goodbye.")))
    );
}
