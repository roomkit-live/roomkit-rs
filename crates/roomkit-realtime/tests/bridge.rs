//! No device, room, codecs or network needed to verify both directions.
#[path = "bridge/lifecycle.rs"]
mod lifecycle;
use bytes::Bytes;
use roomkit::{
    ChannelError,
    model::{ChannelId, ParticipantId, RoomId},
    video::{
        AvatarProvider, CallVideoBackend, FilterContext, FilterEvent, MockAvatarProvider,
        MockAvatarProviderOptions, MockVideoBackend, VideoDetectionEvent, VideoEncoderProvider,
        VideoFilterProvider, VideoFrame, VideoFrameOptions, VideoPipelineConfig, VideoSession,
        VideoSessionOptions,
    },
    voice::{VoiceBackend, VoiceSession, VoiceSessionOptions},
};
use roomkit_realtime::BridgeConnectOptions;
use roomkit_realtime::{
    MockRealtimeAudioVideoProvider, MockRealtimeTransport, RealtimeAVBridge,
    RealtimeAVBridgeOptions, SimulateTranscriptionOptions,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    time::Duration,
};

fn session(id: &str) -> Result<Arc<VoiceSession>, ChannelError> {
    Ok(Arc::new(VoiceSession::new(
        id.into(),
        RoomId::new("room")?,
        ParticipantId::new("caller")?,
        ChannelId::new("local")?,
        VoiceSessionOptions::default(),
    )))
}
fn frame() -> Result<VideoFrame, ChannelError> {
    Ok(VideoFrame::new(
        vec![1, 2, 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            ..Default::default()
        },
    )?)
}
type Provider = MockRealtimeAudioVideoProvider;
fn bridge(
    options: RealtimeAVBridgeOptions,
) -> (RealtimeAVBridge, Arc<Provider>, Arc<MockRealtimeTransport>) {
    let provider = Arc::new(Provider::default());
    let backend = Arc::new(MockRealtimeTransport::new());
    let bridge = RealtimeAVBridge::new(
        Arc::<Provider>::clone(&provider),
        Arc::<MockRealtimeTransport>::clone(&backend),
        options,
    );
    (bridge, provider, backend)
}

// Python: tests/voice/realtime/test_realtime_bridge.py::TestResamplePcm::test_downsample
// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeSessionInUse::test_a_connect_of_a_session_whose_call_is_up_is_refused
#[tokio::test]
async fn caller_pcm_and_final_words_follow_only_the_connected_call() -> Result<(), ChannelError> {
    let (tx, rx) = mpsc::channel();
    let (bridge, provider, backend) = bridge(RealtimeAVBridgeOptions {
        on_transcription: Some(Arc::new(move |_, text, done| {
            drop(tx.send((text, done)));
            Box::pin(async { Ok(()) })
        })),
        ..Default::default()
    });
    let user = session("a")?;
    user.metadata
        .lock()
        .map_err(|_| "metadata lock")?
        .insert("transport_sample_rate".into(), 8000.into());
    let peer = bridge
        .connect(
            Arc::clone(&user),
            BridgeConnectOptions {
                participant_id: Some(ParticipantId::new("override")?),
            },
        )
        .await?;
    assert_eq!(peer.participant_id, ParticipantId::new("override")?);
    assert!(
        bridge
            .connect(session("a")?, BridgeConnectOptions::default())
            .await
            .is_err()
    );
    let pcm = Bytes::from_static(&[0, 0, 5, 0, 10, 0]);
    backend.simulate_client_audio(&user, pcm.clone()).await?;
    assert_eq!(
        peer.metadata
            .lock()
            .map_err(|_| "metadata lock")?
            .get("_input_rate")
            .and_then(serde_json::Value::as_u64),
        Some(8000)
    );
    assert_eq!(provider.sent_audio(), vec![("a".into(), pcm.clone())]);
    provider.simulate_audio(&peer, pcm).await?;
    assert_eq!(
        backend.sent_audio(),
        vec![("a".into(), Bytes::from_static(&[0, 0, 10, 0]))]
    );
    provider
        .simulate_transcription(
            &peer,
            "hel",
            SimulateTranscriptionOptions {
                is_final: false,
                ..Default::default()
            },
        )
        .await?;
    provider
        .simulate_transcription(&peer, "hello", SimulateTranscriptionOptions::default())
        .await?;
    assert_eq!(rx.try_recv()?, ("hello".into(), true));
    assert!(rx.try_recv().is_err());
    bridge.close().await?;
    bridge.close().await?;
    assert!(
        bridge
            .connect(session("b")?, BridgeConnectOptions::default())
            .await
            .is_err()
    );
    Ok(())
}

// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeOneConnectPerSession::test_a_late_hang_up_of_a_call_found_gone_leaves_the_next_call_up
#[tokio::test]
async fn late_callbacks_cannot_address_a_replacement() -> Result<(), ChannelError> {
    let (tx, rx) = mpsc::channel();
    let (bridge, provider, backend) = bridge(RealtimeAVBridgeOptions {
        on_call_ended: Some(Arc::new(move |id, frames, blocks| {
            drop(tx.send((id, frames, blocks)));
        })),
        ..Default::default()
    });
    let seen = Arc::new(AtomicUsize::new(0));
    let taps = Arc::clone(&seen);
    bridge.add_video_tap(Arc::new(move |_, _| {
        taps.fetch_add(1, Relaxed);
    }));
    let first = session("a")?;
    let old = bridge
        .connect(Arc::clone(&first), BridgeConnectOptions::default())
        .await?;
    provider.simulate_video(&old, frame()?).await;
    provider
        .simulate_audio(&old, Bytes::from_static(&[1, 0, 2, 0]))
        .await?;
    backend.simulate_client_disconnect(&first);
    let current = bridge
        .connect(session("a")?, BridgeConnectOptions::default())
        .await?;
    assert_eq!(rx.try_recv()?, ("a".into(), 1, 1));
    backend.simulate_client_disconnect(&first);
    provider.simulate_video(&old, frame()?).await;
    provider.simulate_video(&current, frame()?).await;
    provider
        .simulate_audio(&old, Bytes::from_static(&[1, 0, 2, 0]))
        .await?;
    assert_eq!(seen.load(Relaxed), 2);
    assert_eq!(backend.sent_audio().len(), 1);
    bridge.disconnect("a").await?;
    assert!(rx.try_recv().is_err());
    bridge.close().await
}

struct Detector(AtomicUsize);
impl VideoFilterProvider for Detector {
    fn name(&self) -> &'static str {
        "test"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        ctx: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        ctx.events.push(FilterEvent {
            kind: "test".into(),
            data: Some(VideoDetectionEvent::new("object".into())),
        });
        Ok(frame.clone())
    }
    fn reset_session(&self, _: &str) {
        self.0.fetch_add(1, Relaxed);
    }
}
// Python: tests/voice/realtime/test_realtime_bridge.py::TestRealtimeAVBridgeVideoDetections::test_each_detection_reaches_the_callback_with_its_call
#[tokio::test]
async fn filter_events_are_attributed_and_drained() -> Result<(), ChannelError> {
    let detector = Arc::new(Detector(AtomicUsize::new(0)));
    let (tx, rx) = mpsc::channel();
    let (bridge, provider, _) = bridge(RealtimeAVBridgeOptions {
        video_pipeline: Some(VideoPipelineConfig {
            filters: vec![Arc::<Detector>::clone(&detector)],
            ..Default::default()
        }),
        on_video_detection: Some(Arc::new(move |event| {
            drop(tx.send(event.session));
            Box::pin(async { Err("observer failed".into()) })
        })),
        ..Default::default()
    });
    let a = bridge
        .connect(session("a")?, BridgeConnectOptions::default())
        .await?;
    let b = bridge
        .connect(session("b")?, BridgeConnectOptions::default())
        .await?;
    for call in [&a, &b, &a] {
        provider.simulate_video(call, frame()?).await;
        assert_eq!(rx.try_recv()?.ok_or("missing session")?.id, call.id);
    }
    assert!(rx.try_recv().is_err());
    bridge.disconnect("a").await?;
    assert_eq!(detector.0.load(Relaxed), 1);
    bridge.close().await
}

struct Encoder;
impl VideoEncoderProvider for Encoder {
    fn name(&self) -> &'static str {
        "encoder"
    }
    fn encode(&self, _: &VideoFrame) -> Result<Vec<Bytes>, ChannelError> {
        Ok(vec![Bytes::from_static(&[7]), Bytes::from_static(&[5])])
    }
}
// Python: tests/voice/realtime/test_realtime_bridge.py::test_bridge_sends_encoded_video_through_the_public_call_track
#[tokio::test]
async fn avatar_uses_the_negotiated_public_output() -> Result<(), ChannelError> {
    let owner = Arc::new(MockRealtimeTransport::new());
    let voice: Arc<dyn VoiceBackend> = Arc::<MockRealtimeTransport>::clone(&owner);
    let out = Arc::new(MockVideoBackend::default());
    let video = Arc::new(
        CallVideoBackend::new(Arc::downgrade(&voice))
            .with_output(Arc::<MockVideoBackend>::clone(&out)),
    );
    let user = session("a")?;
    let track = Arc::new(VideoSession::new(
        user.id.clone(),
        user.room_id.clone(),
        user.participant_id.clone(),
        user.channel_id.clone(),
        VideoSessionOptions::default(),
    ));
    video.add(&user, Arc::clone(&track))?;
    let provider = Arc::new(Provider::default());
    let avatar = Arc::new(MockAvatarProvider::new(MockAvatarProviderOptions::default()));
    let bridge = RealtimeAVBridge::new(
        Arc::<Provider>::clone(&provider),
        voice,
        RealtimeAVBridgeOptions {
            avatar: Some(Arc::<MockAvatarProvider>::clone(&avatar)),
            video_backend: Some(Arc::<CallVideoBackend>::clone(&video)),
            encoder: Some(Arc::new(Encoder)),
            ..Default::default()
        },
    );
    let peer = bridge
        .connect(user, BridgeConnectOptions::default())
        .await?;
    provider
        .simulate_audio(&peer, Bytes::from_static(&[1, 0, 2, 0]))
        .await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while out.sent_video().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(
        out.sent_video(),
        vec![(
            "a".into(),
            Bytes::from_static(&[0, 0, 0, 1, 7, 0, 0, 0, 1, 5])
        )]
    );
    video.ended(&track);
    provider.simulate_video(&peer, frame()?).await;
    bridge.close().await?;
    assert_eq!(out.sent_video().len(), 1);
    assert!(!avatar.is_started());
    Ok(())
}
