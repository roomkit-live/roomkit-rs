//! Conference vision through the public transport, hooks and AI channel.
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ConferenceChannel, ConferenceChannelOptions,
    CreateRoomOptions, ProcessInboundOptions, RoomKit, RoomKitOptions, TrackKind,
    conference::{MockConferenceBackend, SimulateTrackPublishedOptions},
    framework_aware,
    model::{ChannelId, ChannelType, InboundMessage, ParticipantId, RoomId, TextContent},
    testing::{RecordingTransport, RecordingTransportOptions},
    video::{
        VideoFrame, VideoFrameOptions, VideoFuture, VideoPipelineConfig, VisionProvider,
        VisionResult,
    },
};
use roomkit_ai::{
    AiChannel, AiChannelOptions, MockAiProvider, MockAiProviderOptions,
    vision::{MockVisionProvider, MockVisionProviderOptions},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, mpsc};

struct Meeting {
    kit: RoomKit,
    backend: Arc<MockConferenceBackend>,
    channel: ConferenceChannel,
    room: RoomId,
    alice: ParticipantId,
    results: mpsc::UnboundedReceiver<roomkit::FrameworkEvent>,
}

impl Meeting {
    async fn new(options: ConferenceChannelOptions) -> Result<Self, ChannelError> {
        let kit = RoomKit::new(RoomKitOptions::default());
        let backend = Arc::new(MockConferenceBackend::default());
        let id = ChannelId::new("call")?;
        let channel = ConferenceChannel::new(
            id.clone(),
            Arc::<MockConferenceBackend>::clone(&backend),
            options,
        )?;
        kit.register_channel(framework_aware(channel.clone()))?;
        let (tx, results) = mpsc::unbounded_channel();
        kit.on("video_vision_result", move |event| {
            drop(tx.send(event));
            async {}
        })?;
        let room = kit.create_room(CreateRoomOptions::default()).await?.id;
        kit.attach_channel(&room, &id, AttachChannelOptions::default())
            .await?;
        let alice = ParticipantId::new("alice")?;
        backend
            .simulate_participant_joined(
                &room,
                &alice,
                roomkit::conference::SimulateParticipantJoinedOptions::default(),
            )
            .await;
        Ok(Self {
            kit,
            backend,
            channel,
            room,
            alice,
            results,
        })
    }

    async fn publish(&self, kind: TrackKind) -> Result<roomkit::ConferenceTrack, ChannelError> {
        self.backend
            .simulate_track_published(
                &self.room,
                &self.alice,
                SimulateTrackPublishedOptions {
                    kind,
                    ..Default::default()
                },
            )
            .await
    }

    async fn agent(&self) -> Result<MockAiProvider, ChannelError> {
        let input = ChannelId::new("sms")?;
        self.kit.register_channel(RecordingTransport::new(
            input.clone(),
            ChannelType::SMS,
            RecordingTransportOptions::default(),
        ))?;
        let ai = ChannelId::new("agent")?;
        let model = MockAiProvider::new(MockAiProviderOptions::default());
        self.kit.register_channel(AiChannel::new(
            ai.clone(),
            model.clone(),
            AiChannelOptions::default(),
        )?)?;
        for channel in [&input, &ai] {
            self.kit
                .attach_channel(&self.room, channel, AttachChannelOptions::default())
                .await?;
        }
        Ok(model)
    }
    async fn ask(&self, model: &MockAiProvider) -> Result<String, ChannelError> {
        let n = model.calls().len();
        self.kit
            .process_inbound(
                InboundMessage::new(
                    ChannelId::new("sms")?,
                    "+15550000001",
                    TextContent::new("What is on the screen?"),
                ),
                ProcessInboundOptions {
                    room_id: Some(self.room.clone()),
                    ..Default::default()
                },
            )
            .await?;
        let calls = model.calls();
        assert_eq!(calls.len(), n + 1);
        Ok(calls
            .last()
            .ok_or("no call")?
            .messages
            .last()
            .ok_or("no message")?
            .text())
    }
    async fn result(&mut self) -> Result<roomkit::FrameworkEvent, ChannelError> {
        tokio::time::timeout(Duration::from_secs(3), self.results.recv())
            .await?
            .ok_or_else(|| "no event".into())
    }
}
fn frame(seq: u32) -> Result<VideoFrame, ChannelError> {
    Ok(VideoFrame::new(
        vec![1, 2, 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            sequence: seq.into(),
            timestamp_ms: Some(f64::from(seq)),
            ..Default::default()
        },
    )?)
}

// Python: tests/conference/test_conference_vision.py::test_the_next_turn_reads_the_shared_screen_only_while_it_is_live
#[tokio::test]
async fn the_next_turn_reads_the_shared_screen_only_while_it_is_live() -> Result<(), ChannelError> {
    let provider = MockVisionProvider::new(MockVisionProviderOptions {
        descriptions: Some(vec!["a diagram".into()]),
        ..Default::default()
    });
    let mut m = Meeting::new(ConferenceChannelOptions {
        stt: Some(Arc::new(super::media::Listener)),
        // This recognizer simulates a failed close when it is channel-owned.
        close_providers: false,
        video_pipeline: Some(VideoPipelineConfig {
            vision: Some(Arc::new(provider)),
            ..Default::default()
        }),
        vision_kinds: Some(vec![TrackKind::ScreenShare]),
        ..Default::default()
    })
    .await?;
    let model = m.agent().await?;
    let mic = m.publish(TrackKind::Audio).await?;
    let cam = m.publish(TrackKind::Video).await?;
    let screen = m.publish(TrackKind::ScreenShare).await?;
    assert!(!m.backend.subscriptions().contains(&cam.id));
    assert_eq!(m.channel.active_lanes().len(), 1);
    assert!(m.channel.active_lanes().contains_key(&mic.id));
    assert!(m.backend.simulate_video(&screen, &frame(0)?).await);
    let event = m.result().await?;
    assert_eq!(event.data["participant_id"], "alice");
    assert_eq!(event.data["track_id"], screen.id);
    assert_eq!(model.calls().len(), 0);
    assert!(
        m.ask(&model)
            .await?
            .contains("<vision>\nDescription: Screen share of alice: a diagram")
    );
    m.backend.simulate_track_muted(&screen.id).await?;
    assert!(!m.ask(&model).await?.contains("<vision>"));
    m.backend.simulate_track_unmuted(&screen.id).await?;
    assert!(m.backend.simulate_video(&screen, &frame(1)?).await);
    assert_ne!(
        m.result().await?.data["session_id"],
        event.data["session_id"]
    );
    m.backend.simulate_participant_left(&m.room, &m.alice).await;
    assert!(!m.ask(&model).await?.contains("<vision>"));
    m.channel.unplug_vision().await;
    assert!(m.backend.subscriptions().contains(&mic.id));
    m.channel.close().await?;
    m.kit.close().await?;
    Ok(())
}

struct Delayed {
    started: mpsc::UnboundedSender<u64>,
    resume: Notify,
}
impl VisionProvider for Delayed {
    fn analyze_frame<'a>(
        &'a self,
        frame: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a roomkit::model::Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async move {
            self.started.send(frame.sequence)?;
            if frame.sequence == 1 {
                self.resume.notified().await;
            }
            Ok(VisionResult::new(frame.sequence.to_string()))
        })
    }
}

// Python: tests/conference/test_conference_vision.py::test_per_room_bound_and_latest_pending_frame
#[tokio::test]
async fn per_room_bound_and_latest_pending_frame() -> Result<(), ChannelError> {
    let (started, mut requests) = mpsc::unbounded_channel();
    let vision = Arc::new(Delayed {
        started,
        resume: Notify::new(),
    });
    let mut m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::<Delayed>::clone(&vision)),
        max_concurrent_analyses: 1,
        vision_interval_ms: 0.,
        ..Default::default()
    })
    .await?;
    let a = m.publish(TrackKind::Video).await?;
    let b = m.publish(TrackKind::ScreenShare).await?;
    assert!(m.backend.simulate_video(&a, &frame(1)?).await);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), requests.recv()).await?,
        Some(1)
    );
    for i in 2..5 {
        assert!(m.backend.simulate_video(&b, &frame(i)?).await);
        tokio::task::yield_now().await;
    }
    let other = m.kit.create_room(CreateRoomOptions::default()).await?.id;
    m.kit
        .attach_channel(
            &other,
            &m.channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await?;
    m.backend
        .simulate_participant_joined(
            &other,
            &m.alice,
            roomkit::conference::SimulateParticipantJoinedOptions::default(),
        )
        .await;
    let c = m
        .backend
        .simulate_track_published(
            &other,
            &m.alice,
            SimulateTrackPublishedOptions {
                kind: TrackKind::Video,
                ..Default::default()
            },
        )
        .await?;
    assert!(m.backend.simulate_video(&c, &frame(5)?).await);
    assert_eq!(m.result().await?.room_id, Some(other));
    assert_eq!(requests.try_recv()?, 5);
    vision.resume.notify_one();
    assert_eq!(m.result().await?.data["description"], "1");
    assert_eq!(m.result().await?.data["description"], "4");
    assert_eq!(requests.try_recv()?, 4);
    m.kit.close().await?;
    Ok(())
}

struct Decoder(std::sync::atomic::AtomicUsize);
impl roomkit::video::VideoDecoderProvider for Decoder {
    fn name(&self) -> &'static str {
        "conference-test"
    }
    fn decode(&self, input: &VideoFrame) -> Result<Option<VideoFrame>, ChannelError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(frame(u32::try_from(input.sequence)?)?))
    }
}

// Python: tests/conference/test_conference_vision.py::test_decode_precedes_per_track_sampling
#[tokio::test]
async fn decode_precedes_per_track_sampling() -> Result<(), ChannelError> {
    let vision = Arc::new(MockVisionProvider::default());
    let decoder = Arc::new(Decoder(std::sync::atomic::AtomicUsize::new(0)));
    let mut m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::<MockVisionProvider>::clone(&vision)),
        video_pipeline: Some(VideoPipelineConfig {
            decoder: Some(Arc::<Decoder>::clone(&decoder)),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let cam = m.publish(TrackKind::Video).await?;
    let screen = m.publish(TrackKind::ScreenShare).await?;
    for (track, ts) in [
        (&cam, 0),
        (&cam, 1999),
        (&screen, 1999),
        (&screen, 1),
        (&cam, 2000),
    ] {
        let mut encoded = frame(ts)?;
        encoded.codec = "h264".into();
        assert!(m.backend.simulate_video(track, &encoded).await);
        if ts == 0 || ts == 2000 || (track.id == screen.id && ts == 1999) {
            assert_eq!(m.result().await?.data["track_id"], track.id);
        }
    }
    assert_eq!(decoder.0.load(std::sync::atomic::Ordering::Relaxed), 5);
    let calls = vision.calls();
    assert_eq!(
        calls.iter().map(|v| v.sequence).collect::<Vec<_>>(),
        [0, 1999, 2000]
    );
    assert!(calls.iter().all(VideoFrame::is_raw));
    m.kit.close().await?;
    Ok(())
}

#[test]
fn refuse_encrypted_video_and_invalid_limits() -> Result<(), ChannelError> {
    for options in [
        ConferenceChannelOptions {
            e2ee: true,
            vision: Some(Arc::new(MockVisionProvider::default())),
            ..Default::default()
        },
        ConferenceChannelOptions {
            vision_kinds: Some(vec![TrackKind::Audio]),
            ..Default::default()
        },
        ConferenceChannelOptions {
            max_concurrent_analyses: 0,
            ..Default::default()
        },
    ] {
        let result = ConferenceChannel::<roomkit::InMemoryStore>::new(
            ChannelId::new("call")?,
            Arc::new(MockConferenceBackend::default()),
            options,
        );
        assert!(matches!(result, Err(roomkit::RoomKitError::Value(_))));
    }
    Ok(())
}

// Python: tests/conference/test_conference_vision.py::test_departure_during_video_subscription
#[tokio::test(start_paused = true)]
async fn departure_during_video_subscription() -> Result<(), ChannelError> {
    let m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::new(MockVisionProvider::new(
            MockVisionProviderOptions::default(),
        ))),
        ..Default::default()
    })
    .await?;
    m.backend.delay("subscribe_track", 10.)?;
    let publish = m.publish(TrackKind::Video);
    tokio::pin!(publish);
    tokio::select! {
        biased;
        _ = &mut publish => panic!("subscription did not wait"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    m.backend.simulate_participant_left(&m.room, &m.alice).await;
    let track = publish.await?;
    assert!(!m.backend.subscriptions().contains(&track.id));
    m.kit.close().await?;
    Ok(())
}

// Python: tests/conference/test_conference_vision.py::test_unpublished_screen_is_not_recovered_by_hotplug
#[tokio::test]
async fn unplugged_screen_is_not_recovered_by_hotplug() -> Result<(), ChannelError> {
    let m = Meeting::new(ConferenceChannelOptions::default()).await?;
    let screen = m.publish(TrackKind::ScreenShare).await?;
    m.backend.simulate_track_unpublished(&screen.id).await;
    m.channel
        .plug_vision(Arc::new(MockVisionProvider::new(
            MockVisionProviderOptions::default(),
        )))
        .await?;
    assert!(!m.backend.subscriptions().contains(&screen.id));
    m.kit.close().await?;
    Ok(())
}

struct HeldDecoder {
    entered: Notify,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    events: mpsc::UnboundedSender<&'static str>,
}

impl roomkit::video::VideoDecoderProvider for HeldDecoder {
    fn name(&self) -> &'static str {
        "held-decoder"
    }
    fn decode(&self, _input: &VideoFrame) -> Result<Option<VideoFrame>, ChannelError> {
        self.entered.notify_one();
        self.release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(3))?;
        self.events.send("decoded")?;
        Ok(None)
    }
    fn reset_session(&self, _session_id: &str) {
        let _ = self.events.send("reset");
    }
    fn close(&self) -> Result<(), ChannelError> {
        self.events.send("closed")?;
        Ok(())
    }
}

#[tokio::test]
async fn a_frame_in_decode_holds_the_session_until_its_callback_returns() -> Result<(), ChannelError>
{
    let (events, mut history) = mpsc::unbounded_channel();
    let (release, wait) = std::sync::mpsc::channel();
    let decoder = Arc::new(HeldDecoder {
        entered: Notify::new(),
        release: std::sync::Mutex::new(wait),
        events,
    });
    let m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::new(MockVisionProvider::default())),
        video_pipeline: Some(VideoPipelineConfig {
            decoder: Some(Arc::<HeldDecoder>::clone(&decoder)),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let cam = m.publish(TrackKind::Video).await?;
    let id = cam.id.clone();
    let mut encoded = frame(1)?;
    encoded.codec = "h264".into();
    let backend = Arc::clone(&m.backend);
    let delivery = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(backend.simulate_video(&cam, &encoded))
    });
    tokio::time::timeout(Duration::from_secs(2), decoder.entered.notified()).await?;
    m.backend.simulate_track_unpublished(&id).await;
    tokio::task::yield_now().await;
    release.send(())?;
    assert!(delivery.await?);
    m.channel.close().await?;
    assert_eq!(history.try_recv()?, "decoded");
    assert_eq!(history.try_recv()?, "reset");
    assert_eq!(history.try_recv()?, "closed");
    m.kit.close().await?;
    Ok(())
}

// Python: tests/conference/test_conference_vision.py::test_restoring_access_during_subscribe_preserves_the_new_subscription
#[tokio::test(start_paused = true)]
async fn restoring_access_during_subscribe_preserves_the_new_subscription()
-> Result<(), ChannelError> {
    use roomkit::model::Access;
    let mut m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::new(MockVisionProvider::default())),
        ..Default::default()
    })
    .await?;
    m.backend.delay("subscribe_track", 10.)?;
    let publish = m.publish(TrackKind::Video);
    let change = async {
        let id = ChannelId::new("call")?;
        for access in [Access::None, Access::ReadWrite] {
            tokio::time::sleep(Duration::from_secs(1)).await;
            m.kit
                .set_access(&m.room, &id, access, roomkit::SetAccessOptions::default())
                .await?;
        }
        Ok::<_, ChannelError>(())
    };
    let (track, changes) = tokio::join!(publish, change);
    changes?;
    let track = track?;
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(m.backend.simulate_video(&track, &frame(0)?).await);
    assert_eq!(m.result().await?.data["track_id"], track.id);
    m.kit.close().await?;
    Ok(())
}

// Python: tests/conference/test_conference_vision.py::test_a_result_hook_outlives_its_source_but_not_its_result
#[tokio::test]
async fn a_hook_can_finish_after_its_camera_is_muted() -> Result<(), ChannelError> {
    let mut m = Meeting::new(ConferenceChannelOptions {
        vision: Some(Arc::new(MockVisionProvider::new(
            MockVisionProviderOptions {
                descriptions: Some(vec!["private".into()]),
                ..Default::default()
            },
        ))),
        ..Default::default()
    })
    .await?;
    let model = m.agent().await?;
    let cam = m.publish(TrackKind::Video).await?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let resume = Arc::new(Notify::new());
    let wait = Arc::clone(&resume);
    m.kit.hook(
        roomkit::HookTrigger::OnVisionResult,
        move |_: roomkit::video::VisionEvent, _| {
            let (tx, wait) = (tx.clone(), Arc::clone(&wait));
            async move {
                assert!(tx.send("started").is_ok());
                wait.notified().await;
                assert!(tx.send("finished").is_ok());
            }
        },
        roomkit::HookOptions {
            name: "moderate".into(),
            ..Default::default()
        },
    )?;
    assert!(m.backend.simulate_video(&cam, &frame(0)?).await);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv()).await?,
        Some("started")
    );
    m.backend.simulate_track_muted(&cam.id).await?;
    resume.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv()).await?,
        Some("finished")
    );
    assert!(!m.ask(&model).await?.contains("<vision>"));
    assert!(m.results.try_recv().is_err());
    m.kit.close().await?;
    Ok(())
}

// Python: tests/conference/test_conference_vision.py::test_a_publication_pending_on_the_join_follows_what_the_channel_consumes_after_it
#[tokio::test(start_paused = true)]
async fn a_publication_pending_on_the_first_join_follows_the_current_binding()
-> Result<(), ChannelError> {
    use roomkit::model::Access;
    for unplug in [false, true] {
        let kit = RoomKit::new(RoomKitOptions::default());
        let backend = Arc::new(MockConferenceBackend::default());
        let id = ChannelId::new("pending")?;
        let channel = ConferenceChannel::new(
            id.clone(),
            Arc::<MockConferenceBackend>::clone(&backend),
            ConferenceChannelOptions {
                vision: Some(Arc::new(MockVisionProvider::default())),
                ..Default::default()
            },
        )?;
        kit.register_channel(framework_aware(channel.clone()))?;
        let room = kit.create_room(CreateRoomOptions::default()).await?.id;
        kit.attach_channel(&room, &id, AttachChannelOptions::default())
            .await?;
        roomkit::testing::idle(&kit).await;
        backend.delay("join_as_bot", 10.)?;
        let alice = ParticipantId::new("alice")?;
        let join = backend.simulate_track_published(
            &room,
            &alice,
            SimulateTrackPublishedOptions {
                kind: TrackKind::Video,
                ..Default::default()
            },
        );
        let change = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if unplug {
                tokio::time::timeout(Duration::from_secs(2), channel.unplug_vision()).await?;
            } else {
                for access in [Access::None, Access::ReadWrite] {
                    kit.set_access(&room, &id, access, roomkit::SetAccessOptions::default())
                        .await?;
                    tokio::task::yield_now().await;
                }
            }
            Ok::<_, ChannelError>(())
        };
        let (track, changed) = tokio::join!(join, change);
        changed?;
        assert_eq!(backend.simulate_video(&track?, &frame(0)?).await, !unplug);
        kit.close().await?;
    }
    Ok(())
}
