//! Provider video follows the actual voice session, including during teardown.
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, CreateRoomOptions, RoomKit, RoomKitOptions,
    model::{ChannelId, ChannelType, Metadata, ParticipantId},
    video::{
        VideoFrame, VideoFrameOptions, VideoFuture, VisionProvider, VisionResult,
        setup_realtime_vision,
    },
    voice::{VoiceSession, VoiceSessionOptions},
};
use roomkit_realtime::{
    MockRealtimeAudioVideoProvider, MockRealtimeTransport, RealtimeAudioVideoChannel,
    RealtimeAudioVideoChannelOptions,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

#[derive(Default)]
struct Analyzer(AtomicUsize);
impl VisionProvider for Analyzer {
    fn analyze_frame<'a>(
        &'a self,
        _: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async { Ok(VisionResult::new("a blue sign".into())) })
    }
    fn close(&self) -> VideoFuture<'_> {
        self.0.fetch_add(1, Relaxed);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn provider_video_reaches_the_right_room_and_stops_with_the_session()
-> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let provider = Arc::new(MockRealtimeAudioVideoProvider::default());
    let vision = Arc::new(Analyzer::default());
    let channel = RealtimeAudioVideoChannel::new(
        ChannelId::new("avatar")?,
        Arc::<MockRealtimeAudioVideoProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAudioVideoChannelOptions {
            vision: Some(Arc::<Analyzer>::clone(&vision)),
            vision_interval_ms: 0,
            ..Default::default()
        },
    )?;
    assert_eq!(channel.channel_type(), ChannelType::REALTIME_AUDIO_VIDEO);
    assert!(channel.capabilities().supports_video && channel.capabilities().supports_audio);
    assert_eq!(channel.info()["vision"], "Analyzer");
    let (tx, mut taps) = tokio::sync::mpsc::unbounded_channel();
    channel.add_video_media_tap(Arc::new(move |session, frame| {
        drop(tx.send((session.id.clone(), frame)));
    }));
    kit.register_channel(channel.clone())?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(
        &room.id,
        &channel.channel_id(),
        AttachChannelOptions::default(),
    )
    .await?;
    setup_realtime_vision(
        &kit,
        room.id.clone(),
        channel.channel_id(),
        roomkit::video::SetupRealtimeVisionOptions::default(),
    )?;
    let session = channel
        .start_session(
            room.id.clone(),
            ParticipantId::new("alice")?,
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await?;
    let other = Arc::new(VoiceSession::new(
        session.id.clone(),
        room.id.clone(),
        session.participant_id.clone(),
        channel.channel_id(),
        VoiceSessionOptions::default(),
    ));
    let frame = VideoFrame::new(vec![1].into(), VideoFrameOptions::default())?;
    provider.simulate_video(&other, frame.clone()).await;
    assert!(taps.try_recv().is_err());
    provider.simulate_video(&session, frame.clone()).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), taps.recv()).await?,
        Some((session.id.clone(), frame.clone()))
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while provider.injected_texts().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let texts = provider.injected_texts();
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].0, session.id);
    assert!(texts[0].1.contains("Description: a blue sign"));
    assert!(channel.get_last_vision_result(&session.id).is_some());
    check_agent_view(&kit, &room.id).await?;
    channel.end_session(&session).await;
    provider.simulate_video(&session, frame).await;
    assert!(taps.try_recv().is_err());
    assert!(channel.get_last_vision_result(&session.id).is_none());
    kit.close().await?;
    assert_eq!(vision.0.load(Relaxed), 1);
    Ok(())
}

// Python: tests/test_video_ai_integration.py::test_every_video_host_feeds_the_turn
async fn check_agent_view(
    kit: &RoomKit,
    room: &roomkit::model::RoomId,
) -> Result<(), ChannelError> {
    use roomkit::{
        ProcessInboundOptions,
        model::{InboundMessage, TextContent},
        testing::{RecordingTransport, RecordingTransportOptions},
    };
    use roomkit_ai::{AiChannel, AiChannelOptions, MockAiProvider, MockAiProviderOptions};
    let input = ChannelId::new("sms")?;
    kit.register_channel(RecordingTransport::new(
        input.clone(),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    ))?;
    let ai = ChannelId::new("ai")?;
    let model = MockAiProvider::new(MockAiProviderOptions::default());
    kit.register_channel(AiChannel::new(
        ai.clone(),
        model.clone(),
        AiChannelOptions::default(),
    )?)?;
    for id in [&input, &ai] {
        kit.attach_channel(room, id, AttachChannelOptions::default())
            .await?;
    }
    kit.process_inbound(
        InboundMessage::new(
            input,
            "+15550000001",
            TextContent::new("What is on camera?"),
        ),
        ProcessInboundOptions {
            room_id: Some(room.clone()),
            ..Default::default()
        },
    )
    .await?;
    let calls = model.calls();
    let prompt = calls
        .last()
        .and_then(|c| c.messages.last())
        .ok_or("missing AI turn")?;
    assert!(prompt.text().contains("<vision>\nDescription: a blue sign"));
    Ok(())
}

#[tokio::test]
async fn realtime_av_advertises_its_own_type_and_only_receives_changed_views_of_its_room()
-> Result<(), ChannelError> {
    use roomkit::{
        HookExecution, HookOptions, HookTrigger, SessionStartedEvent, turns::EmitOptions,
    };
    let kit = RoomKit::new(RoomKitOptions::default());
    let provider = Arc::new(MockRealtimeAudioVideoProvider::default());
    let channel = RealtimeAudioVideoChannel::new(
        ChannelId::new("av")?,
        Arc::<MockRealtimeAudioVideoProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAudioVideoChannelOptions::default(),
    )?;
    kit.register_channel(channel.clone())?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnSessionStarted,
        move |event: SessionStartedEvent, _| {
            drop(tx.send(event.channel_type));
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    let second = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(
        &room.id,
        &channel.channel_id(),
        AttachChannelOptions::default(),
    )
    .await?;
    let session = channel
        .start_session(
            room.id.clone(),
            ParticipantId::new("caller")?,
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), starts.recv()).await?,
        Some(ChannelType::REALTIME_AUDIO_VIDEO)
    );
    setup_realtime_vision(
        &kit,
        room.id.clone(),
        channel.channel_id(),
        roomkit::video::SetupRealtimeVisionOptions::default(),
    )?;
    let wiring = channel.turn_wiring().ok_or("channel not wired")?;
    for (id, description) in [
        (&second.id, "secret"),
        (&room.id, "first"),
        (&room.id, "first"),
        (&room.id, ""),
        (&room.id, "last"),
    ] {
        wiring
            .emit(
                "video_vision_result",
                EmitOptions {
                    room_id: Some(id.clone()),
                    data: Some(Metadata::from_iter([(
                        "description".into(),
                        description.into(),
                    )])),
                    ..Default::default()
                },
            )
            .await?;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while provider.injected_texts().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let texts = provider.injected_texts();
    assert_eq!(texts.len(), 2);
    assert!(texts.iter().all(|t| t.0 == session.id && t.2 == "user"));
    assert!(texts[0].1.contains("Description: first"));
    assert!(texts[1].1.contains("Description: last"));
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_start_hook_can_already_receive_provider_video() -> Result<(), ChannelError> {
    use roomkit::{HookExecution, HookOptions, HookTrigger, SessionStartedEvent};
    let kit = RoomKit::new(RoomKitOptions::default());
    let provider = Arc::new(MockRealtimeAudioVideoProvider::default());
    let av = RealtimeAudioVideoChannel::new(
        ChannelId::new("av")?,
        Arc::<MockRealtimeAudioVideoProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAudioVideoChannelOptions::default(),
    )?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    av.add_video_media_tap(Arc::new(move |session, _| {
        drop(tx.send(session.id.clone()));
    }));
    kit.register_channel(av.clone())?;
    let (events, mut starts) = tokio::sync::mpsc::unbounded_channel();
    for name in ["session_started", "video_session_started"] {
        let events = events.clone();
        kit.on(name, move |_| {
            let _ = events.send(name);
            async {}
        })?;
    }
    let frame = VideoFrame::new(vec![1].into(), VideoFrameOptions::default())?;
    kit.hook(
        HookTrigger::OnSessionStarted,
        move |event: SessionStartedEvent, _| {
            let provider = Arc::clone(&provider);
            let frame = frame.clone();
            async move {
                if let Some(session) = event.session {
                    provider.simulate_video(&session, frame).await;
                    tokio::task::yield_now().await;
                }
            }
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(&room.id, &av.channel_id(), AttachChannelOptions::default())
        .await?;
    let call = av
        .start_session(
            room.id,
            ParticipantId::new("alice")?,
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), rx.recv()).await?,
        Some(call.id.clone())
    );
    for name in ["session_started", "video_session_started"] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), starts.recv()).await?,
            Some(name)
        );
    }
    kit.close().await?;
    Ok(())
}

#[test]
fn a_voice_only_mock_supplies_the_inherited_channel_info() -> Result<(), ChannelError> {
    let av = RealtimeAudioVideoChannel::new(
        ChannelId::new("av")?,
        Arc::new(roomkit_realtime::MockRealtimeProvider::default()),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeAudioVideoChannelOptions::default(),
    )?;
    assert_eq!(av.info()["system_prompt"], false);
    av.configure(roomkit_realtime::ConfigureOptions {
        system_prompt: Some("Private instructions".to_owned()),
        voice: Some("voice".to_owned()),
        ..Default::default()
    })?;
    let info = av.info();
    assert_eq!(info["system_prompt"], true);
    assert_eq!(info["voice"], "voice");
    assert_eq!(info["provider"], "MockRealtimeProvider");
    assert_eq!(info["transport"], "MockRealtimeTransport");
    assert_eq!(av.provider_name().as_deref(), Some("MockRealtimeTransport"));
    Ok(())
}
