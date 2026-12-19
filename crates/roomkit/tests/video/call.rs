//! Exercise incoming calls through both sides of an injected backend.
#[path = "call/avatar.rs"]
mod avatar;
use super::{Analysis, Camera, frame};
use roomkit::{
    AttachChannelOptions, AudioVideoChannel, AudioVideoChannelOptions, Channel, ChannelError,
    CreateRoomOptions, RoomKit, RoomKitOptions, VoiceChannelOptions, framework_aware,
    model::{ChannelId, ChannelType, RoomId},
    video::{
        AudioVideoBackend, VideoBackend, VideoBridgeConfig, VideoFrame, VideoPipelineConfig,
        VideoTransformProvider,
    },
    voice::{AudioBridgeConfig, JoinOptions, VoiceSession},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

#[path = "../support/calls.rs"]
mod calls;
use calls::Calls;

struct Room {
    kit: RoomKit,
    id: RoomId,
    backend: Arc<Calls>,
    output: Arc<Camera>,
    channel: AudioVideoChannel,
}
impl Room {
    async fn open(options: AudioVideoChannelOptions) -> Result<Self, ChannelError> {
        let kit = RoomKit::new(RoomKitOptions::default());
        let output = Arc::new(Camera::default());
        let backend = Calls::new(Some(Arc::<Camera>::clone(&output)));
        let channel = AudioVideoChannel::new(
            ChannelId::new("call")?,
            Arc::<Calls>::clone(&backend),
            options,
        )?;
        kit.register_channel(framework_aware(channel.clone()))?;
        let room = kit.create_room(CreateRoomOptions::default()).await?;
        kit.attach_channel(
            &room.id,
            &channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await?;
        Ok(Self {
            kit,
            id: room.id,
            backend,
            output,
            channel,
        })
    }
    async fn join(&self, who: &str, video: bool) -> Result<Arc<VoiceSession>, ChannelError> {
        let call = self.backend.incoming(&self.id, who, video)?;
        self.admit(call).await
    }
    async fn admit(&self, call: Arc<VoiceSession>) -> Result<Arc<VoiceSession>, ChannelError> {
        self.kit
            .join(
                &self.id,
                &self.channel.channel_id(),
                JoinOptions {
                    session: Some(call),
                    ..Default::default()
                },
            )
            .await
    }
}

// Python: tests/test_av_channel.py::TestAVVideoBridgeCapacity
#[tokio::test]
async fn a_call_the_audio_bridge_refuses_leaves_its_video_bridge_seat_free()
-> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions {
        voice_kwargs: VoiceChannelOptions {
            bridge: Some(AudioBridgeConfig {
                max_participants: 2,
                ..Default::default()
            }),
            ..Default::default()
        },
        video_bridge: Some(VideoBridgeConfig {
            max_participants: 2,
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let _alice = r.join("alice", true).await?;
    let bob = r.join("bob", false).await?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    r.kit.hook(
        roomkit::HookTrigger::OnVideoSessionStarted,
        move |event: roomkit::video::VideoSessionEvent<true>, _| {
            if event.participant_id.as_str() == "carol" {
                drop(tx.send(event.participant_id));
            }
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let carol = r.backend.incoming(&r.id, "carol", true)?;
    let err = r.admit(Arc::clone(&carol)).await.unwrap_err();
    assert!(err.to_string().contains("max bridge participants"), "{err}");
    r.kit.leave(&bob).await?;
    roomkit::testing::idle(&r.kit).await;
    assert!(starts.try_recv().is_err());
    r.admit(carol).await?;
    roomkit::testing::idle(&r.kit).await;
    assert_eq!(starts.try_recv()?.as_str(), "carol");
    r.kit.close().await?;
    Ok(())
}

// Python: tests/test_av_channel.py::TestAVVideoBridgeCapacity
#[tokio::test]
async fn a_call_past_the_video_bridge_s_max_participants_is_not_bound() -> Result<(), ChannelError>
{
    let r = Room::open(AudioVideoChannelOptions {
        video_bridge: Some(VideoBridgeConfig {
            max_participants: 1,
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let alice = r.join("alice", true).await?;
    let err = r.join("bob", true).await.unwrap_err();
    assert!(err.to_string().contains("max bridge participants"), "{err}");
    assert_eq!(
        r.backend.disconnects.load(Relaxed),
        0,
        "an incoming connection belongs to the caller"
    );
    r.kit.leave(&alice).await?;
    let _carol = r.join("carol", true).await?;
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn the_bridge_relays_only_to_other_live_video_participants() -> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions {
        video_bridge: Some(VideoBridgeConfig::default()),
        ..Default::default()
    })
    .await?;
    let _alice = r.join("alice", true).await?;
    let _bob = r.join("bob", false).await?;
    let carol = r.join("carol", true).await?;
    let alice = r
        .backend
        .tracks
        .get_session("alice")
        .ok_or("missing video")?;
    let mut keyframe = frame()?;
    keyframe.keyframe = true;
    r.backend.tracks.deliver(&alice, &keyframe);
    assert_eq!(r.output.sent.load(Relaxed), 1);
    r.kit.leave(&carol).await?;
    r.backend.tracks.deliver(&alice, &keyframe);
    assert_eq!(r.output.sent.load(Relaxed), 1);
    r.kit.close().await?;
    Ok(())
}

struct Replace;
impl VideoTransformProvider for Replace {
    fn name(&self) -> &'static str {
        "change pixel"
    }
    fn transform(&self, input: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        let mut output = input.clone();
        output.data = vec![7].into();
        Ok(output)
    }
}
// Python: tests/test_av_channel.py::TestAudioVideoChannel
#[tokio::test]
async fn video_frames_delivered_to_taps_and_vision_are_scoped_to_the_call()
-> Result<(), ChannelError> {
    let vision = Arc::new(Analysis::default());
    let r = Room::open(AudioVideoChannelOptions {
        video_pipeline: Some(VideoPipelineConfig {
            transforms: vec![Arc::new(Replace)],
            ..Default::default()
        }),
        vision: Some(Arc::<Analysis>::clone(&vision)),
        ..Default::default()
    })
    .await?;
    assert_eq!(r.channel.channel_type(), ChannelType::AUDIO_VIDEO);
    assert_eq!(r.backend.video().name(), "phone video");
    assert_eq!(r.channel.info()["backend"], "phone");
    assert!(r.channel.capabilities().supports_audio && r.channel.capabilities().supports_video);
    let seen = Arc::new(AtomicUsize::new(0));
    let taps = Arc::clone(&seen);
    r.channel
        .add_video_media_tap(Arc::new(move |session, frame| {
            assert_eq!(session.participant_id.as_str(), "alice");
            assert_eq!(frame.data.as_ref(), [7]);
            taps.fetch_add(1, Relaxed);
        }));
    let call = r.join("alice", true).await?;
    let video = r
        .backend
        .tracks
        .get_session("alice")
        .ok_or("missing video")?;
    r.backend.tracks.deliver(&video, &frame()?);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while r.channel.get_last_vision_result("alice").is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    r.kit.leave(&call).await?;
    assert!(r.channel.get_last_vision_result("alice").is_none());
    let replacement = r.join("alice", true).await?;
    r.backend.tracks.ready(&video);
    r.backend.tracks.deliver(&video, &frame()?);
    r.backend.tracks.disconnect(&video).await?;
    assert_eq!(r.backend.disconnects.load(Relaxed), 1);
    assert_eq!(seen.load(Relaxed), 1);
    assert!(r.channel.bound_input(&replacement).is_some());
    r.kit.close().await?;
    assert_eq!(vision.0.load(Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn a_retired_voice_session_cannot_claim_a_replacement_track() -> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions::default()).await?;
    let old = r.join("alice", true).await?;
    r.kit.leave(&old).await?;
    let current = r.backend.incoming(&r.id, "alice", true)?;
    assert!(r.admit(old).await.is_err());
    r.admit(current).await?;
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn an_incoming_call_announces_both_paths_in_the_admitted_room() -> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions {
        voice_kwargs: VoiceChannelOptions {
            bridge: Some(AudioBridgeConfig::default()),
            ..Default::default()
        },
        video_bridge: Some(VideoBridgeConfig::default()),
        ..Default::default()
    })
    .await?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    r.kit.hook(
        roomkit::HookTrigger::OnSessionStarted,
        move |event: roomkit::SessionStartedEvent, _| {
            drop(tx.send(event));
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let (video_tx, mut videos) = tokio::sync::mpsc::unbounded_channel();
    r.kit.on("video_session_started", move |event| {
        drop(video_tx.send(event.room_id));
        async {}
    })?;
    let lobby = RoomId::new("lobby")?;
    let incoming = r.backend.incoming(&lobby, "alice", true)?;
    let call = r.admit(Arc::clone(&incoming)).await?;
    roomkit::testing::idle(&r.kit).await;
    let event = starts.try_recv()?;
    assert_eq!(event.room_id, r.id);
    assert!(Arc::ptr_eq(&event.session.ok_or("no session")?, &incoming));
    assert_eq!(videos.try_recv()?.as_ref(), Some(&r.id));
    assert_eq!(call.room_id, lobby);
    r.kit.leave(&call).await?;
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn the_start_hook_keeps_the_voice_identity_for_session_greetings() -> Result<(), ChannelError>
{
    let r = Room::open(AudioVideoChannelOptions::default()).await?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    r.kit.hook(
        roomkit::HookTrigger::OnSessionStarted,
        move |event: roomkit::SessionStartedEvent, _| {
            drop(tx.send(event.channel_type));
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let call = r.join("alice", true).await?;
    r.kit.leave(&call).await?;
    roomkit::testing::idle(&r.kit).await;
    assert_eq!(starts.try_recv()?, ChannelType::VOICE);
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn hanging_up_through_video_releases_voice_even_without_a_remote_callback()
-> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions::default()).await?;
    let alice = r.join("alice", true).await?;
    let video = r
        .backend
        .tracks
        .get_session("alice")
        .ok_or("missing video")?;
    r.backend.tracks.disconnect(&video).await?;
    assert!(r.channel.bound_input(&alice).is_none());
    r.kit.leave(&alice).await?;
    assert_eq!(r.backend.disconnects.load(Relaxed), 1);
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_combined_channel_reports_a_video_shutdown_failure() -> Result<(), ChannelError> {
    struct Fails;
    impl VideoTransformProvider for Fails {
        fn name(&self) -> &'static str {
            "failed release"
        }
        fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
            Ok(frame.clone())
        }
        fn close(&self) -> Result<(), ChannelError> {
            Err("video release failed".into())
        }
    }
    let r = Room::open(AudioVideoChannelOptions {
        video_pipeline: Some(VideoPipelineConfig {
            transforms: vec![Arc::new(Fails)],
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let error = r.channel.close_for_kit().await.unwrap_err();
    assert!(
        error.to_string().contains("video release failed"),
        "{error}"
    );
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_call_shares_its_view_only_with_its_own_room_until_hangup() -> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions {
        vision: Some(Arc::new(Analysis::default())),
        ..Default::default()
    })
    .await?;
    let other = r.kit.create_room(CreateRoomOptions::default()).await?;
    r.kit
        .attach_channel(
            &other.id,
            &r.channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await?;
    let wiring = r.kit.turn_executor().wiring();
    let load = wiring.build_room_vision_loader();
    let own = wiring
        .hook_context(&r.id, roomkit::HookTrigger::OnVisionResult, None)
        .await
        .ok_or("missing room")?;
    let other = wiring
        .hook_context(&other.id, roomkit::HookTrigger::OnVisionResult, None)
        .await
        .ok_or("missing second room")?;
    let call = r.join("alice", true).await?;
    let video = r
        .backend
        .tracks
        .get_session("alice")
        .ok_or("missing video")?;
    assert_eq!(load(own.clone()).await?, None);
    r.backend.tracks.deliver(&video, &frame()?);
    roomkit::testing::idle(&r.kit).await;
    assert!(
        load(own.clone())
            .await?
            .is_some_and(|note| note.contains("Description: blue"))
    );
    assert_eq!(load(other).await?, None);
    let mut detached = own.clone();
    detached.bindings.clear();
    assert_eq!(load(detached).await?, None);
    r.kit.leave(&call).await?;
    assert_eq!(load(own).await?, None);
    r.kit.close().await?;
    Ok(())
}

mod transfer;
