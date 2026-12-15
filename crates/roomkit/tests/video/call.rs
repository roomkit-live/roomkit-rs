//! Exercise incoming calls through both sides of an injected backend.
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
        self.kit
            .join(
                &self.id,
                &call.channel_id.clone(),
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
    let err = r.join("carol", true).await.unwrap_err();
    assert!(err.to_string().contains("max bridge participants"), "{err}");
    r.kit.leave(&bob).await?;
    let _dave = r.join("dave", true).await?;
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
