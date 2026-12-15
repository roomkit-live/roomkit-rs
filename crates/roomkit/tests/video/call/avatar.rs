//! The encoder and asynchronous callback are shared, the tracks are not.
use super::*;
use bytes::Bytes;
use roomkit::{
    model::AudioContent,
    video::{
        AvatarProvider, AvatarStartOptions, FeedAudioOptions, VideoEncoderProvider, VideoFuture,
    },
    voice::{AudioChunk, TtsContext, TtsProvider, VoiceFuture},
};
use std::{sync::OnceLock, time::Duration};

struct Speech;
impl TtsProvider for Speech {
    fn synthesize<'a>(&'a self, _: &'a str, _: Option<&'a str>) -> VoiceFuture<'a, AudioContent> {
        Box::pin(async { Err("expected streaming synthesis".into()) })
    }
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        _: Option<&'a str>,
        _: Option<&'a TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        Box::pin(futures_util::stream::iter([Ok(AudioChunk::new(
            Bytes::copy_from_slice(text.as_bytes()),
        ))]))
    }
}
struct Encoder;
impl VideoEncoderProvider for Encoder {
    fn name(&self) -> &'static str {
        "nal"
    }
    fn encode(&self, _: &VideoFrame) -> Result<Vec<Bytes>, ChannelError> {
        Ok(vec![Bytes::from_static(&[7]), Bytes::from_static(&[5])])
    }
}

#[derive(Default)]
struct Peer {
    asynchronous: bool,
    emit_on_end: bool,
    feeds: AtomicUsize,
    closed: AtomicUsize,
    ready: tokio::sync::Notify,
    callback: OnceLock<Arc<dyn Fn(VideoFrame) + Send + Sync>>,
}
impl Peer {
    fn options(self: &Arc<Self>) -> AudioVideoChannelOptions {
        AudioVideoChannelOptions {
            voice_kwargs: VoiceChannelOptions {
                tts: Some(Arc::new(Speech)),
                ..Default::default()
            },
            avatar: Some(Arc::<Self>::clone(self)),
            avatar_encoder: Some(Arc::new(Encoder)),
            ..Default::default()
        }
    }
    fn deliver(&self) -> Result<(), ChannelError> {
        let callback = self.callback.get().ok_or("no video callback")?;
        callback(frame()?);
        Ok(())
    }
}
impl AvatarProvider for Peer {
    fn name(&self) -> &'static str {
        "test"
    }
    fn fps(&self) -> u32 {
        25
    }
    fn is_started(&self) -> bool {
        true
    }
    fn is_async(&self) -> bool {
        self.asynchronous
    }
    fn start<'a>(&'a self, _: &'a [u8], _: AvatarStartOptions) -> VideoFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn on_video(&self, callback: Arc<dyn Fn(VideoFrame) + Send + Sync>) {
        assert!(self.callback.set(callback).is_ok());
    }
    fn feed_audio(&self, _: &[u8], _: FeedAudioOptions) -> Result<Vec<VideoFrame>, ChannelError> {
        self.feeds.fetch_add(1, Relaxed);
        self.ready.notify_one();
        if self.asynchronous {
            Ok(Vec::new())
        } else {
            Ok(vec![frame()?])
        }
    }
    fn end_turn(&self) {
        if self.emit_on_end {
            assert!(self.deliver().is_ok());
        }
    }
    fn stop(&self) -> VideoFuture<'_> {
        self.closed.fetch_add(1, Relaxed);
        Box::pin(async { Ok(()) })
    }
}

const WAIT: Duration = Duration::from_secs(3);

#[tokio::test(start_paused = true)]
async fn a_final_avatar_frame_emitted_inside_end_turn_reaches_the_call() -> Result<(), ChannelError>
{
    let provider = Arc::new(Peer {
        asynchronous: true,
        emit_on_end: true,
        ..Default::default()
    });
    let room = Room::open(provider.options()).await?;
    let owner = room.join("alice", true).await?;
    room.channel.say(&owner, "aa", None).await?;
    provider.ready.notified().await;
    tokio::time::advance(WAIT).await;
    tokio::time::resume();
    tokio::time::timeout(WAIT, room.output.delivered.notified()).await?;
    room.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn only_the_first_video_call_can_use_the_callback_even_after_hangup()
-> Result<(), ChannelError> {
    let provider = Arc::new(Peer {
        asynchronous: true,
        ..Default::default()
    });
    let room = Room::open(provider.options()).await?;
    let _audio = room.join("audio", false).await?;
    let owner = room.join("alice", true).await?;
    let other_room = room.kit.create_room(CreateRoomOptions::default()).await?;
    let id = room.channel.channel_id();
    room.kit
        .attach_channel(&other_room.id, &id, AttachChannelOptions::default())
        .await?;
    let incoming = room.backend.incoming(&other_room.id, "bob", true)?;
    let other = room
        .kit
        .join(
            &other_room.id,
            &id,
            JoinOptions {
                session: Some(incoming),
                ..Default::default()
            },
        )
        .await?;
    room.channel.say(&other, "bb", None).await?;
    room.channel.say(&owner, "aa", None).await?;
    tokio::time::timeout(WAIT, provider.ready.notified()).await?;
    provider.deliver()?;
    tokio::time::timeout(WAIT, room.output.delivered.notified()).await?;
    room.kit.leave(&owner).await?;
    let next = room.join("carol", true).await?;
    room.channel.say(&next, "cc", None).await?;
    provider.deliver()?;
    let second = Room::open(provider.options()).await?;
    let caller = second.join("alice", true).await?;
    second.channel.say(&caller, "dd", None).await?;
    provider.deliver()?;
    second.kit.close().await?;
    assert_eq!(provider.closed.load(Relaxed), 0);
    room.kit.close().await?;
    assert_eq!(provider.closed.load(Relaxed), 1);
    assert_eq!(provider.feeds.load(Relaxed), 1);
    assert_eq!(second.output.sent.load(Relaxed), 0);
    let frames = room
        .output
        .frames
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, owner.id);
    Ok(())
}

#[tokio::test]
async fn synchronous_frames_have_one_clock_per_call_and_one_access_unit_per_frame()
-> Result<(), ChannelError> {
    let provider = Arc::new(Peer::default());
    let room = Room::open(provider.options()).await?;
    let alice = room.join("alice", true).await?;
    let bob = room.join("bob", true).await?;
    for caller in [&alice, &bob, &alice] {
        room.channel.say(caller, "hi", None).await?;
        tokio::time::timeout(WAIT, room.output.delivered.notified()).await?;
    }
    room.kit.close().await?;
    let frames = room
        .output
        .frames
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let sequence = frames
        .iter()
        .map(|(id, f)| (id.as_str(), f.sequence, f.timestamp_ms))
        .collect::<Vec<_>>();
    assert_eq!(
        sequence,
        [
            ("alice", 1, Some(40.0)),
            ("bob", 1, Some(40.0)),
            ("alice", 2, Some(80.0))
        ]
    );
    assert!(
        frames
            .iter()
            .all(|(_, frame)| frame.keyframe
                && frame.data.as_ref() == [0, 0, 0, 1, 7, 0, 0, 0, 1, 5])
    );
    Ok(())
}

#[tokio::test]
async fn the_test_avatar_produces_speech_idle_and_flush_frames_only_while_started()
-> Result<(), ChannelError> {
    use roomkit::video::{MockAvatarProvider, MockAvatarProviderOptions};
    let avatar = MockAvatarProvider::default();
    assert_eq!(avatar.fps(), 30);
    assert!(!avatar.is_started());
    assert_eq!(
        avatar.feed_audio(&[1, 2], FeedAudioOptions::default())?,
        Vec::<VideoFrame>::new()
    );
    assert_eq!(avatar.flush()?, Vec::<VideoFrame>::new());
    assert!(avatar.get_idle_frame().is_none());
    let size = AvatarStartOptions {
        width: 2,
        height: 1,
    };
    avatar.start(b"", size).await?;
    assert!(avatar.is_started());
    let frames = avatar.feed_audio(&[1, 2], FeedAudioOptions::default())?;
    assert_eq!(frames[0].data.as_ref(), [0, 200, 0, 0, 200, 0]);
    assert_eq!(frames[0].codec, "raw_rgb24");
    assert_eq!(avatar.flush()?, frames);
    assert_eq!(avatar.feed_count(), 1);
    assert_eq!(avatar.total_audio_bytes(), 2);
    assert_eq!(avatar.flush_count(), 1);
    assert_eq!(
        avatar
            .get_idle_frame()
            .ok_or("missing idle frame")?
            .data
            .as_ref(),
        [128; 6]
    );
    assert_eq!(avatar.idle_count(), 1);
    avatar.close().await?;
    assert!(!avatar.is_started());
    let quiet = MockAvatarProvider::new(MockAvatarProviderOptions {
        idle_color: None,
        ..Default::default()
    });
    quiet.start(b"", size).await?;
    assert!(quiet.get_idle_frame().is_none());
    quiet.stop().await?;
    Ok(())
}
