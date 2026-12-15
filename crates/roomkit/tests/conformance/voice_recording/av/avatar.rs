//! Observe real outbound taps and deliveries with a one-frame avatar.
use super::*;
use roomkit::video::{
    AvatarProvider, AvatarStartOptions, FeedAudioOptions, VideoEncoderProvider, VideoFrame,
    VideoFrameOptions, VideoFuture, VideoOutput,
};

#[derive(Default)]
struct State {
    fed: Vec<u8>,
    sent: HashMap<String, Vec<String>>,
}
type Callback = Arc<dyn Fn(VideoFrame) + Send + Sync>;

pub(super) struct Observation {
    enabled: bool,
    asynchronous: bool,
    owner: Option<String>,
    callback: Mutex<Option<Callback>>,
    state: watch::Sender<State>,
}
impl Observation {
    pub(super) fn new(spec: &Value) -> Result<Self, ChannelError> {
        let participants: Vec<String> = field(spec, "participants")?;
        let video: HashSet<String> = field(spec, "video")?;
        let owner = participants.into_iter().find(|p| video.contains(p));
        let asynchronous = spec["avatar"] == "async";
        Ok(Self {
            enabled: asynchronous || spec["avatar"] == true,
            asynchronous,
            owner,
            callback: Mutex::default(),
            state: watch::channel(State::default()).0,
        })
    }
    pub(super) fn provider(self: &Arc<Self>) -> Option<Arc<dyn AvatarProvider>> {
        if self.enabled {
            Some(Arc::<Self>::clone(self))
        } else {
            None
        }
    }
}

impl AvatarProvider for Observation {
    fn name(&self) -> &'static str {
        "scripted"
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
    fn stop(&self) -> VideoFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    fn on_video(&self, callback: Callback) {
        *lock(&self.callback) = Some(callback);
    }
    fn feed_audio(&self, pcm: &[u8], _: FeedAudioOptions) -> Result<Vec<VideoFrame>, ChannelError> {
        let mut first = false;
        self.state.send_modify(|s| {
            first = s.fed.is_empty();
            s.fed.extend_from_slice(pcm);
        });
        if !first {
            return Ok(Vec::new());
        }
        let frame = VideoFrame::new(
            bytes::Bytes::from_static(&[7, 7, 7]),
            VideoFrameOptions {
                codec: "raw_rgb24".into(),
                width: 1,
                height: 1,
                ..Default::default()
            },
        )?;
        if self.asynchronous {
            let deliver = lock(&self.callback)
                .clone()
                .ok_or("missing avatar callback")?;
            deliver(frame);
            return Ok(Vec::new());
        }
        Ok(vec![frame])
    }
}
pub(super) struct Encoder;
impl VideoEncoderProvider for Encoder {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn encode(&self, frame: &VideoFrame) -> Result<Vec<bytes::Bytes>, ChannelError> {
        Ok(vec![frame.data.clone()])
    }
}

impl VideoBackend for Observation {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn disconnect<'a>(&'a self, _: &'a VideoSession) -> VideoFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn send_video<'a>(&'a self, session: &'a VideoSession, video: VideoOutput) -> VideoFuture<'a> {
        Box::pin(async move {
            let VideoOutput::Bytes(data) = video else {
                return Err("expected a frame".into());
            };
            self.state.send_modify(|s| {
                s.sent
                    .entry(session.participant_id.to_string())
                    .or_default()
                    .push(STANDARD.encode(data));
            });
            Ok(())
        })
    }
}
impl Fixture {
    pub(in crate::voice_recording) async fn read_video(&self) -> Result<Value, ChannelError> {
        let video = self
            .transport
            .video
            .get()
            .ok_or("missing combined backend")?;
        let observed = &video.observation;
        let mut expected = 0;
        let mut sent = json!({});
        for (who, member) in lock(&self.sessions).iter() {
            sent[who] = json!([]);
            if observed.enabled
                && video.negotiated.contains(who)
                && (!observed.asynchronous || observed.owner.as_ref() == Some(who))
            {
                for block in lock(&self.transport.audio)
                    .get(&member.id)
                    .into_iter()
                    .flatten()
                {
                    expected += STANDARD.decode(block)?.len();
                }
            }
        }
        let mut output = observed.state.subscribe();
        let state = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            output.wait_for(|s| s.fed.len() >= expected && (expected == 0 || !s.sent.is_empty())),
        )
        .await??;
        for (who, frames) in &state.sent {
            sent[who] = json!(frames);
        }
        Ok(json!({"avatar_audio":STANDARD.encode(&state.fed),"sent":sent}))
    }
}
