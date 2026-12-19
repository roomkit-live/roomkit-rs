//! The same scripted voice transport can negotiate video for selected calls.
mod avatar;
mod recording;
use super::*;
pub(super) use recording::record_session;
use roomkit::{
    AudioVideoChannel, AudioVideoChannelOptions,
    video::{
        AudioVideoBackend, CallVideoBackend, VideoBackend, VideoSession, VideoSessionOptions,
        VideoSessionState,
    },
    voice::VoiceBackend,
};
use std::collections::HashSet;

pub(super) struct Video {
    sessions: Arc<CallVideoBackend>,
    observation: Arc<avatar::Observation>,
    negotiated: HashSet<String>,
    later: HashSet<String>,
}
impl AudioVideoBackend for Transport {
    #[expect(
        clippy::expect_used,
        reason = "av.open installs video before constructing the channel"
    )]
    fn video(&self) -> Arc<dyn VideoBackend> {
        Arc::<CallVideoBackend>::clone(
            &self
                .video
                .get()
                .expect("combined transport initialized")
                .sessions,
        )
    }
}
fn enable_video(
    transport: &Arc<Transport>,
    spec: &Value,
) -> Result<Arc<avatar::Observation>, ChannelError> {
    let owner: Arc<dyn VoiceBackend> = Arc::<Transport>::clone(transport);
    let observation = Arc::new(avatar::Observation::new(spec)?);
    let registry = Video {
        sessions: Arc::new(
            CallVideoBackend::new(Arc::downgrade(&owner))
                .with_output(Arc::<avatar::Observation>::clone(&observation)),
        ),
        observation: Arc::clone(&observation),
        negotiated: field(spec, "video")?,
        later: optional(spec, "video_later")?.unwrap_or_default(),
    };
    transport
        .video
        .set(registry)
        .map_err(|_| "video already configured")?;
    Ok(observation)
}

pub(super) fn register(
    run: &Run,
    id: ChannelId,
    transport: &Arc<Transport>,
    mut options: VoiceChannelOptions,
    spec: &Value,
) -> Result<VoiceChannel<crate::Store>, ChannelError> {
    let kit = run.kit();
    if spec["call"] != "av.open" {
        let channel = VoiceChannel::new(id, options)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        kit.register_channel(framework_aware(channel.clone()))?;
        return Ok(channel);
    }
    let observation = enable_video(transport, spec)?;
    options.backend = None;
    let channel = AudioVideoChannel::new(
        id,
        Arc::<Transport>::clone(transport),
        AudioVideoChannelOptions {
            voice_kwargs: options,
            avatar: observation.provider(),
            avatar_encoder: Some(Arc::new(avatar::Encoder)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    Ok((*channel).clone())
}
pub(super) async fn incoming_video(run: &Arc<Run>, spec: &Value) -> Result<Value, ChannelError> {
    use roomkit::{
        VideoChannel, VideoChannelOptions,
        video::{VideoFrame, VideoFrameOptions, VideoJoinOptions},
        voice::{JoinOptions, VoiceSessionState},
    };
    let kit = run.kit();
    let phone: ChannelId = field(spec, "voice_channel_id")?;
    let camera: ChannelId = field(spec, "channel_id")?;
    let room = field(spec, "room_id")?;
    let who: ParticipantId = field(spec, "participant_id")?;
    let transport = transport::new(Arc::downgrade(run), spec)?;
    enable_video(&transport, &json!({"video":[who],"participants":[who]}))?;
    let phone_channel = VoiceChannel::<crate::Store>::new(
        phone.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<Transport>::clone(&transport)),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(phone_channel.clone()))?;
    let channel = VideoChannel::new(
        camera.clone(),
        transport.video(),
        VideoChannelOptions::default(),
    );
    let frames = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&frames);
    channel.add_media_tap(Arc::new(move |_, frame| {
        lock(&seen).push(STANDARD.encode(frame.data));
    }));
    kit.register_channel(channel.clone())?;
    for id in [&phone, &camera] {
        kit.attach_channel(&room, id, AttachChannelOptions::default())
            .await?;
    }
    let call = transport
        .connect(&field(spec, "origin_room_id")?, &who, &phone, None)
        .await?;
    kit.join(
        &room,
        &phone,
        JoinOptions {
            session: Some(Arc::clone(&call)),
            ..Default::default()
        },
    )
    .await?;
    let video = &transport.video.get().ok_or("missing video")?.sessions;
    let track = video.get_session(&call.id).ok_or("missing track")?;
    kit.join(
        &room,
        &camera,
        VideoJoinOptions {
            session: Some(Arc::clone(&track)),
            ..Default::default()
        },
    )
    .await?;
    video.deliver(
        &track,
        &VideoFrame::new(b"live".as_slice().into(), VideoFrameOptions::default())?,
    );
    kit.leave(&track).await?;
    video.deliver(
        &track,
        &VideoFrame::new(b"after".as_slice().into(), VideoFrameOptions::default())?,
    );
    let ended = call.state() == VoiceSessionState::Ended
        && video.get_session(&call.id).is_none()
        && phone_channel.bound_input(&call).is_none()
        && channel.resolve_trace_room(Some(&call.id)).is_none();
    Ok(json!({"frames": *lock(&frames), "call_ended": ended}))
}

impl Transport {
    pub(super) fn start_video(&self, call: &Arc<VoiceSession>) -> Result<(), ChannelError> {
        let Some(video) = self.video.get() else {
            return Ok(());
        };
        let who = call.participant_id.as_str();
        if video.negotiated.contains(who) {
            let session = Arc::new(VideoSession::new(
                call.id.clone(),
                call.room_id.clone(),
                call.participant_id.clone(),
                call.channel_id.clone(),
                VideoSessionOptions {
                    state: VideoSessionState::Active,
                    ..Default::default()
                },
            ));
            video.sessions.add(call, Arc::clone(&session))?;
            if !video.later.contains(who) {
                video.sessions.ready(&session);
            }
        }
        Ok(())
    }
    pub(super) fn end_video(&self, call: &VoiceSession) {
        if let Some(video) = self.video.get()
            && let Some(session) = video.sessions.get_session(&call.id)
        {
            video.sessions.ended(&session);
        }
    }
}
impl Fixture {
    pub(super) async fn video_call(&self, name: &str, who: &str) -> Result<Value, ChannelError> {
        let video = &self.transport.video.get().ok_or("no call video")?.sessions;
        if name == "av.video_connect" {
            video
                .connect(
                    &self.binding.room_id,
                    &ParticipantId::new(who)?,
                    &self.binding.channel_id,
                    None,
                )
                .await?;
        } else {
            let call = self.active(who)?.session;
            let session = video.get_session(&call.id).ok_or("no video for call")?;
            match name {
                "av.video_live" => video.ready(&session),
                "av.video_disconnect" => video.disconnect(&session).await?,
                _ => return Err("unknown av step".into()),
            }
        }
        Ok(Value::Null)
    }
}

pub(super) fn webrtc(spec: &Value) -> Result<Value, ChannelError> {
    use roomkit_realtime::{WebRtcOffer, WebRtcOfferOptions};
    let sdp: String = field(spec, "offer")?;
    let video = optional::<bool>(spec, "video")?.unwrap_or(false);
    let offer = WebRtcOffer::new(sdp, WebRtcOfferOptions { video });
    let Ok(offer) = offer else {
        return Ok(json!({"outcome":"invalid_offer","sent":[]}));
    };
    let sent = [offer.sdp()];
    let id: String = field(spec, "session_id")?;
    let answer: String = field(spec, "answer")?;
    Ok(match offer.accept(id, answer) {
        Ok(reply) => {
            json!({"outcome":"accepted","sent":sent,"session_id":reply.session_id(),"sdp":reply.sdp()})
        }
        Err(_) => json!({"outcome":"invalid_answer","sent":sent}),
    })
}
