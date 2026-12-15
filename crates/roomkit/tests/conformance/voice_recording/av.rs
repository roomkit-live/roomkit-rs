//! The same scripted voice transport can negotiate video for selected calls.
mod avatar;
use super::*;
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
