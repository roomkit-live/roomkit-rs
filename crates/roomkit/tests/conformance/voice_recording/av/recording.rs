//! Inspect the recorder after a call, before the final kit close.
use super::*;
use roomkit::{
    ClassedError,
    video::{
        MockVideoRecorder, VideoFrame, VideoFrameOptions, VideoPipelineConfig, VideoRecorder,
        VideoRecordingConfig, VideoRecordingHandle, VideoRecordingResult,
    },
    voice::JoinOptions,
};
use roomkit_realtime::{
    MockRealtimeAudioVideoProvider, MockRealtimeProvider, MockRealtimeTransport,
    RealtimeAudioVideoChannel, RealtimeAudioVideoChannelOptions, RealtimeAudioVideoProvider,
};

struct Processed;
impl roomkit::video::VideoTransformProvider for Processed {
    fn name(&self) -> &'static str {
        "processed"
    }
    fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        let mut output = frame.clone();
        output.data = b"live".as_slice().into();
        Ok(output)
    }
}
struct Refusal;
impl VideoRecorder for Refusal {
    fn name(&self) -> &'static str {
        "refusal"
    }
    fn start(
        &self,
        _: &VideoSession,
        _: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError> {
        Err(ClassedError::new(
            "ScriptedProviderError",
            std::io::Error::other("recording refused"),
        )
        .into())
    }
    fn tap_frame(&self, _: &VideoRecordingHandle, _: &VideoFrame) -> Result<(), ChannelError> {
        Err("unexpected frame".into())
    }
    fn stop(&self, _: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError> {
        Err("unexpected stop".into())
    }
}

pub(in crate::voice_recording) async fn record_session(
    run: &Arc<Run>,
    spec: &Value,
) -> Result<Value, ChannelError> {
    let kit = run.kit();
    let room: RoomId = field(spec, "room_id")?;
    let id: ChannelId = field(spec, "channel_id")?;
    let who: ParticipantId = field(spec, "participant_id")?;
    let voice_only = spec
        .get("voice_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let recorder = Arc::new(MockVideoRecorder::default());
    let config = Some(VideoPipelineConfig {
        recorder: Some(if field(spec, "refuse")? {
            Arc::new(Refusal)
        } else {
            Arc::<MockVideoRecorder>::clone(&recorder)
        }),
        transforms: vec![Arc::new(Processed)],
        recording_config: Some(VideoRecordingConfig::default()),
        ..Default::default()
    });
    let frame = VideoFrame::new(b"raw".as_slice().into(), VideoFrameOptions::default())?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let tap: roomkit::video::VideoReceivedCallback = Arc::new(move |_, _| {
        let _ = tx.send(());
    });
    if field(spec, "realtime")? {
        let provider = Arc::new(MockRealtimeAudioVideoProvider::default());
        let peer: Arc<dyn RealtimeAudioVideoProvider> = if voice_only {
            Arc::new(MockRealtimeProvider::default())
        } else {
            Arc::<MockRealtimeAudioVideoProvider>::clone(&provider)
        };
        let channel = RealtimeAudioVideoChannel::new(
            id.clone(),
            peer,
            Arc::new(MockRealtimeTransport::new()),
            RealtimeAudioVideoChannelOptions {
                video_pipeline: config,
                ..Default::default()
            },
        )?;
        channel.add_video_media_tap(tap);
        kit.register_channel(channel.clone())?;
        kit.attach_channel(&room, &id, AttachChannelOptions::default())
            .await?;
        let call = channel
            .start_session(
                room,
                who,
                Arc::new(()),
                roomkit_realtime::StartSessionOptions::default(),
            )
            .await?;
        if !voice_only {
            provider.simulate_video(&call, frame).await;
            tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
                .await?
                .ok_or("missing frame")?;
        }
        channel.end_session(&call).await;
    } else {
        let transport = transport::new(Arc::downgrade(run), spec)?;
        let tracks = if voice_only { vec![] } else { vec![&who] };
        enable_video(&transport, &json!({"video": tracks,"participants":[who]}))?;
        let channel = AudioVideoChannel::<crate::Store>::new(
            id.clone(),
            Arc::<Transport>::clone(&transport),
            AudioVideoChannelOptions {
                video_pipeline: config,
                ..Default::default()
            },
        )?;
        channel.add_video_media_tap(tap);
        kit.register_channel(framework_aware(channel))?;
        kit.attach_channel(&room, &id, AttachChannelOptions::default())
            .await?;
        let call = kit
            .join(
                &room,
                &id,
                JoinOptions {
                    participant_id: Some(who),
                    ..Default::default()
                },
            )
            .await?;
        if !voice_only {
            let video = &transport.video.get().ok_or("missing video")?.sessions;
            let track = video.get_session(&call.id).ok_or("missing track")?;
            video.deliver(&track, &frame);
            tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
                .await?
                .ok_or("missing frame")?;
        }
        kit.leave(&call).await?;
    }
    Ok(snapshot(&recorder))
}

fn snapshot(recorder: &MockVideoRecorder) -> Value {
    let recordings: Vec<_> = recorder
        .recordings()
        .into_values()
        .map(|entry| {
            let frames: Vec<_> = entry
                .frames
                .iter()
                .map(|f| STANDARD.encode(&f.data))
                .collect();
            json!({"state":entry.handle.state,"frames":frames})
        })
        .collect();
    json!({"recordings":recordings})
}
