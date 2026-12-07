//! Exercise the pipeline gain stage through a bound voice session.
use super::*;
use roomkit::voice::{
    VoiceAudio, VoiceBackend, VoiceCapability,
    pipeline::{AgcConfig, AgcProvider, DenoiserProvider},
};

struct Transport(VoiceCapability);
impl VoiceBackend for Transport {
    fn name(&self) -> &'static str {
        "test microphone"
    }
    fn capabilities(&self) -> VoiceCapability {
        self.0
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Debug, Default)]
struct Probe {
    lifecycle: Mutex<Vec<String>>,
    received: Mutex<Vec<AudioFrame>>,
}
impl AgcProvider for Probe {
    fn name(&self) -> &'static str {
        "probe_gain"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        self.lifecycle
            .lock()
            .unwrap()
            .push(format!("gain {stream}"));
        let mut out = frame.clone();
        out.data = 100i16.to_le_bytes().repeat(frame.data.len() / 2).into();
        Ok(out)
    }
    fn reset(&self, stream: &str) {
        self.lifecycle
            .lock()
            .unwrap()
            .push(format!("reset {stream}"));
    }
    fn close(&self) {
        self.lifecycle.lock().unwrap().push("close".into());
    }
}
impl DenoiserProvider for Probe {
    fn name(&self) -> &'static str {
        "probe_denoiser"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        self.received.lock().unwrap().push(frame.clone());
        Ok(frame.clone())
    }
}

async fn gain_with_transport(
    flags: VoiceCapability,
    session: &str,
    data: Vec<u8>,
) -> Result<Arc<Probe>, ChannelError> {
    let probe = Arc::new(Probe::default());
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::new(Transport(flags))),
            pipeline: Some(AudioPipelineConfig {
                agc_config: Some(AgcConfig::default()),
                agc: Some(Arc::<Probe>::clone(&probe)),
                denoiser: Some(Arc::<Probe>::clone(&probe)),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        session.into(),
        room.clone(),
        ParticipantId::new("alice")?,
        id,
        VoiceSessionOptions::default(),
    ));
    let input = voice.bind_session(session, &room, binding)?;
    input.feed_audio(AudioChunk::new(data.into())).await?;
    input.finish_input();
    input.wait().await?;
    kit.close().await?;
    Ok(probe)
}

#[tokio::test]
async fn native_gain_skips_only_gain_while_denoising_still_runs() -> Result<(), ChannelError> {
    let scenario: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/a-transport-s-own-canceller-and-gain-replace-the-pipeline-s.json"
    ))?;
    let steps = &scenario["steps"];
    let session = steps[0]["session_ids"]["alice"].as_str().unwrap();
    let pcm = STANDARD.decode(steps[1]["frames"][0].as_str().unwrap())?;
    let probe = gain_with_transport(
        VoiceCapability::NATIVE_AEC | VoiceCapability::NATIVE_AGC,
        session,
        pcm,
    )
    .await?;
    let frames = probe.received.lock().unwrap();
    assert_eq!(frames.len(), 1);
    let expected = &steps[4]["expect"]["result"]["stages"][0];
    let frame = frames.first().unwrap();
    assert_eq!(STANDARD.encode(&frame.data), expected["frame"]["data"]);
    assert!(!frame.metadata.contains_key("agc"));
    assert_eq!(
        *probe.lifecycle.lock().unwrap(),
        [
            format!("reset {session}"),
            format!("reset {session}"),
            "close".into()
        ]
    );
    Ok(())
}

#[tokio::test]
async fn explicit_agc_precedes_denoiser_with_native_aec_only() -> Result<(), ChannelError> {
    let probe = gain_with_transport(VoiceCapability::NATIVE_AEC, "one", vec![1, 2]).await?;
    let frames = probe.received.lock().unwrap();
    assert_eq!(frames.len(), 1);
    let frame = frames.first().unwrap();
    assert_eq!(&frame.data[..], &100i16.to_le_bytes());
    assert_eq!(frame.metadata["agc"], "probe_gain");
    assert_eq!(
        *probe.lifecycle.lock().unwrap(),
        ["reset one", "gain one", "reset one", "close"]
    );
    Ok(())
}

#[tokio::test]
async fn gain_configuration_alone_changes_the_audio_sent_to_stt() -> Result<(), ChannelError> {
    let stt = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    let pipeline = AudioPipelineConfig {
        agc_config: Some(AgcConfig {
            max_gain_db: 6.0,
            attack_ms: 0.0,
            release_ms: 0.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    let source = [100i16, 0].map(|sample| sample.to_le_bytes().repeat(320));
    replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), source.into()).await?;
    let recorded = stt.streams.lock().unwrap();
    let pcm = recorded.first().ok_or("missing recording")?;
    assert_eq!(pcm.get(..2), Some(200i16.to_le_bytes().as_slice()));
    assert_eq!(pcm.get(640..), Some([0; 640].as_slice()));
    Ok(())
}

#[tokio::test]
async fn capture_normalizes_before_denoising_and_keeps_source_annotations()
-> Result<(), ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract};
    let probe = Arc::new(Probe::default());
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let backend = Arc::new(MockRealtimeTransport::new());
    let channel = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::<MockRealtimeTransport>::clone(&backend)),
            pipeline: Some(AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_inbound_format: AudioFormat {
                        channels: 2,
                        sample_width: 1,
                        sample_rate: 8_000,
                        ..Default::default()
                    },
                    internal_format: AudioFormat {
                        sample_width: 4,
                        sample_rate: 8_000,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                denoiser: Some(Arc::<Probe>::clone(&probe)),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        "session".into(),
        room.clone(),
        ParticipantId::new("alice")?,
        id,
        VoiceSessionOptions::default(),
    ));
    let input = channel.bind_session(Arc::clone(&session), &room, binding)?;
    backend
        .simulate_client_audio(&session, vec![127, 127, 0, 0].into())
        .await?;
    input.finish_input();
    input.wait().await?;
    kit.close().await?;
    let frames = probe.received.lock().unwrap();
    let [frame] = frames.as_slice() else {
        panic!("expected one capture frame")
    };
    assert_eq!(
        (frame.sample_rate, frame.channels, frame.sample_width),
        (8_000, 1, 4)
    );
    assert_eq!(
        frame.data.as_ref(),
        [i32::MAX.to_le_bytes(), 0_i32.to_le_bytes()].concat()
    );
    assert_eq!(frame.metadata["original_channels"], 2);
    assert_eq!(frame.metadata["original_sample_rate"], 8000);
    Ok(())
}
