//! Verify the samples presented to the detector and the recognizer through a room.
use super::*;
use roomkit::voice::pipeline::DenoiserProvider;

#[derive(Debug, Default)]
struct Filter {
    lifecycle: Mutex<Vec<String>>,
}
impl DenoiserProvider for Filter {
    fn name(&self) -> &'static str {
        "test filter"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        assert_eq!(stream, "one");
        let mut out = frame.clone();
        match frame.data.first() {
            Some(1) => out.data = 600i16.to_le_bytes().repeat(frame.data.len() / 2).into(),
            Some(2) => return Err("unavailable".into()),
            Some(3) => out.sample_rate = 8000,
            _ => {}
        }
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

#[derive(Debug, Default)]
struct AnnotatedVad(EnergyVadProvider);
impl VadProvider for AnnotatedVad {
    fn name(&self) -> &'static str {
        "energy"
    }
    fn configure(&self, config: &VadConfig) -> Result<(), ChannelError> {
        self.0.configure(config)
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        assert_eq!(
            frame.metadata.get("denoiser").and_then(Value::as_str),
            Some("test filter")
        );
        self.0.process(frame, stream)
    }
}

#[tokio::test]
async fn denoised_samples_trigger_the_vad_and_reach_batch_stt() -> Result<(), ChannelError> {
    let filter = Arc::new(Filter::default());
    let stt = Arc::new(Recorder::default());
    let pipeline = AudioPipelineConfig {
        denoiser: Some(Arc::<Filter>::clone(&filter)),
        vad: Some(Arc::new(AnnotatedVad::default())),
        vad_config: Some(VadConfig {
            silence_threshold_ms: Some(100),
            ..Default::default()
        }),
        ..Default::default()
    };
    let silence = vec![0u8; 3200];
    let frames = vec![1i16.to_le_bytes().repeat(1600), silence.clone()];
    let (turns, _, _) = replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames).await?;
    assert_eq!(turns, ["batch"]);
    assert_eq!(
        *stt.batches.lock().unwrap(),
        [[600i16.to_le_bytes().repeat(1600), silence].concat()]
    );
    assert_eq!(
        *filter.lifecycle.lock().unwrap(),
        ["reset one", "reset one", "close"]
    );
    Ok(())
}

#[tokio::test]
async fn continuous_stt_receives_filtered_samples_and_originals_on_stage_failure()
-> Result<(), ChannelError> {
    let filter = Arc::new(Filter::default());
    let stt = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    let pipeline = AudioPipelineConfig {
        denoiser: Some(filter),
        ..Default::default()
    };
    let frames = [1i16, 2, 3].map(|n| n.to_le_bytes().to_vec()).into();
    replay_input(Arc::<Recorder>::clone(&stt), Some(pipeline), frames).await?;
    assert_eq!(
        *stt.streams.lock().unwrap(),
        [[600i16, 2, 3].map(i16::to_le_bytes).concat()]
    );
    Ok(())
}

#[derive(Debug)]
struct SlowFrame {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl DenoiserProvider for SlowFrame {
    fn name(&self) -> &'static str {
        "slow frame"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        if stream == "first" {
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))?;
        }
        Ok(frame.clone())
    }
}

impl roomkit::voice::pipeline::DiarizationProvider for SlowFrame {
    fn name(&self) -> &'static str {
        "slow diarization"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<roomkit::voice::pipeline::DiarizationResult>, ChannelError> {
        DenoiserProvider::process(self, frame, stream)?;
        Ok(None)
    }
}
impl VadProvider for SlowFrame {
    fn name(&self) -> &'static str {
        "slow detector"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        DenoiserProvider::process(self, frame, stream)?;
        Ok(None)
    }
}

#[derive(Clone, Copy)]
enum BlockingStage {
    Denoiser,
    Diarizer,
    Vad,
}

#[tokio::test]
async fn an_offloaded_detector_never_blocks_disconnect_on_the_executor() -> Result<(), ChannelError>
{
    check_disconnect(BlockingStage::Vad).await
}

#[tokio::test]
async fn disconnect_reserves_only_the_session_being_drained() -> Result<(), ChannelError> {
    check_disconnect(BlockingStage::Denoiser).await
}
#[tokio::test]
async fn pipeline_speakers_do_not_block_other_sessions_on_disconnect() -> Result<(), ChannelError> {
    check_disconnect(BlockingStage::Diarizer).await
}
async fn check_disconnect(stage: BlockingStage) -> Result<(), ChannelError> {
    let (entered, draining) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let filter = Arc::new(SlowFrame {
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(resume),
    });
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let room = kit
        .create_room(roomkit::CreateRoomOptions::default())
        .await?
        .id;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                denoiser: matches!(stage, BlockingStage::Denoiser)
                    .then(|| -> Arc<dyn DenoiserProvider> { Arc::<SlowFrame>::clone(&filter) }),
                diarization: matches!(stage, BlockingStage::Diarizer).then(
                    || -> Arc<dyn roomkit::voice::pipeline::DiarizationProvider> {
                        Arc::<SlowFrame>::clone(&filter)
                    },
                ),
                vad: matches!(stage, BlockingStage::Vad)
                    .then(|| -> Arc<dyn VadProvider> { Arc::<SlowFrame>::clone(&filter) }),
                inbound_dsp_threads: matches!(stage, BlockingStage::Vad).then_some(1),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let binding = kit
        .attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    let session = |name: &str| -> Result<_, ChannelError> {
        Ok(Arc::new(VoiceSession::new(
            name.into(),
            room.clone(),
            ParticipantId::new(name)?,
            id.clone(),
            VoiceSessionOptions::default(),
        )))
    };
    let first = session("first")?;
    let second = session("second")?;
    let input = voice.bind_session(Arc::clone(&first), &room, binding.clone())?;
    input.feed_audio(AudioChunk::new(vec![0, 0].into())).await?;
    draining.await?;
    // The only executor thread must stay free while this frame is in native code.
    voice.unbind_session(&first);
    assert!(voice.bind_session(first, &room, binding.clone()).is_err());
    voice.bind_session(second, &room, binding)?;
    release.send(())?;
    kit.close().await?;
    Ok(())
}

#[path = "debug_taps.rs"]
mod debug_taps;
