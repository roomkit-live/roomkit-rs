//! The realtime and cascaded channels report the same typed observations.
use super::*;
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions, HookExecution, HookOptions, HookTrigger,
    RoomKit, RoomKitOptions,
    model::RoomContext,
    voice::{
        AudioFrame, AudioRecorder, RecordingConfig, RecordingHandle, RecordingResult,
        RecordingStartedEvent, RecordingStoppedEvent, SpeakerChangeEvent,
        pipeline::{AudioPipelineConfig, DiarizationProvider, DiarizationResult},
    },
};

#[derive(Debug)]
struct Stages;
impl AudioRecorder for Stages {
    fn name(&self) -> &'static str {
        "record"
    }
    fn start(
        &self,
        s: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        Ok(RecordingHandle::new("capture".into(), s.id.clone()))
    }
    fn tap_inbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        Ok(())
    }
    fn tap_outbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        Ok(())
    }
    fn stop(&self, handle: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        let mut result = RecordingResult::new(handle.id.clone());
        result.urls.push("capture.wav".into());
        Ok(result)
    }
}
impl DiarizationProvider for Stages {
    fn name(&self) -> &'static str {
        "speaker"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        _: &str,
    ) -> Result<Option<DiarizationResult>, ChannelError> {
        Ok(Some(DiarizationResult {
            speaker_id: match frame.data.first().copied().unwrap_or_default() {
                1 => Some("A".into()),
                2 => Some("B".into()),
                _ => None,
            },
            confidence: 0.9,
            is_new_speaker: false,
        }))
    }
}

fn observer() -> HookOptions {
    HookOptions {
        execution: HookExecution::Async,
        ..Default::default()
    }
}

fn hooked() -> (
    RoomKit,
    tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
) {
    let kit = RoomKit::new(RoomKitOptions::default());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let started = tx.clone();
    kit.hook(
        HookTrigger::OnRecordingStarted,
        move |e: RecordingStartedEvent, _: RoomContext| {
            started.send((e.session.unwrap().id.clone(), e.id)).unwrap();
            async {}
        },
        observer(),
    )
    .unwrap();
    let stopped = tx.clone();
    kit.hook(
        HookTrigger::OnRecordingStopped,
        move |e: RecordingStoppedEvent, _: RoomContext| {
            stopped
                .send((e.session.unwrap().id.clone(), e.urls.join(",")))
                .unwrap();
            async {}
        },
        observer(),
    )
    .unwrap();
    kit.hook(
        HookTrigger::OnSpeakerChange,
        move |e: SpeakerChangeEvent, _: RoomContext| {
            tx.send((e.session.id.clone(), e.speaker_id)).unwrap();
            async {}
        },
        observer(),
    )
    .unwrap();
    (kit, rx)
}

// Python: tests/test_realtime_recording_hooks.py::test_starting_a_session_announces_its_recording
// Python: tests/test_realtime_recording_hooks.py::test_ending_a_session_reports_the_recording
// Python: tests/test_realtime_pipeline_speakers.py::test_pipeline_speaker_changes_fire_the_hook_nobody_excepted
#[tokio::test]
async fn recording_and_speaker_changes_keep_the_original_session() {
    let (channel, _, transport) = peers(RealtimeVoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            recorder: Some(Arc::new(Stages)),
            recording_config: Some(RecordingConfig::default()),
            diarization: Some(Arc::new(Stages)),
            ..Default::default()
        }),
        ..Default::default()
    });
    let (kit, mut events) = hooked();
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        ..Default::default()
    })
    .await
    .unwrap();
    kit.attach_channel(
        &room(),
        &ChannelId::new("rt").unwrap(),
        AttachChannelOptions::default(),
    )
    .await
    .unwrap();
    let session = start(&channel, Metadata::new()).await;
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!(next().await, (session.id.clone(), "capture".into()));
    for sample in [1, 0, 1, 2] {
        transport
            .simulate_client_audio(&session, pcm([sample; 320]))
            .await
            .unwrap();
    }
    for name in ["A", "B"] {
        assert_eq!(next().await, (session.id.clone(), name.into()));
    }
    channel.end_session(&session).await;
    assert_eq!(next().await, (session.id.clone(), "capture.wav".into()));
    kit.close().await.unwrap();
    assert!(events.try_recv().is_err());
}
