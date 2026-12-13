//! The realtime and cascaded channels report the same typed observations.
use super::*;
use roomkit::{
    AttachChannelOptions, ChannelError, ConversationStore, CreateRoomOptions, HookExecution,
    HookOptions, HookTrigger, RoomKit, RoomKitOptions,
    model::RoomContext,
    voice::{
        AudioFrame, AudioRecorder, RecordingConfig, RecordingHandle, RecordingResult,
        RecordingStartedEvent, RecordingStoppedEvent, SpeakerChangeEvent,
        pipeline::{AudioPipelineConfig, DiarizationProvider, DiarizationResult},
    },
};

#[derive(Debug, Default)]
struct Stages {
    frames: AtomicUsize,
    nonzero: std::sync::atomic::AtomicBool,
}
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
    fn tap_inbound(&self, _: &RecordingHandle, frame: &AudioFrame) -> Result<(), ChannelError> {
        self.frames.fetch_add(1, Ordering::SeqCst);
        if frame.data.iter().any(|b| *b != 0) {
            self.nonzero.store(true, Ordering::SeqCst);
        }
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

type Events = tokio::sync::mpsc::UnboundedReceiver<(String, String)>;

async fn next_event(events: &mut Events) -> (String, String) {
    tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .unwrap()
        .unwrap()
}

fn hooked() -> (RoomKit, Events) {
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

// Python: tests/test_realtime_recording_hooks.py::TestRealtimeRecordingHooks::test_starting_a_session_announces_its_recording
// Python: tests/test_realtime_recording_hooks.py::TestRealtimeRecordingHooks::test_ending_a_session_reports_the_recording
// Python: tests/test_realtime_pipeline_speakers.py::test_pipeline_speaker_changes_fire_the_hook_nobody_excepted
#[tokio::test]
async fn recording_and_speaker_changes_keep_the_original_session() {
    let (kit, mut events) = hooked();
    let (channel, transport) = recording(&kit, Arc::new(Stages::default())).await;
    let session = start(&channel, Metadata::new()).await;
    assert_eq!(
        next_event(&mut events).await,
        (session.id.clone(), "capture".into())
    );
    for sample in [1, 0, 1, 2] {
        transport
            .simulate_client_audio(&session, pcm([sample; 320]))
            .await
            .unwrap();
    }
    for name in ["A", "B"] {
        assert_eq!(
            next_event(&mut events).await,
            (session.id.clone(), name.into())
        );
    }
    channel.end_session(&session).await;
    assert_eq!(
        next_event(&mut events).await,
        (session.id.clone(), "capture.wav".into())
    );
    kit.close().await.unwrap();
    assert!(events.try_recv().is_err());
}

async fn recording(
    kit: &RoomKit,
    stages: Arc<Stages>,
) -> (RealtimeVoiceChannel, Arc<MockRealtimeTransport>) {
    let (channel, _, transport) = peers(RealtimeVoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            recorder: Some(Arc::<Stages>::clone(&stages)),
            recording_config: Some(RecordingConfig::default()),
            diarization: Some(stages),
            ..Default::default()
        }),
        ..Default::default()
    });
    attach(kit, &channel).await;
    (channel, transport)
}

async fn attach(kit: &RoomKit, channel: &RealtimeVoiceChannel) {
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
}

#[tokio::test]
async fn a_pending_announcement_keeps_capture_and_stop_behind_consent() {
    let (kit, mut events) = hooked();
    let facts = roomkit::testing::EventTap::on(&kit, &["recording_started", "recording_stopped"]);
    let release = pause_start(&kit);
    let stages = Arc::new(Stages::default());
    let (channel, transport) = recording(&kit, Arc::clone(&stages)).await;
    let session = start(&channel, Metadata::new()).await;
    assert_eq!(next_event(&mut events).await.1, "capture");
    transport
        .simulate_client_audio(&session, pcm([0; 320]))
        .await
        .unwrap();
    assert_eq!(stages.frames.load(Ordering::SeqCst), 0);
    channel.end_session(&session).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), events.recv())
            .await
            .is_err()
    );
    assert_eq!(facts.types(), Vec::<String>::new());
    release.notify_one();
    assert_eq!(next_event(&mut events).await.1, "capture.wav");
    tokio::time::timeout(
        Duration::from_secs(3),
        facts.wait_for(|e| e.r#type == "recording_stopped"),
    )
    .await
    .unwrap();
    assert_eq!(facts.types(), ["recording_started", "recording_stopped"]);
    kit.close().await.unwrap();
}

#[tokio::test]
async fn a_recreated_room_does_not_receive_the_previous_recording() {
    let (kit, mut events) = hooked();
    let (channel, _) = recording(&kit, Arc::new(Stages::default())).await;
    let session = start(&channel, Metadata::new()).await;
    assert_eq!(next_event(&mut events).await.1, "capture");
    let mut other = kit
        .get_room(&room(), roomkit::GetRoomOptions::default())
        .await
        .unwrap();
    assert!(kit.store().delete_room(&room()).await.unwrap());
    other.organization_id = Some("other".into());
    kit.store().create_room(other).await.unwrap();
    channel.end_session(&session).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(80), events.recv())
            .await
            .is_err()
    );
    kit.close().await.unwrap();
}

#[path = "consent.rs"]
mod consent;

#[derive(Debug)]
struct Reports;

impl roomkit::voice::pipeline::VadProvider for Reports {
    fn name(&self) -> &'static str {
        "reports"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        _: &str,
    ) -> Result<Option<roomkit::voice::pipeline::VadEvent>, ChannelError> {
        use roomkit::voice::pipeline::{VadEvent, VadEventType};
        let mut event = if frame.data.first() == Some(&0) {
            VadEvent::new(VadEventType::Silence)
        } else {
            VadEvent::new(VadEventType::AudioLevel)
        };
        event.duration_ms = Some(125.5);
        event.level_db = Some(-30.0);
        event.confidence = Some(0.8);
        Ok(Some(event))
    }
}

#[tokio::test]
async fn local_level_and_silence_reports_finish_in_capture_order() {
    use roomkit::voice::{VadAudioLevelEvent, VadSilenceEvent};
    let (channel, _, transport) = peers(RealtimeVoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            vad: Some(Arc::new(Reports)),
            ..Default::default()
        }),
        ..Default::default()
    });
    let kit = RoomKit::new(RoomKitOptions::default());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let silence = tx.clone();
    kit.hook(
        HookTrigger::OnVadSilence,
        move |e: VadSilenceEvent, _: RoomContext| {
            let silence = silence.clone();
            async move {
                tokio::task::yield_now().await;
                silence.send(e.silence_duration_ms.to_string()).unwrap();
            }
        },
        observer(),
    )
    .unwrap();
    kit.hook(
        HookTrigger::OnVadAudioLevel,
        move |e: VadAudioLevelEvent, _: RoomContext| {
            tx.send(format!("{} {}", e.level_db, e.is_speech)).unwrap();
            async {}
        },
        observer(),
    )
    .unwrap();
    attach(&kit, &channel).await;
    let session = start(&channel, Metadata::new()).await;
    for sample in [0, 3] {
        transport
            .simulate_client_audio(&session, pcm([sample; 320]))
            .await
            .unwrap();
    }
    assert_eq!(rx.try_recv().unwrap(), "125");
    assert_eq!(rx.try_recv().unwrap(), "-30 true");
    kit.close().await.unwrap();
}

fn pause_start(kit: &RoomKit) -> Arc<tokio::sync::Notify> {
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::clone(&release);
    kit.hook(
        HookTrigger::OnRecordingStarted,
        move |_: RecordingStartedEvent, _: RoomContext| {
            let gate = Arc::clone(&gate);
            async move {
                gate.notified().await;
            }
        },
        observer(),
    )
    .unwrap();
    release
}
