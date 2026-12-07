//! Public session recording, including playback cancelled after handoff.
use super::*;
use roomkit::voice::{
    AudioFrame, AudioPostProcessor,
    pipeline::{
        AudioPipelineConfig, AudioRecorder, RecordingConfig, RecordingHandle, RecordingMode,
        RecordingResult,
    },
};

#[derive(Debug, Default)]
struct Trace {
    calls: Mutex<Vec<String>>,
    outbound: Mutex<Vec<AudioFrame>>,
}
impl AudioRecorder for Trace {
    fn name(&self) -> &'static str {
        "trace"
    }
    fn start(
        &self,
        session: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        self.calls.lock().unwrap().push("start".into());
        Ok(RecordingHandle::new("rec-1".into(), session.id.clone()))
    }
    fn tap_inbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        self.calls.lock().unwrap().push("tap_inbound".into());
        Ok(())
    }
    fn tap_outbound(&self, _: &RecordingHandle, frame: &AudioFrame) -> Result<(), ChannelError> {
        self.calls.lock().unwrap().push("tap_outbound".into());
        self.outbound.lock().unwrap().push(frame.clone());
        Ok(())
    }
    fn stop(&self, handle: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        self.calls.lock().unwrap().push("stop".into());
        Ok(RecordingResult::new(handle.id.clone()))
    }
}
#[derive(Debug)]
struct Post(Vec<u8>);
impl AudioPostProcessor for Post {
    fn name(&self) -> &'static str {
        "post"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut out = frame.clone();
        out.data = self.0.clone().into();
        out.metadata.insert("origin".into(), "post".into());
        Ok(out)
    }
}
fn config(trace: &Arc<Trace>, mode: RecordingMode) -> AudioPipelineConfig {
    AudioPipelineConfig {
        recorder: Some(Arc::<Trace>::clone(trace)),
        recording_config: Some(RecordingConfig {
            mode,
            ..Default::default()
        }),
        ..Default::default()
    }
}
#[tokio::test]
async fn the_recorder_retains_postprocessor_metadata_on_interrupt() -> Result<(), ChannelError> {
    let trace = Arc::new(Trace::default());
    let mut pipeline = config(&trace, RecordingMode::Both);
    pipeline.postprocessors.push(Arc::new(Post(vec![1, 2])));
    let call = open_with_pipeline(vec![partial("wait")], true, Some(pipeline)).await?;
    let say = call.voice.say(&call.session, "Hello.", None);
    tokio::pin!(say);
    tokio::select! {
        result = &mut say => panic!("playback returned before the gate: {result:?}"),
        () = call.speaker.started.notified() => {}
    }
    call.input
        .feed_audio(AudioChunk::new(vec![0, 0].into()))
        .await?;
    tokio::time::timeout(Duration::from_secs(2), say).await??;
    {
        let frames = trace.outbound.lock().unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].metadata["origin"], "post");
        assert_eq!(frames[0].data.as_ref(), [1, 2]);
    }
    call.kit.close().await?;
    assert_eq!(
        *trace.calls.lock().unwrap(),
        ["start", "tap_outbound", "tap_inbound", "stop"]
    );
    Ok(())
}

#[derive(Debug, Default)]
struct Held {
    entered: Notify,
    release: (Mutex<bool>, std::sync::Condvar),
    recorded: std::sync::atomic::AtomicUsize,
}

impl AudioRecorder for Held {
    fn name(&self) -> &'static str {
        "held recorder"
    }

    fn start(
        &self,
        session: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        Ok(RecordingHandle::new("rec".into(), session.id.clone()))
    }

    fn stop(&self, handle: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        Ok(RecordingResult::new(handle.id.clone()))
    }

    fn tap_inbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        Ok(())
    }

    fn tap_outbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        self.entered.notify_one();
        let (lock, cv) = &self.release;
        drop(cv.wait_while(lock.lock().unwrap(), |open| !*open).unwrap());
        self.recorded.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn interrupting_a_slow_recorder_preserves_exactly_the_frames_delivered()
-> Result<(), ChannelError> {
    let recorder = Arc::new(Held::default());
    let pipeline = AudioPipelineConfig {
        recorder: Some(Arc::<Held>::clone(&recorder)),
        recording_config: Some(RecordingConfig::default()),
        ..Default::default()
    };
    let call = open_with_pipeline(vec![], true, Some(pipeline)).await?;
    let say = call.voice.say(&call.session, "Test", None);
    tokio::pin!(say);
    tokio::select! {
        () = recorder.entered.notified() => {},
        result = &mut say => panic!("returned: {result:?}"),
    }
    call.voice.unbind_session(&call.session);
    say.await?;
    *recorder.release.0.lock().unwrap() = true;
    recorder.release.1.notify_all();
    call.kit.close().await?;
    let delivered = call.speaker.delivered.load(Ordering::SeqCst);
    assert_eq!(delivered, 1);
    assert_eq!(recorder.recorded.load(Ordering::SeqCst), delivered);
    Ok(())
}

#[tokio::test]
async fn kit_close_waits_for_the_final_recording_hook() -> Result<(), ChannelError> {
    let recorder = Arc::new(Trace::default());
    let call =
        open_with_pipeline(vec![], true, Some(config(&recorder, RecordingMode::Both))).await?;
    let finished = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&finished);
    let called = Arc::clone(&entered);
    call.kit.hook(
        roomkit::HookTrigger::OnRecordingStopped,
        move |_: roomkit::voice::RecordingStoppedEvent, _: roomkit::model::RoomContext| {
            let flag = Arc::clone(&flag);
            let called = Arc::clone(&called);
            async move {
                called.store(true, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                flag.store(true, Ordering::SeqCst);
            }
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..roomkit::HookOptions::default()
        },
    )?;
    call.kit.close().await?;
    assert!(entered.load(Ordering::SeqCst));
    assert!(finished.load(Ordering::SeqCst));
    Ok(())
}

#[tokio::test]
async fn immediately_ended_session_announces_start_and_stop() -> Result<(), ChannelError> {
    let recorder = Arc::new(Trace::default());
    let call =
        open_with_pipeline(vec![], true, Some(config(&recorder, RecordingMode::Both))).await?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let stopped = Arc::new(Notify::new());
    for name in ["recording_started", "recording_stopped"] {
        let seen = Arc::clone(&seen);
        let stopped = Arc::clone(&stopped);
        call.kit.on(name, move |_| {
            seen.lock().unwrap().push(name);
            if name == "recording_stopped" {
                stopped.notify_one();
            }
            async {}
        })?;
    }
    call.voice.unbind_session(&call.session);
    tokio::time::timeout(Duration::from_secs(1), stopped.notified()).await?;
    call.kit.close().await?;
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["recording_started", "recording_stopped"]
    );
    Ok(())
}

#[tokio::test]
async fn an_unreadable_room_cannot_admit_frames_to_its_recording() -> Result<(), ChannelError> {
    let trace = Arc::new(Trace::default());
    let call = open_with_pipeline(
        vec![partial("")],
        true,
        Some(config(&trace, RecordingMode::Both)),
    )
    .await?;
    roomkit::testing::idle(&call.kit).await;
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::default());
    let called = Arc::clone(&hook_calls);
    call.kit.hook(
        roomkit::HookTrigger::OnRecordingStarted,
        move |_: roomkit::voice::RecordingStartedEvent, _: roomkit::model::RoomContext| {
            called.fetch_add(1, Ordering::Relaxed);
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let room = RoomId::new("unavailable")?;
    let mut binding = call
        .kit
        .get_binding(&call.room, &call.id, roomkit::GetBindingOptions::default())
        .await?;
    binding.room_id = room.clone();
    let session = Arc::new(VoiceSession::new(
        "new-session".into(),
        room.clone(),
        ParticipantId::new("p")?,
        call.id.clone(),
        VoiceSessionOptions::default(),
    ));
    let input = call.voice.bind_session(session, &room, binding)?;
    roomkit::testing::idle(&call.kit).await;
    input.feed_audio(AudioChunk::new(vec![0, 0].into())).await?;
    input.finish_input();
    input.wait().await?;
    assert_eq!(hook_calls.load(Ordering::Relaxed), 0);
    assert!(
        !trace
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|name| name == "tap_inbound")
    );
    call.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_session_closed_during_its_start_hook_announces_start_then_stop()
-> Result<(), ChannelError> {
    let recorder = Arc::new(Trace::default());
    let call =
        open_with_pipeline(vec![], true, Some(config(&recorder, RecordingMode::Both))).await?;
    roomkit::testing::idle(&call.kit).await;
    let progress = Arc::new((Notify::new(), Notify::new()));
    let gate = Arc::clone(&progress);
    call.kit.hook(
        roomkit::HookTrigger::OnRecordingStarted,
        move |_: roomkit::voice::RecordingStartedEvent, _: roomkit::model::RoomContext| {
            let gate = Arc::clone(&gate);
            async move {
                gate.0.notify_one();
                gate.1.notified().await;
            }
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let finalized = Arc::new(Notify::new());
    let finished = Arc::clone(&finalized);
    call.kit.hook(
        roomkit::HookTrigger::OnRecordingStopped,
        move |_: roomkit::voice::RecordingStoppedEvent, _: roomkit::model::RoomContext| {
            finished.notify_one();
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let stopped = Arc::new(Notify::new());
    for name in ["recording_started", "recording_stopped"] {
        let seen = Arc::clone(&seen);
        let stopped = Arc::clone(&stopped);
        call.kit.on(name, move |_| {
            seen.lock().unwrap().push(name);
            if name == "recording_stopped" {
                stopped.notify_one();
            }
            async {}
        })?;
    }
    let session = Arc::new(VoiceSession::new(
        "s2".into(),
        call.room.clone(),
        ParticipantId::new("p2")?,
        call.id.clone(),
        VoiceSessionOptions::default(),
    ));
    let binding = call
        .kit
        .get_binding(&call.room, &call.id, roomkit::GetBindingOptions::default())
        .await?;
    let _input = call
        .voice
        .bind_session(Arc::clone(&session), &call.room, binding)?;
    progress.0.notified().await;
    call.voice.unbind_session(&session);
    tokio::time::timeout(Duration::from_secs(2), finalized.notified()).await?;
    assert!(seen.lock().unwrap().is_empty());
    progress.1.notify_one();
    tokio::time::timeout(Duration::from_secs(2), stopped.notified()).await?;
    roomkit::testing::idle(&call.kit).await;
    let announcements = seen.lock().unwrap().clone();
    call.kit.close().await?;
    assert_eq!(announcements, ["recording_started", "recording_stopped"]);
    Ok(())
}
