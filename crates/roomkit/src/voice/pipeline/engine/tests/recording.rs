use super::{AudioPipeline, AudioPipelineConfig, AudioPipelineOptions, frame, session};
use crate::{
    ChannelError,
    voice::{
        AudioFrame, AudioRecorder, RecordingConfig, RecordingHandle, RecordingResult, VoiceSession,
    },
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Default)]
struct Recorder {
    refuse_start: bool,
    opened: AtomicUsize,
    opening: Mutex<Option<Arc<std::sync::Barrier>>>,
    stopping: Mutex<Option<Arc<std::sync::Barrier>>>,
    reset_on_start: Mutex<Option<std::sync::Weak<AudioPipeline>>>,
    on_stop: Mutex<Option<std::sync::Weak<AudioPipeline>>>,
    provider_closed: std::sync::atomic::AtomicBool,
    frames: Mutex<Vec<String>>,
    closed: Mutex<Vec<String>>,
}

impl AudioRecorder for Recorder {
    fn name(&self) -> &'static str {
        "test session recorder"
    }
    fn start(
        &self,
        s: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        if self.refuse_start {
            return Err("test recorder refused to start".into());
        }
        let id = self.opened.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = self.opening.lock().unwrap().take() {
            gate.wait();
            gate.wait();
        }
        if let Some(pipeline) = self
            .reset_on_start
            .lock()
            .unwrap()
            .take()
            .and_then(|w| w.upgrade())
        {
            pipeline.reset();
        }
        Ok(RecordingHandle::new(id.to_string(), s.id.clone()))
    }
    fn tap_inbound(&self, h: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        self.frames.lock().unwrap().push(h.id.clone());
        Ok(())
    }
    fn tap_outbound(&self, h: &RecordingHandle, f: &AudioFrame) -> Result<(), ChannelError> {
        self.tap_inbound(h, f)
    }
    fn stop(&self, h: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        if let Some(gate) = self.stopping.lock().unwrap().take() {
            gate.wait();
            gate.wait();
        }
        let callback = self.on_stop.lock().unwrap().take();
        if let Some(pipeline) = callback.and_then(|weak| weak.upgrade()) {
            pipeline.process_outbound(&session(&h.session_id), &frame(1))?;
        }
        assert!(!self.provider_closed.load(Ordering::Acquire));
        self.closed.lock().unwrap().push(h.id.clone());
        let mut result = RecordingResult::new(h.id.clone());
        result.urls = vec![format!("{}.wav", h.id)];
        Ok(result)
    }

    fn close(&self) {
        self.provider_closed.store(true, Ordering::Release);
    }
}

fn setup() -> (Arc<AudioPipeline>, Arc<Recorder>, Arc<VoiceSession>) {
    let recorder = Arc::new(Recorder::default());
    let p = AudioPipeline::new(
        AudioPipelineConfig {
            recorder: Some(Arc::<Recorder>::clone(&recorder)),
            recording_config: Some(RecordingConfig::default()),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    (Arc::new(p), recorder, Arc::new(session("caller")))
}

#[test]
fn a_start_callback_can_end_its_session_without_audio_or_reordered_notifications() {
    let (p, recorder, s) = setup();
    let weak = Arc::downgrade(&p);
    let events = Arc::new(Mutex::new(Vec::new()));
    let starts = Arc::clone(&events);
    p.on_recording_started(move |s, h| {
        let p = weak.upgrade().unwrap();
        p.process_inbound(&s, &frame(1)).unwrap();
        p.process_outbound(&s, &frame(1)).unwrap();
        p.on_session_ended(&s);
        starts.lock().unwrap().push(format!("started {}", h.id));
        None
    });
    let stops = Arc::clone(&events);
    let original = Arc::clone(&s);
    p.on_recording_stopped(move |s, r| {
        assert!(Arc::ptr_eq(&original, &s));
        assert_eq!(r.urls, ["0.wav"]);
        stops.lock().unwrap().push(format!("stopped {}", r.id));
        None
    });
    p.on_session_active(&s).unwrap();
    p.close();
    assert_eq!(*events.lock().unwrap(), ["started 0", "stopped 0"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0"]);
    assert!(recorder.frames.lock().unwrap().is_empty());
}

#[test]
fn an_async_start_without_a_runtime_refuses_capture() {
    let (p, recorder, s) = setup();
    p.on_recording_started(|_, _| Some(Box::pin(async { Ok(()) })));
    p.on_session_active(&s).unwrap();
    p.process_inbound(&s, &frame(1)).unwrap();
    p.close();
    assert!(recorder.frames.lock().unwrap().is_empty());
    assert_eq!(*recorder.closed.lock().unwrap(), ["0"]);
}

#[tokio::test]
async fn a_late_start_cannot_admit_or_stop_the_new_recording() {
    let (p, recorder, old) = setup();
    let new = Arc::new(session(&old.id));
    let gates = [
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    ];
    let callbacks = gates.clone();
    p.on_recording_started(move |_, h| {
        let gate = Arc::clone(&callbacks[h.id.parse::<usize>().unwrap()]);
        Some(Box::pin(async move {
            gate.notified().await;
            Ok(())
        }))
    });
    p.on_session_active(&old).unwrap();
    p.on_session_ended(&old);
    p.on_session_active(&new).unwrap();
    gates[0].notify_one();
    tokio::task::yield_now().await;
    p.process_outbound(&new, &frame(1)).unwrap();
    gates[1].notify_one();
    tokio::task::yield_now().await;
    p.process_inbound(&new, &frame(1)).unwrap();
    p.close();
    assert_eq!(*recorder.frames.lock().unwrap(), ["1"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
}

#[test]
fn a_stop_listener_can_reopen_the_same_session_id() {
    let (p, recorder, old) = setup();
    let new = Arc::new(session(&old.id));
    let next = Arc::clone(&new);
    let weak = Arc::downgrade(&p);
    p.on_recording_stopped(move |_, result| {
        if result.id == "0" {
            weak.upgrade().unwrap().on_session_active(&next).unwrap();
        }
        None
    });
    p.on_session_active(&old).unwrap();
    p.on_session_ended(&old);
    p.process_outbound(&new, &frame(1)).unwrap();
    p.close();
    assert_eq!(*recorder.frames.lock().unwrap(), ["1"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
}

#[test]
fn borrowed_activation_still_records_and_reports_a_missing_shared_session_before_opening() {
    let (p, recorder, s) = setup();
    p.on_session_active(s.as_ref()).unwrap();
    p.process_inbound(&s, &frame(1)).unwrap();
    p.on_session_ended(&s);
    p.on_recording_stopped(|_, _| None);
    let error = p.on_session_active(s.as_ref()).unwrap_err();
    assert!(error.to_string().contains("Arc<VoiceSession>"));
    assert_eq!(recorder.opened.load(Ordering::Relaxed), 1);
    p.on_session_active(&s).unwrap();
    p.close();
    assert_eq!(*recorder.frames.lock().unwrap(), ["0"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
}

// Python: tests/voice/pipeline/test_recording_callbacks.py::test_a_late_recorder_start_cannot_replace_a_reopened_recording
#[test]
fn a_recording_opened_after_its_session_ended_is_discarded() {
    let (p, recorder, s) = setup();
    let gate = Arc::new(std::sync::Barrier::new(2));
    *recorder.opening.lock().unwrap() = Some(Arc::clone(&gate));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&notices);
    p.on_recording_started(move |_, h| {
        observed.lock().unwrap().push(h.id);
        None
    });
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| p.on_session_active(&s));
        gate.wait();
        p.on_session_ended(&s);
        gate.wait();
        opening.join().unwrap().unwrap();
    });
    p.on_session_active(&s).unwrap();
    p.close();
    assert_eq!(*notices.lock().unwrap(), ["1"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
}

#[test]
fn a_refused_recording_finishes_before_the_provider_closes() {
    let (p, recorder, s) = setup();
    let gate = Arc::new(std::sync::Barrier::new(2));
    *recorder.stopping.lock().unwrap() = Some(Arc::clone(&gate));
    p.on_recording_started(|_, _| Some(Box::pin(async { Ok(()) })));
    std::thread::scope(|scope| {
        let refusal = scope.spawn(|| p.on_session_active(&s));
        gate.wait();
        p.close();
        gate.wait();
        refusal.join().unwrap().unwrap();
    });
    assert_eq!(*recorder.closed.lock().unwrap(), ["0"]);
    assert!(recorder.provider_closed.load(Ordering::Acquire));
}

#[test]
fn discarding_a_recording_allows_its_provider_to_reenter_the_stream() {
    for replace in [true, false] {
        let (p, recorder, s) = setup();
        p.on_session_active(&s).unwrap();
        *recorder.on_stop.lock().unwrap() = Some(Arc::downgrade(&p));
        let (done, result) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            if replace {
                p.on_session_active(&s).unwrap();
            } else {
                p.release_stream(&s.id);
            }
            done.send(()).unwrap();
        });
        result
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        worker.join().unwrap();
        assert!(recorder.frames.lock().unwrap().is_empty());
    }
}

#[test]
fn an_opening_crossed_by_reset_is_discarded_and_the_recorder_can_open_again() {
    let (p, recorder, s) = setup();
    let gate = Arc::new(std::sync::Barrier::new(2));
    *recorder.opening.lock().unwrap() = Some(Arc::clone(&gate));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&notices);
    p.on_recording_started(move |_, h| {
        heard.lock().unwrap().push(h.id);
        None
    });
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| p.on_session_active(&s));
        gate.wait();
        p.reset();
        gate.wait();
        opening.join().unwrap().unwrap();
    });
    p.on_session_active(&s).unwrap();
    p.process_outbound(&s, &frame(1)).unwrap();
    p.close();
    assert_eq!(*notices.lock().unwrap(), ["1"]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
    assert_eq!(*recorder.frames.lock().unwrap(), ["1"]);
}

#[test]
fn reset_during_open_discards_the_handle_and_the_next_reset_reports_its_artifact() {
    let (pipeline, recorder, session) = setup();
    let starts = Arc::new(Mutex::new(Vec::new()));
    let stops = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&starts);
    pipeline.on_recording_started(move |_, handle| {
        heard.lock().unwrap().push(handle.id);
        None
    });
    let heard = Arc::clone(&stops);
    let original = Arc::clone(&session);
    pipeline.on_recording_stopped(move |session, result| {
        assert!(Arc::ptr_eq(&session, &original));
        heard.lock().unwrap().push(result.urls);
        None
    });
    *recorder.reset_on_start.lock().unwrap() = Some(Arc::downgrade(&pipeline));
    pipeline.on_session_active(&session).unwrap();
    pipeline.on_session_active(&session).unwrap();
    pipeline.reset();
    pipeline.reset();
    pipeline.close();
    assert_eq!(*starts.lock().unwrap(), ["1"]);
    assert_eq!(*stops.lock().unwrap(), [vec!["1.wav"]]);
    assert_eq!(*recorder.closed.lock().unwrap(), ["0", "1"]);
}

#[test]
fn reset_revokes_a_frame_blocked_in_an_outbound_postprocessor() {
    #[derive(Debug)]
    struct Post(std::sync::Barrier);
    impl crate::voice::AudioPostProcessor for Post {
        fn name(&self) -> &'static str {
            "blocked output"
        }
        fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            self.0.wait();
            self.0.wait();
            Ok(frame.clone())
        }
    }

    let post = Arc::new(Post(std::sync::Barrier::new(2)));
    let recorder = Arc::new(Recorder::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            postprocessors: vec![Arc::<Post>::clone(&post)],
            recorder: Some(Arc::<Recorder>::clone(&recorder)),
            recording_config: Some(RecordingConfig::default()),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let session = session("caller");
    pipeline.on_session_active(&session).unwrap();
    std::thread::scope(|scope| {
        let playback = scope.spawn(|| pipeline.process_outbound(&session, &frame(1)));
        post.0.wait();
        pipeline.reset();
        let stopped_before_dsp_resumed = recorder.closed.lock().unwrap().clone();
        post.0.wait();
        playback.join().unwrap().unwrap();
        assert_eq!(stopped_before_dsp_resumed, ["0"]);
    });
    pipeline.close();
    assert!(recorder.frames.lock().unwrap().is_empty());
    assert_eq!(*recorder.closed.lock().unwrap(), ["0"]);
}

#[test]
fn a_refused_activation_does_not_publish_debug_taps() {
    let root = std::env::temp_dir().join(format!("roomkit-taps-{}", uuid::Uuid::new_v4()));
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            recorder: Some(Arc::new(Recorder {
                refuse_start: true,
                ..Default::default()
            })),
            recording_config: Some(RecordingConfig::default()),
            debug_taps: Some(crate::voice::pipeline::PipelineDebugTaps {
                output_dir: root.to_string_lossy().into_owned(),
                ..Default::default()
            }),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let session = session("call");
    assert!(pipeline.on_session_active(&session).is_err());
    pipeline.debug_tap(&session.id, "transport_raw", &frame(1));
    assert!(!root.exists());
}
