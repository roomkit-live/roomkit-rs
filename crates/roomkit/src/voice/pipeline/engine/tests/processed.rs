use super::{frame, session};
use crate::voice::pipeline::{AudioPipeline, AudioPipelineConfig, AudioPipelineOptions};
use std::sync::{Arc, Mutex};

// Python: tests/voice/pipeline/test_session_end.py::TestInbound::test_a_frame_after_the_end_reaches_no_stage_and_no_listener
// Python: tests/voice/pipeline/test_stream_entry_point.py::TestStreamEntryPoint::test_a_session_caller_still_gets_its_callbacks
#[test]
fn listeners_can_end_their_session_before_the_next_frame() {
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig::default(),
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_processed_frame(move |s, f| {
        record.lock().unwrap().push((s.id.clone(), f.data.clone()));
        weak.upgrade().unwrap().on_session_ending(s);
    });
    let caller = session("caller");
    pipeline.process_frame(&caller, &frame(1)).unwrap();
    pipeline.process_frame(&caller, &frame(2)).unwrap();
    pipeline.on_session_active(&caller).unwrap();
    pipeline.process_frame(&caller, &frame(3)).unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [
            ("caller".into(), frame(1).data),
            ("caller".into(), frame(3).data)
        ]
    );
}

// Python: tests/voice/pipeline/test_stream_entry_point.py::TestStreamEntryPoint::test_it_fires_no_session_callbacks
#[test]
fn a_panicking_listener_does_not_cost_the_next_listener_its_frame() {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig::default(),
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    pipeline.on_processed_frame(|_, _| panic!("fixture listener failed"));
    let record = Arc::clone(&seen);
    pipeline.on_processed_frame(move |_, f| record.lock().unwrap().push(f.data.clone()));
    pipeline.process_inbound_stream("lane", &frame(1)).unwrap();
    pipeline
        .process_inbound(&session("caller"), &frame(2))
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), [frame(2).data]);
}

struct Inspect(Arc<dyn Fn(u8) + Send + Sync>);
impl std::fmt::Debug for Inspect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Inspect")
    }
}
impl crate::voice::pipeline::DenoiserProvider for Inspect {
    fn name(&self) -> &'static str {
        "inspect"
    }
    fn process(
        &self,
        f: &crate::voice::AudioFrame,
        _: &str,
    ) -> Result<crate::voice::AudioFrame, crate::ChannelError> {
        (self.0)(f.data[0]);
        Ok(f.clone())
    }
}

// Python: tests/voice/pipeline/test_session_end.py::TestInbound::test_a_frame_in_flight_across_the_end_leaves_no_state
#[test]
fn a_stage_can_end_its_own_session_without_delivering_the_frame() {
    let stages = Arc::new(Mutex::new(Vec::new()));
    let reached = Arc::clone(&stages);
    let pipeline: Arc<AudioPipeline> = Arc::new_cyclic(|weak: &std::sync::Weak<AudioPipeline>| {
        let weak = std::sync::Weak::clone(weak);
        AudioPipeline::new(
            AudioPipelineConfig {
                denoiser: Some(Arc::new(Inspect(Arc::new(move |v| {
                    reached.lock().unwrap().push(v);
                    weak.upgrade().unwrap().on_session_ended(&session("caller"));
                })))),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap()
    });
    let events = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    pipeline.on_processed_frame(move |_, f| observed.lock().unwrap().push(f.data[0]));
    let caller = session("caller");
    for v in [1, 2] {
        pipeline.process_inbound(&caller, &frame(v)).unwrap();
    }
    assert_eq!(*stages.lock().unwrap(), [1]);
    assert!(events.lock().unwrap().is_empty());
}

#[derive(Debug)]
struct Digit;
impl crate::voice::DtmfDetector for Digit {
    fn name(&self) -> &'static str {
        "digit"
    }
    fn process(
        &self,
        f: &crate::voice::AudioFrame,
        _: &str,
    ) -> Result<Option<crate::voice::DtmfEvent>, crate::ChannelError> {
        Ok((f.data[0] == 1).then(|| crate::voice::DtmfEvent::new("1", 80.0)))
    }
}

// A tone listener can supply a second frame before the first reaches the filters.
#[test]
fn reentrant_frames_reach_observers_in_the_order_the_denoiser_processed_them() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let dsp = Arc::clone(&trace);
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                denoiser: Some(Arc::new(Inspect(Arc::new(move |v| {
                    dsp.lock().unwrap().push(("dsp", v));
                })))),
                dtmf: Some(Arc::new(Digit)),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_dtmf(move |caller, _| {
        weak.upgrade()
            .unwrap()
            .process_inbound(caller, &frame(2))
            .unwrap();
    });
    let observed = Arc::clone(&trace);
    pipeline.on_processed_frame(move |_, f| observed.lock().unwrap().push(("seen", f.data[0])));
    pipeline
        .process_inbound(&session("caller"), &frame(1))
        .unwrap();
    assert_eq!(
        *trace.lock().unwrap(),
        [("dsp", 2), ("seen", 2), ("dsp", 1), ("seen", 1)]
    );
}

// Python: tests/voice/test_inbound_offload.py::TestSessionEndWithAFrameInFlight::test_voice_channel_unbind_leaves_no_session_state
#[test]
fn ending_while_capture_is_blocked_returns_and_discards_the_in_flight_frame() {
    use std::{sync::mpsc, time::Duration};
    let (started, stage_started) = mpsc::channel();
    let (release, stage_release) = mpsc::channel();
    let receiver = Mutex::new(stage_release);
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                denoiser: Some(Arc::new(Inspect(Arc::new(move |_| {
                    started.send(()).unwrap();
                    receiver
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                })))),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let observed = Arc::new(Mutex::new(Vec::new()));
    let trace = Arc::clone(&observed);
    pipeline.on_processed_frame(move |_, f| trace.lock().unwrap().push(f.data[0]));
    let worker = Arc::clone(&pipeline);
    let thread = std::thread::spawn(move || worker.process_inbound(&session("caller"), &frame(1)));
    stage_started.recv_timeout(Duration::from_secs(5)).unwrap();
    pipeline.on_session_ended(&session("caller"));
    release.send(()).unwrap();
    thread.join().unwrap().unwrap();
    assert!(observed.lock().unwrap().is_empty());
}
