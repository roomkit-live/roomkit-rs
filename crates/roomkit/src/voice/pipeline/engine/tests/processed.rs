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
