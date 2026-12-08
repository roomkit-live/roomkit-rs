use super::{AudioPipeline, AudioPipelineConfig, AudioPipelineOptions, Detector, frame, session};
use crate::voice::pipeline::{DiarizationProvider, DiarizationResult};
use crate::{ChannelError, voice::AudioFrame};
use std::sync::{Arc, Mutex};

// Python: tests/voice/pipeline/test_session_end.py::TestInbound::test_a_frame_in_flight_across_the_end_leaves_no_state
#[test]
fn reopening_at_speech_start_suppresses_the_old_frame_and_the_remaining_observers() {
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                vad: Some(Arc::new(Detector::default())),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_vad_event(move |s, _| {
        let pipeline = weak.upgrade().unwrap();
        pipeline.on_session_ended(s);
        pipeline.on_session_active(s).unwrap();
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::clone(&seen);
    pipeline.on_vad_event(move |_, _| events.lock().unwrap().push("stale VAD"));
    let speech = Arc::clone(&seen);
    pipeline.on_speech_frame(move |_, _| speech.lock().unwrap().push("stale speech"));
    let processed = Arc::clone(&seen);
    pipeline.on_processed_frame(move |_, _| processed.lock().unwrap().push("processed"));
    let caller = session("caller");
    pipeline.process_inbound(&caller, &frame(1)).unwrap();
    assert!(seen.lock().unwrap().is_empty());
    pipeline.process_inbound(&caller, &frame(2)).unwrap();
    assert_eq!(*seen.lock().unwrap(), ["processed"]);
}

#[derive(Debug)]
pub(super) enum Diarizer {
    Reject,
    Label,
}
impl DiarizationProvider for Diarizer {
    fn name(&self) -> &'static str {
        "test diarizer"
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<Option<DiarizationResult>, ChannelError> {
        match self {
            Self::Reject => Err("diarization failed".into()),
            Self::Label => Ok(Some(DiarizationResult {
                speaker_id: Some("A".into()),
                confidence: 1.0,
                is_new_speaker: true,
            })),
        }
    }
}

// Python: tests/test_audio_pipeline.py::TestAudioPipelineMultipleCallbacks::test_multiple_vad_event_callbacks
#[test]
fn a_later_stage_error_preserves_the_vad_and_speech_notifications() {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::new(Detector::default())),
            diarization: Some(Arc::new(Diarizer::Reject)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    pipeline.on_vad_event(|_, _| panic!("fixture callback"));
    let observed = Arc::clone(&seen);
    pipeline.on_vad_event(move |_, _| observed.lock().unwrap().push("event"));
    let observed = Arc::clone(&seen);
    pipeline.on_speech_frame(move |_, f| {
        assert!(f.metadata.contains_key("vad"));
        assert!(!f.metadata.contains_key("vad_is_speech"));
        observed.lock().unwrap().push("frame");
    });
    let observed = Arc::clone(&seen);
    pipeline.on_processed_frame(move |_, _| observed.lock().unwrap().push("processed"));
    assert!(
        pipeline
            .process_frame(&session("caller"), &frame(3))
            .is_err()
    );
    assert_eq!(*seen.lock().unwrap(), ["event", "frame"]);
}

// Python: tests/voice/pipeline/test_offload_callbacks.py::test_a_worker_chain_calls_back_on_the_home_loop_in_chain_order
#[tokio::test]
async fn a_deferred_speech_frame_observes_the_completed_frame_metadata() {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::new(Detector::default())),
            diarization: Some(Arc::new(Diarizer::Label)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let caller = Arc::new(session("caller"));
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    pipeline.on_speech_frame(move |_, f| sent.send(f.metadata.clone()).unwrap());
    std::thread::scope(|scope| {
        scope
            .spawn(|| pipeline.process_inbound_from_worker(&caller, &frame(1)))
            .join()
            .unwrap()
            .unwrap();
    });
    let metadata = received.recv().await.unwrap();
    assert_eq!(metadata["vad_is_speech"], true);
    assert_eq!(metadata["diarization"]["speaker_id"], "A");
}

// Python: tests/voice/pipeline/test_vad_reentry.py::test_inline_speech_frames_follow_the_latest_boundary
#[test]
fn test_inline_speech_frames_follow_the_latest_boundary() {
    use crate::voice::pipeline::{VadEvent, VadEventType, VadProvider};
    #[derive(Debug)]
    struct Boundaries(Mutex<std::vec::IntoIter<VadEventType>>);
    impl VadProvider for Boundaries {
        fn name(&self) -> &'static str {
            "boundaries"
        }
        fn process(&self, _: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
            Ok(self.0.lock().unwrap().next().map(VadEvent::new))
        }
    }
    use VadEventType::{SpeechEnd, SpeechStart};
    for (first, second, expected) in [
        (SpeechStart, SpeechEnd, vec![]),
        (SpeechEnd, SpeechStart, vec![2, 1]),
    ] {
        let pipeline = Arc::new(
            AudioPipeline::new(
                AudioPipelineConfig {
                    vad: Some(Arc::new(Boundaries(Mutex::new(
                        vec![first, second].into_iter(),
                    )))),
                    ..Default::default()
                },
                AudioPipelineOptions::default(),
            )
            .unwrap(),
        );
        let weak = Arc::downgrade(&pipeline);
        pipeline.on_vad_event(move |s, event| {
            if event.r#type == first {
                weak.upgrade()
                    .unwrap()
                    .process_inbound(s, &frame(2))
                    .unwrap();
            }
        });
        let frames = Arc::new(Mutex::new(Vec::new()));
        let collected = Arc::clone(&frames);
        pipeline.on_speech_frame(move |_, f| collected.lock().unwrap().push(f.data[0]));
        pipeline
            .process_inbound(&session("caller"), &frame(1))
            .unwrap();
        assert_eq!(*frames.lock().unwrap(), expected);
    }
}

// Python: tests/voice/pipeline/test_vad_reentry.py::test_worker_event_registers_listeners_for_the_same_frame
#[tokio::test]
async fn test_worker_event_registers_listeners_for_the_same_frame() {
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                vad: Some(Arc::new(Detector::default())),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_vad_event(move |_, _| {
        sent.send("event").unwrap();
        let pipeline = weak.upgrade().unwrap();
        let frames = sent.clone();
        pipeline.on_speech_frame(move |_, _| frames.send("frame").unwrap());
        let processed = sent.clone();
        pipeline.on_processed_frame(move |_, _| processed.send("processed").unwrap());
    });
    let caller = Arc::new(session("caller"));
    std::thread::scope(|scope| {
        scope
            .spawn(|| pipeline.process_inbound_from_worker(&caller, &frame(1)))
            .join()
            .unwrap()
            .unwrap();
    });
    for expected in ["event", "frame", "processed"] {
        let actual = tokio::time::timeout(std::time::Duration::from_secs(2), received.recv())
            .await
            .unwrap();
        assert_eq!(actual, Some(expected));
    }
}
