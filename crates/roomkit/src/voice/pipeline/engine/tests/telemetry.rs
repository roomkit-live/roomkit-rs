use super::*;
use crate::telemetry::{Attr, MockTelemetryProvider, SpanKind};

fn observed(provider: &Arc<MockTelemetryProvider>) -> AudioPipeline {
    AudioPipeline::new(
        AudioPipelineConfig {
            telemetry: Some(Arc::<MockTelemetryProvider>::clone(provider)),
            vad: Some(Arc::new(Detector::default())),
            diarization: Some(Arc::new(Diarizer)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap()
}

// Python: tests/test_telemetry.py::test_speech_segment_has_voice_session_parent
// Python: tests/test_telemetry.py::test_speech_segment_has_stage_timings
// Python: tests/test_telemetry.py::test_speech_segment_has_frame_count
// Python: tests/test_telemetry.py::test_speech_segment_has_active_stages
#[test]
fn only_frames_inside_the_segment_contribute_to_the_session_trace() {
    let provider = Arc::new(MockTelemetryProvider::default());
    let pipeline = observed(&provider);
    let caller = session("caller");
    pipeline.on_session_active(&caller).unwrap();
    pipeline.set_parent_span("caller", "parent").unwrap();
    for _ in 0..3 {
        pipeline.process_inbound(&caller, &frame(1)).unwrap();
    }
    let spans = provider.completed_spans();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.kind, SpanKind::PipelineSpeechSegment);
    assert_eq!(span.session_id.as_deref(), Some("caller"));
    assert_eq!(span.parent_id.as_deref(), Some("parent"));
    assert_eq!(span.attributes[Attr::PIPELINE_FRAMES], 2);
    assert_eq!(span.attributes[Attr::PIPELINE_STAGES], "vad,diarization");
    for stage in ["vad", "diarization"] {
        assert!(
            span.attributes[&format!("pipeline.{stage}_ms")]
                .as_f64()
                .unwrap()
                >= 0.0
        );
    }
}

// Python: tests/test_telemetry.py::test_segment_span_ended_on_session_end
#[test]
fn release_and_session_end_finish_speech_segments_normally() {
    for lane in [false, true] {
        let provider = Arc::new(MockTelemetryProvider::default());
        let pipeline = observed(&provider);
        let caller = session("s");
        pipeline.process_inbound(&caller, &frame(1)).unwrap();
        assert_eq!(provider.get_active_spans().len(), 1);
        if lane {
            pipeline.release_stream("s");
        } else {
            pipeline.on_session_ended(&caller);
        }
        assert_eq!(provider.get_active_spans().len(), 0);
        pipeline.close();
        let spans = provider.completed_spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].status, "ok");
        assert_eq!(spans[0].attributes[Attr::PIPELINE_FRAMES], 0);
    }
}

// Python: tests/test_telemetry.py::test_abandoned_segments_are_cancelled_once
#[test]
fn abandoned_segments_are_cancelled_once() {
    for reset in [false, true] {
        let provider = Arc::new(MockTelemetryProvider::default());
        let pipeline = observed(&provider);
        pipeline.process_inbound(&session("s"), &frame(1)).unwrap();
        assert_eq!(provider.get_active_spans().len(), 1);
        if reset {
            pipeline.reset();
        } else {
            pipeline.close();
        }
        assert_eq!(provider.get_active_spans().len(), 0);
        pipeline.close();
        let spans = provider.completed_spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].status, "cancelled");
        assert!(!spans[0].attributes.contains_key(Attr::PIPELINE_FRAMES));
    }
}

#[derive(Debug)]
struct PausedEnd(std::sync::Barrier);

impl VadProvider for PausedEnd {
    fn name(&self) -> &'static str {
        "paused-end"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        if frame.data[0] == 1 {
            return Ok(Some(VadEvent::new(VadEventType::SpeechStart)));
        }
        self.0.wait();
        self.0.wait();
        Ok(Some(VadEvent::new(VadEventType::SpeechEnd)))
    }
}

// Python: tests/test_telemetry.py::test_reset_during_span_creation_cancels_the_late_span
// Python: tests/test_telemetry.py::test_reset_during_vad_ignores_the_previous_segment
#[test]
fn a_busy_stream_keeps_the_reset_reason_until_its_owner_releases_it() {
    let provider = Arc::new(MockTelemetryProvider::default());
    let vad = Arc::new(PausedEnd(std::sync::Barrier::new(2)));
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            telemetry: Some(Arc::<MockTelemetryProvider>::clone(&provider)),
            vad: Some(Arc::<PausedEnd>::clone(&vad)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    pipeline.process_inbound(&session("s"), &frame(1)).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| pipeline.process_inbound(&session("s"), &frame(2)));
        vad.0.wait();
        pipeline.reset();
        vad.0.wait();
        worker.join().unwrap().unwrap();
    });
    assert_eq!(provider.get_active_spans().len(), 0);
    let spans = provider.completed_spans();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].status, "cancelled");
    assert!(!spans[0].attributes.contains_key(Attr::PIPELINE_FRAMES));
}

#[derive(Debug)]
struct EndingVad {
    pipeline: std::sync::Weak<AudioPipeline>,
    close: bool,
}

impl VadProvider for EndingVad {
    fn name(&self) -> &'static str {
        "ending-vad"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        if frame.data[0] == 1 {
            return Ok(Some(VadEvent::new(VadEventType::SpeechStart)));
        }
        let pipeline = self.pipeline.upgrade().unwrap();
        if self.close {
            pipeline.close();
        } else {
            pipeline.reset();
        }
        Ok(Some(VadEvent::new(VadEventType::SpeechEnd)))
    }
}

// Python: tests/test_telemetry.py::test_reset_during_vad_ignores_the_previous_segment
#[test]
fn teardown_requested_by_the_detector_wins_over_its_speech_end() {
    for close in [false, true] {
        let provider = Arc::new(MockTelemetryProvider::default());
        let pipeline = Arc::new_cyclic(|weak| {
            AudioPipeline::new(
                AudioPipelineConfig {
                    telemetry: Some(Arc::<MockTelemetryProvider>::clone(&provider)),
                    vad: Some(Arc::new(EndingVad {
                        pipeline: std::sync::Weak::clone(weak),
                        close,
                    })),
                    ..Default::default()
                },
                AudioPipelineOptions::default(),
            )
            .unwrap()
        });
        pipeline.process_inbound_stream("lane", &frame(1)).unwrap();
        pipeline.process_inbound_stream("lane", &frame(2)).unwrap();
        assert_eq!(provider.get_active_spans().len(), 0);
        let spans = provider.completed_spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].status, "cancelled");
        assert!(!spans[0].attributes.contains_key(Attr::PIPELINE_FRAMES));
    }
}

// Python: tests/test_telemetry.py::test_no_segment_span_without_vad
#[test]
fn counters_are_cumulative_per_stream_and_restart_after_release() {
    let provider = Arc::new(MockTelemetryProvider::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            telemetry: Some(Arc::<MockTelemetryProvider>::clone(&provider)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let input = frame(2);
    for _ in 0..499 {
        for key in ["left", "right"] {
            pipeline.process_inbound_stream(key, &input).unwrap();
        }
    }
    assert_eq!(provider.metrics().len(), 0);
    pipeline.release_stream("left");
    pipeline.process_inbound_stream("left", &input).unwrap();
    for _ in 0..501 {
        pipeline.process_inbound_stream("right", &input).unwrap();
    }
    let metrics = provider.metrics();
    assert_eq!(metrics.len(), 4);
    assert_eq!(metrics[0].0, "roomkit.pipeline.frame_count");
    assert_eq!(metrics[0].1.to_bits(), 500_f64.to_bits());
    assert_eq!(metrics[3].0, "roomkit.pipeline.bytes_processed");
    assert_eq!(metrics[3].1.to_bits(), 640_000_f64.to_bits());
    assert_eq!(metrics[3].2, "bytes");
    assert_eq!(metrics[3].3["session_id"], "right");
    assert_eq!(provider.spans().len(), 0);
}

#[derive(Debug)]
struct Unavailable;

impl crate::voice::pipeline::DenoiserProvider for Unavailable {
    fn name(&self) -> &'static str {
        "unavailable"
    }

    fn process(&self, _: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        Err("device offline".into())
    }
}

// Python: tests/test_pipeline_engine.py::test_auto_selected_agc_is_reported_in_pipeline_telemetry
// Python: tests/test_pipeline_engine.py::test_failing_stage_still_reports_its_timing
#[test]
fn traces_include_failed_stages_and_exclude_gain_provided_by_the_device() {
    for (capabilities, names) in [
        (VoiceCapability::NONE, "agc,denoiser,vad"),
        (VoiceCapability::NATIVE_AGC, "denoiser,vad"),
    ] {
        let provider = Arc::new(MockTelemetryProvider::default());
        let pipeline = AudioPipeline::new(
            AudioPipelineConfig {
                telemetry: Some(Arc::<MockTelemetryProvider>::clone(&provider)),
                vad: Some(Arc::new(Detector::default())),
                agc_config: Some(crate::voice::pipeline::AgcConfig::default()),
                denoiser: Some(Arc::new(Unavailable)),
                ..Default::default()
            },
            AudioPipelineOptions {
                backend_capabilities: capabilities,
                ..AudioPipelineOptions::default()
            },
        )
        .unwrap();
        for _ in 0..3 {
            pipeline.process_inbound_stream("s", &frame(42)).unwrap();
        }
        let spans = provider.completed_spans();
        let attributes = &spans.first().unwrap().attributes;
        assert_eq!(attributes[Attr::PIPELINE_STAGES], names);
        assert!(attributes.contains_key("pipeline.denoiser_ms"));
        assert_eq!(
            attributes.contains_key("pipeline.agc_ms"),
            names.starts_with("agc")
        );
    }
}
