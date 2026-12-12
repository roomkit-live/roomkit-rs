use super::{frame, session};
use crate::{
    ChannelError,
    voice::{
        AudioFrame, DtmfDetector, DtmfEvent,
        pipeline::DtmfRedaction,
        pipeline::{AudioPipeline, AudioPipelineConfig, AudioPipelineOptions},
    },
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
struct Tone {
    resets: Mutex<Vec<String>>,
}
impl DtmfDetector for Tone {
    fn name(&self) -> &'static str {
        "fixture"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<DtmfEvent>, ChannelError> {
        Ok((frame.data[0] != 0).then(|| DtmfEvent::new("7", 65.0)))
    }
    fn reset(&self, stream: &str) {
        self.resets.lock().unwrap().push(stream.to_owned());
    }
}

// Python: tests/test_pipeline_engine.py::TestDTMF::test_dtmf_callback_fires
// Python: tests/test_pipeline_engine.py::TestDTMF::test_dtmf_no_event
#[test]
fn test_dtmf_callback_fires_only_for_a_session_tone() {
    let detector = Arc::new(Tone::default());
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                dtmf: Some(Arc::<Tone>::clone(&detector)),
                dtmf_redaction: Some(DtmfRedaction::default()),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&seen);
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_dtmf(move |session, tone| {
        observed
            .lock()
            .unwrap()
            .push((session.id.clone(), tone.digit.clone()));
        weak.upgrade().unwrap().release_stream(&session.id);
    });
    let after_release = Arc::clone(&seen);
    pipeline.on_dtmf(move |_, tone| {
        after_release
            .lock()
            .unwrap()
            .push(("after release".into(), tone.digit.clone()));
    });
    let lane = pipeline.process_inbound_stream("track", &frame(3)).unwrap();
    assert_eq!(lane.frame.metadata["dtmf"]["digit"], "*");
    pipeline
        .process_inbound(&session("caller"), &frame(0))
        .unwrap();
    assert!(seen.lock().unwrap().is_empty());
    pipeline
        .process_inbound(&session("caller"), &frame(3))
        .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [("caller".to_owned(), "7".to_owned())]
    );
    assert_eq!(
        *detector.resets.lock().unwrap(),
        ["track", "caller", "caller"]
    );
    pipeline.close();
    assert_eq!(
        *detector.resets.lock().unwrap(),
        ["track", "caller", "caller", "track"]
    );
}

// Python: tests/test_voice_security.py::TestDTMFRedaction::test_card_shape_keeps_the_edges
// Python: tests/test_voice_security.py::TestDTMFRedaction::test_short_sequence_is_masked_entirely
// Python: tests/test_voice_security.py::TestDTMFRedaction::test_disabled_is_a_passthrough
#[test]
fn dtmf_redaction_masks_short_inputs_and_preserves_requested_edges() {
    let mut policy = DtmfRedaction {
        keep_first: 2,
        keep_last: 1,
        mask_char: '•',
        ..Default::default()
    };
    assert_eq!(policy.mask("123456"), "12•••6");
    assert_eq!(policy.mask("123"), "•••");
    assert_eq!(policy.mask(""), "");
    policy.keep_first = usize::MAX;
    assert_eq!(policy.mask("12345"), "•••••");
    policy.enabled = false;
    assert_eq!(policy.mask("12345"), "12345");
}

#[test]
fn signalled_digit_keeps_ivr_input_and_masks_only_the_display_field() {
    use crate::voice::pipeline::dtmf::ObservedTone;
    let mut digit = DtmfEvent::new("7", 120.0);
    digit.confidence = 0.75;
    let caller = Arc::new(session("caller"));
    let masked = ObservedTone::new(digit.clone(), Some(&DtmfRedaction::default()))
        .for_session(Arc::clone(&caller));
    assert_eq!(masked.digit, "7");
    assert_eq!(masked.redacted_digit, "*");
    assert_eq!(masked.confidence.to_bits(), digit.confidence.to_bits());
    let plain = ObservedTone::new(digit, None).for_session(caller);
    assert_eq!(plain.redacted_digit, "7");
}

#[derive(Debug)]
struct FailingVad(Arc<Mutex<Vec<&'static str>>>);
impl crate::voice::pipeline::VadProvider for FailingVad {
    fn name(&self) -> &'static str {
        "failing-vad"
    }
    fn process(
        &self,
        _: &AudioFrame,
        _: &str,
    ) -> Result<Option<crate::voice::pipeline::VadEvent>, ChannelError> {
        self.0.lock().unwrap().push("vad");
        Err("VAD failed".into())
    }
}

// Python: tests/test_pipeline_engine.py::TestDTMF::test_dtmf_runs_before_aec
#[test]
fn detected_tone_notifies_before_a_failing_downstream_stage() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let detector = Arc::new(Tone::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            dtmf: Some(Arc::<Tone>::clone(&detector)),
            vad: Some(Arc::new(FailingVad(Arc::clone(&calls)))),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let events = Arc::clone(&calls);
    pipeline.on_dtmf(move |_, _| events.lock().unwrap().push("tone"));
    let caller = session("caller");
    pipeline.on_session_active(&caller).unwrap();
    assert_eq!(*detector.resets.lock().unwrap(), ["caller"]);
    assert!(pipeline.process_frame(&caller, &frame(3)).is_err());
    assert_eq!(*calls.lock().unwrap(), ["tone", "vad"]);
    pipeline.close();
    assert_eq!(*detector.resets.lock().unwrap(), ["caller", "caller"]);
}

#[derive(Debug)]
struct FreshFrame;
impl crate::voice::pipeline::DenoiserProvider for FreshFrame {
    fn name(&self) -> &'static str {
        "fresh"
    }

    fn process(&self, input: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut output = input.clone();
        output.metadata.clear();
        Ok(output)
    }
}

// Python: tests/test_voice_tts_context.py::test_dtmf_drops_the_audio_of_the_segment_it_was_heard_in
#[test]
fn a_denoiser_cannot_erase_the_marker_that_excludes_tone_audio_from_tts() {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            dtmf: Some(Arc::new(Tone::default())),
            dtmf_redaction: Some(DtmfRedaction::default()),
            denoiser: Some(Arc::new(FreshFrame)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let marked = pipeline.process_inbound_stream("s", &frame(7)).unwrap();
    assert_eq!(marked.frame.metadata["dtmf"]["digit"], "*");
    let next = pipeline.process_inbound_stream("s", &frame(0)).unwrap();
    assert!(!next.frame.metadata.contains_key("dtmf"));
}
