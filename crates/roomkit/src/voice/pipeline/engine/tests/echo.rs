use super::*;
use crate::voice::{AecProvider, VoiceCapability};
use std::sync::Mutex;

#[derive(Default, Debug)]
struct Probe {
    references: Mutex<Vec<(String, AudioFrame)>>,
    capture: AtomicUsize,
    resets: Mutex<Vec<String>>,
    closes: AtomicUsize,
}
impl AecProvider for Probe {
    fn name(&self) -> &'static str {
        "probe"
    }
    fn process(&self, mut frame: AudioFrame, _stream: &str) -> AudioFrame {
        self.capture.fetch_add(1, Ordering::Relaxed);
        frame.metadata.insert("echo_removed".into(), true.into());
        frame
    }
    fn feed_reference(&self, frame: &AudioFrame, stream: &str) {
        self.references
            .lock()
            .unwrap()
            .push((stream.into(), frame.clone()));
    }
    fn reset(&self, key: &str) {
        self.resets.lock().unwrap().push(key.into());
    }
    fn close(&self) {
        self.closes.fetch_add(1, Ordering::Relaxed);
    }
}

fn observed(options: AudioPipelineOptions) -> (AudioPipeline, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            aec: Some(Arc::<Probe>::clone(&probe)),
            ..Default::default()
        },
        options,
    )
    .unwrap();
    (pipeline, probe)
}

#[test]
fn playback_reference_uses_its_capture_format_once_and_ignores_a_departed_session() {
    let (pipeline, probe) = observed(AudioPipelineOptions::default());
    let a = session("alice");
    let b = session("bob");
    assert!(pipeline.runs_aec());
    pipeline.on_session_active(&a).unwrap();
    assert_eq!(probe.resets.lock().unwrap().as_slice(), &["alice"]);
    let capture = pipeline
        .process_inbound_stream("alice", &frame(1))
        .unwrap()
        .frame;
    assert_eq!(capture.metadata["echo_removed"], true);
    assert_eq!(capture.metadata["aec"], "probe");
    pipeline.process_outbound(&a, &frame(2)).unwrap();
    pipeline.enable_playback_aec_feed();
    let mut wide = frame(3);
    wide.sample_rate = 8000;
    wide.sample_width = 4;
    pipeline.process_outbound(&a, &wide).unwrap();
    pipeline.feed_aec_reference(&wide, &a.id);
    pipeline.feed_aec_reference(&wide, &b.id);
    pipeline.on_session_ended(&a);
    pipeline.feed_aec_reference(&wide, &a.id);
    let refs = probe.references.lock().unwrap();
    assert_eq!(refs.len(), 3);
    assert_eq!(refs[0], ("alice".into(), frame(2)));
    assert_eq!(
        (
            refs[1].0.as_str(),
            refs[1].1.sample_rate,
            refs[1].1.sample_width
        ),
        ("alice", 16000, 2)
    );
    assert_eq!(refs[2], ("bob".into(), wide));
}

#[test]
fn a_native_canceller_replaces_capture_and_reference_while_a_reference_owner_only_replaces_reference()
 {
    for (capability, expected) in [(VoiceCapability::NATIVE_AEC, 0), (VoiceCapability::NONE, 1)] {
        let (pipeline, probe) = observed(AudioPipelineOptions {
            backend_capabilities: capability,
            backend_feeds_aec_reference: true,
        });
        let a = session("alice");
        let input = frame(1);
        pipeline.process_inbound(&a, &input).unwrap();
        pipeline.process_outbound(&a, &input).unwrap();
        pipeline.feed_aec_reference(&input, &a.id);
        assert_eq!(probe.capture.load(Ordering::Relaxed), expected);
        assert!(probe.references.lock().unwrap().is_empty());
        assert_eq!(pipeline.runs_aec(), expected > 0);
        pipeline.close();
        assert_eq!(probe.closes.load(Ordering::Relaxed), expected);
    }
}

#[test]
fn ending_drains_audio_without_referencing_it_and_reactivation_restores_the_reference() {
    let (pipeline, probe) = observed(AudioPipelineOptions::default());
    let a = session("alice");
    let input = frame(3);
    pipeline.process_outbound(&a, &input).unwrap();
    pipeline.on_session_ending(&a);
    assert_eq!(pipeline.process_outbound(&a, &input).unwrap(), input);
    pipeline.feed_aec_reference(&input, &a.id);
    pipeline.on_session_ended(&a);
    pipeline.on_session_active(&a).unwrap();
    pipeline.process_outbound(&a, &input).unwrap();
    assert_eq!(probe.references.lock().unwrap().len(), 2);
}
