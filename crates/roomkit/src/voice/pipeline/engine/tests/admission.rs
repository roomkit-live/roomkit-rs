use super::*;
use crate::voice::AecProvider;
use std::sync::{Mutex, Weak};

#[derive(Debug, Default)]
struct Reentrant {
    pipeline: Mutex<Weak<AudioPipeline>>,
    ended: AtomicBool,
    references: AtomicUsize,
    inputs: AtomicUsize,
    edges: Mutex<Vec<(String, bool)>>,
}

impl AecProvider for Reentrant {
    fn name(&self) -> &'static str {
        "reentrant"
    }
    fn process(&self, frame: AudioFrame, _: &str) -> AudioFrame {
        self.inputs.fetch_add(1, Ordering::Relaxed);
        frame
    }
    fn feed_reference(&self, _: &AudioFrame, _: &str) {
        self.references.fetch_add(1, Ordering::Relaxed);
    }
    fn supports_stream_activity(&self) -> bool {
        true
    }
    fn set_stream_active(&self, key: &str, active: bool) {
        self.edges.lock().unwrap().push((key.into(), active));
        let pipeline = self.pipeline.lock().unwrap().upgrade().unwrap();
        if key == "a" && active {
            pipeline.on_session_ended(&session("b"));
            pipeline.release_stream(key);
        }
    }
    fn reset(&self, key: &str) {
        if key == "reenter" {
            let pipeline = self.pipeline.lock().unwrap().upgrade().unwrap();
            pipeline.process_inbound_stream(key, &frame(7)).unwrap();
            pipeline.process_outbound(&session(key), &frame(9)).unwrap();
        }
        if matches!(key, "c" | "lane") && !self.ended.swap(true, Ordering::Relaxed) {
            let pipeline = self.pipeline.lock().unwrap().upgrade().unwrap();
            if key == "lane" {
                pipeline.release_stream(key);
            } else {
                pipeline.on_session_ended(&session(key));
            }
        }
    }
}

#[test]
fn an_echo_provider_can_end_streams_from_its_activity_and_reset_callbacks() {
    let echo = Arc::new(Reentrant::default());
    let pipeline = Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                aec: Some(Arc::<Reentrant>::clone(&echo)),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    );
    *echo.pipeline.lock().unwrap() = Arc::downgrade(&pipeline);
    pipeline.set_aec_active("b", true, None);
    pipeline.set_aec_active("a", true, None);
    assert_eq!(
        *echo.edges.lock().unwrap(),
        [
            ("b".into(), true),
            ("a".into(), true),
            ("b".into(), false),
            ("a".into(), false),
        ]
    );
    pipeline.feed_aec_reference(&frame(3), "c");
    assert_eq!(echo.references.load(Ordering::Relaxed), 0);
    echo.ended.store(false, Ordering::Relaxed);
    pipeline.feed_aec_reference(&frame(4), "lane");
    assert_eq!(echo.references.load(Ordering::Relaxed), 0);
    echo.ended.store(false, Ordering::Relaxed);
    pipeline.process_inbound_stream("lane", &frame(5)).unwrap();
    assert_eq!(echo.inputs.load(Ordering::Relaxed), 0);
    pipeline.process_inbound_stream("lane", &frame(6)).unwrap();
    assert_eq!(echo.inputs.load(Ordering::Relaxed), 1);
    echo.ended.store(false, Ordering::Relaxed);
    pipeline
        .process_inbound_stream("reenter", &frame(8))
        .unwrap();
    assert_eq!(echo.inputs.load(Ordering::Relaxed), 2);
    pipeline.release_stream("reenter");
    assert_eq!(echo.inputs.load(Ordering::Relaxed), 2);
    assert_eq!(echo.references.load(Ordering::Relaxed), 0);
    pipeline.close();
}
