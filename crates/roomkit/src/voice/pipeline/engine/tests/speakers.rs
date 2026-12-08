use super::{
    AudioPipeline, AudioPipelineConfig, AudioPipelineOptions, frame, session, speech::Diarizer,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

fn pipeline() -> Arc<AudioPipeline> {
    Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig {
                diarization: Some(Arc::new(Diarizer::Label)),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    )
}

// Python: tests/voice/pipeline/test_speaker_callbacks.py::test_reopening_in_a_speaker_listener_discards_the_old_notifications
#[test]
fn test_reopening_in_a_speaker_listener_discards_the_old_notifications() {
    let pipeline = pipeline();
    let weak = Arc::downgrade(&pipeline);
    let reopened = AtomicBool::new(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let first = Arc::clone(&observed);
    pipeline.on_speaker_change(move |s, _| {
        if !reopened.swap(true, Ordering::SeqCst) {
            first.lock().unwrap().push("reopened");
            let pipeline = weak.upgrade().unwrap();
            pipeline.on_session_ended(s);
            pipeline.on_session_active(s).unwrap();
        }
    });
    let speaker = Arc::clone(&observed);
    pipeline.on_speaker_change(move |_, _| speaker.lock().unwrap().push("speaker"));
    let processed = Arc::clone(&observed);
    pipeline.on_processed_frame(move |_, _| processed.lock().unwrap().push("processed"));
    let caller = session("caller");
    for _ in 0..2 {
        pipeline.process_inbound(&caller, &frame(1)).unwrap();
    }
    assert_eq!(
        *observed.lock().unwrap(),
        ["reopened", "speaker", "processed"]
    );
}

// Python: tests/voice/pipeline/test_speaker_callbacks.py::test_a_worker_delivers_a_lone_speaker_listener_on_the_home_loop
#[tokio::test]
async fn test_a_worker_delivers_a_lone_speaker_listener_on_the_home_loop() {
    let pipeline = pipeline();
    let home = tokio::runtime::Handle::current().id();
    let caller = Arc::new(session("caller"));
    let original = Arc::clone(&caller);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    // The home runtime is paused until the first listener has been registered.
    std::thread::scope(|scope| {
        scope
            .spawn(|| pipeline.process_inbound_from_worker(&caller, &frame(1)))
            .join()
            .unwrap()
            .unwrap();
    });
    pipeline.on_speaker_change(move |s, r| {
        let here = tokio::runtime::Handle::try_current().ok().map(|h| h.id());
        tx.send((
            std::ptr::eq(s, original.as_ref()),
            r.speaker_id.clone(),
            here,
        ))
        .unwrap();
    });
    let observation = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .unwrap();
    assert_eq!(observation, Some((true, Some("A".into()), Some(home))));
}
