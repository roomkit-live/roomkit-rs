//! A worker can leave before the home runtime polls queued notifications.
use super::{AudioPipeline, AudioPipelineConfig, AudioPipelineOptions, frame, session};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

fn pipeline() -> Arc<AudioPipeline> {
    Arc::new(
        AudioPipeline::new(
            AudioPipelineConfig::default(),
            AudioPipelineOptions::default(),
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn a_capture_worker_notifies_with_the_original_activated_session() {
    let p = pipeline();
    let s = Arc::new(session("voice"));
    p.on_session_active(&s).unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    p.on_processed_frame(move |s, f| {
        s.metadata
            .lock()
            .unwrap()
            .insert("captured".into(), true.into());
        tx.send((std::thread::current().id(), f.data[0])).unwrap();
    });
    let home = std::thread::current().id();
    std::thread::scope(|scope| {
        scope
            .spawn(|| p.process_inbound_from_worker(&s, &frame(7)))
            .join()
            .unwrap()
            .unwrap();
    });
    assert!(rx.try_recv().is_err());
    assert_eq!(rx.recv().await, Some((home, 7)));
    assert_eq!(s.metadata.lock().unwrap()["captured"], true);
}

#[tokio::test]
async fn reopening_a_session_discards_callbacks_from_the_earlier_worker() {
    let p = pipeline();
    let s = Arc::new(session("voice"));
    let events = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&events);
    p.on_processed_frame(move |_, f| seen.lock().unwrap().push(f.data[0]));
    std::thread::scope(|scope| {
        scope
            .spawn(|| p.process_inbound_from_worker(&s, &frame(1)))
            .join()
            .unwrap()
            .unwrap();
    });
    p.on_session_ended(&s);
    p.on_session_active(&s).unwrap();
    p.process_inbound(&s, &frame(2)).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(*events.lock().unwrap(), [2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_caller_on_a_different_runtime_thread_still_notifies_inline() {
    let pipeline = pipeline();
    let s = session("voice");
    pipeline.on_session_active(&s).unwrap();
    let (sent, mut received) = mpsc::unbounded_channel();
    pipeline.on_processed_frame(move |_, _| sent.send(std::thread::current().id()).unwrap());
    tokio::spawn(async move {
        pipeline.process_inbound(&s, &frame(1)).unwrap();
        assert_eq!(received.try_recv().unwrap(), std::thread::current().id());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn activation_on_a_blocking_worker_keeps_the_home_runtime_and_allows_reentry() {
    let pipeline = pipeline();
    let home = std::thread::current().id();
    let worker = Arc::clone(&pipeline);
    let weak = Arc::downgrade(&pipeline);
    let (sender, mut observed) = mpsc::unbounded_channel();
    pipeline.on_processed_frame(move |s, f| {
        sender
            .send((std::thread::current().id(), f.data[0]))
            .unwrap();
        if f.data[0] == 1 {
            weak.upgrade()
                .unwrap()
                .process_inbound(s, &frame(2))
                .unwrap();
        }
    });
    tokio::task::spawn_blocking(move || {
        let s = Arc::new(session("caller"));
        worker.on_session_active(&s).unwrap();
        worker.process_inbound_from_worker(&s, &frame(1)).unwrap();
    })
    .await
    .unwrap();
    for value in [1, 2] {
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), observed.recv())
            .await
            .unwrap();
        assert_eq!(result, Some((home, value)));
    }
}

#[tokio::test]
async fn reset_drops_queued_audio_and_keeps_ended_sessions_inactive() {
    let pipeline = pipeline();
    let active = Arc::new(session("active"));
    let ended = session("ended");
    let (tx, mut rx) = mpsc::unbounded_channel();
    pipeline.on_processed_frame(move |s, f| tx.send((s.id.clone(), f.data[0])).unwrap());

    std::thread::scope(|scope| {
        scope
            .spawn(|| pipeline.process_inbound_from_worker(&active, &frame(1)))
            .join()
            .unwrap()
            .unwrap();
    });
    pipeline.on_session_ended(&ended);
    pipeline.reset();
    pipeline.process_inbound(&ended, &frame(2)).unwrap();
    pipeline.process_inbound(&active, &frame(3)).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(rx.try_recv().unwrap(), ("active".into(), 3));
    assert!(rx.try_recv().is_err());
}
