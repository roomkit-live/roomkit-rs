//! Capture invariants that require a local clock, log sink or another thread.
#![expect(
    clippy::unwrap_used,
    reason = "a failed operation or channel fails the test"
)]
#[path = "support/warnings.rs"]
mod warnings;
use roomkit::voice::{
    AudioCaptureSource, CaptureOptions, CaptureSubscribeOptions, MockCaptureSource,
};
use std::{
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

fn source() -> MockCaptureSource {
    MockCaptureSource::new(CaptureOptions::default()).unwrap()
}

// Python: tests/test_audio_capture_source.py::TestReplay::test_live_frames_never_interleave_with_the_replay
// Python: tests/test_audio_capture_source.py::TestReplay::test_delivery_goes_direct_once_the_queue_drains
#[test]
fn live_frames_never_interleave_with_the_replay() {
    let mic = Arc::new(source());
    let mark = mic.mark();
    for i in [1, 2] {
        mic.feed(vec![i, 0].into()).unwrap();
    }
    let (send, seen) = mpsc::channel();
    let (arrived, first) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    let replay = Arc::clone(&mic);
    let worker = thread::spawn(move || {
        replay
            .subscribe(
                Arc::new(move |frame| {
                    send.send((frame.data.clone(), thread::current().id()))
                        .unwrap();
                    if frame.data.first() == Some(&1) {
                        arrived.send(()).unwrap();
                        let _ = wait.lock().unwrap().recv_timeout(Duration::from_secs(3));
                    }
                }),
                CaptureSubscribeOptions {
                    since: Some(mark),
                    ..Default::default()
                },
            )
            .unwrap()
    });
    first.recv_timeout(Duration::from_secs(3)).unwrap();
    mic.feed(vec![3, 0].into()).unwrap();
    resume.send(()).unwrap();
    let replay_id = worker.thread().id();
    let sub = worker.join().unwrap();
    assert_eq!(sub.replayed_bytes, 4);
    mic.feed(vec![4, 0].into()).unwrap();
    for i in 1..=4 {
        let (data, id) = seen.try_recv().unwrap();
        assert_eq!(data.as_ref(), [i, 0]);
        assert_eq!(
            id,
            if i == 4 {
                thread::current().id()
            } else {
                replay_id
            }
        );
    }
    assert!(seen.try_recv().is_err());
}

// Python: tests/test_audio_capture_source.py::TestSubscriberContract::test_a_slow_subscriber_is_reported
// Python: tests/test_audio_capture_source.py::TestSubscriberContract::test_a_prompt_subscriber_is_not_reported
#[test]
fn a_slow_subscriber_is_reported() {
    let mic = source();
    let (warnings, _guard) = warnings::Warnings::capture();
    let listen = |name: &str, delay| {
        mic.subscribe(
            Arc::new(move |_| {
                if let Some(duration) = delay {
                    thread::sleep(duration);
                }
            }),
            CaptureSubscribeOptions {
                name: Some(name.to_owned()),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let _fast = listen("prompt", None);
    let _slow = listen("wakeword", Some(Duration::from_millis(30)));
    for _ in 0..2 {
        mic.feed(vec![1, 0].into()).unwrap();
    }
    assert_eq!(warnings.containing("prompt"), Vec::<String>::new());
    assert_eq!(warnings.containing("wakeword").len(), 1);
}

// Python: tests/test_audio_capture_source.py::TestReplay::test_a_mark_from_another_source_is_rejected
// Python: tests/test_audio_capture_source.py::TestFormat::test_mark_is_opaque_but_comparable
#[test]
fn a_mark_from_another_source_is_rejected() {
    let mic = source();
    let first = mic.mark();
    assert_eq!(mic.mark(), first);
    mic.feed(vec![1, 0].into()).unwrap();
    assert_ne!(mic.mark(), first);
    assert!(
        source()
            .subscribe(
                Arc::new(|_| {}),
                CaptureSubscribeOptions {
                    since: Some(first),
                    ..Default::default()
                }
            )
            .is_err()
    );
}

// Python: tests/test_audio_capture_source.py::TestFormat::test_invalid_configuration_is_rejected
#[test]
fn invalid_configuration_is_rejected() {
    let opts = CaptureOptions::default();
    for invalid in [
        CaptureOptions {
            sample_rate: 0,
            ..opts.clone()
        },
        CaptureOptions {
            channels: 0,
            ..opts.clone()
        },
        CaptureOptions {
            block_duration_ms: 0,
            ..opts.clone()
        },
        CaptureOptions {
            backlog_seconds: 0.0,
            ..opts.clone()
        },
        CaptureOptions {
            max_backlog_bytes: Some(0),
            ..opts
        },
    ] {
        assert!(MockCaptureSource::new(invalid).is_err());
    }
}

// Python: tests/test_audio_capture_source.py::TestLifecycle::test_start_is_idempotent
// Python: tests/test_audio_capture_source.py::TestLifecycle::test_stop_is_idempotent
// Python: tests/test_audio_capture_source.py::TestLifecycle::test_close_deactivates_subscriptions
// Python: tests/test_audio_capture_source.py::TestFanOut::test_unsubscribe_is_idempotent
#[test]
fn close_deactivates_subscriptions() {
    let mic = source();
    mic.start().unwrap();
    mic.start().unwrap();
    assert_eq!(mic.start_count(), 1);
    let sub = mic
        .subscribe(Arc::new(|_| {}), CaptureSubscribeOptions::default())
        .unwrap();
    mic.stop();
    mic.stop();
    assert!(!mic.started());
    assert!(sub.active());
    mic.close();
    assert!(!sub.active());
    sub.unsubscribe();
    sub.unsubscribe();
    assert!(!sub.active());
}
