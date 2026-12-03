use super::*;
use bytes::Bytes;
use std::sync::{Arc, Mutex};

#[test]
fn empty_frame_does_not_evict_pcm_from_a_full_backlog() {
    let mic = MockCaptureSource::new(CaptureOptions {
        max_backlog_bytes: Some(2),
        ..CaptureOptions::default()
    })
    .unwrap();
    let mark = mic.mark();
    mic.feed(Bytes::from_static(&[1, 2])).unwrap();
    mic.feed(Bytes::new()).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    let sub = mic
        .subscribe(
            Arc::new(move |f| recorded.lock().unwrap().push(f.data.len())),
            CaptureSubscribeOptions {
                since: Some(mark),
                ..CaptureSubscribeOptions::default()
            },
        )
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), [2, 0]);
    assert_eq!(sub.replayed_bytes, 2);
    assert!(!sub.truncated);
}

#[test]
fn mock_checks_the_frame_format_when_pcm_is_emitted() {
    let mic = MockCaptureSource::new(CaptureOptions {
        channels: 3,
        ..CaptureOptions::default()
    })
    .unwrap();
    assert_eq!(mic.block_bytes(), 1920);
    assert!(
        mic.feed_blocks(0, FeedBlocksOptions::default())
            .unwrap()
            .is_empty()
    );
    assert!(mic.feed(Bytes::new()).is_err());
    assert!(mic.feed_blocks(1, FeedBlocksOptions::default()).is_err());
}
