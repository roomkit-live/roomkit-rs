use super::*;
use crate::voice::{CaptureOptions, CaptureSubscribeOptions, MockCaptureSource};
use bytes::Bytes;
use std::sync::Mutex;

/// Hears its phrase in a block filled with `trigger`, begun `elapsed_ms` earlier.
#[derive(Debug, Default)]
struct Scripted {
    trigger: u8,
    elapsed_ms: f64,
    failure: bool,
    heard: Mutex<Vec<(String, u8)>>,
    reset: Mutex<Vec<String>>,
}
impl Scripted {
    fn blocks(&self) -> Vec<u8> {
        self.heard.lock().unwrap().iter().map(|h| h.1).collect()
    }
    fn streams(&self) -> Vec<String> {
        let mut streams: Vec<_> = self
            .heard
            .lock()
            .unwrap()
            .iter()
            .map(|h| h.0.clone())
            .collect();
        streams.dedup();
        streams
    }
}
impl WakeWordDetector for Scripted {
    fn name(&self) -> &'static str {
        "Scripted"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<WakeWordDetection>, ChannelError> {
        if self.failure {
            return Err("broken model".into());
        }
        let block = frame.data[0];
        self.heard.lock().unwrap().push((stream.into(), block));
        Ok((block == self.trigger).then(|| WakeWordDetection {
            phrase: "salut marcel".into(),
            confidence: Some(0.9),
            elapsed_ms: self.elapsed_ms,
        }))
    }
    fn reset(&self, stream: &str) {
        self.reset.lock().unwrap().push(stream.into());
    }
}

fn mic() -> Arc<MockCaptureSource> {
    Arc::new(MockCaptureSource::new(CaptureOptions::default()).unwrap())
}
fn feed(mic: &MockCaptureSource, blocks: std::ops::RangeInclusive<u8>) {
    for fill in blocks {
        mic.feed(Bytes::from(vec![fill; mic.block_bytes()]))
            .unwrap();
    }
}
fn listener(
    mic: &Arc<MockCaptureSource>,
    detector: &Arc<Scripted>,
    pre_roll_ms: u32,
) -> WakeWordListener {
    let source: Arc<dyn AudioCaptureSource> = Arc::<MockCaptureSource>::clone(mic);
    let detector: Arc<dyn WakeWordDetector> = Arc::<Scripted>::clone(detector);
    let options = WakeWordListenerOptions {
        pre_roll_ms,
        ..Default::default()
    };
    WakeWordListener::new(source, detector, options)
}
/// First byte of each block a session gets when it opens with this wake word.
fn replay(mic: &MockCaptureSource, wake: &WakeWord) -> Vec<u8> {
    let mark = wake.session_metadata().get("capture_since").cloned();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let sub = mic
        .subscribe(
            Arc::new(move |f| sink.lock().unwrap().push(f.data[0])),
            CaptureSubscribeOptions {
                since: Some(serde_json::from_value(mark.unwrap()).unwrap()),
                name: None,
            },
        )
        .unwrap();
    assert!(!sub.truncated);
    sub.unsubscribe();
    seen.lock().unwrap().clone()
}
/// Start a wait and let it attach before the test feeds any audio.
async fn armed(
    listener: &WakeWordListener,
) -> tokio::task::JoinHandle<Result<WakeWord, ChannelError>> {
    let listener = listener.clone();
    let wait = tokio::spawn(async move { listener.listen().await });
    tokio::task::yield_now().await;
    wait
}

#[tokio::test]
async fn a_session_replays_the_phrase_and_the_request_that_follows_it() {
    let (mic, detector) = (
        mic(),
        Arc::new(Scripted {
            trigger: 20,
            elapsed_ms: 100.0,
            ..Default::default()
        }),
    );
    let wait = armed(&listener(&mic, &detector, 40)).await;
    feed(&mic, 1..=20);
    let wake = wait.await.unwrap().unwrap();
    assert_eq!(
        (wake.phrase.as_str(), wake.confidence),
        ("salut marcel", Some(0.9))
    );
    // Spoken while the session is being opened.
    feed(&mic, 21..=25);
    // Five blocks of phrase and two of pre-roll end with block 20.
    assert_eq!(replay(&mic, &wake), (14..=25).collect::<Vec<_>>());
}

#[tokio::test]
async fn the_detector_hears_nothing_between_two_waits() {
    let (mic, detector) = (
        mic(),
        Arc::new(Scripted {
            trigger: 3,
            ..Default::default()
        }),
    );
    let listener = listener(&mic, &detector, 0);
    let wait = armed(&listener).await;
    feed(&mic, 1..=3);
    wait.await.unwrap().unwrap();
    feed(&mic, 50..=60);
    let wait = armed(&listener).await;
    feed(&mic, 1..=3);
    wait.await.unwrap().unwrap();
    assert_eq!(detector.blocks(), [1, 2, 3, 1, 2, 3]);
    // Each wait has a stream of its own, released at its end.
    assert_eq!(detector.streams().len(), 2);
    assert_eq!(*detector.reset.lock().unwrap(), detector.streams());
}

#[tokio::test]
async fn a_mark_never_reaches_into_the_previous_conversation() {
    let (mic, detector) = (
        mic(),
        Arc::new(Scripted {
            trigger: 2,
            elapsed_ms: 500.0,
            ..Default::default()
        }),
    );
    feed(&mic, 100..=120);
    let wait = armed(&listener(&mic, &detector, 500)).await;
    feed(&mic, 1..=2);
    assert_eq!(replay(&mic, &wait.await.unwrap().unwrap()), [1, 2]);
}

#[tokio::test]
async fn dropping_the_wait_detaches_the_detector() {
    let (mic, detector) = (
        mic(),
        Arc::new(Scripted {
            trigger: 99,
            ..Default::default()
        }),
    );
    let wait = armed(&listener(&mic, &detector, 0)).await;
    wait.abort();
    assert!(wait.await.unwrap_err().is_cancelled());
    feed(&mic, 1..=5);
    tokio::task::yield_now().await;
    assert_eq!(detector.blocks(), [0_u8; 0]);
    assert_eq!(detector.reset.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_detector_failure_ends_the_wait() {
    let (mic, detector) = (
        mic(),
        Arc::new(Scripted {
            failure: true,
            ..Default::default()
        }),
    );
    let wait = armed(&listener(&mic, &detector, 0)).await;
    feed(&mic, 1..=1);
    assert_eq!(wait.await.unwrap().unwrap_err().to_string(), "broken model");
}

#[tokio::test(start_paused = true)]
async fn closing_the_source_ends_the_wait() {
    let (mic, detector) = (mic(), Arc::new(Scripted::default()));
    let wait = armed(&listener(&mic, &detector, 0)).await;
    mic.close();
    let error = wait.await.unwrap().unwrap_err();
    assert_eq!(error.to_string(), "the capture source was closed");
}
