use super::*;
use crate::voice::{PhraseBackchannelDetector, PhraseBackchannelDetectorOptions};

#[tokio::test(start_paused = true)]
async fn late_local_words_keep_the_overlap_at_capture() {
    let detector = PhraseBackchannelDetector::new(PhraseBackchannelDetectorOptions {
        cut_without_words: false,
        ..Default::default()
    });
    let config = InterruptionConfig {
        strategy: InterruptionStrategy::Semantic,
        ..Default::default()
    };
    let mut gate =
        BackchannelGate::configured(&config, Some(Arc::new(detector)), "call".into()).unwrap();
    let window = SpeechWindow::new(Some(1));
    gate.begin_window(Arc::clone(&window), true);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(window.duration(), Duration::ZERO);
    window.finish();
    let mut report = None;
    let mut ack = TranscriptionResult::new("D’accord.");
    ack.is_speech_end = true;
    assert!(gate.hold(&ack, false, None, &mut Vec::new(), &mut report));
    assert_eq!(report.unwrap().0, "D’accord.");
    assert!(!gate.hold(&ack, false, None, &mut Vec::new(), &mut None));
}

#[tokio::test(start_paused = true)]
async fn batch_capture_can_interrupt_before_recognition_starts() {
    let mut gate =
        BackchannelGate::configured(&InterruptionConfig::default(), None, "call".into()).unwrap();
    let first = SpeechWindow::new(Some(1));
    first.finish();
    let next = SpeechWindow::new(Some(1));
    gate.begin_window(first, true);
    gate.received_words();
    let threshold = gate.local_wait(false);
    assert!(!next.advance(20_000, 1, threshold));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(next.duration(), Duration::from_millis(20));
    for _ in 1..14 {
        assert!(!next.advance(20_000, 1, threshold));
    }
    assert!(next.advance(20_000, 1, threshold));
    assert!(gate.duration_reached(&next, 1));
    gate.begin_window(Arc::clone(&next), true);
    let words = TranscriptionResult::new("hello");
    assert!(!gate.hold(&words, true, None, &mut Vec::new(), &mut None));
}

#[test]
fn only_audio_over_the_same_playback_confirms_an_interruption() {
    let gate =
        BackchannelGate::configured(&InterruptionConfig::default(), None, "call".into()).unwrap();
    let window = SpeechWindow::new(None);
    let wait = gate.local_wait(false);
    for id in [1, 1, 2, 2] {
        assert!(!window.advance(100_000, id, wait));
    }
    assert!(window.advance(100_000, 2, wait));
    assert!(!gate.duration_reached(&window, 1));
    assert!(gate.duration_reached(&window, 2));
}

#[tokio::test(start_paused = true)]
async fn only_the_semantic_strategy_uses_the_detector() {
    let detector = Arc::new(PhraseBackchannelDetector::default());
    let opts = InterruptionConfig {
        strategy: InterruptionStrategy::Immediate,
        ..Default::default()
    };
    assert!(
        BackchannelGate::configured(
            &opts,
            Some(Arc::<PhraseBackchannelDetector>::clone(&detector)),
            "call".into()
        )
        .is_none()
    );
    let opts = InterruptionConfig {
        strategy: InterruptionStrategy::Confirmed,
        ..opts
    };
    let mut gate = BackchannelGate::configured(&opts, Some(detector), "call".into()).unwrap();
    let window = SpeechWindow::new(Some(1));
    gate.begin_window(Arc::clone(&window), false);
    let stable = TranscriptionResult::new("oui");
    let mut admitted = Vec::new();
    let mut report = None;
    assert!(gate.hold(&stable, true, None, &mut admitted, &mut report));
    assert!(report.is_none());
    tokio::time::advance(Duration::from_millis(300)).await;
    assert_eq!(window.duration(), Duration::ZERO);
    assert!(window.advance(300_000, 1, gate.local_wait(true)));
    assert!(gate.duration_reached(&window, 1));
    let endpoint = TranscriptionResult {
        is_speech_end: true,
        ..TranscriptionResult::new("")
    };
    assert!(!gate.hold(&endpoint, true, None, &mut admitted, &mut report));
    assert_eq!(admitted[0].text, "oui");
}

#[test]
fn a_new_echo_supersedes_the_words_a_transport_report_would_recheck() {
    let config = InterruptionConfig {
        strategy: InterruptionStrategy::Semantic,
        backchannel_detector: Some(Arc::new(PhraseBackchannelDetector::new(
            PhraseBackchannelDetectorOptions::default(),
        ))),
        ..Default::default()
    };
    let mut gate = BackchannelGate::configured(&config, None, "call".into()).unwrap();
    gate.begin_window(SpeechWindow::new(Some(1)), false);
    let words = TranscriptionResult {
        is_final: false,
        ..TranscriptionResult::new("mm-hmm")
    };
    gate.hold(&words, true, None, &mut Vec::new(), &mut None);
    assert!(gate.classify_latest().is_some());
    gate.received_echo();
    assert!(gate.classify_latest().is_none());
}

#[test]
fn a_local_final_acknowledgement_belongs_to_the_playback_that_heard_it() {
    use crate::voice::BackchannelDecision;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Debug, Default)]
    struct AcknowledgeOnce(AtomicBool);
    impl BackchannelDetector for AcknowledgeOnce {
        fn name(&self) -> &'static str {
            "acknowledge-once"
        }
        fn classify(&self, _: &BackchannelContext) -> BackchannelDecision {
            BackchannelDecision::new(!self.0.swap(true, Ordering::Relaxed))
        }
    }

    let config = InterruptionConfig {
        strategy: InterruptionStrategy::Semantic,
        ..Default::default()
    };
    let mut gate = BackchannelGate::configured(
        &config,
        Some(Arc::new(AcknowledgeOnce::default())),
        "call".into(),
    )
    .unwrap();
    let window = SpeechWindow::new(Some(1));
    gate.begin_window(Arc::clone(&window), true);
    let mut words = TranscriptionResult::new("okay");
    assert!(gate.hold(&words, true, None, &mut Vec::new(), &mut None));
    window.advance(20_000, 2, gate.wait);
    words.is_speech_end = true;
    assert!(!gate.hold(&words, true, None, &mut Vec::new(), &mut None));
}
