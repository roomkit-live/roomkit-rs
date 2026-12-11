use super::*;
use tokio::sync::Notify;

fn lower(level_db: f64, fade_ms: u32) -> DuckingCall {
    DuckingCall::Lower { level_db, fade_ms }
}

fn focus_on(provider: &Arc<MockDuckingProvider>) -> AudioFocus {
    AudioFocus::new(
        Arc::<MockDuckingProvider>::clone(provider),
        AudioFocusOptions::default(),
    )
}

/// Each lowering waits until the test lets it return.
#[derive(Default)]
struct Held {
    calls: Mutex<Vec<&'static str>>,
    entered: Notify,
    release: Notify,
}

impl DuckingProvider for Held {
    fn lower(&self, _level_db: f64, _fade_ms: u32) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.calls.lock().unwrap().push("lower");
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        })
    }
    fn restore(&self, _fade_ms: u32) -> VoiceFuture<'_> {
        self.calls.lock().unwrap().push("restore");
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn a_config_out_of_its_bounds_is_refused() {
    assert_eq!(AudioFocusConfig::default().level_db(), -15.0);
    assert_eq!(AudioFocusConfig::default().fade_ms(), 300);
    for (level, fade) in [(1.0, 300), (-61.0, 300), (f64::NAN, 300), (-15.0, 5001)] {
        assert!(matches!(
            AudioFocusConfig::new(level, fade),
            Err(RoomKitError::Value(_))
        ));
    }
    for (level, fade) in [(-60.0, 0), (0.0, 5000), (-20.5, 1)] {
        assert!(AudioFocusConfig::new(level, fade).is_ok());
    }
}

#[tokio::test]
async fn the_first_request_lowers_and_the_last_abandon_restores() {
    let provider = Arc::new(MockDuckingProvider::default());
    let focus = AudioFocus::new(
        Arc::<MockDuckingProvider>::clone(&provider),
        AudioFocusOptions {
            config: AudioFocusConfig::new(-20.0, 150).unwrap(),
        },
    );
    assert!(focus.request("wake-word").await);
    assert!(focus.request("session").await);
    assert!(focus.request("session").await);
    focus.abandon("wake-word").await;
    assert_eq!(focus.holders(), ["session"]);
    assert_eq!(provider.calls(), [lower(-20.0, 150)]);

    focus.abandon("nobody").await;
    focus.abandon("session").await;
    assert!(!focus.lowered());
    assert_eq!(
        provider.calls(),
        [lower(-20.0, 150), DuckingCall::Restore { fade_ms: 150 }]
    );
}

#[tokio::test]
async fn a_failed_lowering_is_tried_again_only_once_released() {
    let provider = Arc::new(MockDuckingProvider::default());
    provider.set_fail_lower(true);
    let focus = focus_on(&provider);
    assert!(!focus.request("session").await);
    assert!(!focus.request("wake-word").await);
    assert_eq!(focus.error().as_deref(), Some("mock lowering refused"));
    focus.abandon("session").await;
    focus.abandon("wake-word").await;
    assert_eq!(provider.calls(), [lower(-15.0, 300)]);

    provider.set_fail_lower(false);
    assert!(focus.request("session").await);
    assert_eq!(focus.error(), None);
}

#[tokio::test]
async fn a_failed_restoring_fails_no_abandon() {
    let provider = Arc::new(MockDuckingProvider::default());
    provider.set_fail_restore(true);
    let focus = focus_on(&provider);
    focus.request("session").await;
    focus.abandon("session").await;
    assert!(!focus.lowered());
    assert_eq!(focus.error().as_deref(), Some("mock restoring refused"));
    assert!(focus.request("session").await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandon_during_the_lowering_restores_once_it_returned() {
    let provider = Arc::new(Held::default());
    let focus = AudioFocus::new(Arc::<Held>::clone(&provider), AudioFocusOptions::default());
    let entered = provider.entered.notified();
    let request = tokio::spawn({
        let focus = focus.clone();
        async move { focus.request("session").await }
    });
    entered.await;
    let abandon = tokio::spawn({
        let focus = focus.clone();
        async move { focus.abandon("session").await }
    });
    while !focus.holders().is_empty() {
        tokio::task::yield_now().await;
    }
    provider.release.notify_one();
    abandon.await.unwrap();
    assert!(!request.await.unwrap());
    assert_eq!(*provider.calls.lock().unwrap(), ["lower", "restore"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_request_leaves_no_hold() {
    let provider = Arc::new(Held::default());
    let focus = AudioFocus::new(Arc::<Held>::clone(&provider), AudioFocusOptions::default());
    let entered = provider.entered.notified();
    let request = tokio::spawn({
        let focus = focus.clone();
        async move { focus.request("session").await }
    });
    entered.await;
    request.abort();
    drop(request.await);
    assert_eq!(focus.holders(), Vec::<String>::new());

    provider.release.notify_one();
    focus.close().await;
    assert_eq!(*provider.calls.lock().unwrap(), ["lower", "restore"]);
}

#[tokio::test]
async fn close_restores_then_closes_and_holds_nothing_after() {
    let provider = Arc::new(MockDuckingProvider::default());
    let focus = focus_on(&provider);
    focus.request("a").await;
    focus.request("b").await;
    focus.close().await;
    assert!(!focus.request("c").await);
    focus.close().await;
    assert_eq!(focus.holders(), Vec::<String>::new());
    assert_eq!(
        provider.calls(),
        [
            lower(-15.0, 300),
            DuckingCall::Restore { fade_ms: 300 },
            DuckingCall::Close
        ]
    );
}
