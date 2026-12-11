//! Ownership of public source callbacks, retries and lifecycle notifications.
#![expect(clippy::unwrap_used, reason = "a failed assertion breaks the test")]
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use roomkit::model::{ChannelId, InboundMessage, TextContent};
use roomkit::sources::{
    AttachSourceOptions, EmitCallback, SourceFuture, SourceProvider, SourceStatus,
};
use roomkit::{RoomKit, RoomKitOptions};
use tokio::sync::{Notify, mpsc};

fn channel() -> ChannelId {
    ChannelId::new("files").unwrap()
}
fn message() -> InboundMessage {
    InboundMessage::new(channel(), "host", TextContent::new("changed"))
}

struct Listener {
    starts: mpsc::UnboundedSender<EmitCallback>,
    stopped: Notify,
    block_stop: bool,
    fail: bool,
}

impl SourceProvider for Listener {
    fn name(&self) -> &'static str {
        "files"
    }
    fn start(&self, emit: EmitCallback) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async move {
            emit.set_status(SourceStatus::Connected, None);
            self.starts.send(emit).unwrap();
            if self.fail {
                return Err("connection lost".into());
            }
            std::future::pending().await
        })
    }
    fn stop(&self) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async {
            self.stopped.notify_one();
            if self.block_stop {
                std::future::pending().await
            } else {
                Ok(())
            }
        })
    }
}

fn listener(
    fail: bool,
    block_stop: bool,
) -> (Arc<Listener>, mpsc::UnboundedReceiver<EmitCallback>) {
    let (starts, rx) = mpsc::unbounded_channel();
    (
        Arc::new(Listener {
            starts,
            stopped: Notify::new(),
            block_stop,
            fail,
        }),
        rx,
    )
}

#[tokio::test]
async fn a_detached_callback_cannot_deliver_into_a_replacement_attachment() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let (first, mut starts) = listener(false, false);
    kit.attach_source(channel(), first, AttachSourceOptions::default())
        .await
        .unwrap();
    let stale = starts.recv().await.unwrap();
    kit.detach_source(&channel()).await.unwrap();
    let (second, mut starts) = listener(false, false);
    kit.attach_source(channel(), second, AttachSourceOptions::default())
        .await
        .unwrap();
    let _current = starts.recv().await.unwrap();
    let outcome = stale.emit(message()).await.unwrap();
    assert!(outcome.blocked);
    assert_eq!(outcome.reason.as_deref(), Some("source_detached"));
    assert!(outcome.event.is_none());
    kit.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn detach_during_backoff_retires_the_listener_even_if_detach_is_cancelled() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let (source, mut starts) = listener(true, true);
    let (ended, mut ends) = mpsc::unbounded_channel();
    kit.on("source_detached", move |_| {
        let ended = ended.clone();
        async move {
            ended.send(()).unwrap();
        }
    })
    .unwrap();
    let provider = Arc::clone(&source);
    kit.attach_source(
        channel(),
        provider,
        AttachSourceOptions {
            restart_delay: Duration::from_secs(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    starts.recv().await.unwrap();
    let detaching = {
        let kit = kit.clone();
        tokio::spawn(async move { kit.detach_source(&channel()).await })
    };
    source.stopped.notified().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(starts.try_recv().is_err());
    detaching.abort();
    assert!(detaching.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), ends.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(kit.list_sources().is_empty());
    kit.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_close_in_an_attached_handler_announces_detached_before_returning() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let notices = Arc::new(Mutex::new(Vec::new()));
    let trace = Arc::clone(&notices);
    kit.on("source_detached", move |_| {
        let trace = Arc::clone(&trace);
        async move {
            trace.lock().unwrap().push("detached");
        }
    })
    .unwrap();
    let closing = kit.clone();
    let trace = Arc::clone(&notices);
    kit.on("source_attached", move |_| {
        let kit = closing.clone();
        let trace = Arc::clone(&trace);
        async move {
            trace.lock().unwrap().push("attached");
            kit.close().await.unwrap();
            trace.lock().unwrap().push("closed");
        }
    })
    .unwrap();
    let (provider, _starts) = listener(false, false);
    tokio::time::timeout(
        Duration::from_secs(1),
        kit.attach_source(channel(), provider, AttachSourceOptions::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        &*notices.lock().unwrap(),
        &["attached", "detached", "closed"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_connection_handler_can_replace_its_source_then_wait_for_the_replacement() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let first_connection = Arc::new(AtomicUsize::new(0));
    let (replaced, mut result) = mpsc::unbounded_channel();
    let replacement_connected = Arc::new(Notify::new());
    let (second, _second_starts) = listener(false, false);
    let attaching = kit.clone();
    kit.on("source_connected", move |_| {
        let kit = attaching.clone();
        let order = first_connection.fetch_add(1, Ordering::Relaxed);
        let connected = Arc::clone(&replacement_connected);
        let second = Arc::clone(&second);
        let replaced = replaced.clone();
        async move {
            if order == 0 {
                kit.detach_source(&channel()).await.unwrap();
                kit.attach_source(channel(), second, AttachSourceOptions::default())
                    .await
                    .unwrap();
                connected.notified().await;
                replaced.send(()).unwrap();
            } else {
                connected.notify_one();
            }
        }
    })
    .unwrap();
    let (first, _starts) = listener(false, false);
    kit.attach_source(channel(), first, AttachSourceOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), result.recv())
        .await
        .unwrap()
        .unwrap();
    kit.close().await.unwrap();
}

struct SelfDetaching {
    kit: RoomKit,
    runs: AtomicUsize,
    detached: Notify,
    release: Notify,
    next: Notify,
    ended: mpsc::UnboundedSender<()>,
}

struct EndRun<'a>(&'a mpsc::UnboundedSender<()>);
impl Drop for EndRun<'_> {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

impl SourceProvider for SelfDetaching {
    fn name(&self) -> &'static str {
        "self-detaching"
    }
    fn start(&self, _: EmitCallback) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async {
            let _end = EndRun(&self.ended);
            if self.runs.fetch_add(1, Ordering::Relaxed) == 0 {
                self.kit.detach_source(&channel()).await.unwrap();
                self.detached.notify_one();
                self.release.notified().await;
            } else {
                self.next.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }
    fn stop(&self) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(start_paused = true)]
async fn a_self_detached_run_finishes_before_reuse_and_is_owned_until_close() {
    let grace = Duration::from_millis(50);
    for release in [true, false] {
        let kit = RoomKit::new(RoomKitOptions {
            close_grace: grace,
            ..Default::default()
        });
        let (ended, mut ends) = mpsc::unbounded_channel();
        let source = Arc::new(SelfDetaching {
            kit: kit.clone(),
            runs: AtomicUsize::new(0),
            detached: Notify::new(),
            release: Notify::new(),
            next: Notify::new(),
            ended,
        });
        let first = Arc::clone(&source);
        kit.attach_source(channel(), first, AttachSourceOptions::default())
            .await
            .unwrap();
        source.detached.notified().await;
        let second = Arc::clone(&source);
        kit.attach_source(channel(), second, AttachSourceOptions::default())
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(source.runs.load(Ordering::Relaxed), 1);
        if release {
            source.release.notify_one();
            tokio::time::timeout(Duration::from_secs(1), source.next.notified())
                .await
                .unwrap();
            ends.recv().await.unwrap();
        }
        let closing = tokio::time::Instant::now();
        kit.close().await.unwrap();
        if !release {
            assert!(
                closing.elapsed() >= grace,
                "the retired run gets the shutdown grace"
            );
        }
        assert_eq!(ends.try_recv(), Ok(()));
    }
}

#[tokio::test(start_paused = true)]
async fn detaching_drops_an_unannounced_connection_while_the_attach_handler_waits() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let (notices, mut events) = mpsc::unbounded_channel();
    for kind in ["source_connected", "source_disconnected", "source_detached"] {
        let notices = notices.clone();
        kit.on(kind, move |event| {
            let notices = notices.clone();
            async move {
                notices.send(event.r#type).unwrap();
            }
        })
        .unwrap();
    }
    let release = Arc::new(Notify::new());
    let gate = Arc::clone(&release);
    kit.on("source_attached", move |_| {
        let gate = Arc::clone(&gate);
        async move {
            gate.notified().await;
        }
    })
    .unwrap();
    let attaching = kit.clone();
    let (provider, mut starts) = listener(false, false);
    let pending = tokio::spawn(async move {
        attaching
            .attach_source(channel(), provider, AttachSourceOptions::default())
            .await
    });
    starts.recv().await.unwrap();
    kit.detach_source(&channel()).await.unwrap();
    release.notify_one();
    pending.await.unwrap().unwrap();
    assert_eq!(events.recv().await.as_deref(), Some("source_detached"));
    kit.close().await.unwrap();
    assert!(events.try_recv().is_err());
}

struct ClosingSource(RoomKit, Notify);

impl SourceProvider for ClosingSource {
    fn name(&self) -> &'static str {
        "closer"
    }
    fn start(&self, _: EmitCallback) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async {
            self.0.close().await.unwrap();
            self.1.notify_one();
            Ok(())
        })
    }
    fn stop(&self) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(start_paused = true)]
async fn a_source_can_close_the_kit_and_return_from_close() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let source = Arc::new(ClosingSource(kit.clone(), Notify::new()));
    let provider = Arc::clone(&source);
    kit.attach_source(channel(), provider, AttachSourceOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), source.1.notified())
        .await
        .unwrap();
}
