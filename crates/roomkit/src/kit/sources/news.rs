//! An attachment's ordered notifications, including its end after a detach.
use super::lock;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, oneshot, watch};

use crate::events::{FrameworkEvent, Handled};
use crate::kit::Inner;
use crate::model::{ChannelId, Metadata};
use crate::sources::SourceStatus;
use crate::tasks::{Marks, Unit};
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) enum Notice {
    Attached,
    Barrier,
    Status(SourceStatus),
    Disconnected,
    Error { attempt: u64, error: String },
    Exhausted { attempts: u64, error: String },
    Detached,
}

type Item = (Notice, Option<oneshot::Sender<()>>);
#[derive(Clone)]
pub(super) struct End {
    pub(super) signal: watch::Receiver<bool>,
    current: Arc<Mutex<Option<Unit>>>,
}

impl End {
    pub(super) fn in_handler(&self) -> bool {
        lock(&self.current).is_some_and(|unit| Marks::current().contains(unit))
    }

    async fn before_successor<S>(&mut self, kit: &Weak<Inner<S>>) {
        let Some(kit) = kit.upgrade() else { return };
        loop {
            let mut change = std::pin::pin!(kit.tasks.changes());
            change.as_mut().enable();
            if *self.signal.borrow()
                || lock(&self.current)
                    .is_some_and(|unit| kit.tasks.spares(&Marks::default().with(unit)))
            {
                return;
            }
            tokio::select! { result = self.signal.changed() => if result.is_err() { return }, () = change => {} }
        }
    }
}

pub(super) struct News {
    tx: mpsc::UnboundedSender<Item>,
    discard_status: Arc<AtomicBool>,
}

impl News {
    pub(super) fn new<S: Send + Sync + 'static>(
        kit: Weak<Inner<S>>,
        id: ChannelId,
        name: String,
        previous: Option<End>,
    ) -> (Self, End) {
        let (tx, rx) = mpsc::unbounded_channel();
        let (ended, end) = watch::channel(false);
        let current = Arc::new(Mutex::new(None));
        let handler = Arc::clone(&current);
        let discard_status = Arc::<AtomicBool>::default();
        let discard = Arc::clone(&discard_status);
        tokio::spawn(async move {
            if let Some(mut prev) = previous {
                prev.before_successor(&kit).await;
            }
            tell(kit, id, &name, rx, &handler, &discard).await;
            ended.send_replace(true);
        });
        (
            Self { tx, discard_status },
            End {
                signal: end,
                current,
            },
        )
    }

    pub(super) fn cancel_pending_status(&self) {
        self.discard_status.store(true, Ordering::Release);
    }

    pub(super) fn send(&self, notice: Notice) {
        drop(self.tx.send((notice, None)));
    }

    pub(super) fn receipt(&self, notice: Notice) -> oneshot::Receiver<()> {
        let (done, wait) = oneshot::channel();
        drop(self.tx.send((notice, Some(done))));
        wait
    }
}

async fn tell<S>(
    kit: Weak<Inner<S>>,
    id: ChannelId,
    name: &str,
    mut rx: mpsc::UnboundedReceiver<Item>,
    handler: &Mutex<Option<Unit>>,
    discard: &AtomicBool,
) {
    let mut connected = false;
    while let Some((notice, mut done)) = rx.recv().await {
        let Some(kit) = kit.upgrade() else { break };
        let mut data = Metadata::new();
        data.insert("source_name".into(), json!(name));
        let event = match notice {
            Notice::Status(_) if discard.load(Ordering::Acquire) => None,
            Notice::Attached => Some("source_attached"),
            Notice::Status(SourceStatus::Connected) => {
                (!std::mem::replace(&mut connected, true)).then_some("source_connected")
            }
            Notice::Disconnected | Notice::Status(_) if connected => {
                connected = false;
                Some("source_disconnected")
            }
            Notice::Barrier | Notice::Disconnected | Notice::Status(_) => None,
            Notice::Error { attempt, error } => {
                data.insert("attempt".into(), json!(attempt));
                data.insert("error".into(), json!(error));
                Some("source_error")
            }
            Notice::Exhausted { attempts, error } => {
                data.insert("attempts".into(), json!(attempts));
                data.insert("last_error".into(), json!(error));
                Some("source_exhausted")
            }
            Notice::Detached => Some("source_detached"),
        };
        let unit = Unit::new();
        *lock(handler) = Some(unit);
        if let Some(event) = event
            && let Some(handled) = emit(&kit, &id, event, data, unit)
        {
            wait_handler(&kit.tasks, unit, handled, &mut done).await;
        }
        *lock(handler) = None;
        if let Some(done) = done {
            let _ = done.send(());
        }
        if event == Some("source_detached") {
            break;
        }
    }
}

/// A handler awaiting the kit's close must let the source announce its end.
async fn wait_handler(
    tasks: &crate::tasks::Tasks,
    unit: Unit,
    handled: Handled,
    done: &mut Option<oneshot::Sender<()>>,
) {
    let mut waited = Box::pin(handled.wait());
    let marks = Marks::default().with(unit);
    loop {
        let mut change = std::pin::pin!(tasks.changes());
        change.as_mut().enable();
        if tasks.spares(&marks) {
            if let Some(reply) = done.take() {
                tokio::spawn(async move {
                    waited.await;
                    let _ = reply.send(());
                });
            }
            return;
        }
        tokio::select! { () = &mut waited => return, () = change => {} }
    }
}

pub(super) async fn announce<S>(
    kit: &Arc<Inner<S>>,
    channel: &ChannelId,
    kind: &str,
    data: Metadata,
) {
    if let Some(handled) = emit(kit, channel, kind, data, Unit::new()) {
        handled.wait().await;
    }
}

fn emit<S>(
    kit: &Inner<S>,
    channel: &ChannelId,
    kind: &str,
    data: Metadata,
    unit: Unit,
) -> Option<Handled> {
    let event = FrameworkEvent {
        r#type: kind.into(),
        channel_id: Some(channel.clone()),
        data,
        room_id: None,
        event_id: None,
        timestamp: kit.environment().now(),
    };
    kit.events.emit_in_unit(&kit.tasks, event, None, unit)
}
