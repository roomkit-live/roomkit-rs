//! A returning source ends; a failing one backs off and may restart.
use std::sync::{Arc, Weak};

use super::{Attachment, emit, lock, news::Notice};
use crate::ConversationStore;
use crate::kit::Inner;
use crate::model::ChannelId;
use crate::sources::{AttachSourceOptions, SourceStatus};

pub(super) fn start<S: ConversationStore>(
    kit: Weak<Inner<S>>,
    id: ChannelId,
    entry: &Arc<Attachment>,
    mut options: AttachSourceOptions<S>,
    requests: tokio::sync::mpsc::UnboundedReceiver<tokio::sync::oneshot::Sender<()>>,
    runs: &super::teardown::Runs,
) {
    let callback = emit::callback(Weak::clone(&kit), entry, &id, options.delivery.take());
    let running = Arc::clone(entry);
    let previous = runs.predecessors(entry);
    let listener = async move {
        for mut done in previous {
            let _ = done.changed().await;
        }
        let mut attempts = 0_u64;
        let mut delay = options.restart_delay;
        while running.active() && kit.upgrade().is_some_and(|k| k.open().is_ok()) {
            let (connections, reports) = {
                let s = lock(&running.state);
                (s.connections, s.reports)
            };
            let result =
                crate::unwind::unwinding(async { running.provider.start(callback.clone()).await })
                    .await
                    .unwrap_or_else(|panic| Err(crate::unwind::message(panic.as_ref())));
            if !running.active() || kit.upgrade().is_none_or(|k| k.open().is_err()) {
                break;
            }
            let Err(error) = result else {
                if let Some(kit) = kit.upgrade() {
                    kit.sources.finish(&id, &running);
                }
                break;
            };
            {
                let mut s = lock(&running.state);
                if s.connections != connections {
                    attempts = 0;
                    delay = options.restart_delay;
                }
                if !(s.reports != reports && matches!(&s.reported, Some((SourceStatus::Error, _))))
                    && (running.provider.tracks_status() || s.reported.is_some())
                {
                    s.reported = Some((SourceStatus::Error, Some(error.clone())));
                }
            }
            attempts = attempts.saturating_add(1);
            running.news.send(Notice::Disconnected);
            let _announced = running
                .news
                .receipt(Notice::Error {
                    attempt: attempts,
                    error: error.clone(),
                })
                .await;
            if !options.auto_restart || !running.active() {
                break;
            }
            if options
                .max_restart_attempts
                .is_some_and(|limit| attempts >= limit)
            {
                running.news.send(Notice::Exhausted { attempts, error });
                break;
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2).min(options.max_restart_delay);
        }
    };
    runs.spawn(entry, poll_listener(listener, requests));
}

/// The testing driver's barrier polls even a just-woken source once before
/// reporting it settled. A source waiting for external I/O stays pending.
async fn poll_listener(
    listener: impl Future<Output = ()>,
    mut requests: tokio::sync::mpsc::UnboundedReceiver<tokio::sync::oneshot::Sender<()>>,
) {
    let mut listener = std::pin::pin!(listener);
    loop {
        tokio::select! {
            ()=&mut listener => return,
            r=requests.recv() => {
                let Some(done)=r else {return};
                // Polled once, without the futures macros' feature, which a
                // host building roomkit outside this workspace may not enable.
                let ended=futures_util::FutureExt::now_or_never(listener.as_mut()).is_some();
                let _ = done.send(());
                if ended { return }
            }
        }
    }
}
