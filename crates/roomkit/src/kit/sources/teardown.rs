//! A detached provider may still be unwinding its own start call.
use super::{Attachment, lock};
use crate::RoomKitError;
use crate::tasks::Tasks;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Runs(Mutex<Vec<Run>>);

struct Run {
    entry: Weak<Attachment>,
    task: AbortHandle,
    /// The sender lives in the listener future, including before its first poll.
    end: watch::Receiver<()>,
}

impl Runs {
    pub(super) fn predecessors(&self, entry: &Attachment) -> Vec<watch::Receiver<()>> {
        let mut runs = lock(&self.0);
        runs.retain(|r| !r.task.is_finished());
        runs.iter()
            .filter(|r| {
                r.entry
                    .upgrade()
                    .is_some_and(|old| !old.active() && Arc::ptr_eq(&old.provider, &entry.provider))
            })
            .map(|r| r.end.clone())
            .collect()
    }

    pub(super) fn spawn(
        &self,
        entry: &Arc<Attachment>,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        let (ended, end) = watch::channel(());
        let task = tokio::spawn(async move {
            let _guard = ended;
            future.await;
        });
        lock(&self.0).push(Run {
            entry: Arc::downgrade(entry),
            task: task.abort_handle(),
            end,
        });
        *lock(&entry.task) = Some(task);
    }

    pub(super) async fn cut_retired(&self, tasks: &Tasks, grace: Instant) {
        let retired = std::mem::take(&mut *lock(&self.0));
        futures_util::future::join_all(retired.into_iter().map(|mut run| async move {
            if tasks.is_close_caller(run.task.id()) {
                return;
            }
            if tokio::time::timeout_at(grace, run.end.changed())
                .await
                .is_err()
                && !tasks.is_close_caller(run.task.id())
            {
                run.task.abort();
                drop(tokio::time::timeout(crate::tasks::CUT_UNWIND, run.end.changed()).await);
            }
        }))
        .await;
    }
}

impl Drop for Runs {
    fn drop(&mut self) {
        for run in lock(&self.0).drain(..) {
            run.task.abort();
        }
    }
}

pub(super) async fn stop(
    entry: Arc<Attachment>,
    mut deadline: watch::Receiver<Option<Instant>>,
    tasks: Arc<Tasks>,
) -> Result<(), RoomKitError> {
    let caller = tokio::task::try_id();
    let (waiting, cancelled) = oneshot::channel::<()>();
    let stopping = tokio::spawn(crate::tasks::Marks::current().scoped(async move {
        let cutoff = async {
            let end = deadline.wait_for(Option::is_some).await.ok().and_then(|d| *d);
            if let Some(end) = end { tokio::time::sleep_until(end).await; }
        };
        let stopped = crate::unwind::unwinding(async { entry.provider.stop().await });
        let result = tokio::select! {
            biased;
            result=stopped=>result.unwrap_or_else(|panic| Err(crate::unwind::message(panic.as_ref()))),
            _=cancelled=>Ok(()),
            ()=cutoff=>Ok(()),
        };
        let task = lock(&entry.task).take();
        if let Some(task) = task && Some(task.id()) != caller && !tasks.is_close_caller(task.id()) {
            task.abort();
            drop(task.await);
        }
        entry.tell_end();
        result
    }));
    let result = stopping.await;
    drop(waiting);
    result
        .map_err(|e| RoomKitError::Runtime(e.to_string()))?
        .map_err(RoomKitError::Runtime)
}
