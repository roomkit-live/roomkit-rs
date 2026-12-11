//! Attachment ownership, source health, and teardown (RFC §6.5).
mod emit;
mod news;
mod run;
mod teardown;

use futures_util::future::join_all;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{Inner, RoomKit};
use crate::model::ChannelId;
use crate::sources::{AttachSourceOptions, SourceHealth, SourceProvider, SourceStatus};
use crate::{ConversationStore, RoomKitError};
use news::{End, News, Notice};

#[derive(Default)]
pub(crate) struct Registry {
    slots: Mutex<BTreeMap<ChannelId, Slot>>,
    deadline: tokio::sync::watch::Sender<Option<Instant>>,
    runs: teardown::Runs,
}

struct Slot {
    current: Option<Arc<Attachment>>,
    end: End,
}

struct Attachment {
    permits: Option<Arc<tokio::sync::Semaphore>>,
    provider: Arc<dyn SourceProvider>,
    state: Mutex<State>,
    news: News,
    task: Mutex<Option<JoinHandle<()>>>,
    poll: tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<()>>,
}

#[derive(Default)]
struct State {
    removed: bool,
    reported: Option<(SourceStatus, Option<String>)>,
    connections: u64,
    reports: u64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Attachment {
    fn active(&self) -> bool {
        !lock(&self.state).removed
    }

    fn set_status(&self, status: SourceStatus, error: Option<String>) {
        let mut state = lock(&self.state);
        if state.removed {
            return;
        }
        state.reports += 1;
        if status == SourceStatus::Connected {
            state.connections += 1;
        }
        state.reported = Some((status, error));
        self.news.send(Notice::Status(status));
    }

    fn status(&self) -> SourceStatus {
        let reported = lock(&self.state).reported.as_ref().map(|(s, _)| *s);
        reported.unwrap_or_else(|| self.provider.status())
    }

    fn removed(&self) {
        lock(&self.state).removed = true;
        if let Some(permits) = &self.permits {
            permits.close();
        }
    }

    fn tell_end(&self) {
        self.news.send(Notice::Disconnected);
        self.news.send(Notice::Detached);
    }
}

impl Registry {
    /// Poll listening sources through their next wait, then flush the notices
    /// they produced. Their open connections are intentionally not awaited.
    pub(crate) async fn settle(&self) {
        let slots: Vec<_> = lock(&self.slots)
            .values()
            .map(|s| (s.current.clone(), s.end.clone()))
            .collect();
        for (entry, mut end) in slots {
            if let Some(entry) = entry {
                let (tx, rx) = tokio::sync::oneshot::channel();
                if entry.poll.send(tx).is_ok() {
                    drop(rx.await);
                }
                drop(entry.news.receipt(Notice::Barrier).await);
            } else {
                drop(end.signal.wait_for(|done| *done).await);
            }
        }
    }

    fn current(&self, id: &ChannelId) -> Option<Arc<Attachment>> {
        lock(&self.slots).get(id)?.current.clone()
    }

    fn take(&self, id: &ChannelId) -> Option<Arc<Attachment>> {
        let mut slots = lock(&self.slots);
        let entry = slots.get_mut(id)?.current.take()?;
        entry.news.cancel_pending_status();
        entry.removed();
        Some(entry)
    }

    fn finish(&self, id: &ChannelId, entry: &Arc<Attachment>) {
        let mut entries = lock(&self.slots);
        if let Some(slot) = entries.get_mut(id)
            && slot.current.as_ref().is_some_and(|e| Arc::ptr_eq(e, entry))
        {
            slot.current = None;
            entry.removed();
            entry.tell_end();
        }
    }
}

impl<S: ConversationStore> RoomKit<S> {
    /// Attaches an asynchronous input to the kit (RFC §6.5).
    ///
    /// # Errors
    /// Fails if the kit is closing or this source id is already attached.
    pub async fn attach_source(
        &self,
        channel_id: ChannelId,
        source: Arc<dyn SourceProvider>,
        options: AttachSourceOptions<S>,
    ) -> Result<(), RoomKitError> {
        if options
            .max_concurrent_emits
            .is_some_and(|n| n > tokio::sync::Semaphore::MAX_PERMITS)
        {
            return Err(RoomKitError::Value(
                "max_concurrent_emits exceeds the runtime limit".into(),
            ));
        }
        let (attached, queued) = {
            let mut slots = lock(&self.inner.sources.slots);
            self.inner.open()?;
            if slots.get(&channel_id).is_some_and(|s| s.current.is_some()) {
                return Err(RoomKitError::SourceAlreadyAttached(channel_id));
            }
            let previous = slots
                .get(&channel_id)
                .map(|s| s.end.clone())
                .filter(|r| !*r.signal.borrow() && !r.in_handler());
            let queued = previous.is_some();
            let weak = Arc::downgrade(&self.inner);
            let (news, end) = News::new(
                Weak::clone(&weak),
                channel_id.clone(),
                source.name().into(),
                previous,
            );
            let attached = news.receipt(Notice::Attached);
            let (poll, requests) = tokio::sync::mpsc::unbounded_channel();
            let entry = Arc::new(Attachment {
                poll,
                provider: source,
                permits: options
                    .max_concurrent_emits
                    .map(|n| Arc::new(tokio::sync::Semaphore::new(n))),
                state: Mutex::default(),
                news,
                task: Mutex::default(),
            });
            slots.insert(
                channel_id.clone(),
                Slot {
                    current: Some(Arc::clone(&entry)),
                    end: end.clone(),
                },
            );
            forget_ended(Weak::clone(&weak), channel_id.clone(), end);
            run::start(
                weak,
                channel_id,
                &entry,
                options,
                requests,
                &self.inner.sources.runs,
            );
            (attached, queued)
        };
        if !queued {
            let _attached = attached.await;
        }
        Ok(())
    }

    /// Stops and detaches a source. Its end is announced after earlier notices.
    ///
    /// # Errors
    /// Fails for an unknown id, a closing kit or a provider that fails to stop.
    pub async fn detach_source(&self, channel_id: &ChannelId) -> Result<(), RoomKitError> {
        self.inner.open()?;
        let entry = self
            .inner
            .sources
            .take(channel_id)
            .ok_or_else(|| RoomKitError::SourceNotFound(channel_id.clone()))?;
        teardown::stop(
            entry,
            self.inner.sources.deadline.subscribe(),
            Arc::clone(&self.inner.tasks),
        )
        .await
    }

    /// Lists attached sources with their connection status.
    #[must_use]
    pub fn list_sources(&self) -> BTreeMap<ChannelId, SourceStatus> {
        let entries: Vec<_> = lock(&self.inner.sources.slots)
            .iter()
            .filter_map(|(id, s)| Some((id.clone(), s.current.clone()?)))
            .collect();
        entries
            .into_iter()
            .map(|(id, e)| (id, e.status()))
            .collect()
    }

    /// Reads the source's diagnostics, or None for an unattached id.
    ///
    /// # Errors
    /// Returns the provider's diagnostic error.
    pub async fn source_health(
        &self,
        channel_id: &ChannelId,
    ) -> Result<Option<SourceHealth>, RoomKitError> {
        let Some(entry) = self.inner.sources.current(channel_id) else {
            return Ok(None);
        };
        let mut health = entry
            .provider
            .healthcheck()
            .await
            .map_err(RoomKitError::Runtime)?;
        if let Some((status, error)) = &lock(&entry.state).reported {
            health.status = *status;
            health.error.clone_from(error);
        }
        Ok(Some(health))
    }

    pub(super) async fn close_sources(&self, grace: Instant) {
        self.inner.sources.deadline.send_replace(Some(grace));
        let entries: Vec<_> = {
            let mut slots = lock(&self.inner.sources.slots);
            slots
                .values_mut()
                .filter_map(|s| {
                    let entry = s.current.take()?;
                    entry.news.cancel_pending_status();
                    entry.removed();
                    Some(entry)
                })
                .collect()
        };
        let stops = entries.into_iter().map(|e| {
            teardown::stop(
                e,
                self.inner.sources.deadline.subscribe(),
                Arc::clone(&self.inner.tasks),
            )
        });
        for failure in join_all(stops).await.into_iter().filter_map(Result::err) {
            tracing::warn!(%failure,"source failed to stop");
        }
        self.inner
            .sources
            .runs
            .cut_retired(&self.inner.tasks, grace)
            .await;
        let ends: Vec<_> = lock(&self.inner.sources.slots)
            .values()
            .map(|s| s.end.clone())
            .collect();
        let ended = join_all(ends.into_iter().map(|mut end| async move {
            drop(end.signal.wait_for(|v| *v).await);
        }));
        drop(
            tokio::time::timeout_at(grace.max(Instant::now() + crate::tasks::CUT_UNWIND), ended)
                .await,
        );
    }
}

fn forget_ended<S: ConversationStore>(kit: Weak<Inner<S>>, id: ChannelId, mut end: End) {
    tokio::spawn(async move {
        drop(end.signal.wait_for(|v| *v).await);
        if let Some(kit) = kit.upgrade() {
            let mut slots = lock(&kit.sources.slots);
            if slots
                .get(&id)
                .is_some_and(|s| s.current.is_none() && s.end.signal.same_channel(&end.signal))
            {
                slots.remove(&id);
            }
        }
    });
}
