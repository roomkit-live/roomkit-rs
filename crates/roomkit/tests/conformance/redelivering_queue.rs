//! An at-least-once queue can redeliver the same item after a successful acknowledgement.
use crate::run::lock;
use roomkit::delivery::{RunWorkerLoopOptions, run_worker_loop};
use roomkit::{
    DeliveryBackend, DeliveryBackendError, DeliveryItem, DequeueOptions, GetDeadLetterItemsOptions,
    InMemoryDeliveryBackend, NackOptions,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::task::{JoinHandle, JoinSet};

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T, DeliveryBackendError>> + Send + 'a>>;

#[derive(Default)]
struct Claims {
    taken: HashMap<String, DeliveryItem>,
    replayed: HashSet<String>,
}

pub(crate) struct RedeliveringQueue {
    inner: Arc<dyn DeliveryBackend<crate::Store>>,
    claims: Mutex<Claims>,
    waiting: Mutex<JoinSet<Result<(), DeliveryBackendError>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl RedeliveringQueue {
    pub(crate) fn new(inner: InMemoryDeliveryBackend) -> Self {
        Self {
            inner: Arc::new(inner),
            claims: Mutex::default(),
            waiting: Mutex::default(),
            worker: Mutex::default(),
        }
    }
    // Enqueue immediately when there is room. A full queue must leave its worker
    // free to claim the next item and make room for this replay.
    async fn requeue(&self, item: DeliveryItem) -> Result<(), DeliveryBackendError> {
        let inner = Arc::clone(&self.inner);
        let mut enqueue = Box::pin(async move { inner.enqueue(item).await });
        tokio::select! {
            biased;
            result = &mut enqueue => result,
            () = std::future::ready(()) => {
                lock(&self.waiting).spawn(enqueue);
                Ok(())
            }
        }
    }

    fn pending_replays(&self) -> Result<usize, DeliveryBackendError> {
        let mut waiting = lock(&self.waiting);
        while let Some(result) = waiting.try_join_next() {
            result??;
        }
        Ok(waiting.len())
    }
}

impl DeliveryBackend<crate::Store> for RedeliveringQueue {
    fn enqueue(&self, item: DeliveryItem) -> Answer<'_, ()> {
        self.inner.enqueue(item)
    }

    fn dequeue<'a>(
        &'a self,
        worker: &'a str,
        options: DequeueOptions,
    ) -> Answer<'a, Vec<DeliveryItem>> {
        Box::pin(async move {
            let items = self.inner.dequeue(worker, options).await?;
            let mut claims = lock(&self.claims);
            for item in &items {
                claims.taken.insert(item.id.clone(), item.clone());
            }
            Ok(items)
        })
    }

    fn ack<'a>(&'a self, id: &'a str) -> Answer<'a, ()> {
        Box::pin(async move {
            self.inner.ack(id).await?;
            let claimed = {
                let mut claims = lock(&self.claims);
                claims
                    .taken
                    .remove(id)
                    .filter(|_| claims.replayed.insert(id.to_owned()))
            };
            if let Some(mut item) = claimed {
                item.outcome = None;
                item.worker_id = None;
                item.error = None;
                self.requeue(item).await?;
            }
            Ok(())
        })
    }

    fn nack<'a>(&'a self, id: &'a str, options: NackOptions) -> Answer<'a, ()> {
        self.inner.nack(id, options)
    }

    fn dead_letter<'a>(&'a self, id: &'a str, error: &'a str) -> Answer<'a, ()> {
        self.inner.dead_letter(id, error)
    }

    fn executed<'a>(&'a self, item: &'a DeliveryItem) -> Answer<'a, ()> {
        self.inner.executed(item)
    }

    fn get_queue_depth(&self) -> Answer<'_, usize> {
        Box::pin(async { Ok(self.pending_replays()? + self.inner.get_queue_depth().await?) })
    }

    fn get_dead_letter_items(
        &self,
        options: GetDeadLetterItemsOptions,
    ) -> Answer<'_, Vec<DeliveryItem>> {
        self.inner.get_dead_letter_items(options)
    }

    fn start(&self, kit: crate::Kit) -> Answer<'_, ()> {
        Box::pin(async move {
            let mut worker = lock(&self.worker);
            if worker.is_none() {
                let backend = kit.delivery_backend().ok_or("missing delivery backend")?;
                *worker = Some(tokio::spawn(run_worker_loop(
                    backend,
                    kit,
                    "redelivery",
                    RunWorkerLoopOptions::default(),
                )));
            }
            Ok(())
        })
    }

    fn close(&self) -> Answer<'_, ()> {
        Box::pin(async move {
            let worker = lock(&self.worker).take();
            if let Some(worker) = worker {
                worker.abort();
                drop(worker.await);
            }
            let mut waiting = std::mem::take(&mut *lock(&self.waiting));
            waiting.shutdown().await;
            self.inner.close().await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roomkit::{InMemoryDeliveryBackendOptions, model::RoomId};
    use std::time::Duration;

    #[tokio::test]
    async fn acknowledging_to_a_full_queue_leaves_the_worker_free_to_drain_it() {
        let queue = RedeliveringQueue::new(
            InMemoryDeliveryBackend::new(InMemoryDeliveryBackendOptions {
                max_queue_size: 1,
                ..Default::default()
            })
            .unwrap(),
        );
        let room = RoomId::new("room").unwrap();
        let first = DeliveryItem::new(room.clone(), "first");
        let second = DeliveryItem::new(room, "second");
        queue.enqueue(first.clone()).await.unwrap();
        queue
            .dequeue("worker", DequeueOptions::default())
            .await
            .unwrap();
        queue.enqueue(second.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue.ack(&first.id))
            .await
            .unwrap()
            .unwrap();
        let next = queue
            .dequeue("worker", DequeueOptions::default())
            .await
            .unwrap();
        assert_eq!(next[0].id, second.id);
        let replay = queue
            .dequeue("worker", DequeueOptions::default())
            .await
            .unwrap();
        assert_eq!(replay[0].id, first.id);
        queue.ack(&first.id).await.unwrap();
        assert_eq!(queue.get_queue_depth().await.unwrap(), 0);
    }
}
