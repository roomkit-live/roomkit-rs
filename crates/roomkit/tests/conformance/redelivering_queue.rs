//! An at-least-once queue can redeliver the same item after a successful acknowledgement.
use crate::run::lock;
use roomkit::delivery::{RunWorkerLoopOptions, run_worker_loop};
use roomkit::{
    DeliveryBackend, DeliveryBackendError, DeliveryItem, DequeueOptions, GetDeadLetterItemsOptions,
    InMemoryDeliveryBackend, NackOptions,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tokio::task::JoinHandle;

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T, DeliveryBackendError>> + Send + 'a>>;

/// The backend inspected by the runner is the same queue that serves the worker.
#[derive(Clone)]
pub(crate) enum Queue {
    Memory(InMemoryDeliveryBackend),
    Redelivering(Arc<RedeliveringQueue>),
}

impl Queue {
    pub(crate) fn new(memory: InMemoryDeliveryBackend, redeliver: bool) -> Self {
        if redeliver {
            Self::Redelivering(Arc::new(RedeliveringQueue::new(memory)))
        } else {
            Self::Memory(memory)
        }
    }

    pub(crate) fn configured(&self) -> Arc<dyn DeliveryBackend<crate::Store>> {
        match self {
            Self::Memory(queue) => Arc::new(queue.clone()),
            Self::Redelivering(queue) => Arc::<RedeliveringQueue>::clone(queue),
        }
    }

    pub(crate) async fn busy(&self) -> Result<bool, DeliveryBackendError> {
        match self {
            Self::Memory(queue) => Ok(DeliveryBackend::<crate::Store>::get_queue_depth(queue)
                .await?
                > 0
                || queue.in_flight() > 0),
            Self::Redelivering(queue) => queue.busy().await,
        }
    }
}

#[derive(Default)]
struct Claims {
    taken: HashMap<String, DeliveryItem>,
    replayed: HashSet<String>,
    waiting: VecDeque<DeliveryItem>,
}

pub(crate) struct RedeliveringQueue {
    memory: InMemoryDeliveryBackend,
    claims: tokio::sync::Mutex<Claims>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl RedeliveringQueue {
    fn new(memory: InMemoryDeliveryBackend) -> Self {
        Self {
            memory,
            claims: tokio::sync::Mutex::default(),
            worker: Mutex::default(),
        }
    }

    fn inner(&self) -> &dyn DeliveryBackend<crate::Store> {
        &self.memory
    }

    /// Only commit a replay to the bounded memory queue if it has room now.
    /// The next dequeue makes space and tries again. A close preserves both queues.
    fn refill(&self, claims: &mut Claims) -> Result<(), DeliveryBackendError> {
        while let Some(item) = claims.waiting.front() {
            let mut enqueue = self.inner().enqueue(item.clone());
            match enqueue
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Pending => break,
                Poll::Ready(result) => result?,
            }
            claims.waiting.pop_front();
        }
        Ok(())
    }

    async fn busy(&self) -> Result<bool, DeliveryBackendError> {
        let claims = self.claims.lock().await;
        Ok(!claims.waiting.is_empty()
            || self.inner().get_queue_depth().await? > 0
            || self.memory.in_flight() > 0)
    }
}

impl DeliveryBackend<crate::Store> for RedeliveringQueue {
    fn enqueue(&self, item: DeliveryItem) -> Answer<'_, ()> {
        self.inner().enqueue(item)
    }

    fn dequeue<'a>(
        &'a self,
        worker: &'a str,
        options: DequeueOptions,
    ) -> Answer<'a, Vec<DeliveryItem>> {
        Box::pin(async move {
            self.refill(&mut *self.claims.lock().await)?;
            let items = self.inner().dequeue(worker, options).await?;
            let mut claims = self.claims.lock().await;
            for item in &items {
                claims.taken.insert(item.id.clone(), item.clone());
            }
            self.refill(&mut claims)?;
            Ok(items)
        })
    }

    fn ack<'a>(&'a self, id: &'a str) -> Answer<'a, ()> {
        Box::pin(async move {
            let mut claims = self.claims.lock().await;
            self.inner().ack(id).await?;
            if let Some(mut item) = claims.taken.remove(id)
                && claims.replayed.insert(id.to_owned())
            {
                item.outcome = None;
                item.worker_id = None;
                item.error = None;
                claims.waiting.push_back(item);
            }
            self.refill(&mut claims)?;
            Ok(())
        })
    }

    fn nack<'a>(&'a self, id: &'a str, options: NackOptions) -> Answer<'a, ()> {
        Box::pin(async move {
            let mut claims = self.claims.lock().await;
            self.inner().nack(id, options).await?;
            claims.taken.remove(id);
            Ok(())
        })
    }

    fn dead_letter<'a>(&'a self, id: &'a str, error: &'a str) -> Answer<'a, ()> {
        Box::pin(async move {
            let mut claims = self.claims.lock().await;
            self.inner().dead_letter(id, error).await?;
            claims.taken.remove(id);
            Ok(())
        })
    }

    fn executed<'a>(&'a self, item: &'a DeliveryItem) -> Answer<'a, ()> {
        self.inner().executed(item)
    }

    fn get_queue_depth(&self) -> Answer<'_, usize> {
        Box::pin(async {
            let claims = self.claims.lock().await;
            Ok(claims.waiting.len() + self.inner().get_queue_depth().await?)
        })
    }

    fn get_dead_letter_items(
        &self,
        options: GetDeadLetterItemsOptions,
    ) -> Answer<'_, Vec<DeliveryItem>> {
        self.inner().get_dead_letter_items(options)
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
            let mut claims = self.claims.lock().await;
            self.inner().close().await?;
            claims.taken.clear();
            self.refill(&mut claims)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roomkit::{InMemoryDeliveryBackendOptions, model::RoomId};
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replay_stays_busy_through_its_first_acknowledgement() {
        let queue = Arc::new(RedeliveringQueue::new(InMemoryDeliveryBackend::default()));
        let room = RoomId::new("room").unwrap();
        for _ in 0..64 {
            let item = DeliveryItem::new(room.clone(), "hello");
            queue.enqueue(item.clone()).await.unwrap();
            queue
                .dequeue("worker", DequeueOptions::default())
                .await
                .unwrap();
            let worker = Arc::clone(&queue);
            let id = item.id.clone();
            let ack = tokio::spawn(async move { worker.ack(&id).await.unwrap() });
            while !ack.is_finished() {
                assert!(queue.busy().await.unwrap());
                tokio::task::yield_now().await;
            }
            ack.await.unwrap();
            assert!(queue.busy().await.unwrap());
            let replay = queue
                .dequeue("worker", DequeueOptions::default())
                .await
                .unwrap();
            assert_eq!(replay[0].id, item.id);
            queue.ack(&item.id).await.unwrap();
            assert!(!queue.busy().await.unwrap());
        }
    }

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
        assert_eq!(queue.get_queue_depth().await.unwrap(), 2);
        queue.close().await.unwrap();
        assert_eq!(queue.get_queue_depth().await.unwrap(), 2);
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
