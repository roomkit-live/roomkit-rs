//! Provider closing frames may carry final words. A session drains them in wire
//! order before disconnecting the client, including when a hook hangs up.
use super::{Entry, Inner, TranscriptionRole, lock};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

tokio::task_local! { static PROCESSING: String; }

#[derive(Default)]
struct Queue {
    closed: bool,
    running: bool,
    words: VecDeque<(String, TranscriptionRole, bool)>,
}

pub(super) struct Transcripts {
    queue: Mutex<Queue>,
    drained: watch::Sender<bool>,
}

impl Default for Transcripts {
    fn default() -> Self {
        Self {
            queue: Mutex::default(),
            drained: watch::Sender::new(true),
        }
    }
}

impl Transcripts {
    pub(super) fn within(id: &str) -> bool {
        PROCESSING
            .try_with(|current| current == id)
            .unwrap_or(false)
    }

    pub(super) async fn wait(&self) {
        let mut done = self.drained.subscribe();
        drop(done.wait_for(|settled| *settled).await);
    }

    pub(super) async fn finish(&self) {
        lock(&self.queue).closed = true;
        self.wait().await;
    }
    fn next(&self) -> Option<(String, TranscriptionRole, bool)> {
        let mut queue = lock(&self.queue);
        let next = queue.words.pop_front();
        if next.is_none() {
            queue.running = false;
            self.drained.send_replace(true);
        }
        next
    }
}

impl Inner {
    pub(super) fn retain_words(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        text: String,
        role: TranscriptionRole,
        done: bool,
    ) {
        let transcripts = &entry.flows.transcripts;
        let mut queue = lock(&transcripts.queue);
        if queue.closed {
            return;
        }
        queue.words.push_back((text, role, done));
        if queue.running {
            return;
        }
        queue.running = true;
        transcripts.drained.send_replace(false);
        let (inner, entry) = (Arc::clone(self), Arc::clone(entry));
        let runtime = entry.runtime.clone();
        runtime.spawn(PROCESSING.scope(entry.session.id.clone(), async move {
            while let Some((text, role, done)) = entry.flows.transcripts.next() {
                if let Err(error) = inner.transcribe(&entry, text, role, done).await {
                    tracing::debug!(%error, "realtime transcript delivery ended");
                }
            }
        }));
    }
}
