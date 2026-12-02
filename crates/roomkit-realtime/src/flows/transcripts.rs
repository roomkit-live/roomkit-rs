//! Provider closing frames may carry final words. A session drains them in wire
//! order before disconnecting the client, including when a hook hangs up.
use super::{Entry, Inner, TranscriptionRole, lock};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

tokio::task_local! { static PROCESSING: String; }

/// The response depth belongs to the words at callback time. Another input may
/// arrive before the handshake or an earlier transcription releases the queue.
#[derive(Debug)]
pub(super) struct Words {
    pub(super) text: String,
    pub(super) role: TranscriptionRole,
    pub(super) done: bool,
    pub(super) depth: u32,
}

impl Words {
    pub(super) fn received(
        entry: &Entry,
        text: String,
        role: TranscriptionRole,
        done: bool,
    ) -> Self {
        use std::sync::atomic::Ordering;
        let heard = &entry.flows.heard_depth;
        let depth = match role {
            TranscriptionRole::User => {
                heard.store(0, Ordering::Release);
                0
            }
            TranscriptionRole::Assistant => heard.load(Ordering::Acquire).saturating_add(1),
        };
        Self {
            text,
            role,
            done,
            depth,
        }
    }
}

#[derive(Default)]
struct Queue {
    accepted: u64,
    closed: bool,
    running: bool,
    words: VecDeque<Words>,
}

pub(super) struct Transcripts {
    queue: Mutex<Queue>,
    drained: watch::Sender<bool>,
    processed: watch::Sender<u64>,
}

impl Default for Transcripts {
    fn default() -> Self {
        Self {
            queue: Mutex::default(),
            drained: watch::Sender::new(true),
            processed: watch::Sender::new(0),
        }
    }
}

impl Transcripts {
    pub(super) fn within(id: &str) -> bool {
        PROCESSING
            .try_with(|current| current == id)
            .unwrap_or(false)
    }

    /// A call waits for the words that preceded it, even if more arrive while it waits.
    pub(super) fn earlier(&self) -> impl Future<Output = ()> + use<> {
        let target = lock(&self.queue).accepted;
        let mut done = self.processed.subscribe();
        async move {
            drop(done.wait_for(|n| *n >= target).await);
        }
    }

    pub(super) async fn wait(&self) {
        let mut done = self.drained.subscribe();
        drop(done.wait_for(|settled| *settled).await);
    }

    pub(super) async fn finish(&self) {
        lock(&self.queue).closed = true;
        self.wait().await;
    }
    fn next(&self) -> Option<Words> {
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
    pub(super) fn retain_words(self: &Arc<Self>, entry: &Arc<Entry>, words: Words) {
        let transcripts = &entry.flows.transcripts;
        let mut queue = lock(&transcripts.queue);
        if queue.closed {
            return;
        }
        if !words.done && self.backend.is_some() {
            entry.delegations.record(words.role, &words.text);
        }
        queue.accepted += 1;
        queue.words.push_back(words);
        if queue.running {
            return;
        }
        queue.running = true;
        transcripts.drained.send_replace(false);
        let (inner, entry) = (Arc::clone(self), Arc::clone(entry));
        let runtime = entry.runtime.clone();
        runtime.spawn(PROCESSING.scope(entry.session.id.clone(), async move {
            while let Some(words) = entry.flows.transcripts.next() {
                let depth = words.depth;
                let work = inner.transcribe(&entry, words);
                if let Err(error) =
                    roomkit::turns::TurnWiring::within_voice_transcript(depth, work).await
                {
                    tracing::debug!(%error, "realtime transcript delivery ended");
                }
                entry
                    .flows
                    .transcripts
                    .processed
                    .send_modify(|count| *count += 1);
            }
        }));
    }
}
