//! Shared execution policy for complete local calls (RFC §6.4, §12.4, §21.6).
//! A model round and a live session supply their own arrival and delivery boundaries.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::Metadata;

use crate::ToolConcurrency;

tokio::task_local! {
    static SESSION_SCHEDULE: ToolSchedule;
    static RELAY: std::cell::Cell<Option<Relay>>;
}

/// The agent's admission requirements for just one relayed call. The
/// session takes them synchronously when it books the call, before spawn.
#[derive(Debug)]
pub struct Relay {
    /// Exclusive group from the agent's policy, if any.
    pub group: Option<Arc<tokio::sync::Mutex<()>>>,
    cut: Arc<crate::shutdown::Signal>,
}

impl Relay {
    /// Consume the handoff so nested calls cannot inherit the agent's wait.
    #[must_use]
    pub fn take() -> Option<Self> {
        RELAY.try_with(std::cell::Cell::take).ok().flatten()
    }

    /// Recheck the originating turn after a concurrent acquisition.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cut.is_set()
    }

    /// Only admission races this signal. A running handler owns its result.
    pub async fn cancelled(&self) {
        self.cut.wait().await;
    }
}

/// Payload of an obsolete successful observation, independent of transport.
pub const STALE_TOOL_RESULT: &str =
    "[stale_tool_result] State changed. Read again before relying on this observation.";

/// Immutable policy owned by a channel. Exclusive groups preserve their identity.
#[derive(Clone, Debug, Default)]
pub struct ToolSchedule {
    /// Scheduling mode by local name.
    pub concurrency: BTreeMap<String, ToolConcurrency>,
    /// Predicates that add barriers for individual calls in a model round.
    pub barriers: BTreeMap<String, fn(&Metadata) -> bool>,
    /// Leading read-only calls allowed during structured generation.
    pub early: HashSet<String>,
    /// Served local writers and the observations they invalidate.
    pub invalidation: BTreeMap<String, HashSet<String>>,
    /// Groups acquired by the session, after admission in session order.
    pub session_groups: HashSet<String>,
}

/// Isolate failures in optional host decisions. The fallback depends on
/// whether the callback gates concurrency, classifies a wait or offers a view.
pub(crate) fn host_decision<T>(name: &'static str, decide: impl FnOnce() -> T) -> Option<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(decide))
        .map_err(|_| tracing::warn!(target: "roomkit::ai", callback = name, "host callback failed"))
        .ok()
}

impl ToolSchedule {
    /// Whether an otherwise eligible read can overlap structured generation.
    pub(crate) fn can_start_early(&self, name: &str) -> bool {
        self.early.contains(name)
            && !self.barriers.contains_key(name)
            && self.invalidation.get(name).is_none_or(HashSet::is_empty)
            && matches!(
                self.concurrency.get(name),
                None | Some(ToolConcurrency::Parallel)
            )
    }

    /// A barrier runs alone, in between earlier and later calls.
    #[must_use]
    pub fn barrier(&self, name: &str) -> bool {
        matches!(
            self.concurrency.get(name),
            Some(ToolConcurrency::Sequential)
        )
    }

    pub(crate) fn barrier_for(&self, name: &str, arguments: &Metadata) -> bool {
        self.barrier(name)
            || self.barriers.get(name).is_some_and(|test| {
                host_decision("tool_barriers", || test(arguments)).unwrap_or(true)
            })
    }

    fn group(&self, name: &str) -> Option<&Arc<tokio::sync::Mutex<()>>> {
        match self.concurrency.get(name) {
            Some(ToolConcurrency::Exclusive(group)) => Some(group),
            _ => None,
        }
    }

    /// True for two tools sharing the same exclusive resource.
    #[must_use]
    pub fn shares_group(&self, a: &str, b: &str) -> bool {
        self.group(a)
            .zip(self.group(b))
            .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
    }

    /// Supply the host policy when the voice backend prepares an agent round.
    pub async fn delegation<T>(&self, relay: impl Future<Output = T>) -> T {
        SESSION_SCHEDULE.scope(self.clone(), relay).await
    }

    /// Keep the agent's own round policy. Inherit session defaults and all writer
    /// rules without taking the session's group before joining its queue.
    pub(crate) fn for_delegation(self: &Arc<Self>, relayed: HashSet<String>) -> Arc<Self> {
        SESSION_SCHEDULE
            .try_with(|session| {
                let mut merged = self.as_ref().clone();
                merged.session_groups = relayed;
                for (name, mode) in &session.concurrency {
                    let local = merged.concurrency.entry(name.clone()).or_default();
                    if matches!(local, ToolConcurrency::Parallel) {
                        *local = mode.clone();
                    }
                }
                for (writer, reads) in &session.invalidation {
                    merged
                        .invalidation
                        .entry(writer.clone())
                        .or_default()
                        .extend(reads.iter().cloned());
                }
                Arc::new(merged)
            })
            .unwrap_or_else(|_| Arc::clone(self))
    }

    pub(crate) async fn with_relay<T>(
        &self,
        name: &str,
        cut: Arc<crate::shutdown::Signal>,
        run: impl Future<Output = T>,
    ) -> T {
        let relay = self.session_groups.contains(name).then(|| Relay {
            group: self.group(name).cloned(),
            cut,
        });
        RELAY.scope(std::cell::Cell::new(relay), run).await
    }

    /// Wait for a shared resource before the gate and outside the handler timeout.
    pub async fn admission(&self, name: &str) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        match self.concurrency.get(name) {
            Some(ToolConcurrency::Exclusive(group)) if !self.session_groups.contains(name) => {
                Some(group.lock().await)
            }
            _ => None,
        }
    }
}

/// Bound only the handler, leaving transport-specific error reporting to the caller.
///
/// # Errors
/// Returns the configured duration if the handler exceeded its bound.
pub async fn answer_within<T>(
    bound: Option<Duration>,
    answer: impl Future<Output = T>,
) -> Result<T, Duration> {
    match bound {
        Some(limit) => tokio::time::timeout(limit, answer).await.map_err(|_| limit),
        None => Ok(answer.await),
    }
}
