//! Shared execution policy for complete local calls (RFC §6.4, §12.4, §21.6).
//! A model round and a live session supply their own arrival and delivery boundaries.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::Metadata;

use crate::ToolConcurrency;

tokio::task_local! {
    static SESSION_SCHEDULE: ToolSchedule;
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
        self.barrier(name) || self.barriers.get(name).is_some_and(|test| test(arguments))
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
    pub(crate) fn for_delegation(self: &Arc<Self>) -> Arc<Self> {
        SESSION_SCHEDULE
            .try_with(|session| {
                let mut merged = self.as_ref().clone();
                for (name, mode) in &session.concurrency {
                    let local = merged.concurrency.entry(name.clone()).or_default();
                    if matches!(local, ToolConcurrency::Parallel) {
                        *local = mode.clone();
                    }
                    if let (ToolConcurrency::Exclusive(a), ToolConcurrency::Exclusive(b)) =
                        (local, mode)
                        && Arc::ptr_eq(a, b)
                    {
                        merged.session_groups.insert(name.clone());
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
