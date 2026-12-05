//! The store reads the kit makes of its own accord, which its close waits
//! for before it releases the store (RFC §12.10.4 RK-12.10.4-031).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;
use tokio::time::Instant;

/// The store reads in flight that the kit makes of its own accord for work
/// no task of its close tracks, a delegation's announcement reading its
/// parent room's context among them, as the Python implementation's
/// resource leases: the close waits for them, within its last unwind,
/// before it seals the kit and releases the store; once sealed, a read
/// asked is refused.
#[derive(Debug, Default)]
pub(crate) struct ResourceLeases {
    state: Mutex<State>,
    released: Notify,
}

#[derive(Debug, Default)]
struct State {
    sealed: bool,
    next: u64,
    /// What each read in flight is, by its key.
    held: HashMap<u64, String>,
}

/// A read in flight, ended when dropped.
#[derive(Debug)]
pub(crate) struct ResourceLease {
    leases: Arc<ResourceLeases>,
    key: u64,
}

impl ResourceLeases {
    /// A lease for the read `what`, which the close waits for; `None` once
    /// the kit is sealed, the read refused.
    pub(crate) fn take(self: &Arc<Self>, what: impl FnOnce() -> String) -> Option<ResourceLease> {
        let mut state = self.state();
        if state.sealed {
            return None;
        }
        let key = state.next;
        state.next += 1;
        state.held.insert(key, what());
        Some(ResourceLease {
            leases: Arc::clone(self),
            key,
        })
    }

    /// Waits until no read is in flight, or until `until`, then seals: a
    /// read asked from then on is refused. What the reads still in flight
    /// then are, which the store is released under.
    pub(crate) async fn seal_once_over(&self, until: Instant) -> Vec<String> {
        loop {
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if self.state().held.is_empty() {
                break;
            }
            if tokio::time::timeout_at(until, released).await.is_err() {
                break;
            }
        }
        // No await between the last look at the reads and the seal: no
        // read is granted once the wait concluded.
        let mut state = self.state();
        state.sealed = true;
        let mut left: Vec<String> = state.held.values().cloned().collect();
        left.sort_unstable();
        left
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for ResourceLease {
    fn drop(&mut self) {
        self.leases.state().held.remove(&self.key);
        self.leases.released.notify_waiters();
    }
}
