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
            if self.seal_if_none() {
                return Vec::new();
            }
            if tokio::time::timeout_at(until, released).await.is_err() {
                break;
            }
        }
        // The deadline came: sealed under the lock that reads what is still
        // in flight, which the store is released under.
        let mut state = self.state();
        state.sealed = true;
        let mut left: Vec<String> = state.held.values().cloned().collect();
        left.sort_unstable();
        left
    }

    /// Whether the kit is sealed: a read that was in flight then returned
    /// with the store released under it.
    pub(crate) fn is_sealed(&self) -> bool {
        self.state().sealed
    }

    /// Seals if no read is in flight, under the lock a read is granted
    /// under: no read is granted between that look and the seal, on any
    /// thread. Whether it sealed.
    fn seal_if_none(&self) -> bool {
        let mut state = self.state();
        let none = state.held.is_empty();
        state.sealed |= none;
        none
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::ResourceLeases;

    // RFC §12.10.4 RK-12.10.4-031: a read another thread asks between the
    // seal's last look at the reads in flight and the seal itself is
    // granted, and the close releases the store under it. A seal that ends
    // before its deadline names no read: none was in flight, and none was
    // granted after its look. The RMK-2528 review measured 405 of 2000
    // seals naming such a read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_seal_grants_no_read_after_its_last_look() {
        for _ in 0..500 {
            let leases = Arc::new(ResourceLeases::default());
            let stop = Arc::new(AtomicBool::new(false));
            let started = Arc::new(AtomicBool::new(false));
            let reader = {
                let (leases, stop) = (Arc::clone(&leases), Arc::clone(&stop));
                let started = Arc::clone(&started);
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if let Some(read) = leases.take(|| "a read".to_owned()) {
                            started.store(true, Ordering::Release);
                            drop(read);
                        }
                    }
                })
            };
            // The reader takes reads before the seal looks: a seal looking
            // first would find none in flight, with no race to lose.
            while !started.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
            let until = tokio::time::Instant::now() + Duration::from_secs(10);
            let left = leases.seal_once_over(until).await;
            stop.store(true, Ordering::Relaxed);
            reader.join().unwrap();
            assert_eq!(left, Vec::<String>::new());
        }
    }
}
