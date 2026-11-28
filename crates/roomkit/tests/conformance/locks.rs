//! The kit's lock manager and delivery gap a scenario's `setup.kit` names
//! (RFC §13.5): README, "Setup", `lock_manager` and
//! `delivery_gap_timeout_ms`; "Steps", `lock_releases`.

use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use roomkit::model::{ErrorRecord, RoomId};
use roomkit::{
    InMemoryLockManager, RoomKit, RoomKitError, RoomKitOptions, RoomLock, RoomLockManager,
};
use serde_json::Value;

/// The framework event of a delivery set's gap skip (RFC §8.2, §13.5).
pub(crate) const LOCK_EVENTS: [&str; 1] = ["delivery_skipped"];

/// `options` with the kit's lock manager and `delivery_gap_timeout` a
/// scenario's `setup.kit` names.
pub(crate) fn kit_options<S>(mut options: RoomKitOptions<S>, kit: &Value) -> RoomKitOptions<S> {
    if let Some(timeout) = kit["delivery_gap_timeout_ms"].as_u64() {
        options.delivery_gap_timeout = Duration::from_millis(timeout);
    }
    if let Some(error) = kit["lock_manager"]["release_error"].as_str() {
        options.lock_manager = Some(Arc::new(ScriptedLockManager {
            inner: InMemoryLockManager::default(),
            release_error: error.to_owned(),
            failing: Arc::default(),
        }));
    } else if kit["lock_manager"]["kind"].as_str() == Some("memory") {
        options.lock_manager = Some(Arc::new(InMemoryLockManager::default()));
    } else if kit["lock_manager"]["kind"].as_str() == Some("recording") {
        options.lock_manager = Some(Arc::new(RecordingLockManager::default()));
    }
    options
}

/// What leads the key of a lock of another kind than a room's in a manager
/// of no in-memory kind, and a delivery claim's key, named for its room
/// (RFC §13.5).
const OTHER_KIND: char = '\0';
const DELIVERY_CLAIM: &str = "\0__delivery__:";

/// Makes `locks.read`: what the kit's recording lock manager holds now
/// (README, `locks.read`).
pub(crate) fn read<S>(kit: &RoomKit<S>) -> Result<crate::calls::Called, crate::calls::Unreadable> {
    let manager: Arc<dyn Any + Send + Sync> = kit.lock_manager();
    let Ok(recording) = manager.downcast::<RecordingLockManager>() else {
        return Err("locks.read needs setup.kit.lock_manager of kind recording".to_owned());
    };
    let held = recording
        .held
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let rooms: Vec<&String> = held
        .keys()
        .filter(|key| !key.starts_with(OTHER_KIND))
        .collect();
    let claims: Vec<&str> = held
        .keys()
        .filter_map(|key| key.strip_prefix(DELIVERY_CLAIM))
        .collect();
    Ok(Ok(
        serde_json::json!({"room_locks": rooms, "delivery_claims": claims}),
    ))
}

/// A lock manager of no in-memory kind over the in-memory locks, as one
/// shared across processes is: the kit hands it every kind of lock it
/// takes, each key of another kind led by a NUL character, and it records
/// the keys it holds (README, `locks.read`).
#[derive(Default)]
struct RecordingLockManager {
    inner: InMemoryLockManager,
    held: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl RoomLockManager for RecordingLockManager {
    fn locked<'a>(&'a self, room_id: &'a RoomId) -> Answer<'a, Box<dyn RoomLock>> {
        Box::pin(async move {
            let lock = self.inner.locked(room_id).await?;
            let key = room_id.as_str().to_owned();
            *self
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(key.clone())
                .or_default() += 1;
            let lock: Box<dyn RoomLock> = Box::new(RecordedLock {
                lock: Some(lock),
                key,
                held: Arc::clone(&self.held),
            });
            Ok(lock)
        })
    }
}

/// A lock the recording manager granted: its key is held until its release,
/// or its drop.
struct RecordedLock {
    lock: Option<Box<dyn RoomLock>>,
    key: String,
    held: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl RecordedLock {
    fn forget(&self) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = held.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.key);
            }
        }
    }
}

impl RoomLock for RecordedLock {
    fn release(mut self: Box<Self>) -> Answer<'static, ()> {
        let lock = self.lock.take();
        self.forget();
        Box::pin(async move {
            match lock {
                Some(lock) => lock.release().await,
                None => Ok(()),
            }
        })
    }
}

impl Drop for RecordedLock {
    fn drop(&mut self) {
        if self.lock.is_some() {
            self.forget();
        }
    }
}

/// Sets the releases of the kit's scripted lock manager failing or
/// succeeding, from the next one on: `false` when the scenario's kit has
/// none.
pub(crate) fn set_lock_releases<S>(kit: &RoomKit<S>, releases: &str) -> bool {
    let manager: Arc<dyn Any + Send + Sync> = kit.lock_manager();
    let Ok(scripted) = manager.downcast::<ScriptedLockManager>() else {
        return false;
    };
    scripted.failing.store(releases == "fail", Ordering::SeqCst);
    true
}

/// The in-memory lock manager, whose release fails while `failing` is set,
/// as a distributed lock that finds its lease expired at release.
struct ScriptedLockManager {
    inner: InMemoryLockManager,
    release_error: String,
    failing: Arc<AtomicBool>,
}

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T, RoomKitError>> + Send + 'a>>;

impl RoomLockManager for ScriptedLockManager {
    fn locked<'a>(&'a self, room_id: &'a RoomId) -> Answer<'a, Box<dyn RoomLock>> {
        Box::pin(async move {
            let lock: Box<dyn RoomLock> = Box::new(ScriptedLock {
                lock: self.inner.locked(room_id).await?,
                release_error: self.release_error.clone(),
                failing: Arc::clone(&self.failing),
            });
            Ok(lock)
        })
    }
}

struct ScriptedLock {
    lock: Box<dyn RoomLock>,
    release_error: String,
    failing: Arc<AtomicBool>,
}

impl RoomLock for ScriptedLock {
    fn release(self: Box<Self>) -> Answer<'static, ()> {
        let failing = self.failing.load(Ordering::SeqCst);
        let Self {
            lock,
            release_error,
            ..
        } = *self;
        Box::pin(async move {
            lock.release().await?;
            if failing {
                return Err(RoomKitError::Lock(ErrorRecord::new(
                    "LockReleaseFailedError",
                    release_error,
                )));
            }
            Ok(())
        })
    }
}
