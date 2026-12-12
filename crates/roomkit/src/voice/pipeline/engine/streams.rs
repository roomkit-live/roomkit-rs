//! Admission and teardown serialize with DSP on the same stream. The read
//! guard lets unrelated streams run concurrently and makes close wait for DSP.
use super::{super::DebugTapSession, Stream};
use crate::ChannelError;
use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, PoisonError, RwLock, TryLockError,
        atomic::{AtomicBool, Ordering},
    },
};

// A provider can submit audio from its own reset callback. The stream is not
// ready until all stages finish resetting. Other threads still wait for its slot.
thread_local! {
    static PREPARING: RefCell<Vec<(usize, String)>> = const { RefCell::new(Vec::new()) };
}

pub(super) struct Preparation;

impl Drop for Preparation {
    fn drop(&mut self) {
        PREPARING.with_borrow_mut(Vec::pop);
    }
}

type Slot = Arc<Mutex<Option<Stream>>>;

#[derive(Default)]
pub(super) struct Streams {
    closed: RwLock<bool>,
    slots: Mutex<HashMap<String, Slot>>,
    ended: Mutex<Ended>,
}

#[derive(Default)]
pub(super) struct Ended {
    taps: HashMap<String, DebugTapSession>,
    order: VecDeque<String>,
    released: HashMap<String, bool>,
    pending: HashMap<String, EndAction>,
    active: HashMap<String, Arc<AtomicBool>>,
}

// A later release must preserve any earlier request to finalize and report.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum EndAction {
    Ending,
    ReleaseLane,
    Finalize,
    // The owner of a busy slot may perform the reset after the requester returns.
    // Carry the cancellation with the stream so it cannot become a normal end.
    Teardown,
}

impl Ended {
    pub(super) fn forget(&mut self, key: &str) {
        self.invalidate(key);
        self.pending.remove(key);
        self.forget_history(key);
    }

    pub(super) fn observe(&mut self, id: &str, generation: &Arc<AtomicBool>) {
        if !self.active.contains_key(id) {
            self.active.insert(id.to_owned(), Arc::clone(generation));
        }
    }

    fn invalidate(&mut self, key: &str) {
        if let Some(generation) = self.active.remove(key) {
            generation.store(true, Ordering::Release);
        }
    }

    pub(super) fn activate_taps(&mut self, id: &str, taps: &DebugTapSession) -> bool {
        if self.get(id) == Some(true) || self.pending.contains_key(id) {
            return false;
        }
        self.taps.insert(id.to_owned(), taps.clone());
        true
    }

    fn release(&mut self, id: &str, action: EndAction) {
        self.invalidate(id);
        let pending = self.pending.entry(id.to_owned()).or_insert(action);
        *pending = (*pending).max(action);
    }

    fn forget_history(&mut self, key: &str) {
        if self.released.remove(key).is_some() {
            self.order.retain(|id| id != key);
        }
    }

    fn mark(&mut self, key: &str, released: bool) {
        self.invalidate(key);
        self.forget_history(key);
        self.order.push_back(key.to_owned());
        self.released.insert(key.to_owned(), released);
        if self.order.len() > 4096
            && let Some(oldest) = self.order.pop_front()
        {
            self.released.remove(&oldest);
        }
    }

    pub(super) fn pending(&self, key: &str) -> bool {
        self.pending.contains_key(key)
    }

    pub(super) fn released(&self, key: &str) -> bool {
        self.get(key) == Some(true)
            || matches!(
                self.pending.get(key),
                Some(EndAction::ReleaseLane | EndAction::Finalize | EndAction::Teardown)
            )
    }

    pub(super) fn rejects_input(&self, key: &str) -> bool {
        self.pending(key) || self.get(key).is_some()
    }

    pub(super) fn get(&self, key: &str) -> Option<bool> {
        self.released.get(key).copied()
    }
}

impl Streams {
    pub(super) fn prepare(&self, key: &str) -> Preparation {
        PREPARING.with_borrow_mut(|keys| keys.push((std::ptr::from_ref(self).addr(), key.into())));
        Preparation
    }

    pub(super) fn preparing_here(&self, key: &str) -> bool {
        let address = std::ptr::from_ref(self).addr();
        PREPARING.with_borrow(|keys| {
            keys.iter()
                .any(|(owner, id)| *owner == address && id == key)
        })
    }

    pub(super) fn with<T>(
        &self,
        id: &str,
        action: impl FnOnce(&mut Option<Stream>, &Mutex<Ended>) -> Result<T, ChannelError>,
        finish: impl Fn(&str, Stream, EndAction),
    ) -> Result<T, ChannelError> {
        let closed = self.closed.read().unwrap_or_else(PoisonError::into_inner);
        if *closed {
            return Err("audio pipeline is closed".into());
        }
        let slot = Arc::clone(
            self.slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(id.to_owned())
                .or_default(),
        );
        let mut state = slot.lock().unwrap_or_else(PoisonError::into_inner);
        self.apply_end(id, &mut state, &finish);
        let result = action(&mut state, &self.ended);
        drop(state);
        self.drain(id, &slot, &finish);
        self.release_slot(id, slot);
        result
    }

    pub(super) fn taps(&self, id: &str) -> Option<DebugTapSession> {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .taps
            .get(id)
            .cloned()
    }

    pub(super) fn teardown_pending(&self, id: &str) -> bool {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .get(id)
            == Some(&EndAction::Teardown)
    }

    pub(super) fn invalidate(&self, id: &str) {
        let mut ended = self.ended.lock().unwrap_or_else(PoisonError::into_inner);
        ended.invalidate(id);
        let taps = ended.taps.remove(id);
        drop(ended);
        if let Some(taps) = taps {
            taps.close();
        }
    }

    /// A stage can end its own session while the capture path owns its slot.
    /// Mark admission immediately. Whoever next owns the slot finalizes it.
    pub(super) fn end(&self, id: &str, release: bool, finish: impl Fn(&str, Stream, EndAction)) {
        let (slot, taps) = {
            let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let mut ended = self.ended.lock().unwrap_or_else(PoisonError::into_inner);
            let release = release || ended.get(id) == Some(true);
            ended.mark(id, release);
            let slot = slots.get(id).cloned();
            if slot.is_some() {
                ended.release(
                    id,
                    if release {
                        EndAction::Finalize
                    } else {
                        EndAction::Ending
                    },
                );
            }
            (slot, if release { ended.taps.remove(id) } else { None })
        };
        if let Some(taps) = taps {
            taps.close();
        }
        if let Some(slot) = slot {
            self.drain(id, &slot, &finish);
            self.release_slot(id, slot);
        }
    }

    /// A lane can be immediately reused. Request cleanup without remembering a session end.
    pub(super) fn release_lane(&self, id: &str, finish: impl Fn(&str, Stream, EndAction)) {
        let (slot, taps) = {
            let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(slot) = slots.get(id).cloned() else {
                return;
            };
            let mut ended = self.ended.lock().unwrap_or_else(PoisonError::into_inner);
            ended.release(id, EndAction::ReleaseLane);
            (slot, ended.taps.remove(id))
        };
        if let Some(taps) = taps {
            taps.close();
        }
        self.drain(id, &slot, &finish);
        self.release_slot(id, slot);
    }

    /// Invalidate every old capture before releasing the first provider. An
    /// opening or processing a frame already owns its slot and drains it on exit.
    pub(super) fn reset(
        &self,
        reset_converters: impl FnOnce(),
        finish: impl Fn(&str, Stream, EndAction),
    ) {
        let open = self.closed.read().unwrap_or_else(PoisonError::into_inner);
        if *open {
            return;
        }
        reset_converters();
        let (mut releases, taps) = {
            let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let mut ended = self.ended.lock().unwrap_or_else(PoisonError::into_inner);
            for id in slots.keys() {
                ended.release(id, EndAction::Teardown);
            }
            let slots = slots
                .iter()
                .map(|(id, slot)| (id.clone(), Arc::clone(slot)))
                .collect::<Vec<_>>();
            (slots, std::mem::take(&mut ended.taps))
        };
        for taps in taps.into_values() {
            taps.close();
        }
        releases.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (id, slot) in releases {
            self.drain(&id, &slot, &finish);
            self.release_slot(&id, slot);
        }
    }

    fn apply_end(
        &self,
        id: &str,
        state: &mut Option<Stream>,
        finish: &impl Fn(&str, Stream, EndAction),
    ) {
        let request = self
            .ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .remove(id);
        if let Some(release) = request {
            Self::finish_request(id, state, release, finish);
        }
    }

    fn finish_request(
        id: &str,
        state: &mut Option<Stream>,
        release: EndAction,
        finish: &impl Fn(&str, Stream, EndAction),
    ) {
        if let Some(stream) = state {
            stream.ended.store(true, Ordering::Release);
        }
        if release != EndAction::Ending
            && let Some(stream) = state.take()
        {
            finish(id, stream, release);
        }
    }

    fn drain(&self, id: &str, slot: &Slot, finish: &impl Fn(&str, Stream, EndAction)) {
        let mut state = match slot.try_lock() {
            Ok(state) => state,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => return,
        };
        loop {
            let mut ended = self.ended.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(release) = ended.pending.remove(id) {
                drop(ended);
                Self::finish_request(id, &mut state, release, finish);
                continue;
            }
            // A teardown must either find the slot unlocked, or leave a request
            // for its owner. Unlock before another thread can register a request.
            drop(state);
            drop(ended);
            return;
        }
    }

    fn release_slot(&self, id: &str, slot: Slot) {
        // Acquisition and release both hold the registry lock, so one caller
        // is always the last owner even when several leave an empty slot together.
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if Arc::strong_count(&slot) == 2
            && slots
                .get(id)
                .is_some_and(|current| Arc::ptr_eq(current, &slot))
            && slot.try_lock().is_ok_and(|state| state.is_none())
        {
            slots.remove(id);
        }
        drop(slot);
        drop(slots);
    }

    pub(super) fn close(&self, finish: impl Fn(&str, Stream, EndAction)) -> bool {
        let slots = {
            let mut closed = self.closed.write().unwrap_or_else(PoisonError::into_inner);
            if *closed {
                return false;
            }
            *closed = true;
            std::mem::take(&mut *self.slots.lock().unwrap_or_else(PoisonError::into_inner))
        };
        for (id, slot) in slots {
            if let Some(stream) = slot.lock().unwrap_or_else(PoisonError::into_inner).take() {
                finish(&id, stream, EndAction::Teardown);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::Streams;
    use std::sync::Barrier;

    #[test]
    fn concurrent_callers_release_empty_stream_slots() {
        let registry = Streams::default();
        let start = Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for n in 0..1000 {
                        let key = n.to_string();
                        start.wait();
                        registry.with(&key, |_, _| Ok(()), |_, _, _| {}).unwrap();
                    }
                });
            }
        });
        assert!(registry.slots.lock().unwrap().is_empty());
    }
}
