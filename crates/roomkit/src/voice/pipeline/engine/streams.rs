//! Admission and teardown serialize with DSP on the same stream. The read
//! guard lets unrelated streams run concurrently and makes close wait for DSP.
use super::Stream;
use crate::ChannelError;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, PoisonError, RwLock},
};

type Slot = Arc<Mutex<Option<Stream>>>;

#[derive(Default)]
struct Registry {
    slots: Mutex<HashMap<String, Slot>>,
    ended: Mutex<Ended>,
}

#[derive(Default)]
pub(super) struct Ended {
    order: VecDeque<String>,
    released: HashMap<String, bool>,
}

impl Ended {
    pub(super) fn forget(&mut self, key: &str) {
        if self.released.remove(key).is_some() {
            self.order.retain(|id| id != key);
        }
    }

    pub(super) fn mark(&mut self, key: &str, released: bool) {
        self.forget(key);
        self.order.push_back(key.to_owned());
        self.released.insert(key.to_owned(), released);
        if self.order.len() > 4096
            && let Some(oldest) = self.order.pop_front()
        {
            self.released.remove(&oldest);
        }
    }

    pub(super) fn get(&self, key: &str) -> Option<bool> {
        self.released.get(key).copied()
    }
}

pub(super) struct Streams(RwLock<Option<Registry>>);

impl Default for Streams {
    fn default() -> Self {
        Self(RwLock::new(Some(Registry::default())))
    }
}

impl Streams {
    pub(super) fn with<T>(
        &self,
        id: &str,
        action: impl FnOnce(&mut Option<Stream>, &Mutex<Ended>) -> Result<T, ChannelError>,
    ) -> Result<T, ChannelError> {
        let open = self.0.read().unwrap_or_else(PoisonError::into_inner);
        let registry = open.as_ref().ok_or("audio pipeline is closed")?;
        let slot = Arc::clone(
            registry
                .slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(id.into())
                .or_default(),
        );
        let mut state = slot.lock().unwrap_or_else(PoisonError::into_inner);
        let result = action(&mut state, &registry.ended);
        if state.is_none() {
            let mut slots = registry
                .slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if Arc::strong_count(&slot) == 2 {
                slots.remove(id);
            }
        }
        result
    }

    pub(super) fn close(&self, finish: impl Fn(&str, Stream)) -> bool {
        let Some(registry) = self
            .0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return false;
        };
        for (id, slot) in registry
            .slots
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
        {
            if let Some(stream) = slot.lock().unwrap_or_else(PoisonError::into_inner).take() {
                finish(&id, stream);
            }
        }
        true
    }
}
