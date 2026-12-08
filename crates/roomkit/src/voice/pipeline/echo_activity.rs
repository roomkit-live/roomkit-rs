//! Track playback sources and serialize global bypass edges across streams.
use crate::voice::AecProvider;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Mutex, PoisonError},
};

#[derive(Debug, Default)]
struct State {
    streams: HashMap<String, HashSet<String>>,
    global_edges: VecDeque<bool>,
    delivering: bool,
}

#[derive(Debug, Default)]
pub(super) struct EchoActivity(Mutex<State>);

impl EchoActivity {
    pub(super) fn update(
        &self,
        provider: &dyn AecProvider,
        key: &str,
        change: impl FnOnce(&mut HashSet<String>),
    ) {
        let local = provider.supports_stream_activity();
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let global_before = !state.streams.is_empty();
        let sources = state.streams.entry(key.to_owned()).or_default();
        let before = !sources.is_empty();
        change(sources);
        let after = !sources.is_empty();
        if !after {
            state.streams.remove(key);
        }
        if before == after {
            return;
        }

        if local {
            drop(state);
            provider.set_stream_active(key, after);
            return;
        }
        let global_after = !state.streams.is_empty();
        if global_before == global_after {
            return;
        }
        state.global_edges.push_back(global_after);
        if state.delivering {
            return;
        }
        state.delivering = true;
        while let Some(active) = state.global_edges.pop_front() {
            drop(state);
            provider.set_active(active);
            state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        }
        state.delivering = false;
    }
}
