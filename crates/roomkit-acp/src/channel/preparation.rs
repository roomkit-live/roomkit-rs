//! A public cancel can reach the turn before its first or replacement prompt.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Mutex, PoisonError};

use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Preparation {
    turn_id: Option<String>,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    phase: Phase,
    /// The cancels no stopped run has taken yet. Each counts: two landing
    /// before the turn wakes from the first stop the run and the one after
    /// it (Python's turn reads its second cancel apart from its runner's).
    cancels: u32,
}

#[derive(Default)]
enum Phase {
    #[default]
    Preparing,
    Prompting(String),
    Finished,
}

pub(super) enum Cancellation {
    Preparing,
    Prompting(String),
}

impl Preparation {
    pub(super) fn new(turn_id: Option<String>) -> Self {
        Self {
            turn_id,
            ..Self::default()
        }
    }

    /// Capture this turn's cancellation target before releasing its registry.
    /// A later room turn must never become the recipient of this directive.
    pub(super) fn cancel_turn(&self, turn_id: &str) -> Option<Cancellation> {
        if self.turn_id.as_deref() != Some(turn_id) {
            return None;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &state.phase {
            Phase::Preparing => {
                state.cancels = state.cancels.saturating_add(1);
                self.changed.notify_one();
                Some(Cancellation::Preparing)
            }
            Phase::Prompting(session) => Some(Cancellation::Prompting(session.clone())),
            Phase::Finished => None,
        }
    }

    /// A cancelled preparation has no prompt left to steer. A returned
    /// prompt remains addressable while its output is still being read.
    pub(super) fn finish(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(state.phase, Phase::Preparing) {
            state.phase = Phase::Finished;
        }
    }

    /// The output has drained. Remove its steering target before terminal
    /// cleanup, which can still hold the room while it closes a session.
    pub(super) fn retire(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .phase = Phase::Finished;
    }

    /// Mark the preparation stopped without sending a remote cancellation:
    /// there is no prompt for the agent to cancel yet (RFC §6.4 item 7).
    pub(super) fn cancel(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !matches!(state.phase, Phase::Preparing) {
            return false;
        }
        state.cancels = state.cancels.saturating_add(1);
        self.changed.notify_one();
        true
    }

    /// Take the cancel that stopped the `run` before, so that only a further
    /// one stops the next: one that landed before this, back to back with
    /// the first, still does.
    pub(super) fn rearm(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cancels = state.cancels.saturating_sub(1);
    }

    pub(super) async fn run<F: Future>(&self, work: F) -> Option<F::Output> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .phase = Phase::Preparing;
        tokio::select! {
            biased;
            () = self.cancelled() => None,
            result = work => {
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                (state.cancels == 0).then_some(result)
            }
        }
    }

    async fn cancelled(&self) {
        loop {
            let changed = self.changed.notified();
            if self
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .cancels
                > 0
            {
                return;
            }
            changed.await;
        }
    }

    /// Admission and cancellation share a lock. A cancel after setup but
    /// before admission prevents the prompt. Never poll a custom transport
    /// while holding that lock: its first poll can itself call public cancel.
    pub(super) async fn prompt<F: Future>(&self, session: String, work: F) -> Option<F::Output> {
        let mut work = pin!(work);
        let mut first = true;
        poll_fn(|cx| {
            if !first {
                return work.as_mut().poll(cx).map(Some);
            }
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.cancels > 0 {
                return std::task::Poll::Ready(None);
            }
            state.phase = Phase::Prompting(session.clone());
            first = false;
            drop(state);
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }
}
