//! Track transcript boundaries at receipt. A failed handover consumes no words.
use super::{Entry, lock};
use crate::{TranscriptLine, TranscriptionRole};
use roomkit_core::rules::transcript::without_mark_copies;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Default)]
struct Words {
    pending: VecDeque<TranscriptLine>,
    fragments: Vec<TranscriptLine>,
    consumed: usize,
    tickets: BTreeSet<u64>,
    issued: u64,
}

#[derive(Default)]
pub(crate) struct Ledger {
    words: Mutex<Words>,
    next: watch::Sender<u64>,
    active: Mutex<Vec<crate::calls::BackendTools>>,
    pub(crate) running: watch::Sender<usize>,
}

impl Ledger {
    pub(crate) fn record(&self, role: TranscriptionRole, text: &str) {
        let mut words = lock(&self.words);
        if let Some(prev) = words.fragments.last_mut().filter(|line| line.role == role) {
            prev.text.push_str(text);
        } else if !text.trim().is_empty() {
            words.fragments.push(TranscriptLine {
                role,
                text: text.trim_start().into(),
            });
        }
    }
    pub(super) fn handover(&self, entry: &Arc<Entry>) -> Handover {
        let mut words = lock(&self.words);
        let new = std::mem::take(&mut words.fragments);
        words.pending.extend(new);
        let ticket = words.issued;
        words.issued += 1;
        words.tickets.insert(ticket);
        Handover {
            entry: Arc::clone(entry),
            ticket,
            through: words.consumed + words.pending.len(),
        }
    }

    pub(super) fn started(&self, run: &crate::calls::BackendTools) {
        let mut active = lock(&self.active);
        active.push(run.clone());
        self.running.send_replace(active.len());
    }
    pub(super) fn finished(&self, run: &crate::calls::BackendTools) {
        let mut active = lock(&self.active);
        active.retain(|task| !run.same_delegation(task));
        self.running.send_replace(active.len());
    }

    /// Only a delegation whose own call is awaiting disconnection may outlive the session.
    pub(crate) async fn drain_at_end(&self) {
        let mut changed = self.running.subscribe();
        loop {
            changed.borrow_and_update();
            if lock(&self.active)
                .iter()
                .all(crate::calls::BackendTools::caused_end)
            {
                return;
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    pub(crate) async fn drain(&self) {
        let mut count = self.running.subscribe();
        drop(count.wait_for(|n| *n == 0).await);
    }
}

pub(super) struct Handover {
    entry: Arc<Entry>,
    ticket: u64,
    through: usize,
}

impl Handover {
    pub(super) async fn transcript(&self) -> Option<(bool, Vec<TranscriptLine>)> {
        let ledger = &self.entry.delegations;
        let mut next = ledger.next.subscribe();
        drop(next.wait_for(|n| *n == self.ticket).await);
        let (first, mut transcript) = {
            let words = lock(&ledger.words);
            (
                words.consumed == 0,
                words
                    .pending
                    .iter()
                    .take(self.through - words.consumed)
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        };
        for line in &mut transcript {
            line.text = without_mark_copies(line.text.trim());
        }
        (!first
            || transcript
                .iter()
                .any(|line| line.role == TranscriptionRole::User))
        .then_some((first, transcript))
    }
    pub(super) fn delivered(&self) {
        let mut words = lock(&self.entry.delegations.words);
        let count = self.through - words.consumed;
        words.pending.drain(..count);
        words.consumed = self.through;
    }
}

impl Drop for Handover {
    fn drop(&mut self) {
        let ledger = &self.entry.delegations;
        let mut words = lock(&ledger.words);
        words.tickets.remove(&self.ticket);
        ledger
            .next
            .send_replace(words.tickets.first().copied().unwrap_or(words.issued));
    }
}
