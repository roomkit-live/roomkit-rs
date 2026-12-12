//! Coordinate VAD capture, admission and the first transport write (RFC §12.3.12).
use crate::{clock::Clock, model::EventId, voice::InterruptionConfig};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

pub(super) struct Unheard {
    working: std::sync::atomic::AtomicUsize,
    clock: Option<Arc<dyn Clock>>,
    minimum: Duration,
    state: watch::Sender<State>,
}

#[derive(Default)]
struct State {
    onset: Option<Instant>,
    generation: u64,
    // Disabled interruptions and speaker attribution allow multiple deliveries.
    // Keep each until its own first write, even when a short turn routes next.
    replies: BTreeMap<u64, Reply>,
    // Local recognition issues exactly one final per submitted segment, in
    // order, including failures. The next onset may precede that final.
    finals: VecDeque<Option<Resumption>>,
}

#[derive(Default)]
struct Reply {
    input: Option<EventId>,
    // When audible replies may run concurrently, the duplex loop is not
    // waiting on one particular handle. Keep the pending one here.
    concurrent: Option<crate::DeliveryHandle>,
    pending: usize,
    superseded: bool,
}

pub(super) struct Resumption {
    generation: u64,
    long_enough: bool,
}

pub(super) struct Registration<'a> {
    owner: &'a Unheard,
    generation: u64,
}

impl State {
    fn held(&self) -> bool {
        !self.replies.is_empty()
            && (self.onset.is_some()
                || self
                    .replies
                    .values()
                    .any(|r| r.pending != 0 || r.superseded))
    }
}

impl Unheard {
    pub(super) fn new(clock: Option<Arc<dyn Clock>>, config: Option<&InterruptionConfig>) -> Self {
        let ms = config.map_or_else(
            || InterruptionConfig::default().min_speech_ms,
            |c| c.min_speech_ms,
        );
        Self {
            working: std::sync::atomic::AtomicUsize::new(0),
            clock,
            minimum: Duration::from_millis(u64::from(ms)),
            state: watch::Sender::default(),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.clock.is_some()
    }

    pub(super) fn working(&self) -> bool {
        self.working.load(std::sync::atomic::Ordering::Acquire) > 0
    }
    pub(super) fn register(&self) -> Registration<'_> {
        self.working
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let mut generation = 0;
        if self.enabled() {
            self.state.send_modify(|s| {
                s.generation = s.generation.wrapping_add(1);
                generation = s.generation;
                s.replies.insert(generation, Reply::default());
            });
        }
        Registration {
            owner: self,
            generation,
        }
    }

    pub(super) fn start(&self, audible: bool) {
        if let Some(clock) = &self.clock {
            self.state.send_modify(|s| {
                s.onset = (!audible).then(|| clock.now());
            });
        }
    }

    pub(super) fn end(&self, transcribing: bool) {
        let Some(clock) = &self.clock else { return };
        self.state.send_modify(|s| {
            let onset = s.onset.take();
            if transcribing {
                // Speech holds every pending write, but continues the latest turn.
                let held = onset
                    .zip(s.replies.iter_mut().next_back())
                    .filter(|(_, (_, r))| !r.superseded);
                s.finals.push_back(held.map(|(start, (&generation, r))| {
                    r.pending += 1;
                    Resumption {
                        generation,
                        long_enough: clock.now().saturating_duration_since(start) >= self.minimum,
                    }
                }));
            }
        });
    }

    pub(super) fn next_final(&self) -> Option<Resumption> {
        let mut pending = None;
        if self.enabled() {
            self.state
                .send_modify(|s| pending = s.finals.pop_front().flatten());
        }
        pending
    }

    pub(super) fn resolve(&self, pending: &Resumption, admitted: bool) -> bool {
        let mut cancel = false;
        self.state.send_modify(|s| {
            if let Some(reply) = s.replies.get_mut(&pending.generation) {
                reply.pending -= 1;
                cancel = admitted && pending.long_enough && !reply.superseded;
                reply.superseded |= cancel;
            }
        });
        cancel
    }

    pub(super) fn concurrent(&self, pending: &Resumption) -> Option<crate::DeliveryHandle> {
        self.state
            .borrow()
            .replies
            .get(&pending.generation)?
            .concurrent
            .clone()
    }

    pub(super) fn held(&self) -> bool {
        self.state.borrow().held()
    }

    pub(super) fn first_audio(&self, input: Option<&EventId>) -> Option<FirstAudio<'_>> {
        let input = input?;
        let s = self.state.borrow();
        let (&generation, _) = s
            .replies
            .iter()
            .find(|(_, reply)| reply.input.as_ref() == Some(input))
            .or_else(|| {
                s.replies
                    .last_key_value()
                    .filter(|(_, reply)| reply.input.is_none())
            })?;
        Some(FirstAudio {
            owner: self,
            generation,
            input: input.clone(),
        })
    }
}

impl Registration<'_> {
    pub(super) fn bind(&self, input: Option<EventId>, concurrent: Option<crate::DeliveryHandle>) {
        self.owner.state.send_modify(|s| {
            if input.is_none() {
                s.replies.remove(&self.generation);
            } else if let Some(reply) = s.replies.get_mut(&self.generation) {
                reply.input = input;
                reply.concurrent = concurrent;
            }
        });
    }

    pub(super) fn superseded(&self) -> bool {
        let s = self.owner.state.borrow();
        s.replies
            .get(&self.generation)
            .is_some_and(|r| r.superseded)
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.owner
            .working
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.owner
            .state
            .send_if_modified(|s| s.replies.remove(&self.generation).is_some());
    }
}

#[derive(Clone)]
pub(super) struct FirstAudio<'a> {
    owner: &'a Unheard,
    generation: u64,
    input: EventId,
}

impl FirstAudio<'_> {
    pub(super) async fn cancelled(&self) {
        let mut rx = self.owner.state.subscribe();
        drop(
            rx.wait_for(|s| {
                s.replies
                    .get(&self.generation)
                    .is_some_and(|r| r.superseded && r.input.as_ref() == Some(&self.input))
            })
            .await,
        );
    }

    // Check the hold and commit the first write under the same lock as VAD
    // onset. A superseded stream stays parked until its delivery is dropped.
    pub(super) async fn admit(&self) {
        let mut changed = self.owner.state.subscribe();
        loop {
            let mut ready = true;
            self.owner.state.send_if_modified(|s| {
                if let Some(reply) = s.replies.get(&self.generation) {
                    // A fast responder can reach the transport before
                    // process_inbound returns the caller's event id.
                    match reply.input.as_ref() {
                        None => ready = false,
                        Some(id) if id == &self.input => {
                            ready = !s.held();
                            if ready {
                                s.replies.remove(&self.generation);
                            }
                        }
                        Some(_) => {}
                    }
                }
                false
            });
            if ready || changed.changed().await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
