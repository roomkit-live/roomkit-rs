//! Coordinate VAD capture, admission and the first transport write (RFC §12.3.12).
use crate::{clock::Clock, model::EventId, voice::InterruptionConfig};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{sync::watch, time::Instant};

pub(super) struct Unheard {
    clock: Option<Arc<dyn Clock>>,
    minimum: Duration,
    state: watch::Sender<State>,
}

#[derive(Default)]
struct State {
    onset: Option<Instant>,
    generation: u64,
    reply: Option<Reply>,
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
    heard: bool,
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
        self.reply
            .as_ref()
            .is_some_and(|r| !r.heard && (self.onset.is_some() || r.pending != 0 || r.superseded))
    }
}

impl Unheard {
    pub(super) fn new(clock: Option<Arc<dyn Clock>>, config: Option<&InterruptionConfig>) -> Self {
        let ms = config.map_or_else(
            || InterruptionConfig::default().min_speech_ms,
            |c| c.min_speech_ms,
        );
        Self {
            clock,
            minimum: Duration::from_millis(u64::from(ms)),
            state: watch::Sender::default(),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.clock.is_some()
    }

    pub(super) fn register(&self) -> Registration<'_> {
        let mut generation = 0;
        if self.enabled() {
            self.state.send_modify(|s| {
                s.generation = s.generation.wrapping_add(1);
                generation = s.generation;
                s.reply = Some(Reply::default());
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
                let held = onset
                    .zip(s.reply.as_mut())
                    .filter(|(_, r)| !r.heard && !r.superseded);
                s.finals.push_back(held.map(|(start, r)| {
                    r.pending += 1;
                    Resumption {
                        generation: s.generation,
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
            if pending.generation == s.generation
                && let Some(reply) = &mut s.reply
            {
                reply.pending -= 1;
                cancel = admitted && pending.long_enough && !reply.superseded;
                reply.superseded |= cancel;
            }
        });
        cancel
    }

    pub(super) fn concurrent(&self) -> Option<crate::DeliveryHandle> {
        self.state.borrow().reply.as_ref()?.concurrent.clone()
    }

    pub(super) fn held(&self) -> bool {
        self.state.borrow().held()
    }

    pub(super) fn first_audio(&self, input: Option<&EventId>) -> Option<FirstAudio<'_>> {
        let input = input?;
        let s = self.state.borrow();
        let reply = s.reply.as_ref()?;
        (!reply.heard && reply.input.as_ref().is_none_or(|id| id == input)).then(|| FirstAudio {
            owner: self,
            generation: s.generation,
            input: input.clone(),
        })
    }
}

impl Registration<'_> {
    pub(super) fn bind(&self, input: Option<EventId>, concurrent: Option<crate::DeliveryHandle>) {
        self.owner.state.send_modify(|s| {
            if self.generation == s.generation
                && let Some(reply) = &mut s.reply
            {
                if input.is_none() {
                    s.reply = None;
                } else {
                    reply.input = input;
                    reply.concurrent = concurrent;
                }
            }
        });
    }

    pub(super) fn superseded(&self) -> bool {
        let s = self.owner.state.borrow();
        s.generation == self.generation && s.reply.as_ref().is_some_and(|r| r.superseded)
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.owner
            .state
            .send_if_modified(|s| s.generation == self.generation && s.reply.take().is_some());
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
                s.generation == self.generation
                    && s.reply
                        .as_ref()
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
                let held = s.held();
                if self.generation == s.generation
                    && let Some(reply) = &mut s.reply
                {
                    // A fast responder can reach the transport before
                    // process_inbound returns the caller's event id.
                    match reply.input.as_ref() {
                        None => ready = false,
                        Some(id) if id == &self.input => {
                            ready = !held;
                            reply.heard |= ready;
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
