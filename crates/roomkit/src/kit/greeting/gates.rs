//! Intelligence deliveries wait for the room's active voice greetings (RFC §19.1).
use crate::model::RoomId;
use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Default)]
pub(crate) struct GreetingGates(Mutex<HashMap<RoomId, Gate>>);

struct Gate {
    count: usize,
    release: watch::Sender<()>,
}

pub(super) struct Greeting<'a> {
    gates: &'a GreetingGates,
    room: &'a RoomId,
    release: watch::Receiver<()>,
}

impl GreetingGates {
    pub(super) fn enter<'a>(&'a self, room: &'a RoomId) -> Greeting<'a> {
        let mut gates = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let gate = gates.entry(room.clone()).or_insert_with(|| Gate {
            count: 0,
            release: watch::Sender::new(()),
        });
        gate.count += 1;
        Greeting {
            gates: self,
            room,
            release: gate.release.subscribe(),
        }
    }

    pub(crate) async fn wait_on(&self, room: &RoomId, clock: &dyn crate::clock::Clock) {
        let release = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(room)
            .map(|gate| gate.release.subscribe());
        if let Some(mut release) = release {
            tokio::select! {
                biased;
                _=release.changed()=>{},
                ()=clock.sleep(Duration::from_secs(30))=>{
                    tracing::warn!(%room,"voice greeting timed out");
                    self.finish(room,&release,true);
                }
            }
        }
    }
    #[cfg(test)]
    async fn wait(&self, room: &RoomId) {
        self.wait_on(room, &crate::clock::TokioClock).await;
    }

    pub(crate) fn close(&self) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn finish(&self, room: &RoomId, release: &watch::Receiver<()>, force: bool) {
        let mut gates = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(gate) = gates.get_mut(room)
            && release.same_channel(&gate.release.subscribe())
        {
            gate.count -= 1;
            if force || gate.count == 0 {
                gates.remove(room);
            }
        }
    }
}

impl Greeting<'_> {
    pub(super) fn failed(&self) {
        self.gates.finish(self.room, &self.release, true);
    }
}

impl Drop for Greeting<'_> {
    fn drop(&mut self) {
        self.gates.finish(self.room, &self.release, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    #[tokio::test(start_paused = true)]
    async fn concurrent_greetings_release_together_and_old_guards_cannot_release_a_new_greeting() {
        let gates = GreetingGates::default();
        let room = RoomId::new("room").unwrap_or_else(|e| panic!("{e}"));
        let a = gates.enter(&room);
        let b = gates.enter(&room);
        drop(a);
        assert!(gates.wait(&room).now_or_never().is_none());
        b.failed();
        assert!(gates.wait(&room).now_or_never().is_some());
        let active = gates.enter(&room);
        drop(b);
        assert!(gates.wait(&room).now_or_never().is_none());
        gates.wait(&room).await; // Tokio advances to the same bound as a live delivery.
        let new = gates.enter(&room);
        drop(active);
        assert!(gates.wait(&room).now_or_never().is_none());
        gates.close();
        assert!(gates.wait(&room).now_or_never().is_some());
        drop(new);
    }
}
