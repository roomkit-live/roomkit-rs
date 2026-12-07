//! Admit the recording and generated reference only when returning a chunk to its transport.
use super::{AudioFrame, OutputStream, Recording};
use std::sync::{Arc, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub(super) enum Handoff {
    Recording(Arc<Recording>, Option<Weak<OutputStream>>),
    Reference(Weak<OutputStream>, Arc<Semaphore>),
    None,
}

impl Handoff {
    pub(super) fn new(
        recording: Option<&Arc<Recording>>,
        output: Option<&Arc<OutputStream>>,
    ) -> Self {
        let route = output.and_then(|stream| {
            Some((
                Arc::downgrade(stream),
                stream.active.reference_slot.as_ref()?,
            ))
        });
        match (recording, route) {
            (Some(recorder), route) => {
                Self::Recording(Arc::clone(recorder), route.map(|(stream, _)| stream))
            }
            (None, Some((stream, slot))) => Self::Reference(stream, Arc::clone(slot)),
            (None, None) => Self::None,
        }
    }
    pub(super) async fn reserve(&self) -> Option<OwnedSemaphorePermit> {
        match self {
            Self::Recording(recorder, _) => recorder.reserve_output().await,
            Self::Reference(_, slot) => Arc::clone(slot).acquire_owned().await.ok(),
            Self::None => None,
        }
    }
    pub(super) fn submit(self, frame: AudioFrame, permit: Option<OwnedSemaphorePermit>) {
        let Some(permit) = permit else { return };
        match self {
            Self::Recording(recorder, reference) => recorder.handoff(frame, permit, reference),
            Self::Reference(stream, _) => {
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    if let Some(stream) = stream.upgrade() {
                        stream.feed_reference(&frame, false);
                    }
                });
            }
            Self::None => {}
        }
    }
}
