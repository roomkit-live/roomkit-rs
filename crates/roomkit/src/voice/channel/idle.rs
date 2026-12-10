//! Observe the active speaker writes of one room (RFC §12.2, §22.2).
use super::VoiceChannel;
use crate::{ConversationStore, model::RoomId};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, watch};

/// Settings for [`VoiceChannel::wait_playback_done`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitPlaybackDoneOptions {
    /// Maximum time to wait for the room's current playback. Defaults to 15 seconds.
    pub timeout: Duration,
}

impl Default for WaitPlaybackDoneOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
        }
    }
}

/// Each session has one speaker. Replies queue in order, while direct speech
/// reserves the next write immediately and interrupts the previous owner.
#[derive(Default, Debug)]
pub(in crate::voice) struct SessionPlayback {
    owner: watch::Sender<Option<Arc<Utterance>>>,
    next: std::sync::atomic::AtomicU64,
    replies: Mutex<()>,
    writer: Mutex<()>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum StopReason {
    Replaced,
    Caller,
}

#[derive(Default, Debug)]
struct Utterance {
    id: u64,
    direct: bool,
    interrupted: watch::Sender<Option<StopReason>>,
    finished: watch::Sender<bool>,
}

struct Claim<'a> {
    floor: &'a SessionPlayback,
    utterance: Arc<Utterance>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.floor.owner.send_if_modified(|owner| {
            if owner
                .as_ref()
                .is_some_and(|u| Arc::ptr_eq(u, &self.utterance))
            {
                *owner = None;
                return true;
            }
            false
        });
        self.utterance.finished.send_replace(true);
    }
}

impl Utterance {
    fn interrupt(&self, reason: StopReason) -> bool {
        self.interrupted.send_if_modified(|cut| {
            if cut.is_some() {
                return false;
            }
            *cut = Some(reason);
            true
        })
    }
}

impl SessionPlayback {
    async fn claim(&self, direct: bool) -> Claim<'_> {
        let utterance = Arc::new(Utterance {
            id: self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            direct,
            ..Default::default()
        });
        let mut owners = self.owner.subscribe();
        let _queue = if direct {
            None
        } else {
            Some(self.replies.lock().await)
        };
        loop {
            if self.owner.send_if_modified(|owner| {
                if let Some(previous) = owner {
                    if !direct {
                        return false;
                    }
                    previous.interrupt(StopReason::Replaced);
                }
                *owner = Some(Arc::clone(&utterance));
                true
            }) {
                return Claim {
                    floor: self,
                    utterance,
                };
            }
            let _ = owners.changed().await;
        }
    }

    pub(super) async fn play<T>(
        &self,
        direct: bool,
        interrupt: impl FnOnce(StopReason) -> T,
        audio: impl Future<Output = Result<(), crate::ChannelError>>,
    ) -> Result<Option<T>, crate::ChannelError> {
        let claim = self.claim(direct).await;
        let mut cut = claim.utterance.interrupted.subscribe();
        let _writer = tokio::select! {
            biased;
            _ = cut.wait_for(Option::is_some) => return Ok(None),
            writer = self.writer.lock() => writer,
        };
        tokio::select! {
            biased;
            reason = cut.wait_for(Option::is_some) => {
                Ok(reason?.map(interrupt))
            }
            result = audio => result.map(|()| None),
        }
    }

    pub(super) fn interrupt_direct(&self) -> bool {
        self.owner
            .borrow()
            .as_ref()
            .is_some_and(|u| u.direct && u.interrupt(StopReason::Caller))
    }

    pub(super) fn id(&self) -> Option<u64> {
        self.owner.borrow().as_ref().map(|u| u.id)
    }

    pub(super) fn active(&self) -> bool {
        self.owner.borrow().is_some()
    }

    fn current(&self) -> Option<watch::Receiver<bool>> {
        self.owner.borrow().as_ref().map(|u| u.finished.subscribe())
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Wait for playback already in progress in this room, up to the given timeout.
    /// Returns when those speaker writes finish or are interrupted (RFC §22.2).
    pub async fn wait_playback_done(&self, room_id: &RoomId, options: WaitPlaybackDoneOptions) {
        let active: Vec<_> = self
            .sessions(room_id)
            .iter()
            .filter_map(|b| b.session.playback.current())
            .collect();
        if active.is_empty() {
            return;
        }
        // Wait for each snapshot's next transition, even if a later reply starts immediately.
        let finished = futures_util::future::join_all(
            active
                .into_iter()
                .map(|mut state| async move { state.changed().await }),
        );
        if tokio::time::timeout(options.timeout, finished)
            .await
            .is_err()
        {
            tracing::warn!(%room_id, timeout = ?options.timeout, "Voice playback timeout");
        }
    }
}
