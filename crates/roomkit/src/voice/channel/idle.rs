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
    pub(super) pending_cuts: watch::Sender<usize>,
    next: std::sync::atomic::AtomicU64,
    announcements: watch::Sender<usize>,
    replies: Mutex<()>,
    writer: Mutex<()>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Reply,
    Speech,
    Clip,
}

#[derive(Debug)]
struct Utterance {
    id: u64,
    kind: Kind,
    runtime: tokio::runtime::Handle,
    claimed: std::sync::atomic::AtomicBool,
    interrupted: watch::Sender<bool>,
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

/// A decision belongs to this utterance even when its hook outlives the speaker.
pub(super) struct CallerCut(Arc<Utterance>);

impl CallerCut {
    pub(super) fn runtime(&self) -> tokio::runtime::Handle {
        self.0.runtime.clone()
    }
    pub(super) fn stop(&self) -> bool {
        !*self.0.finished.borrow() && !self.0.interrupted.send_replace(true)
    }
    pub(super) async fn drained(&self) {
        let mut finished = self.0.finished.subscribe();
        drop(finished.wait_for(|done| *done).await);
    }
}
impl Drop for CallerCut {
    fn drop(&mut self) {
        self.stop();
    }
}

pub(super) struct Announcement<'a>(&'a watch::Sender<usize>);

impl Drop for Announcement<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl SessionPlayback {
    pub(super) fn announce(&self) -> Announcement<'_> {
        self.announcements.send_modify(|n| *n += 1);
        Announcement(&self.announcements)
    }

    pub(super) async fn announcements_done(&self) {
        drop(self.announcements.subscribe().wait_for(|n| *n == 0).await);
    }

    async fn claim(&self, kind: Kind) -> Claim<'_> {
        let utterance = Arc::new(Utterance {
            id: self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            kind,
            runtime: tokio::runtime::Handle::current(),
            claimed: std::sync::atomic::AtomicBool::new(false),
            interrupted: watch::Sender::default(),
            finished: watch::Sender::default(),
        });
        let mut owners = self.owner.subscribe();
        let _queue = if kind == Kind::Reply {
            Some(self.replies.lock().await)
        } else {
            None
        };
        loop {
            if self.owner.send_if_modified(|owner| {
                if let Some(previous) = owner {
                    if kind == Kind::Reply && previous.kind != Kind::Clip {
                        return false;
                    }
                    previous.interrupted.send_replace(true);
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

    pub(super) async fn play<F: Future<Output = Result<(), crate::ChannelError>>>(
        &self,
        kind: Kind,
        interrupt: impl AsyncFnOnce(bool),
        audio: impl FnOnce(u64) -> F,
    ) -> Result<(), crate::ChannelError> {
        let claim = self.claim(kind).await;
        let mut cut = claim.utterance.interrupted.subscribe();
        let _writer = tokio::select! {
            biased;
            _ = cut.wait_for(|v| *v) => return Ok(()),
            writer = self.writer.lock() => writer,
        };
        tokio::select! {
            biased;
            _ = cut.wait_for(|v| *v) => {}
            result = audio(claim.utterance.id) => return result,
        }
        interrupt(
            claim
                .utterance
                .claimed
                .load(std::sync::atomic::Ordering::Acquire),
        )
        .await;
        Ok(())
    }

    pub(super) fn is_direct(&self, id: u64) -> bool {
        self.owner
            .borrow()
            .as_ref()
            .is_some_and(|u| u.kind != Kind::Reply && u.id == id)
    }

    pub(super) fn watch_utterance(
        &self,
        id: u64,
    ) -> Option<(tokio::runtime::Handle, watch::Receiver<bool>)> {
        let owner = self.owner.borrow();
        let utterance = owner.as_ref().filter(|u| u.id == id)?;
        Some((utterance.runtime.clone(), utterance.finished.subscribe()))
    }

    pub(super) fn cut_claimed(&self, id: u64) -> bool {
        self.owner
            .borrow()
            .as_ref()
            .is_some_and(|u| u.id == id && u.claimed.load(std::sync::atomic::Ordering::Acquire))
    }

    pub(super) fn claim_cut(&self, id: u64) -> Option<CallerCut> {
        let owner = self.owner.borrow();
        let utterance = owner.as_ref().filter(|u| u.id == id)?;
        if utterance
            .claimed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return None;
        }
        Some(CallerCut(Arc::clone(utterance)))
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
