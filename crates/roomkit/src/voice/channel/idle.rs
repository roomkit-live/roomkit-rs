//! Observe the active speaker writes of one room (RFC §12.2, §22.2).
use super::VoiceChannel;
use crate::{ConversationStore, model::RoomId};
use std::time::Duration;
use tokio::sync::{Mutex, MutexGuard, watch};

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

#[derive(Default)]
pub(super) struct SessionPlayback {
    speaking: Mutex<()>,
    active: watch::Sender<bool>,
}

impl SessionPlayback {
    pub(super) async fn start(&self) -> impl Drop + '_ {
        let speaking = self.speaking.lock().await;
        self.active.send_replace(true);
        Playing {
            _speaking: speaking,
            active: &self.active,
        }
    }

    fn current(&self) -> Option<watch::Receiver<bool>> {
        let mut state = self.active.subscribe();
        let playing = *state.borrow_and_update();
        playing.then_some(state)
    }
}

struct Playing<'a> {
    _speaking: MutexGuard<'a, ()>,
    active: &'a watch::Sender<bool>,
}

impl Drop for Playing<'_> {
    fn drop(&mut self) {
        // Publish completion before the next writer acquires the speaker.
        self.active.send_replace(false);
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Wait for playback already in progress in this room, up to the given timeout.
    /// Returns when those speaker writes finish or are interrupted (RFC §22.2).
    pub async fn wait_playback_done(&self, room_id: &RoomId, options: WaitPlaybackDoneOptions) {
        let active: Vec<_> = self
            .sessions(room_id)
            .iter()
            .filter_map(|b| b.playback.current())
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
