//! Stop a session's calls and drain the handlers that initiated their own teardown.
use super::{Arc, ENDED, Entry, Inner, Ordering, Weak, lock};
const CLOSE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl Inner {
    pub(crate) fn mark_closing_handler(&self) {
        let entries = {
            let sessions = lock(&self.sessions);
            sessions
                .entries
                .iter()
                .cloned()
                .chain(sessions.late_calls.values().filter_map(Weak::upgrade))
                .collect::<Vec<_>>()
        };
        for entry in entries {
            for call in &lock(&entry.calls).running {
                call.mark_closing_handler();
            }
        }
    }

    pub(crate) fn cut_session_calls(&self, entry: &Entry) {
        let mut book = lock(&entry.calls);
        book.owners.clear();
        book.answer_started();
        for call in &book.running {
            if call.is_caller() || *call.joining_close.borrow() {
                if !call.spared.swap(true, Ordering::AcqRel) {
                    let mut spared = lock(&self.spared);
                    spared.retain(|call| call.strong_count() != 0);
                    spared.push(Arc::downgrade(call));
                }
            } else if !call.spared.load(Ordering::Acquire) {
                call.cut(ENDED);
            }
        }
    }

    pub(crate) async fn join_interrupted(&self, entry: &Entry) {
        let calls = lock(&entry.calls).running.clone();
        let _ = tokio::time::timeout(CLOSE_WAIT, async {
            for call in calls {
                if !call.spared.load(Ordering::Acquire) {
                    call.wait().await;
                }
            }
        })
        .await;
    }

    pub(crate) async fn settle_spared(&self) {
        let calls: Vec<_> = lock(&self.spared)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let wait = || async {
            for call in &calls {
                call.wait_at_close().await;
            }
        };
        if tokio::time::timeout(CLOSE_WAIT, wait()).await.is_err() {
            for call in &calls {
                if !call.is_caller() && !*call.joining_close.borrow() {
                    call.cut(ENDED);
                }
            }
            let _ = tokio::time::timeout(CLOSE_WAIT, wait()).await;
        }
    }

    pub(crate) async fn drain_spared(&self, session_id: &str) {
        let calls: Vec<_> = lock(&self.spared)
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|call| call.session_id == session_id && !call.is_caller())
            .collect();
        for call in calls {
            call.wait().await;
        }
    }
}
