//! Track reports received after their session was removed from the channel.
use super::{Arc, Entry, Inner, VoiceSession, lock};
use std::sync::Weak;

// Late callbacks share a call book only for the lifetime of their work.
impl Drop for Entry {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            let mut sessions = lock(&owner.sessions);
            if sessions
                .late_calls
                .get(&self.session.id)
                .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
            {
                sessions.late_calls.remove(&self.session.id);
            }
        }
    }
}

impl Inner {
    pub(super) fn retire_session(&self, entry: &Arc<Entry>) {
        let mut sessions = lock(&self.sessions);
        // A call can enter during the last disconnect callback and outlive
        // it. Later callbacks must use its book and its microphone hold.
        sessions
            .late_calls
            .insert(entry.session.id.clone(), Arc::downgrade(entry));
        sessions.entries.retain(|other| !Arc::ptr_eq(other, entry));
    }
    pub(crate) fn late_calls(self: &Arc<Self>, session: &Arc<VoiceSession>) -> Arc<Entry> {
        let mut sessions = lock(&self.sessions);
        if let Some(entry) = sessions.late_calls.get(&session.id).and_then(Weak::upgrade) {
            return entry;
        }
        let entry = Entry::new(Arc::clone(session), false, Arc::downgrade(self));
        sessions
            .late_calls
            .insert(session.id.clone(), Arc::downgrade(&entry));
        entry
    }

    pub(super) async fn settle_late_calls(&self) {
        let late: Vec<_> = lock(&self.sessions)
            .late_calls
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for entry in late {
            self.cut_session_calls(&entry);
            self.join_interrupted(&entry).await;
        }
    }

    pub(crate) async fn drain_late_calls(&self, session: &VoiceSession) {
        let late = lock(&self.sessions)
            .late_calls
            .get(&session.id)
            .and_then(Weak::upgrade);
        if let Some(entry) = late {
            let mut tasks = lock(&entry.calls).tasks();
            drop(tasks.wait_for(|count| *count == 0).await);
        }
    }
}
