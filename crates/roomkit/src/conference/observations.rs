//! A publication or roster read may outlive the source it describes.
//! Remember only the changes that raced a still-running read.
use super::{ConferenceTrack, TrackKind};
use crate::model::ParticipantId;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError, Weak},
};

#[derive(Default)]
pub(super) struct Observations(Vec<Weak<Mutex<Changes>>>);

#[derive(Clone, Default)]
pub(super) struct Snapshot(Arc<Mutex<Changes>>);

#[derive(Default)]
struct Changes {
    revoked: bool,
    departed: BTreeSet<ParticipantId>,
    removed: BTreeSet<String>,
    muted: BTreeMap<String, (ParticipantId, TrackKind, bool)>,
}

impl Observations {
    pub(super) fn start(&mut self) -> Snapshot {
        self.0.retain(|weak| weak.strong_count() > 0);
        let snapshot = Snapshot::default();
        self.0.push(Arc::downgrade(&snapshot.0));
        snapshot
    }
    fn update(&mut self, f: impl Fn(&mut Changes)) {
        self.0.retain(|weak| {
            let Some(active) = weak.upgrade() else {
                return false;
            };
            f(&mut active.lock().unwrap_or_else(PoisonError::into_inner));
            true
        });
    }
    pub(super) fn revoke(&mut self) {
        self.update(|s| s.revoked = true);
        self.0.clear();
    }
    pub(super) fn left(&mut self, id: &ParticipantId) {
        self.update(|s| {
            s.departed.insert(id.clone());
        });
    }
    pub(super) fn removed(&mut self, id: &str) {
        self.update(|s| {
            s.removed.insert(id.to_owned());
        });
    }
    pub(super) fn mute(&mut self, track: &ConferenceTrack, muted: bool) {
        self.update(|s| {
            s.muted.insert(
                track.id.clone(),
                (track.participant_id.clone(), track.kind, muted),
            );
        });
    }
}

impl Snapshot {
    /// A missing value means the subscription is no longer authorized.
    pub(super) fn muted(&self, track: &ConferenceTrack) -> Option<bool> {
        if track.kind == TrackKind::Audio {
            return Some(track.muted);
        }
        let s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if s.revoked || s.departed.contains(&track.participant_id) || s.removed.contains(&track.id)
        {
            return None;
        }
        Some(match s.muted.get(&track.id) {
            Some((id, kind, muted)) if *id == track.participant_id && *kind == track.kind => *muted,
            _ => track.muted,
        })
    }
}
