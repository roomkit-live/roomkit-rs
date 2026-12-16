//! Registry mutations are atomic. A send never holds the lock across an await.
use super::{SendFn, StreamSendFn};
use crate::{RoomKitError, model::RoomId};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Identity belongs to the registration, even when a host reuses both callbacks.
pub(super) struct Registration {
    pub id: String,
    pub send: SendFn,
    pub stream: Option<StreamSendFn>,
    pub organization: Option<String>,
}

#[derive(Default)]
struct Entry {
    registered: Option<Arc<Registration>>,
    rooms: BTreeSet<RoomId>,
    failures: u8,
}

#[derive(Default)]
pub(super) struct Registry(BTreeMap<String, Entry>);

impl Registry {
    fn check(&self, id: &str, organization: Option<&str>) -> Result<(), RoomKitError> {
        if let Some(org) = organization
            && self
                .current(id)
                .and_then(|entry| entry.organization.as_deref())
                != Some(org)
        {
            return Err(RoomKitError::Value(format!(
                "No connection {id} for organization {org}"
            )));
        }
        Ok(())
    }

    fn current(&self, id: &str) -> Option<&Arc<Registration>> {
        self.0.get(id)?.registered.as_ref()
    }

    pub(super) fn register(
        &mut self,
        registration: &Arc<Registration>,
        room: &RoomId,
    ) -> Result<Option<Arc<Registration>>, RoomKitError> {
        let id = &registration.id;
        if self.current(id).is_some() {
            self.check(id, registration.organization.as_deref())?;
        }
        let entry = self.0.entry(id.clone()).or_default();
        if entry
            .registered
            .as_ref()
            .and_then(|r| r.organization.as_ref())
            != registration.organization.as_ref()
        {
            entry.rooms.clear();
        }
        let previous = entry.registered.replace(Arc::clone(registration));
        entry.failures = 0;
        entry.rooms.insert(room.clone());
        Ok(previous)
    }

    pub(super) fn unregister(
        &mut self,
        id: &str,
        org: Option<&str>,
    ) -> Result<Option<Arc<Registration>>, RoomKitError> {
        self.check(id, org)?;
        Ok(self.0.remove(id).and_then(|entry| entry.registered))
    }

    pub(super) fn subscribe(
        &mut self,
        id: &str,
        room: &RoomId,
        org: Option<&str>,
    ) -> Result<(), RoomKitError> {
        self.check(id, org)?;
        self.0
            .entry(id.to_owned())
            .or_default()
            .rooms
            .insert(room.clone());
        Ok(())
    }

    pub(super) fn unsubscribe(
        &mut self,
        id: &str,
        room: &RoomId,
        org: Option<&str>,
    ) -> Result<(), RoomKitError> {
        self.check(id, org)?;
        if let Some(entry) = self.0.get_mut(id) {
            entry.rooms.remove(room);
            if entry.rooms.is_empty() && entry.registered.is_none() {
                self.0.remove(id);
            }
        }
        Ok(())
    }

    pub(super) fn rooms(&self, id: &str) -> BTreeSet<RoomId> {
        self.0.get(id).map(|e| e.rooms.clone()).unwrap_or_default()
    }

    pub(super) fn room_count(&self) -> usize {
        self.0
            .values()
            .flat_map(|e| e.rooms.iter())
            .collect::<BTreeSet<_>>()
            .len()
    }
    pub(super) fn count(&self) -> usize {
        self.0.values().filter(|e| e.registered.is_some()).count()
    }

    pub(super) fn streams(&self, room: Option<&RoomId>) -> bool {
        self.0.values().any(|e| {
            room.is_none_or(|r| e.rooms.contains(r))
                && e.registered.as_ref().is_some_and(|r| r.stream.is_some())
        })
    }

    pub(super) fn recipients(&self, room: &RoomId, org: Option<&str>) -> Vec<Arc<Registration>> {
        self.0
            .values()
            .filter(|e| e.rooms.contains(room))
            .filter_map(|e| e.registered.as_ref())
            .filter(|r| r.organization.as_deref().is_none_or(|o| Some(o) == org))
            .cloned()
            .collect()
    }
    pub(super) fn live(&self, r: &Arc<Registration>) -> bool {
        self.current(&r.id)
            .is_some_and(|current| Arc::ptr_eq(current, r))
    }
    pub(super) fn sent(&mut self, r: &Arc<Registration>, success: bool) {
        if !self.live(r) {
            return;
        }
        if let Some(entry) = self.0.get_mut(&r.id) {
            entry.failures = if success {
                0
            } else {
                entry.failures.saturating_add(1)
            };
            if entry.failures >= 3 {
                tracing::warn!("removing WebSocket registration after three failed sends");
                self.0.remove(&r.id);
            }
        }
    }
}
