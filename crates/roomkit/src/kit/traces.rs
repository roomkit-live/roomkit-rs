//! A trace may precede the room it announces (§15.6).
use super::Inner;
use crate::{
    ConversationStore,
    model::{ProtocolTrace, RoomId},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

#[derive(Default)]
pub(super) struct Pending(Mutex<HashMap<RoomId, Vec<Arc<ProtocolTrace>>>>);

impl Pending {
    fn claim(&self, room: &RoomId, trace: &Arc<ProtocolTrace>) -> bool {
        let mut rooms = self.lock();
        let Some(queue) = rooms.get_mut(room) else {
            return false;
        };
        let Some(index) = queue.iter().position(|p| Arc::ptr_eq(p, trace)) else {
            return false;
        };
        queue.remove(index);
        if queue.is_empty() {
            rooms.remove(room);
        }
        true
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<RoomId, Vec<Arc<ProtocolTrace>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<S: ConversationStore> Inner<S> {
    pub(super) fn wire_traces(
        self: &Arc<Self>,
        id: crate::model::ChannelId,
        channel: &Arc<dyn crate::channel::DynChannel>,
    ) {
        let kit = Arc::downgrade(self);
        let source = Arc::downgrade(channel);
        channel.trace_handler(Some(Arc::new(move |trace| {
            let (Some(inner), Some(origin)) = (kit.upgrade(), source.upgrade()) else {
                return;
            };
            if trace.channel_id != id
                || !super::read(&inner.channels)
                    .get(&id)
                    .is_some_and(|current| Arc::ptr_eq(current, &origin))
            {
                return;
            }
            let room = trace
                .room_id
                .clone()
                .or_else(|| origin.trace_room(trace.session_id.as_deref()?));
            if let Some(room) = room {
                inner.enqueue_trace(room, trace);
            }
        })));
    }

    // Enqueue before the store read. An attach racing that read can then
    // drain this trace even if this task still sees a missing room.
    pub(super) fn enqueue_trace(self: &Arc<Self>, room: RoomId, trace: ProtocolTrace) {
        if self.tasks.is_closing() {
            return;
        }
        let trace = Arc::new(trace);
        self.pending_traces
            .lock()
            .entry(room.clone())
            .or_default()
            .push(Arc::clone(&trace));
        let inner = Arc::clone(self);
        drop(self.tasks.spawn_observer(async move {
            // Only attachment replays earlier traces. A later message can
            // already see the room before its first binding exists.
            if let Some(context) = inner.observed_context(&room).await
                && inner.pending_traces.claim(&room, &trace)
            {
                inner.observe_trace(Arc::unwrap_or_clone(trace), context);
            }
        }));
    }

    pub(super) async fn flush_traces(self: &Arc<Self>, room: &RoomId) {
        if !self.pending_traces.lock().contains_key(room) {
            return;
        }
        let Some(context) = self.observed_context(room).await else {
            return;
        };
        let traces = self.pending_traces.lock().remove(room).unwrap_or_default();
        for trace in traces {
            self.observe_trace(Arc::unwrap_or_clone(trace), context.clone());
        }
    }
}
