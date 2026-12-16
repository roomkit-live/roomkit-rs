//! Transport-independent WebSocket channel (RFC Appendix A.8).
//! The host accepts sockets, creates a fresh connection id per socket and
//! supplies the callbacks. Clients must never choose a connection id.
mod delivery;
pub(crate) mod messages;
mod options;
mod registry;
#[cfg(test)]
mod tests;
use crate::{
    ChannelError, ChannelTraces, RoomKitError, SubscribeOptions, UnregisterConnectionOptions,
    UnsubscribeOptions,
    model::{ChannelId, EventId, RoomEvent, RoomId},
};
use futures_util::future::BoxFuture;
pub use options::{ConnectWebsocketOptions, RegisterConnectionOptions, WebSocketChannelOptions};
use registry::{Registration, Registry};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

type ResultFuture = BoxFuture<'static, Result<(), ChannelError>>;
pub(crate) type SendFn = Arc<dyn Fn(String, RoomEvent) -> ResultFuture + Send + Sync>;
pub(crate) type StreamSendFn =
    Arc<dyn Fn(String, crate::channels::StreamMessage) -> ResultFuture + Send + Sync>;

struct Inner {
    id: ChannelId,
    timeout: Duration,
    registry: Mutex<Registry>,
    traces: ChannelTraces,
    cuts: Mutex<HashMap<EventId, delivery::Stream>>,
}

/// A shared registry of application-owned WebSocket connections.
/// Registering a clone in the kit keeps the original handle live.
#[derive(Clone)]
pub struct WebSocketChannel(Arc<Inner>);

impl std::fmt::Debug for WebSocketChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketChannel")
            .field("channel_id", &self.0.id)
            .field("connection_count", &self.connection_count())
            .finish_non_exhaustive()
    }
}

impl WebSocketChannel {
    /// An empty transport with a per-send deadline.
    #[must_use]
    pub fn new(channel_id: ChannelId, options: WebSocketChannelOptions) -> Self {
        Self(Arc::new(Inner {
            id: channel_id,
            timeout: options.send_timeout,
            registry: Mutex::default(),
            traces: ChannelTraces::default(),
            cuts: Mutex::default(),
        }))
    }
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.0
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Register a host-generated id and subscribe to an initial room.
    /// Replacing a socket revokes all outstanding stream sends to its old registration.
    ///
    /// # Errors
    /// A scoped caller cannot replace an id outside its organization.
    pub fn register_connection(
        &self,
        connection_id: &str,
        send_fn: SendFn,
        room_id: &RoomId,
        options: RegisterConnectionOptions,
    ) -> Result<(), RoomKitError> {
        let registration = Arc::new(Registration {
            id: connection_id.to_owned(),
            send: send_fn,
            stream: options.stream_send_fn,
            organization: options.organization_id,
        });
        // Callback destructors may call back into the channel. Drop both
        // replaced and refused registrations outside the registry lock.
        let previous = self.registry().register(&registration, room_id)?;
        drop(previous);
        Ok(())
    }

    /// Also send a room's events to this connection.
    ///
    /// # Errors
    /// A scoped caller must own the registration.
    pub fn subscribe(
        &self,
        connection_id: &str,
        room_id: &RoomId,
        options: SubscribeOptions,
    ) -> Result<(), RoomKitError> {
        let SubscribeOptions { organization_id } = options;
        self.registry()
            .subscribe(connection_id, room_id, organization_id.as_deref())
    }

    /// Stop sending a room's events to this connection.
    ///
    /// # Errors
    /// A scoped caller must own the registration.
    pub fn unsubscribe(
        &self,
        connection_id: &str,
        room_id: &RoomId,
        options: UnsubscribeOptions,
    ) -> Result<(), RoomKitError> {
        let UnsubscribeOptions { organization_id } = options;
        self.registry()
            .unsubscribe(connection_id, room_id, organization_id.as_deref())
    }

    /// Forget both the connection and all of its subscriptions.
    ///
    /// # Errors
    /// A scoped caller must own the registration.
    pub fn unregister_connection(
        &self,
        connection_id: &str,
        options: UnregisterConnectionOptions,
    ) -> Result<(), RoomKitError> {
        let UnregisterConnectionOptions { organization_id } = options;
        let previous = self
            .registry()
            .unregister(connection_id, organization_id.as_deref())?;
        drop(previous);
        Ok(())
    }

    /// Snapshot of a socket's subscriptions.
    #[must_use]
    pub fn rooms_for(&self, connection_id: &str) -> BTreeSet<RoomId> {
        self.registry().rooms(connection_id)
    }

    /// Number of live registrations.
    #[must_use]
    pub fn connection_count(&self) -> usize {
        self.registry().count()
    }
}
