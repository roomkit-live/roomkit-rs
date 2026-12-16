//! Scope live sockets to the caller's organization before announcing them.
use super::RoomKit;
use crate::{
    ConnectWebsocketOptions, ConversationStore, DisconnectWebsocketOptions, FrameworkEvent,
    RegisterConnectionOptions, RoomKitError, SubscribeOptions, SubscribeWebsocketOptions,
    UnregisterConnectionOptions, UnsubscribeOptions, UnsubscribeWebsocketOptions, WebSocketChannel,
    model::{ChannelId, RoomId},
    websocket::SendFn,
};
use serde_json::json;
use std::any::Any;

impl<S: ConversationStore> RoomKit<S> {
    fn websocket(&self, id: &ChannelId) -> Result<WebSocketChannel, RoomKitError> {
        self.inner
            .channel(id)
            .and_then(|channel| {
                (&*channel as &dyn Any)
                    .downcast_ref::<WebSocketChannel>()
                    .cloned()
            })
            .ok_or_else(|| RoomKitError::ChannelNotRegistered {
                channel_id: id.clone(),
                message: format!("Channel {id} is not a registered WebSocket channel"),
            })
    }

    /// Register the host's socket and announce its connection to the room (§8.2).
    ///
    /// # Errors
    /// The channel must be a registered WebSocket channel. A scoped registration
    /// must own both the room and any current registration of this connection id.
    pub async fn connect_websocket(
        &self,
        channel_id: &ChannelId,
        connection_id: &str,
        send_fn: SendFn,
        room_id: &RoomId,
        options: ConnectWebsocketOptions,
    ) -> Result<(), RoomKitError> {
        self.inner.open()?;
        self.inner.subscribed().await;
        self.inner.open()?;
        let channel = self.websocket(channel_id)?;
        self.reached(room_id, options.organization_id.as_deref())
            .await?;
        self.inner.open()?;
        channel.register_connection(
            connection_id,
            send_fn,
            room_id,
            RegisterConnectionOptions {
                organization_id: options.organization_id,
                stream_send_fn: options.stream_send_fn,
            },
        )?;
        self.socket_event(channel_id, connection_id, Some(room_id))
            .await;
        Ok(())
    }

    /// Subscribe an existing socket to one more room. Delivery checks its organization.
    ///
    /// # Errors
    /// The WebSocket channel must exist and the caller must own the connection when scoped.
    pub fn subscribe_websocket(
        &self,
        channel_id: &ChannelId,
        connection_id: &str,
        room_id: &RoomId,
        options: SubscribeWebsocketOptions,
    ) -> Result<(), RoomKitError> {
        self.inner.open()?;
        self.websocket(channel_id)?.subscribe(
            connection_id,
            room_id,
            SubscribeOptions {
                organization_id: options.organization_id,
            },
        )
    }

    /// Remove one room from a socket.
    ///
    /// # Errors
    /// The WebSocket channel must exist and the caller must own the socket.
    /// During shutdown, unsubscribing has no effect.
    pub fn unsubscribe_websocket(
        &self,
        channel_id: &ChannelId,
        connection_id: &str,
        room_id: &RoomId,
        options: UnsubscribeWebsocketOptions,
    ) -> Result<(), RoomKitError> {
        if self.inner.open().is_err() {
            return Ok(());
        }
        self.websocket(channel_id)?.unsubscribe(
            connection_id,
            room_id,
            UnsubscribeOptions {
                organization_id: options.organization_id,
            },
        )
    }

    /// Forget the connection and announce its disconnection, even if the channel left.
    ///
    /// # Errors
    /// On a registered socket channel, a scoped caller must own the connection.
    pub async fn disconnect_websocket(
        &self,
        channel_id: &ChannelId,
        connection_id: &str,
        options: DisconnectWebsocketOptions,
    ) -> Result<(), RoomKitError> {
        if self.inner.open().is_err() {
            return Ok(());
        }
        if let Ok(channel) = self.websocket(channel_id) {
            channel.unregister_connection(
                connection_id,
                UnregisterConnectionOptions {
                    organization_id: options.organization_id,
                },
            )?;
        }
        self.socket_event(channel_id, connection_id, None).await;
        Ok(())
    }

    async fn socket_event(&self, id: &ChannelId, connection: &str, room: Option<&RoomId>) {
        let mut event = FrameworkEvent::new(if room.is_some() {
            "channel_connected"
        } else {
            "channel_disconnected"
        });
        event.channel_id = Some(id.clone());
        event.timestamp = self.inner.environment.now();
        event.data.insert("connection_id".into(), json!(connection));
        if let Some(room) = room {
            event.room_id = Some(room.clone());
            event.data.insert("room_id".into(), json!(room));
        }
        if let Some(handled) = self.inner.events.emit(&self.inner.tasks, event) {
            handled.wait().await;
        }
    }
}
