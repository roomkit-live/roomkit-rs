//! Transport-facing operations outside the shared scenario language.
use roomkit::{
    Channel, ChannelError, ConnectWebsocketOptions, DisconnectWebsocketOptions,
    RegisterConnectionOptions, RoomKit, RoomKitOptions, SubscribeWebsocketOptions,
    UnsubscribeWebsocketOptions, WebSocketChannel, WebSocketChannelOptions,
    channels::StreamMessage,
    model::{
        ChannelBinding, ChannelId, ChannelType, EventSource, Room, RoomContext, RoomEvent, RoomId,
        TextContent,
    },
};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn kit_subscriptions_use_the_live_channel_and_scope_each_change() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("ws")?;
    let ws = WebSocketChannel::new(id.clone(), WebSocketChannelOptions::default());
    kit.register_channel(ws.clone())?;
    let organization_id = Some("acme".to_owned());
    let first = kit
        .create_room(roomkit::CreateRoomOptions {
            organization_id: organization_id.clone(),
            ..Default::default()
        })
        .await?
        .id;
    let next = RoomId::new("extra")?;
    kit.connect_websocket(
        &id,
        "socket",
        Arc::new(|_, _| Box::pin(async { Ok(()) })),
        &first,
        ConnectWebsocketOptions {
            organization_id: organization_id.clone(),
            stream_send_fn: Some(Arc::new(|_, _| Box::pin(async { Ok(()) }))),
        },
    )
    .await?;
    assert!(!ws.supports_streaming_delivery_for(&next));
    assert!(
        kit.subscribe_websocket(
            &id,
            "socket",
            &next,
            SubscribeWebsocketOptions {
                organization_id: Some("other".into())
            }
        )
        .is_err()
    );
    assert_eq!(ws.rooms_for("socket"), [first.clone()].into());
    kit.subscribe_websocket(
        &id,
        "socket",
        &next,
        SubscribeWebsocketOptions {
            organization_id: organization_id.clone(),
        },
    )?;
    assert!(ws.supports_streaming_delivery_for(&next));
    kit.unsubscribe_websocket(
        &id,
        "socket",
        &next,
        UnsubscribeWebsocketOptions {
            organization_id: organization_id.clone(),
        },
    )?;
    assert_eq!(ws.rooms_for("socket"), [first].into());
    kit.disconnect_websocket(
        &id,
        "socket",
        DisconnectWebsocketOptions { organization_id },
    )
    .await?;
    assert_eq!(ws.connection_count(), 0);
    assert!(!ws.supports_streaming_delivery());
    kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn slow_socket_times_out_without_blocking_its_peer() -> Result<(), ChannelError> {
    let id = ChannelId::new("ws")?;
    let ws = WebSocketChannel::new(
        id.clone(),
        WebSocketChannelOptions {
            send_timeout: Duration::from_secs(1),
        },
    );
    let room = RoomId::new("meeting")?;
    let context = RoomContext::new(Room::new(room.clone()));
    let binding = ChannelBinding::new(id.clone(), room.clone(), ChannelType::WEBSOCKET);
    let event = RoomEvent::new(
        room.clone(),
        EventSource::new(id, ChannelType::WEBSOCKET),
        TextContent::new("hello"),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    ws.register_connection(
        "a",
        Arc::new(|_, _| Box::pin(std::future::pending())),
        &room,
        RegisterConnectionOptions::default(),
    )?;
    ws.register_connection(
        "b",
        Arc::new(move |_, _| {
            let tx = tx.clone();
            Box::pin(async move {
                tx.send(tokio::time::Instant::now())?;
                Ok(())
            })
        }),
        &room,
        RegisterConnectionOptions::default(),
    )?;
    for attempt in 1..=3 {
        let start = tokio::time::Instant::now();
        ws.deliver(event.clone(), binding.clone(), context.clone())
            .await?;
        assert_eq!(rx.try_recv()?, start);
        assert_eq!(ws.connection_count(), if attempt == 3 { 1 } else { 2 });
    }
    assert_eq!(ws.rooms_for("a").len(), 0);
    assert_eq!(ws.rooms_for("b"), [room].into());
    Ok(())
}

#[test]
fn streaming_callbacks_preserve_the_python_wire_format() -> Result<(), ChannelError> {
    let value = serde_json::json!({"type":"stream_chunk","room_id":"meeting","stream_id":"id","text":"a b","delta":" b"});
    let message: StreamMessage = serde_json::from_value(value.clone())?;
    assert!(matches!(&message,StreamMessage::StreamChunk{delta,..} if delta==" b"));
    assert_eq!(serde_json::to_value(message)?, value);
    Ok(())
}

#[tokio::test]
async fn shutdown_refuses_new_work_and_ignores_teardown() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("ws")?;
    let room = RoomId::new("room")?;
    let ws = WebSocketChannel::new(id.clone(), WebSocketChannelOptions::default());
    ws.register_connection(
        "socket",
        Arc::new(|_, _| Box::pin(async { Ok(()) })),
        &room,
        RegisterConnectionOptions::default(),
    )?;
    kit.register_channel(ws.clone())?;
    kit.close().await?;
    for channel in [id, ChannelId::new("absent")?] {
        assert!(matches!(
            kit.subscribe_websocket(
                &channel,
                "socket",
                &room,
                SubscribeWebsocketOptions::default()
            ),
            Err(roomkit::RoomKitError::KitClosed)
        ));
        kit.unsubscribe_websocket(
            &channel,
            "socket",
            &room,
            UnsubscribeWebsocketOptions::default(),
        )?;
        kit.disconnect_websocket(&channel, "socket", DisconnectWebsocketOptions::default())
            .await?;
    }
    assert_eq!(ws.rooms_for("socket"), [room].into());
    Ok(())
}
