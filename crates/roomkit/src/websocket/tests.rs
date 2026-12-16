use super::*;
use crate::{
    Channel, DeliveryStream, StreamItem,
    channels::StreamMessage,
    model::{ChannelBinding, ChannelType, EventSource, Room, RoomContext, TextContent},
};

#[tokio::test(start_paused = true)]
async fn interrupted_send_is_ready_for_the_cut_before_the_socket_timeout()
-> Result<(), ChannelError> {
    let id = ChannelId::new("ws")?;
    let ws = WebSocketChannel::new(id.clone(), WebSocketChannelOptions::default());
    let room = RoomId::new("room")?;
    let context = RoomContext::new(Room::new(room.clone()));
    let binding = ChannelBinding::new(id.clone(), room.clone(), ChannelType::WEBSOCKET);
    let event = RoomEvent::new(
        room.clone(),
        EventSource::new(id, ChannelType::WEBSOCKET),
        TextContent::new(""),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let stream_send_fn: StreamSendFn = Arc::new(move |_, message| {
        let tx = tx.clone();
        Box::pin(async move {
            let hold = matches!(message, StreamMessage::StreamChunk { .. });
            tx.send(message)?;
            if hold {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    });
    ws.register_connection(
        "client",
        Arc::new(|_, _| Box::pin(async { Ok(()) })),
        &room,
        RegisterConnectionOptions {
            stream_send_fn: Some(stream_send_fn),
            organization_id: None,
        },
    )?;
    let stream = DeliveryStream::scripted(vec![Ok(StreamItem::Text("partial".into()))], true);
    let start = tokio::time::Instant::now();
    ws.deliver_stream(stream, event.clone(), binding.clone(), context.clone())
        .await?;
    assert_eq!(tokio::time::Instant::now(), start);
    ws.deliver_cut(event, None, binding, context).await?;
    assert!(matches!(rx.try_recv()?, StreamMessage::StreamStart { .. }));
    assert!(matches!(rx.try_recv()?, StreamMessage::StreamChunk { .. }));
    assert!(matches!(rx.try_recv()?, StreamMessage::StreamEnd { .. }));
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[test]
fn callback_destructors_run_outside_the_registry_lock() -> Result<(), ChannelError> {
    struct Check(std::sync::Weak<Inner>);
    impl Drop for Check {
        fn drop(&mut self) {
            if let Some(inner) = self.0.upgrade() {
                assert!(inner.registry.try_lock().is_ok());
            }
        }
    }
    let ws = WebSocketChannel::new(ChannelId::new("ws")?, WebSocketChannelOptions::default());
    let room = RoomId::new("r")?;
    let register = |org: &str| {
        let check = Check(Arc::downgrade(&ws.0));
        ws.register_connection(
            "client",
            Arc::new(move |_, _| {
                let _guard = &check;
                Box::pin(async { Ok(()) })
            }),
            &room,
            RegisterConnectionOptions {
                organization_id: Some(org.to_owned()),
                stream_send_fn: None,
            },
        )
    };
    register("first")?;
    assert!(register("second").is_err());
    register("first")?;
    ws.unregister_connection("client", UnregisterConnectionOptions::default())?;
    Ok(())
}
