//! Protocol observation is local to one transport, including its clones.
use roomkit::{
    Channel, OnTraceOptions, TransportChannel, TransportChannelOptions,
    model::{ChannelId, ChannelType, EventDirection, ProtocolTrace, TraceData},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[test]
fn only_the_emitting_instance_calls_its_observers() -> Result<(), roomkit::ChannelError> {
    let id = ChannelId::new("wire")?;
    let make = || {
        TransportChannel::new(
            id.clone(),
            ChannelType::WEBSOCKET,
            TransportChannelOptions::default(),
        )
    };
    let first = make();
    let second = make();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    first.on_trace(
        move |mut trace| {
            trace.raw = None;
            seen.fetch_add(1, Ordering::SeqCst);
            None
        },
        OnTraceOptions {
            protocols: Some(vec![]),
        },
    );
    assert!(first.trace_enabled());
    assert!(!second.trace_enabled());
    let mut trace = ProtocolTrace::new(id, EventDirection::Inbound, "ws", "private");
    trace.raw = Some(TraceData::Text("secret".to_owned()));
    assert!(!format!("{trace:?}").contains("secret"));
    second.emit_trace(trace.clone());
    first.clone().emit_trace(trace.clone());
    assert!(trace.raw.is_some());
    assert_eq!(count.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn a_transport_thread_can_emit_to_async_observers() -> Result<(), roomkit::ChannelError> {
    let kit = roomkit::RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("wire")?;
    let channel = TransportChannel::new(
        id.clone(),
        ChannelType::WEBSOCKET,
        TransportChannelOptions::default(),
    );
    kit.register_channel(channel.clone())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let (room_tx, mut room_rx) = tokio::sync::mpsc::unbounded_channel();
        kit.hook(
            roomkit::HookTrigger::OnProtocolTrace,
            move |trace: ProtocolTrace, _| {
                drop(room_tx.send(trace.summary));
                std::future::ready(Ok(roomkit::model::HookResult::allow(
                    roomkit::model::hook::AllowOptions::default(),
                )))
            },
            roomkit::HookOptions {
                execution: roomkit::HookExecution::Async,
                ..Default::default()
            },
        )?;
        let room = kit
            .create_room(roomkit::CreateRoomOptions::default())
            .await?
            .id;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        channel.on_trace(
            move |trace| {
                let tx = tx.clone();
                Some(Box::pin(async move {
                    drop(tx.send(trace.summary));
                }))
            },
            OnTraceOptions::default(),
        );
        // A later observer on a short-lived runtime cannot redirect earlier observers.
        let other = channel.clone();
        std::thread::spawn(move || -> Result<(), std::io::Error> {
            let runtime = tokio::runtime::Builder::new_current_thread().build()?;
            let _guard = runtime.enter();
            other.on_trace(|_| None, OnTraceOptions::default());
            Ok(())
        })
        .join()
        .map_err(|_| "observer registration panicked")??;
        let mut trace = ProtocolTrace::new(id, EventDirection::Inbound, "ws", "ready");
        trace.room_id = Some(room);
        std::thread::spawn(move || channel.emit_trace(trace))
            .join()
            .map_err(|_| "trace panicked")?;
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await?
                .as_deref(),
            Some("ready")
        );
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), room_rx.recv())
                .await?
                .as_deref(),
            Some("ready")
        );
        kit.close().await?;
        Ok(())
    })
}

#[tokio::test]
async fn a_new_trace_does_not_release_a_buffered_trace_before_attachment()
-> Result<(), roomkit::ChannelError> {
    use roomkit::{HookExecution, HookOptions, HookTrigger, testing::idle};
    let kit = roomkit::RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("wire")?;
    let channel = TransportChannel::new(
        id.clone(),
        ChannelType::WEBSOCKET,
        TransportChannelOptions::default(),
    );
    kit.register_channel(channel.clone())?;
    let room = roomkit::model::RoomId::new("later")?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnProtocolTrace,
        move |trace: ProtocolTrace, _| {
            drop(tx.send(trace.summary));
            std::future::ready(Ok(roomkit::model::HookResult::allow(
                roomkit::model::hook::AllowOptions::default(),
            )))
        },
        HookOptions {
            execution: HookExecution::Async,
            ..Default::default()
        },
    )?;
    let mut trace = ProtocolTrace::new(id.clone(), EventDirection::Inbound, "ws", "early");
    trace.room_id = Some(room.clone());
    channel.emit_trace(trace.clone());
    idle(&kit).await;
    kit.create_room(roomkit::CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await?;
    trace.summary = "new".to_owned();
    channel.emit_trace(trace);
    idle(&kit).await;
    assert_eq!(rx.try_recv()?.as_str(), "new");
    assert!(rx.try_recv().is_err());
    kit.attach_channel(&room, &id, roomkit::AttachChannelOptions::default())
        .await?;
    idle(&kit).await;
    assert_eq!(rx.try_recv()?.as_str(), "early");
    assert!(rx.try_recv().is_err());
    kit.close().await?;
    Ok(())
}
