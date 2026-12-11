//! A host reports a file change to one room agent (RFC §6.5).
//! Pass an existing file to wait for a real edit. With no argument, send one sample observation.

#![expect(clippy::print_stdout, reason = "an example prints what it ran")]

use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{ChannelId, ChannelType, EventReport, InboundMessage, RoomId, TextContent};
use roomkit::sources::{
    AttachSourceOptions, EmitCallback, SourceDelivery, SourceFuture, SourceProvider, SourceRouting,
};
use roomkit::{AttachChannelOptions, CreateRoomOptions};
use shared::{ScriptedAgent, recording};
use tokio::sync::{Mutex, mpsc, oneshot};

type Observation = (String, oneshot::Sender<Result<(), String>>);

struct FileChanges(Mutex<mpsc::Receiver<Observation>>);

impl SourceProvider for FileChanges {
    fn name(&self) -> &'static str {
        "files"
    }
    fn start(&self, emit: EmitCallback) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let mut observations = self.0.lock().await;
            while let Some((path, reply)) = observations.recv().await {
                let mut msg = InboundMessage::new(
                    ChannelId::new("files").map_err(|e| e.to_string())?,
                    "host",
                    TextContent::new(format!("File changed: {path}")),
                );
                msg.metadata.insert("path".into(), path.into());
                let mut report = EventReport::new(self.name());
                report.kind = "file_changed".into();
                msg.report = Some(report);
                let result = emit
                    .emit(msg)
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|r| {
                        if r.blocked {
                            Err(r.reason.unwrap_or_default())
                        } else {
                            Ok(())
                        }
                    });
                drop(reply.send(result));
            }
            Ok(())
        })
    }
    fn stop(&self) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

async fn wait_for_change(path: &Path) -> std::io::Result<()> {
    let stamp = || {
        let m = path.metadata()?;
        Ok::<_, std::io::Error>((m.modified()?, m.len()))
    };
    let before = stamp()?;
    println!("Waiting for an edit to {}", path.display());
    while stamp()? == before {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let kit = shared::kit();
    let room = RoomId::new("office")?;
    let desk = ChannelId::new("desk")?;
    let agent = ScriptedAgent::new(ChannelId::new("assistant")?, &[]);
    kit.register_channel(recording("desk", ChannelType::WEBSOCKET)?)?;
    kit.register_channel(agent.clone())?;
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    })
    .await?;
    for id in [&desk, agent.id()] {
        kit.attach_channel(&room, id, AttachChannelOptions::default())
            .await?;
    }

    let (observations, input) = mpsc::channel(1);
    let mut delivery = SourceDelivery::new(room);
    delivery.addressed_to = Some(vec![agent.id().clone()]);
    let source_id = ChannelId::new("files")?;
    kit.attach_source(
        source_id.clone(),
        Arc::new(FileChanges(Mutex::new(input))),
        AttachSourceOptions {
            delivery: Some(SourceRouting::Fixed(delivery)),
            ..Default::default()
        },
    )
    .await?;

    let path = if let Some(path) = std::env::args_os().nth(1) {
        let path = Path::new(&path);
        wait_for_change(path).await?;
        path.display().to_string()
    } else {
        "report.pdf".into()
    };
    let (reply, result) = oneshot::channel();
    observations.send((path.clone(), reply)).await?;
    result.await??;
    let turns = agent.turns();
    let [turn] = turns.as_slice() else {
        return Err("expected exactly one agent turn".into());
    };
    assert_eq!(turn.event.r#type, roomkit::model::EventType::Report);
    assert_eq!(
        turn.event
            .metadata
            .get("report")
            .and_then(|r| r.get("source"))
            .and_then(|s| s.as_str()),
        Some("files")
    );
    assert_eq!(
        turn.event.metadata.get("path").and_then(|p| p.as_str()),
        Some(path.as_str())
    );
    println!("Assistant received REPORT from files: {path}");
    kit.detach_source(&source_id).await?;
    kit.close().await?;
    Ok(())
}
