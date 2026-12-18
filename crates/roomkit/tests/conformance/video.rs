//! Standalone §12.8 scenarios through the public channel and backend.
mod backend;
mod hooks;
mod overlay;
mod stages;
use crate::{
    calls::{Called, Unreadable, field, optional},
    run::{Run, lock},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::{
    ChannelError, VideoChannel, VideoChannelOptions,
    model::{ChannelId, ParticipantId, RoomId},
    video::{VideoBridgeConfig, VideoFrame, VideoFrameOptions, VideoJoinOptions},
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct Fixture {
    backend: Arc<backend::Transport>,
    stages: Arc<stages::Stages>,
    pixel: Arc<overlay::Pixel>,
    room: RoomId,
}
pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "video.open" => Some(&[
            "channel_id",
            "room_id",
            "participants",
            "vision",
            "vision_labels",
            "vision_interval_ms",
            "transforms",
            "filters",
            "detections",
            "object_frames",
            "overlays",
            "subtitles",
            "bridge",
            "recorder",
        ]),
        "video.replace" => Some(&["channel_id", "participant_id", "replaces"]),
        "video.disconnect" | "video.join" => Some(&["channel_id", "participant_id"]),
        "video.frame" => Some(&[
            "channel_id",
            "participant_id",
            "sequence",
            "data",
            "keyframe",
        ]),
        "video.read" => Some(&["channel_id"]),
        _ => None,
    }
}
fn bridge(spec: &Value) -> Result<Option<VideoBridgeConfig>, String> {
    let Some(b) = spec.get("bridge") else {
        return Ok(None);
    };
    if let Some(enabled) = b.as_bool() {
        return Ok(enabled.then(VideoBridgeConfig::default));
    }
    let d = VideoBridgeConfig::default();
    Ok(Some(VideoBridgeConfig {
        enabled: optional(b, "enabled")?.unwrap_or(d.enabled),
        max_participants: optional(b, "max_participants")?.unwrap_or(d.max_participants),
        keyframe_interval_s: optional(b, "keyframe_interval_s")?.unwrap_or(d.keyframe_interval_s),
        keyframe_wait_s: optional(b, "keyframe_wait_s")?.unwrap_or(d.keyframe_wait_s),
        ..d
    }))
}
async fn open(run: &Run, id: &ChannelId, spec: &Value) -> Result<Called, String> {
    let stages = Arc::new(stages::Stages::new(spec)?);
    let backend = Arc::new(backend::Transport::default());
    let mut pipeline = stages.config(spec)?;
    let pixel = overlay::install(run, spec, &mut pipeline)?;
    let options = VideoChannelOptions {
        pipeline: Some(pipeline),
        vision: stages
            .vision
            .as_ref()
            .map(|v| -> Arc<dyn roomkit::video::VisionProvider> {
                Arc::<stages::Analysis>::clone(v)
            }),
        vision_interval_ms: optional(spec, "vision_interval_ms")?.unwrap_or_default(),
        bridge: bridge(spec)?,
        ..Default::default()
    };
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<backend::Transport>::clone(&backend),
        options,
    );
    let room = field(spec, "room_id")?;
    run.kit()
        .register_channel(channel)
        .map_err(|e| e.to_string())?;
    run.kit()
        .attach_channel(&room, id, roomkit::AttachChannelOptions::default())
        .await
        .map_err(|e| e.to_string())?;
    lock(&run.videos).insert(
        id.clone(),
        Fixture {
            backend,
            stages,
            pixel,
            room: room.clone(),
        },
    );
    for pid in field::<Vec<ParticipantId>>(spec, "participants")? {
        if let Err(e) = join(run, &room, id, pid).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(Value::Null))
}
async fn join(
    run: &Run,
    room: &RoomId,
    id: &ChannelId,
    pid: ParticipantId,
) -> Result<Called, String> {
    let options = VideoJoinOptions {
        participant_id: Some(pid),
        ..Default::default()
    };
    let result = run.kit().join(room, id, options).await;
    roomkit::testing::idle(run.kit()).await;
    match result {
        Ok(_) => Ok(Ok(Value::Null)),
        Err(error) => classify(&error),
    }
}
fn classify(error: &ChannelError) -> Result<Called, String> {
    match error
        .downcast_ref::<roomkit::ClassedError>()
        .map(roomkit::ClassedError::class)
    {
        Some("BridgeFull") => Ok(Err(crate::errors::named("bridge_full"))),
        Some("ScriptedProviderError") => Ok(Err(crate::errors::named("provider_failed"))),
        _ => Err(error.to_string()),
    }
}
async fn replace(
    run: &Run,
    id: &ChannelId,
    f: &Fixture,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let old = lock(&f.backend.made)
        .get(&field::<String>(spec, "replaces")?)
        .cloned()
        .ok_or("unknown camera")?;
    run.kit().leave(&old).await.map_err(|e| e.to_string())?;
    let new = f
        .backend
        .replacement(&old, &field(spec, "participant_id")?)?;
    let options = VideoJoinOptions {
        session: Some(new),
        ..Default::default()
    };
    run.kit()
        .join(&f.room, id, options)
        .await
        .map_err(|e| e.to_string())?;
    roomkit::testing::idle(run.kit()).await;
    Ok(Ok(Value::Null))
}

fn read(run: &Run, id: &ChannelId, f: &Fixture) -> Value {
    run.drain_events();
    let mut result = f.stages.read();
    result["rendered"] = json!(lock(&f.pixel.0).clone());
    f.backend.read(&mut result);
    result["vision"] = Value::Array(
        lock(&run.observed)
            .media_events
            .iter()
            .filter(|e| e["event"] == "video_vision_result" && e["channel_id"] == id.as_str())
            .map(|e| e["data"].clone())
            .collect(),
    );
    result
}

pub(crate) async fn call(run: &Run, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: ChannelId = field(spec, "channel_id")?;
    if name == "video.open" {
        return open(run, &id, spec).await;
    }
    let f = lock(&run.videos)
        .get(&id)
        .cloned()
        .ok_or("unknown video channel")?;
    match name {
        "video.replace" => return replace(run, &id, &f, spec).await,
        "video.join" => return join(run, &f.room, &id, field(spec, "participant_id")?).await,
        "video.read" => return Ok(Ok(read(run, &id, &f))),
        _ => {}
    }
    let participant: String = field(spec, "participant_id")?;
    let session = lock(&f.backend.made)
        .get(&participant)
        .cloned()
        .ok_or("unknown video peer")?;
    match name {
        "video.disconnect" => f.backend.end.get().ok_or("missing disconnect callback")?(session),
        "video.frame" => {
            let data = STANDARD
                .decode(field::<String>(spec, "data")?)
                .map_err(|e| e.to_string())?;
            let frame = VideoFrame::new(
                data.into(),
                VideoFrameOptions {
                    width: 1,
                    height: 1,
                    codec: "raw_rgb24".into(),
                    sequence: field(spec, "sequence")?,
                    keyframe: optional(spec, "keyframe")?.unwrap_or(true),
                    ..Default::default()
                },
            )
            .map_err(|e| e.to_string())?;
            f.backend.input.get().ok_or("missing input callback")?(session, frame);
        }
        _ => return Err("unknown video call".into()),
    }
    roomkit::testing::idle(run.kit()).await;
    Ok(Ok(Value::Null))
}
