//! Observe the public room recording verbs at the provider boundary.
use crate::{
    calls::{Called, Unreadable, field, finish, optional},
    run::{Run, lock},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::{
    AddRoomRecordingTrackOptions, ChannelError, RoomRecordingsOptions, StartRoomRecordingOptions,
    StopRoomRecordingOptions,
    model::RoomId,
    recorder::{
        MediaRecorder, MediaRecordingConfig, MediaRecordingHandle, MediaRecordingResult,
        RecordingTrack, RoomRecorderBinding, RoomRecordingFeed,
    },
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(crate) struct Fixtures {
    recorders: Mutex<HashMap<String, Arc<Recorder>>>,
    feeds: Mutex<HashMap<(RoomId, String), RoomRecordingFeed>>,
}
#[derive(Debug)]
struct Recorder {
    name: String,
    refusal: Option<String>,
    calls: Mutex<Vec<Value>>,
}
impl MediaRecorder for Recorder {
    fn name(&self) -> &str {
        &self.name
    }
    fn on_recording_start(
        &self,
        _: &MediaRecordingConfig,
    ) -> Result<MediaRecordingHandle, ChannelError> {
        if let Some(message) = &self.refusal {
            lock(&self.calls).push(json!({"call":"on_recording_start","recording_id":null}));
            return Err(message.clone().into());
        }
        lock(&self.calls).push(json!({"call":"on_recording_start","recording_id":self.name}));
        Ok(MediaRecordingHandle {
            id: self.name.clone(),
            ..Default::default()
        })
    }
    fn on_recording_stop(
        &self,
        h: &MediaRecordingHandle,
    ) -> Result<MediaRecordingResult, ChannelError> {
        lock(&self.calls).push(json!({"call":"on_recording_stop","recording_id":h.id}));
        Ok(MediaRecordingResult {
            id: h.id.clone(),
            url: format!("mock://{}", h.id),
            ..Default::default()
        })
    }
    fn on_track_added(
        &self,
        h: &MediaRecordingHandle,
        t: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        lock(&self.calls).push(json!({"call":"on_track_added","recording_id":h.id,"track":{"track_id":t.id,"kind":t.kind,"channel_id":t.channel_id,"participant_id":t.participant_id,"codec":t.codec,"sample_rate":t.sample_rate}}));
        Ok(())
    }
    fn on_track_removed(
        &self,
        h: &MediaRecordingHandle,
        t: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        lock(&self.calls)
            .push(json!({"call":"on_track_removed","recording_id":h.id,"track_id":t.id}));
        Ok(())
    }
    fn on_data(
        &self,
        h: &MediaRecordingHandle,
        t: &RecordingTrack,
        data: &[u8],
        _: Option<f64>,
    ) -> Result<(), ChannelError> {
        lock(&self.calls).push(json!({"call":"on_data","recording_id":h.id,"track_id":t.id,"data":STANDARD.encode(data)}));
        Ok(())
    }
}
pub(crate) fn bindings(run: &Run, spec: &Value) -> Result<Vec<RoomRecorderBinding>, Unreadable> {
    let specs = optional::<Vec<Value>>(spec, "recorders")?
        .unwrap_or_else(|| spec.get("recorder").cloned().into_iter().collect());
    specs
        .iter()
        .map(|one| {
            let name = match one.as_str() {
                Some(name) => name.to_owned(),
                None => field(one, "name")?,
            };
            let refusal = optional(one, "refuses")?;
            let rec = Arc::new(Recorder {
                name: name.clone(),
                refusal,
                calls: Mutex::default(),
            });
            lock(&run.room_recordings.recorders).insert(name, Arc::clone(&rec));
            Ok(RoomRecorderBinding::new(
                rec,
                MediaRecordingConfig::default(),
            ))
        })
        .collect()
}
pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "recording.start" => &["room_id", "recorder", "recorders"],
        "recording.track" => &["room_id", "track_id"],
        "recording.feed" => &["room_id", "track_id", "data"],
        "recording.read" => &["recorder", "channel_id"],
        "recording.calls" => &["recorder", "calls", "channel_id"],
        "recording.list" | "recording.stop" => &["room_id"],
        _ => return None,
    })
}
fn observed(run: &Run, spec: &Value, read: bool) -> Result<Value, Unreadable> {
    let id = field::<String>(spec, "recorder")?;
    let recorder = lock(&run.room_recordings.recorders)
        .get(&id)
        .cloned()
        .ok_or("no such recorder")?;
    let calls = lock(&recorder.calls);
    let filter = optional::<Vec<Value>>(spec, "calls")?;
    if read {
        return Ok(calls
            .iter()
            .filter_map(|c| c.get("data").cloned())
            .collect());
    }
    Ok(calls
        .iter()
        .filter(|c| filter.as_ref().is_none_or(|f| f.contains(&c["call"])))
        .cloned()
        .collect())
}
pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    if matches!(name, "recording.calls" | "recording.read") {
        if spec.get("channel_id").is_some() {
            return crate::conference::record::observed(run, spec, name == "recording.read")
                .map(Ok);
        }
        return observed(run, spec, name == "recording.read").map(Ok);
    }
    let kit = run.kit_of(spec)?;
    let room: RoomId = field(spec, "room_id")?;
    let organization_id = optional(spec, "organization_id")?;
    let result = match name {
        "recording.start" => kit
            .start_room_recording(
                &room,
                bindings(run, spec)?,
                StartRoomRecordingOptions { organization_id },
            )
            .await
            .map(|_| Value::Null),
        "recording.stop" => kit
            .stop_room_recording(&room, StopRoomRecordingOptions { organization_id })
            .await
            .map(|items| {
                items
                    .iter()
                    .map(|r| json!({"recording_id":r.id,"url":r.url}))
                    .collect()
            }),
        "recording.list" => kit
            .room_recordings(&room, RoomRecordingsOptions { organization_id })
            .await
            .map(|items| {
                items
                    .iter()
                    .map(|h| json!({"recording_id":h.id,"room_id":h.room_id}))
                    .collect()
            }),
        "recording.track" => {
            let id: String = field(spec, "track_id")?;
            let track = RecordingTrack {
                id: id.clone(),
                kind: "audio".into(),
                channel_id: "capture".into(),
                codec: "pcm_s16le".into(),
                sample_rate: Some(48000),
                ..Default::default()
            };
            match kit
                .add_room_recording_track(
                    &room,
                    track,
                    AddRoomRecordingTrackOptions { organization_id },
                )
                .await
            {
                Ok(Some(feed)) => {
                    lock(&run.room_recordings.feeds).insert((room, id), feed);
                    Ok(Value::Null)
                }
                Ok(None) => return Err("room has no recorders".into()),
                Err(error) => Err(error),
            }
        }
        "recording.feed" => {
            let bytes = STANDARD
                .decode(field::<String>(spec, "data")?)
                .map_err(|e| e.to_string())?;
            lock(&run.room_recordings.feeds)
                .get(&(room, field(spec, "track_id")?))
                .ok_or("unknown track")?
                .feed(&bytes, roomkit::recorder::FeedOptions::default())
                .map(|()| Value::Null)
        }
        _ => return Err(format!("unknown recording call {name}")),
    };
    Ok(finish(run, name, result, Clone::clone))
}
