//! Recorder supplied by the script. Its synchronous calls can stall on a gate.
use super::{Arc, Channel, ChannelError, Run, Unreadable, Value, field, json, lock, optional};
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::{
    ConferenceRecordingConfig,
    recorder::{
        MediaRecorder, MediaRecordingConfig as Config, MediaRecordingHandle as Handle,
        MediaRecordingResult as ResultInfo, RecordingTrack as Track,
    },
    voice::pipeline::RecordingEncryption,
};
use std::{
    collections::BTreeMap,
    sync::{Mutex, Weak},
};

#[derive(Debug)]
struct Cipher(String);
impl RecordingEncryption for Cipher {
    fn name(&self) -> &str {
        &self.0
    }
    fn encrypt_file(&self, _: &str) -> Result<String, ChannelError> {
        Err("unexpected file encryption".into())
    }
}

pub(super) struct Recorder {
    run: Weak<Run>,
    spec: Value,
    recordings: Mutex<BTreeMap<String, Value>>,
    calls: Mutex<Vec<Value>>,
}
impl std::fmt::Debug for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConferenceRecorder")
    }
}
impl Recorder {
    pub(super) fn new(run: &Arc<Run>, spec: &Value) -> Arc<Self> {
        Arc::new(Self {
            run: Arc::downgrade(run),
            spec: spec.clone(),
            recordings: Mutex::default(),
            calls: Mutex::default(),
        })
    }
    fn hold(&self, kind: &str, key: &str) {
        if let Some(gate) = self.spec[kind][key].as_str()
            && let Some(run) = self.run.upgrade()
        {
            tokio::runtime::Handle::current().block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(35), run.gates.hold(gate))
                    .await
                    .unwrap();
            });
        }
    }
}
impl MediaRecorder for Recorder {
    fn name(&self) -> &'static str {
        "conference"
    }
    fn on_recording_start(&self, c: &Config) -> Result<Handle, ChannelError> {
        let mut rec = lock(&self.recordings);
        let id = format!("rec{}", rec.len() + 1);
        let config = json!({
            "storage": c.storage,
            "format": c.format,
            "audio_codec": c.audio_codec,
            "metadata": c.metadata,
            "encryption": c.encryption.as_ref().map(|v|v.name()),
            "storage_encrypted_at_rest": c.storage_encrypted_at_rest,
        });
        rec.insert(
            id.clone(),
            json!({"config":config,"tracks":[],"chunks":[],"stopped":false,"size":0}),
        );
        lock(&self.calls).push(json!({"call":"on_recording_start","recording_id":id}));
        Ok(Handle {
            id,
            ..Default::default()
        })
    }
    fn on_track_added(&self, h: &Handle, t: &Track) -> Result<(), ChannelError> {
        let track = json!({"track_id":t.id,"kind":t.kind,"participant_id":t.participant_id,"channel_id":t.channel_id,"codec":t.codec,"sample_rate":t.sample_rate,"channels":t.channels});
        lock(&self.calls).push(json!({"call":"on_track_added","recording_id":h.id,"track":track}));
        lock(&self.recordings).get_mut(&h.id).unwrap()["tracks"]
            .as_array_mut()
            .unwrap()
            .push(track);
        Ok(())
    }
    fn on_data(
        &self,
        h: &Handle,
        t: &Track,
        data: &[u8],
        _: Option<f64>,
    ) -> Result<(), ChannelError> {
        let encoded = STANDARD.encode(data);
        lock(&self.calls)
            .push(json!({"call":"on_data","recording_id":h.id,"track_id":t.id,"data":encoded}));
        self.hold("write_gates", &t.id);
        let mut rec = lock(&self.recordings);
        let r = rec.get_mut(&h.id).unwrap();
        assert_eq!(r["stopped"], false);
        r["chunks"].as_array_mut().unwrap().push(json!(encoded));
        r["size"] = json!(r["size"].as_u64().unwrap() + data.len() as u64);
        Ok(())
    }
    fn on_track_removed(&self, h: &Handle, t: &Track) -> Result<(), ChannelError> {
        lock(&self.calls)
            .push(json!({"call":"on_track_removed","recording_id":h.id,"track_id":t.id}));
        Ok(())
    }
    fn on_recording_stop(&self, h: &Handle) -> Result<ResultInfo, ChannelError> {
        lock(&self.calls).push(json!({"call":"on_recording_stop","recording_id":h.id}));
        self.hold("call_gates", "on_recording_stop");
        let mut rec = lock(&self.recordings);
        let r = rec.get_mut(&h.id).unwrap();
        r["stopped"] = json!(true);
        Ok(ResultInfo {
            id: h.id.clone(),
            url: format!("mock://{}", h.id),
            format: field(&r["config"], "format")?,
            size_bytes: field(r, "size")?,
            ..Default::default()
        })
    }
    fn close(&self) {
        lock(&self.calls).push(json!({"call":"close"}));
    }
}

pub(super) fn config(s: &Value) -> Result<ConferenceRecordingConfig, Unreadable> {
    Ok(ConferenceRecordingConfig {
        storage: optional(s, "storage")?.unwrap_or_else(|| "local".into()),
        format: optional(s, "format")?.unwrap_or_else(|| "wav".into()),
        metadata: optional(s, "metadata")?.unwrap_or_default(),
        encryption: optional(s, "encryption")?
            .map(|n| -> Arc<dyn RecordingEncryption> { Arc::new(Cipher(n)) }),
        storage_encrypted_at_rest: optional(s, "storage_encrypted_at_rest")?.unwrap_or(false),
    })
}
pub(crate) fn observed(run: &Run, s: &Value, read: bool) -> Result<Value, Unreadable> {
    let id: roomkit::model::ChannelId = field(s, "channel_id")?;
    let fixture = lock(&run.conferences)
        .get(&id)
        .cloned()
        .ok_or("unknown conference")?;
    let provider = fixture.recorder.as_ref().ok_or("no recorder")?;
    if read {
        let info = fixture.channel.info();
        let dropped = info["rooms"][fixture.room.as_str()]["recording_dropped_frames"]
            .as_u64()
            .unwrap_or_default();
        return Ok(
            json!({"recordings":lock(&provider.recordings).values().collect::<Vec<_>>(),"dropped":dropped}),
        );
    }
    let filter: Option<Vec<Value>> = optional(s, "calls")?;
    Ok(lock(&provider.calls)
        .iter()
        .filter(|call| {
            filter
                .as_ref()
                .is_none_or(|names| names.contains(&call["call"]))
        })
        .cloned()
        .collect())
}
impl crate::ai_hooks::Scripted for roomkit::ConferenceRecordingStarted {
    const MEMBER: &'static str = "conference";
    fn record(&self) -> Value {
        json!({"room_id":self.room_id,"track_id":self.track_id,"participant_id":self.participant_id,"recording_id":self.id,"kind":self.kind,"sample_rate":self.sample_rate,"channels":self.channels,"codec":self.codec})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl crate::ai_hooks::Scripted for roomkit::ConferenceRecordingStopped {
    const MEMBER: &'static str = "conference";
    fn record(&self) -> Value {
        json!({"room_id":self.room_id,"track_id":self.track_id,"participant_id":self.participant_id,"recording_id":self.id,"url":self.url,"format":self.format})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
