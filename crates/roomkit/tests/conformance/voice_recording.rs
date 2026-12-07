//! Drive a cascaded channel with the corpus's microphone, recorder and speaker.
mod stages;
use crate::{
    calls::{Called, Unreadable, field, optional},
    run::{Run, lock},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::TryStreamExt;
use roomkit::{
    AttachChannelOptions, ChannelError, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioChunk, InterruptionConfig, InterruptionStrategy, RecordingConfig, VoiceChannelSession,
        VoiceFuture, VoiceSession, VoiceSessionOptions, pipeline::AudioPipelineConfig,
    },
};
use serde_json::{Value, json};
use stages::{Post, Recorder, Stt, Transport, Tts, Vad};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

pub(crate) type Channels = Mutex<HashMap<String, Arc<Fixture>>>;
pub(crate) struct Fixture {
    channel: VoiceChannel<crate::Store>,
    sessions: HashMap<String, (Arc<VoiceSession>, VoiceChannelSession)>,
    recorder: Arc<Recorder>,
    transport: Arc<Transport>,
    stopped: watch::Receiver<Vec<String>>,
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "voice.open" => &[
            "channel_id",
            "room_id",
            "participants",
            "session_ids",
            "recorder",
            "postprocessors",
            "vad",
            "transcripts",
            "playback_gates",
            "cancel_audio_gate",
        ],
        "voice.say" => &["channel_id", "participant_id", "text"],
        "voice.feed" => &["channel_id", "participant_id", "frames"],
        "voice.leave" => &["channel_id", "participant_id"],
        "voice.read" => &["channel_id", "calls", "stages"],
        "voice.settle" => &["channel_id"],
        _ => return None,
    })
}

fn pipeline(spec: &Value, recorder: &Arc<Recorder>) -> Result<AudioPipelineConfig, ChannelError> {
    let mut config = RecordingConfig::default();
    if let Some(mode) = optional(&spec["recorder"], "mode")? {
        config.mode = mode;
    }
    let mut pipeline = AudioPipelineConfig {
        recorder: Some(Arc::<Recorder>::clone(recorder)),
        recording_config: Some(config),
        vad: Some(Arc::new(Vad::from_steps(spec.get("vad"))?)),
        ..Default::default()
    };
    for post in optional::<Vec<Value>>(spec, "postprocessors")?.unwrap_or_default() {
        pipeline.postprocessors.push(Arc::new(Post {
            name: field(&post, "name")?,
            output: STANDARD.decode(field::<String>(&post, "output")?)?.into(),
        }));
    }
    Ok(pipeline)
}

async fn open(run: &Arc<Run>, spec: &Value) -> Result<(), ChannelError> {
    let room: RoomId = field(spec, "room_id")?;
    let id: ChannelId = field(spec, "channel_id")?;
    let recorder = Arc::new(Recorder::default());
    let transport = Arc::new(Transport {
        run: Arc::downgrade(run),
        gates: Mutex::new(optional(spec, "playback_gates")?.unwrap_or_default()),
        cancel_gate: optional(spec, "cancel_audio_gate")?,
        cancelled: Mutex::default(),
        playing: watch::channel(None).0,
    });
    let stt = optional::<std::collections::VecDeque<String>>(spec, "transcripts")?
        .map(|words| -> Arc<dyn roomkit::voice::SttProvider> { Arc::new(Stt(Mutex::new(words))) });
    let options = VoiceChannelOptions {
        pipeline: Some(pipeline(spec, &recorder)?),
        stt,
        tts: Some(Arc::new(Tts)),
        backend: Some(Arc::<Transport>::clone(&transport)),
        interruption: Some(InterruptionConfig {
            strategy: InterruptionStrategy::Immediate,
            ..Default::default()
        }),
        ..Default::default()
    };
    let kit = run.kit();
    let channel = VoiceChannel::new(id.clone(), options)?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let binding = kit
        .attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (tx, stopped) = watch::channel(Vec::new());
    kit.on("recording_stopped", move |event| {
        if let Some(id) = event.data.get("session_id").and_then(Value::as_str) {
            tx.send_modify(|seen| seen.push(id.to_owned()));
        }
        async {}
    })?;
    let mut sessions = HashMap::new();
    for participant in field::<Vec<String>>(spec, "participants")? {
        let session_id: String = field(&spec["session_ids"], &participant)?;
        let session = Arc::new(VoiceSession::new(
            session_id,
            room.clone(),
            ParticipantId::new(participant.clone())?,
            id.clone(),
            VoiceSessionOptions::default(),
        ));
        let input = channel.bind_session(Arc::clone(&session), &room, binding.clone())?;
        sessions.insert(participant, (session, input));
    }
    let fixture = Fixture {
        channel,
        sessions,
        recorder,
        transport,
        stopped,
    };
    lock(&run.recording_channels).insert(id.to_string(), Arc::new(fixture));
    Ok(())
}

impl Fixture {
    fn read(&self, spec: &Value) -> Result<Value, ChannelError> {
        let stages: Option<Vec<String>> = optional(spec, "stages")?;
        let calls: Option<Vec<String>> = optional(spec, "calls")?;
        let rows: Vec<_> = lock(&self.recorder.rows)
            .iter()
            .filter(|v| {
                stages
                    .as_ref()
                    .is_none_or(|names| names.iter().any(|name| v["stage"] == *name))
                    && calls
                        .as_ref()
                        .is_none_or(|names| names.iter().any(|name| v["call"] == *name))
            })
            .cloned()
            .collect();
        let cut = lock(&self.transport.cancelled);
        let counts: HashMap<_, _> = self
            .sessions
            .iter()
            .map(|(who, (s, _))| (who, cut.get(&s.id).copied().unwrap_or(0)))
            .collect();
        Ok(json!({"stages": rows,"cancel_audio":counts}))
    }

    async fn run(&self, run: &Run, name: &str, spec: &Value) -> Result<Value, ChannelError> {
        if name == "voice.read" {
            return self.read(spec);
        }
        if name == "voice.settle" {
            roomkit::testing::idle(run.kit()).await;
            return Ok(Value::Null);
        }
        let who: String = field(spec, "participant_id")?;
        let (session, input) = self
            .sessions
            .get(&who)
            .ok_or("unknown session participant")?;
        match name {
            "voice.say" => {
                self.channel
                    .say(session, &field::<String>(spec, "text")?, None)
                    .await?;
            }
            "voice.feed" => {
                for frame in field::<Vec<String>>(spec, "frames")? {
                    input
                        .feed_audio(AudioChunk::new(STANDARD.decode(frame)?.into()))
                        .await?;
                }
            }
            "voice.leave" => {
                self.channel.unbind_session(session);
                self.stopped
                    .clone()
                    .wait_for(|seen| seen.contains(&session.id))
                    .await?;
            }
            _ => return Err(format!("unsupported voice operation {name}").into()),
        }
        Ok(Value::Null)
    }
}
pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let result = if name == "voice.open" {
        open(run, spec).await.map(|()| Value::Null)
    } else {
        let id: String = field(spec, "channel_id")?;
        let fixture = lock(&run.recording_channels)
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("unknown voice channel {id}"))?;
        fixture.run(run, name, spec).await
    };
    result.map(Ok).map_err(|e| e.to_string())
}
