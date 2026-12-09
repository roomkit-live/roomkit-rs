//! Drive a cascaded channel with the corpus's microphone, recorder and speaker.
mod capture;
mod debug_taps;
mod dtmf;
mod echo;
mod format;
mod lifecycle;
mod notifications;
mod reset;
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
        AudioChunk, AudioFormat, InterruptionConfig, InterruptionStrategy, RecordingConfig,
        VoiceChannelSession, VoiceFuture, VoiceSession, VoiceSessionOptions,
        pipeline::{AudioPipelineConfig, AudioPipelineContract},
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
    echo_activity: Option<watch::Receiver<std::collections::HashSet<String>>>,
    frame_processed: Option<watch::Receiver<HashMap<String, usize>>>,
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
            "tones",
            "dtmf_redaction",
            "recorder",
            "tts",
            "contract",
            "postprocessors",
            "aec",
            "playback_callback",
            "reference_continues",
            "feeds_aec_reference",
            "vad",
            "transcripts",
            "playback_gates",
            "cancel_audio_gate",
        ],
        "voice.reset_pipeline" => &["streams"],
        "voice.debug_takes" => &["takes"],
        "voice.transport_taps" => &["blocks"],
        "voice.vad_segment_taps" => &["vad"],
        "voice.outbound_taps" => &["samples"],
        "voice.recording_lifecycle" => &["actions", "hold_start"],
        "voice.aec_lifecycle" => &["provider", "actions", "include_frames"],
        "voice.process_inbound" => &[
            "inputs",
            "denoiser",
            "worker",
            "reopen_on_first_callback",
            "speakers",
            "vad",
        ],
        "voice.process_outbound" => &["frame", "transport_outbound_format"],
        "voice.say" => &["channel_id", "participant_id", "text"],
        "voice.feed" => &["channel_id", "participant_id", "frames", "sample_rate"],
        "voice.leave" => &["channel_id", "participant_id"],
        "voice.read" => &["channel_id", "calls", "stages"],
        "voice.settle" => &["channel_id"],
        _ => return None,
    })
}

fn audio_format(spec: &Value) -> Result<AudioFormat, ChannelError> {
    let base = AudioFormat::default();
    Ok(AudioFormat {
        sample_rate: optional(spec, "sample_rate")?.unwrap_or(base.sample_rate),
        sample_width: optional(spec, "sample_width")?.unwrap_or(base.sample_width),
        channels: optional(spec, "channels")?.unwrap_or(base.channels),
        codec: optional(spec, "codec")?.unwrap_or(base.codec),
    })
}

fn pipeline(
    spec: &Value,
    recorder: &Arc<Recorder>,
    vad: Arc<Vad>,
) -> Result<AudioPipelineConfig, ChannelError> {
    let mut config = RecordingConfig::default();
    if let Some(mode) = optional(&spec["recorder"], "mode")? {
        config.mode = mode;
    }
    let mut pipeline = AudioPipelineConfig {
        recorder: Some(Arc::<Recorder>::clone(recorder)),
        recording_config: Some(config),
        vad: Some(vad),
        dtmf: dtmf::detector(spec)?,
        dtmf_redaction: dtmf::redaction(spec)?,
        ..Default::default()
    };
    if let Some(contract) = spec.get("contract") {
        pipeline.contract = Some(AudioPipelineContract {
            internal_format: audio_format(&contract["internal_format"])?,
            transport_inbound_format: audio_format(&contract["transport_inbound_format"])?,
            transport_outbound_format: audio_format(&contract["transport_outbound_format"])?,
        });
    }
    for post in optional::<Vec<Value>>(spec, "postprocessors")?.unwrap_or_default() {
        pipeline.postprocessors.push(Arc::new(Post {
            recorder: Arc::clone(recorder),
            name: field(&post, "name")?,
            width: optional(&post, "sample_width")?,
            output: STANDARD.decode(field::<String>(&post, "output")?)?.into(),
        }));
    }
    Ok(pipeline)
}

async fn open(run: &Arc<Run>, spec: &Value) -> Result<(), ChannelError> {
    if let Some(tts) = spec.get("tts")
        && tts != &json!({})
    {
        return Err("voice format fixture expects the default scripted synthesizer".into());
    }
    let room: RoomId = field(spec, "room_id")?;
    let id: ChannelId = field(spec, "channel_id")?;
    let recorder = Arc::new(Recorder::default());
    let echo = spec
        .get("aec")
        .map(|_| Arc::new(echo::Echo::new(Arc::clone(&recorder))));
    let transport = Arc::new(Transport {
        played: echo::Played {
            enabled: optional(spec, "playback_callback")?.unwrap_or(false),
            continuous: optional(spec, "reference_continues")?.unwrap_or(false),
            feeds_own_reference: optional(spec, "feeds_aec_reference")?.unwrap_or(false),
            ..Default::default()
        },
        run: Arc::downgrade(run),
        gates: Mutex::new(optional(spec, "playback_gates")?.unwrap_or_default()),
        cancel_gate: optional(spec, "cancel_audio_gate")?,
        cancelled: Mutex::default(),
        chunks: Mutex::default(),
        playing: watch::channel(None).0,
    });
    let stt = optional::<std::collections::VecDeque<String>>(spec, "transcripts")?
        .map(|words| -> Arc<dyn roomkit::voice::SttProvider> { Arc::new(Stt(Mutex::new(words))) });
    let vad = Arc::new(Vad::from_steps(spec.get("vad"))?);
    let frame_processed = if spec.get("tones").is_some() {
        Some(vad.processed.subscribe())
    } else {
        echo.as_ref().map(|e| e.observed())
    };
    let options = VoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            aec: echo
                .clone()
                .map(|e| -> Arc<dyn roomkit::voice::AecProvider> { e }),
            ..pipeline(spec, &recorder, vad)?
        }),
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
        let session_id = match spec.get("session_ids") {
            Some(ids) => field(ids, &participant)?,
            None => participant.clone(),
        };
        let session = Arc::new(VoiceSession::new(
            session_id,
            room.clone(),
            ParticipantId::new(participant.clone())?,
            id.clone(),
            VoiceSessionOptions::default(),
        ));
        lock(&transport.played.sessions).insert(session.id.clone(), Arc::downgrade(&session));
        let input = channel.bind_session(Arc::clone(&session), &room, binding.clone())?;
        sessions.insert(participant, (session, input));
    }
    let fixture = Fixture {
        echo_activity: echo.as_ref().map(|e| e.active.subscribe()),
        channel,
        sessions,
        recorder,
        frame_processed,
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
        let chunks = lock(&self.transport.chunks);
        let heard: HashMap<_, _> = self
            .sessions
            .iter()
            .map(|(who, (session, _))| {
                (
                    who,
                    chunks
                        .get(&session.id)
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                )
            })
            .collect();
        Ok(json!({"stages": rows,"cancel_audio":counts,"chunks":heard}))
    }

    async fn run(&self, run: &Run, name: &str, spec: &Value) -> Result<Value, ChannelError> {
        if name == "voice.read" {
            return self.read(spec);
        }
        if name == "voice.settle" {
            roomkit::testing::idle(run.kit()).await;
            if self.transport.played.continuous
                && let Some(mut active) = self.echo_activity.clone()
            {
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    active.wait_for(std::collections::HashSet::is_empty),
                )
                .await??;
            }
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
                    let mut observer = self.frame_processed.clone();
                    let before = observer
                        .as_ref()
                        .and_then(|rx| rx.borrow().get(&session.id).copied())
                        .unwrap_or_default();
                    let mut chunk = AudioChunk::new(STANDARD.decode(frame)?.into());
                    chunk.sample_rate = optional(spec, "sample_rate")?.unwrap_or(chunk.sample_rate);
                    input.feed_audio(chunk).await?;
                    if let Some(rx) = &mut observer {
                        tokio::time::timeout(
                            std::time::Duration::from_secs(10),
                            rx.wait_for(|c| {
                                c.get(&session.id).copied().unwrap_or_default() > before
                            }),
                        )
                        .await??;
                    }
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
    let result = if name == "voice.recording_lifecycle" {
        notifications::run(spec).await
    } else if name == "voice.transport_taps" {
        debug_taps::transport(spec)
    } else if name == "voice.vad_segment_taps" {
        debug_taps::vad_segments(spec)
    } else if name == "voice.outbound_taps" {
        debug_taps::outbound(spec)
    } else if name == "voice.debug_takes" {
        debug_taps::run(spec)
    } else if name == "voice.reset_pipeline" {
        reset::run(spec)
    } else if name == "voice.aec_lifecycle" {
        lifecycle::run(spec)
    } else if name == "voice.process_inbound" {
        capture::process(spec).await
    } else if name == "voice.process_outbound" {
        format::process(spec)
    } else if name == "voice.open" {
        open(run, spec).await.map(|()| Value::Null)
    } else {
        let id: String = field(spec, "channel_id")?;
        let fixture = lock(&run.recording_channels)
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("unknown voice channel {id}"))?;
        fixture.run(run, name, spec).await
    };
    match result {
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::InvalidInput) =>
        {
            Ok(Err(crate::errors::named("invalid_argument")))
        }
        other => other.map(Ok).map_err(|e| e.to_string()),
    }
}
