//! Drive a cascaded channel with the corpus's microphone, recorder and speaker.
mod av;
mod capture;
mod channel_stages;
mod debug_taps;
mod dtmf;
mod echo;
mod format;
mod interruption;
mod lifecycle;
mod members;
mod notifications;
mod playback;
pub(crate) mod recognizer;
mod reset;
mod session;
mod stages;
pub(crate) mod synthesis;
mod transport;
mod turns;
mod unheard;
use crate::{
    calls::{Called, Unreadable, field, optional},
    run::{Run, lock},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::TryStreamExt;
use roomkit::{
    AttachChannelOptions, ChannelError, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{ChannelBinding, ChannelId, ParticipantId, RoomId},
    voice::{
        AudioChunk, AudioFormat, InterruptionConfig, InterruptionStrategy, RecordingConfig,
        VoiceChannelSession, VoiceFuture, VoiceSession, VoiceSessionOptions,
        pipeline::{AudioPipelineConfig, AudioPipelineContract},
    },
};
use serde_json::{Value, json};
use stages::{Post, Recorder, Stt, Transport, Vad};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use synthesis::Tts;
use tokio::sync::watch;

pub(crate) type Channels = Mutex<HashMap<String, Arc<Fixture>>>;
pub(crate) async fn poll_inputs(run: &Run) {
    let channels: Vec<_> = lock(&run.recording_channels).values().cloned().collect();
    for channel in channels {
        for input in channel.inputs() {
            roomkit::testing::settle_voice_input(&input).await;
        }
    }
}

type Incoming = (Arc<Transport>, Arc<VoiceSession>);

pub(crate) struct Fixture {
    channel: VoiceChannel<crate::Store>,
    binding: ChannelBinding,
    sessions: Mutex<HashMap<String, members::Member>>,
    history: Mutex<HashMap<String, Vec<Arc<VoiceSession>>>>,
    recorder: Arc<Recorder>,
    echo_activity: Option<watch::Receiver<std::collections::HashSet<String>>>,
    vad_resets: Option<watch::Receiver<HashMap<String, usize>>>,
    recognizer: Option<Arc<recognizer::Scripted>>,
    batch: bool,
    turn_wait: Option<std::time::Duration>,
    transport: Arc<Transport>,
    transports: Mutex<HashMap<String, Arc<Transport>>>,
    pushed: Mutex<HashMap<String, Incoming>>,
    tts: Arc<Tts>,
    detector: Option<Arc<interruption::Detector>>,
    stopped: Option<watch::Receiver<HashMap<String, usize>>>,
}

const OPEN: &[&str] = &[
    "channel_id",
    "room_id",
    "participants",
    "bridge",
    "sample_rates",
    "capabilities",
    "pipeline_speakers",
    "partials",
    "session_ids",
    "tones",
    "turns",
    "turn_decisions",
    "turn_incomplete_wait_ms",
    "dtmf_redaction",
    "recorder",
    "tts",
    "tts_context",
    "contract",
    "postprocessors",
    "aec",
    "agc",
    "denoiser",
    "speakers",
    "playback_callback",
    "reference_continues",
    "feeds_aec_reference",
    "vad",
    "vad_config",
    "transcripts",
    "batch_mode",
    "stt_mode",
    "tts_mode",
    "max_sentences",
    "session_ending",
    "stt",
    "playback_gates",
    "playback_gate",
    "playback_fails",
    "interruption",
    "barge_in_threshold_ms",
    "backchannels",
    "backchannel_decisions",
    "cancel_audio_gate",
];

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "voice.open" => OPEN,
        "av.webrtc" => &["offer", "answer", "session_id", "video"],
        "av.record_session" => &[
            "channel_id",
            "room_id",
            "participant_id",
            "realtime",
            "refuse",
            "voice_only",
        ],
        "av.incoming_video" => &[
            "channel_id",
            "room_id",
            "voice_channel_id",
            "origin_room_id",
            "participant_id",
        ],
        "av.open" => &[
            "channel_id",
            "room_id",
            "participants",
            "video",
            "video_later",
            "avatar",
            "tts",
        ],
        "voice.hang_up" => &["channel_id", "participant_id", "within"],
        "voice.set_state" => &["channel_id", "participant_id", "state"],
        "voice.set_stt_language" => &["channel_id", "participant_id", "language"],
        "voice.stream" => &["channel_id", "chunks"],
        "voice.list_voices" => &["channel_id", "language", "gender", "query"],
        "voice.synthesize_dialogue" => &["channel_id", "turns", "voices", "stream"],
        "voice.reset_pipeline" => &["streams"],
        "voice.debug_takes" => &["takes"],
        "voice.transport_taps" => &["blocks"],
        "voice.vad_segment_taps" => &["vad"],
        "voice.outbound_taps" => &["samples"],
        "voice.diagnostic_pcm8" => &["audio_bytes"],
        "voice.recording_lifecycle" => &["actions", "hold_start"],
        "voice.playback" => &["actions"],
        "voice.detection_audio" => &["samples", "delay_ms", "segment_seconds"],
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
        "voice.send_dtmf" | "voice.dtmf_received" => {
            &["channel_id", "participant_id", "digit", "duration_ms"]
        }
        "voice.play" => &["channel_id", "participant_id", "audio", "text"],
        "voice.say" => &["channel_id", "participant_id", "text"],
        "voice.feed" => &[
            "repeat",
            "channel_id",
            "participant_id",
            "frames",
            "sample_rate",
            "channels",
            "timestamp_ms",
            "sample_width",
        ],
        "voice.flush_stt" => &["channel_id", "participant_id", "route"],
        "voice.join" => &[
            "channel_id",
            "participant_id",
            "session_id",
            "room_id",
            "push",
            "backend",
        ],
        "voice.add_backend" => &[
            "channel_id",
            "backend",
            "capabilities",
            "session_ids",
            "playback_gate",
        ],
        "voice.connect" => &["channel_id", "backend", "participant_id"],
        "av.video_live"
        | "av.video_connect"
        | "av.video_disconnect"
        | "voice.client_disconnected"
        | "voice.barge_in"
        | "voice.leave"
        | "voice.clear_stt_buffer" => &["channel_id", "participant_id"],
        "voice.read" => &["channel_id", "calls", "stages"],
        "av.read" | "voice.settle" => &["channel_id"],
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

#[derive(Default)]
pub(crate) struct RealtimeStages(Arc<Recorder>);

impl RealtimeStages {
    pub(crate) fn build(
        &self,
        run: &Arc<Run>,
        spec: &Value,
    ) -> Result<AudioPipelineConfig, ChannelError> {
        let vad = Arc::new(Vad::from_steps(spec.get("vad"), Arc::clone(&self.0))?);
        let mut config = pipeline(run, spec, &self.0, vad)?;
        if spec.get("vad").is_none() {
            config.vad = None;
        }
        config.aec = echo::Echo::from_spec(spec, &self.0)?
            .map(|e| -> Arc<dyn roomkit::voice::AecProvider> { e });
        config.inbound_dsp_threads = optional(spec, "inbound_dsp_threads")?;
        Ok(config)
    }

    pub(crate) fn read(&self, spec: &Value) -> Result<Vec<Value>, Unreadable> {
        self.0.selected(spec).map_err(|e| e.to_string())
    }
}

fn pipeline(
    run: &Arc<Run>,
    spec: &Value,
    recorder: &Arc<Recorder>,
    vad: Arc<Vad>,
) -> Result<AudioPipelineConfig, ChannelError> {
    let mut config = RecordingConfig::default();
    if let Some(mode) = optional(&spec["recorder"], "mode")? {
        config.mode = mode;
    }
    let mut pipeline = AudioPipelineConfig {
        recorder: spec
            .get("recorder")
            .map(|_| -> Arc<dyn roomkit::voice::AudioRecorder> {
                Arc::<Recorder>::clone(recorder)
            }),
        recording_config: spec.get("recorder").map(|_| config),
        vad: (spec.get("vad").is_some() || spec.get("stt").is_none()).then_some(vad),
        vad_config: spec.get("vad_config").map(stages::vad_config).transpose()?,
        dtmf: dtmf::detector(spec, recorder)?,
        turn_detector: turns::Detector::from_spec(run, spec, recorder)?,
        agc: channel_stages::Filter::from_spec(spec, "agc", recorder)?
            .map(|p| -> Arc<dyn roomkit::voice::AgcProvider> { p }),
        denoiser: channel_stages::Filter::from_spec(spec, "denoiser", recorder)?
            .map(|p| -> Arc<dyn roomkit::voice::pipeline::DenoiserProvider> { p }),
        diarization: channel_stages::Speakers::from_spec(spec, recorder)?,
        dtmf_redaction: dtmf::redaction(spec)?,
        ..Default::default()
    };
    if let Some(wait) = optional(spec, "turn_incomplete_wait_ms")? {
        pipeline.turn_incomplete_wait_ms = wait;
    }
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
            output: channel_stages::output(&post)?,
        }));
    }
    Ok(pipeline)
}

fn session_ending(spec: &Value) -> Result<Option<roomkit::voice::SessionEnding>, ChannelError> {
    spec.get("session_ending")
        .map(|limits| {
            let delay = |key: &str| {
                limits[key]
                    .as_f64()
                    .map(std::time::Duration::try_from_secs_f64)
                    .transpose()
            };
            Ok::<_, ChannelError>(roomkit::voice::SessionEnding {
                silence_seconds: delay("silence_seconds")?,
                unanswered_seconds: delay("unanswered_seconds")?,
                max_duration_seconds: delay("max_duration_seconds")?,
            })
        })
        .transpose()
}

fn bridge(spec: &Value) -> Result<Option<roomkit::voice::AudioBridgeConfig>, ChannelError> {
    spec.get("bridge")
        .filter(|v| v.as_bool() != Some(false))
        .map(|v| {
            let mut c = roomkit::voice::AudioBridgeConfig::default();
            if let Some(enabled) = optional(v, "enabled")? {
                c.enabled = enabled;
            }
            if let Some(limit) = optional(v, "max_participants")? {
                c.max_participants = limit;
            }
            if let Some(strategy) = optional(v, "mixing_strategy")? {
                c.mixing_strategy = strategy;
            }
            Ok::<_, ChannelError>(c)
        })
        .transpose()
}

async fn open(run: &Arc<Run>, spec: &Value) -> Result<(), ChannelError> {
    let tts = Arc::new(Tts::from_spec(
        run,
        spec.get("tts").filter(|s| !s.is_null()),
    )?);
    let room: RoomId = field(spec, "room_id")?;
    let id: ChannelId = field(spec, "channel_id")?;
    let recorder = Arc::new(Recorder::default());
    let echo = echo::Echo::from_spec(spec, &recorder)?;
    let transport = transport::new(Arc::downgrade(run), spec)?;
    let partials = optional(spec, "partials")?;
    let stt = optional::<std::collections::VecDeque<String>>(spec, "transcripts")?.map(
        |words| -> Arc<dyn roomkit::voice::SttProvider> {
            Arc::new(Stt(Mutex::new(words), partials))
        },
    );
    let vad = Arc::new(Vad::from_steps(spec.get("vad"), Arc::clone(&recorder))?);
    let vad_resets =
        (spec.get("vad").is_some() || spec.get("stt").is_none()).then(|| vad.resets.subscribe());
    let recognizer = spec
        .get("stt")
        .map(|spec| recognizer::Scripted::from_spec(run, spec))
        .transpose()?;
    let detector = interruption::Detector::parse(spec)?;
    let options = VoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            aec: echo
                .clone()
                .map(|e| -> Arc<dyn roomkit::voice::AecProvider> { e }),
            ..pipeline(run, spec, &recorder, vad)?
        }),
        stt: stt.or_else(|| {
            recognizer
                .clone()
                .map(|s| -> Arc<dyn roomkit::voice::SttProvider> { s })
        }),
        pipeline_speakers: optional(spec, "pipeline_speakers")?.unwrap_or(false),
        stt_mode: optional(spec, "stt_mode")?.unwrap_or_default(),
        tts_mode: optional(spec, "tts_mode")?.unwrap_or_default(),
        batch_mode: optional(spec, "batch_mode")?.unwrap_or(false),
        max_sentences: optional(spec, "max_sentences")?,
        session_ending: session_ending(spec)?,

        tts: (!spec.get("tts").is_some_and(Value::is_null)).then(|| tts.provider()),
        tts_context: optional(spec, "tts_context")?.unwrap_or_default(),
        backend: Some(Arc::<Transport>::clone(&transport)),
        bridge: bridge(spec)?,

        interruption: interruption::config(spec, detector.clone())?,
        barge_in_threshold_ms: optional(spec, "barge_in_threshold_ms")?.unwrap_or(200),
        ..Default::default()
    };
    let kit = run.kit();
    let channel = av::register(run, id.clone(), &transport, options, spec)?;
    let binding = kit
        .attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (tx, stopped) = watch::channel(HashMap::<String, usize>::new());
    kit.on("recording_stopped", move |event| {
        if let Some(id) = event.data.get("session_id").and_then(Value::as_str) {
            tx.send_modify(|seen| *seen.entry(id.to_owned()).or_default() += 1);
        }
        async {}
    })?;
    let fixture = Fixture {
        turn_wait: optional::<f64>(spec, "turn_incomplete_wait_ms")?
            .filter(|_| run.clock.is_none())
            .map(|ms| std::time::Duration::try_from_secs_f64(ms / 1000.0))
            .transpose()?,
        tts,
        detector,
        echo_activity: echo.as_ref().map(|e| e.active.subscribe()),
        channel,
        binding,
        sessions: Mutex::default(),
        history: Mutex::default(),
        recorder,
        vad_resets,
        recognizer,
        batch: optional(spec, "batch_mode")?.unwrap_or(false),
        transports: Mutex::new(HashMap::from([("primary".into(), Arc::clone(&transport))])),
        pushed: Mutex::default(),
        transport,
        stopped: spec.get("recorder").map(|_| stopped),
    };
    for participant in field::<Vec<String>>(spec, "participants")? {
        fixture.bind(run, participant, &Value::Null).await?;
    }
    lock(&run.recording_channels).insert(id.to_string(), Arc::new(fixture));
    Ok(())
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let result = match name {
        "voice.recording_lifecycle" => notifications::run(spec).await,
        "voice.transport_taps" => debug_taps::transport(spec),
        "voice.vad_segment_taps" => debug_taps::vad_segments(spec),
        "voice.diagnostic_pcm8" => debug_taps::encoding::run(spec),
        "voice.outbound_taps" => debug_taps::outbound(spec),
        "voice.debug_takes" => debug_taps::run(spec),
        "voice.reset_pipeline" => reset::run(spec),
        "voice.playback" => playback::run(spec),
        "voice.detection_audio" => playback::detection(spec),
        "voice.aec_lifecycle" => lifecycle::run(spec),
        "voice.process_inbound" => capture::process(spec).await,
        "voice.process_outbound" => format::process(spec),
        "av.webrtc" => av::webrtc(spec),
        "av.record_session" => av::record_session(run, spec).await,
        "av.incoming_video" => av::incoming_video(run, spec).await,
        "voice.open" | "av.open" => open(run, spec).await.map(|()| Value::Null),
        _ => {
            let id: String = field(spec, "channel_id")?;
            let fixture = lock(&run.recording_channels)
                .get(&id)
                .cloned()
                .ok_or_else(|| format!("unknown voice channel {id}"))?;
            fixture.run(run, name, spec).await
        }
    };
    match result {
        Err(error) if error.is::<roomkit::voice::VoiceSessionEndedError>() => {
            Ok(Err(crate::errors::named("session_ended")))
        }
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::Unsupported) =>
        {
            Ok(Err(crate::errors::named(
                if name == "voice.set_stt_language" {
                    "language_override_unsupported"
                } else {
                    "not_supported"
                },
            )))
        }
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::InvalidInput) =>
        {
            Ok(Err(crate::errors::named("invalid_argument")))
        }
        Err(error) if error.is::<roomkit::ClassedError>() => {
            match error
                .downcast_ref::<roomkit::ClassedError>()
                .map(roomkit::ClassedError::class)
            {
                Some("ScriptedProviderError") => Ok(Err(crate::errors::named("provider_failed"))),
                Some("BridgeFull") => Ok(Err(crate::errors::named("bridge_full"))),
                Some("NotImplementedError") => Ok(Err(crate::errors::named("not_supported"))),
                Some("ValueError") => Ok(Err(crate::errors::named("invalid_argument"))),
                _ => Err(error.to_string()),
            }
        }
        other => other.map(Ok).map_err(|e| e.to_string()),
    }
}

pub(crate) fn trace_emitter(
    fixture: &Fixture,
    participant: &str,
) -> Option<(crate::protocol_trace::Emitter, String)> {
    let members = lock(&fixture.sessions);
    let member = members.get(participant)?;
    Some((
        lock(&fixture.transport.trace).clone()?,
        member.session.id.clone(),
    ))
}
