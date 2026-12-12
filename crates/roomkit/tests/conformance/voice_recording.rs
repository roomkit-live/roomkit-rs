//! Drive a cascaded channel with the corpus's microphone, recorder and speaker.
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
mod recognizer;
mod reset;
mod session;
mod stages;
mod synthesis;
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
pub(crate) struct Fixture {
    channel: VoiceChannel<crate::Store>,
    binding: ChannelBinding,
    sessions: Mutex<HashMap<String, members::Member>>,
    recorder: Arc<Recorder>,
    echo_activity: Option<watch::Receiver<std::collections::HashSet<String>>>,
    vad_resets: Option<watch::Receiver<HashMap<String, usize>>>,
    recognizer: Option<Arc<recognizer::Scripted>>,
    batch: bool,
    transport: Arc<Transport>,
    tts: Arc<Tts>,
    detector: Option<Arc<interruption::Detector>>,
    stopped: Option<watch::Receiver<HashMap<String, usize>>>,
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    Some(match call {
        "voice.open" => &[
            "channel_id",
            "room_id",
            "participants",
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
            "stt",
            "playback_gates",
            "playback_gate",
            "interruption",
            "barge_in_threshold_ms",
            "backchannels",
            "backchannel_decisions",
            "cancel_audio_gate",
        ],
        "voice.reset_pipeline" => &["streams"],
        "voice.debug_takes" => &["takes"],
        "voice.transport_taps" => &["blocks"],
        "voice.vad_segment_taps" => &["vad"],
        "voice.outbound_taps" => &["samples"],
        "voice.diagnostic_pcm8" => &["audio_bytes"],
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
        "voice.send_dtmf" => &["channel_id", "participant_id", "digit", "duration_ms"],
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
        "voice.join" => &["channel_id", "participant_id", "session_id"],
        "voice.barge_in" | "voice.leave" | "voice.clear_stt_buffer" => {
            &["channel_id", "participant_id"]
        }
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

async fn open(run: &Arc<Run>, spec: &Value) -> Result<(), ChannelError> {
    let tts = Arc::new(Tts::from_spec(run, spec.get("tts"))?);
    let room: RoomId = field(spec, "room_id")?;
    let id: ChannelId = field(spec, "channel_id")?;
    let recorder = Arc::new(Recorder::default());
    let echo = echo::Echo::from_spec(spec, &recorder)?;
    let transport = Arc::new(Transport {
        capabilities: dtmf::capabilities(spec)?,
        digits: Mutex::default(),
        played: echo::Played {
            enabled: optional(spec, "playback_callback")?.unwrap_or(false),
            continuous: optional(spec, "reference_continues")?.unwrap_or(false),
            feeds_own_reference: optional(spec, "feeds_aec_reference")?.unwrap_or(false),
            ..Default::default()
        },
        run: Arc::downgrade(run),
        gate: optional(spec, "playback_gate")?,
        gates: Mutex::new(optional(spec, "playback_gates")?.unwrap_or_default()),
        cancel_gate: optional(spec, "cancel_audio_gate")?,
        barge_in: Mutex::default(),
        cancelled: Mutex::default(),
        chunks: Mutex::default(),
        audio: Mutex::default(),
        playing: watch::channel(None).0,
    });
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
        batch_mode: optional(spec, "batch_mode")?.unwrap_or(false),
        tts: Some(Arc::<Tts>::clone(&tts)),
        tts_context: optional(spec, "tts_context")?.unwrap_or_default(),
        backend: Some(Arc::<Transport>::clone(&transport)),
        interruption: interruption::config(spec, detector.clone())?,
        barge_in_threshold_ms: optional(spec, "barge_in_threshold_ms")?.unwrap_or(200),
        ..Default::default()
    };
    let kit = run.kit();
    let channel = VoiceChannel::new(id.clone(), options)?;
    kit.register_channel(framework_aware(channel.clone()))?;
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
        tts,
        detector,
        echo_activity: echo.as_ref().map(|e| e.active.subscribe()),
        channel,
        binding,
        sessions: Mutex::default(),
        recorder,
        vad_resets,
        recognizer,
        batch: optional(spec, "batch_mode")?.unwrap_or(false),
        transport,
        stopped: spec.get("recorder").map(|_| stopped),
    };
    for participant in field::<Vec<String>>(spec, "participants")? {
        let session_id = optional(&spec["session_ids"], &participant)?
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        fixture.bind(participant, session_id)?;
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
        "voice.aec_lifecycle" => lifecycle::run(spec),
        "voice.process_inbound" => capture::process(spec).await,
        "voice.process_outbound" => format::process(spec),
        "voice.open" => open(run, spec).await.map(|()| Value::Null),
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
            Ok(Err(crate::errors::named("not_supported")))
        }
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
