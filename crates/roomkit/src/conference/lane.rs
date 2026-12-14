//! Each publication owns its queue and worker. Slow recognition on one
//! microphone cannot hold up the service callbacks for the other tracks.
use super::{ConferenceChannel, ConferenceTrack};
use crate::{
    ChannelError, ConversationStore, HookTrigger, ProcessInboundOptions, TurnPayload,
    model::{ChannelType, InboundMessage, ParticipantId, RoomId, TextContent},
    tasks::{Marks, Unit},
    voice::{AudioFrame, AudioFrameOptions, AudioPipeline, SttAudio, pipeline::VadEventType},
};
use serde_json::json;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock, PoisonError},
};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

/// Monotonic seconds at the two speech boundaries, excluding STT latency.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UtteranceTiming {
    /// Start of speech.
    pub started_at: f64,
    /// End of speech.
    pub ended_at: f64,
}
impl UtteranceTiming {
    /// Speech duration in milliseconds.
    pub fn duration_ms(&self) -> f64 {
        (self.ended_at - self.started_at) * 1000.0
    }
}

/// Text handed to the transcription hook before it enters the room.
#[derive(Clone, Debug, PartialEq)]
pub struct ConferenceTranscription {
    /// Source media track.
    pub track_id: String,
    /// Publishing participant.
    pub participant_id: ParticipantId,
    /// Room for this publication.
    pub room_id: RoomId,
    /// Recognized words, modifiable by the hook.
    pub text: String,
    /// Original speech boundaries.
    pub timing: UtteranceTiming,
}
impl TurnPayload for ConferenceTranscription {
    const TRIGGER: HookTrigger = HookTrigger::OnTranscription;
}

pub(super) fn now() -> f64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    ORIGIN.get_or_init(Instant::now).elapsed().as_secs_f64()
}

#[derive(Default, Debug)]
struct Queue {
    pending: Mutex<VecDeque<AudioFrame>>,
    notify: Notify,
    dropped: std::sync::atomic::AtomicU64,
    idle: watch::Sender<bool>,
}

/// A single microphone's input stream and backlog counters.
#[derive(Debug)]
pub struct ConferenceLane {
    /// The published track.
    pub track: ConferenceTrack,
    queue: Arc<Queue>,
    bound: usize,
    stop: watch::Sender<bool>,
}

impl ConferenceLane {
    pub(super) fn start<S: ConversationStore>(
        channel: &ConferenceChannel<S>,
        track: ConferenceTrack,
        pipeline: Arc<AudioPipeline>,
        unit: Unit,
    ) -> Arc<Self> {
        let queue = Arc::new(Queue {
            idle: watch::Sender::new(true),
            ..Default::default()
        });
        let (stop, mut closed) = watch::channel(false);
        let weak = Arc::downgrade(&channel.0);
        let lane = Arc::new(Self {
            track: track.clone(),
            queue: Arc::clone(&queue),
            bound: channel.0.options.max_queued_frames,
            stop,
        });
        tokio::spawn(Marks::current().with(unit).scoped(async move {
            let mut start = None;
            loop {
                let frame = {
                    let mut backlog = queue.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    let frame = backlog.pop_front();
                    if frame.is_none() {
                        queue.idle.send_replace(true);
                    }
                    frame
                };
                let process = async {
                    if let Some(frame) = frame {
                        if let Some(inner) = weak.upgrade() {
                            let channel = ConferenceChannel(inner);
                            if channel
                                .process(&track, &pipeline, &queue, frame, &mut start)
                                .await
                                .is_err()
                            {
                                tracing::warn!("conference audio processing failed");
                            }
                        }
                    } else {
                        queue.notify.notified().await;
                    }
                };
                tokio::select! {biased;_=closed.changed()=>break,()=process=>{}}
            }
            pipeline.release_stream(&track.id);
            queue.idle.send_replace(true);
        }));
        lane
    }

    pub(super) fn submit(&self, frame: AudioFrame) {
        let mut backlog = self
            .queue
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if backlog.len() >= self.bound {
            backlog.pop_front();
            self.queue
                .dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.queue.idle.send_replace(false);
        backlog.push_back(frame);
        self.queue.notify.notify_one();
    }

    /// Frames dropped to keep this track's queue bounded.
    pub fn dropped_frames(&self) -> u64 {
        self.queue
            .dropped
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    /// Whether the worker is receiving frames.
    pub fn running(&self) -> bool {
        !self.stop.is_closed() && !*self.stop.borrow()
    }
    /// Wait until all queued frames have been processed.
    pub async fn drain(&self) {
        let mut idle = self.queue.idle.subscribe();
        drop(idle.wait_for(|v| *v).await);
    }
    pub(super) async fn finished(&self) {
        self.stop.closed().await;
    }
    pub(super) fn stop(&self) {
        self.stop.send_replace(true);
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    async fn process(
        &self,
        track: &ConferenceTrack,
        pipe: &AudioPipeline,
        queue: &Arc<Queue>,
        frame: AudioFrame,
        start: &mut Option<(f64, f64)>,
    ) -> Result<(), ChannelError> {
        let output = pipe.process_inbound_stream(&track.id, &frame)?;
        if self.accepts(track, queue) {
            self.feed(track, &output.frame);
        }
        let vad = output.vad_event;
        if vad
            .as_ref()
            .is_some_and(|v| v.r#type == VadEventType::SpeechStart)
        {
            *start = Some((now(), 0.0));
            self.speech(track, true).await?;
        }
        if let Some((_, duration)) = start {
            let frame = &output.frame;
            let count = u32::try_from(frame.data.len())?;
            *duration += 1000.0 * f64::from(count)
                / (f64::from(frame.channels)
                    * f64::from(frame.sample_width)
                    * f64::from(frame.sample_rate));
            self.interrupt(track, *duration).await;
        }
        let Some(vad) = vad else { return Ok(()) };
        if vad.r#type != VadEventType::SpeechEnd {
            return Ok(());
        }
        let ended_at = now();
        let timing = UtteranceTiming {
            started_at: start.take().map_or(ended_at, |s| s.0),
            ended_at,
        };
        self.speech(track, false).await?;
        if let Some(bytes) = vad.audio_bytes.filter(|b| !b.is_empty()) {
            let audio = AudioFrame::new(
                bytes,
                AudioFrameOptions {
                    sample_rate: output.frame.sample_rate,
                    ..Default::default()
                },
            )?;
            self.transcribe(track, queue, audio, timing).await?;
        }
        Ok(())
    }

    async fn speech(&self, track: &ConferenceTrack, started: bool) -> Result<(), ChannelError> {
        let (trigger, code, action) = if started {
            (HookTrigger::OnSpeechStart, "speech_start", "started")
        } else {
            (HookTrigger::OnSpeechEnd, "speech_end", "stopped")
        };
        self.signal(
            &track.room_id,
            trigger,
            code,
            format!("Participant {} {action} speaking", track.participant_id),
            json!({"participant_id":track.participant_id,"track_id":track.id}),
        )
        .await
    }

    fn accepts(&self, track: &ConferenceTrack, queue: &Arc<Queue>) -> bool {
        self.state().rooms.get(&track.room_id).is_some_and(|a| {
            a.collecting
                && a.meeting
                    .lanes
                    .get(&track.id)
                    .is_some_and(|l| Arc::ptr_eq(&l.queue, queue))
        })
    }

    async fn transcribe(
        &self,
        track: &ConferenceTrack,
        queue: &Arc<Queue>,
        frame: AudioFrame,
        timing: UtteranceTiming,
    ) -> Result<(), ChannelError> {
        let lease = self.0.operations.read().await;
        let (stt, generation, mut retired) = {
            let state = self.state();
            let Some(stt) = state.media.stt.clone() else {
                return Ok(());
            };
            let generation = state.media.recognition.clone();
            (stt, generation.clone(), generation.subscribe())
        };
        // The model can keep this lane alive after its recognizer is removed.
        let result = tokio::select! {
            biased;
            _ = retired.changed() => return Ok(()),
            r = stt.transcribe(SttAudio::Frame(frame), None) => r?,
        };
        drop(retired);
        drop(lease);
        let active = || {
            self.accepts(track, queue) && self.state().media.recognition.same_channel(&generation)
        };
        let room = &track.room_id;
        if result.text.trim().is_empty() || !active() {
            return Ok(());
        }
        let kit = self.kit()?;
        let hooks = kit
            .inner
            .wiring()
            .channel_hooks(room, &self.0.id, &ChannelType::CONFERENCE);
        let decision = hooks
            .run(ConferenceTranscription {
                track_id: track.id.clone(),
                room_id: room.clone(),
                participant_id: track.participant_id.clone(),
                text: result.text.trim().into(),
                timing,
            })
            .await;
        let body = decision.payload.text;
        if decision.blocked.is_some() || body.is_empty() || !active() {
            return Ok(());
        }
        let mut message = InboundMessage::new(
            self.0.id.clone(),
            track.participant_id.to_string(),
            TextContent::new(body),
        );
        message
            .metadata
            .insert("conference_track_id".into(), json!(track.id));
        message
            .metadata
            .insert("source".into(), json!("conference"));
        kit.process_inbound(
            message,
            ProcessInboundOptions {
                room_id: Some(room.clone()),
                defer_delivery: true,
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }
}
