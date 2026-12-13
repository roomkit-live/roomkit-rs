//! Per-session audio, provider callbacks and their handshake boundary.
mod input;
mod position;
mod processing;
mod recording;
pub(crate) use processing::Processing;
mod rates;
mod subscriptions;
mod transcripts;
use rates::Rates;
use transcripts::Words;
mod delegation;
pub(crate) use delegation::Ledger;
mod playback;
mod signals;
use crate::{
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions, TranscriptionRole, channel::Inner,
    lifecycle::Entry, mock::lock,
};
use bytes::Bytes;
use roomkit::{ChannelError, model::RoomId, voice::VoiceSession};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Debug)]
enum Signal {
    Audio(Bytes, u64),
    ToolCall(crate::calls::Call),
    CancelCalls(Vec<String>),
    Transcription(Words),
    Delegation {
        id: String,
        target: crate::DelegationTarget,
        depth: u32,
    },
    Speech(bool),
    Response(bool),
}

#[derive(Default)]
struct Pending<T> {
    frames: VecDeque<T>,
    bytes: usize,
}
#[derive(Default)]
struct Handshake {
    input: Option<Pending<(Bytes, u64)>>,
    provider: Option<Pending<Signal>>,
    transport_ready: bool,
}
pub(crate) struct SessionFlows {
    pub(crate) heard_depth: std::sync::atomic::AtomicU32,
    handshake: Mutex<Handshake>,
    start_report: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    rates: Mutex<Rates>,
    input: tokio::sync::Mutex<()>,
    playback: Mutex<playback::Playback>,
    transcripts: transcripts::Transcripts,
    idle: watch::Sender<bool>,
    drained: watch::Sender<bool>,
    binding: Mutex<Option<roomkit::model::ChannelBinding>>,
    levels: Mutex<(Option<tokio::time::Instant>, Option<tokio::time::Instant>)>,
}

pub(crate) fn in_transcript(id: &str) -> bool {
    transcripts::Transcripts::within(id)
}

impl SessionFlows {
    pub(crate) fn new(deferred: bool) -> Self {
        Self {
            heard_depth: std::sync::atomic::AtomicU32::new(0),
            handshake: Mutex::new(Handshake {
                transport_ready: false,
                input: Some(Pending::default()),
                provider: deferred.then(|| Pending {
                    frames: VecDeque::new(),
                    bytes: 0,
                }),
            }),
            start_report: Mutex::default(),
            rates: Mutex::default(),
            input: tokio::sync::Mutex::default(),
            playback: Mutex::default(),
            transcripts: transcripts::Transcripts::default(),
            idle: watch::Sender::new(true),
            drained: watch::Sender::new(true),
            binding: Mutex::default(),
            levels: Mutex::default(),
        }
    }
}

impl SessionFlows {
    pub(crate) fn mark_transport_ready(&self) {
        lock(&self.handshake).transport_ready = true;
    }

    pub(crate) async fn finish_transcripts(&self) {
        self.transcripts.finish().await;
    }
    pub(crate) fn earlier_words(&self) -> impl Future<Output = ()> + use<> {
        self.transcripts.earlier()
    }
    pub(crate) fn update_idle(&self, entry: &Entry) {
        lock(&self.playback).publish_idle(entry);
    }
    fn output_muted(&self) -> bool {
        lock(&self.binding).as_ref().is_some_and(|b| b.output_muted)
    }
    pub(crate) fn update_binding(&self, binding: &roomkit::model::ChannelBinding) {
        *lock(&self.binding) = Some(binding.clone());
    }
    fn input_muted(&self) -> bool {
        lock(&self.binding)
            .as_ref()
            .is_some_and(|b| b.muted || !b.access.writes())
    }
    pub(crate) fn stop(&self) -> Vec<crate::calls::Call> {
        let pending = std::mem::take(&mut *lock(&self.handshake)).provider;
        lock(&self.playback).stop(self);
        pending
            .into_iter()
            .flat_map(|pending| pending.frames)
            .filter_map(|signal| match signal {
                Signal::ToolCall(call) => Some(call),
                Signal::Audio(..)
                | Signal::Speech(_)
                | Signal::Response(_)
                | Signal::Delegation { .. }
                | Signal::CancelCalls(_)
                | Signal::Transcription(_) => None,
            })
            .collect()
    }
    pub(crate) async fn await_playback(&self) {
        let mut drained = self.drained.subscribe();
        drop(drained.wait_for(|done| *done).await);
    }
}

impl Inner {
    pub(crate) async fn provider_call(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        call: crate::calls::Call,
    ) -> Result<(), ChannelError> {
        self.receive_signal(entry, Signal::ToolCall(call)).await
    }
    pub(crate) async fn provider_cancellation(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        ids: Vec<String>,
    ) -> Result<(), ChannelError> {
        self.receive_signal(entry, Signal::CancelCalls(ids)).await
    }

    async fn receive_signal(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        signal: Signal,
    ) -> Result<(), ChannelError> {
        if *entry.ending.borrow() {
            match signal {
                Signal::ToolCall(call) => self.start_call(entry, call),
                Signal::Transcription(words) if entry.published() && words.done => {
                    self.retain_words(entry, words);
                }
                Signal::Audio(..)
                | Signal::Speech(_)
                | Signal::Response(_)
                | Signal::Delegation { .. }
                | Signal::CancelCalls(_)
                | Signal::Transcription(_) => {}
            }
            return Ok(());
        }
        let mut signal = signal;
        if let Signal::Audio(_, epoch) = &mut signal {
            *epoch = entry.recording_epoch();
        }
        let size = match &signal {
            Signal::Audio(data, _) => data.len(),
            Signal::Response(_)
            | Signal::ToolCall(_)
            | Signal::CancelCalls(_)
            | Signal::Speech(_)
            | Signal::Transcription(_)
            | Signal::Delegation { .. } => 0,
        };
        let starting_duplex = !entry.published() && self.provider.full_duplex();
        {
            let mut handshake = lock(&entry.flows.handshake);
            let waiting = !handshake.transport_ready;
            if let Some(pending) = &mut handshake.provider {
                // A duplex provider can stream silence throughout ringing
                // (§12.4.1). Keep pauses once the greeting or transport starts.
                if waiting
                    && starting_duplex
                    && pending.bytes == 0
                    && matches!(&signal, Signal::Audio(data, _) if !signals::audible(data))
                {
                    return Ok(());
                }
                if pending.frames.len() < 500
                    && pending.bytes.saturating_add(size) <= 2 * 1024 * 1024
                {
                    pending.frames.push_back(signal);
                    pending.bytes += size;
                    return Ok(());
                }
                drop(handshake);
                self.fail_start(entry, "Provider startup event buffer exceeded");
                if let Signal::ToolCall(call) = signal {
                    self.start_call(entry, call);
                }
                return Ok(());
            }
        }
        self.handle_signal(entry, signal).await
    }

    pub(crate) async fn open_flows(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
    ) -> Result<(), ChannelError> {
        let wiring = lock(&self.wiring).clone();
        if let Some(wiring) = wiring {
            match wiring.env.context(&entry.session.room_id, None).await {
                Ok(context) => {
                    // A live binding update may have arrived during the store read.
                    if let Some(binding) = context.get_binding(&self.id) {
                        lock(&entry.flows.binding).get_or_insert_with(|| binding.clone());
                    }
                }
                Err(roomkit::RoomKitError::RoomNotFound(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.drain_input(entry).await
    }

    pub(crate) async fn release_signals(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
    ) -> Result<(), ChannelError> {
        loop {
            let signal = {
                let mut h = lock(&entry.flows.handshake);
                let Some(pending) = &mut h.provider else {
                    break;
                };
                let Some(signal) = pending.frames.pop_front() else {
                    h.provider = None;
                    break;
                };
                if let Signal::Audio(bytes, _) = &signal {
                    pending.bytes -= bytes.len();
                }
                signal
            };
            self.handle_signal(entry, signal).await?;
        }
        Ok(())
    }
}

pub use roomkit::voice::WaitIdleOptions;

impl RealtimeVoiceChannel {
    /// Wait until the selected sessions have finished speaking and forwarding audio.
    ///
    /// # Errors
    /// A busy session that exceeds the deadline returns an elapsed timeout.
    pub async fn wait_idle(
        &self,
        room_id: &RoomId,
        options: &WaitIdleOptions,
    ) -> Result<(), tokio::time::error::Elapsed> {
        for session in self.get_room_sessions(room_id) {
            if options
                .session_ids
                .as_ref()
                .is_some_and(|ids| !ids.contains(&session.id))
            {
                continue;
            }
            if let Some(entry) = self.0.entry(&session) {
                let mut idle = entry.flows.idle.subscribe();
                if !*idle.borrow() {
                    drop(
                        tokio::time::timeout(options.timeout, idle.wait_for(|ready| *ready))
                            .await?,
                    );
                }
            }
        }
        Ok(())
    }

    /// Drain queued transcripts, tool calls and playback without waiting for the next provider response.
    #[doc(hidden)]
    pub async fn drain_media(&self, session: &VoiceSession) {
        if let Some(entry) = self.0.entry(session) {
            entry.delegations.drain().await;
            entry.flows.transcripts.wait().await;
            let mut tasks = lock(&entry.calls).tasks();
            drop(tasks.wait_for(|count| *count == 0).await);
            entry.flows.await_playback().await;
        }
        self.0.drain_late_calls(session).await;
        self.0.drain_spared(&session.id).await;
    }
}
