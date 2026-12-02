//! Per-session audio, provider callbacks and their handshake boundary.
mod input;
mod rates;
mod subscriptions;
use rates::Rates;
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
    time::Duration,
};
use tokio::sync::watch;

#[derive(Debug)]
enum Signal {
    Audio(Bytes),
    Transcription(String, TranscriptionRole, bool),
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
    input: Option<Pending<Bytes>>,
    provider: Option<Pending<Signal>>,
}
pub(crate) struct SessionFlows {
    handshake: Mutex<Handshake>,
    rates: Mutex<Rates>,
    input: tokio::sync::Mutex<()>,
    playback: Mutex<playback::Playback>,
    transcript: tokio::sync::Mutex<()>,
    idle: watch::Sender<bool>,
    drained: watch::Sender<bool>,
    binding: Mutex<Option<roomkit::model::ChannelBinding>>,
    levels: Mutex<(Option<tokio::time::Instant>, Option<tokio::time::Instant>)>,
}

impl SessionFlows {
    pub(crate) fn new(deferred: bool) -> Self {
        Self {
            handshake: Mutex::new(Handshake {
                input: Some(Pending::default()),
                provider: deferred.then(|| Pending {
                    frames: VecDeque::new(),
                    bytes: 0,
                }),
            }),
            rates: Mutex::default(),
            input: tokio::sync::Mutex::default(),
            playback: Mutex::default(),
            transcript: tokio::sync::Mutex::default(),
            idle: watch::Sender::new(true),
            drained: watch::Sender::new(true),
            binding: Mutex::default(),
            levels: Mutex::default(),
        }
    }
}

impl SessionFlows {
    fn output_muted(&self) -> bool {
        lock(&self.binding).as_ref().is_some_and(|b| b.output_muted)
    }
    fn input_muted(&self) -> bool {
        lock(&self.binding)
            .as_ref()
            .is_some_and(|b| b.muted || !b.access.writes())
    }
    pub(crate) fn stop(&self) {
        *lock(&self.handshake) = Handshake::default();
        lock(&self.playback).stop(self);
    }
    pub(crate) async fn await_playback(&self) {
        let mut drained = self.drained.subscribe();
        drop(drained.wait_for(|done| *done).await);
    }
}

impl Inner {
    async fn receive_signal(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        signal: Signal,
    ) -> Result<(), ChannelError> {
        if *entry.ending.borrow() {
            return Ok(());
        }
        let size = match &signal {
            Signal::Audio(data) => data.len(),
            Signal::Response(_) | Signal::Speech(_) | Signal::Transcription(..) => 0,
        };
        {
            let mut handshake = lock(&entry.flows.handshake);
            if let Some(pending) = &mut handshake.provider {
                if pending.frames.len() < 500
                    && pending.bytes.saturating_add(size) <= 2 * 1024 * 1024
                {
                    pending.frames.push_back(signal);
                    pending.bytes += size;
                    return Ok(());
                }
                drop(handshake);
                self.fail_start(entry, "Provider startup event buffer exceeded");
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
                Ok(context) => *lock(&entry.flows.binding) = context.get_binding(&self.id).cloned(),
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
                if let Signal::Audio(bytes) = &signal {
                    pending.bytes -= bytes.len();
                }
                signal
            };
            self.handle_signal(entry, signal).await?;
        }
        Ok(())
    }
}

/// Options for a room's realtime idle wait.
#[derive(Clone, Debug)]
pub struct WaitIdleOptions {
    /// Maximum wait per selected session.
    pub timeout: Duration,
    /// Select sessions by id, or wait on every session in the room.
    pub session_ids: Option<Vec<String>>,
}
impl Default for WaitIdleOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
            session_ids: None,
        }
    }
}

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

    /// Wait for already queued output without waiting for the model's next response.
    #[doc(hidden)]
    pub async fn drain_playback(&self, session: &VoiceSession) {
        if let Some(entry) = self.0.entry(session) {
            entry.flows.await_playback().await;
        }
    }
}
