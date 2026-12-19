//! Direct forwarding and per-listener mixes between voice sessions (RFC §12.7).
mod mix;
#[cfg(test)]
mod tests;
use super::{
    AudioChunk, AudioFrame, ResamplerProvider, VoiceBackend, VoiceSession,
    pipeline::SincResamplerProvider,
};
use crate::{
    ChannelError,
    clock::{Clock, TokioClock},
    model::RoomId,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// Mix already aligned windows at the listener's output rate.
pub trait MixerProvider: Send + Sync {
    /// Mixer implementation.
    fn name(&self) -> &str;
    /// Combine the nonempty, equally sized input windows.
    ///
    /// # Errors
    /// A window cannot be decoded or mixed.
    fn mix(&self, frames: &[AudioFrame]) -> Result<AudioFrame, ChannelError>;
}

/// Settings shared by the rooms of a bridge.
#[derive(Clone)]
pub struct AudioBridgeConfig {
    /// Forward audio when enabled.
    pub enabled: bool,
    /// Maximum sessions in each room.
    pub max_participants: usize,
    /// Direct forwarding ("forward") or 20 ms windows ("mix").
    pub mixing_strategy: String,
    /// Override the default PCM16 mixer.
    pub mixer: Option<Arc<dyn MixerProvider>>,
}
impl Default for AudioBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_participants: 10,
            mixing_strategy: "forward".into(),
            mixer: None,
        }
    }
}
impl std::fmt::Debug for AudioBridgeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AudioBridgeConfig")
            .field("enabled", &self.enabled)
            .field("max_participants", &self.max_participants)
            .field("mixing_strategy", &self.mixing_strategy)
            .field("mixer", &self.mixer.as_ref().map(|p| p.name()))
            .finish()
    }
}
pub(super) type Filter = Arc<dyn Fn(&VoiceSession, AudioFrame) -> Option<AudioFrame> + Send + Sync>;
pub(super) type Processor =
    Arc<dyn Fn(&VoiceSession, AudioFrame) -> Result<AudioChunk, ChannelError> + Send + Sync>;
type Participant = (Arc<VoiceSession>, Arc<dyn VoiceBackend>);
#[derive(Clone)]
struct Listener {
    admitted: Arc<AtomicBool>,
    session: Arc<VoiceSession>,
    backend: Arc<dyn VoiceBackend>,
    rate: u32,
}
impl Listener {
    fn active(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }
}
#[derive(Default)]
struct Room {
    members: HashMap<String, Listener>,
    windows: mix::Windows,
    timer: Option<tokio::task::AbortHandle>,
    runtime: Option<tokio::runtime::Handle>,
}
impl Drop for Room {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
    }
}
struct State {
    rooms: HashMap<RoomId, Room>,
    seats: super::seats::Seats,
    filter: Option<Filter>,
    processor: Option<Processor>,
    clock: Arc<dyn Clock>,
}
struct Inner {
    config: AudioBridgeConfig,
    state: Mutex<State>,
    resampler: SincResamplerProvider,
}

/// A room-local bridge. No listener receives its own microphone.
#[derive(Clone)]
pub struct AudioBridge(Arc<Inner>);
impl std::fmt::Debug for AudioBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AudioBridge")
            .field("config", self.config())
            .finish_non_exhaustive()
    }
}
fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}
fn leg(source: &str, target: &str) -> String {
    format!("{}:{source}:{target}", source.len())
}

impl AudioBridge {
    /// Make a bridge with direct forwarding by default.
    #[must_use]
    pub fn new(config: Option<AudioBridgeConfig>) -> Self {
        Self(Arc::new(Inner {
            config: config.unwrap_or_default(),
            state: Mutex::new(State {
                rooms: HashMap::new(),
                seats: super::seats::Seats::default(),
                filter: None,
                processor: None,
                clock: Arc::new(TokioClock),
            }),
            resampler: SincResamplerProvider::default(),
        }))
    }
    /// Effective room settings.
    pub fn config(&self) -> &AudioBridgeConfig {
        &self.0.config
    }
    pub(super) fn set_clock(&self, clock: Arc<dyn Clock>) {
        lock(&self.0.state).clock = clock;
    }
    /// Filter the processed microphone frame once before fan-out.
    pub fn set_frame_filter(&self, r#fn: Option<Filter>) {
        lock(&self.0.state).filter = r#fn;
    }
    /// Prepare one frame per listener immediately before delivery.
    pub fn set_frame_processor(&self, r#fn: Option<Processor>) {
        lock(&self.0.state).processor = r#fn;
    }
    /// Join one transport to the room.
    ///
    /// # Errors
    /// The session belongs to another room or this room is full.
    pub fn add_session(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        backend: Arc<dyn VoiceBackend>,
    ) -> Result<(), ChannelError> {
        if &session.routing_room() != room_id {
            return Err("bridge session belongs to another room".into());
        }
        self.reserve(session, room_id, backend, Arc::new(AtomicBool::new(true)))
    }
    pub(super) fn hold(&self, seat: &Arc<super::seats::Seat>) -> Result<(), ChannelError> {
        let mut state = lock(&self.0.state);
        let used = state.rooms.get(&seat.room).map_or(0, |r| r.members.len());
        state.seats.hold(seat, used, self.config().max_participants)
    }
    pub(super) fn reserve(
        &self,
        session: Arc<VoiceSession>,
        room_id: &RoomId,
        backend: Arc<dyn VoiceBackend>,
        admitted: Arc<AtomicBool>,
    ) -> Result<(), ChannelError> {
        let rate = {
            let meta = lock(&session.metadata);
            meta.get("output_sample_rate")
                .or_else(|| meta.get("input_sample_rate"))
                .and_then(serde_json::Value::as_u64)
                .and_then(|r| u32::try_from(r).ok())
                .unwrap_or(16000)
        };
        let mut state = lock(&self.0.state);
        if state.rooms.values().any(|r| {
            r.members
                .get(&session.id)
                .is_some_and(|m| !Arc::ptr_eq(&session, &m.session))
        }) {
            return Err("another bridge session already owns this id".into());
        }
        let room = state.rooms.get(room_id);
        if !room.is_some_and(|r| r.members.contains_key(&session.id)) {
            let used = room.map_or(0, |r| r.members.len());
            state
                .seats
                .check(&session.id, room_id, used, self.config().max_participants)?;
        }
        state.seats.consume(&session.id, room_id);
        let room = state.rooms.entry(room_id.clone()).or_default();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            room.runtime = Some(handle);
        }
        room.members.insert(
            session.id.clone(),
            Listener {
                admitted,
                session,
                backend,
                rate,
            },
        );
        Ok(())
    }
    /// Remove the session, its queued windows and all its resampler histories.
    pub fn remove_session(&self, session_id: &str) {
        let mut state = lock(&self.0.state);
        state.rooms.retain(|_, room| {
            if room.members.remove(session_id).is_some() {
                room.windows.remove(session_id);
                for peer in room.members.keys() {
                    self.0.resampler.reset(Some(&leg(session_id, peer)));
                    self.0.resampler.reset(Some(&leg(peer, session_id)));
                }
            }
            !room.members.is_empty()
        });
    }
    /// Number of current participants in the room.
    pub fn get_participant_count(&self, room_id: &RoomId) -> usize {
        lock(&self.0.state)
            .rooms
            .get(room_id)
            .map_or(0, |r| r.members.values().filter(|l| l.active()).count())
    }
    /// Snapshot of sessions and their transports.
    pub fn get_bridged_sessions(&self, room_id: &RoomId) -> Vec<Participant> {
        lock(&self.0.state)
            .rooms
            .get(room_id)
            .into_iter()
            .flat_map(|r| r.members.values())
            .filter(|l| l.active())
            .map(|l| (Arc::clone(&l.session), Arc::clone(&l.backend)))
            .collect()
    }
    /// Find the transport of a bridged session.
    pub fn get_session_backend(&self, session_id: &str) -> Option<Arc<dyn VoiceBackend>> {
        lock(&self.0.state).rooms.values().find_map(|room| {
            room.members
                .get(session_id)
                .filter(|l| l.active())
                .map(|l| Arc::clone(&l.backend))
        })
    }
    /// Release every room, pending mix and conversion stream.
    pub fn close(&self) {
        lock(&self.0.state).rooms.clear();
        self.0.resampler.reset(None);
    }

    /// Route a processed source frame to each other listener in the same room.
    pub fn forward(&self, session: &VoiceSession, frame: AudioFrame) {
        self.forward_in(session, frame, &session.routing_room(), None);
    }

    // Retain the sending admission across user hooks. Even a return trip to
    // the same room must not deliver frames from the previous conversation.
    pub(super) fn forward_in(
        &self,
        session: &VoiceSession,
        frame: AudioFrame,
        room_id: &RoomId,
        admission: Option<&Arc<AtomicBool>>,
    ) {
        if !self.config().enabled {
            return;
        }
        let filter = lock(&self.0.state).filter.clone();
        let frame = if let Some(filter) = filter {
            let Some(frame) = filter(session, frame) else {
                return;
            };
            frame
        } else {
            frame
        };
        let mut jobs = Vec::new();
        {
            let mut state = lock(&self.0.state);
            let clock = Arc::clone(&state.clock);
            let Some(room) = state.rooms.get_mut(room_id) else {
                return;
            };
            if room.members.get(&session.id).is_none_or(|m| {
                !m.active()
                    || !std::ptr::eq(m.session.as_ref(), session)
                    || admission.is_some_and(|a| !Arc::ptr_eq(a, &m.admitted))
            }) {
                return;
            }
            for (id, listener) in &room.members {
                if id == &session.id || !listener.active() {
                    continue;
                }
                let input = if listener.rate == frame.sample_rate {
                    frame.clone()
                } else {
                    match self.0.resampler.resample(
                        &frame,
                        listener.rate,
                        frame.channels,
                        frame.sample_width,
                        &leg(&session.id, id),
                    ) {
                        Ok(frame) => frame,
                        Err(error) => {
                            tracing::warn!(%error,"bridge resampling failed");
                            continue;
                        }
                    }
                };
                if self.config().mixing_strategy == "mix" {
                    room.windows.hold(&session.id, id, input);
                } else {
                    jobs.push((listener.clone(), input));
                }
            }
            if self.config().mixing_strategy == "mix"
                && room.members.len() > 1
                && room.timer.is_none()
            {
                self.start(room_id, room, clock);
            }
        }
        for (target, frame) in jobs {
            self.deliver(target, frame);
        }
    }

    fn deliver(&self, target: Listener, frame: AudioFrame) {
        let processor = {
            let state = lock(&self.0.state);
            if !state.contains(&target) {
                return;
            }
            state.processor.clone()
        };
        let chunk = match processor {
            Some(process) => process(&target.session, frame),
            None => Ok(AudioChunk {
                sample_rate: frame.sample_rate,
                channels: frame.channels,
                ..AudioChunk::new(frame.data)
            }),
        };
        if !lock(&self.0.state).contains(&target) {
            return;
        }
        if let Err(error) = chunk.and_then(|c| target.backend.send_audio_sync(target.session, c)) {
            tracing::warn!(%error,"bridge delivery failed");
        }
    }
    fn start(&self, id: &RoomId, room: &mut Room, clock: Arc<dyn Clock>) {
        let Some(runtime) = room
            .runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            tracing::warn!("mixing requires a Tokio runtime");
            return;
        };
        let weak = Arc::downgrade(&self.0);
        let id = id.clone();
        let period = Duration::from_millis(mix::WINDOW_MS);
        let mut next = clock.now() + period;
        room.timer = Some(
            runtime
                .spawn(async move {
                    let mut idle = 0;
                    loop {
                        clock
                            .sleep(next.saturating_duration_since(clock.now()))
                            .await;
                        let Some(inner) = weak.upgrade() else {
                            return;
                        };
                        let bridge = Self(inner);
                        let jobs = {
                            let mut state = lock(&bridge.0.state);
                            let Some(room) = state.rooms.get_mut(&id) else {
                                return;
                            };
                            let frames = room.windows.take();
                            idle = if frames.is_empty() { idle + 1 } else { 0 };
                            if idle >= mix::IDLE_WINDOWS {
                                room.timer = None;
                                return;
                            }
                            frames
                                .into_iter()
                                .filter_map(|(id, frames)| {
                                    Some((room.members.get(&id)?.clone(), frames))
                                })
                                .collect::<Vec<_>>()
                        };
                        for (listener, frames) in jobs {
                            match mix::window(bridge.config().mixer.as_deref(), frames) {
                                Ok(Some(frame)) => bridge.deliver(listener, frame),
                                Ok(None) => {}
                                Err(error) => tracing::warn!(%error,"voice mix failed"),
                            }
                        }
                        next += period;
                        if next <= clock.now() {
                            next = clock.now() + period;
                        }
                    }
                })
                .abort_handle(),
        );
    }
}

impl State {
    fn contains(&self, listener: &Listener) -> bool {
        self.rooms.values().any(|room| {
            room.members
                .get(&listener.session.id)
                .is_some_and(|m| m.active() && Arc::ptr_eq(&m.admitted, &listener.admitted))
        })
    }
}
