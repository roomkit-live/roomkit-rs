//! Per-backend connection ownership and observations for voice scenarios.
use super::*;
use roomkit::voice::{
    AudioReceivedCallback, DtmfEvent, TransportDisconnectCallback, VoiceBackend, VoiceSessionState,
};
use std::sync::Weak;
pub(super) fn new(run: Weak<Run>, spec: &Value) -> Result<Arc<Transport>, ChannelError> {
    Ok(Arc::new(Transport {
        trace: Mutex::default(),
        video: std::sync::OnceLock::new(),
        connection: Connection::default(),
        ids: Mutex::new(optional(spec, "session_ids")?.unwrap_or_default()),
        rates: optional(spec, "sample_rates")?.unwrap_or_default(),
        fails: optional(spec, "playback_fails")?.unwrap_or_default(),
        capabilities: dtmf::capabilities(spec)?,
        digits: Mutex::default(),
        played: echo::Played {
            enabled: optional(spec, "playback_callback")?.unwrap_or(false),
            continuous: optional(spec, "reference_continues")?.unwrap_or(false),
            feeds_own_reference: optional(spec, "feeds_aec_reference")?.unwrap_or(false),
            ..Default::default()
        },
        run,
        gate: optional(spec, "playback_gate")?,
        gates: Mutex::new(optional(spec, "playback_gates")?.unwrap_or_default()),
        cancel_gate: optional(spec, "cancel_audio_gate")?,
        barge_in: Mutex::default(),
        cancelled: Mutex::default(),
        chunks: Mutex::default(),
        audio: Mutex::default(),
        playing: watch::channel(None).0,
    }))
}
type Ready = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;
type Digit = Arc<dyn Fn(Arc<VoiceSession>, DtmfEvent) + Send + Sync>;
#[derive(Default)]
pub(super) struct Connection {
    pub(super) ready: Mutex<Option<Ready>>,
    pub(super) audio: Mutex<Vec<AudioReceivedCallback>>,
    pub(super) digits: Mutex<Option<Digit>>,
    pub(super) end: Mutex<Option<TransportDisconnectCallback>>,
    pub(super) calls: Mutex<Vec<Value>>,
}
impl Transport {
    pub(super) fn log(&self, call: &str, session: &VoiceSession) {
        lock(&self.connection.calls)
            .push(json!({"call":call,"participant_id":session.participant_id}));
    }
    pub(super) fn originate(
        &self,
        room: &RoomId,
        pid: &ParticipantId,
        channel: &ChannelId,
    ) -> Arc<VoiceSession> {
        let id = lock(&self.ids)
            .get(pid.as_str())
            .cloned()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let session = Arc::new(VoiceSession::new(
            id.clone(),
            room.clone(),
            pid.clone(),
            channel.clone(),
            VoiceSessionOptions {
                state: VoiceSessionState::Active,
                metadata: self.rates.get(pid.as_str()).cloned().unwrap_or_default(),
                ..Default::default()
            },
        ));
        self.log("connect", &session);
        let ready = lock(&self.connection.ready).clone();
        if let Some(ready) = ready {
            ready(Arc::clone(&session));
        }
        lock(&self.played.sessions).insert(id, Arc::downgrade(&session));
        session
    }
}
impl Fixture {
    pub(super) fn transport_for(&self, spec: &Value) -> Result<Arc<Transport>, ChannelError> {
        lock(&self.transports)
            .get(spec["backend"].as_str().unwrap_or("primary"))
            .cloned()
            .ok_or_else(|| "unknown transport".into())
    }
    pub(super) fn add_transport(&self, spec: &Value) -> Result<Value, ChannelError> {
        let name: String = field(spec, "backend")?;
        let transport = new(Weak::clone(&self.transport.run), spec)?;
        let backend = Arc::clone(lock(&self.transports).entry(name).or_insert(transport));
        self.channel.add_backend(backend)?;
        Ok(Value::Null)
    }
    pub(super) async fn connect(&self, who: String, spec: &Value) -> Result<(), ChannelError> {
        let backend = self.transport_for(spec)?;
        let session = backend
            .connect(
                &self.binding.room_id,
                &ParticipantId::new(who.clone())?,
                &self.binding.channel_id,
                None,
            )
            .await?;
        lock(&self.pushed).insert(who, (backend, session));
        Ok(())
    }
}
