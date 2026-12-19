//! Voice media routing. User callbacks run outside channel and bridge locks.
use super::{Bound, VoiceChannel, lock};
use crate::{
    ChannelError, ConversationStore,
    voice::{
        AudioBridge, AudioBridgeConfig, AudioChunk, AudioFrame, BridgeAudioEvent,
        BridgeAudioEventOptions, VoiceBackend, VoiceSession,
    },
};
use std::sync::{Arc, Mutex};

type InboundTap = Arc<dyn Fn(&VoiceSession, &AudioFrame) + Send + Sync>;
type OutboundTap = Arc<dyn Fn(&VoiceSession, &[u8], u32) + Send + Sync>;
pub(super) struct Media {
    pub(super) bridge: Option<AudioBridge>,
    inbound: Mutex<Vec<InboundTap>>,
    outbound: Mutex<Vec<OutboundTap>>,
}
impl Media {
    pub(super) fn new(config: Option<AudioBridgeConfig>) -> Self {
        Self {
            bridge: config
                .filter(|c| c.enabled)
                .map(|c| AudioBridge::new(Some(c))),
            inbound: Mutex::default(),
            outbound: Mutex::default(),
        }
    }
    pub(super) fn observes(&self) -> bool {
        self.bridge.is_some() || !lock(&self.inbound).is_empty()
    }
    pub(super) fn remove(&self, session: &VoiceSession) {
        if let Some(bridge) = &self.bridge {
            bridge.remove_session(&session.id);
        }
    }
    pub(super) async fn transcript(&self, bound: &Bound, text: &str) {
        let session = &bound.session;
        if let Some(backend) = &bound.backend
            && let Err(error) = backend
                .send_transcription(session, text, Some("user"))
                .await
        {
            tracing::warn!(%error,"sending caller transcript");
        }
        let Some(bridge) = &self.bridge else { return };
        let speaker = {
            let metadata = lock(&session.metadata);
            ["caller_display_name", "caller_user"]
                .iter()
                .find_map(|k| {
                    metadata
                        .get(*k)
                        .and_then(serde_json::Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| session.participant_id.as_str())
                .to_owned()
        };
        for (peer, backend) in bridge.get_bridged_sessions(&bound.room_id) {
            if peer.id != session.id
                && let Err(error) = backend
                    .send_transcription(&peer, text, Some(&speaker))
                    .await
            {
                tracing::warn!(%error,"sending bridged transcript");
            }
        }
    }

    pub(super) fn sent(&self, bound: &Bound, chunk: &AudioChunk, epoch: u64) {
        let session = &bound.session;
        if let Some(audio) = bound.room_audio.get() {
            match super::capture::to_frame(chunk) {
                Ok(frame) => audio.playback(&frame, epoch),
                Err(error) => tracing::warn!(%error,"skipping non-PCM playback on room track"),
            }
        }
        if let Some(track) = bound.video.get() {
            track.feed(chunk);
        }
        let taps = lock(&self.outbound).clone();
        for tap in taps {
            tap(session, &chunk.data, chunk.sample_rate);
        }
    }
    pub(super) fn received(&self, bound: &Bound, frame: &AudioFrame, epoch: u64) {
        if let Some(audio) = bound.room_audio.get() {
            audio.microphone(frame, epoch);
        }
        let taps = lock(&self.inbound).clone();
        for tap in taps {
            tap(&bound.session, frame);
        }
        let Some(bridge) = &self.bridge else { return };
        let Some(hooks) = bound
            .hooks
            .as_ref()
            .filter(|h| h.has_turn_hooks::<BridgeAudioEvent>())
        else {
            bridge.forward_in(
                &bound.session,
                frame.clone(),
                &bound.room_id,
                Some(&bound.admitted),
            );
            return;
        };
        let event = BridgeAudioEvent::new(
            Arc::clone(&bound.session),
            frame.clone(),
            BridgeAudioEventOptions {
                room_id: bound.room_id.to_string(),
                ..Default::default()
            },
        );
        let bridge = bridge.clone();
        let session = Arc::clone(&bound.session);
        let gate = hooks.clone();
        let room_id = bound.room_id.clone();
        let admitted = Arc::clone(&bound.admitted);
        hooks.spawn(Box::pin(async move {
            let result = gate.decide(event).await;
            if result.blocked.is_none() {
                bridge.forward_in(&session, result.payload.frame, &room_id, Some(&admitted));
            }
        }));
    }
}
impl<S: ConversationStore> VoiceChannel<S> {
    /// Subscribe to processed microphone frames.
    pub fn add_media_tap(&self, callback: InboundTap) {
        lock(&self.0.media.inbound).push(callback);
    }
    /// Subscribe to audio handed to each participant's transport.
    pub fn add_outbound_media_tap(&self, callback: OutboundTap) {
        lock(&self.0.media.outbound).push(callback);
    }
    /// Set the synchronous filter applied before a frame is shared.
    pub fn set_bridge_filter(&self, r#fn: Option<crate::voice::bridge::Filter>) {
        if let Some(bridge) = &self.0.media.bridge {
            bridge.set_frame_filter(r#fn);
        }
    }
    /// Register another transport. Existing sessions keep their original transport.
    ///
    /// # Errors
    /// The channel is closed or has no primary transport.
    pub fn add_backend(&self, backend: Arc<dyn VoiceBackend>) -> Result<(), ChannelError> {
        let primary = self
            .backend()
            .ok_or("add_backend requires a primary voice backend")?;
        let mut state = lock(&self.0.state);
        if state.closed {
            return Err("voice channel closed".into());
        }
        if Arc::ptr_eq(primary, &backend) || state.backends.iter().any(|b| Arc::ptr_eq(b, &backend))
        {
            return Ok(());
        }
        let subscribe = self.0.kit.get().map(|_| Arc::clone(&backend));
        state.backends.push(backend);
        drop(state);
        if let Some(backend) = subscribe {
            self.subscribe(&backend);
        }
        Ok(())
    }

    pub(super) fn backend_for(&self, session: &VoiceSession) -> Option<Arc<dyn VoiceBackend>> {
        let state = lock(&self.0.state);
        if let Some(bound) = state
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(session, b.session.as_ref()))
        {
            return bound.backend.clone();
        }
        let extra = state.backends.clone();
        drop(state);
        extra
            .into_iter()
            .find(|b| {
                b.get_session(&session.id)
                    .is_some_and(|s| std::ptr::eq(s.as_ref(), session))
            })
            .or_else(|| self.backend().cloned())
    }
    pub(super) fn wire_bridge(&self) {
        let Some(bridge) = &self.0.media.bridge else {
            return;
        };
        if let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) {
            bridge.set_clock(kit.inner.sends.clock());
        }
        let weak = Arc::downgrade(&self.0);
        bridge.set_frame_processor(Some(Arc::new(move |session, frame| {
            let channel = weak.upgrade().ok_or("voice channel closed")?;
            let bound = lock(&channel.state)
                .sessions
                .get(&session.id)
                .filter(|b| {
                    std::ptr::eq(b.session.as_ref(), session)
                        && b.admitted()
                        && !*b.stopped.borrow()
                })
                .cloned()
                .ok_or("listener left")?;
            super::output::bridged(&bound, &frame)
        })));
    }
}
