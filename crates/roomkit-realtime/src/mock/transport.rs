//! In-memory client transport and its connection observations.
use super::{MockCall, lock, record};
use bytes::Bytes;
use roomkit::model::Metadata;
use roomkit::voice::{VoiceAudio, VoiceBackend, VoiceConnection, VoiceFuture, VoiceSession};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// In-memory voice transport that accepts application connections and records playback.
#[derive(Default)]
pub struct MockRealtimeTransport {
    connections: Mutex<HashMap<String, VoiceConnection>>,
    incoming: Arc<Mutex<Vec<roomkit::voice::AudioReceivedCallback>>>,
    disconnects: Arc<Mutex<Vec<roomkit::voice::TransportDisconnectCallback>>>,
    calls: Mutex<Vec<MockCall>>,
    sent_audio: Mutex<Vec<(String, Bytes)>>,
    sent_messages: Mutex<Vec<(String, Metadata)>>,
}

impl std::fmt::Debug for MockRealtimeTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockRealtimeTransport")
            .field("connections", &lock(&self.connections).len())
            .finish_non_exhaustive()
    }
}

impl MockRealtimeTransport {
    /// Deliver a block of caller audio to the transport subscribers.
    ///
    /// # Errors
    /// Returns an error raised by an audio subscriber.
    pub async fn simulate_client_audio(
        &self,
        session: &Arc<VoiceSession>,
        audio: Bytes,
    ) -> Result<(), roomkit::ChannelError> {
        let callbacks = lock(&self.incoming).clone();
        for cb in callbacks {
            cb(Arc::clone(session), audio.clone()).await?;
        }
        Ok(())
    }

    /// Simulate a client dropping its connection.
    pub fn simulate_client_disconnect(&self, session: &Arc<VoiceSession>) {
        lock(&self.connections).remove(&session.id);
        let callbacks = lock(&self.disconnects).clone();
        for callback in callbacks {
            callback(Arc::clone(session));
        }
    }

    /// Messages delivered to each session, in order.
    pub fn sent_messages(&self) -> Vec<(String, Metadata)> {
        lock(&self.sent_messages).clone()
    }
    /// Make an empty transport.
    pub fn new() -> Self {
        Self::default()
    }
    /// Methods invoked on this transport, in order.
    pub fn calls(&self) -> Vec<MockCall> {
        lock(&self.calls).clone()
    }
    /// Audio handed to the transport's sessions, in order.
    pub fn sent_audio(&self) -> Vec<(String, Bytes)> {
        lock(&self.sent_audio).clone()
    }
}

fn subscribe<T: ?Sized + Send + Sync + 'static>(
    observers: &Arc<Mutex<Vec<Arc<T>>>>,
    callback: Arc<T>,
) -> Box<dyn FnOnce() + Send> {
    lock(observers).push(Arc::clone(&callback));
    let weak = Arc::downgrade(observers);
    Box::new(move || {
        if let Some(observers) = weak.upgrade() {
            lock(&observers).retain(|entry| !Arc::ptr_eq(entry, &callback));
        }
    })
}

impl VoiceBackend for MockRealtimeTransport {
    fn name(&self) -> &'static str {
        "MockRealtimeTransport"
    }
    fn send_message<'a>(&'a self, session: &'a VoiceSession, message: Metadata) -> VoiceFuture<'a> {
        Box::pin(async move {
            let kind = message.get("type").cloned().unwrap_or_default();
            lock(&self.sent_messages).push((session.id.clone(), message));
            record(
                &self.calls,
                "send_message",
                session,
                Metadata::from_iter([("type".into(), kind)]),
            );
            Ok(())
        })
    }
    fn on_audio_received(
        &self,
        callback: roomkit::voice::AudioReceivedCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        Some(subscribe(&self.incoming, callback))
    }
    fn on_client_disconnected(
        &self,
        callback: roomkit::voice::TransportDisconnectCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        Some(subscribe(&self.disconnects, callback))
    }
    fn accept<'a>(
        &'a self,
        session: &'a VoiceSession,
        connection: VoiceConnection,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.connections).insert(session.id.clone(), connection);
            record(&self.calls, "accept", session, Metadata::new());
            Ok(())
        })
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            match audio {
                VoiceAudio::Bytes(data) => {
                    let size = data.len();
                    lock(&self.sent_audio).push((session.id.clone(), data));
                    record(
                        &self.calls,
                        "send_audio",
                        session,
                        Metadata::from_iter([("size".into(), json!(size))]),
                    );
                }
                VoiceAudio::Stream(mut chunks) => {
                    use futures_util::TryStreamExt;
                    while let Some(chunk) = chunks.try_next().await? {
                        if !chunk.data.is_empty() {
                            self.send_audio(session, VoiceAudio::Bytes(chunk.data))
                                .await?;
                        }
                    }
                }
            }
            Ok(())
        })
    }
    fn set_input_muted(&self, session: &VoiceSession, muted: bool) {
        record(
            &self.calls,
            "set_input_muted",
            session,
            Metadata::from_iter([("muted".into(), json!(muted))]),
        );
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.connections).remove(&session.id);
            record(&self.calls, "disconnect", session, Metadata::new());
            Ok(())
        })
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async move {
            lock(&self.connections).clear();
            lock(&self.calls).push(MockCall {
                method: "close".into(),
                args: Metadata::new(),
            });
            Ok(())
        })
    }
}
