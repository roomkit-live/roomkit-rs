//! Observe the provider and transport control calls exposed by realtime.read.
use crate::run::lock;
use roomkit::model::Metadata;
use roomkit::voice::{AudioCaptureSource, CaptureSubscription, MockCaptureSource};
use roomkit::voice::{
    AudioReceivedCallback, TransportDisconnectCallback, VoiceAudio, VoiceBackend, VoiceConnection,
    VoiceFuture, VoiceSession,
};
use roomkit_realtime::{MockCall, MockRealtimeTransport};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};
type Captured = (Arc<VoiceSession>, bytes::Bytes);

pub(super) fn provider_calls(calls: &[MockCall]) -> Vec<Value> {
    calls
        .iter()
        .filter_map(|call| match call.method.as_str() {
            "interrupt" | "send_activity_start" | "send_activity_end" | "disconnect" => {
                Some(json!({"call": call.method}))
            }
            "truncate_audio" => {
                Some(json!({"call": call.method, "audio_end_ms": call.args.get("audio_end_ms")}))
            }
            _ => None,
        })
        .collect()
}

#[derive(Default)]
pub(crate) struct RecordingTransport {
    pub(crate) trace: Mutex<Option<crate::protocol_trace::Emitter>>,
    source: Option<Arc<MockCaptureSource>>,
    captured: Arc<Mutex<VecDeque<Captured>>>,
    subscriptions: Mutex<HashMap<String, CaptureSubscription>>,
    pub(super) mock: MockRealtimeTransport,
    controls: Mutex<Vec<&'static str>>,
}

impl RecordingTransport {
    pub(super) fn new(source: Option<Arc<MockCaptureSource>>) -> Self {
        Self {
            source,
            ..Self::default()
        }
    }
    pub(crate) fn captures(&self, source: &Arc<MockCaptureSource>) -> bool {
        self.source
            .as_ref()
            .is_some_and(|mic| Arc::ptr_eq(source, mic))
    }
    pub(crate) async fn deliver(&self) -> Result<(), roomkit::ChannelError> {
        loop {
            let Some((session, data)) = lock(&self.captured).pop_front() else {
                return Ok(());
            };
            self.mock.simulate_client_audio(&session, data).await?;
        }
    }

    pub(super) fn calls(&self) -> Vec<Value> {
        lock(&self.controls)
            .iter()
            .map(|method| json!({"call":method}))
            .collect()
    }
}

impl VoiceBackend for RecordingTransport {
    fn set_trace_emitter(&self, emitter: Option<crate::protocol_trace::Emitter>) {
        *lock(&self.trace) = emitter;
    }
    fn name(&self) -> &str {
        self.mock.name()
    }

    fn accept<'a>(
        &'a self,
        session: &'a VoiceSession,
        connection: VoiceConnection,
    ) -> VoiceFuture<'a> {
        self.mock.accept(session, connection)
    }

    fn accept_shared(
        &self,
        session: Arc<VoiceSession>,
        connection: VoiceConnection,
    ) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.mock.accept(&session, connection).await?;
            if let Some(source) = &self.source {
                let mark = lock(&session.metadata)
                    .get("capture_since")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?;
                let target = Arc::clone(&session);
                let queue = Arc::clone(&self.captured);
                let sub = source.subscribe(
                    Arc::new(move |f| {
                        lock(&queue).push_back((Arc::clone(&target), f.data.clone()));
                    }),
                    roomkit::voice::CaptureSubscribeOptions {
                        since: mark,
                        name: Some(session.id.clone()),
                    },
                )?;
                lock(&self.subscriptions).insert(session.id.clone(), sub);
                self.deliver().await?;
            }
            Ok(())
        })
    }

    fn on_audio_received(
        &self,
        callback: AudioReceivedCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        self.mock.on_audio_received(callback)
    }

    fn on_client_disconnected(
        &self,
        callback: TransportDisconnectCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        self.mock.on_client_disconnected(callback)
    }

    fn send_message<'a>(&'a self, session: &'a VoiceSession, message: Metadata) -> VoiceFuture<'a> {
        self.mock.send_message(session, message)
    }

    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        self.mock.send_audio(session, audio)
    }

    fn set_input_muted(&self, session: &VoiceSession, muted: bool) {
        self.mock.set_input_muted(session, muted);
    }

    fn interrupt(&self, session: &VoiceSession) {
        lock(&self.controls).push("interrupt");
        self.mock.interrupt(session);
    }

    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some(sub) = lock(&self.subscriptions).remove(&session.id) {
                sub.unsubscribe();
            }
            lock(&self.controls).push("disconnect");
            self.mock.disconnect(session).await
        })
    }

    fn close(&self) -> VoiceFuture<'_> {
        self.mock.close()
    }
}

#[tokio::test]
async fn read_observes_half_duplex_speech_interrupting_the_transport() {
    let scenario = json!({
        "setup": {
            "channels":[{"id":"voice","type":"realtime_voice","realtime":{"full_duplex":false}}],
            "rooms":[{"id":"room","bindings":[{"channel_id":"voice"}]}]
        },
        "steps":[
            {"call":"realtime.start","channel_id":"voice","room_id":"room","participant_id":"p"},
            {"call":"realtime.speech","channel_id":"voice","edge":"start"},
            {"idle":true},
            {"call":"realtime.end","channel_id":"voice"},
            {"call":"realtime.read","channel_id":"voice","expect":{"result":{
                "transport_calls":[{"call":"interrupt"},{"call":"disconnect"}],
                "provider_calls":[{"call":"disconnect"}]
            }}}
        ]
    });
    let problems = crate::harness::run(&scenario).await;
    assert!(problems.is_empty(), "{problems:?}");
}
