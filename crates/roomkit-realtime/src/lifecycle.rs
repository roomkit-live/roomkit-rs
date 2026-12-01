//! Connection and teardown ownership for a single participant session (RFC §12.4).
mod handshake;
use crate::channel::Inner;
use crate::mock::lock;
use roomkit::ChannelError;
use roomkit::model::{Metadata, ParticipantId, RoomId};
use roomkit::voice::{VoiceSession, VoiceSessionState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Mutex, watch};

tokio::task_local! {
    static ENDING: String;
}

pub(crate) struct Entry {
    pub(crate) session: Arc<VoiceSession>,
    connection: Mutex<()>,
    active: AtomicBool,
    runtime: tokio::runtime::Handle,
    ending: watch::Sender<bool>,
    failure: std::sync::Mutex<Option<String>>,
    ended: watch::Sender<bool>,
}

impl Entry {
    fn new(session: VoiceSession) -> Arc<Self> {
        Arc::new(Self {
            session: Arc::new(session),
            connection: Mutex::new(()),
            active: AtomicBool::new(false),
            runtime: tokio::runtime::Handle::current(),
            ending: watch::Sender::new(false),
            failure: std::sync::Mutex::default(),
            ended: watch::Sender::new(false),
        })
    }
    pub(crate) fn live(&self) -> bool {
        self.active.load(Ordering::Acquire) && !*self.ending.borrow()
    }
}

/// Dropping a caller's start future also rolls back an interrupted handshake.
struct Starting(Option<(Arc<Inner>, Arc<Entry>)>);
impl Drop for Starting {
    fn drop(&mut self) {
        if let Some((channel, entry)) = self.0.take() {
            channel.begin_end(&entry);
        }
    }
}

impl Inner {
    pub(crate) async fn start(
        self: &Arc<Self>,
        room: RoomId,
        participant: ParticipantId,
        connection: crate::SessionConnection,
        metadata: Metadata,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        let entry = Entry::new(VoiceSession::new(
            uuid::Uuid::new_v4().simple().to_string(),
            room,
            participant,
            self.id.clone(),
            roomkit::voice::VoiceSessionOptions {
                metadata,
                ..Default::default()
            },
        ));
        {
            let mut sessions = lock(&self.sessions);
            if sessions.closing {
                return Err("Realtime voice channel is closing".into());
            }
            sessions.entries.push(Arc::clone(&entry));
        }
        let mut starting = Starting(Some((Arc::clone(self), Arc::clone(&entry))));
        let connected = self.connect(&entry, connection).await;
        if let Err(error) = connected {
            self.end(&entry).await;
            return Err(error);
        }
        let wiring = lock(&self.wiring).clone();
        if let Some(wiring) = wiring {
            wiring
                .voice_session_started(&entry.session, self.provider.name())
                .await;
        }
        if entry.live() {
            self.notify_client(&entry.session, "session_started").await;
        }
        starting.0.take();
        Ok(Arc::clone(&entry.session))
    }

    pub(crate) fn provider_error(
        self: &Arc<Self>,
        session: &Arc<VoiceSession>,
        code: String,
        message: String,
    ) {
        let entry = lock(&self.sessions)
            .entries
            .iter()
            .find(|e| Arc::ptr_eq(&e.session, session))
            .cloned();
        let Some(entry) = entry else {
            return;
        };
        if !entry.active.load(Ordering::Acquire) && session.state() == VoiceSessionState::Ended {
            *lock(&entry.failure) = Some(format!("Provider connection failed [{code}]: {message}"));
        }
        if let Some(wiring) = lock(&self.wiring).as_ref() {
            wiring.voice_provider_error(session, self.provider.name(), code, message);
        }
        if session.state() == VoiceSessionState::Ended {
            self.begin_end(&entry);
        }
    }

    pub(crate) fn client_disconnected(self: &Arc<Self>, session: &Arc<VoiceSession>) {
        let entry = lock(&self.sessions)
            .entries
            .iter()
            .find(|e| Arc::ptr_eq(&e.session, session))
            .cloned();
        if let Some(entry) = entry {
            self.begin_end(&entry);
        }
    }

    fn begin_end(self: &Arc<Self>, entry: &Arc<Entry>) {
        if entry.ending.send_replace(true) {
            return;
        }
        drop(entry.session.set_state(VoiceSessionState::Ended));
        let (channel, entry) = (Arc::clone(self), Arc::clone(entry));
        let runtime = entry.runtime.clone();
        runtime.spawn(ENDING.scope(entry.session.id.clone(), async move {
            channel.disconnect(&entry).await;
        }));
    }

    pub(crate) async fn end(self: &Arc<Self>, entry: &Arc<Entry>) {
        self.begin_end(entry);
        if ENDING
            .try_with(|id| *id == entry.session.id)
            .unwrap_or(false)
        {
            return;
        }
        let mut ended = entry.ended.subscribe();
        drop(ended.wait_for(|done| *done).await);
    }

    async fn notify_client(&self, session: &VoiceSession, kind: &str) {
        let message = Metadata::from_iter([("type".into(), serde_json::json!(kind))]);
        if let Err(error) = self.transport.send_message(session, message).await {
            tracing::debug!(%error, kind, "voice client notification failed");
        }
    }

    async fn disconnect(&self, entry: &Entry) {
        {
            let _guard = entry.connection.lock().await;
            if entry.active.load(Ordering::Acquire) {
                self.notify_client(&entry.session, "session_ended").await;
            }
            if let Err(error) = self.provider.disconnect(&entry.session).await {
                tracing::warn!(%error, "voice provider disconnect failed");
            }
            if let Err(error) = self.transport.disconnect(&entry.session).await {
                tracing::warn!(%error, "voice transport disconnect failed");
            }
            drop(entry.session.set_state(VoiceSessionState::Ended));
        }
        lock(&self.sessions)
            .entries
            .retain(|other| other.session.id != entry.session.id);
        let wiring = lock(&self.wiring).clone();
        if entry.active.load(Ordering::Acquire)
            && let Some(wiring) = wiring
        {
            wiring.voice_session_ended(&entry.session).await;
        }
        entry.ended.send_replace(true);
    }

    pub(crate) async fn shutdown(self: &Arc<Self>) {
        self.closed
            .get_or_init(|| async {
                let unsubscribe = lock(&self.unsubscribe).take();
                if let Some(unsubscribe) = unsubscribe {
                    unsubscribe();
                }
                let entries: Vec<_> = {
                    let mut sessions = lock(&self.sessions);
                    sessions.closing = true;
                    sessions.entries.clone()
                };
                for entry in &entries {
                    self.begin_end(entry);
                }
                for entry in &entries {
                    self.end(entry).await;
                }
                if let Err(error) = self.provider.close().await {
                    tracing::warn!(%error, "voice provider close failed");
                }
                if self.options.owns_transport
                    && let Err(error) = self.transport.close().await
                {
                    tracing::warn!(%error, "voice transport close failed");
                }
            })
            .await;
    }
}
