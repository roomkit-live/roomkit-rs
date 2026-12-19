//! Connection and teardown ownership for a single participant session (RFC §12.4).
mod handshake;
mod late_calls;
use crate::channel::Inner;
use crate::mock::lock;
use roomkit::ChannelError;
use roomkit::model::{Metadata, ParticipantId, RoomId};
use roomkit::voice::{SessionEndReason, VoiceSession, VoiceSessionState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Mutex, watch};

tokio::task_local! {
    static ENDING: String;
    static LOSSES: std::cell::RefCell<Vec<PendingLoss>>;
}

/// Notify all error subscribers, including any that immediately reconnect.
///
/// Providers should snapshot the subscribers and release their locks before
/// calling this function. A terminal loss takes effect after the synchronous
/// callbacks return, even when another runtime worker is ready to tear down
/// the session. A reconnect started later cannot revive a closed transport.
pub fn notify_realtime_error(
    callbacks: Vec<crate::RealtimeErrorCallback>,
    session: &Arc<VoiceSession>,
    code: &str,
    message: &str,
) {
    LOSSES.sync_scope(std::cell::RefCell::default(), || {
        for callback in callbacks {
            callback(Arc::clone(session), code.to_owned(), message.to_owned());
        }
    });
}

struct PendingLoss(Arc<Inner>, Arc<Entry>);

impl Drop for PendingLoss {
    fn drop(&mut self) {
        if self.1.session.state() == VoiceSessionState::Ended {
            self.0.begin_end(&self.1, None);
        }
    }
}

pub(crate) struct Entry {
    pub(crate) video: std::sync::OnceLock<Arc<roomkit::video::VideoSession>>,
    pub(crate) room_audio: std::sync::OnceLock<roomkit::recorder::SessionAudio>,
    pub(crate) agent: std::sync::Mutex<Option<Arc<roomkit_ai::VoiceAgent>>>,
    pub(crate) session: Arc<VoiceSession>,
    pub(crate) delegations: crate::flows::Ledger,
    pub(crate) flows: crate::flows::SessionFlows,
    pub(crate) usage: crate::ending::Usage,
    pub(crate) tools: std::sync::Mutex<crate::search::Catalogue>,
    pub(crate) calls: std::sync::Mutex<crate::calls::Book>,
    pub(crate) connection: Mutex<()>,
    active: AtomicBool,
    connection_error_reported: AtomicBool,
    pub(crate) disconnect_failed: AtomicBool,
    pub(crate) runtime: tokio::runtime::Handle,
    pub(crate) ending: watch::Sender<bool>,
    pub(crate) calls_cut: watch::Sender<bool>,
    failure: std::sync::Mutex<Option<String>>,
    ended: watch::Sender<bool>,
    owner: std::sync::Weak<Inner>,
}

impl Entry {
    fn new(session: Arc<VoiceSession>, deferred: bool, owner: std::sync::Weak<Inner>) -> Arc<Self> {
        let ended = session.state() == VoiceSessionState::Ended;
        let wiring = owner
            .upgrade()
            .and_then(|inner| lock(&inner.wiring).clone());
        Arc::new(Self {
            video: std::sync::OnceLock::new(),
            room_audio: std::sync::OnceLock::new(),
            agent: std::sync::Mutex::default(),
            session,
            owner,
            delegations: crate::flows::Ledger::default(),
            flows: crate::flows::SessionFlows::new(deferred),
            usage: crate::ending::Usage::new(wiring),
            tools: std::sync::Mutex::default(),
            calls: std::sync::Mutex::default(),
            connection: Mutex::new(()),
            active: AtomicBool::new(false),
            connection_error_reported: AtomicBool::new(false),
            disconnect_failed: AtomicBool::new(false),
            runtime: tokio::runtime::Handle::current(),
            ending: watch::Sender::new(ended),
            calls_cut: watch::Sender::new(ended),
            failure: std::sync::Mutex::default(),
            ended: watch::Sender::new(ended),
        })
    }
    fn owns_teardown(&self) -> bool {
        ENDING
            .try_with(|id| *id == self.session.id)
            .unwrap_or(false)
            || self.session.in_end_handler()
            || crate::flows::in_transcript(&self.session.id)
    }

    pub(crate) fn recording_epoch(&self) -> u64 {
        self.room_audio
            .get()
            .map_or(0, roomkit::recorder::SessionAudio::epoch)
    }
    pub(crate) fn published(&self) -> bool {
        self.active.load(Ordering::Acquire)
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
            channel.begin_end(&entry, None);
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
        admitted: Option<&roomkit::recorder::RoomKey>,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        // The conference transport is ready first, but the model can delegate
        // while connecting. Replay its signals only after the session is live.
        let deferred = self.conference.is_some()
            || matches!(&connection, crate::SessionConnection::Deferred(_));
        let entry = Entry::new(
            Arc::new(VoiceSession::new(
                uuid::Uuid::new_v4().simple().to_string(),
                room,
                participant,
                self.id.clone(),
                roomkit::voice::VoiceSessionOptions {
                    metadata,
                    ..Default::default()
                },
            )),
            deferred,
            Arc::downgrade(self),
        );
        {
            let mut sessions = lock(&self.sessions);
            if sessions.closing {
                return Err(roomkit::RoomKitError::KitClosed.into());
            }
            sessions.entries.push(Arc::clone(&entry));
        }
        let mut starting = Starting(Some((Arc::clone(self), Arc::clone(&entry))));
        let mut ending = entry.ending.subscribe();
        let result = tokio::select! {
            biased;
            _ = ending.wait_for(|end| *end) => Err("voice session ended during connection".into()),
            ready = self.open_and_publish(&entry, connection, admitted) => ready,
        };
        if result.is_err() || *entry.ending.borrow() {
            self.end(&entry).await;
            if let Some(reason) = lock(&entry.failure).take() {
                return Err(reason.into());
            }
            result?;
            return Err("voice session ended during connection".into());
        }
        starting.0.take();
        Ok(Arc::clone(&entry.session))
    }

    async fn open_and_publish(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        connection: crate::SessionConnection,
        admitted: Option<&roomkit::recorder::RoomKey>,
    ) -> Result<(), ChannelError> {
        let wiring = lock(&self.wiring).clone();
        if let Some(wiring) = &wiring {
            wiring.start_realtime_span(&entry.session, self.provider.name());
        }
        self.connect(entry, connection, admitted).await?;
        if let Some(wiring) = &wiring {
            let rate = {
                let options = lock(&self.options);
                options
                    .recording
                    .as_ref()
                    .is_some_and(|c| c.audio)
                    .then_some(options.output_sample_rate)
            };
            if let Some(rate) = rate
                && let Some(audio) = wiring
                    .recording_audio(&entry.session, rate, admitted)
                    .await?
            {
                drop(entry.room_audio.set(audio));
                let ending = *entry.ending.borrow();
                if ending && let Some(audio) = entry.room_audio.get() {
                    audio.close();
                }
            }
        }
        self.open_flows(entry).await?;
        // A session-start callback can already trigger provider video. Bind
        // now, but announce video readiness after the voice notifications.
        if let Some(video) = &self.video {
            let _connection = entry.connection.lock().await;
            if !entry.live() {
                return Err("voice session ended during connection".into());
            }
            video.bind(entry)?;
        }
        let wiring = lock(&self.wiring).clone();
        if self.conference.is_none()
            && let Some(wiring) = wiring
        {
            wiring
                .voice_session_started(&entry.session, self.provider.name())
                .await;
        }
        if !entry.live() {
            return Err("voice session ended during connection".into());
        }
        self.notify_client(&entry.session, "session_started")
            .await?;
        self.follow(entry);
        self.release_signals(entry).await?;
        if let (Some(video), Some(track)) = (&self.video, entry.video.get()) {
            video.ready(track);
        }
        Ok(())
    }

    pub(crate) fn entry(&self, session: &VoiceSession) -> Option<Arc<Entry>> {
        lock(&self.sessions)
            .entries
            .iter()
            .find(|entry| std::ptr::eq(Arc::as_ptr(&entry.session), session))
            .cloned()
    }

    pub(crate) fn provider_error(
        self: &Arc<Self>,
        session: &Arc<VoiceSession>,
        code: String,
        message: String,
    ) {
        let Some(entry) = self.entry(session) else {
            return;
        };
        if session.state() == VoiceSessionState::Ended {
            *lock(&entry.failure) = Some(format!("Provider connection failed [{code}]: {message}"));
        }
        if !entry.published() {
            entry
                .connection_error_reported
                .store(true, Ordering::Release);
        }
        // Provider callbacks can originate on the audio device's own thread.
        let _runtime = entry.runtime.enter();
        if let Some(wiring) = lock(&self.wiring).as_ref() {
            wiring.voice_provider_error(session, self.provider.name(), code, message);
        }
        if session.state() == VoiceSessionState::Ended {
            let loss = PendingLoss(Arc::clone(self), entry);
            // Outside a notification batch, the callback is the boundary.
            // The guard checks the session again when that boundary closes.
            let _ = LOSSES.try_with(|pending| pending.borrow_mut().push(loss));
        }
    }

    pub(crate) fn client_disconnected(self: &Arc<Self>, session: &Arc<VoiceSession>) {
        if let Some(entry) = self.entry(session) {
            self.begin_end(&entry, None);
        }
    }

    pub(crate) fn fail_start(self: &Arc<Self>, entry: &Arc<Entry>, reason: &str) {
        *lock(&entry.failure) = Some(reason.to_owned());
        self.begin_end(entry, None);
    }

    /// Begin the end of a session, for a `reason` when the channel decides it.
    pub(crate) fn begin_end(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        reason: Option<SessionEndReason>,
    ) {
        if entry.ending.send_replace(true) {
            return;
        }
        if let Some(reason) = reason {
            entry.session.set_end_reason(reason);
        }
        if let Some(audio) = entry.room_audio.get() {
            audio.close();
        }
        self.cut_session_calls(entry);
        entry.calls_cut.send_replace(true);
        for call in entry.flows.stop() {
            self.start_call(entry, call.without_muting());
        }
        drop(entry.session.set_state(VoiceSessionState::Ended));
        let (channel, entry) = (Arc::clone(self), Arc::clone(entry));
        let runtime = entry.runtime.clone();
        runtime.spawn(ENDING.scope(entry.session.id.clone(), async move {
            channel.disconnect(&entry).await;
        }));
    }

    pub(crate) async fn end(self: &Arc<Self>, entry: &Arc<Entry>) {
        self.begin_end(entry, None);
        if entry.owns_teardown() {
            return;
        }
        let mut ended = entry.ended.subscribe();
        drop(ended.wait_for(|done| *done).await);
    }

    async fn notify_client(&self, session: &VoiceSession, kind: &str) -> Result<(), ChannelError> {
        let message = Metadata::from_iter([("type".into(), serde_json::json!(kind))]);
        self.transport.send_message(session, message).await
    }

    async fn disconnect(&self, entry: &Arc<Entry>) {
        if let Some(audio) = &self.audio {
            audio.engine.on_session_ending(&entry.session);
        }
        self.join_interrupted(entry).await;
        entry.delegations.drain_at_end().await;
        entry.flows.await_playback().await;
        // Ending excludes new operations. Join an existing handshake or reconfiguration,
        // then let the provider's closing callbacks reenter this channel.
        drop(entry.connection.lock().await);
        if let (Some(video), Some(track)) = (&self.video, entry.video.get()) {
            video.end(track);
        }
        if let Some(audio) = &self.audio {
            audio.engine.on_session_ended(&entry.session);
        }
        if entry.active.load(Ordering::Acquire)
            && let Err(error) = self.notify_client(&entry.session, "session_ended").await
        {
            tracing::debug!(%error, "voice client end notification failed");
        }
        let disconnect = self.provider.disconnect(&entry.session);
        if self.conference.is_some() {
            if !matches!(
                tokio::time::timeout(std::time::Duration::from_secs(5), disconnect).await,
                Ok(Ok(()))
            ) {
                entry.disconnect_failed.store(true, Ordering::Release);
                tracing::warn!("conference provider disconnect failed");
            }
        } else if let Err(error) = disconnect.await {
            tracing::warn!(%error, "voice provider disconnect failed");
        }
        entry.flows.finish_transcripts().await;
        if let Err(error) = self.transport.disconnect(&entry.session).await {
            tracing::warn!(%error, "voice transport disconnect failed");
        }
        drop(entry.session.set_state(VoiceSessionState::Ended));
        let wiring = lock(&self.wiring).clone();
        if entry.active.load(Ordering::Acquire)
            && self.conference.is_none()
            && let Some(wiring) = wiring
        {
            wiring.voice_session_ended(&entry.session).await;
        }
        if entry.active.load(Ordering::Acquire)
            && let Some(backend) = &self.backend
            && let Err(error) = backend.session_ended(&entry.session.id).await
        {
            tracing::warn!(%error, "reasoning backend session cleanup failed");
        }
        entry.session.end_realtime_span();
        self.retire_session(entry);
        entry.ended.send_replace(true);
    }

    pub(crate) async fn shutdown(self: &Arc<Self>) {
        self.mark_closing_handler();
        let mut done = self.closed.subscribe();
        let reentrant = {
            let mut sessions = lock(&self.sessions);
            if !sessions.closing {
                sessions.closing = true;
                let entries = sessions.entries.clone();
                let owner = Arc::clone(self);
                tokio::spawn(roomkit::keep_context(async move {
                    owner.finish_shutdown(entries).await;
                }));
            }
            sessions.entries.iter().any(|entry| entry.owns_teardown())
        };
        if !reentrant {
            drop(done.wait_for(|closed| *closed).await);
        }
    }

    async fn finish_shutdown(self: Arc<Self>, entries: Vec<Arc<Entry>>) {
        let unsubscribe = lock(&self.unsubscribe).take();
        if let Some(unsubscribe) = unsubscribe {
            unsubscribe();
        }
        for entry in &entries {
            self.begin_end(entry, None);
        }
        for entry in &entries {
            self.end(entry).await;
        }
        if let Some(human) = &self.human {
            human.close(&self.id).await;
        }
        if let Some(audio) = &self.audio {
            audio.engine.close();
        }
        self.settle_late_calls().await;
        self.settle_spared().await;
        let backend = lock(&self.options).reasoning_backend.clone();
        if let Some(backend) = backend
            && let Err(error) = backend.close().await
        {
            tracing::warn!(%error, "reasoning backend close failed");
        }
        if let Some(video) = &self.video
            && let Err(error) = video.channel.close().await
        {
            tracing::warn!(%error,"video cleanup failed");
        }
        if self.conference.as_ref().is_none_or(|c| c.close_provider)
            && let Err(error) = self.provider.close().await
        {
            if let Some(settings) = &self.conference {
                settings.close_failed.store(true, Ordering::Release);
                tracing::warn!("conference provider close failed");
            } else {
                tracing::warn!(%error, "voice provider close failed");
            }
        }
        let owns_transport = lock(&self.options).owns_transport;
        if owns_transport && let Err(error) = self.transport.close().await {
            tracing::warn!(%error, "voice transport close failed");
        }
        self.closed.send_replace(true);
    }
}
