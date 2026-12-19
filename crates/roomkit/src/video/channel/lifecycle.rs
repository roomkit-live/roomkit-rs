use super::{
    Arc, Bound, ChannelBinding, ChannelError, RoomId, RoomKitError, Source, VideoChannel,
    VideoSession, lock, watch,
};
use crate::{
    recorder::RoomRecordingFeed,
    turns::{EmitOptions, TurnWiring},
    video::VideoSessionEvent,
};
use serde_json::json;
use tokio::sync::oneshot;

impl Bound {
    // A realtime video track can already accept frames during the voice
    // start hook. Both notifications still belong after voice startup.
    fn announce_on_ready(&self, combined: bool) -> bool {
        combined || self.binding.channel_type == crate::model::ChannelType::REALTIME_AUDIO_VIDEO
    }

    fn announce<const START: bool>(
        &mut self,
        wiring: Option<&TurnWiring>,
        event: bool,
        hook: bool,
    ) {
        let (Some(wiring), Some(hooks)) = (wiring, self.hooks.as_ref()) else {
            return;
        };
        let payload = VideoSessionEvent::<START> {
            room_id: self.binding.room_id.clone(),
            channel_id: self.binding.channel_id.clone(),
            channel_type: self.binding.channel_type.clone(),
            participant_id: self.session.participant_id.clone(),
            session: Arc::clone(&self.session),
        };
        let (done, wait) = oneshot::channel();
        let prior = self.prior.replace(wait);
        let wiring = wiring.clone();
        let observer = hooks.clone();
        hooks.spawn(Box::pin(async move {
            if let Some(last) = prior {
                let _ = last.await;
            }
            if event {
                let kind = if START {
                    "video_session_started"
                } else {
                    "video_session_ended"
                };
                let data = [
                    ("channel_id".into(), json!(payload.channel_id)),
                    ("session_id".into(), json!(payload.session.id)),
                ];
                let options = EmitOptions {
                    room_id: Some(payload.room_id.clone()),
                    data: Some(crate::model::Metadata::from_iter(data)),
                    ..Default::default()
                };
                if let Err(error) = wiring.emit(kind, options).await {
                    tracing::warn!(%error,"video notification failed");
                }
            }
            if hook {
                observer.observe_and_wait(&payload).await;
            }
            drop(done);
        }));
    }
}

impl VideoChannel {
    /// Bind an existing transport session to its room.
    ///
    /// # Errors
    /// Returns a binding mismatch, capacity error or recorder refusal.
    pub fn bind_session(
        &self,
        session: &Arc<VideoSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        self.bind_call(session, room_id, binding, None)
    }

    pub(crate) fn bind_call(
        &self,
        session: &Arc<VideoSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
        pending: Option<&mut super::PendingVideo>,
    ) -> Result<(), ChannelError> {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            drop(self.0.runtime.set(runtime));
        }
        // The transport may have answered the call before the app chose a room.
        if binding.room_id != *room_id || binding.channel_id != self.0.id {
            return Err("video binding does not match this channel and room".into());
        }
        let active = self.0.sources.subscribe();
        {
            let mut state = lock(&self.0.state);
            if state.closed {
                return Err(RoomKitError::KitClosed.into());
            }
            if state.sessions.contains_key(&session.id) || state.admitting.contains_key(&session.id)
            {
                return Err("video session already bound".into());
            }
            state
                .admitting
                .insert(session.id.clone(), Arc::downgrade(session));
        }
        let result = self.admit(session, room_id, binding, active, pending);
        if result.is_err() {
            if let Some(bridge) = &self.0.bridge {
                bridge.remove_session(&session.id);
            }
            let mut state = lock(&self.0.state);
            state.admitting.remove(&session.id);
        }
        result
    }
    fn start_recording(
        &self,
        session: &VideoSession,
    ) -> Result<Option<super::VideoRecordingHandle>, ChannelError> {
        let config = &self.0.pipeline.config;
        config
            .recorder
            .as_ref()
            .zip(config.recording_config.as_ref())
            .map(|(recorder, options)| recorder.start(session, options))
            .transpose()
    }

    pub(crate) fn prepare_move(
        &self,
        session: &Arc<VideoSession>,
        seat: &Arc<crate::voice::seats::Seat>,
    ) -> Result<super::PendingVideo, ChannelError> {
        self.hold(seat)?;
        let (released, announced) = {
            let state = lock(&self.0.state);
            let old = state
                .sessions
                .get(&session.id)
                .filter(|b| Arc::ptr_eq(&b.session, session))
                .ok_or("video session ended before transfer")?;
            (old.source.released.subscribe(), old.ready && old.attached)
        };
        Ok(super::PendingVideo {
            recording: self.start_recording(session)?,
            released,
            announced,
            session: Arc::clone(session),
            channel: self.clone(),
        })
    }
    fn admit(
        &self,
        session: &Arc<VideoSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
        active: watch::Receiver<()>,
        pending: Option<&mut super::PendingVideo>,
    ) -> Result<(), ChannelError> {
        if let Some(bridge) = &self.0.bridge {
            bridge.reserve(Arc::clone(session), room_id, Arc::clone(self.backend()))?;
        }
        let recording = if let Some(pending) = pending {
            if !Arc::ptr_eq(session, &pending.session) {
                return Err("video session changed during transfer".into());
            }
            pending.recording.take()
        } else {
            self.start_recording(session)?
        };
        let mut state = lock(&self.0.state);
        if state.closed
            || state
                .admitting
                .get(&session.id)
                .and_then(std::sync::Weak::upgrade)
                .is_none()
        {
            drop(state);
            self.finish_recording(recording)?;
            return Err("video session ended during admission".into());
        }
        state.admitting.remove(&session.id);
        let ready = state.ready.remove(&Arc::as_ptr(session).addr()).is_some();
        let wiring = self.0.wiring.get();
        let hooks = wiring.map(|w| w.channel_hooks(room_id, &self.0.id, &binding.channel_type));
        let mut bound = Bound {
            stream: self
                .0
                .pipeline
                .stream(&session.id)
                .ok_or("video pipeline closed")?,
            session: Arc::clone(session),
            binding,
            ready,
            attached: !self.0.combined,
            source: Source::new(self, session.id.clone(), recording, active),
            feed: None,
            last_ms: None,
            analysis: None,
            view_epoch: 0,
            hooks,
            lifetime: watch::Sender::new(()),
            prior: None,
        };
        if bound.attached && (ready || !bound.announce_on_ready(self.0.combined)) {
            bound.announce::<true>(wiring, true, ready);
        }
        state.sessions.insert(session.id.clone(), bound);
        drop(state);
        if !self.0.combined
            && let Some(bridge) = &self.0.bridge
        {
            bridge.activate(session);
        }
        Ok(())
    }
    // Keep the bridge reservation private until voice admission has also succeeded.
    pub(crate) fn activate_call(&self, session: &Arc<VideoSession>, moved: bool) {
        {
            let mut state = lock(&self.0.state);
            let Some(bound) = state
                .sessions
                .get_mut(&session.id)
                .filter(|b| Arc::ptr_eq(&b.session, session) && !b.attached)
            else {
                return;
            };
            bound.attached = true;
            if bound.ready && !moved {
                bound.announce::<true>(self.0.wiring.get(), true, true);
            }
        }
        if let Some(bridge) = &self.0.bridge {
            self.backend().set_video_passthrough(&session.id, true);
            bridge.activate(session);
        }
    }

    pub(super) fn ready(&self, session: &Arc<VideoSession>) {
        let mut state = lock(&self.0.state);
        if state.closed {
            return;
        }
        if let Some(bound) = state.sessions.get_mut(&session.id)
            && Arc::ptr_eq(&bound.session, session)
        {
            if !bound.ready {
                bound.ready = true;
                if bound.attached {
                    let event = bound.announce_on_ready(self.0.combined);
                    bound.announce::<true>(self.0.wiring.get(), event, true);
                }
            }
        } else {
            state.ready.retain(|_, s| s.strong_count() != 0);
            state
                .ready
                .insert(Arc::as_ptr(session).addr(), Arc::downgrade(session));
        }
    }
    pub(crate) fn set_feed(
        &self,
        session: &VideoSession,
        feed: Option<RoomRecordingFeed>,
    ) -> Result<(), ChannelError> {
        let mut state = lock(&self.0.state);
        let bound = state
            .sessions
            .get_mut(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .ok_or("video session closed during admission")?;
        bound.feed = feed.map(Arc::new);
        Ok(())
    }
    /// Bind a transport session.
    ///
    /// # Errors
    /// Returns the same admission failures as [`Self::bind_session`].
    pub fn connect_session(
        &self,
        session: &Arc<VideoSession>,
        room_id: &RoomId,
        binding: ChannelBinding,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send {
        use futures_util::FutureExt;
        std::future::ready(binding).map(move |binding| self.bind_session(session, room_id, binding))
    }
    /// Remove this session only. Stale callbacks cannot release a replacement.
    pub fn unbind_session(&self, session: &VideoSession) {
        if let Err(error) = self.remove(session, false, false) {
            tracing::warn!(%error,"video recorder failed to stop");
        }
    }
    fn hold(&self, seat: &Arc<crate::voice::seats::Seat>) -> Result<(), ChannelError> {
        if let Some(bridge) = &self.0.bridge {
            bridge.hold(seat)?;
        }
        Ok(())
    }
    pub(crate) fn release_call(&self, session: &VideoSession, moving: bool) {
        if let Err(error) = self.remove(session, true, moving) {
            tracing::warn!(%error, "call video failed to stop");
        }
    }
    fn remove(
        &self,
        session: &VideoSession,
        release_call: bool,
        moving: bool,
    ) -> Result<bool, ChannelError> {
        let mut bound = {
            let mut state = lock(&self.0.state);
            if let Some(pending) = state
                .admitting
                .get_mut(&session.id)
                .filter(|p| std::ptr::eq(p.as_ptr(), session))
            {
                *pending = std::sync::Weak::new();
            }
            state.ready.remove(&std::ptr::from_ref(session).addr());
            if !state
                .sessions
                .get(&session.id)
                .is_some_and(|b| std::ptr::eq(b.session.as_ref(), session))
            {
                return Ok(false);
            }
            state
                .admitting
                .insert(session.id.clone(), std::sync::Weak::new());
            let bound = state
                .sessions
                .remove(&session.id)
                .ok_or("unbound video session")?;
            state.forget_view(&bound.binding.room_id, session);
            // An incoming call can be retried after voice admission failed.
            // Only an explicit transport end invalidates its readiness.
            if release_call && (!bound.attached || moving) && bound.ready {
                state.ready.insert(
                    Arc::as_ptr(&bound.session).addr(),
                    Arc::downgrade(&bound.session),
                );
            }
            bound
        };
        if let Some(bridge) = &self.0.bridge {
            bridge.remove_session(&session.id);
        }
        if let Some(feed) = bound.feed.take() {
            feed.close();
        }
        if !moving && bound.attached && (bound.ready || !bound.announce_on_ready(self.0.combined)) {
            bound.announce::<false>(self.0.wiring.get(), true, true);
        }
        Source::release(bound.source).map(|()| true)
    }
    pub(super) fn finish_recording(
        &self,
        handle: Option<super::VideoRecordingHandle>,
    ) -> Result<(), ChannelError> {
        if let (Some(handle), Some(recorder)) = (handle, &self.0.pipeline.config.recorder) {
            recorder.stop(&handle)?;
        }
        Ok(())
    }
    pub(crate) fn bound_room(&self, session: &VideoSession) -> Option<RoomId> {
        lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .map(|b| b.binding.room_id.clone())
    }

    /// Unbind and close the connection.
    ///
    /// # Errors
    /// The transport failed to disconnect.
    pub async fn disconnect_session(
        &self,
        session: &VideoSession,
        _room_id: &RoomId,
    ) -> Result<(), ChannelError> {
        match self.remove(session, false, false) {
            Ok(false) => return Ok(()),
            Err(error) => tracing::warn!(%error,"video recorder failed to stop"),
            Ok(true) => {}
        }
        self.backend().disconnect(session).await
    }
    /// End capture before closing processing stages and the transport.
    ///
    /// # Errors
    /// Returns the first failure after attempting all releases.
    pub async fn close(&self) -> Result<(), ChannelError> {
        let mut shutdown = self.0.shutdown.lock().await;
        if shutdown.complete {
            return Ok(());
        }
        let sessions = {
            let mut state = lock(&self.0.state);
            state.closed = true;
            state.views.clear();
            state.ready.clear();
            std::mem::take(&mut state.sessions)
        };
        let mut result = Ok(());
        for (_, bound) in sessions {
            drop(bound.lifetime);
            if let Some(feed) = bound.feed {
                feed.close();
            }
            result = result.and(Source::release(bound.source));
        }
        self.0.sources.closed().await;
        let config = &self.0.pipeline.config;
        if !shutdown.recorder
            && let Some(recorder) = &config.recorder
        {
            result = result.and(recorder.close());
            shutdown.recorder = true;
        }
        result = result.and(self.0.pipeline.aclose().await);
        if !shutdown.direct_vision
            && let Some(vision) = self.vision()
            && config
                .vision
                .as_ref()
                .is_none_or(|v| !Arc::ptr_eq(v, vision))
        {
            result = result.and(vision.close().await);
            shutdown.direct_vision = true;
        }
        if let Some(bridge) = &self.0.bridge {
            bridge.close();
        }
        let end = if self.0.combined {
            Ok(())
        } else {
            self.backend().close().await
        };
        shutdown.complete = true;
        result.and(end)
    }
}
