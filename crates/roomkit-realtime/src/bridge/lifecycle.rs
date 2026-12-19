//! One owner task per call. It also owns rollback, even after the waiter leaves.
use super::{ChannelError, Completion, Inner, ParticipantId, VoiceSession, lock};
use crate::ConnectOptions;
use roomkit::{
    model::ChannelId,
    video::{VideoFrame, VideoSession, VideoSessionOptions, VideoSessionState},
    voice::{VoiceSessionOptions, VoiceSessionState},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum End {
    Remote,
    Local,
}

pub(super) struct Call {
    pub backend: Arc<VoiceSession>,
    pub provider: Arc<VoiceSession>,
    pub track: Option<Arc<VideoSession>>,
    pub source: Arc<VideoSession>,
    pub tracked: bool,
    pub input_rate: u32,
    pub accepting_audio: AtomicBool,
    pub avatar: AtomicBool,
    pub frames: AtomicU64,
    pub audio: AtomicU64,
    pub output: mpsc::Sender<VideoFrame>,
    pub runtime: tokio::runtime::Handle,
    ending: watch::Sender<Option<End>>,
    pub finished: Completion,
}
impl Call {
    pub(super) fn end(&self, why: End) {
        self.ending.send_if_modified(|value| {
            if value.is_some() {
                return false;
            }
            *value = Some(why);
            true
        });
    }
    pub(super) fn live(&self) -> bool {
        self.ending.borrow().is_none()
    }
    pub(super) async fn ended(&self) {
        let mut end = self.ending.subscribe();
        drop(end.wait_for(Option::is_some).await);
    }
}
pub(super) async fn wait(done: &Completion) -> Result<(), ChannelError> {
    let mut rx = done.subscribe();
    let result = rx.wait_for(Option::is_some).await?.clone();
    result.unwrap_or(Ok(())).map_err(Into::into)
}
pub(super) struct Admission {
    call: Arc<Call>,
    ready: oneshot::Receiver<Result<(), ChannelError>>,
    accepted: bool,
}

impl Admission {
    pub(super) async fn wait(mut self) -> Result<Arc<VoiceSession>, ChannelError> {
        (&mut self.ready).await??;
        self.accepted = true;
        Ok(Arc::clone(&self.call.provider))
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        if !self.accepted {
            self.call.end(End::Local);
        }
    }
}

fn capture_rate(session: &VoiceSession) -> Result<u32, ChannelError> {
    match lock(&session.metadata).get("transport_sample_rate") {
        None | Some(serde_json::Value::Null) => Ok(16_000),
        Some(value) => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| "invalid transport sample rate".into()),
    }
}

impl Inner {
    pub(super) fn backend_live(&self, call: &Call) -> bool {
        if call.backend.state() == VoiceSessionState::Ended {
            return false;
        }
        match self.backend.get_session(&call.backend.id) {
            Some(current) => Arc::ptr_eq(&current, &call.backend),
            None => !call.tracked,
        }
    }

    fn prepare(
        &self,
        backend: Arc<VoiceSession>,
        participant: Option<ParticipantId>,
        output: mpsc::Sender<VideoFrame>,
        runtime: tokio::runtime::Handle,
    ) -> Result<Arc<Call>, ChannelError> {
        let provider = Arc::new(VoiceSession::new(
            backend.id.clone(),
            backend.room_id.clone(),
            participant.unwrap_or_else(|| backend.participant_id.clone()),
            ChannelId::new("realtime-av-bridge")?,
            VoiceSessionOptions::default(),
        ));
        let tracked = self.backend.get_session(&backend.id);
        if tracked.as_ref().is_some_and(|s| !Arc::ptr_eq(s, &backend))
            || backend.state() == VoiceSessionState::Ended
        {
            return Err("backend call has ended".into());
        }
        let track = self
            .options
            .video_backend
            .as_ref()
            .and_then(|b| b.for_call(&backend).ok().flatten())
            .filter(|s| {
                s.room_id == backend.room_id
                    && s.channel_id == backend.channel_id
                    && s.participant_id == backend.participant_id
            });
        let source = Arc::new(VideoSession::new(
            provider.id.clone(),
            provider.room_id.clone(),
            provider.participant_id.clone(),
            provider.channel_id.clone(),
            VideoSessionOptions {
                state: VideoSessionState::Active,
                ..Default::default()
            },
        ));
        Ok(Arc::new(Call {
            provider,
            input_rate: capture_rate(&backend)?,
            accepting_audio: AtomicBool::new(false),
            backend,
            track,
            source,
            tracked: tracked.is_some(),
            output,
            avatar: AtomicBool::new(false),
            frames: AtomicU64::default(),
            audio: AtomicU64::default(),
            runtime,
            ending: watch::channel(None).0,
            finished: watch::channel(None).0,
        }))
    }

    // A hangup can arrive as soon as the transport's ready callback returns,
    // even when this ID is still waiting for a previous provider disconnect.
    pub(super) fn begin(
        self: &Arc<Self>,
        backend: Arc<VoiceSession>,
        participant: Option<ParticipantId>,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Admission, ChannelError> {
        let (output, frames) = mpsc::channel(8);
        let call = self.prepare(backend, participant, output, runtime.clone())?;
        let previous = {
            let mut state = lock(&self.state);
            if state.closed {
                return Err("realtime bridge closed".into());
            }
            let id = &call.backend.id;
            if state.calls.get(id).is_some_and(|old| old.live()) {
                return Err("session id in use".into());
            }
            state.calls.insert(id.clone(), Arc::clone(&call))
        };
        let (ready, rx) = oneshot::channel();
        runtime.spawn(Arc::clone(self).run(Arc::clone(&call), ready, frames, previous));
        Ok(Admission {
            call,
            ready: rx,
            accepted: false,
        })
    }

    async fn run(
        self: Arc<Self>,
        call: Arc<Call>,
        ready: oneshot::Sender<Result<(), ChannelError>>,
        frames: mpsc::Receiver<VideoFrame>,
        previous: Option<Arc<Call>>,
    ) {
        // Keep the chain intact even if this call ends before it can start.
        let predecessor = match previous {
            Some(old) => wait(&old.finished).await,
            None => Ok(()),
        };
        let mut attempted = false;
        let writer = tokio::spawn(Arc::clone(&self).write_video(Arc::clone(&call), frames));
        let result = if let Err(error) = predecessor {
            Err(error)
        } else {
            tokio::select! {
                biased;
                () = call.ended() => Err("call ended during negotiation".into()),
                result = self.negotiate(&call, &mut attempted) => result,
            }
        };
        if result.is_ok() && !self.backend_live(&call) {
            call.end(End::Remote);
        }
        let failure = match result {
            Ok(()) if call.live() => {
                if ready.send(Ok(())).is_err() {
                    call.end(End::Local);
                }
                call.ended().await;
                None
            }
            result => {
                call.end(End::Local);
                self.return_unused_avatar(&call).await;
                Some((
                    ready,
                    result
                        .err()
                        .unwrap_or_else(|| "call ended during negotiation".into()),
                ))
            }
        };
        if *call.ending.borrow() == Some(End::Remote)
            && let Some(cb) = &self.options.on_call_ended
        {
            cb(
                call.backend.id.clone(),
                call.frames.load(Ordering::Relaxed),
                call.audio.load(Ordering::Relaxed),
            );
        }
        if let Some(pipeline) = &self.pipeline {
            pipeline.reset(&call.provider.id);
        }
        let result = if attempted {
            tokio::time::timeout(
                Duration::from_secs(5),
                self.provider.disconnect(&call.provider),
            )
            .await
            .map_err(|_| "provider disconnect timed out".to_owned())
            .and_then(|r| r.map_err(|e| e.to_string()))
        } else {
            Ok(())
        };
        if attempted {
            lock(&self.state).transcribing.remove(&call.provider.id);
        }
        drop(writer.await);
        {
            let mut state = lock(&self.state);
            if state
                .calls
                .get(&call.backend.id)
                .is_some_and(|s| Arc::ptr_eq(s, &call))
            {
                state.calls.remove(&call.backend.id);
            }
        }
        drop(call.finished.send_replace(Some(result)));
        if let Some((sender, error)) = failure {
            drop(sender.send(Err(error)));
        }
    }

    async fn negotiate(
        self: &Arc<Self>,
        call: &Arc<Call>,
        attempted: &mut bool,
    ) -> Result<(), ChannelError> {
        // The transport may have dropped a waiting caller before emitting
        // the disconnect callback. Check again after each asynchronous start.
        if !self.backend_live(call) {
            call.end(End::Remote);
            return Err("backend call has ended".into());
        }
        self.start_avatar(call).await?;
        if !self.backend_live(call) {
            call.end(End::Remote);
            return Err("backend call has ended".into());
        }
        let options = ConnectOptions {
            system_prompt: self.options.system_prompt.clone(),
            voice: self.options.voice.clone(),
            input_sample_rate: call.input_rate,
            output_sample_rate: self.options.provider_sample_rate,
            ..Default::default()
        };
        if self.options.provider_sample_rate == 0 {
            return Err("invalid provider sample rate".into());
        }
        lock(&self.state)
            .transcribing
            .insert(call.provider.id.clone(), Arc::clone(&call.provider));
        *attempted = true;
        call.accepting_audio.store(true, Ordering::Release);
        tokio::select! {
            result = self.provider.connect(Arc::clone(&call.provider), &options) => result,
            () = self.placeholder(call) => unreachable!(),
        }
    }

    pub(super) async fn shutdown(&self) -> Result<(), ChannelError> {
        let subscriptions = std::mem::take(&mut *lock(&self.subscriptions));
        for unsubscribe in subscriptions {
            unsubscribe();
        }
        let calls: Vec<_> = lock(&self.state).calls.values().cloned().collect();
        for call in &calls {
            call.end(End::Local);
        }
        let mut result = Ok(());
        for call in &calls {
            result = result.and(wait(&call.finished).await);
        }
        if let Some(encoder) = &self.options.encoder {
            result = result.and(encoder.close());
        }
        result = result.and(self.provider.close().await);
        if let Some(avatar) = &self.options.avatar
            && (!avatar.is_async() || self.avatar.lock().await.owned)
        {
            result = result.and(avatar.close().await);
        }
        if let Some(pipeline) = &self.pipeline {
            result = result.and(pipeline.aclose().await);
        }
        result
    }
}
