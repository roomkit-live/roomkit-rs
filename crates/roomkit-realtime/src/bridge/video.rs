//! Keep camera work off the audio path. A worker sends only to the video
//! session bound at admission, even if another call later reuses the ID.
use super::{Call, ChannelError, Inner, VideoFrame, lock};
use roomkit::video::{
    AvatarStartOptions, FeedAudioOptions, encoded_avatar_frame, reserve_async_avatar,
};
use std::{
    sync::{Arc, Mutex, Weak, atomic::Ordering},
    time::Duration,
};
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct AvatarState {
    pub owned: bool,
    owner: Arc<Mutex<Option<Weak<Call>>>>,
}
#[derive(Default)]
pub(super) struct EncoderState {
    previous: Weak<Call>,
}

impl Inner {
    pub(super) async fn start_avatar(
        self: &Arc<Self>,
        call: &Arc<Call>,
    ) -> Result<(), ChannelError> {
        let Some(avatar) = &self.options.avatar else {
            return Ok(());
        };
        // With no video backend, calls still show frames on the taps.
        if self.options.video_backend.is_some() && call.track.is_none() {
            return Ok(());
        }
        let mut state = self.avatar.lock().await;
        if avatar.is_async() {
            if lock(&state.owner).is_some() {
                return Ok(());
            }
            // Install one callback for this instance. A rejected handshake
            // that never supplied audio cannot leave delayed frames behind.
            if !state.owned {
                if !reserve_async_avatar(avatar) {
                    return Ok(());
                }
                state.owned = true;
                let (bridge, owner) = (Arc::downgrade(self), Arc::clone(&state.owner));
                avatar.on_video(Arc::new(move |frame| {
                    let target = lock(&owner).as_ref().and_then(Weak::upgrade);
                    if let (Some(inner), Some(call)) = (bridge.upgrade(), target) {
                        inner.video(&call, frame);
                    }
                }));
            }
            *lock(&state.owner) = Some(Arc::downgrade(call));
        }
        if !avatar.is_started() {
            avatar.start(&[], AvatarStartOptions::default()).await?;
        }
        call.avatar.store(true, Ordering::Release);
        Ok(())
    }

    pub(super) async fn return_unused_avatar(&self, call: &Arc<Call>) {
        if call.audio.load(Ordering::Acquire) != 0 {
            return;
        }
        let state = self.avatar.lock().await;
        let mut owner = lock(&state.owner);
        if owner
            .as_ref()
            .is_some_and(|c| c.ptr_eq(&Arc::downgrade(call)))
        {
            *owner = None;
        }
    }

    pub(super) fn feed_avatar(&self, call: &Arc<Call>, audio: &[u8]) {
        if !call.live() || !call.avatar.load(Ordering::Acquire) {
            return;
        }
        if let Some(avatar) = &self.options.avatar {
            match avatar.feed_audio(
                audio,
                FeedAudioOptions {
                    sample_rate: self.options.provider_sample_rate,
                },
            ) {
                Ok(frames) => {
                    for frame in frames {
                        self.video(call, frame);
                    }
                }
                Err(error) => tracing::warn!(%error,"avatar audio failed"),
            }
        }
    }

    pub(super) fn video(&self, call: &Arc<Call>, frame: VideoFrame) {
        if !call.live() {
            return;
        }
        call.frames.fetch_add(1, Ordering::Relaxed);
        let frame = if let Some(pipeline) = &self.pipeline {
            let key = &call.provider.id;
            let processed = pipeline.process_inbound(key, frame);
            for event in pipeline.drain_events(key) {
                if let (Some(callback), Some(mut detection)) =
                    (&self.options.on_video_detection, event.data)
                {
                    detection.session = Some(Arc::clone(&call.source));
                    let result = callback(detection);
                    call.runtime.spawn(async move {
                        if let Err(error) = result.await {
                            tracing::warn!(%error,"video detection callback failed");
                        }
                    });
                }
            }
            let Some(frame) = processed else {
                return;
            };
            frame
        } else {
            frame
        };
        let taps = lock(&self.taps).clone();
        for tap in taps {
            tap(Arc::clone(&call.provider), frame.clone());
        }
        if call.track.is_some() && self.options.encoder.is_some() {
            // Do not hold up voice or retain an unbounded backlog for a slow encoder.
            drop(call.output.try_send(frame));
        }
    }

    pub(super) async fn placeholder(&self, call: &Call) {
        if let Some(frame) = &self.options.connecting_frame
            && call.track.is_some()
            && self.options.encoder.is_some()
        {
            let delay =
                Duration::from_secs_f64(1.0 / f64::from(self.options.connecting_fps.max(1)));
            loop {
                drop(call.output.try_send(frame.clone()));
                tokio::time::sleep(delay).await;
            }
        }
        std::future::pending::<()>().await;
    }

    pub(super) async fn write_video(
        self: Arc<Self>,
        call: Arc<Call>,
        mut frames: mpsc::Receiver<VideoFrame>,
    ) {
        let (Some(track), Some(video), Some(encoder)) = (
            &call.track,
            &self.options.video_backend,
            &self.options.encoder,
        ) else {
            return;
        };
        let mut seq = 0u32;
        let fps = self.options.video_fps.max(1);
        loop {
            let frame = tokio::select! {
                biased;
                () = call.ended() => return,
                Some(frame) = frames.recv() => frame,
            };
            let encoding = Arc::clone(&self.encoding);
            let encoder = Arc::clone(encoder);
            let session = Arc::downgrade(&call);
            let result = tokio::task::spawn_blocking(move || {
                let mut state = lock(&encoding);
                // A shared H.264 encoder must never reference a different call's picture.
                if !Weak::ptr_eq(&state.previous, &session) {
                    encoder.reset();
                    state.previous = session;
                }
                let units = encoder.encode(&frame)?;
                if units.is_empty() {
                    return Ok(None);
                }
                encoded_avatar_frame(&frame, units, seq, fps).map(Some)
            })
            .await;
            match result {
                Ok(Ok(Some(packet))) => {
                    if !call.live()
                        || video
                            .get_session(&track.id)
                            .is_none_or(|s| !Arc::ptr_eq(&s, track))
                    {
                        return;
                    }
                    Arc::clone(video).send_video_sync(Arc::clone(track), packet);
                    seq = seq.saturating_add(1);
                }
                Ok(Ok(None)) => {}
                Ok(Err(error)) => tracing::warn!(%error,"bridge encoding failed"),
                Err(error) => {
                    tracing::warn!(%error,"bridge encoder worker failed");
                    return;
                }
            }
        }
    }
}
