//! A call's output tap never waits on inference, encoding or transport I/O.
use super::lock;
use crate::{
    ChannelError,
    video::{
        AvatarProvider, FeedAudioOptions, VideoBackend, VideoEncoderProvider, VideoFrame,
        VideoFrameOptions, VideoSession,
    },
    voice::AudioChunk,
};
use bytes::Bytes;
use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};

// A callback carries no session. Key the reservation by the actual provider
// allocation, even across channels. Weak references leave the provider free
// to drop and prevent a later allocation reusing its address while claimed.
fn reserve(provider: &Arc<dyn AvatarProvider>) -> bool {
    static OWNERS: Mutex<Vec<Weak<dyn AvatarProvider>>> = Mutex::new(Vec::new());
    let mut owners = lock(&OWNERS);
    owners.retain(|w| w.strong_count() != 0);
    let key = Arc::downgrade(provider);
    if owners.iter().any(|w| Weak::ptr_eq(w, &key)) {
        return false;
    }
    owners.push(key);
    true
}

pub(super) struct Avatar {
    provider: Arc<dyn AvatarProvider>,
    encoder: Option<Arc<dyn VideoEncoderProvider>>,
    encoding: Mutex<()>,
    lifecycle: Mutex<Lifecycle>,
}
struct Lifecycle {
    owns_provider: bool,
    workers: Option<watch::Sender<()>>,
}
impl Avatar {
    pub(super) fn new(
        provider: Arc<dyn AvatarProvider>,
        encoder: Option<Arc<dyn VideoEncoderProvider>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            provider,
            encoder,
            encoding: Mutex::new(()),
            lifecycle: Mutex::new(Lifecycle {
                owns_provider: false,
                workers: Some(watch::channel(()).0),
            }),
        })
    }
    pub(super) fn name(&self) -> &str {
        self.provider.name()
    }
    pub(super) fn bind(
        self: &Arc<Self>,
        backend: &Arc<dyn VideoBackend>,
        session: &Arc<VideoSession>,
    ) -> Option<Tap> {
        self.encoder.as_ref()?;
        let asynchronous = self.provider.is_async();
        let worker = {
            let mut state = lock(&self.lifecycle);
            let worker = state.workers.as_ref()?.subscribe();
            if asynchronous && !reserve(&self.provider) {
                tracing::warn!("asynchronous avatar already reserved, continuing without avatar");
                return None;
            }
            state.owns_provider = true;
            worker
        };
        let (sender, receiver) = mpsc::channel(128);
        let (stop, stopping) = watch::channel(false);
        let accepting = Arc::new(AtomicBool::new(false));
        if asynchronous {
            let accepting = Arc::clone(&accepting);
            let weak = sender.downgrade();
            self.provider.on_video(Arc::new(move |frame| {
                if accepting.load(Ordering::Acquire)
                    && let Some(queue) = weak.upgrade()
                {
                    enqueue(&queue, Input::Frame(frame));
                }
            }));
        }
        let call = Call {
            avatar: Arc::clone(self),
            backend: Arc::downgrade(backend),
            session: Arc::clone(session),
            stopping,
            accepting,
            receiver,
            sequence: 0,
        };
        tokio::spawn(async move {
            call.run().await;
            drop(worker);
        });
        Some(Tap { sender, stop })
    }
    pub(super) async fn close(&self) {
        let (workers, owned) = {
            let mut state = lock(&self.lifecycle);
            let Some(workers) = state.workers.take() else {
                return;
            };
            (workers, state.owns_provider)
        };
        workers.closed().await;
        if (owned || !self.provider.is_async() || reserve(&self.provider))
            && let Err(error) = self.provider.close().await
        {
            tracing::warn!(%error,"closing avatar");
        }
        if let Some(encoder) = self.encoder.clone()
            && !matches!(
                tokio::task::spawn_blocking(move || encoder.close()).await,
                Ok(Ok(()))
            )
        {
            tracing::warn!("closing avatar encoder failed");
        }
    }
}

enum Input {
    Audio(Bytes, u32),
    Frame(VideoFrame),
    Idle,
    EndTurn,
}
pub(super) struct Tap {
    sender: mpsc::Sender<Input>,
    stop: watch::Sender<bool>,
}
fn enqueue(sender: &mpsc::Sender<Input>, input: Input) {
    if let Err(mpsc::error::TrySendError::Full(_)) = sender.try_send(input) {
        tracing::warn!("avatar queue full, dropping input");
    }
}
impl Tap {
    pub(super) fn feed(&self, chunk: &AudioChunk) {
        enqueue(
            &self.sender,
            Input::Audio(chunk.data.clone(), chunk.sample_rate),
        );
    }
    pub(super) fn stop(&self) {
        self.stop.send_replace(true);
    }
}

struct Call {
    avatar: Arc<Avatar>,
    backend: Weak<dyn VideoBackend>,
    session: Arc<VideoSession>,
    stopping: watch::Receiver<bool>,
    accepting: Arc<AtomicBool>,
    receiver: mpsc::Receiver<Input>,
    sequence: u32,
}
impl Call {
    async fn run(mut self) {
        let fps = self.avatar.provider.fps().clamp(1, 1000);
        let idle = Duration::from_secs_f64(1.0 / f64::from(fps));
        let mut speaking = false;
        let mut deadline = tokio::time::Instant::now();
        loop {
            let input = tokio::select! {
                biased;
                _ = self.stopping.changed() => break,
                () = tokio::time::sleep_until(deadline), if speaking => Input::EndTurn,
                item = self.receiver.recv() => match item {
                    Some(item) => item,
                    None => break,
                },
                () = tokio::time::sleep_until(deadline), if !speaking => Input::Idle,
            };
            match input {
                Input::Audio(..) => {
                    speaking = true;
                    self.accepting.store(true, Ordering::Release);
                    deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                }
                Input::Idle | Input::EndTurn => {
                    speaking = false;
                    deadline = tokio::time::Instant::now() + idle;
                }
                Input::Frame(_) => {}
            }
            self.process(input).await;
            // end_turn can emit a final frame. Accept it at callback time
            // even when encoding will only run after the turn has ended.
            if !speaking {
                self.accepting.store(false, Ordering::Release);
            }
        }
        self.accepting.store(false, Ordering::Release);
        if speaking {
            self.process(Input::EndTurn).await;
        }
    }
    async fn process(&mut self, input: Input) {
        let avatar = Arc::clone(&self.avatar);
        let mut sequence = self.sequence;
        let result = tokio::task::spawn_blocking(move || {
            let frames = avatar.generate(input, &mut sequence);
            (sequence, frames)
        })
        .await;
        let frames = match result {
            Ok((seq, Ok(frames))) => {
                self.sequence = seq;
                frames
            }
            Ok((_, Err(error))) => {
                tracing::warn!(%error,"avatar frame failed");
                return;
            }
            Err(error) => {
                tracing::warn!(%error,"avatar worker failed");
                return;
            }
        };
        for frame in frames {
            if *self.stopping.borrow() {
                return;
            }
            if let Some(backend) = self.backend.upgrade() {
                backend.send_video_sync(Arc::clone(&self.session), frame);
            }
        }
    }
}
impl Avatar {
    fn generate(&self, input: Input, sequence: &mut u32) -> Result<Vec<VideoFrame>, ChannelError> {
        let Some(encoder) = &self.encoder else {
            return Ok(Vec::new());
        };
        let frames = match input {
            Input::EndTurn => {
                if self.provider.is_async() {
                    self.provider.end_turn();
                }
                return Ok(Vec::new());
            }
            _ if !self.provider.is_started() => return Ok(Vec::new()),
            Input::Audio(pcm, sample_rate) => self
                .provider
                .feed_audio(&pcm, FeedAudioOptions { sample_rate })?,
            Input::Frame(frame) => vec![frame],
            Input::Idle => self.provider.get_idle_frame().into_iter().collect(),
        };
        let mut output = Vec::new();
        let fps = self.provider.fps().max(1);
        for frame in frames {
            let units = {
                let _guard = lock(&self.encoding);
                encoder.encode(&frame)?
            };
            *sequence = sequence.saturating_add(1);
            if !units.is_empty() {
                output.push(encoded(&frame, units, *sequence, fps)?);
            }
        }
        Ok(output)
    }
}
fn encoded(
    frame: &VideoFrame,
    mut units: Vec<Bytes>,
    sequence: u32,
    fps: u32,
) -> Result<VideoFrame, ChannelError> {
    let keyframe = units
        .iter()
        .any(|nal| nal.first().is_some_and(|first| first & 0x1f == 5));
    let data = if units.len() == 1 {
        units.pop().unwrap_or_default()
    } else {
        let mut data = Vec::new();
        for unit in units {
            data.extend_from_slice(&[0, 0, 0, 1]);
            data.extend_from_slice(&unit);
        }
        Bytes::from(data)
    };
    Ok(VideoFrame::new(
        data,
        VideoFrameOptions {
            width: frame.width,
            height: frame.height,
            keyframe,
            sequence: u64::from(sequence),
            timestamp_ms: Some(f64::from(sequence) * 1000.0 / f64::from(fps)),
            ..Default::default()
        },
    )?)
}
