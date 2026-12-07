//! The same ordered postprocessors serve direct speech and streamed room replies.
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioPostProcessor},
};
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

type Chunks<'a> = BoxStream<'a, Result<AudioChunk, ChannelError>>;

/// Only streams with active sessions or direct, unbound playback hold stage state.
pub(super) struct Output {
    stages: Vec<Arc<dyn AudioPostProcessor>>,
    streams: Mutex<Option<HashMap<String, Active>>>,
}

struct Active {
    users: usize,
    live: Arc<Mutex<bool>>,
}

impl Output {
    pub(super) fn new(stages: &[Arc<dyn AudioPostProcessor>]) -> Option<Arc<Self>> {
        (!stages.is_empty()).then(|| {
            Arc::new(Self {
                stages: stages.to_vec(),
                streams: Mutex::new(Some(HashMap::new())),
            })
        })
    }

    pub(super) fn open(self: &Arc<Self>, key: &str) -> Result<Arc<OutputStream>, ChannelError> {
        let mut streams = super::lock(&self.streams);
        let active = streams
            .as_mut()
            .ok_or("voice output is closed")?
            .entry(key.into())
            .or_insert_with(|| {
                self.reset(key);
                Active {
                    users: 0,
                    live: Arc::new(Mutex::new(true)),
                }
            });
        active.users += 1;
        Ok(Arc::new(OutputStream {
            live: Arc::clone(&active.live),
            chain: Arc::clone(self),
            key: key.into(),
            ended: AtomicBool::default(),
        }))
    }

    fn reset(&self, key: &str) {
        for stage in &self.stages {
            stage.reset(key);
        }
    }

    pub(super) fn close(&self) {
        let streams = super::lock(&self.streams).take();
        if let Some(streams) = streams {
            for (key, active) in streams {
                let mut live = super::lock(&active.live);
                *live = false;
                self.reset(&key);
            }
            for stage in &self.stages {
                stage.close();
            }
        }
    }
}

pub(super) struct OutputStream {
    chain: Arc<Output>,
    live: Arc<Mutex<bool>>,
    key: String,
    ended: AtomicBool,
}

impl OutputStream {
    pub(super) fn finish(&self) {
        if self.ended.swap(true, Ordering::Relaxed) {
            return;
        }
        let mut live = super::lock(&self.live);
        let mut all = super::lock(&self.chain.streams);
        if let Some(streams) = all.as_mut()
            && let Some(active) = streams.get_mut(&self.key)
        {
            active.users -= 1;
            if active.users == 0 {
                *live = false;
                streams.remove(&self.key);
                self.chain.reset(&self.key);
            }
        }
    }

    fn process(&self, mut chunk: AudioChunk) -> Result<AudioChunk, ChannelError> {
        // End/reset waits for in-flight DSP, and a cancelled block cannot recreate state.
        let live = super::lock(&self.live);
        if !*live || self.ended.load(Ordering::Relaxed) {
            return Err("voice output stream ended".into());
        }
        let mut frame = super::capture::to_frame(&chunk)?;
        for stage in &self.chain.stages {
            match stage.process(&frame, &self.key) {
                Ok(output) if output.sample_width == 2 && output.validate().is_ok() => {
                    frame = output;
                }
                Ok(_) => tracing::warn!(
                    stage = stage.name(),
                    "postprocessor returned an invalid PCM16 frame"
                ),
                Err(error) => {
                    tracing::warn!(stage = stage.name(), %error, "outbound audio stage failed");
                }
            }
        }
        chunk.data = frame.data;
        chunk.channels = frame.channels;
        chunk.sample_rate = frame.sample_rate;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "AudioChunk timestamps are integer milliseconds"
        )]
        {
            chunk.timestamp_ms = frame.timestamp_ms.map(|ms| ms as i64);
        }
        Ok(chunk)
    }
}

impl Drop for OutputStream {
    fn drop(&mut self) {
        self.finish();
    }
}

pub(super) fn processed<'a>(output: Option<&Arc<OutputStream>>, chunks: Chunks<'a>) -> Chunks<'a> {
    let Some(output) = output.cloned() else {
        return chunks;
    };
    let chunks = super::pcm_chunks::aligned(chunks);
    stream::try_unfold((chunks, None), move |(mut chunks, mut format)| {
        let output = Arc::clone(&output);
        async move {
            let Some(mut chunk) = chunks.try_next().await? else {
                return Ok(None);
            };
            if chunk.data.is_empty() {
                // A transport validates the final marker against the audio it played.
                if let Some((rate, channels)) = format {
                    chunk.sample_rate = rate;
                    chunk.channels = channels;
                }
            } else {
                chunk = tokio::task::spawn_blocking(move || output.process(chunk)).await??;
                format = Some((chunk.sample_rate, chunk.channels));
            }
            Ok(Some((chunk, (chunks, format))))
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::AudioFrame;
    use std::sync::Mutex;

    #[derive(Debug, Default)]
    struct Broken(Mutex<Vec<String>>);
    impl AudioPostProcessor for Broken {
        fn name(&self) -> &'static str {
            "broken"
        }
        fn process(&self, _: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            Err("fault".into())
        }
        fn reset(&self, key: &str) {
            super::super::lock(&self.0).push(key.into());
        }
        fn close(&self) {
            super::super::lock(&self.0).push("closed".into());
        }
    }
    #[tokio::test]
    async fn the_empty_final_marker_keeps_the_processed_format() {
        #[derive(Debug)]
        struct DoubleRate;
        impl AudioPostProcessor for DoubleRate {
            fn name(&self) -> &'static str {
                "rate"
            }
            fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
                Ok(AudioFrame {
                    sample_rate: frame.sample_rate * 2,
                    ..frame.clone()
                })
            }
        }
        let chain = Output::new(&[Arc::new(DoubleRate)]).unwrap();
        let source = chain.open("listener").unwrap();
        let data = AudioChunk::new(vec![1, 0].into());
        let end = AudioChunk {
            is_final: true,
            ..AudioChunk::new(bytes::Bytes::new())
        };
        let chunks = processed(Some(&source), stream::iter([Ok(data), Ok(end)]).boxed())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].sample_rate, 32000);
        assert_eq!(chunks[1].sample_rate, 32000);
        assert!(chunks[1].is_final && chunks[1].data.is_empty());
    }
    #[test]
    fn an_ended_generation_cannot_recreate_stream_state() {
        let broken = Arc::new(Broken::default());
        let chain = Output::new(&[Arc::<Broken>::clone(&broken)]).unwrap();
        let a = chain.open("a").unwrap();
        let b = chain.open("b").unwrap();
        let chunk = AudioChunk::new(vec![2, 1].into());
        assert_eq!(chunk, a.process(chunk.clone()).unwrap());
        a.finish();
        let fresh = chain.open("a").unwrap();
        assert!(a.process(chunk.clone()).is_err());
        assert_eq!(chunk, fresh.process(chunk.clone()).unwrap());
        assert_eq!(chunk, b.process(chunk.clone()).unwrap());
        b.finish();
        chain.close();
        assert!(fresh.process(chunk).is_err());
        assert!(chain.open("b").is_err());
        drop((a, b, fresh));
        assert_eq!(
            *super::super::lock(&broken.0),
            ["a", "b", "a", "a", "b", "a", "closed"]
        );
    }
}
