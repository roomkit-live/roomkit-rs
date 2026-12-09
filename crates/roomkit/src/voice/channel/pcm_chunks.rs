//! A TTS transport may split interleaved PCM inside a sample. Keep only that suffix.
use crate::{ChannelError, voice::AudioChunk};
use bytes::{Bytes, BytesMut};
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};

#[derive(Default)]
struct Partial {
    bytes: Bytes,
    format: Option<(u32, u16, String)>,
}

impl Partial {
    fn align(&mut self, mut chunk: AudioChunk) -> Result<Option<AudioChunk>, ChannelError> {
        if chunk.data.is_empty() && self.bytes.is_empty() {
            return Ok(Some(chunk));
        }
        if !matches!(chunk.format.as_str(), "pcm_s16le" | "pcm") || !matches!(chunk.channels, 1 | 2)
        {
            return Err("outbound postprocessing requires mono or stereo PCM16".into());
        }
        if !self.bytes.is_empty() {
            if self
                .format
                .as_ref()
                .is_some_and(|(rate, channels, format)| {
                    *rate != chunk.sample_rate
                        || *channels != chunk.channels
                        || format != &chunk.format
                })
            {
                return Err("TTS format changed inside a PCM sample frame".into());
            }
            let mut data = BytesMut::with_capacity(self.bytes.len() + chunk.data.len());
            data.extend_from_slice(&self.bytes);
            data.extend_from_slice(&chunk.data);
            chunk.data = data.freeze();
        }
        let width = 2 * usize::from(chunk.channels);
        let aligned = chunk.data.len() / width * width;
        self.bytes = chunk.data.split_off(aligned);
        if !self.bytes.is_empty() {
            if chunk.is_final {
                return Err("TTS ended inside a PCM sample frame".into());
            }
            self.format = Some((chunk.sample_rate, chunk.channels, chunk.format.clone()));
        }
        Ok((aligned > 0 || chunk.is_final).then_some(chunk))
    }
}

/// Observe complete PCM samples while preserving the transport's original chunks.
pub(super) fn observe(
    chunks: BoxStream<'_, Result<AudioChunk, ChannelError>>,
    taps: crate::voice::pipeline::DebugTapSession,
) -> BoxStream<'_, Result<AudioChunk, ChannelError>> {
    let mut partial = Partial::default();
    chunks
        .inspect_ok(move |chunk| match partial.align(chunk.clone()) {
            Ok(Some(aligned)) => {
                if let Ok(frame) = super::capture::to_frame(&aligned) {
                    taps.before_postprocessors(&frame);
                    taps.after_postprocessors(&frame);
                }
            }
            Ok(None) => {}
            Err(_) => partial = Partial::default(),
        })
        .boxed()
}

pub(super) fn aligned(
    chunks: BoxStream<'_, Result<AudioChunk, ChannelError>>,
) -> BoxStream<'_, Result<AudioChunk, ChannelError>> {
    stream::try_unfold(
        (chunks, Partial::default()),
        |(mut chunks, mut partial)| async move {
            while let Some(chunk) = chunks.try_next().await? {
                if let Some(chunk) = partial.align(chunk)? {
                    return Ok(Some((chunk, (chunks, partial))));
                }
            }
            if !partial.bytes.is_empty() {
                return Err("TTS ended inside a PCM sample frame".into());
            }
            Ok(None)
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn split_stereo_samples_keep_their_bytes_and_truncation_is_an_error() {
        let chunk = |bytes: &[u8]| AudioChunk {
            channels: 2,
            ..AudioChunk::new(Bytes::copy_from_slice(bytes))
        };
        let parts = [chunk(&[1]), chunk(&[2, 3, 4, 5]), chunk(&[6, 7, 8])];
        let aligned_chunks = aligned(stream::iter(parts.map(Ok)).boxed())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(aligned_chunks, [chunk(&[1, 2, 3, 4]), chunk(&[5, 6, 7, 8])]);
        assert!(
            aligned(stream::iter([Ok(chunk(&[1, 2]))]).boxed())
                .try_collect::<Vec<_>>()
                .await
                .is_err()
        );
    }
}
