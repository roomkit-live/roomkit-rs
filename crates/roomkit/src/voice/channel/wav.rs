//! Read the mono PCM subset accepted by the voice transport. Keep RIFF offsets
//! inside the declared container and skip unknown chunks, including their padding.
use crate::{ChannelError, voice::AudioChunk};
use bytes::Bytes;

/// Local PCM16 WAV passed to a voice channel.
#[derive(Clone, Debug)]
pub enum WavSource {
    /// Complete RIFF file in memory.
    Bytes(Bytes),
    /// Local file path. The read runs outside the async executor.
    Path(std::path::PathBuf),
}

impl From<Bytes> for WavSource {
    fn from(data: Bytes) -> Self {
        Self::Bytes(data)
    }
}
impl From<Vec<u8>> for WavSource {
    fn from(data: Vec<u8>) -> Self {
        Self::Bytes(data.into())
    }
}
impl From<std::path::PathBuf> for WavSource {
    fn from(path: std::path::PathBuf) -> Self {
        Self::Path(path)
    }
}
impl From<&std::path::Path> for WavSource {
    fn from(path: &std::path::Path) -> Self {
        Self::Path(path.to_owned())
    }
}
impl From<&str> for WavSource {
    fn from(path: &str) -> Self {
        Self::Path(path.into())
    }
}
impl From<String> for WavSource {
    fn from(path: String) -> Self {
        Self::Path(path.into())
    }
}
impl WavSource {
    pub(in crate::voice) async fn read(self) -> Result<AudioChunk, ChannelError> {
        match self {
            Self::Bytes(data) => decode(&data),
            Self::Path(path) => {
                tokio::task::spawn_blocking(move || decode(&std::fs::read(path)?.into())).await?
            }
        }
    }
}

fn size(data: &[u8]) -> Result<usize, ChannelError> {
    let bytes = data.get(4..8).ok_or("truncated WAV chunk")?;
    Ok(usize::try_from(u32::from_le_bytes(bytes.try_into()?))?)
}

pub(super) fn decode(data: &Bytes) -> Result<AudioChunk, ChannelError> {
    if data.get(..4) != Some(b"RIFF") || data.get(8..12) != Some(b"WAVE") {
        return Err("expected a RIFF WAV file".into());
    }
    let end = size(data)?.checked_add(8).ok_or("invalid WAV size")?;
    let mut chunks = data.get(12..end).ok_or("truncated WAV file")?;
    let mut rate = None;
    while !chunks.is_empty() {
        let len = size(chunks)?;
        let payload = chunks.get(8..).ok_or("short WAV header")?;
        let part = payload.get(..len).ok_or("truncated WAV data")?;
        match chunks.get(..4).ok_or("missing chunk type")? {
            b"fmt " => {
                if !part.starts_with(&[1, 0, 1, 0])
                    || part.get(12..16) != Some([2, 0, 16, 0].as_slice())
                {
                    return Err("WAV must be uncompressed mono PCM16".into());
                }
                let hz = u32::try_from(size(part)?)?;
                if hz == 0 {
                    return Err("invalid WAV sample rate".into());
                }
                rate = Some(hz);
            }
            b"data" => {
                let sample_rate = rate.ok_or("missing WAV format")?;
                if !len.is_multiple_of(2) {
                    return Err("incomplete PCM16 sample".into());
                }
                return Ok(AudioChunk {
                    sample_rate,
                    is_final: true,
                    ..AudioChunk::new(data.slice_ref(part))
                });
            }
            _ => {}
        }
        chunks = payload.get(len + len % 2..).ok_or("missing WAV padding")?;
    }
    Err("missing WAV data".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    // Python: tests/test_voice_say_play.py::test_play_wav_file_path
    #[tokio::test]
    async fn reads_a_local_path_and_the_same_bytes() -> Result<(), ChannelError> {
        let path = std::env::temp_dir().join(format!("roomkit-{}.wav", uuid::Uuid::new_v4()));
        let data=b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\x02\0\0\0\x01\x02";
        std::fs::write(&path, data)?;
        let read = WavSource::from(path.as_path()).read().await;
        std::fs::remove_file(&path)?;
        assert_eq!(read?, WavSource::from(data.to_vec()).read().await?);
        Ok(())
    }
    #[test]
    fn honors_chunk_padding_and_rejects_truncation_and_stereo() {
        let mut file=b"RIFF0\0\0\0WAVEJUNK\x01\0\0\0x\0fmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\x02\0\0\0\x01\x02".to_vec();
        let audio = decode(&file.clone().into()).unwrap();
        assert_eq!(audio.sample_rate, 8000);
        assert_eq!(audio.data.as_ref(), [1, 2]);
        for n in 0..file.len() {
            assert!(decode(&file.get(..n).unwrap().to_vec().into()).is_err());
        }
        *file.get_mut(32).unwrap() = 2;
        assert!(decode(&file.into()).is_err());
    }
}
