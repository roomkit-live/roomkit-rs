//! A single diagnostic PCM file, readable between frames.
use crate::voice::AudioFrame;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::Path,
};

pub(super) struct PcmWav {
    file: File,
    format: (u32, u16, u16),
    length: u32,
}
impl PcmWav {
    pub(super) fn open(path: &Path, f: &AudioFrame) -> io::Result<Self> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(path)?;
        let align = f.channels * f.sample_width;
        file.write_all(b"RIFF\x24\0\0\0WAVEfmt \x10\0\0\0\x01\0")?;
        file.write_all(&f.channels.to_le_bytes())?;
        file.write_all(&f.sample_rate.to_le_bytes())?;
        file.write_all(&(f.sample_rate * u32::from(align)).to_le_bytes())?;
        file.write_all(&align.to_le_bytes())?;
        file.write_all(&(8 * f.sample_width).to_le_bytes())?;
        file.write_all(b"data\0\0\0\0")?;
        Ok(Self {
            file,
            format: (f.sample_rate, f.channels, f.sample_width),
            length: 0,
        })
    }

    pub(super) fn append(&mut self, f: &AudioFrame) -> io::Result<()> {
        if self.format != (f.sample_rate, f.channels, f.sample_width) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "audio format changed during capture",
            ));
        }
        let length = u32::try_from(f.data.len())
            .ok()
            .and_then(|n| self.length.checked_add(n))
            .filter(|n| *n <= u32::MAX - 36)
            .ok_or_else(|| io::Error::other("WAV file size limit reached"))?;
        if f.sample_width == 1 {
            // WAV uses offset binary for 8-bit PCM; AudioFrame samples are signed.
            let encoded: Vec<_> = f.data.iter().map(|byte| byte ^ 0x80).collect();
            self.file.write_all(&encoded)?;
        } else {
            self.file.write_all(&f.data)?;
        }
        // Keep the header playable between frames, including after an interrupted call.
        self.file.seek(SeekFrom::Start(4))?;
        self.file.write_all(&(36 + length).to_le_bytes())?;
        self.file.seek(SeekFrom::Start(40))?;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.seek(SeekFrom::Start(44 + u64::from(length)))?;
        self.length = length;
        Ok(())
    }
}
