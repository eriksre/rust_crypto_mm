use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use mm_core::{NormalizedEvent, SinkError, TickSink};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// File magic header for `.mmtick` binary tick archives (`v1`).
pub const MAGIC_V1: &[u8; 8] = b"MMTICK01";
pub const FORMAT_VERSION_V1: u16 = 1;

/// Archive header stored at the start of every `.mmtick` file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveHeader {
    pub version: u16,
    pub created_wall_ns: i64,
    pub symbols: Vec<String>,
}

#[derive(Debug, Error)]
pub enum RecorderError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid mmtick magic header")]
    InvalidMagic,
    #[error("unsupported mmtick version {0}")]
    UnsupportedVersion(u16),
    #[error("codec error: {0}")]
    Codec(String),
}

/// Streaming zstd-compressed binary tick writer implementing [`TickSink`].
///
/// Format v1:
/// - 8-byte uncompressed magic `MMTICK01`
/// - zstd stream containing:
///   - `u32` little-endian header len + bincode [`ArchiveHeader`]
///   - repeated `u32` little-endian frame len + bincode [`NormalizedEvent`]
pub struct TickWriter {
    encoder: zstd::stream::write::Encoder<'static, BufWriter<File>>,
    events_written: u64,
}

impl TickWriter {
    pub fn create(
        path: impl AsRef<Path>,
        header: &ArchiveHeader,
        zstd_level: i32,
    ) -> Result<Self, RecorderError> {
        let mut file = BufWriter::with_capacity(64 * 1024, File::create(path)?);
        file.write_all(MAGIC_V1)?;
        let mut encoder = zstd::stream::write::Encoder::new(file, zstd_level)?;
        let hdr_bytes =
            bincode::serialize(header).map_err(|e| RecorderError::Codec(e.to_string()))?;
        let hdr_len = u32::try_from(hdr_bytes.len())
            .map_err(|_| RecorderError::Codec("header exceeds u32".to_string()))?;
        encoder.write_all(&hdr_len.to_le_bytes())?;
        encoder.write_all(&hdr_bytes)?;
        Ok(Self {
            encoder,
            events_written: 0,
        })
    }

    pub fn events_written(&self) -> u64 {
        self.events_written
    }

    /// Finalizes the zstd frame and flushes the underlying file cleanly.
    pub fn finish(self) -> Result<u64, RecorderError> {
        let count = self.events_written;
        let mut inner = self.encoder.finish()?;
        inner.flush()?;
        Ok(count)
    }
}

impl TickSink for TickWriter {
    fn write_event(&mut self, event: &NormalizedEvent) -> Result<(), SinkError> {
        let bytes =
            bincode::serialize(event).map_err(|e| SinkError::Encode(e.to_string()))?;
        let len = u32::try_from(bytes.len())
            .map_err(|_| SinkError::Encode("event frame exceeds u32".to_string()))?;
        self.encoder.write_all(&len.to_le_bytes())?;
        self.encoder.write_all(&bytes)?;
        self.events_written += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkError> {
        self.encoder.flush()?;
        Ok(())
    }
}

/// Streaming reader over `.mmtick` binary tick archives.
pub struct TickReader {
    header: ArchiveHeader,
    decoder: zstd::stream::read::Decoder<'static, BufReader<File>>,
    buf: Vec<u8>,
}

impl TickReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RecorderError> {
        let mut reader = BufReader::with_capacity(64 * 1024, File::open(path)?);
        let mut magic = [0u8; 8];
        reader.read_exact(&mut magic)?;
        if &magic != MAGIC_V1 {
            return Err(RecorderError::InvalidMagic);
        }
        let mut decoder = zstd::stream::read::Decoder::with_buffer(reader)?;
        let mut len_buf = [0u8; 4];
        decoder.read_exact(&mut len_buf)?;
        let hdr_len = u32::from_le_bytes(len_buf) as usize;
        let mut hdr_bytes = vec![0u8; hdr_len];
        decoder.read_exact(&mut hdr_bytes)?;
        let header: ArchiveHeader =
            bincode::deserialize(&hdr_bytes).map_err(|e| RecorderError::Codec(e.to_string()))?;
        if header.version != FORMAT_VERSION_V1 {
            return Err(RecorderError::UnsupportedVersion(header.version));
        }
        Ok(Self {
            header,
            decoder,
            buf: Vec::with_capacity(512),
        })
    }

    pub fn header(&self) -> &ArchiveHeader {
        &self.header
    }

    pub fn next_event(&mut self) -> Result<Option<NormalizedEvent>, RecorderError> {
        let mut len_buf = [0u8; 4];
        match self.decoder.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(err) => return Err(RecorderError::Io(err)),
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        self.buf.resize(len, 0);
        self.decoder.read_exact(&mut self.buf)?;
        let ev: NormalizedEvent =
            bincode::deserialize(&self.buf).map_err(|e| RecorderError::Codec(e.to_string()))?;
        Ok(Some(ev))
    }
}
