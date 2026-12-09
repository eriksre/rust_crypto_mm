use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use mm_core::{NormalizedEvent, SinkError, SymbolId, SymbolRegistry, TickSink};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// File magic header for `.mmtick` binary tick archives (`v1`).
pub const MAGIC_V1: &[u8; 8] = b"MMTICK01";

/// Schema version stored inside [`ArchiveHeader`].
pub const FORMAT_VERSION_V1: u16 = 1;

/// Finalized segment file suffix.
pub const SEGMENT_EXTENSION: &str = ".mmtick.zst";

/// Temporary in-progress segment file suffix (renamed atomically on finalize).
pub const SEGMENT_TMP_EXTENSION: &str = ".mmtick.zst.tmp";

/// Maximum accepted serialized header size (16 MiB) to bound allocations on corrupt inputs.
pub const MAX_HEADER_BYTES: usize = 16 * 1024 * 1024;

/// Maximum accepted serialized event frame size (16 MiB) to bound allocations on corrupt inputs.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Archive header stored at the start of every `.mmtick.zst` file so every segment is
/// permanently self-describing (schema version, UTC start timestamp, full symbol table, and how
/// the segment continues its recorder run).
///
/// Binary layout (bincode): `version`, `created_wall_ns`, `symbols`, then the segment-continuity
/// extension `checkpoint_frames`, `follows_segment_created_wall_ns`. Headers written before the
/// extension existed end after `symbols` and read back as `checkpoint_frames = 0`,
/// `follows_segment_created_wall_ns = None`; readers that predate the extension ignore it as
/// trailing header bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveHeader {
    pub version: u16,
    pub created_wall_ns: i64,
    pub symbols: Vec<String>,
    /// Number of leading frames the recorder synthesized as `BookSnapshot` checkpoints (one per
    /// seeded L2 book) rather than received from a venue, so the segment replays standalone.
    pub checkpoint_frames: u64,
    /// `created_wall_ns` of the segment this one directly follows in the same recorder run.
    /// A reader that has just read that segment already holds every book these checkpoints
    /// describe (see [`ArchiveHeader::follows`]).
    pub follows_segment_created_wall_ns: Option<i64>,
}

/// Fields every `v1` header carries.
#[derive(Deserialize)]
struct HeaderBaseWire {
    version: u16,
    created_wall_ns: i64,
    symbols: Vec<String>,
}

/// Borrowed encoding of [`HeaderBaseWire`] (same bincode layout).
#[derive(Serialize)]
struct HeaderBaseWireRef<'a> {
    version: u16,
    created_wall_ns: i64,
    symbols: &'a [String],
}

/// Segment-continuity extension appended after [`HeaderBaseWire`].
#[derive(Default, Serialize, Deserialize)]
struct HeaderContinuityWire {
    checkpoint_frames: u64,
    follows_segment_created_wall_ns: Option<i64>,
}

impl ArchiveHeader {
    /// Creates a `v1` archive header with an explicit UTC epoch timestamp and symbol list, for a
    /// segment that starts a recording (no checkpoints, follows nothing).
    pub fn new(created_wall_ns: i64, symbols: Vec<String>) -> Self {
        Self {
            version: FORMAT_VERSION_V1,
            created_wall_ns,
            symbols,
            checkpoint_frames: 0,
            follows_segment_created_wall_ns: None,
        }
    }

    /// True when the recorder opened this segment right after finalizing `previous` in the same
    /// run, so a reader that just read `previous` already holds this segment's checkpoint books.
    #[inline]
    pub fn follows(&self, previous: &ArchiveHeader) -> bool {
        self.follows_segment_created_wall_ns == Some(previous.created_wall_ns)
    }

    fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), RecorderError> {
        let codec = |e: bincode::Error| RecorderError::Codec(e.to_string());
        bincode::serialize_into(
            &mut *out,
            &HeaderBaseWireRef {
                version: self.version,
                created_wall_ns: self.created_wall_ns,
                symbols: &self.symbols,
            },
        )
        .map_err(codec)?;
        bincode::serialize_into(
            &mut *out,
            &HeaderContinuityWire {
                checkpoint_frames: self.checkpoint_frames,
                follows_segment_created_wall_ns: self.follows_segment_created_wall_ns,
            },
        )
        .map_err(codec)
    }

    /// Decodes a header frame, rejecting any schema version other than `v1` before reading the
    /// version-specific extension.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, RecorderError> {
        let codec = |e: bincode::Error| RecorderError::Codec(e.to_string());
        let mut rest = bytes;
        let base: HeaderBaseWire = bincode::deserialize_from(&mut rest).map_err(codec)?;
        if base.version != FORMAT_VERSION_V1 {
            return Err(RecorderError::UnsupportedVersion(base.version));
        }
        // Headers written before the continuity extension end here. Bytes after the extension
        // belong to later additive extensions and are ignored, as older readers ignore this one.
        let ext: HeaderContinuityWire = if rest.is_empty() {
            HeaderContinuityWire::default()
        } else {
            bincode::deserialize_from(&mut rest).map_err(codec)?
        };
        Ok(Self {
            version: base.version,
            created_wall_ns: base.created_wall_ns,
            symbols: base.symbols,
            checkpoint_frames: ext.checkpoint_frames,
            follows_segment_created_wall_ns: ext.follows_segment_created_wall_ns,
        })
    }

    /// Snapshots all canonical symbol names from a [`SymbolRegistry`] in `SymbolId` index order.
    pub fn from_registry(created_wall_ns: i64, registry: &SymbolRegistry) -> Self {
        let symbols = registry
            .all_ids()
            .into_iter()
            .filter_map(|id| registry.name(id).map(ToString::to_string))
            .collect();
        Self::new(created_wall_ns, symbols)
    }

    /// Resolves a [`SymbolId`] to its recorded canonical symbol string (e.g. `"BTC-USDT"`).
    #[inline]
    pub fn symbol_name(&self, id: SymbolId) -> Option<&str> {
        self.symbols.get(id.as_u16() as usize).map(String::as_str)
    }
}

/// Returns the current UTC wall-clock time in nanoseconds since the Unix epoch.
pub fn now_wall_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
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
    #[error("truncated mmtick frame: expected {expected_bytes} bytes, got {actual_bytes}")]
    TruncatedFrame {
        expected_bytes: usize,
        actual_bytes: usize,
    },
    #[error("corrupt mmtick frame: {0}")]
    CorruptFrame(String),
    #[error("mmtick frame length {len} exceeds maximum {max} bytes")]
    FrameTooLarge { len: usize, max: usize },
    #[error("invalid recorder configuration: {0}")]
    InvalidConfig(String),
    #[error("recorder worker failed: {0}")]
    WorkerFailed(String),
    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
}

/// Statistics returned when finalizing a [`TickWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterFinishStats {
    pub events_written: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
}

/// Streaming zstd-compressed binary tick writer implementing [`TickSink`].
///
/// Format v1:
/// - 8-byte uncompressed magic `MMTICK01`
/// - zstd stream (with content checksum enabled) containing:
///   - `u32` little-endian header len + bincode [`ArchiveHeader`]
///   - repeated `u32` little-endian frame len + bincode [`NormalizedEvent`]; the first
///     [`ArchiveHeader::checkpoint_frames`] are recorder-synthesized `BookSnapshot` checkpoints
pub struct TickWriter {
    encoder: zstd::stream::write::Encoder<'static, BufWriter<File>>,
    events_written: u64,
    uncompressed_bytes_written: u64,
    scratch: Vec<u8>,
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
        encoder.include_checksum(true)?;

        let mut scratch = Vec::with_capacity(1024);
        header.encode_into(&mut scratch)?;
        if scratch.len() > MAX_HEADER_BYTES {
            return Err(RecorderError::FrameTooLarge {
                len: scratch.len(),
                max: MAX_HEADER_BYTES,
            });
        }
        let hdr_len = u32::try_from(scratch.len())
            .map_err(|_| RecorderError::Codec("header exceeds u32".to_string()))?;
        encoder.write_all(&hdr_len.to_le_bytes())?;
        encoder.write_all(&scratch)?;

        let uncompressed_bytes_written = 4u64 + scratch.len() as u64;
        Ok(Self {
            encoder,
            events_written: 0,
            uncompressed_bytes_written,
            scratch,
        })
    }

    #[inline]
    pub fn events_written(&self) -> u64 {
        self.events_written
    }

    /// Total uncompressed bytes written into the zstd stream (header + event frames).
    #[inline]
    pub fn uncompressed_bytes_written(&self) -> u64 {
        self.uncompressed_bytes_written
    }

    /// Finalizes the zstd frame and flushes the underlying file cleanly.
    pub fn finish(self) -> Result<u64, RecorderError> {
        let stats = self.finish_with_stats(false)?;
        Ok(stats.events_written)
    }

    /// Finalizes the zstd frame, flushes buffers, optionally calls `sync_all()`, and reports
    /// exact event count plus compressed/uncompressed byte totals.
    pub fn finish_with_stats(self, fsync: bool) -> Result<WriterFinishStats, RecorderError> {
        let events_written = self.events_written;
        let uncompressed_bytes = self.uncompressed_bytes_written;
        let mut buf_writer = self.encoder.finish()?;
        buf_writer.flush()?;
        let file = buf_writer
            .into_inner()
            .map_err(|e| RecorderError::Io(e.into_error()))?;
        if fsync {
            file.sync_all()?;
        }
        let compressed_bytes = file.metadata()?.len();
        Ok(WriterFinishStats {
            events_written,
            uncompressed_bytes,
            compressed_bytes,
        })
    }
}

impl TickSink for TickWriter {
    fn write_event(&mut self, event: &NormalizedEvent) -> Result<(), SinkError> {
        self.scratch.clear();
        bincode::serialize_into(&mut self.scratch, event)
            .map_err(|e| SinkError::Encode(e.to_string()))?;
        if self.scratch.len() > MAX_FRAME_BYTES {
            return Err(SinkError::Encode(format!(
                "event frame {} bytes exceeds max {} bytes",
                self.scratch.len(),
                MAX_FRAME_BYTES
            )));
        }
        let len = u32::try_from(self.scratch.len())
            .map_err(|_| SinkError::Encode("event frame exceeds u32".to_string()))?;
        self.encoder.write_all(&len.to_le_bytes())?;
        self.encoder.write_all(&self.scratch)?;
        self.events_written += 1;
        self.uncompressed_bytes_written += 4 + self.scratch.len() as u64;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkError> {
        self.encoder.flush()?;
        Ok(())
    }
}
