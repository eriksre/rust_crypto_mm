use std::fs::File;
use std::io::{BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};

use mm_core::{MarketEvent, NormalizedEvent, SymbolId};

use crate::format::{
    ArchiveHeader, MAGIC_V1, MAX_FRAME_BYTES, MAX_HEADER_BYTES, RecorderError, SEGMENT_EXTENSION,
};

/// Reads exactly `buf.len()` bytes from a zstd stream, returning a typed truncation or
/// corruption error rather than swallowing `UnexpectedEof`.
fn read_exact_from_stream<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<(), RecorderError> {
    let mut filled = 0usize;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => {
                return Err(RecorderError::TruncatedFrame {
                    expected_bytes: buf.len(),
                    actual_bytes: filled,
                });
            }
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(RecorderError::CorruptFrame(err.to_string())),
        }
    }
    Ok(())
}

/// Reads the 4-byte frame length prefix.
///
/// Returns `Ok(None)` **only** on a clean zstd end-of-frame at byte offset 0.
/// Any partial prefix (`1..=3` bytes before EOF) or zstd decoder error (including truncated
/// compressed frames or checksum mismatches) fails loudly.
fn read_frame_len<R: Read>(reader: &mut R) -> Result<Option<usize>, RecorderError> {
    let mut len_buf = [0u8; 4];
    let mut filled = 0usize;
    while filled < 4 {
        match reader.read(&mut len_buf[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => {
                return Err(RecorderError::TruncatedFrame {
                    expected_bytes: 4,
                    actual_bytes: filled,
                });
            }
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(RecorderError::CorruptFrame(err.to_string())),
        }
    }
    Ok(Some(u32::from_le_bytes(len_buf) as usize))
}

/// Streaming reader over a single `.mmtick.zst` binary tick archive.
pub struct TickReader {
    header: ArchiveHeader,
    decoder: zstd::stream::read::Decoder<'static, BufReader<File>>,
    buf: Vec<u8>,
    events_read: u64,
    uncompressed_bytes_read: u64,
    compressed_bytes: u64,
    iter_done: bool,
}

impl TickReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RecorderError> {
        let file = File::open(path)?;
        let compressed_bytes = file.metadata()?.len();
        let mut reader = BufReader::with_capacity(64 * 1024, file);

        // Read 8-byte magic strictly.
        let mut magic = [0u8; 8];
        let mut magic_filled = 0usize;
        while magic_filled < magic.len() {
            match reader.read(&mut magic[magic_filled..]) {
                Ok(0) => {
                    return Err(RecorderError::TruncatedFrame {
                        expected_bytes: magic.len(),
                        actual_bytes: magic_filled,
                    });
                }
                Ok(n) => magic_filled += n,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(RecorderError::Io(err)),
            }
        }
        if &magic != MAGIC_V1 {
            return Err(RecorderError::InvalidMagic);
        }

        let mut decoder = zstd::stream::read::Decoder::with_buffer(reader)?;
        let mut len_buf = [0u8; 4];
        read_exact_from_stream(&mut decoder, &mut len_buf)?;
        let hdr_len = u32::from_le_bytes(len_buf) as usize;
        if hdr_len == 0 {
            return Err(RecorderError::CorruptFrame(
                "zero-length archive header".to_string(),
            ));
        }
        if hdr_len > MAX_HEADER_BYTES {
            return Err(RecorderError::FrameTooLarge {
                len: hdr_len,
                max: MAX_HEADER_BYTES,
            });
        }

        let mut hdr_bytes = vec![0u8; hdr_len];
        read_exact_from_stream(&mut decoder, &mut hdr_bytes)?;
        let header = ArchiveHeader::decode(&hdr_bytes)?;

        Ok(Self {
            header,
            decoder,
            buf: Vec::with_capacity(512),
            events_read: 0,
            uncompressed_bytes_read: 4 + hdr_len as u64,
            compressed_bytes,
            iter_done: false,
        })
    }

    /// Opens `path` as the next segment of one continuous read that has just finished the
    /// segment with header `previous` (`None` for the first segment read).
    ///
    /// When this segment directly follows `previous` in the same recorder run
    /// ([`ArchiveHeader::follows`]), its leading checkpoint frames are skipped: the reader already
    /// holds exactly those books, and replaying them again would overwrite fresher state (a newer
    /// BBO, resting-order queue positions) with the L2 view at the rotation. Otherwise (the first
    /// segment read, or its predecessor is missing) the checkpoints are returned so its books are
    /// seeded.
    pub fn open_continuing(
        path: impl AsRef<Path>,
        previous: Option<&ArchiveHeader>,
    ) -> Result<Self, RecorderError> {
        let mut reader = Self::open(path)?;
        if previous.is_some_and(|prev| reader.header.follows(prev)) {
            reader.skip_checkpoint_frames()?;
        }
        Ok(reader)
    }

    /// Reads past the header's declared checkpoint frames, failing loudly if the segment holds
    /// fewer of them, or one is not a `BookSnapshot`.
    fn skip_checkpoint_frames(&mut self) -> Result<(), RecorderError> {
        let declared = self.header.checkpoint_frames;
        for idx in 0..declared {
            match self.decode_frame()? {
                Some(NormalizedEvent {
                    payload: MarketEvent::BookSnapshot { .. },
                    ..
                }) => {}
                Some(other) => {
                    return Err(RecorderError::CorruptFrame(format!(
                        "checkpoint frame {idx} of {declared} is not a BookSnapshot: {:?}",
                        other.payload.stream_kind()
                    )));
                }
                None => {
                    return Err(RecorderError::CorruptFrame(format!(
                        "header declares {declared} checkpoint frames but the segment ends after {idx}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Reads only the [`ArchiveHeader`] from a `.mmtick.zst` file without decoding all events.
    pub fn read_header(path: impl AsRef<Path>) -> Result<ArchiveHeader, RecorderError> {
        let reader = Self::open(path)?;
        Ok(reader.header)
    }

    #[inline]
    pub fn header(&self) -> &ArchiveHeader {
        &self.header
    }

    /// Resolves a [`SymbolId`] using this archive's embedded symbol table.
    #[inline]
    pub fn symbol_name(&self, id: SymbolId) -> Option<&str> {
        self.header.symbol_name(id)
    }

    #[inline]
    pub fn events_read(&self) -> u64 {
        self.events_read
    }

    #[inline]
    pub fn uncompressed_bytes_read(&self) -> u64 {
        self.uncompressed_bytes_read
    }

    #[inline]
    pub fn compressed_bytes(&self) -> u64 {
        self.compressed_bytes
    }

    /// Decodes the next [`NormalizedEvent`] from the archive.
    ///
    /// Returns `Ok(None)` only at a verified clean zstd end-of-frame. Truncated frames,
    /// corrupt zstd checksums, oversized lengths, and invalid payloads return `Err`.
    pub fn next_event(&mut self) -> Result<Option<NormalizedEvent>, RecorderError> {
        let ev = self.decode_frame()?;
        if ev.is_some() {
            self.events_read += 1;
        }
        Ok(ev)
    }

    fn decode_frame(&mut self) -> Result<Option<NormalizedEvent>, RecorderError> {
        let Some(len) = read_frame_len(&mut self.decoder)? else {
            return Ok(None);
        };
        if len == 0 {
            return Err(RecorderError::CorruptFrame(
                "zero-length event frame".to_string(),
            ));
        }
        if len > MAX_FRAME_BYTES {
            return Err(RecorderError::FrameTooLarge {
                len,
                max: MAX_FRAME_BYTES,
            });
        }
        self.buf.resize(len, 0);
        read_exact_from_stream(&mut self.decoder, &mut self.buf)?;
        let ev: NormalizedEvent =
            bincode::deserialize(&self.buf).map_err(|e| RecorderError::Codec(e.to_string()))?;
        self.uncompressed_bytes_read += 4 + len as u64;
        Ok(Some(ev))
    }
}

impl Iterator for TickReader {
    type Item = Result<NormalizedEvent, RecorderError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.iter_done {
            return None;
        }
        match self.next_event() {
            Ok(Some(ev)) => Some(Ok(ev)),
            Ok(None) => {
                self.iter_done = true;
                None
            }
            Err(err) => {
                self.iter_done = true;
                Some(Err(err))
            }
        }
    }
}

/// Lists finalized `.mmtick.zst` files in `dir` (ignoring `.mmtick.zst.tmp` and unrelated files),
/// sorted lexicographically by filename.
pub fn list_segment_paths(dir: impl AsRef<Path>) -> Result<Vec<PathBuf>, RecorderError> {
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.ends_with(SEGMENT_EXTENSION) {
            paths.push(path);
        }
    }
    paths.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    Ok(paths)
}

/// Streaming reader across a directory of chronologically ordered `.mmtick.zst` segments.
///
/// Keeps only one segment file open at a time, automatically advancing across segment
/// boundaries while exposing each active segment's embedded symbol table. The segments read as
/// one continuous stream: a segment that directly follows the one just read opens past its
/// checkpoint frames (see [`TickReader::open_continuing`]), so every book update is delivered
/// once, exactly as recorded.
pub struct SegmentDirReader {
    segments: Vec<PathBuf>,
    next_index: usize,
    active: Option<(PathBuf, TickReader)>,
    /// Header of the last segment read to its end.
    previous: Option<ArchiveHeader>,
    total_events_read: u64,
    iter_done: bool,
}

impl SegmentDirReader {
    /// Opens a directory of finalized `.mmtick.zst` segments and orders them chronologically
    /// by `(ArchiveHeader::created_wall_ns, filename)`.
    ///
    /// In-progress `.mmtick.zst.tmp` files and non-segment files (e.g. `uploaded.jsonl`) are
    /// ignored. Any corrupt/invalid `.mmtick.zst` header fails immediately.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, RecorderError> {
        let raw_paths = list_segment_paths(dir)?;
        let mut keyed: Vec<(i64, PathBuf)> = Vec::with_capacity(raw_paths.len());
        for path in raw_paths {
            let header = TickReader::read_header(&path)?;
            keyed.push((header.created_wall_ns, path));
        }
        keyed.sort_by(|(ts_a, path_a), (ts_b, path_b)| {
            ts_a.cmp(ts_b)
                .then_with(|| path_a.file_name().cmp(&path_b.file_name()))
        });
        let segments = keyed.into_iter().map(|(_, p)| p).collect();
        Ok(Self::from_paths(segments))
    }

    /// Creates a streaming reader over an explicit ordered list of `.mmtick.zst` paths.
    pub fn from_paths(segments: Vec<PathBuf>) -> Self {
        Self {
            segments,
            next_index: 0,
            active: None,
            previous: None,
            total_events_read: 0,
            iter_done: false,
        }
    }

    /// Ordered list of segment paths that this reader will traverse.
    pub fn segment_paths(&self) -> &[PathBuf] {
        &self.segments
    }

    /// Header of the currently open segment, if one has been opened.
    pub fn current_header(&self) -> Option<&ArchiveHeader> {
        self.active.as_ref().map(|(_, r)| r.header())
    }

    /// Path of the currently open segment, if one has been opened.
    pub fn current_segment_path(&self) -> Option<&Path> {
        self.active.as_ref().map(|(p, _)| p.as_path())
    }

    /// Resolves a [`SymbolId`] against the currently active segment's symbol table.
    pub fn current_symbol_name(&self, id: SymbolId) -> Option<&str> {
        self.active.as_ref().and_then(|(_, r)| r.symbol_name(id))
    }

    #[inline]
    pub fn total_events_read(&self) -> u64 {
        self.total_events_read
    }

    /// Reads the next event across all segments, seamlessly rotating across segment files.
    pub fn next_event(&mut self) -> Result<Option<NormalizedEvent>, RecorderError> {
        loop {
            if let Some((_, reader)) = self.active.as_mut() {
                if let Some(ev) = reader.next_event()? {
                    self.total_events_read += 1;
                    return Ok(Some(ev));
                }
                if let Some((_, finished)) = self.active.take() {
                    self.previous = Some(finished.header);
                }
            }

            if self.next_index >= self.segments.len() {
                return Ok(None);
            }
            let path = self.segments[self.next_index].clone();
            self.next_index += 1;
            let reader = TickReader::open_continuing(&path, self.previous.as_ref())?;
            self.active = Some((path, reader));
        }
    }
}

impl Iterator for SegmentDirReader {
    type Item = Result<NormalizedEvent, RecorderError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.iter_done {
            return None;
        }
        match self.next_event() {
            Ok(Some(ev)) => Some(Ok(ev)),
            Ok(None) => {
                self.iter_done = true;
                None
            }
            Err(err) => {
                self.iter_done = true;
                Some(Err(err))
            }
        }
    }
}
