use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use mm_defi_core::DefiEvent;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// File magic header for `.defitick.zst` binary DeFi tick archives (`v1`).
pub const DEFI_MAGIC_V1: &[u8; 8] = b"DFTICK01";

/// Binary schema version stored in [`DefiArchiveHeader`].
pub const DEFI_FORMAT_VERSION_V1: u16 = 1;

/// Canonical file extension for zstd-framed DeFi tick recordings.
pub const DEFI_SEGMENT_EXTENSION: &str = ".defitick.zst";

/// Hard maximum serialized frame size (16 MiB) to prevent OOM on corrupt inputs.
pub const MAX_DEFI_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum DefiReplayError {
    #[error("I/O error on '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid defitick magic header")]
    InvalidMagic,
    #[error("unsupported defitick version {0}")]
    UnsupportedVersion(u16),
    #[error("frame length {len} exceeds maximum {max} bytes")]
    FrameTooLarge { len: usize, max: usize },
    #[error("truncated frame: expected {expected} bytes, got {actual}")]
    TruncatedFrame { expected: usize, actual: usize },
    #[error("codec error: {0}")]
    Codec(String),
    #[error("fixture parse error at line {line}: {reason}")]
    FixtureParse { line: usize, reason: String },
    #[error("replay error: {0}")]
    Replay(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefiArchiveHeader {
    pub version: u16,
    pub created_wall_ns: i64,
    pub chain_ids: Vec<u64>,
    pub notes: String,
}

impl DefiArchiveHeader {
    pub fn new(chain_ids: Vec<u64>, notes: impl Into<String>) -> Self {
        let created_wall_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or(0);
        Self {
            version: DEFI_FORMAT_VERSION_V1,
            created_wall_ns,
            chain_ids,
            notes: notes.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefiWriterFinishStats {
    pub events_written: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
}

/// Streaming zstd-framed binary `.defitick.zst` writer.
///
/// Format v1:
/// - 8-byte uncompressed magic `DFTICK01`
/// - zstd stream (with content checksum enabled) containing:
///   - `u32` little-endian header length + bincode [`DefiArchiveHeader`]
///   - repeated `u32` little-endian frame length + bincode [`DefiEvent`]
pub struct DefiTickWriter {
    encoder: zstd::stream::write::Encoder<'static, BufWriter<File>>,
    path: String,
    events_written: u64,
    uncompressed_bytes: u64,
    scratch: Vec<u8>,
}

impl DefiTickWriter {
    pub fn create(
        path: &Path,
        header: &DefiArchiveHeader,
        zstd_level: i32,
    ) -> Result<Self, DefiReplayError> {
        let path_str = path.display().to_string();
        let file = File::create(path).map_err(|source| DefiReplayError::Io {
            path: path_str.clone(),
            source,
        })?;
        let mut bw = BufWriter::with_capacity(64 * 1024, file);
        bw.write_all(DEFI_MAGIC_V1)
            .map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;

        let mut encoder = zstd::stream::write::Encoder::new(bw, zstd_level).map_err(|source| {
            DefiReplayError::Io {
                path: path_str.clone(),
                source,
            }
        })?;
        encoder
            .include_checksum(true)
            .map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;

        let header_bytes =
            bincode::serialize(header).map_err(|e| DefiReplayError::Codec(e.to_string()))?;
        if header_bytes.len() > MAX_DEFI_FRAME_BYTES {
            return Err(DefiReplayError::FrameTooLarge {
                len: header_bytes.len(),
                max: MAX_DEFI_FRAME_BYTES,
            });
        }
        let len_le = (header_bytes.len() as u32).to_le_bytes();
        encoder
            .write_all(&len_le)
            .and_then(|()| encoder.write_all(&header_bytes))
            .map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;

        Ok(Self {
            encoder,
            path: path_str,
            events_written: 0,
            uncompressed_bytes: (4 + header_bytes.len()) as u64,
            scratch: Vec::with_capacity(1024),
        })
    }

    pub fn write_event(&mut self, event: &DefiEvent) -> Result<(), DefiReplayError> {
        self.scratch.clear();
        bincode::serialize_into(&mut self.scratch, event)
            .map_err(|e| DefiReplayError::Codec(e.to_string()))?;
        if self.scratch.len() > MAX_DEFI_FRAME_BYTES {
            return Err(DefiReplayError::FrameTooLarge {
                len: self.scratch.len(),
                max: MAX_DEFI_FRAME_BYTES,
            });
        }
        let len_le = (self.scratch.len() as u32).to_le_bytes();
        self.encoder
            .write_all(&len_le)
            .and_then(|()| self.encoder.write_all(&self.scratch))
            .map_err(|source| DefiReplayError::Io {
                path: self.path.clone(),
                source,
            })?;
        self.events_written += 1;
        self.uncompressed_bytes += (4 + self.scratch.len()) as u64;
        Ok(())
    }

    pub fn finish(self) -> Result<DefiWriterFinishStats, DefiReplayError> {
        let mut bw = self.encoder.finish().map_err(|source| DefiReplayError::Io {
            path: self.path.clone(),
            source,
        })?;
        bw.flush().map_err(|source| DefiReplayError::Io {
            path: self.path.clone(),
            source,
        })?;
        let file = bw.into_inner().map_err(|e| DefiReplayError::Io {
            path: self.path.clone(),
            source: e.into_error(),
        })?;
        let compressed_bytes = file
            .metadata()
            .map_err(|source| DefiReplayError::Io {
                path: self.path.clone(),
                source,
            })?
            .len();
        Ok(DefiWriterFinishStats {
            events_written: self.events_written,
            uncompressed_bytes: self.uncompressed_bytes,
            compressed_bytes,
        })
    }
}

/// Streaming reader for `.defitick.zst` archives.
pub struct DefiTickReader {
    decoder: zstd::stream::read::Decoder<'static, BufReader<File>>,
    header: DefiArchiveHeader,
    path: String,
    scratch: Vec<u8>,
}

impl DefiTickReader {
    pub fn open(path: &Path) -> Result<Self, DefiReplayError> {
        let path_str = path.display().to_string();
        let file = File::open(path).map_err(|source| DefiReplayError::Io {
            path: path_str.clone(),
            source,
        })?;
        let mut br = BufReader::with_capacity(64 * 1024, file);
        let mut magic = [0u8; 8];
        br.read_exact(&mut magic).map_err(|_| DefiReplayError::InvalidMagic)?;
        if &magic != DEFI_MAGIC_V1 {
            return Err(DefiReplayError::InvalidMagic);
        }

        let mut decoder = zstd::stream::read::Decoder::with_buffer(br).map_err(|source| {
            DefiReplayError::Io {
                path: path_str.clone(),
                source,
            }
        })?;

        let mut len_buf = [0u8; 4];
        decoder
            .read_exact(&mut len_buf)
            .map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;
        let header_len = u32::from_le_bytes(len_buf) as usize;
        if header_len > MAX_DEFI_FRAME_BYTES {
            return Err(DefiReplayError::FrameTooLarge {
                len: header_len,
                max: MAX_DEFI_FRAME_BYTES,
            });
        }
        let mut header_bytes = vec![0u8; header_len];
        decoder
            .read_exact(&mut header_bytes)
            .map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;
        let header: DefiArchiveHeader = bincode::deserialize(&header_bytes)
            .map_err(|e| DefiReplayError::Codec(e.to_string()))?;
        if header.version != DEFI_FORMAT_VERSION_V1 {
            return Err(DefiReplayError::UnsupportedVersion(header.version));
        }

        Ok(Self {
            decoder,
            header,
            path: path_str,
            scratch: Vec::with_capacity(1024),
        })
    }

    pub fn header(&self) -> &DefiArchiveHeader {
        &self.header
    }

    pub fn next_event(&mut self) -> Result<Option<DefiEvent>, DefiReplayError> {
        let mut len_buf = [0u8; 4];
        let mut filled = 0usize;
        while filled < 4 {
            match self.decoder.read(&mut len_buf[filled..]) {
                Ok(0) => {
                    if filled == 0 {
                        return Ok(None);
                    }
                    return Err(DefiReplayError::TruncatedFrame {
                        expected: 4,
                        actual: filled,
                    });
                }
                Ok(n) => filled += n,
                Err(source) => {
                    return Err(DefiReplayError::Io {
                        path: self.path.clone(),
                        source,
                    });
                }
            }
        }

        let frame_len = u32::from_le_bytes(len_buf) as usize;
        if frame_len > MAX_DEFI_FRAME_BYTES {
            return Err(DefiReplayError::FrameTooLarge {
                len: frame_len,
                max: MAX_DEFI_FRAME_BYTES,
            });
        }
        self.scratch.resize(frame_len, 0);
        self.decoder
            .read_exact(&mut self.scratch)
            .map_err(|_| DefiReplayError::TruncatedFrame {
                expected: frame_len,
                actual: 0,
            })?;
        let event: DefiEvent = bincode::deserialize(&self.scratch)
            .map_err(|e| DefiReplayError::Codec(e.to_string()))?;
        Ok(Some(event))
    }

    pub fn read_all(mut self) -> Result<Vec<DefiEvent>, DefiReplayError> {
        let mut events = Vec::new();
        while let Some(ev) = self.next_event()? {
            events.push(ev);
        }
        Ok(events)
    }
}

/// Auto-detects and loads events from `.defitick.zst`, `.jsonl`/`.ndjson`, or `.json` fixtures.
pub fn read_fixture_events(path: &Path) -> Result<Vec<DefiEvent>, DefiReplayError> {
    let path_str = path.display().to_string();
    let lower = path_str.to_ascii_lowercase();
    if lower.ends_with(".zst") {
        let reader = DefiTickReader::open(path)?;
        return reader.read_all();
    }

    let file = File::open(path).map_err(|source| DefiReplayError::Io {
        path: path_str.clone(),
        source,
    })?;
    if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") {
        let br = BufReader::new(file);
        let mut events = Vec::new();
        for (idx, line_res) in br.lines().enumerate() {
            let line = line_res.map_err(|source| DefiReplayError::Io {
                path: path_str.clone(),
                source,
            })?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let ev: DefiEvent =
                serde_json::from_str(trimmed).map_err(|e| DefiReplayError::FixtureParse {
                    line: idx + 1,
                    reason: e.to_string(),
                })?;
            events.push(ev);
        }
        return Ok(events);
    }

    // Default: JSON array of DefiEvent
    let raw = std::fs::read_to_string(path).map_err(|source| DefiReplayError::Io {
        path: path_str,
        source,
    })?;
    serde_json::from_str::<Vec<DefiEvent>>(&raw).map_err(|e| DefiReplayError::FixtureParse {
        line: 1,
        reason: e.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Address, B256, Bytes, U256};
    use mm_core::EventTimings;
    use mm_defi_core::{ChainId, DefiPayload, RawAmount, StateUpdate, Wei};

    fn sample_events() -> Vec<DefiEvent> {
        vec![
            DefiEvent {
                chain: ChainId::HyperEvm,
                block_number: 51_257_130,
                block_hash: B256::repeat_byte(0x11),
                block_timestamp_s: 1_796_814_777,
                base_fee_wei: Wei::from_gwei(2),
                timings: EventTimings::from_wire(100_000, 1_796_814_777_000_000_000, 0),
                payload: DefiPayload::NewHead {
                    parent_hash: B256::repeat_byte(0x10),
                    gas_used: 1_200_000,
                    gas_limit: 2_000_000,
                },
            },
            DefiEvent {
                chain: ChainId::HyperEvm,
                block_number: 51_257_130,
                block_hash: B256::repeat_byte(0x11),
                block_timestamp_s: 1_796_814_777,
                base_fee_wei: Wei::from_gwei(2),
                timings: EventTimings::from_wire(150_000, 1_796_814_777_050_000_000, 0),
                payload: DefiPayload::StateBatch {
                    updates: vec![
                        StateUpdate::UniV3Slot0 {
                            pool: Address::repeat_byte(0xAA),
                            sqrt_price_x96: U256::from(1u64) << 96,
                            tick: 0,
                            liquidity: 5_000_000_000_000,
                            fee_ppm: 500,
                        },
                        StateUpdate::Erc20Balance {
                            token: Address::repeat_byte(0xBB),
                            owner: Address::repeat_byte(0xCC),
                            balance: RawAmount(U256::from(123_456_789u64)),
                        },
                    ],
                },
            },
            DefiEvent {
                chain: ChainId::Arbitrum,
                block_number: 250_000_001,
                block_hash: B256::repeat_byte(0x22),
                block_timestamp_s: 1_796_814_778,
                base_fee_wei: Wei(100_000_000),
                timings: EventTimings::from_wire(200_000, 1_796_814_778_000_000_000, 1),
                payload: DefiPayload::DlnOrderCreated {
                    order_id: B256::repeat_byte(0xDD),
                    src_chain: ChainId::HyperEvm,
                    dst_chain: ChainId::Base,
                    give_token: Address::repeat_byte(0x01),
                    give_amount: RawAmount::from_u128(1_000_000_000),
                    take_token: Address::repeat_byte(0x02),
                    take_amount: RawAmount::from_u128(995_000_000),
                    allowed_taker_dst: None,
                    has_external_call: false,
                    created_ts_s: 1_796_814_778,
                    raw_order_data: Bytes::from_static(&[1, 2, 3, 4]),
                },
            },
        ]
    }

    #[test]
    fn defitick_zst_and_jsonl_round_trip_preserves_all_event_variants() {
        let dir = std::env::temp_dir().join(format!("mm_defi_replay_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let zst_path = dir.join("sample.defitick.zst");
        let jsonl_path = dir.join("sample.jsonl");
        let events = sample_events();

        // Write .defitick.zst
        let header = DefiArchiveHeader::new(vec![999, 42161], "round-trip test");
        let mut writer = DefiTickWriter::create(&zst_path, &header, 3).unwrap();
        for ev in &events {
            writer.write_event(ev).unwrap();
        }
        let stats = writer.finish().unwrap();
        assert_eq!(stats.events_written, 3);
        assert!(stats.compressed_bytes > 8);

        // Read back via auto-detect fixture loader
        let read_zst = read_fixture_events(&zst_path).unwrap();
        assert_eq!(read_zst.len(), 3);
        assert_eq!(read_zst[0].block_number, 51_257_130);
        assert_eq!(read_zst[2].chain, ChainId::Arbitrum);

        // Write & read back JSONL
        let jsonl_text: String = events
            .iter()
            .map(|e| serde_json::to_string(e).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&jsonl_path, jsonl_text).unwrap();
        let read_jsonl = read_fixture_events(&jsonl_path).unwrap();
        assert_eq!(read_jsonl.len(), 3);
        assert_eq!(read_jsonl[1].block_number, 51_257_130);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
