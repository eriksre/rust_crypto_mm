use serde::{Deserialize, Serialize};

use crate::book::{BookLevel, Side};
use crate::clock::EventTimings;
use crate::symbol::SymbolId;
use crate::venue::VenueId;

/// Logical market-data stream category, used as part of the deduplication key
/// `(VenueId, SymbolId, StreamKind)`.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StreamKind {
    Bbo = 0,
    Book = 1,
    Trade = 2,
    MarkFunding = 3,
    Status = 4,
}

impl StreamKind {
    pub const COUNT: usize = 5;

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Bbo),
            1 => Some(Self::Book),
            2 => Some(Self::Trade),
            3 => Some(Self::MarkFunding),
            4 => Some(Self::Status),
            _ => None,
        }
    }
}

/// Lifecycle/health status emitted by venue ingestion connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FeedStatusKind {
    Connected,
    Disconnected,
    Resyncing,
    Degraded,
    SequenceGap { expected: u64, got: u64 },
}

/// Normalized venue-agnostic market data payload (fixed-point `1e-8` prices and quantities).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarketEvent {
    Bbo {
        bid_px: i64,
        bid_qty: i64,
        ask_px: i64,
        ask_qty: i64,
    },
    BookSnapshot {
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    },
    BookDelta {
        side: Side,
        price: i64,
        qty: i64,
        is_last_in_batch: bool,
    },
    Trade {
        price: i64,
        qty: i64,
        aggressor_side: Side,
        trade_id: u64,
    },
    MarkFunding {
        mark_px: i64,
        index_px: i64,
        funding_rate_e8: i64,
        next_funding_ts_ns: i64,
    },
    FeedStatus {
        conn_id: u8,
        status: FeedStatusKind,
    },
}

impl MarketEvent {
    #[inline]
    pub const fn stream_kind(&self) -> StreamKind {
        match self {
            Self::Bbo { .. } => StreamKind::Bbo,
            Self::BookSnapshot { .. } | Self::BookDelta { .. } => StreamKind::Book,
            Self::Trade { .. } => StreamKind::Trade,
            Self::MarkFunding { .. } => StreamKind::MarkFunding,
            Self::FeedStatus { .. } => StreamKind::Status,
        }
    }

    /// Fast deterministic 64-bit word-level payload fingerprint used by `PacketDeduplicator`
    /// when a venue stream does not supply a monotonically increasing sequence number (`seq == 0`).
    #[inline]
    pub fn payload_hash(&self) -> u64 {
        const SEED: u64 = 0xcbf2_9ce4_8422_2325;
        const K: u64 = 0x517c_c1b7_2722_0a95;

        #[inline(always)]
        fn mix_u64(h: u64, v: u64) -> u64 {
            (h.rotate_left(5) ^ v).wrapping_mul(K)
        }

        let mut h = SEED;
        match self {
            Self::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                h = mix_u64(h, 1);
                h = mix_u64(h, *bid_px as u64);
                h = mix_u64(h, *bid_qty as u64);
                h = mix_u64(h, *ask_px as u64);
                h = mix_u64(h, *ask_qty as u64);
            }
            Self::BookSnapshot { bids, asks } => {
                h = mix_u64(h, 2);
                h = mix_u64(h, bids.len() as u64);
                for l in bids.iter().take(5) {
                    h = mix_u64(h, l.price as u64);
                    h = mix_u64(h, l.qty as u64);
                }
                h = mix_u64(h, asks.len() as u64);
                for l in asks.iter().take(5) {
                    h = mix_u64(h, l.price as u64);
                    h = mix_u64(h, l.qty as u64);
                }
            }
            Self::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                h = mix_u64(h, 3);
                h = mix_u64(h, side.as_u8() as u64);
                h = mix_u64(h, *price as u64);
                h = mix_u64(h, *qty as u64);
                h = mix_u64(h, u64::from(*is_last_in_batch));
            }
            Self::Trade {
                price,
                qty,
                aggressor_side,
                trade_id,
            } => {
                h = mix_u64(h, 4);
                h = mix_u64(h, *price as u64);
                h = mix_u64(h, *qty as u64);
                h = mix_u64(h, aggressor_side.as_u8() as u64);
                h = mix_u64(h, *trade_id);
            }
            Self::MarkFunding {
                mark_px,
                index_px,
                funding_rate_e8,
                next_funding_ts_ns,
            } => {
                h = mix_u64(h, 5);
                h = mix_u64(h, *mark_px as u64);
                h = mix_u64(h, *index_px as u64);
                h = mix_u64(h, *funding_rate_e8 as u64);
                h = mix_u64(h, *next_funding_ts_ns as u64);
            }
            Self::FeedStatus { conn_id, .. } => {
                h = mix_u64(h, 6);
                h = mix_u64(h, *conn_id as u64);
            }
        }
        // Final avalanche mix.
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^ (h >> 33)
    }
}

/// Unified event envelope emitted by ingestion, recorded to disk, and replayed by strategies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedEvent {
    pub venue: VenueId,
    pub symbol: SymbolId,
    /// Exchange sequence/update/trade ID when available (`0` triggers timestamp+hash dedup).
    pub seq: u64,
    pub timings: EventTimings,
    pub payload: MarketEvent,
}
