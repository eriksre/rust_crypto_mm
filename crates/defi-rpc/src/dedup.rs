use alloy_primitives::B256;
use hdrhistogram::Histogram;
use mm_defi_core::ChainId;

/// Fixed O(1) ring capacity (power of two) for racing head/event deduplication.
pub const DEDUP_RING_CAP: usize = 256;
const DEDUP_RING_MASK: usize = DEDUP_RING_CAP - 1;

/// Maximum concurrent RPC providers tracked per racer.
pub const MAX_RPC_PROVIDERS: usize = 16;

/// Cap for HdrHistogram recorded lead time (60s in ns).
const MAX_LEAD_NS: u64 = 60_000_000_000;

/// Deduplication identity key for DeFi WS racing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefiDedupKey {
    NewHead {
        chain: ChainId,
        block_number: u64,
        block_hash: B256,
    },
    EventKey {
        chain: ChainId,
        /// 128-bit domain-separated key (e.g. `(tx_hash_hi, log_index)` or HL trade id).
        key_hi: u64,
        key_lo: u64,
    },
}

impl DefiDedupKey {
    /// Mixes key into a 128-bit pair `(hi, lo)` with zero heap allocations.
    #[inline]
    fn to_u128_fingerprint(self) -> (u64, u64) {
        match self {
            Self::NewHead {
                chain,
                block_number,
                block_hash,
            } => {
                let b = block_hash.as_slice();
                let h0 = u64::from_le_bytes(b[0..8].try_into().expect("8 bytes"));
                let h1 = u64::from_le_bytes(b[8..16].try_into().expect("8 bytes"));
                let h2 = u64::from_le_bytes(b[16..24].try_into().expect("8 bytes"));
                let h3 = u64::from_le_bytes(b[24..32].try_into().expect("8 bytes"));
                let hi = (chain.chain_id().rotate_left(17)) ^ block_number ^ h0 ^ h2;
                let lo = h1 ^ h3.rotate_left(7) ^ 0x9e37_79b9_7f4a_7c15;
                (hi, lo)
            }
            Self::EventKey {
                chain,
                key_hi,
                key_lo,
            } => {
                let hi = chain.chain_id().rotate_left(23) ^ key_hi ^ 0x517c_c1b7_2722_0a95;
                let lo = key_lo;
                (hi, lo)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefiDedupOutcome {
    /// First arrival across all racing providers; emit downstream immediately.
    Accept,
    /// Duplicate arrival from a slower provider (or re-delivery); drop and record race lead.
    Duplicate {
        winner_provider_id: u8,
        latency_saved_ns: u64,
    },
}

#[derive(Debug, Clone, Copy, Default)]
struct RingEntry {
    fp_hi: u64,
    fp_lo: u64,
    winner_provider_id: u8,
    winner_mono_ns: u64,
}

#[derive(Debug, Clone)]
pub struct ProviderRaceSnapshot {
    pub provider_id: u8,
    pub wins: u64,
    pub duplicates_dropped: u64,
    pub disconnects: u64,
    pub parse_errors: u64,
    pub latest_block: u64,
    pub win_pct: f64,
}

#[derive(Debug, Clone)]
pub struct RaceSummary {
    pub unique_accepted: u64,
    pub duplicates_dropped: u64,
    pub contested_samples: u64,
    pub lead_p50_ms: f64,
    pub lead_p95_ms: f64,
    pub lead_max_ms: f64,
    pub providers: Vec<ProviderRaceSnapshot>,
}

/// O(1) fixed-size ring buffer deduplicator with per-provider race telemetry.
///
/// Scans backwards from the most recent entry so racing duplicates from slower providers
/// match on iteration 1 in the common case with zero heap allocations.
pub struct RingDedupCache {
    ring: [RingEntry; DEDUP_RING_CAP],
    cursor: usize,
    filled: usize,
    unique_accepted: u64,
    duplicates_dropped: u64,
    provider_wins: [u64; MAX_RPC_PROVIDERS],
    provider_dups: [u64; MAX_RPC_PROVIDERS],
    provider_disconnects: [u64; MAX_RPC_PROVIDERS],
    provider_parse_errors: [u64; MAX_RPC_PROVIDERS],
    provider_latest_block: [u64; MAX_RPC_PROVIDERS],
    lead_saved_ns: Histogram<u64>,
}

impl Default for RingDedupCache {
    fn default() -> Self {
        Self::new()
    }
}

impl RingDedupCache {
    pub fn new() -> Self {
        Self {
            ring: [RingEntry::default(); DEDUP_RING_CAP],
            cursor: 0,
            filled: 0,
            unique_accepted: 0,
            duplicates_dropped: 0,
            provider_wins: [0; MAX_RPC_PROVIDERS],
            provider_dups: [0; MAX_RPC_PROVIDERS],
            provider_disconnects: [0; MAX_RPC_PROVIDERS],
            provider_parse_errors: [0; MAX_RPC_PROVIDERS],
            provider_latest_block: [0; MAX_RPC_PROVIDERS],
            lead_saved_ns: Histogram::new_with_bounds(1, MAX_LEAD_NS, 3)
                .expect("valid hdrhistogram bounds"),
        }
    }

    #[inline]
    pub fn record_provider_block(&mut self, provider_id: u8, block_number: u64) {
        let pid = provider_id as usize;
        if pid < MAX_RPC_PROVIDERS && block_number > self.provider_latest_block[pid] {
            self.provider_latest_block[pid] = block_number;
        }
    }

    /// Read-only check whether `key` is already in the dedup ring (does NOT mutate the ring).
    #[inline]
    pub fn is_duplicate(&self, key: DefiDedupKey) -> bool {
        let (fp_hi, fp_lo) = key.to_u128_fingerprint();
        let mut idx = self.cursor.wrapping_sub(1) & DEDUP_RING_MASK;
        for _ in 0..self.filled {
            let entry = self.ring[idx];
            if entry.fp_hi == fp_hi && entry.fp_lo == fp_lo {
                return true;
            }
            idx = idx.wrapping_sub(1) & DEDUP_RING_MASK;
        }
        false
    }

    #[inline]
    pub fn check_and_record(
        &mut self,
        key: DefiDedupKey,
        provider_id: u8,
        wire_recv_mono_ns: u64,
        block_number: u64,
    ) -> DefiDedupOutcome {
        self.record_provider_block(provider_id, block_number);

        let (fp_hi, fp_lo) = key.to_u128_fingerprint();

        // Scan backwards from the most recently inserted entry.
        let mut idx = self.cursor.wrapping_sub(1) & DEDUP_RING_MASK;
        for _ in 0..self.filled {
            let entry = self.ring[idx];
            if entry.fp_hi == fp_hi && entry.fp_lo == fp_lo {
                let pid = provider_id as usize;
                self.duplicates_dropped += 1;
                if pid < MAX_RPC_PROVIDERS {
                    self.provider_dups[pid] += 1;
                }
                let saved = wire_recv_mono_ns.saturating_sub(entry.winner_mono_ns);
                if provider_id != entry.winner_provider_id && saved > 0 {
                    let _ = self.lead_saved_ns.record(saved.min(MAX_LEAD_NS));
                }
                return DefiDedupOutcome::Duplicate {
                    winner_provider_id: entry.winner_provider_id,
                    latency_saved_ns: saved,
                };
            }
            idx = idx.wrapping_sub(1) & DEDUP_RING_MASK;
        }

        // First arrival: insert at cursor.
        self.ring[self.cursor] = RingEntry {
            fp_hi,
            fp_lo,
            winner_provider_id: provider_id,
            winner_mono_ns: wire_recv_mono_ns,
        };
        self.cursor = (self.cursor + 1) & DEDUP_RING_MASK;
        if self.filled < DEDUP_RING_CAP {
            self.filled += 1;
        }
        let pid = provider_id as usize;
        self.unique_accepted += 1;
        if pid < MAX_RPC_PROVIDERS {
            self.provider_wins[pid] += 1;
        }
        DefiDedupOutcome::Accept
    }

    pub fn record_disconnect(&mut self, provider_id: u8) {
        let pid = provider_id as usize;
        if pid < MAX_RPC_PROVIDERS {
            self.provider_disconnects[pid] += 1;
        }
    }

    pub fn record_parse_error(&mut self, provider_id: u8) {
        let pid = provider_id as usize;
        if pid < MAX_RPC_PROVIDERS {
            self.provider_parse_errors[pid] += 1;
        }
    }

    pub fn summary(&self, num_providers: usize) -> RaceSummary {
        let n = num_providers.min(MAX_RPC_PROVIDERS);
        let total_wins = self.unique_accepted;
        let mut providers = Vec::with_capacity(n);
        for pid in 0..n {
            let wins = self.provider_wins[pid];
            let win_pct = if total_wins > 0 {
                (wins as f64) * 100.0 / (total_wins as f64)
            } else {
                0.0
            };
            providers.push(ProviderRaceSnapshot {
                provider_id: pid as u8,
                wins,
                duplicates_dropped: self.provider_dups[pid],
                disconnects: self.provider_disconnects[pid],
                parse_errors: self.provider_parse_errors[pid],
                latest_block: self.provider_latest_block[pid],
                win_pct,
            });
        }
        let h = &self.lead_saved_ns;
        RaceSummary {
            unique_accepted: self.unique_accepted,
            duplicates_dropped: self.duplicates_dropped,
            contested_samples: h.len(),
            lead_p50_ms: if h.is_empty() {
                0.0
            } else {
                h.value_at_quantile(0.50) as f64 / 1_000_000.0
            },
            lead_p95_ms: if h.is_empty() {
                0.0
            } else {
                h.value_at_quantile(0.95) as f64 / 1_000_000.0
            },
            lead_max_ms: if h.is_empty() {
                0.0
            } else {
                h.max() as f64 / 1_000_000.0
            },
            providers,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_ring_accepts_winner_drops_duplicate_and_evicts_after_capacity() {
        let mut cache = RingDedupCache::new();
        let hash_100 = B256::repeat_byte(0x01);
        let key_100 = DefiDedupKey::NewHead {
            chain: ChainId::HyperEvm,
            block_number: 100,
            block_hash: hash_100,
        };

        // Provider 0 wins at t=10ms
        assert_eq!(
            cache.check_and_record(key_100, 0, 10_000_000, 100),
            DefiDedupOutcome::Accept
        );
        // Provider 1 arrives 50ms later -> Duplicate with exact 50ms lead
        assert_eq!(
            cache.check_and_record(key_100, 1, 60_000_000, 100),
            DefiDedupOutcome::Duplicate {
                winner_provider_id: 0,
                latency_saved_ns: 50_000_000,
            }
        );

        // Same block number with DIFFERENT block hash (reorg!) MUST be accepted!
        let key_100_reorg = DefiDedupKey::NewHead {
            chain: ChainId::HyperEvm,
            block_number: 100,
            block_hash: B256::repeat_byte(0x02),
        };
        assert_eq!(
            cache.check_and_record(key_100_reorg, 1, 65_000_000, 100),
            DefiDedupOutcome::Accept
        );

        let summary = cache.summary(2);
        assert_eq!(summary.unique_accepted, 2);
        assert_eq!(summary.duplicates_dropped, 1);
        assert_eq!(summary.contested_samples, 1);
        assert!((summary.lead_p50_ms - 50.0).abs() < 0.5);
        assert_eq!(summary.providers[0].wins, 1);
        assert_eq!(summary.providers[1].wins, 1);

        // Fill ring completely past DEDUP_RING_CAP to verify bounded O(1) overwrite
        for i in 0..DEDUP_RING_CAP {
            let k = DefiDedupKey::NewHead {
                chain: ChainId::HyperEvm,
                block_number: 200 + i as u64,
                block_hash: B256::from_slice(&[i as u8; 32]),
            };
            assert_eq!(
                cache.check_and_record(k, 0, 100_000_000 + i as u64, 200 + i as u64),
                DefiDedupOutcome::Accept
            );
        }
        // Entry 100 was evicted after DEDUP_RING_CAP new insertions
        assert_eq!(
            cache.check_and_record(key_100, 0, 999_000_000, 100),
            DefiDedupOutcome::Accept
        );
    }
}
