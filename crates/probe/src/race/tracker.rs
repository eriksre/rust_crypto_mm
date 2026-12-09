//! Winner attribution across racing connections.
//!
//! Each parsed event yields a key (venue, symbol, stream, sequence id — or exchange timestamp +
//! payload hash when the venue has no sequence, matching `PacketDeduplicator`). Arrivals per key
//! are held until every contender has delivered it, it ages past the settle window, or the
//! pending set is full. Only then is it attributed, so the result is correct even when one
//! contender's arrival is processed before an earlier-stamped arrival from another.

use std::collections::{HashMap, VecDeque};

use hdrhistogram::Histogram;
use mm_core::{NormalizedEvent, StreamKind};
use serde::Serialize;

/// Up to 64 contenders (arrival bitmask is a `u64`).
pub const MAX_CONTENDERS: usize = 64;
const MAX_TRACKED_NS: u64 = 60_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RaceKey {
    venue: u8,
    symbol: u16,
    stream: u8,
    id: KeyId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum KeyId {
    Seq(u64),
    TsHash { exchange_ts_ns: i64, hash: u64 },
}

impl RaceKey {
    /// Same identity rule as `PacketDeduplicator`: sequence when present, otherwise
    /// exchange timestamp + payload hash. Status events are not raceable.
    pub fn from_event(ev: &NormalizedEvent) -> Option<Self> {
        let stream = ev.payload.stream_kind();
        if stream == StreamKind::Status {
            return None;
        }
        let id = if ev.seq > 0 {
            KeyId::Seq(ev.seq)
        } else {
            KeyId::TsHash {
                exchange_ts_ns: ev.timings.exchange_ts_ns,
                hash: ev.payload.payload_hash(),
            }
        };
        Some(Self {
            venue: ev.venue.as_u8(),
            symbol: ev.symbol.as_u16(),
            stream: stream.as_u8(),
            id,
        })
    }

    #[cfg(test)]
    pub fn seq(symbol: u16, stream: StreamKind, seq: u64) -> Self {
        Self {
            venue: 0,
            symbol,
            stream: stream.as_u8(),
            id: KeyId::Seq(seq),
        }
    }
}

struct Pending {
    generation: u64,
    first_mono_ns: u64,
    mask: u64,
    arrivals: Vec<(u8, u64)>,
}

struct ContenderAcc {
    keys_seen: u64,
    wins: u64,
    losses: u64,
    solo: u64,
    lead_ns: Histogram<u64>,
    lag_ns: Histogram<u64>,
}

impl ContenderAcc {
    fn new() -> Self {
        Self {
            keys_seen: 0,
            wins: 0,
            losses: 0,
            solo: 0,
            lead_ns: Histogram::new_with_bounds(1, MAX_TRACKED_NS, 3).expect("valid bounds"),
            lag_ns: Histogram::new_with_bounds(1, MAX_TRACKED_NS, 3).expect("valid bounds"),
        }
    }
}

/// Microsecond quantiles of a lead or lag distribution.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct UsQuantiles {
    pub n: u64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

impl UsQuantiles {
    fn from_hist(h: &Histogram<u64>) -> Option<Self> {
        if h.is_empty() {
            return None;
        }
        let us = |v: u64| v as f64 / 1_000.0;
        Some(Self {
            n: h.len(),
            p50_us: us(h.value_at_quantile(0.50)),
            p95_us: us(h.value_at_quantile(0.95)),
            p99_us: us(h.value_at_quantile(0.99)),
            max_us: us(h.max()),
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ContenderResult {
    pub contender: usize,
    /// Keys this contender delivered (contested + solo).
    pub keys_seen: u64,
    /// Contested keys it delivered first.
    pub wins: u64,
    /// Contested keys someone else delivered first.
    pub losses: u64,
    /// Keys only this contender delivered (others down or filtered).
    pub solo: u64,
    /// `wins / (wins + losses)`.
    pub win_rate: Option<f64>,
    /// When winning: margin over the runner-up.
    pub lead: Option<UsQuantiles>,
    /// When losing: delay behind the winner.
    pub lag: Option<UsQuantiles>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TrackerSummary {
    pub contested_keys: u64,
    pub uncontested_keys: u64,
    /// Keys attributed early because the pending set was full.
    pub evicted_incomplete: u64,
    /// Same contender delivering the same key twice (resend or overlapping subscriptions).
    pub same_contender_repeats: u64,
    pub contenders: Vec<ContenderResult>,
}

/// Bounded first-arrival tracker. Single owner; feed it from one task.
pub struct RaceTracker {
    n: usize,
    capacity: usize,
    settle_ns: u64,
    pending: HashMap<RaceKey, Pending>,
    order: VecDeque<(RaceKey, u64)>,
    next_generation: u64,
    acc: Vec<ContenderAcc>,
    contested_keys: u64,
    uncontested_keys: u64,
    evicted_incomplete: u64,
    same_contender_repeats: u64,
}

impl RaceTracker {
    /// `capacity` bounds keys awaiting attribution; `settle_ns` is how long a key waits for
    /// slower contenders before it is attributed with whoever arrived.
    pub fn new(contenders: usize, capacity: usize, settle_ns: u64) -> Self {
        assert!(
            (1..=MAX_CONTENDERS).contains(&contenders),
            "contenders must be 1..={MAX_CONTENDERS}"
        );
        assert!(capacity > 0, "capacity must be > 0");
        Self {
            n: contenders,
            capacity,
            settle_ns,
            pending: HashMap::with_capacity(capacity.min(1 << 16)),
            order: VecDeque::with_capacity(capacity.min(1 << 16)),
            next_generation: 0,
            acc: (0..contenders).map(|_| ContenderAcc::new()).collect(),
            contested_keys: 0,
            uncontested_keys: 0,
            evicted_incomplete: 0,
            same_contender_repeats: 0,
        }
    }

    /// Records that `contender` delivered `key` at monotonic `mono_ns`.
    pub fn record(&mut self, key: RaceKey, contender: usize, mono_ns: u64) {
        assert!(contender < self.n, "contender index out of range");
        let bit = 1u64 << contender;
        let complete = if let Some(p) = self.pending.get_mut(&key) {
            if p.mask & bit != 0 {
                self.same_contender_repeats += 1;
                return;
            }
            p.mask |= bit;
            p.arrivals.push((contender as u8, mono_ns));
            p.first_mono_ns = p.first_mono_ns.min(mono_ns);
            p.arrivals.len() == self.n
        } else {
            let generation = self.next_generation;
            self.next_generation += 1;
            let mut arrivals = Vec::with_capacity(self.n);
            arrivals.push((contender as u8, mono_ns));
            self.pending.insert(
                key,
                Pending {
                    generation,
                    first_mono_ns: mono_ns,
                    mask: bit,
                    arrivals,
                },
            );
            self.order.push_back((key, generation));
            self.n == 1
        };
        if complete {
            let p = self.pending.remove(&key).expect("present");
            self.attribute(p);
        }
        self.expire(mono_ns);
    }

    /// Attributes keys older than the settle window and enforces capacity.
    fn expire(&mut self, now_mono_ns: u64) {
        while let Some(&(key, generation)) = self.order.front() {
            let Some(p) = self.pending.get(&key) else {
                self.order.pop_front();
                continue;
            };
            if p.generation != generation {
                // Key was completed and re-inserted later; this queue slot is stale.
                self.order.pop_front();
                continue;
            }
            let over_capacity = self.pending.len() > self.capacity;
            let aged = now_mono_ns.saturating_sub(p.first_mono_ns) > self.settle_ns;
            if !over_capacity && !aged {
                break;
            }
            self.order.pop_front();
            let p = self.pending.remove(&key).expect("present");
            if over_capacity && !aged {
                self.evicted_incomplete += 1;
            }
            self.attribute(p);
        }
    }

    fn attribute(&mut self, mut p: Pending) {
        for &(c, _) in &p.arrivals {
            self.acc[c as usize].keys_seen += 1;
        }
        if p.arrivals.len() == 1 {
            self.uncontested_keys += 1;
            self.acc[p.arrivals[0].0 as usize].solo += 1;
            return;
        }
        self.contested_keys += 1;
        p.arrivals.sort_by_key(|&(c, t)| (t, c));
        let (winner, t0) = p.arrivals[0];
        let runner_up = p.arrivals[1].1;
        let w = &mut self.acc[winner as usize];
        w.wins += 1;
        w.lead_ns
            .saturating_record(runner_up.saturating_sub(t0).clamp(1, MAX_TRACKED_NS));
        for &(c, t) in &p.arrivals[1..] {
            let a = &mut self.acc[c as usize];
            a.losses += 1;
            a.lag_ns
                .saturating_record(t.saturating_sub(t0).clamp(1, MAX_TRACKED_NS));
        }
    }

    /// Attributes everything still pending and returns the summary.
    pub fn finish(mut self) -> TrackerSummary {
        while let Some((key, generation)) = self.order.pop_front() {
            if self
                .pending
                .get(&key)
                .is_some_and(|p| p.generation == generation)
            {
                let p = self.pending.remove(&key).expect("present");
                self.attribute(p);
            }
        }
        let contenders = self
            .acc
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let contested = a.wins + a.losses;
                ContenderResult {
                    contender: i,
                    keys_seen: a.keys_seen,
                    wins: a.wins,
                    losses: a.losses,
                    solo: a.solo,
                    win_rate: (contested > 0).then(|| a.wins as f64 / contested as f64),
                    lead: UsQuantiles::from_hist(&a.lead_ns),
                    lag: UsQuantiles::from_hist(&a.lag_ns),
                }
            })
            .collect();
        TrackerSummary {
            contested_keys: self.contested_keys,
            uncontested_keys: self.uncontested_keys,
            evicted_incomplete: self.evicted_incomplete,
            same_contender_repeats: self.same_contender_repeats,
            contenders,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SETTLE: u64 = 5_000_000_000;

    fn key(seq: u64) -> RaceKey {
        RaceKey::seq(1, StreamKind::Bbo, seq)
    }

    fn within(actual: f64, expected: f64, rel: f64) -> bool {
        (actual - expected).abs() <= expected * rel
    }

    #[test]
    fn lead_histogram_matches_known_microsecond_leads() {
        // Contender 0 always first; contender 1 trails by exactly i µs for i in 1..=1000.
        let mut t = RaceTracker::new(2, 4096, SETTLE);
        for i in 1..=1000u64 {
            let base = i * 10_000_000;
            t.record(key(i), 0, base);
            t.record(key(i), 1, base + i * 1_000);
        }
        let s = t.finish();
        assert_eq!(s.contested_keys, 1000);
        let c0 = &s.contenders[0];
        let c1 = &s.contenders[1];
        assert_eq!((c0.wins, c0.losses, c1.wins, c1.losses), (1000, 0, 0, 1000));
        assert_eq!(c0.win_rate, Some(1.0));
        assert_eq!(c1.win_rate, Some(0.0));
        let lead = c0.lead.unwrap();
        assert_eq!(lead.n, 1000);
        // Nearest-rank truth: p50 = 500 µs, p95 = 950 µs, p99 = 990 µs, max = 1000 µs.
        // HdrHistogram with 3 significant figures is within 0.1%.
        assert!(within(lead.p50_us, 500.0, 0.002), "p50 {}", lead.p50_us);
        assert!(within(lead.p95_us, 950.0, 0.002), "p95 {}", lead.p95_us);
        assert!(within(lead.p99_us, 990.0, 0.002), "p99 {}", lead.p99_us);
        assert!(within(lead.max_us, 1000.0, 0.002), "max {}", lead.max_us);
        let lag = c1.lag.unwrap();
        assert!(within(lag.p50_us, 500.0, 0.002));
        assert!(c0.lag.is_none() && c1.lead.is_none());
    }

    #[test]
    fn attribution_uses_stamps_not_processing_order() {
        let mut t = RaceTracker::new(2, 16, SETTLE);
        // Contender 1 is processed first but contender 0 stamped earlier.
        t.record(key(7), 1, 1_000_300);
        t.record(key(7), 0, 1_000_000);
        let s = t.finish();
        assert_eq!(s.contenders[0].wins, 1);
        assert_eq!(s.contenders[1].losses, 1);
        assert!(within(s.contenders[0].lead.unwrap().p50_us, 0.3, 0.01));
    }

    #[test]
    fn three_way_lead_is_margin_over_runner_up() {
        let mut t = RaceTracker::new(3, 16, SETTLE);
        t.record(key(1), 2, 100_000);
        t.record(key(1), 0, 150_000);
        t.record(key(1), 1, 900_000);
        let s = t.finish();
        assert_eq!(s.contenders[2].wins, 1);
        assert!(within(s.contenders[2].lead.unwrap().p50_us, 50.0, 0.002));
        assert!(within(s.contenders[1].lag.unwrap().p50_us, 800.0, 0.002));
        assert!(within(s.contenders[0].lag.unwrap().p50_us, 50.0, 0.002));
    }

    #[test]
    fn solo_keys_and_repeats_are_not_wins() {
        let mut t = RaceTracker::new(2, 16, SETTLE);
        t.record(key(1), 0, 10);
        t.record(key(1), 0, 20); // repeat from the same contender
        let s = t.finish();
        assert_eq!(s.uncontested_keys, 1);
        assert_eq!(s.same_contender_repeats, 1);
        assert_eq!(s.contenders[0].solo, 1);
        assert_eq!(s.contenders[0].wins, 0);
        assert_eq!(s.contenders[0].win_rate, None);
    }

    #[test]
    fn capacity_bounds_pending_and_counts_evictions() {
        // Contender 1 is down: every key stays incomplete.
        let mut t = RaceTracker::new(2, 8, SETTLE);
        for i in 0..100u64 {
            t.record(key(i), 0, 1_000 + i);
        }
        assert!(t.pending.len() <= 8);
        let s = t.finish();
        assert_eq!(s.uncontested_keys, 100);
        assert_eq!(s.evicted_incomplete, 92);
    }

    #[test]
    fn settle_window_attributes_partial_keys_without_counting_eviction() {
        let mut t = RaceTracker::new(2, 1024, 1_000);
        t.record(key(1), 0, 0);
        t.record(key(1), 1, 400); // within settle: contested
        t.record(key(2), 0, 500);
        t.record(key(3), 0, 5_000); // ages out key 2 as solo
        assert!(!t.pending.contains_key(&key(2)));
        let s = t.finish();
        assert_eq!(s.contested_keys, 1);
        assert_eq!(s.uncontested_keys, 2);
        assert_eq!(s.evicted_incomplete, 0);
    }
}
