//! Per-venue exchange-to-wire lag window feeding `exchange_lag_p50_ms` telemetry.
//!
//! `observe` is called once per market event on the consumer loop, so it does one bounds-checked
//! array write and never allocates. Each venue keeps at most [`LAG_WINDOW_CAPACITY`] samples
//! (newest overwrite oldest); `take_p50_ms` reports the median of the window and clears it, so each
//! telemetry interval reports only that interval's lag.

use mm_core::{NormalizedEvent, VenueId};

/// Samples retained per venue per interval.
pub const LAG_WINDOW_CAPACITY: usize = 1024;

struct VenueWindow {
    samples: Vec<i64>,
    next: usize,
}

pub struct ExchangeLagWindow {
    venues: Vec<VenueWindow>,
    scratch: Vec<i64>,
}

impl Default for ExchangeLagWindow {
    fn default() -> Self {
        Self::new()
    }
}

impl ExchangeLagWindow {
    pub fn new() -> Self {
        Self {
            venues: (0..VenueId::COUNT)
                .map(|_| VenueWindow {
                    samples: Vec::with_capacity(LAG_WINDOW_CAPACITY),
                    next: 0,
                })
                .collect(),
            scratch: Vec::with_capacity(LAG_WINDOW_CAPACITY),
        }
    }

    /// Records `wire_recv_wall_ns - exchange_ts_ns` for events that carry an exchange timestamp.
    /// Events without one (`exchange_ts_ns == 0`, e.g. Binance Spot `bookTicker`) are skipped,
    /// never treated as zero lag.
    #[inline]
    pub fn observe(&mut self, ev: &NormalizedEvent) {
        let exchange_ts_ns = ev.timings.exchange_ts_ns;
        if exchange_ts_ns <= 0 {
            return;
        }
        let lag_ns = ev.timings.wire_recv_wall_ns.saturating_sub(exchange_ts_ns);
        let w = &mut self.venues[usize::from(ev.venue.as_u8())];
        if w.samples.len() < LAG_WINDOW_CAPACITY {
            w.samples.push(lag_ns);
        } else {
            w.samples[w.next] = lag_ns;
        }
        w.next = (w.next + 1) % LAG_WINDOW_CAPACITY;
    }

    /// Median lag in milliseconds over the samples since the previous call, then resets the
    /// venue's window. `None` when the venue produced no timestamped events in the interval.
    pub fn take_p50_ms(&mut self, venue: VenueId) -> Option<f64> {
        let w = &mut self.venues[usize::from(venue.as_u8())];
        if w.samples.is_empty() {
            return None;
        }
        self.scratch.clear();
        self.scratch.extend_from_slice(&w.samples);
        w.samples.clear();
        w.next = 0;
        let mid = self.scratch.len() / 2;
        let (_, median_ns, _) = self.scratch.select_nth_unstable(mid);
        Some(*median_ns as f64 / 1e6)
    }
}
