use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;

use mm_core::{Fill, L2Book, MarketEvent, NormalizedEvent, Price, Qty, SCALE_F64, Side, SymbolId, VenueId};
use serde::{Deserialize, Serialize};

const SCALE_I128: i128 = 100_000_000;
const BPS_SCALE: f64 = 10_000.0;

/// Default post-fill markout evaluation horizons in milliseconds.
pub const DEFAULT_MARKOUT_HORIZONS_MS: &[u64] = &[100, 500, 2_000, 10_000, 60_000, 300_000];

/// Event timestamp domain used for deterministic online/offline time advancement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum TimeSource {
    /// Local calibrated UTC wall-clock at wire arrival (`wire_recv_wall_ns`).
    /// Immune to cross-exchange NTP offset and matches `Fill::fill_wall_ns`.
    #[default]
    WireRecvWall,
    /// Exchange event timestamp (`exchange_ts_ns`) when present (`> 0`), falling back to `wire_recv_wall_ns`.
    ExchangeOrWire,
}

impl TimeSource {
    #[inline]
    pub fn event_ts_ns(self, ev: &NormalizedEvent) -> i64 {
        match self {
            Self::WireRecvWall => ev.timings.wire_recv_wall_ns,
            Self::ExchangeOrWire => {
                if ev.timings.exchange_ts_ns > 0 {
                    ev.timings.exchange_ts_ns
                } else {
                    ev.timings.wire_recv_wall_ns
                }
            }
        }
    }
}

/// Configuration for [`MarkoutEngine`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkoutConfig {
    pub horizons_ms: Vec<u64>,
    pub time_source: TimeSource,
    /// Maximum total pending fill-horizon evaluations retained in memory.
    /// When full, the oldest pending evaluation for that `(venue, symbol, horizon)` is evicted.
    pub max_pending: usize,
}

impl Default for MarkoutConfig {
    fn default() -> Self {
        Self {
            horizons_ms: DEFAULT_MARKOUT_HORIZONS_MS.to_vec(),
            time_source: TimeSource::WireRecvWall,
            max_pending: 250_000,
        }
    }
}

/// Exact single-fill markout decomposition in basis points.
///
/// Guarantees the exact additive identity for both `Side::Bid` and `Side::Ask`:
/// `net_markout_bps == gross_edge_bps - adverse_selection_bps - fee_bps`
/// and `raw_markout_bps == gross_edge_bps - adverse_selection_bps`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MarkoutDecomposition {
    pub gross_edge_bps: f64,
    pub adverse_selection_bps: f64,
    pub raw_markout_bps: f64,
    pub fee_bps: f64,
    pub net_markout_bps: f64,
}

/// Computes symmetric long/short markout decomposition relative to `fill_price`.
///
/// - For `Side::Bid` (Buy): `sign = +1`, `raw_markout = (future_mid - fill_price) / fill_price * 1e4`.
/// - For `Side::Ask` (Sell): `sign = -1`, `raw_markout = (fill_price - future_mid) / fill_price * 1e4`.
/// - `gross_edge_bps`: spread captured vs `entry_mid` (`+` when buying below mid or selling above mid).
/// - `adverse_selection_bps`: mid move against the fill between `t` and `t + h` (`+` when adverse).
/// - `fee_bps`: signed fee rate in bps (`+` cost, `-` maker rebate).
#[inline]
pub fn compute_markout_decomposition(
    side: Side,
    fill_price: Price,
    entry_mid: Price,
    future_mid: Price,
    qty: Qty,
    fee_e8: i64,
) -> Option<MarkoutDecomposition> {
    if fill_price.raw() <= 0 || entry_mid.raw() <= 0 || future_mid.raw() <= 0 {
        return None;
    }

    let sign = match side {
        Side::Bid => 1.0_f64,
        Side::Ask => -1.0_f64,
    };
    let fill_px = fill_price.raw() as f64;
    let entry_px = entry_mid.raw() as f64;
    let future_px = future_mid.raw() as f64;

    let gross_edge_bps = sign * ((entry_px - fill_px) / fill_px) * BPS_SCALE;
    let adverse_selection_bps = sign * ((entry_px - future_px) / fill_px) * BPS_SCALE;
    let raw_markout_bps = gross_edge_bps - adverse_selection_bps;

    let notional_e16 = (qty.raw() as i128).abs().saturating_mul(fill_price.raw() as i128);
    let fee_bps = if notional_e16 > 0 {
        ((fee_e8 as f64 * SCALE_F64) / (notional_e16 as f64)) * BPS_SCALE
    } else {
        0.0
    };
    let net_markout_bps = raw_markout_bps - fee_bps;

    Some(MarkoutDecomposition {
        gross_edge_bps,
        adverse_selection_bps,
        raw_markout_bps,
        fee_bps,
        net_markout_bps,
    })
}

/// Aggregated markout attribution statistics at a single evaluation horizon.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct HorizonStats {
    pub horizon_ms: u64,
    pub sample_count: u64,
    pub mean_gross_edge_bps: f64,
    pub mean_adverse_selection_bps: f64,
    pub mean_raw_markout_bps: f64,
    pub mean_fee_bps: f64,
    pub mean_net_markout_bps: f64,
    /// Notional-weighted mean net markout in bps.
    pub weighted_net_markout_bps: f64,
    /// Sample standard deviation of `net_markout_bps` (`0.0` when `sample_count < 2`).
    pub std_dev_net_bps: f64,
    /// One-sample t-statistic `mean / (std / sqrt(n))` for `net_markout_bps` (`None` if `n < 2` or zero variance).
    pub t_stat: Option<f64>,
    /// Fraction of resolved fills with strictly positive `net_markout_bps` in `[0.0, 1.0]`.
    pub win_rate: f64,
}

/// Side-specific (`Bid` vs `Ask`) markout breakdown.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SideBreakdown {
    pub bid_fills: u64,
    pub ask_fills: u64,
    pub bid: Vec<HorizonStats>,
    pub ask: Vec<HorizonStats>,
}

/// Per-venue PnL and markout breakdown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueBreakdown {
    pub venue: VenueId,
    pub fill_count: u64,
    pub total_notional_e8: i128,
    pub realized_trading_pnl_e8: i128,
    pub total_fees_e8: i128,
    pub realized_pnl_e8: i128,
    pub unrealized_pnl_e8: i128,
    pub horizons: Vec<HorizonStats>,
}

/// Per-symbol PnL and markout breakdown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SymbolBreakdown {
    pub symbol: SymbolId,
    pub fill_count: u64,
    pub total_notional_e8: i128,
    pub realized_trading_pnl_e8: i128,
    pub total_fees_e8: i128,
    pub realized_pnl_e8: i128,
    pub unrealized_pnl_e8: i128,
    pub horizons: Vec<HorizonStats>,
}

/// Exact integer position and PnL snapshot for one `(VenueId, SymbolId)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionSummary {
    pub venue: VenueId,
    pub symbol: SymbolId,
    /// Signed open position in base `1e-8` units (`>0` long, `<0` short).
    pub position_qty_e8: i128,
    /// Weighted average entry price of open position in `1e-8` quote units (`0` when flat).
    pub avg_entry_price_e8: i64,
    /// Latest known mid price in `1e-8` quote units (`0` if unavailable).
    pub latest_mid_e8: i64,
    pub realized_trading_pnl_e8: i128,
    pub total_fees_e8: i128,
    pub realized_pnl_e8: i128,
    pub unrealized_pnl_e8: i128,
}

/// Complete markout attribution and exact fixed-point PnL report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarkoutReport {
    pub horizons_ms: Vec<u64>,
    pub total_fills: u64,
    pub pending_evaluations: usize,
    pub dropped_pending: u64,
    pub missing_entry_mid_fills: u64,
    pub total_notional_e8: i128,
    pub realized_trading_pnl_e8: i128,
    pub total_fees_e8: i128,
    /// Exact integer net realized PnL (`realized_trading_pnl_e8 - total_fees_e8`) in `1e-8` quote units.
    pub realized_pnl_e8: i128,
    /// Exact integer unrealized PnL marked against latest known mids in `1e-8` quote units.
    pub unrealized_pnl_e8: i128,
    /// Exact integer total PnL (`realized_pnl_e8 + unrealized_pnl_e8`) in `1e-8` quote units.
    pub total_pnl_e8: i128,
    pub overall: Vec<HorizonStats>,
    pub by_side: SideBreakdown,
    pub by_venue: Vec<VenueBreakdown>,
    pub by_symbol: Vec<SymbolBreakdown>,
    pub positions: Vec<PositionSummary>,
}

impl MarkoutReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Online Welford accumulator for a single horizon bucket (O(1) memory).
#[derive(Debug, Clone, Default)]
struct HorizonAcc {
    count: u64,
    wins: u64,
    sum_gross_edge_bps: f64,
    sum_adverse_bps: f64,
    sum_raw_bps: f64,
    sum_fee_bps: f64,
    // Welford online mean + M2 for net_markout_bps
    mean_net_bps: f64,
    m2_net_bps: f64,
    // Notional-weighted net markout
    sum_weighted_net: f64,
    sum_notional: f64,
}

impl HorizonAcc {
    #[inline]
    fn push(&mut self, d: MarkoutDecomposition, notional_e8: i128) {
        self.count += 1;
        if d.net_markout_bps > 0.0 {
            self.wins += 1;
        }
        self.sum_gross_edge_bps += d.gross_edge_bps;
        self.sum_adverse_bps += d.adverse_selection_bps;
        self.sum_raw_bps += d.raw_markout_bps;
        self.sum_fee_bps += d.fee_bps;

        let delta = d.net_markout_bps - self.mean_net_bps;
        self.mean_net_bps += delta / self.count as f64;
        let delta2 = d.net_markout_bps - self.mean_net_bps;
        self.m2_net_bps += delta * delta2;

        let w = (notional_e8.max(0) as f64) / SCALE_F64;
        if w > 0.0 {
            self.sum_weighted_net += d.net_markout_bps * w;
            self.sum_notional += w;
        }
    }

    fn snapshot(&self, horizon_ms: u64) -> HorizonStats {
        if self.count == 0 {
            return HorizonStats {
                horizon_ms,
                ..HorizonStats::default()
            };
        }
        let n = self.count as f64;
        let (std_dev, t_stat) = if self.count >= 2 {
            let variance = (self.m2_net_bps / (n - 1.0)).max(0.0);
            let sd = variance.sqrt();
            let t = if sd > 1e-15 {
                Some(self.mean_net_bps / (sd / n.sqrt()))
            } else {
                None
            };
            (sd, t)
        } else {
            (0.0, None)
        };
        let weighted = if self.sum_notional > 0.0 {
            self.sum_weighted_net / self.sum_notional
        } else {
            self.mean_net_bps
        };
        HorizonStats {
            horizon_ms,
            sample_count: self.count,
            mean_gross_edge_bps: self.sum_gross_edge_bps / n,
            mean_adverse_selection_bps: self.sum_adverse_bps / n,
            mean_raw_markout_bps: self.sum_raw_bps / n,
            mean_fee_bps: self.sum_fee_bps / n,
            mean_net_markout_bps: self.mean_net_bps,
            weighted_net_markout_bps: weighted,
            std_dev_net_bps: std_dev,
            t_stat,
            win_rate: self.wins as f64 / n,
        }
    }
}

/// Exact integer average-cost position ledger for a single `(VenueId, SymbolId)`.
#[derive(Debug, Clone, Default)]
struct PositionLedger {
    /// Signed open position in base `1e-8` units (`>0` long, `<0` short).
    pos_qty_e8: i128,
    /// Unsigned cost basis of open position in `1e-16` quote units (`|pos_qty_e8| * avg_entry_e8`).
    open_cost_e16: i128,
    /// Cumulative realized trading PnL (before fees) in `1e-16` quote units.
    realized_trading_pnl_e16: i128,
    /// Cumulative fees paid (`>0`) or rebates received (`<0`) in `1e-8` quote units.
    total_fees_e8: i128,
    /// Cumulative executed notional in `1e-8` quote units.
    total_notional_e8: i128,
    fill_count: u64,
}

impl PositionLedger {
    fn apply_fill(&mut self, side: Side, price: Price, qty: Qty, fee_e8: i64) {
        let abs_qty = (qty.raw() as i128).abs();
        let px = price.raw() as i128;
        let signed_qty = match side {
            Side::Bid => abs_qty,
            Side::Ask => -abs_qty,
        };

        self.fill_count += 1;
        self.total_fees_e8 += fee_e8 as i128;
        self.total_notional_e8 += (abs_qty * px.abs()) / SCALE_I128;

        if abs_qty == 0 {
            return;
        }

        if self.pos_qty_e8 == 0 || self.pos_qty_e8.signum() == signed_qty.signum() {
            // Opening or adding to existing position.
            self.pos_qty_e8 += signed_qty;
            self.open_cost_e16 += abs_qty * px;
        } else {
            // Reducing, closing, or flipping position.
            let old_abs = self.pos_qty_e8.abs();
            let closed_qty = old_abs.min(abs_qty);
            let closed_cost_e16 = if closed_qty == old_abs {
                let c = self.open_cost_e16;
                self.open_cost_e16 = 0;
                c
            } else {
                let c = mul_div_i128(self.open_cost_e16, closed_qty, old_abs);
                self.open_cost_e16 -= c;
                c
            };
            let closed_proceeds_e16 = closed_qty * px;
            let pnl_e16 = if self.pos_qty_e8 > 0 {
                // Closing long via sell
                closed_proceeds_e16 - closed_cost_e16
            } else {
                // Closing short via buy
                closed_cost_e16 - closed_proceeds_e16
            };
            self.realized_trading_pnl_e16 += pnl_e16;

            if abs_qty > old_abs {
                let rem_qty = abs_qty - old_abs;
                self.pos_qty_e8 = signed_qty.signum() * rem_qty;
                self.open_cost_e16 = rem_qty * px;
            } else {
                self.pos_qty_e8 += signed_qty;
            }
        }
    }

    #[inline]
    fn realized_trading_pnl_e8(&self) -> i128 {
        self.realized_trading_pnl_e16 / SCALE_I128
    }

    #[inline]
    fn avg_entry_price_e8(&self) -> i64 {
        let abs_qty = self.pos_qty_e8.abs();
        if abs_qty == 0 {
            0
        } else {
            (self.open_cost_e16 / abs_qty) as i64
        }
    }

    #[inline]
    fn unrealized_pnl_e8(&self, latest_mid: Option<Price>) -> i128 {
        if self.pos_qty_e8 == 0 {
            return 0;
        }
        let Some(mid) = latest_mid else {
            return 0;
        };
        let mark_e16 = self.pos_qty_e8.abs() * (mid.raw() as i128);
        let pnl_e16 = if self.pos_qty_e8 > 0 {
            mark_e16 - self.open_cost_e16
        } else {
            self.open_cost_e16 - mark_e16
        };
        pnl_e16 / SCALE_I128
    }
}

/// Computes exact `trunc((a * b) / denom)` for `b >= 0, denom > 0` without intermediate overflow
/// when `a` is `1e-16`-scaled cost basis and `b` is `1e-8`-scaled quantity on high-unit-count tokens.
#[inline]
fn mul_div_i128(a: i128, b: i128, denom: i128) -> i128 {
    debug_assert!(b >= 0 && denom > 0);
    let neg = a < 0;
    let mag = mul_div_u128(a.unsigned_abs(), b as u128, denom as u128);
    let signed = i128::try_from(mag).unwrap_or(i128::MAX);
    if neg { -signed } else { signed }
}

/// Exact `floor((a * b) / d)` for unsigned 128-bit integers without intermediate overflow.
#[inline]
fn mul_div_u128(a: u128, b: u128, d: u128) -> u128 {
    debug_assert!(d > 0);
    let q = a / d;
    let r = a % d;
    let base = q.saturating_mul(b);
    if r == 0 || b == 0 {
        return base;
    }
    if let Some(prod) = r.checked_mul(b) {
        return base.saturating_add(prod / d);
    }
    // Exact 256-bit remainder reduction: compute floor((r * b) / d) with r < d and zero overflow.
    let mut acc_q = 0u128;
    let mut acc_r = 0u128;
    for shift in (0..128).rev() {
        acc_q <<= 1;
        if acc_r >= d - acc_r {
            acc_q += 1;
            acc_r -= d - acc_r;
        } else {
            acc_r <<= 1;
        }
        if ((b >> shift) & 1) != 0 {
            if acc_r >= d - r {
                acc_q += 1;
                acc_r -= d - r;
            } else {
                acc_r += r;
            }
        }
    }
    base.saturating_add(acc_q)
}

#[derive(Debug, Clone)]
struct PendingEval {
    target_ts_ns: i64,
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    fill_price: Price,
    entry_mid: Price,
    qty: Qty,
    fee_e8: i64,
    notional_e8: i128,
}

/// Event-time symmetric long/short PnL & markout attribution engine.
///
/// Works identically in live execution and deterministic offline archive replay.
pub struct MarkoutEngine {
    config: MarkoutConfig,
    books: HashMap<(VenueId, SymbolId), L2Book>,
    latest_mid: HashMap<(VenueId, SymbolId), Price>,
    positions: BTreeMap<(VenueId, SymbolId), PositionLedger>,
    /// Per `(venue, symbol)` vector of per-horizon FIFO queues ordered by `target_ts_ns`.
    pending: HashMap<(VenueId, SymbolId), Vec<VecDeque<PendingEval>>>,
    total_pending: usize,
    dropped_pending: u64,
    missing_entry_mid_fills: u64,
    total_fills: u64,
    bid_fills: u64,
    ask_fills: u64,
    overall: Vec<HorizonAcc>,
    bid_horizons: Vec<HorizonAcc>,
    ask_horizons: Vec<HorizonAcc>,
    by_venue: BTreeMap<VenueId, Vec<HorizonAcc>>,
    by_symbol: BTreeMap<SymbolId, Vec<HorizonAcc>>,
}

impl Default for MarkoutEngine {
    fn default() -> Self {
        Self::new(MarkoutConfig::default())
    }
}

impl MarkoutEngine {
    pub fn new(mut config: MarkoutConfig) -> Self {
        config.horizons_ms.sort_unstable();
        config.horizons_ms.dedup();
        if config.max_pending == 0 {
            config.max_pending = 1;
        }
        let h_len = config.horizons_ms.len();
        Self {
            config,
            books: HashMap::new(),
            latest_mid: HashMap::new(),
            positions: BTreeMap::new(),
            pending: HashMap::new(),
            total_pending: 0,
            dropped_pending: 0,
            missing_entry_mid_fills: 0,
            total_fills: 0,
            bid_fills: 0,
            ask_fills: 0,
            overall: vec![HorizonAcc::default(); h_len],
            bid_horizons: vec![HorizonAcc::default(); h_len],
            ask_horizons: vec![HorizonAcc::default(); h_len],
            by_venue: BTreeMap::new(),
            by_symbol: BTreeMap::new(),
        }
    }

    pub fn config(&self) -> &MarkoutConfig {
        &self.config
    }

    #[inline]
    pub fn pending_len(&self) -> usize {
        self.total_pending
    }

    /// Consumes a normalized market-data event, updates local top-of-book mid-price,
    /// and resolves any pending fill markout horizons reached at the event timestamp.
    pub fn on_event(&mut self, ev: &NormalizedEvent) -> usize {
        let ts_ns = self.config.time_source.event_ts_ns(ev);
        let key = (ev.venue, ev.symbol);
        let mid = match &ev.payload {
            MarketEvent::Bbo {
                bid_px, ask_px, ..
            } => {
                if *bid_px > 0 && *ask_px > 0 && *bid_px <= *ask_px {
                    Some(Price(((*bid_px as i128 + *ask_px as i128) / 2) as i64))
                } else {
                    None
                }
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = self.books.entry(key).or_default();
                book.apply_snapshot(bids, asks, ev.seq);
                if !book.is_crossed() {
                    book.mid_e8().map(Price)
                } else {
                    None
                }
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                let book = self.books.entry(key).or_default();
                book.apply_delta(*side, *price, *qty, ev.seq);
                if *is_last_in_batch && !book.is_crossed() {
                    book.mid_e8().map(Price)
                } else {
                    None
                }
            }
            MarketEvent::Trade { .. }
            | MarketEvent::MarkFunding { .. }
            | MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => None,
        };

        if let Some(m) = mid {
            self.on_mid_update(ev.venue, ev.symbol, ts_ns, m)
        } else {
            0
        }
    }

    /// Directly feeds a mid-price observation at event time `ts_ns`, resolving matured horizons.
    pub fn on_mid_update(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        ts_ns: i64,
        mid: Price,
    ) -> usize {
        if !mid.is_positive() {
            return 0;
        }
        let key = (venue, symbol);
        self.latest_mid.insert(key, mid);

        let mut resolved_items: Vec<(usize, PendingEval)> = Vec::new();
        if let Some(queues) = self.pending.get_mut(&key) {
            for (h_idx, q) in queues.iter_mut().enumerate() {
                while let Some(front) = q.front() {
                    if front.target_ts_ns <= ts_ns {
                        if let Some(item) = q.pop_front() {
                            self.total_pending = self.total_pending.saturating_sub(1);
                            resolved_items.push((h_idx, item));
                        }
                    } else {
                        break;
                    }
                }
            }
        }

        let resolved_count = resolved_items.len();
        for (h_idx, item) in resolved_items {
            self.record_resolved(h_idx, &item, mid);
        }
        resolved_count
    }

    /// Records a fill using the engine's latest known mid-price for `(fill.venue, fill.symbol)` as entry mid.
    pub fn record_fill(&mut self, fill: Fill) {
        let entry_mid = self.latest_mid.get(&(fill.venue, fill.symbol)).copied();
        self.record_fill_with_mid(fill, entry_mid);
    }

    /// Records a fill with an explicit `entry_mid` override (falls back to `fill.price` if `None`).
    pub fn record_fill_with_mid(&mut self, fill: Fill, entry_mid: Option<Price>) {
        let key = (fill.venue, fill.symbol);
        let resolved_entry_mid = match entry_mid.filter(|m| m.is_positive()) {
            Some(m) => m,
            None => {
                self.missing_entry_mid_fills += 1;
                fill.price
            }
        };

        self.total_fills += 1;
        match fill.side {
            Side::Bid => self.bid_fills += 1,
            Side::Ask => self.ask_fills += 1,
        }

        self.positions
            .entry(key)
            .or_default()
            .apply_fill(fill.side, fill.price, fill.qty, fill.fee_e8);

        let notional_e8 = fill.qty.notional_e8(fill.price).unwrap_or(0);
        let h_len = self.config.horizons_ms.len();
        self.by_venue
            .entry(fill.venue)
            .or_insert_with(|| vec![HorizonAcc::default(); h_len]);
        self.by_symbol
            .entry(fill.symbol)
            .or_insert_with(|| vec![HorizonAcc::default(); h_len]);

        // Index iteration: `record_resolved` / `evict_one_oldest` need `&mut self`, and cloning
        // the horizon list per fill would heap-allocate on the fill hot path.
        for h_idx in 0..h_len {
            let h_ms = self.config.horizons_ms[h_idx];
            let item = PendingEval {
                target_ts_ns: fill
                    .fill_wall_ns
                    .saturating_add((h_ms as i64).saturating_mul(1_000_000)),
                venue: fill.venue,
                symbol: fill.symbol,
                side: fill.side,
                fill_price: fill.price,
                entry_mid: resolved_entry_mid,
                qty: fill.qty,
                fee_e8: fill.fee_e8,
                notional_e8,
            };

            if h_ms == 0 {
                self.record_resolved(h_idx, &item, resolved_entry_mid);
                continue;
            }

            if self.total_pending >= self.config.max_pending {
                // Evict oldest pending entry from the same queue if non-empty, else any queue.
                self.evict_one_oldest(key, h_idx);
            }

            let queues = self
                .pending
                .entry(key)
                .or_insert_with(|| vec![VecDeque::new(); h_len]);
            let q = &mut queues[h_idx];
            if q.back().is_none_or(|back| back.target_ts_ns <= item.target_ts_ns) {
                q.push_back(item);
            } else {
                // Rare out-of-order fill: keep queue sorted by target_ts_ns.
                let pos = q
                    .iter()
                    .position(|existing| existing.target_ts_ns > item.target_ts_ns)
                    .unwrap_or(q.len());
                q.insert(pos, item);
            }
            self.total_pending += 1;
        }
    }

    fn evict_one_oldest(&mut self, preferred_key: (VenueId, SymbolId), preferred_h_idx: usize) {
        if let Some(queues) = self.pending.get_mut(&preferred_key)
            && let Some(q) = queues.get_mut(preferred_h_idx)
            && q.pop_front().is_some()
        {
            self.total_pending = self.total_pending.saturating_sub(1);
            self.dropped_pending += 1;
            return;
        }
        for queues in self.pending.values_mut() {
            for q in queues.iter_mut() {
                if q.pop_front().is_some() {
                    self.total_pending = self.total_pending.saturating_sub(1);
                    self.dropped_pending += 1;
                    return;
                }
            }
        }
    }

    fn record_resolved(&mut self, h_idx: usize, item: &PendingEval, future_mid: Price) {
        let Some(decomp) = compute_markout_decomposition(
            item.side,
            item.fill_price,
            item.entry_mid,
            future_mid,
            item.qty,
            item.fee_e8,
        ) else {
            return;
        };

        self.overall[h_idx].push(decomp, item.notional_e8);
        match item.side {
            Side::Bid => self.bid_horizons[h_idx].push(decomp, item.notional_e8),
            Side::Ask => self.ask_horizons[h_idx].push(decomp, item.notional_e8),
        }
        if let Some(acc) = self.by_venue.get_mut(&item.venue) {
            acc[h_idx].push(decomp, item.notional_e8);
        }
        if let Some(acc) = self.by_symbol.get_mut(&item.symbol) {
            acc[h_idx].push(decomp, item.notional_e8);
        }
    }

    /// Produces a complete point-in-time markout attribution and fixed-point PnL report.
    pub fn report(&self) -> MarkoutReport {
        let horizons = &self.config.horizons_ms;
        let to_stats = |accs: &[HorizonAcc]| -> Vec<HorizonStats> {
            horizons
                .iter()
                .zip(accs.iter())
                .map(|(&h, acc)| acc.snapshot(h))
                .collect()
        };

        let mut total_notional_e8: i128 = 0;
        let mut realized_trading_pnl_e8: i128 = 0;
        let mut total_fees_e8: i128 = 0;
        let mut unrealized_pnl_e8: i128 = 0;

        let mut venue_pnl: BTreeMap<VenueId, (u64, i128, i128, i128, i128)> = BTreeMap::new();
        let mut symbol_pnl: BTreeMap<SymbolId, (u64, i128, i128, i128, i128)> = BTreeMap::new();
        let mut positions = Vec::with_capacity(self.positions.len());

        for (&(venue, symbol), ledger) in &self.positions {
            let latest = self.latest_mid.get(&(venue, symbol)).copied();
            let rt_pnl = ledger.realized_trading_pnl_e8();
            let fees = ledger.total_fees_e8;
            let unreal = ledger.unrealized_pnl_e8(latest);

            total_notional_e8 += ledger.total_notional_e8;
            realized_trading_pnl_e8 += rt_pnl;
            total_fees_e8 += fees;
            unrealized_pnl_e8 += unreal;

            let vp = venue_pnl.entry(venue).or_insert((0, 0, 0, 0, 0));
            vp.0 += ledger.fill_count;
            vp.1 += ledger.total_notional_e8;
            vp.2 += rt_pnl;
            vp.3 += fees;
            vp.4 += unreal;

            let sp = symbol_pnl.entry(symbol).or_insert((0, 0, 0, 0, 0));
            sp.0 += ledger.fill_count;
            sp.1 += ledger.total_notional_e8;
            sp.2 += rt_pnl;
            sp.3 += fees;
            sp.4 += unreal;

            positions.push(PositionSummary {
                venue,
                symbol,
                position_qty_e8: ledger.pos_qty_e8,
                avg_entry_price_e8: ledger.avg_entry_price_e8(),
                latest_mid_e8: latest.map_or(0, Price::raw),
                realized_trading_pnl_e8: rt_pnl,
                total_fees_e8: fees,
                realized_pnl_e8: rt_pnl - fees,
                unrealized_pnl_e8: unreal,
            });
        }

        let by_venue = self
            .by_venue
            .iter()
            .map(|(&venue, accs)| {
                let (fill_count, notional, rt_pnl, fees, unreal) =
                    venue_pnl.get(&venue).copied().unwrap_or((0, 0, 0, 0, 0));
                VenueBreakdown {
                    venue,
                    fill_count,
                    total_notional_e8: notional,
                    realized_trading_pnl_e8: rt_pnl,
                    total_fees_e8: fees,
                    realized_pnl_e8: rt_pnl - fees,
                    unrealized_pnl_e8: unreal,
                    horizons: to_stats(accs),
                }
            })
            .collect();

        let by_symbol = self
            .by_symbol
            .iter()
            .map(|(&symbol, accs)| {
                let (fill_count, notional, rt_pnl, fees, unreal) =
                    symbol_pnl.get(&symbol).copied().unwrap_or((0, 0, 0, 0, 0));
                SymbolBreakdown {
                    symbol,
                    fill_count,
                    total_notional_e8: notional,
                    realized_trading_pnl_e8: rt_pnl,
                    total_fees_e8: fees,
                    realized_pnl_e8: rt_pnl - fees,
                    unrealized_pnl_e8: unreal,
                    horizons: to_stats(accs),
                }
            })
            .collect();

        let realized_pnl_e8 = realized_trading_pnl_e8 - total_fees_e8;
        MarkoutReport {
            horizons_ms: horizons.clone(),
            total_fills: self.total_fills,
            pending_evaluations: self.total_pending,
            dropped_pending: self.dropped_pending,
            missing_entry_mid_fills: self.missing_entry_mid_fills,
            total_notional_e8,
            realized_trading_pnl_e8,
            total_fees_e8,
            realized_pnl_e8,
            unrealized_pnl_e8,
            total_pnl_e8: realized_pnl_e8 + unrealized_pnl_e8,
            overall: to_stats(&self.overall),
            by_side: SideBreakdown {
                bid_fills: self.bid_fills,
                ask_fills: self.ask_fills,
                bid: to_stats(&self.bid_horizons),
                ask: to_stats(&self.ask_horizons),
            },
            by_venue,
            by_symbol,
            positions,
        }
    }
}

fn fmt_e8(v: i128) -> String {
    let neg = v < 0;
    let abs = v.abs();
    let whole = abs / SCALE_I128;
    let frac = (abs % SCALE_I128) / 10_000; // 4 decimal places for compact display
    if neg {
        format!("-{whole}.{frac:04}")
    } else {
        format!("{whole}.{frac:04}")
    }
}

fn write_horizon_table(f: &mut fmt::Formatter<'_>, label: &str, stats: &[HorizonStats]) -> fmt::Result {
    writeln!(f, "  [{label}]")?;
    writeln!(
        f,
        "  {:>9} {:>7} {:>9} {:>9} {:>8} {:>9} {:>9} {:>7} {:>7}",
        "Horizon", "N", "EdgeBps", "AdvSel", "FeeBps", "NetBps", "WNetBps", "Win%", "t-stat"
    )?;
    for s in stats {
        let t_str = s
            .t_stat
            .map(|t| format!("{t:>7.2}"))
            .unwrap_or_else(|| "    n/a".to_string());
        writeln!(
            f,
            "  {:>7}ms {:>7} {:>+9.2} {:>+9.2} {:>+8.2} {:>+9.2} {:>+9.2} {:>6.1}% {}",
            s.horizon_ms,
            s.sample_count,
            s.mean_gross_edge_bps,
            s.mean_adverse_selection_bps,
            s.mean_fee_bps,
            s.mean_net_markout_bps,
            s.weighted_net_markout_bps,
            s.win_rate * 100.0,
            t_str,
        )?;
    }
    Ok(())
}

impl fmt::Display for MarkoutReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== Symmetric Markout & PnL Attribution (fills={}, bid={}, ask={}, pending={}) ===",
            self.total_fills, self.by_side.bid_fills, self.by_side.ask_fills, self.pending_evaluations
        )?;
        writeln!(
            f,
            "PnL (quote): realized={} (trading={}, fees={}) | unrealized={} | total={} | notional={}",
            fmt_e8(self.realized_pnl_e8),
            fmt_e8(self.realized_trading_pnl_e8),
            fmt_e8(self.total_fees_e8),
            fmt_e8(self.unrealized_pnl_e8),
            fmt_e8(self.total_pnl_e8),
            fmt_e8(self.total_notional_e8),
        )?;
        write_horizon_table(f, "Overall", &self.overall)?;
        write_horizon_table(f, "Bid (Buy)", &self.by_side.bid)?;
        write_horizon_table(f, "Ask (Sell)", &self.by_side.ask)?;
        Ok(())
    }
}
