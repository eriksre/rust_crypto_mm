//! Market facts, derived metrics, and opportunity ranking.
//!
//! Raw facts (`MarketRow`) are stored in `1e-8` fixed point. Ratios (bps) are analytics and
//! computed in `f64` from exact integer differences.
//!
//! The two scores are economic quantities rather than weighted blends, so each can be checked
//! by hand:
//! - **Maker capacity (USD/day)**: a quoter at the touch earns half the quoted spread minus the
//!   maker fee per fill: `max(0, spread/2 - maker_fee) * volume_24h * participation`. Adverse
//!   selection is not modeled; leader overlap gates ranking (we need a leader reference price
//!   to quote safely). `spread_ticks == 1` with a large `tick_bps` marks tick-constrained books
//!   where queue position, not price, decides fills.
//! - **Taker cost (bps)**: crossing half the spread plus the taker fee. This is the leader move
//!   a lag-taker needs before taking on this venue breaks even. Lower is better.
//!
//! Ranking gates are explicit parameters, not weights: leader overlap, minimum volume, maximum
//! quoted spread (a 40%-wide book has volume but no capturable spread), and maximum leader
//! basis (a price far from the leader median is a dislocated market or a different token that
//! shares the ticker).

use std::collections::{HashMap, HashSet};

use mm_core::VenueId;
use serde::Serialize;

/// One perpetual market as reported by its venue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MarketRow {
    pub venue: VenueId,
    /// Venue-native symbol (`BTCUSDT`, `BTC-USDT-SWAP`, `PF_XBTUSD`, ...).
    pub symbol: String,
    /// Normalized base asset used for cross-venue overlap (`XBT` -> `BTC`, `1000PEPE` -> `PEPE`).
    pub base: String,
    /// Base units one quoted price covers (`1000PEPE`, `kPEPE` -> 1000).
    pub base_multiplier: u64,
    pub quote: String,
    pub tick_e8: i64,
    pub bid_e8: Option<i64>,
    pub ask_e8: Option<i64>,
    pub last_e8: Option<i64>,
    /// 24h notional volume, whole USD.
    pub volume_24h_usd: Option<i64>,
    /// Funding rate per funding interval, `1e-8` fixed point.
    pub funding_rate_e8: Option<i64>,
    pub funding_interval_h: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Flag {
    /// No best bid/ask (venue omitted it or the per-symbol book fetch limit was reached).
    NoBbo,
    CrossedBook,
    /// Price below 0.001: `1e-8` fixed point leaves under ~5 significant digits.
    LowPricePrecision,
    NoVolume,
    /// Not listed on any leader venue: no reference price to quote or hedge against.
    NoLeaderReference,
    /// Quoted spread above `max_spread_bps`.
    WideSpread,
    /// Price further than `max_leader_basis_bps` from the leader median.
    LeaderBasisOutlier,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct ScoreParams {
    /// Share of 24h volume a maker could plausibly capture (`0.01` = 1%).
    pub participation: f64,
    pub min_volume_usd: i64,
    pub min_leader_overlap: u32,
    pub max_spread_bps: f64,
    pub max_leader_basis_bps: f64,
}

impl Default for ScoreParams {
    fn default() -> Self {
        Self {
            participation: 0.01,
            min_volume_usd: 250_000,
            min_leader_overlap: 1,
            max_spread_bps: 200.0,
            max_leader_basis_bps: 500.0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketMetrics {
    #[serde(flatten)]
    pub row: MarketRow,
    pub mid_e8: Option<i64>,
    pub spread_bps: Option<f64>,
    pub spread_ticks: Option<f64>,
    pub tick_bps: Option<f64>,
    pub funding_bps: Option<f64>,
    /// Funding normalized to 8 hours (only when the venue states its interval).
    pub funding_bps_8h: Option<f64>,
    /// Distinct leader venues (other than this one) listing the same base.
    pub leader_overlap: u32,
    /// Distinct scanned venues listing the same base (including this one).
    pub venues_listed: u32,
    /// Mid per base unit vs the median leader mid per base unit (other venues), in bps.
    pub leader_basis_bps: Option<f64>,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    pub maker_edge_bps: Option<f64>,
    pub maker_capacity_usd_day: Option<f64>,
    pub taker_cost_bps: Option<f64>,
    pub maker_rank: Option<u32>,
    pub taker_rank: Option<u32>,
    pub flags: Vec<Flag>,
}

/// Computes metrics for every row and assigns maker/taker ranks among rows of `rank_venues`
/// that pass the explicit gates in [`ScoreParams`].
pub fn compute_metrics(
    rows: Vec<MarketRow>,
    rank_venues: &[VenueId],
    params: &ScoreParams,
) -> Vec<MarketMetrics> {
    let mut venues_by_base: HashMap<String, HashSet<VenueId>> = HashMap::new();
    for r in &rows {
        venues_by_base
            .entry(r.base.clone())
            .or_default()
            .insert(r.venue);
    }

    let mut out: Vec<MarketMetrics> = rows
        .into_iter()
        .map(|row| {
            let listed = venues_by_base.get(&row.base).expect("indexed above");
            let leader_overlap = listed
                .iter()
                .filter(|v| **v != row.venue && !v.is_long_tail())
                .count() as u32;
            metrics_for(row, leader_overlap, listed.len() as u32, params)
        })
        .collect();

    // Leader mids per base unit, then each row's basis against the other leaders' median.
    let mut leader_unit_mids: HashMap<&str, Vec<(VenueId, f64)>> = HashMap::new();
    for m in &out {
        if !m.row.venue.is_long_tail()
            && let Some(u) = unit_mid(m)
        {
            leader_unit_mids
                .entry(m.row.base.as_str())
                .or_default()
                .push((m.row.venue, u));
        }
    }
    let basis: Vec<Option<f64>> = out
        .iter()
        .map(|m| {
            let mine = unit_mid(m)?;
            let mut refs: Vec<f64> = leader_unit_mids
                .get(m.row.base.as_str())?
                .iter()
                .filter(|(v, _)| *v != m.row.venue)
                .map(|(_, u)| *u)
                .collect();
            let reference = median(&mut refs)?;
            Some((mine / reference - 1.0) * 10_000.0)
        })
        .collect();
    for (m, b) in out.iter_mut().zip(basis) {
        m.leader_basis_bps = b;
        if b.is_some_and(|b| b.abs() > params.max_leader_basis_bps) {
            m.flags.push(Flag::LeaderBasisOutlier);
        }
    }

    let eligible = |m: &MarketMetrics| {
        rank_venues.contains(&m.row.venue)
            && m.leader_overlap >= params.min_leader_overlap
            && m.row
                .volume_24h_usd
                .is_some_and(|v| v >= params.min_volume_usd)
            && !m.flags.contains(&Flag::WideSpread)
            && !m.flags.contains(&Flag::LeaderBasisOutlier)
    };

    // A maker only has an opportunity when half the spread covers the maker fee.
    let mut maker: Vec<usize> = (0..out.len())
        .filter(|&i| eligible(&out[i]) && out[i].maker_edge_bps.is_some_and(|e| e > 0.0))
        .collect();
    maker.sort_by(|&a, &b| {
        out[b]
            .maker_capacity_usd_day
            .unwrap()
            .total_cmp(&out[a].maker_capacity_usd_day.unwrap())
    });
    for (rank, &i) in maker.iter().enumerate() {
        out[i].maker_rank = Some(rank as u32 + 1);
    }

    let mut taker: Vec<usize> = (0..out.len())
        .filter(|&i| eligible(&out[i]) && out[i].taker_cost_bps.is_some())
        .collect();
    taker.sort_by(|&a, &b| {
        out[a]
            .taker_cost_bps
            .unwrap()
            .total_cmp(&out[b].taker_cost_bps.unwrap())
            .then(out[b].row.volume_24h_usd.cmp(&out[a].row.volume_24h_usd))
    });
    for (rank, &i) in taker.iter().enumerate() {
        out[i].taker_rank = Some(rank as u32 + 1);
    }
    out
}

fn bps(num: i128, den: i128) -> f64 {
    num as f64 / den as f64 * 10_000.0
}

fn unit_mid(m: &MarketMetrics) -> Option<f64> {
    m.mid_e8
        .map(|mid| mid as f64 / 1e8 / m.row.base_multiplier.max(1) as f64)
}

fn median(v: &mut [f64]) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
}

fn metrics_for(
    row: MarketRow,
    leader_overlap: u32,
    venues_listed: u32,
    params: &ScoreParams,
) -> MarketMetrics {
    let fees = row.venue.default_retail_fees();
    let mut flags = Vec::new();

    let (mid_e8, spread_e8) = match (row.bid_e8, row.ask_e8) {
        (Some(b), Some(a)) if b > 0 && a > b => {
            (Some(((b as i128 + a as i128) / 2) as i64), Some(a - b))
        }
        (Some(b), Some(a)) if b > 0 && a > 0 => {
            flags.push(Flag::CrossedBook);
            (None, None)
        }
        _ => {
            flags.push(Flag::NoBbo);
            (None, None)
        }
    };
    let ref_px = mid_e8.or(row.last_e8).filter(|p| *p > 0);
    if ref_px.is_some_and(|p| p < 100_000) {
        flags.push(Flag::LowPricePrecision);
    }
    if row.volume_24h_usd.is_none() {
        flags.push(Flag::NoVolume);
    }
    if leader_overlap == 0 {
        flags.push(Flag::NoLeaderReference);
    }

    let spread_bps = match (spread_e8, mid_e8) {
        (Some(s), Some(m)) => Some(bps(s as i128, m as i128)),
        _ => None,
    };
    if spread_bps.is_some_and(|s| s > params.max_spread_bps) {
        flags.push(Flag::WideSpread);
    }
    // A non-positive tick has no meaning; leave tick-based ratios empty instead of infinite.
    let tick = Some(row.tick_e8).filter(|t| *t > 0);
    let spread_ticks = spread_e8.zip(tick).map(|(s, t)| s as f64 / t as f64);
    let tick_bps = ref_px.zip(tick).map(|(p, t)| bps(t as i128, p as i128));
    let funding_bps = row.funding_rate_e8.map(|f| f as f64 / 10_000.0);
    let funding_bps_8h = match (funding_bps, row.funding_interval_h) {
        (Some(f), Some(h)) if h > 0 => Some(f * 8.0 / h as f64),
        _ => None,
    };

    let maker_edge_bps = spread_bps.map(|s| s / 2.0 - fees.maker_bps);
    let maker_capacity_usd_day = match (maker_edge_bps, row.volume_24h_usd) {
        (Some(edge), Some(vol)) => {
            Some(edge.max(0.0) / 10_000.0 * vol as f64 * params.participation)
        }
        _ => None,
    };
    let taker_cost_bps = spread_bps.map(|s| s / 2.0 + fees.taker_bps);

    MarketMetrics {
        row,
        mid_e8,
        spread_bps,
        spread_ticks,
        tick_bps,
        funding_bps,
        funding_bps_8h,
        leader_overlap,
        venues_listed,
        leader_basis_bps: None,
        maker_fee_bps: fees.maker_bps,
        taker_fee_bps: fees.taker_bps,
        maker_edge_bps,
        maker_capacity_usd_day,
        taker_cost_bps,
        maker_rank: None,
        taker_rank: None,
        flags,
    }
}

/// Normalizes a venue base asset for cross-venue matching and returns `(base, multiplier)`.
///
/// Handles exchange naming conventions: Kraken/KuCoin `XBT` for bitcoin, numeric contract
/// multipliers (`1000PEPE`, `1000000MOG`, `1MBABYDOGE`), and Hyperliquid's `k` prefix (`kPEPE`).
pub fn normalize_base(raw: &str) -> (String, u64) {
    let trimmed = raw.trim();
    let mut multiplier = 1u64;
    // Hyperliquid: lowercase `k` + uppercase ticker means x1000.
    let no_k = match trimmed.strip_prefix('k') {
        Some(rest)
            if rest.len() >= 2
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) =>
        {
            multiplier = 1_000;
            rest
        }
        _ => trimmed,
    };
    let upper = no_k.to_ascii_uppercase();
    let mut base = upper.as_str();
    for (prefix, mult) in [
        ("1000000", 1_000_000),
        ("100000", 100_000),
        ("10000", 10_000),
        ("1000", 1_000),
        ("1M", 1_000_000),
    ] {
        if let Some(rest) = base.strip_prefix(prefix)
            && rest.len() >= 2
            && rest.as_bytes()[0].is_ascii_alphabetic()
        {
            base = rest;
            multiplier *= mult;
            break;
        }
    }
    let name = match base {
        "XBT" => "BTC".to_string(),
        other => other.to_string(),
    };
    (name, multiplier)
}

/// Quote assets treated as USD for perp comparison.
pub fn is_usd_quote(q: &str) -> bool {
    matches!(q.to_ascii_uppercase().as_str(), "USDT" | "USDC" | "USD")
}

/// Hyperliquid perp tick: prices allow 5 significant figures and at most `6 - sz_decimals`
/// decimals; integer prices are always allowed, so the tick never exceeds 1. `None` if below
/// `1e-8` resolution.
pub fn hyperliquid_tick_e8(price_e8: i64, sz_decimals: u32) -> Option<i64> {
    if price_e8 <= 0 {
        return None;
    }
    let digits = i64::from((price_e8 as u64).ilog10()) + 1;
    let int_digits = digits - 8;
    let sig_exp = ((int_digits - 1) - 4).min(0);
    let dec_exp = (i64::from(sz_decimals) - 6).min(0);
    let e8_exp = sig_exp.max(dec_exp) + 8;
    (0..=18).contains(&e8_exp).then(|| 10i64.pow(e8_exp as u32))
}

#[cfg(test)]
mod tests {
    use super::*;

    const E8: i64 = 100_000_000;

    fn row(venue: VenueId, base: &str, bid: f64, ask: f64, tick: f64, vol: i64) -> MarketRow {
        let e8 = |x: f64| (x * E8 as f64).round() as i64;
        MarketRow {
            venue,
            symbol: format!("{base}USDT"),
            base: base.to_string(),
            base_multiplier: 1,
            quote: "USDT".to_string(),
            tick_e8: e8(tick),
            bid_e8: Some(e8(bid)),
            ask_e8: Some(e8(ask)),
            last_e8: Some(e8(bid)),
            volume_24h_usd: Some(vol),
            funding_rate_e8: Some(10_000), // 0.0001 = 1 bp
            funding_interval_h: Some(4),
        }
    }

    #[test]
    fn spread_tick_and_funding_metrics() {
        let m = compute_metrics(
            vec![row(
                VenueId::GateFutures,
                "ABC",
                99.95,
                100.05,
                0.01,
                1_000_000,
            )],
            &[VenueId::GateFutures],
            &ScoreParams::default(),
        );
        let m = &m[0];
        assert_eq!(m.mid_e8, Some(100 * E8));
        assert!((m.spread_bps.unwrap() - 10.0).abs() < 1e-9);
        assert!((m.spread_ticks.unwrap() - 10.0).abs() < 1e-9);
        assert!((m.tick_bps.unwrap() - 1.0).abs() < 1e-9);
        assert!((m.funding_bps.unwrap() - 1.0).abs() < 1e-9);
        assert!(
            (m.funding_bps_8h.unwrap() - 2.0).abs() < 1e-9,
            "4h interval doubles to 8h"
        );
        // Gate maker fee 2 bps: edge = 10/2 - 2 = 3 bps; capacity = 3e-4 * 1e6 * 1% = $3/day.
        assert!((m.maker_edge_bps.unwrap() - 3.0).abs() < 1e-9);
        assert!((m.maker_capacity_usd_day.unwrap() - 3.0).abs() < 1e-9);
        // Taker: 10/2 + 5 = 10 bps.
        assert!((m.taker_cost_bps.unwrap() - 10.0).abs() < 1e-9);
        assert!(m.flags.contains(&Flag::NoLeaderReference));
        assert_eq!(m.maker_rank, None, "no leader overlap -> not ranked");
    }

    #[test]
    fn tick_constrained_book_shows_one_tick_spread_and_wide_tick_bps() {
        // A 0.0001 tick on a 0.02 coin is ~50 bps: the book can never be tighter than that.
        let m = compute_metrics(
            vec![row(
                VenueId::MexcFutures,
                "XYZ",
                0.0200,
                0.0201,
                0.0001,
                1_000_000,
            )],
            &[VenueId::MexcFutures],
            &ScoreParams::default(),
        );
        let m = &m[0];
        assert!((m.spread_ticks.unwrap() - 1.0).abs() < 1e-9);
        let tick_bps = m.tick_bps.unwrap();
        assert!((tick_bps - 49.875).abs() < 0.01, "tick bps {tick_bps}");
        assert!((m.spread_bps.unwrap() - tick_bps).abs() < 1e-9);
        // MEXC maker fee is 0: edge is half the spread.
        assert!((m.maker_edge_bps.unwrap() - tick_bps / 2.0).abs() < 1e-9);
    }

    #[test]
    fn leader_overlap_counts_distinct_other_leaders_and_gates_ranking() {
        let rows = vec![
            row(
                VenueId::BinanceFutures,
                "SOL",
                150.00,
                150.01,
                0.01,
                900_000_000,
            ),
            row(
                VenueId::BybitLinear,
                "SOL",
                150.00,
                150.01,
                0.01,
                400_000_000,
            ),
            row(VenueId::GateFutures, "SOL", 149.90, 150.10, 0.01, 5_000_000),
            row(
                VenueId::BitgetFutures,
                "SOL",
                149.95,
                150.05,
                0.01,
                8_000_000,
            ),
            row(
                VenueId::GateFutures,
                "ORPHAN",
                1.00,
                1.10,
                0.0001,
                5_000_000,
            ),
            row(VenueId::BitgetFutures, "THIN", 1.00, 1.10, 0.0001, 10_000),
            row(
                VenueId::BinanceFutures,
                "THIN",
                1.00,
                1.01,
                0.0001,
                50_000_000,
            ),
        ];
        let long_tail = [VenueId::GateFutures, VenueId::BitgetFutures];
        let m = compute_metrics(rows, &long_tail, &ScoreParams::default());
        let find = |v: VenueId, b: &str| {
            m.iter()
                .find(|x| x.row.venue == v && x.row.base == b)
                .unwrap()
        };

        assert_eq!(find(VenueId::GateFutures, "SOL").leader_overlap, 2);
        assert_eq!(find(VenueId::GateFutures, "SOL").venues_listed, 4);
        assert_eq!(
            find(VenueId::BinanceFutures, "SOL").leader_overlap,
            1,
            "excludes itself"
        );
        assert_eq!(find(VenueId::GateFutures, "ORPHAN").leader_overlap, 0);

        // Leaders are reference-only; orphan has no leader; THIN is below min volume.
        assert_eq!(find(VenueId::BinanceFutures, "SOL").maker_rank, None);
        assert_eq!(find(VenueId::GateFutures, "ORPHAN").maker_rank, None);
        assert_eq!(find(VenueId::BitgetFutures, "THIN").maker_rank, None);

        // Gate SOL: 13.33 bps spread, edge 4.67 bps * $5M * 1% = $23.3/day.
        // Bitget SOL: 6.67 bps spread, edge 1.33 bps * $8M * 1% = $10.7/day.
        assert_eq!(find(VenueId::GateFutures, "SOL").maker_rank, Some(1));
        assert_eq!(find(VenueId::BitgetFutures, "SOL").maker_rank, Some(2));
        // Taker: Bitget 3.33 + 6 = 9.33 bps beats Gate 6.67 + 5 = 11.67 bps.
        assert_eq!(find(VenueId::BitgetFutures, "SOL").taker_rank, Some(1));
        assert_eq!(find(VenueId::GateFutures, "SOL").taker_rank, Some(2));
    }

    #[test]
    fn crossed_and_missing_books_are_flagged_not_scored() {
        let mut crossed = row(VenueId::GateFutures, "A", 101.0, 100.0, 0.01, 1_000_000);
        let mut missing = row(VenueId::GateFutures, "B", 100.0, 100.0, 0.01, 1_000_000);
        missing.bid_e8 = None;
        crossed.funding_interval_h = None;
        let m = compute_metrics(
            vec![crossed, missing],
            &[VenueId::GateFutures],
            &ScoreParams::default(),
        );
        assert!(m[0].flags.contains(&Flag::CrossedBook));
        assert!(m[0].spread_bps.is_none() && m[0].maker_edge_bps.is_none());
        assert!(m[0].funding_bps.is_some() && m[0].funding_bps_8h.is_none());
        assert!(m[1].flags.contains(&Flag::NoBbo));
        assert!(m[1].tick_bps.is_some(), "tick bps falls back to last price");
    }

    #[test]
    fn base_normalization_conventions() {
        let n = |s: &str| normalize_base(s);
        assert_eq!(n("XBT"), ("BTC".into(), 1));
        assert_eq!(n("1000PEPE"), ("PEPE".into(), 1_000));
        assert_eq!(n("1000000MOG"), ("MOG".into(), 1_000_000));
        assert_eq!(n("1MBABYDOGE"), ("BABYDOGE".into(), 1_000_000));
        assert_eq!(n("kPEPE"), ("PEPE".into(), 1_000));
        assert_eq!(n("1INCH"), ("1INCH".into(), 1));
        assert_eq!(n("eth"), ("ETH".into(), 1));
        assert_eq!(
            n("KAITO"),
            ("KAITO".into(), 1),
            "uppercase K is part of the name"
        );
    }

    #[test]
    fn wide_spread_is_flagged_and_not_ranked() {
        // 46%-wide book with real volume: the half-spread is not capturable.
        let rows = vec![
            row(
                VenueId::BinanceFutures,
                "ZETA",
                0.0578,
                0.0579,
                0.00001,
                1_000_000_000,
            ),
            row(
                VenueId::GateFutures,
                "ZETA",
                0.0515,
                0.0828,
                0.00001,
                5_000_000,
            ),
        ];
        let m = compute_metrics(rows, &[VenueId::GateFutures], &ScoreParams::default());
        let gate = m
            .iter()
            .find(|x| x.row.venue == VenueId::GateFutures)
            .unwrap();
        assert!(gate.spread_bps.unwrap() > 4_000.0);
        assert!(gate.flags.contains(&Flag::WideSpread));
        assert_eq!((gate.maker_rank, gate.taker_rank), (None, None));
    }

    #[test]
    fn leader_basis_is_multiplier_aware_and_gates_outliers() {
        let mut bn = row(
            VenueId::BinanceFutures,
            "PEPE",
            3.6000,
            3.6004,
            0.0001,
            500_000_000,
        );
        bn.base_multiplier = 1_000; // 1000PEPEUSDT quotes 1000 PEPE
        let mut hl = row(
            VenueId::Hyperliquid,
            "PEPE",
            3.6001,
            3.6005,
            0.0001,
            50_000_000,
        );
        hl.base_multiplier = 1_000; // kPEPE
        let gate = row(
            VenueId::GateFutures,
            "PEPE",
            0.0036,
            0.003601,
            0.000001,
            5_000_000,
        );
        // Same ticker, different token: 40x the leader price.
        let imposter = row(
            VenueId::BitgetFutures,
            "PEPE",
            0.1440,
            0.1441,
            0.0001,
            5_000_000,
        );
        let m = compute_metrics(
            vec![bn, hl, gate, imposter],
            &[VenueId::GateFutures, VenueId::BitgetFutures],
            &ScoreParams::default(),
        );
        let find = |v: VenueId| m.iter().find(|x| x.row.venue == v).unwrap();
        let g = find(VenueId::GateFutures);
        assert!(
            g.leader_basis_bps.unwrap().abs() < 5.0,
            "basis {:?}",
            g.leader_basis_bps
        );
        assert!(!g.flags.contains(&Flag::LeaderBasisOutlier));
        let b = find(VenueId::BitgetFutures);
        assert!(b.leader_basis_bps.unwrap() > 300_000.0);
        assert!(b.flags.contains(&Flag::LeaderBasisOutlier));
        assert_eq!((b.maker_rank, b.taker_rank), (None, None));
        // Binance's basis is measured against the other leader only (Hyperliquid).
        assert!(
            find(VenueId::BinanceFutures)
                .leader_basis_bps
                .unwrap()
                .abs()
                < 1.0
        );
    }

    #[test]
    fn hyperliquid_tick_rules() {
        // BTC ~97,000 (szDecimals 5): 5 sig figs => $1.
        assert_eq!(hyperliquid_tick_e8(97_000 * E8, 5), Some(E8));
        // BTC 123,456: integer prices always allowed => still $1, not $10.
        assert_eq!(hyperliquid_tick_e8(123_456 * E8, 5), Some(E8));
        // ETH ~3,500 (szDecimals 4): $0.1.
        assert_eq!(hyperliquid_tick_e8(3_500 * E8, 4), Some(E8 / 10));
        // kPEPE ~0.012 (szDecimals 0): decimals cap at 6 => 1e-6.
        assert_eq!(hyperliquid_tick_e8(1_200_000, 0), Some(100));
        // Price 0.5 (szDecimals 3): 5 sig figs => 1e-5, decimals cap 3 => 1e-3 wins.
        assert_eq!(hyperliquid_tick_e8(E8 / 2, 3), Some(100_000));
        // szDecimals above 6 leave no decimals, but integer prices stay allowed: $1, not $10^k.
        assert_eq!(hyperliquid_tick_e8(3_500 * E8, 10), Some(E8));
        assert_eq!(hyperliquid_tick_e8(97_000 * E8, 17), Some(E8));
        assert_eq!(hyperliquid_tick_e8(97_000 * E8, u32::MAX), Some(E8));
    }

    #[test]
    fn non_positive_tick_leaves_tick_ratios_empty() {
        let mut r = row(VenueId::GateFutures, "ABC", 99.95, 100.05, 0.01, 1_000_000);
        r.tick_e8 = 0;
        let m = &compute_metrics(vec![r], &[VenueId::GateFutures], &ScoreParams::default())[0];
        assert_eq!((m.spread_ticks, m.tick_bps), (None, None));
        assert!(m.spread_bps.is_some());
    }
}
