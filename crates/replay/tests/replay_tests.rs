use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionReport, FeeSchedule, MarketEvent,
    NormalizedEvent, OrderIntent, OrderStatus, Price, Qty, SCALE, Side, Strategy, SymbolId,
    TickSink, TimeInForce, VenueId,
};
use mm_metrics::{MarkoutConfig, PromotionVerdict, StressConfig, WalkForwardConfig};
use mm_recorder::{ArchiveHeader, FORMAT_VERSION_V1, TickWriter};
use mm_replay::{
    CrossVenueLeadLagMaker, CrossVenueLeadLagTaker, FillModel, LatencyModel, LeadLagMakerConfig,
    LeadLagTakerConfig, MeanReversionFade, MeanReversionFadeConfig, RateLimitConfig, ReplayConfig,
    ReplayEngine, ReplayError, SimConfig, SimExchange, StrategyFactory, VenueRateLimit,
    calculate_fee_e8,
};
use mm_risk::RiskLimits;

const ORIGIN_WALL_NS: i64 = 1_750_000_000_000_000_000;
const MS: u64 = 1_000_000;

fn px(v: f64) -> i64 {
    (v * SCALE as f64).round() as i64
}

fn qty(v: f64) -> i64 {
    (v * SCALE as f64).round() as i64
}

#[allow(clippy::too_many_arguments)]
fn bbo_event(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    mono_ns: u64,
    bid: f64,
    bid_qty: f64,
    ask: f64,
    ask_qty: f64,
) -> NormalizedEvent {
    let wall_ns = ORIGIN_WALL_NS + mono_ns as i64;
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings: EventTimings {
            exchange_ts_ns: wall_ns,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall_ns,
            parsed_mono_ns: mono_ns + 1_000,
            deduped_mono_ns: mono_ns + 2_000,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px: px(bid),
            bid_qty: qty(bid_qty),
            ask_px: px(ask),
            ask_qty: qty(ask_qty),
        },
    }
}

fn trade_event(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    mono_ns: u64,
    price: f64,
    size: f64,
    aggressor_side: Side,
) -> NormalizedEvent {
    let wall_ns = ORIGIN_WALL_NS + mono_ns as i64;
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings: EventTimings {
            exchange_ts_ns: wall_ns,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall_ns,
            parsed_mono_ns: mono_ns + 1_000,
            deduped_mono_ns: mono_ns + 2_000,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Trade {
            price: px(price),
            qty: qty(size),
            aggressor_side,
            trade_id: seq,
        },
    }
}

fn temp_test_path(prefix: &str, ext: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "mm_replay_{prefix}_{}_{n}{ext}",
        std::process::id()
    ))
}

/// Builds a synthetic multi-venue lead-lag tape where BinanceFutures & BybitLinear lead
/// GateFutures by ~80ms across repeated price impulses, accompanied by prints on GateFutures.
fn build_lead_lag_tape(symbol: SymbolId, cycles: usize) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    let mut seq: u64 = 1;
    let mut t_ms: u64 = 100;
    let mut base_mid = 100.0_f64;

    // Warm-up ticks establishing aligned cross-venue books.
    for _ in 0..4 {
        for venue in [
            VenueId::BinanceFutures,
            VenueId::BybitLinear,
            VenueId::GateFutures,
        ] {
            events.push(bbo_event(
                venue,
                symbol,
                seq,
                t_ms * MS,
                base_mid - 0.01,
                25.0,
                base_mid + 0.01,
                25.0,
            ));
            seq += 1;
            t_ms += 10;
        }
    }

    for cycle in 0..cycles {
        // Alternate upward and downward 25 bps impulses (+0.25 / -0.25 around $100).
        let dir = if cycle % 2 == 0 { 1.0 } else { -1.0 };
        let new_mid = base_mid + dir * 0.25;

        // t0: Leaders (BinanceFutures & BybitLinear) move immediately.
        events.push(bbo_event(
            VenueId::BinanceFutures,
            symbol,
            seq,
            t_ms * MS,
            new_mid - 0.01,
            30.0,
            new_mid + 0.01,
            30.0,
        ));
        seq += 1;
        events.push(bbo_event(
            VenueId::BybitLinear,
            symbol,
            seq,
            (t_ms + 2) * MS,
            new_mid - 0.01,
            30.0,
            new_mid + 0.01,
            30.0,
        ));
        seq += 1;

        // t0 + 15ms: GateFutures still sits at the STALE old price (window for fast 1ms taker).
        events.push(bbo_event(
            VenueId::GateFutures,
            symbol,
            seq,
            (t_ms + 15) * MS,
            base_mid - 0.01,
            25.0,
            base_mid + 0.01,
            25.0,
        ));
        seq += 1;

        // t0 + 80ms: GateFutures catches up to leaders and prints trades through old levels.
        events.push(bbo_event(
            VenueId::GateFutures,
            symbol,
            seq,
            (t_ms + 80) * MS,
            new_mid - 0.01,
            25.0,
            new_mid + 0.01,
            25.0,
        ));
        seq += 1;

        // Two-sided trades around the new mid so passive maker orders also get filled strictly through.
        let sweep_px = if dir > 0.0 {
            new_mid + 0.08
        } else {
            new_mid - 0.08
        };
        events.push(trade_event(
            VenueId::GateFutures,
            symbol,
            seq,
            (t_ms + 90) * MS,
            sweep_px,
            10.0,
            if dir > 0.0 { Side::Bid } else { Side::Ask },
        ));
        seq += 1;

        // t0 + 350ms: Calm two-way prints on GateFutures around new_mid for maker capture.
        events.push(trade_event(
            VenueId::GateFutures,
            symbol,
            seq,
            (t_ms + 350) * MS,
            new_mid - 0.06,
            8.0,
            Side::Ask,
        ));
        seq += 1;
        events.push(trade_event(
            VenueId::GateFutures,
            symbol,
            seq,
            (t_ms + 420) * MS,
            new_mid + 0.06,
            8.0,
            Side::Bid,
        ));
        seq += 1;

        // t0 + 600ms: Post-move markout observation tick across venues.
        for venue in [
            VenueId::BinanceFutures,
            VenueId::BybitLinear,
            VenueId::GateFutures,
        ] {
            events.push(bbo_event(
                venue,
                symbol,
                seq,
                (t_ms + 600) * MS,
                new_mid - 0.01,
                25.0,
                new_mid + 0.01,
                25.0,
            ));
            seq += 1;
        }

        base_mid = new_mid;
        t_ms += 1_000;
    }

    // Final horizon-maturation ticks (+2.5s after last cycle).
    for step in 1..=5 {
        let ts = (t_ms + step * 500) * MS;
        events.push(bbo_event(
            VenueId::GateFutures,
            symbol,
            seq,
            ts,
            base_mid - 0.01,
            25.0,
            base_mid + 0.01,
            25.0,
        ));
        seq += 1;
    }

    events
}

// ---------------------------------------------------------------------------
// 1. Determinism test (bit-for-bit identical fills, PnL, and markout stats)
// ---------------------------------------------------------------------------

#[test]
fn replay_is_bit_for_bit_deterministic_even_with_seeded_jitter() {
    let sym = SymbolId(0);
    let tape = build_lead_lag_tape(sym, 14);

    let cfg = ReplayConfig {
        target_venue: VenueId::GateFutures,
        fill_model: FillModel::Pessimistic,
        queue_capture_ratio: 0.5,
        latency: LatencyModel::with_jitter(2 * MS, 2 * MS, 4 * MS, 0xCAFE_BABE_1234_5678),
        markout_config: MarkoutConfig {
            horizons_ms: vec![100, 500, 2_000],
            ..MarkoutConfig::default()
        },
        ..ReplayConfig::default()
    };

    let engine = ReplayEngine::try_new(cfg).expect("valid replay config");

    let mut strat_a = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(
        VenueId::GateFutures,
        sym,
    ));
    let mut strat_b = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(
        VenueId::GateFutures,
        sym,
    ));

    let rep_a = engine.run_events(&tape, &mut strat_a).expect("run A");
    let rep_b = engine.run_events(&tape, &mut strat_b).expect("run B");

    assert!(
        !rep_a.fills.is_empty(),
        "expected maker strategy to produce fills on synthetic tape"
    );
    assert_eq!(rep_a.fills, rep_b.fills, "fills must be bit-for-bit identical");
    assert_eq!(rep_a.final_realized_pnl_e8, rep_b.final_realized_pnl_e8);
    assert_eq!(rep_a.final_unrealized_pnl_e8, rep_b.final_unrealized_pnl_e8);
    assert_eq!(rep_a.final_total_pnl_e8, rep_b.final_total_pnl_e8);
    assert_eq!(rep_a.total_fees_e8, rep_b.total_fees_e8);
    assert_eq!(
        rep_a.markout.to_json().unwrap(),
        rep_b.markout.to_json().unwrap(),
        "markout attribution JSON must be bit-for-bit identical"
    );
    assert_eq!(
        rep_a.to_json().unwrap(),
        rep_b.to_json().unwrap(),
        "entire ReplayReport JSON must be bit-for-bit identical"
    );
}

// ---------------------------------------------------------------------------
// 2. Latency degradation test (+200ms degrades net markouts/PnL vs 1ms)
// ---------------------------------------------------------------------------

#[test]
fn higher_latency_degrades_lead_lag_net_markouts_and_pnl() {
    let sym = SymbolId(0);
    let tape = build_lead_lag_tape(sym, 16);

    let base_cfg = ReplayConfig {
        target_venue: VenueId::GateFutures,
        fill_model: FillModel::Pessimistic,
        fee_schedule: Some(FeeSchedule {
            maker_bps: 0.0,
            taker_bps: 3.0,
        }),
        markout_config: MarkoutConfig {
            horizons_ms: vec![100, 500, 2_000],
            ..MarkoutConfig::default()
        },
        ..ReplayConfig::default()
    };

    let mut fast_cfg = base_cfg.clone();
    fast_cfg.latency = LatencyModel::fixed(MS, MS);

    let mut slow_cfg = base_cfg;
    slow_cfg.latency = LatencyModel::fixed(200 * MS, 200 * MS);

    let mut taker_cfg = LeadLagTakerConfig::for_target(VenueId::GateFutures, sym);
    taker_cfg.entry_threshold_bps = 6.0;
    taker_cfg.cooldown_ns = 100 * MS;

    let mut fast_strat = CrossVenueLeadLagTaker::new(taker_cfg);
    let mut slow_strat = CrossVenueLeadLagTaker::new(taker_cfg);

    let fast_rep = ReplayEngine::new(fast_cfg)
        .run_events(&tape, &mut fast_strat)
        .expect("fast replay");
    let slow_rep = ReplayEngine::new(slow_cfg)
        .run_events(&tape, &mut slow_strat)
        .expect("slow replay");

    assert!(
        fast_rep.fills.len() >= 4,
        "fast taker should capture multiple lead-lag trades, got {}",
        fast_rep.fills.len()
    );
    assert!(
        fast_rep.final_total_pnl_e8 > slow_rep.final_total_pnl_e8,
        "expected 1ms latency PnL ({}) > 200ms latency PnL ({})",
        fast_rep.final_total_pnl_e8,
        slow_rep.final_total_pnl_e8
    );

    let fast_mk_500 = fast_rep
        .net_markout_bps_at(500)
        .expect("fast 500ms markout available");
    if let Some(slow_mk_500) = slow_rep.net_markout_bps_at(500) {
        assert!(
            fast_mk_500 > slow_mk_500,
            "expected 1ms 500ms net markout ({fast_mk_500:.2}bp) > 200ms ({slow_mk_500:.2}bp)"
        );
    } else {
        // Under 200ms latency, IOC orders arrive after Gate catches up and miss stale quotes,
        // proving 1ms achieves strictly positive net markout while 200ms fails to capture edge.
        assert!(
            fast_mk_500 > 0.0,
            "expected positive 500ms net markout at 1ms latency, got {fast_mk_500:.2}bp"
        );
    }
}

#[test]
fn higher_cancel_latency_exposes_maker_to_adverse_selection() {
    let sym = SymbolId(0);
    let mut events = Vec::new();
    let mut seq = 1;

    // Initial aligned quotes at 100.00 across Binance & Gate.
    events.push(bbo_event(
        VenueId::BinanceFutures,
        sym,
        seq,
        10 * MS,
        99.99,
        20.0,
        100.01,
        20.0,
    ));
    seq += 1;
    events.push(bbo_event(
        VenueId::GateFutures,
        sym,
        seq,
        11 * MS,
        99.99,
        20.0,
        100.01,
        20.0,
    ));
    seq += 1;

    // Tick at 30ms lets maker's resting quotes settle on the book (with 1ms latency) or stay queued.
    events.push(bbo_event(
        VenueId::GateFutures,
        sym,
        seq,
        250 * MS,
        99.99,
        20.0,
        100.01,
        20.0,
    ));
    seq += 1;

    // At 300ms: Binance drops sharply by -40 bps to 99.60 (toxic move against resting bid!).
    // Maker immediately sends adverse-move cancel for its resting bid (~99.97).
    events.push(bbo_event(
        VenueId::BinanceFutures,
        sym,
        seq,
        300 * MS,
        99.59,
        20.0,
        99.61,
        20.0,
    ));
    seq += 1;

    // At 350ms (50ms after leader drop): toxic sell sweep hits Gate down to 99.60!
    // - 1ms cancel arrived at 301ms -> bid already pulled -> 0 toxic fills!
    // - 200ms cancel won't arrive until 500ms -> resting bid gets run over at ~99.97!
    events.push(trade_event(
        VenueId::GateFutures,
        sym,
        seq,
        350 * MS,
        99.60,
        15.0,
        Side::Ask,
    ));
    seq += 1;

    // Gate reprices down to 99.60 and stays there for markout evaluation.
    events.push(bbo_event(
        VenueId::GateFutures,
        sym,
        seq,
        400 * MS,
        99.59,
        20.0,
        99.61,
        20.0,
    ));
    seq += 1;
    events.push(bbo_event(
        VenueId::GateFutures,
        sym,
        seq,
        1_000 * MS,
        99.59,
        20.0,
        99.61,
        20.0,
    ));

    let base_cfg = ReplayConfig {
        target_venue: VenueId::GateFutures,
        fill_model: FillModel::Pessimistic,
        markout_config: MarkoutConfig {
            horizons_ms: vec![100, 500],
            ..MarkoutConfig::default()
        },
        ..ReplayConfig::default()
    };

    let mut fast_cfg = base_cfg.clone();
    fast_cfg.latency = LatencyModel::fixed(MS, MS);

    let mut slow_cfg = base_cfg;
    slow_cfg.latency = LatencyModel::fixed(MS, 200 * MS);

    let mut maker_fast =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::GateFutures, sym));
    let mut maker_slow =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::GateFutures, sym));

    let fast_rep = ReplayEngine::new(fast_cfg)
        .run_events(&events, &mut maker_fast)
        .expect("fast maker");
    let slow_rep = ReplayEngine::new(slow_cfg)
        .run_events(&events, &mut maker_slow)
        .expect("slow maker");

    assert_eq!(
        fast_rep.fills.len(),
        0,
        "1ms cancel should dodge the toxic sweep 50ms later"
    );
    assert!(
        !slow_rep.fills.is_empty(),
        "200ms cancel must get adversely filled by the sweep 50ms later"
    );
    assert!(
        fast_rep.final_total_pnl_e8 > slow_rep.final_total_pnl_e8,
        "1ms cancel PnL ({}) must beat 200ms toxic-fill PnL ({})",
        fast_rep.final_total_pnl_e8,
        slow_rep.final_total_pnl_e8
    );
    let slow_mk = slow_rep
        .net_markout_bps_at(500)
        .expect("slow toxic fill should have 500ms markout");
    assert!(
        slow_mk < -10.0,
        "adversely filled maker should have strongly negative markout, got {slow_mk:.2}bp"
    );
}

// ---------------------------------------------------------------------------
// 3. Pessimistic vs Touch fill invariant
// ---------------------------------------------------------------------------

struct SingleRestingBidStrategy {
    venue: VenueId,
    symbol: SymbolId,
    bid_px: i64,
    qty: i64,
    placed: bool,
}

impl Strategy for SingleRestingBidStrategy {
    fn name(&self) -> &str {
        "single-resting-bid"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if !self.placed && event.venue == self.venue && event.symbol == self.symbol {
            self.placed = true;
            out_intents.push(OrderIntent {
                client_order_id: ClientOrderId(1),
                venue: self.venue,
                symbol: self.symbol,
                side: Side::Bid,
                price: Price(self.bid_px),
                qty: Qty(self.qty),
                tif: TimeInForce::PostOnly,
                reduce_only: false,
                created_mono_ns: event.timings.wire_recv_mono_ns,
            });
        }
    }

    fn on_execution_report(&mut self, _report: &ExecutionReport) {}
}

#[test]
fn pessimistic_requires_strict_trade_through_while_touch_fills_at_level() {
    let sym = SymbolId(0);
    let venue = VenueId::GateFutures;

    // Resting bid placed at 99.90 while market BBO is 99.95 / 100.05.
    // Subsequent trade prints AT exactly 99.90 (touch, NOT strictly through) and BBO ask touches 99.90.
    let touch_only_tape = vec![
        bbo_event(venue, sym, 1, 10 * MS, 99.95, 10.0, 100.05, 10.0),
        trade_event(venue, sym, 2, 20 * MS, 99.90, 5.0, Side::Ask),
        bbo_event(venue, sym, 3, 30 * MS, 99.85, 10.0, 99.90, 10.0),
    ];

    let mut cfg_pess = ReplayConfig {
        target_venue: venue,
        fill_model: FillModel::Pessimistic,
        queue_capture_ratio: 0.5,
        latency: LatencyModel::fixed(MS, MS),
        ..ReplayConfig::default()
    };
    let mut cfg_touch = cfg_pess.clone();
    cfg_touch.fill_model = FillModel::Touch;

    let mut s_pess = SingleRestingBidStrategy {
        venue,
        symbol: sym,
        bid_px: px(99.90),
        qty: qty(1.0),
        placed: false,
    };
    let mut s_touch = SingleRestingBidStrategy {
        venue,
        symbol: sym,
        bid_px: px(99.90),
        qty: qty(1.0),
        placed: false,
    };

    let rep_pess = ReplayEngine::new(cfg_pess.clone())
        .run_events(&touch_only_tape, &mut s_pess)
        .expect("pessimistic replay");
    let rep_touch = ReplayEngine::new(cfg_touch)
        .run_events(&touch_only_tape, &mut s_touch)
        .expect("touch replay");

    assert_eq!(
        rep_pess.fills.len(),
        0,
        "Pessimistic fill model MUST produce 0 fills when market only touches the quote level"
    );
    assert_eq!(
        rep_touch.fills.len(),
        1,
        "Touch fill model MUST fill when market touches the quote level"
    );
    assert_eq!(rep_touch.fills[0].price, Price(px(99.90)));
    assert_eq!(rep_touch.fills[0].qty, Qty(qty(1.0)));
    assert!(rep_touch.fills[0].is_maker);

    // Now verify strict trade-through (99.89 < 99.90) fills in Pessimistic mode scaled by queue_capture_ratio!
    let mut through_tape = touch_only_tape;
    // Trade of size 1.0 strictly through 99.90 with queue_capture_ratio = 0.4 -> fills exactly 0.4!
    through_tape.push(trade_event(venue, sym, 4, 40 * MS, 99.89, 1.0, Side::Ask));
    cfg_pess.queue_capture_ratio = 0.4;
    let mut s_through = SingleRestingBidStrategy {
        venue,
        symbol: sym,
        bid_px: px(99.90),
        qty: qty(1.0),
        placed: false,
    };
    let rep_through = ReplayEngine::new(cfg_pess)
        .run_events(&through_tape, &mut s_through)
        .expect("pessimistic strict-through replay");
    assert_eq!(rep_through.fills.len(), 1);
    assert_eq!(rep_through.fills[0].qty, Qty(qty(0.4)));
    assert_eq!(rep_through.fills[0].price, Price(px(99.90)));
}

// ---------------------------------------------------------------------------
// 4. Rate-limit token bucket & HardRiskGuard enforcement test
// ---------------------------------------------------------------------------

struct BurstSpamStrategy {
    venue: VenueId,
    symbol: SymbolId,
    burst_count: u64,
    qty_raw: i64,
    price_raw: i64,
    next_id: u64,
    reports: Vec<ExecutionReport>,
}

impl Strategy for BurstSpamStrategy {
    fn name(&self) -> &str {
        "burst-spam-test"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if self.next_id > self.burst_count {
            return;
        }
        while self.next_id <= self.burst_count {
            let cid = ClientOrderId(self.next_id);
            self.next_id += 1;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.venue,
                symbol: self.symbol,
                side: Side::Bid,
                price: Price(self.price_raw),
                qty: Qty(self.qty_raw),
                tif: TimeInForce::PostOnly,
                reduce_only: false,
                created_mono_ns: event.timings.wire_recv_mono_ns,
            });
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.reports.push(report.clone());
    }
}

#[test]
fn rate_limit_token_bucket_and_hard_risk_guard_reject_violations() {
    let sym = SymbolId(0);
    let venue = VenueId::GateFutures;
    let tape = vec![
        bbo_event(venue, sym, 1, 10 * MS, 99.95, 10.0, 100.05, 10.0),
        bbo_event(venue, sym, 2, 20 * MS, 99.95, 10.0, 100.05, 10.0),
    ];

    // Part A: Spam 10 orders in one tick against a burst-3 venue token bucket (with high risk rate cap).
    let high_risk_rate = RiskLimits {
        max_orders_per_window: 1_000,
        ..RiskLimits::default()
    };

    let rate_cfg = ReplayConfig {
        target_venue: venue,
        latency: LatencyModel::fixed(MS, MS),
        rate_limit: RateLimitConfig::uniform(VenueRateLimit {
            orders_per_sec: 1.0,
            order_burst: 3,
            cancels_per_sec: 10.0,
            cancel_burst: 10,
        }),
        risk_limits: high_risk_rate,
        ..ReplayConfig::default()
    };

    let mut spammer = BurstSpamStrategy {
        venue,
        symbol: sym,
        burst_count: 10,
        qty_raw: qty(0.5), // $50 notional < $500 risk cap
        price_raw: px(99.90),
        next_id: 1,
        reports: Vec::new(),
    };
    let rate_rep = ReplayEngine::new(rate_cfg)
        .run_events(&tape, &mut spammer)
        .expect("rate limit replay");

    assert_eq!(rate_rep.stats.sim.orders_accepted, 3);
    assert_eq!(rate_rep.stats.sim.orders_rejected_rate_limit, 7);
    assert_eq!(rate_rep.stats.sim.orders_rejected_risk, 0);
    let rate_reject_reports: Vec<&ExecutionReport> = spammer
        .reports
        .iter()
        .filter(|r| {
            r.status == OrderStatus::Rejected
                && r.reject_reason
                    .as_deref()
                    .is_some_and(|m| m.contains("rate limit"))
        })
        .collect();
    assert_eq!(rate_reject_reports.len(), 7);

    // Part B: Exceeding HardRiskGuard max_order_notional_e8 gets blocked before touching venue.
    let strict_risk = RiskLimits {
        max_order_notional_e8: 100 * SCALE as i128, // $100 max order notional
        ..RiskLimits::default()
    };

    let risk_cfg = ReplayConfig {
        target_venue: venue,
        latency: LatencyModel::fixed(MS, MS),
        risk_limits: strict_risk,
        ..ReplayConfig::default()
    };

    let mut oversized = BurstSpamStrategy {
        venue,
        symbol: sym,
        burst_count: 2,
        qty_raw: qty(5.0), // $500 notional > $100 cap!
        price_raw: px(99.90),
        next_id: 1,
        reports: Vec::new(),
    };
    let risk_rep = ReplayEngine::new(risk_cfg)
        .run_events(&tape, &mut oversized)
        .expect("risk guard replay");

    assert_eq!(risk_rep.stats.sim.orders_accepted, 0);
    assert_eq!(risk_rep.stats.sim.orders_rejected_risk, 2);
    assert_eq!(risk_rep.stats.sim.orders_rejected_rate_limit, 0);
    assert!(oversized.reports.iter().all(|r| {
        r.status == OrderStatus::Rejected
            && r.reject_reason
                .as_deref()
                .is_some_and(|m| m.contains("notional"))
    }));
}

// ---------------------------------------------------------------------------
// 5. End-to-end `.mmtick.zst` file replay + stress suite + segment dir test
// ---------------------------------------------------------------------------

#[test]
fn end_to_end_mmtick_zst_replay_and_stress_suite() {
    let sym = SymbolId(0);
    let tape = build_lead_lag_tape(sym, 18);

    let archive_path = temp_test_path("e2e", ".mmtick.zst");
    let header = ArchiveHeader {
        version: FORMAT_VERSION_V1,
        created_wall_ns: ORIGIN_WALL_NS,
        symbols: vec!["SOL-USDT".to_string()],
    };
    {
        let mut writer = TickWriter::create(&archive_path, &header, 3).expect("create mmtick");
        for ev in &tape {
            writer.write_event(ev).expect("write event");
        }
        let written = writer.finish().expect("finish mmtick");
        assert_eq!(written, tape.len() as u64);
    }

    let cfg = ReplayConfig {
        target_venue: VenueId::GateFutures,
        fill_model: FillModel::Pessimistic,
        queue_capture_ratio: 0.5,
        latency: LatencyModel::fixed(MS, MS),
        fee_schedule: Some(FeeSchedule {
            maker_bps: 1.0,
            taker_bps: 3.0,
        }),
        markout_config: MarkoutConfig {
            horizons_ms: vec![100, 500, 2_000],
            ..MarkoutConfig::default()
        },
        walk_forward_config: WalkForwardConfig {
            purge_gap_ns: 500_000_000, // 500ms purge gap matching synthetic tape duration
            stress: StressConfig::two_x_taker_stress(1.0),
            ..WalkForwardConfig::default()
        },
        stress_config: StressConfig {
            min_fills: 4,
            ..StressConfig::two_x_taker_stress(1.0)
        },
        ..ReplayConfig::default()
    };

    let engine = ReplayEngine::try_new(cfg).expect("valid config");

    // 5a. Replay directly from `.mmtick.zst` with CrossVenueLeadLagMaker (via StrategyFactory).
    let mut maker = StrategyFactory::build_strategy("lead-lag-maker", VenueId::GateFutures, sym)
        .expect("factory builds lead-lag-maker");
    let maker_rep = engine
        .run_path(&archive_path, maker.as_mut())
        .expect("run_path maker");
    assert_eq!(maker_rep.stats.events_processed, tape.len() as u64);
    assert!(
        !maker_rep.fills.is_empty(),
        "maker should produce fills on archived tape"
    );
    assert!(
        maker_rep
            .markout
            .overall
            .iter()
            .any(|h| h.horizon_ms == 500 && h.sample_count > 0),
        "expected resolved 500ms markout samples for maker"
    );

    // 5b. Run full 4-scenario stress suite with CrossVenueLeadLagTaker on both events & path.
    let suite_events = engine
        .run_stress_suite(&tape, || {
            let mut tc = LeadLagTakerConfig::for_target(VenueId::GateFutures, sym);
            tc.entry_threshold_bps = 6.0;
            Box::new(CrossVenueLeadLagTaker::new(tc))
        })
        .expect("stress suite over events");

    let suite_path = engine
        .run_stress_suite_path(&archive_path, || {
            let mut tc = LeadLagTakerConfig::for_target(VenueId::GateFutures, sym);
            tc.entry_threshold_bps = 6.0;
            Box::new(CrossVenueLeadLagTaker::new(tc))
        })
        .expect("stress suite over path");

    // File replay and slice replay must match bit-for-bit!
    assert_eq!(
        suite_events.to_json().unwrap(),
        suite_path.to_json().unwrap(),
        "run_stress_suite_path must match run_stress_suite bit-for-bit"
    );

    assert!(
        suite_path.baseline.fills.len() >= 4,
        "expected baseline taker fills >= 4, got {}",
        suite_path.baseline.fills.len()
    );
    assert!(
        suite_path.fee_2x.total_fees_e8 >= suite_path.baseline.total_fees_e8 * 2 - 2,
        "2x fee stress ({}) should double baseline fees ({})",
        suite_path.fee_2x.total_fees_e8,
        suite_path.baseline.total_fees_e8
    );
    assert!(
        suite_path.baseline.walk_forward.is_some(),
        "walk-forward report should be populated"
    );

    // Verify ASCII Display summary and JSON serialization are valid and informative.
    let ascii = format!("{suite_path}");
    assert!(ascii.contains("Stress Suite Report: lead-lag-taker"));
    assert!(ascii.contains("Baseline"));
    assert!(ascii.contains("2.0x Fee Stress"));
    assert!(ascii.contains("+50ms Latency"));
    assert!(ascii.contains("Combined"));
    assert!(ascii.contains("Promotion Verdict:"));

    let json = suite_path.to_json_pretty().expect("serialize stress suite JSON");
    let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    assert_eq!(parsed["strategy_name"], "lead-lag-taker");
    match &suite_path.verdict {
        PromotionVerdict::Pass => {}
        PromotionVerdict::Reject(reasons) => assert!(!reasons.is_empty()),
    }

    // 5c. Verify multi-segment directory replay via SegmentDirReader.
    let seg_dir = temp_test_path("segdir", "");
    std::fs::create_dir_all(&seg_dir).expect("create segdir");
    let split = tape.len() / 2;
    for (idx, chunk) in [&tape[..split], &tape[split..]].iter().enumerate() {
        let seg_path = seg_dir.join(format!("seg_{idx:03}.mmtick.zst"));
        let seg_hdr = ArchiveHeader {
            version: FORMAT_VERSION_V1,
            created_wall_ns: ORIGIN_WALL_NS + (idx as i64) * 10_000_000_000,
            symbols: vec!["SOL-USDT".to_string()],
        };
        let mut w = TickWriter::create(&seg_path, &seg_hdr, 3).expect("create segment");
        for ev in *chunk {
            w.write_event(ev).expect("write seg event");
        }
        w.finish().expect("finish segment");
    }
    let mut maker_dir =
        StrategyFactory::build_strategy("lead-lag-maker", VenueId::GateFutures, sym).unwrap();
    let dir_rep = engine
        .run_path(&seg_dir, maker_dir.as_mut())
        .expect("run_path segment directory");
    assert_eq!(
        dir_rep.to_json().unwrap(),
        maker_rep.to_json().unwrap(),
        "segment directory streaming replay must match single-file replay bit-for-bit"
    );

    let _ = std::fs::remove_file(&archive_path);
    let _ = std::fs::remove_dir_all(&seg_dir);
}

// ---------------------------------------------------------------------------
// 6. MeanReversionFade strategy & StrategyFactory validation
// ---------------------------------------------------------------------------

#[test]
fn mean_reversion_fade_captures_idiosyncratic_target_spikes_and_factory_validates_names() {
    let sym = SymbolId(0);
    let mut events = Vec::new();
    let mut seq = 1;
    let mut t_ms = 100;

    // Warm-up aligned markets at $100.00.
    for _ in 0..3 {
        for v in [
            VenueId::BinanceFutures,
            VenueId::BybitLinear,
            VenueId::GateFutures,
        ] {
            events.push(bbo_event(v, sym, seq, t_ms * MS, 99.99, 20.0, 100.01, 20.0));
            seq += 1;
            t_ms += 10;
        }
    }

    // 4 idiosyncratic spikes on GateFutures (+25 bps then revert, -25 bps then revert)
    // while BinanceFutures & BybitLinear remain anchored at $100.00.
    for i in 0..4 {
        let spike = if i % 2 == 0 { 0.25 } else { -0.25 };
        events.push(bbo_event(
            VenueId::BinanceFutures,
            sym,
            seq,
            t_ms * MS,
            99.99,
            20.0,
            100.01,
            20.0,
        ));
        seq += 1;
        events.push(bbo_event(
            VenueId::BybitLinear,
            sym,
            seq,
            (t_ms + 2) * MS,
            99.99,
            20.0,
            100.01,
            20.0,
        ));
        seq += 1;

        // Target venue spikes away from consensus.
        events.push(bbo_event(
            VenueId::GateFutures,
            sym,
            seq,
            (t_ms + 10) * MS,
            100.0 + spike - 0.01,
            20.0,
            100.0 + spike + 0.01,
            20.0,
        ));
        seq += 1;
        // Hold spike briefly so 1ms IOC order executes at the spiked BBO.
        events.push(bbo_event(
            VenueId::GateFutures,
            sym,
            seq,
            (t_ms + 30) * MS,
            100.0 + spike - 0.01,
            20.0,
            100.0 + spike + 0.01,
            20.0,
        ));
        seq += 1;

        // Target venue reverts to $100.00 fair value -> fade exits for profit!
        events.push(bbo_event(
            VenueId::GateFutures,
            sym,
            seq,
            (t_ms + 120) * MS,
            99.99,
            20.0,
            100.01,
            20.0,
        ));
        seq += 1;
        events.push(bbo_event(
            VenueId::GateFutures,
            sym,
            seq,
            (t_ms + 150) * MS,
            99.99,
            20.0,
            100.01,
            20.0,
        ));
        seq += 1;
        t_ms += 600;
    }

    let cfg = ReplayConfig {
        target_venue: VenueId::GateFutures,
        latency: LatencyModel::fixed(MS, MS),
        fee_schedule: Some(FeeSchedule {
            maker_bps: 0.0,
            taker_bps: 2.0,
        }),
        ..ReplayConfig::default()
    };

    let mut fade = MeanReversionFade::new(MeanReversionFadeConfig::for_target(
        VenueId::GateFutures,
        sym,
    ));
    let rep = ReplayEngine::new(cfg)
        .run_events(&events, &mut fade)
        .expect("fade replay");

    assert!(
        rep.fills.len() >= 4,
        "expected fade entries & reversion exits, got {} fills",
        rep.fills.len()
    );
    assert!(
        rep.final_realized_pnl_e8 > 0,
        "fading +25bp spikes that revert to fair value should yield positive realized PnL, got {}",
        rep.final_realized_pnl_e8
    );

    // StrategyFactory builds all canonical strategies and rejects unknown names.
    for name in StrategyFactory::AVAILABLE {
        let s = StrategyFactory::build_strategy(name, VenueId::GateFutures, sym)
            .expect("known strategy builds");
        assert_eq!(s.name(), *name);
    }
    let err = StrategyFactory::build_strategy("nonexistent-strat", VenueId::GateFutures, sym)
        .err()
        .expect("unknown strategy must error");
    assert!(matches!(err, ReplayError::UnknownStrategy(_)));
}

// ---------------------------------------------------------------------------
// 7. Exact fixed-point fee math, maker rebate stress clamping & PostOnly reject
// ---------------------------------------------------------------------------

#[test]
fn fixed_point_fees_and_post_only_cross_rejection_behave_accurately() {
    let sched = FeeSchedule {
        maker_bps: -1.0, // -1 bps maker rebate
        taker_bps: 5.0,  // +5 bps taker fee
    };
    let fill_px = Price(px(100.0));
    let fill_qty = Qty(qty(2.0)); // $200 notional

    // Taker 5 bps on $200 = $0.10 = 10_000_000 e8
    assert_eq!(calculate_fee_e8(fill_px, fill_qty, false, sched, 1.0), 10_000_000);
    // 2x stress taker 10 bps on $200 = $0.20 = 20_000_000 e8
    assert_eq!(calculate_fee_e8(fill_px, fill_qty, false, sched, 2.0), 20_000_000);
    // Maker rebate -1 bps on $200 = -$0.02 = -2_000_000 e8
    assert_eq!(calculate_fee_e8(fill_px, fill_qty, true, sched, 1.0), -2_000_000);
    // Under 2x stress, negative rebates clamp to 0 (never amplified into free profit)
    assert_eq!(calculate_fee_e8(fill_px, fill_qty, true, sched, 2.0), 0);

    // PostOnly bid placed at or above best ask must be rejected on arrival with 0 fills.
    let sym = SymbolId(0);
    let venue = VenueId::GateFutures;
    let tape = vec![
        bbo_event(venue, sym, 1, 10 * MS, 99.95, 10.0, 100.05, 10.0),
        bbo_event(venue, sym, 2, 20 * MS, 99.95, 10.0, 100.05, 10.0),
    ];
    let mut crossing_post_only = SingleRestingBidStrategy {
        venue,
        symbol: sym,
        bid_px: px(100.05), // crosses best_ask (100.05)!
        qty: qty(1.0),
        placed: false,
    };
    let cfg = ReplayConfig {
        target_venue: venue,
        latency: LatencyModel::fixed(MS, MS),
        ..ReplayConfig::default()
    };
    let rep = ReplayEngine::new(cfg)
        .run_events(&tape, &mut crossing_post_only)
        .expect("post-only reject replay");
    assert_eq!(rep.fills.len(), 0);
    assert_eq!(rep.stats.sim.orders_rejected_post_only, 1);
}

// ---------------------------------------------------------------------------
// 8. Regression tests for F5 (BookDelta strategies), F6 (comparator), F11 (cancel rate limit)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn book_delta_event(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    mono_ns: u64,
    side: Side,
    price: f64,
    size: f64,
    is_last_in_batch: bool,
) -> NormalizedEvent {
    let wall_ns = ORIGIN_WALL_NS + mono_ns as i64;
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings: EventTimings {
            exchange_ts_ns: wall_ns,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall_ns,
            parsed_mono_ns: mono_ns + 1_000,
            deduped_mono_ns: mono_ns + 2_000,
            winner_conn_id: 0,
        },
        payload: MarketEvent::BookDelta {
            side,
            price: px(price),
            qty: qty(size),
            is_last_in_batch,
        },
    }
}

#[test]
fn strategies_refresh_target_bbo_from_book_delta_only_venues() {
    let sym = SymbolId(0);
    let target = VenueId::Lighter;

    // 1. CrossVenueLeadLagMaker: target sends ONLY BookDelta events; leader sends BBO.
    let mut maker = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(target, sym));
    let mut intents = Vec::new();
    maker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    maker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    // Target BookDelta batch builds BBO = (99.98, 100.02)
    maker.on_event(
        &book_delta_event(target, sym, 3, 12 * MS, Side::Bid, 99.98, 10.0, false),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "intermediate BookDelta (is_last_in_batch=false) must not emit quotes"
    );
    maker.on_event(
        &book_delta_event(target, sym, 4, 13 * MS, Side::Ask, 100.02, 10.0, true),
        &mut intents,
    );
    assert!(
        intents.iter().any(|i| i.side == Side::Bid) && intents.iter().any(|i| i.side == Side::Ask),
        "LeadLagMaker must quote both sides once BookDelta establishes target_bbo, got {intents:?}"
    );

    // 2. CrossVenueLeadLagTaker: aligned at 100.00 via BookDelta on target, then leaders jump to 100.25.
    let mut taker_cfg = LeadLagTakerConfig::for_target(target, sym);
    taker_cfg.entry_threshold_bps = 5.0;
    let mut taker = CrossVenueLeadLagTaker::new(taker_cfg);
    let mut taker_intents = Vec::new();
    // Aligned baseline across leaders + delta-only target at 100.00.
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut taker_intents,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut taker_intents,
    );
    taker.on_event(
        &book_delta_event(target, sym, 3, 12 * MS, Side::Bid, 99.98, 10.0, false),
        &mut taker_intents,
    );
    taker.on_event(
        &book_delta_event(target, sym, 4, 13 * MS, Side::Ask, 100.02, 10.0, true),
        &mut taker_intents,
    );
    assert!(taker_intents.is_empty());
    // Leaders jump +25 bps to 100.25 while delta-only target sits at 99.98/100.02.
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 5, 20 * MS, 100.24, 20.0, 100.26, 20.0),
        &mut taker_intents,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 6, 21 * MS, 100.24, 20.0, 100.26, 20.0),
        &mut taker_intents,
    );
    assert!(
        taker_intents
            .iter()
            .any(|i| i.side == Side::Bid && i.tif == TimeInForce::Ioc),
        "LeadLagTaker must fire IOC buy against stale BookDelta target_bbo, got {taker_intents:?}"
    );

    // 3. MeanReversionFade: fair stays at 100.00 while delta-only target spikes to 100.50/100.52 via BookDelta.
    let mut fade_cfg = MeanReversionFadeConfig::for_target(target, sym);
    fade_cfg.entry_bps = 10.0;
    let mut fade = MeanReversionFade::new(fade_cfg);
    let mut fade_intents = Vec::new();
    fade.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut fade_intents,
    );
    fade.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut fade_intents,
    );
    // Initial BookDelta at 100.00, then BookDelta removes old ask and moves BBO up to 100.50/100.52.
    fade.on_event(
        &book_delta_event(target, sym, 3, 12 * MS, Side::Bid, 99.99, 10.0, false),
        &mut fade_intents,
    );
    fade.on_event(
        &book_delta_event(target, sym, 4, 13 * MS, Side::Ask, 100.01, 10.0, true),
        &mut fade_intents,
    );
    assert!(fade_intents.is_empty());
    fade.on_event(
        &book_delta_event(target, sym, 5, 30 * MS, Side::Ask, 100.01, 0.0, false),
        &mut fade_intents,
    );
    fade.on_event(
        &book_delta_event(target, sym, 6, 31 * MS, Side::Ask, 100.52, 10.0, false),
        &mut fade_intents,
    );
    fade.on_event(
        &book_delta_event(target, sym, 7, 32 * MS, Side::Bid, 100.50, 10.0, true),
        &mut fade_intents,
    );
    assert!(
        fade_intents
            .iter()
            .any(|i| i.side == Side::Ask && i.tif == TimeInForce::Ioc),
        "MeanReversionFade must refresh target_bbo from BookDelta and fade the upward spike"
    );
}

#[test]
fn match_resting_against_trade_comparator_is_strict_total_order_across_bids_and_asks() {
    let sym = SymbolId(0);
    let venue = VenueId::GateFutures;
    let risk_limits = RiskLimits {
        max_price_deviation_bps: 1_500, // 15% band so 95, 101, 105 all pass around 100 mid
        max_order_notional_e8: 10_000 * SCALE as i128,
        max_symbol_position_notional_e8: 50_000 * SCALE as i128,
        max_portfolio_gross_notional_e8: 50_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 50_000 * SCALE as i128,
        ..RiskLimits::default()
    };

    let mut sim = SimExchange::try_new(SimConfig {
        fill_model: FillModel::Pessimistic,
        queue_capture_ratio: 1.0,
        latency: LatencyModel::fixed(MS, MS),
        risk_limits,
        ..SimConfig::default()
    })
    .unwrap();

    // Wide book (90 / 110 -> mid 100) so all 3 PostOnly orders rest without crossing.
    sim.on_market_event(&bbo_event(venue, sym, 1, 10 * MS, 90.0, 50.0, 110.0, 50.0));

    let make_resting = |cid: u64, side: Side, price_f: f64, t_ns: u64| OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue,
        symbol: sym,
        side,
        price: Price(px(price_f)),
        qty: Qty(qty(1.0)),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: t_ns,
    };

    // Place exact cycle-inducing triple: (Bid, 101, seq=1), (Ask, 95, seq=2), (Bid, 105, seq=3).
    sim.submit_order(make_resting(1, Side::Bid, 101.0, 10 * MS), 10 * MS, ORIGIN_WALL_NS + (10 * MS) as i64);
    sim.submit_order(make_resting(2, Side::Ask, 95.0, 10 * MS), 10 * MS, ORIGIN_WALL_NS + (10 * MS) as i64);
    sim.submit_order(make_resting(3, Side::Bid, 105.0, 10 * MS), 10 * MS, ORIGIN_WALL_NS + (10 * MS) as i64);

    // Advance past 1ms submit latency so all 3 orders rest on the book.
    sim.advance_to(15 * MS, ORIGIN_WALL_NS + (15 * MS) as i64);
    assert_eq!(sim.active_order_count(), 3);

    // Trade at 100.0 strictly trades through Bid@105, Bid@101, AND Ask@95 simultaneously!
    let out = sim.on_market_event(&trade_event(venue, sym, 2, 20 * MS, 100.0, 10.0, Side::Bid));
    let filled_cids: Vec<ClientOrderId> = out.fills.iter().map(|f| f.client_order_id).collect();
    assert_eq!(
        filled_cids,
        vec![ClientOrderId(3), ClientOrderId(1), ClientOrderId(2)],
        "must fill bids highest-price-first (105, 101) then asks (95) with strict total ordering"
    );
}

#[test]
fn cancel_rate_limit_leaves_resting_order_live_without_terminal_rejected_report() {
    let sym = SymbolId(0);
    let venue = VenueId::GateFutures;
    let mut sim = SimExchange::try_new(SimConfig {
        fill_model: FillModel::Pessimistic,
        latency: LatencyModel::fixed(MS, MS),
        rate_limit: RateLimitConfig::uniform(VenueRateLimit {
            orders_per_sec: 10.0,
            order_burst: 10,
            cancels_per_sec: 1.0,
            cancel_burst: 1, // Only 1 cancel token available at t0!
        }),
        ..SimConfig::default()
    })
    .unwrap();

    sim.on_market_event(&bbo_event(venue, sym, 1, 10 * MS, 99.95, 20.0, 100.05, 20.0));

    // Rest two passive bids (cid=1 and cid=2).
    for cid in [1u64, 2u64] {
        sim.submit_order(
            OrderIntent {
                client_order_id: ClientOrderId(cid),
                venue,
                symbol: sym,
                side: Side::Bid,
                price: Price(px(99.90)),
                qty: Qty(qty(1.0)),
                tif: TimeInForce::PostOnly,
                reduce_only: false,
                created_mono_ns: 10 * MS,
            },
            10 * MS,
            ORIGIN_WALL_NS + (10 * MS) as i64,
        );
    }
    sim.advance_to(15 * MS, ORIGIN_WALL_NS + (15 * MS) as i64);
    assert_eq!(sim.active_order_count(), 2);

    // 1st cancel consumes the single token and queues cancel for cid=1.
    let out1 = sim.submit_cancel(
        CancelRequest {
            client_order_id: ClientOrderId(1),
            venue,
            symbol: sym,
        },
        20 * MS,
        ORIGIN_WALL_NS + (20 * MS) as i64,
    );
    assert!(out1.reports.is_empty());

    // 2nd cancel at the same instant is rate-limited: MUST NOT emit terminal OrderStatus::Rejected!
    let out2 = sim.submit_cancel(
        CancelRequest {
            client_order_id: ClientOrderId(2),
            venue,
            symbol: sym,
        },
        20 * MS,
        ORIGIN_WALL_NS + (20 * MS) as i64,
    );
    assert_eq!(sim.stats().cancels_rejected_rate_limit, 1);
    assert!(
        out2.reports.is_empty(),
        "rate-limited cancel must NOT emit terminal Rejected report (causes zombie orders), got {:?}",
        out2.reports
    );

    // Advance past cancel latency: cid=1 is canceled, cid=2 remains live!
    let adv1 = sim.advance_to(25 * MS, ORIGIN_WALL_NS + (25 * MS) as i64);
    assert_eq!(adv1.reports.len(), 1);
    assert_eq!(adv1.reports[0].client_order_id, ClientOrderId(1));
    assert_eq!(adv1.reports[0].status, OrderStatus::Canceled);
    assert_eq!(sim.active_order_count(), 1);

    // After 1s token refill, retrying cancel for cid=2 succeeds cleanly.
    let retry_t = 1_100 * MS;
    let out_retry = sim.submit_cancel(
        CancelRequest {
            client_order_id: ClientOrderId(2),
            venue,
            symbol: sym,
        },
        retry_t,
        ORIGIN_WALL_NS + retry_t as i64,
    );
    assert!(out_retry.reports.is_empty());
    let adv2 = sim.advance_to(retry_t + 5 * MS, ORIGIN_WALL_NS + (retry_t + 5 * MS) as i64);
    assert_eq!(adv2.reports.len(), 1);
    assert_eq!(adv2.reports[0].client_order_id, ClientOrderId(2));
    assert_eq!(adv2.reports[0].status, OrderStatus::Canceled);
    assert_eq!(sim.active_order_count(), 0);
}

#[test]
fn lead_lag_taker_fires_on_tier1_jump_under_all_18_venues() {
    let sym = SymbolId(0);
    let target = VenueId::GateFutures;
    let mut taker_cfg = LeadLagTakerConfig::for_target(target, sym);
    taker_cfg.entry_threshold_bps = 8.0;
    let mut taker = CrossVenueLeadLagTaker::new(taker_cfg);

    let mut intents = Vec::new();
    let mut seq = 1u64;
    let mut t = 1_000 * MS;

    // Seed all 18 venues at 100.00 (11 long-tail + 7 Tier-1 leaders).
    for v in VenueId::ALL {
        taker.on_event(
            &bbo_event(v, sym, seq, t, 99.99, 10.0, 100.01, 10.0),
            &mut intents,
        );
        seq += 1;
        t += MS;
    }
    assert!(intents.is_empty(), "aligned 18-venue market must not trigger taker");

    // All 7 Tier-1 leaders jump +15 bps to 100.15 while all 11 long-tail venues stay at 100.00.
    t += 50 * MS;
    for v in VenueId::ALL.into_iter().filter(|v| !v.is_long_tail()) {
        taker.on_event(
            &bbo_event(v, sym, seq, t, 100.14, 10.0, 100.16, 10.0),
            &mut intents,
        );
        seq += 1;
        t += MS;
    }

    assert!(
        intents.iter().any(|i| i.side == Side::Bid && i.tif == TimeInForce::Ioc),
        "Tier-1 leader jump under --venues all must trigger IOC Bid despite 11 stagnant long-tail venues; intents={intents:?}"
    );
}

