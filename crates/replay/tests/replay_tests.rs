use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionReport, FeeSchedule, MarketEvent,
    NormalizedEvent, OrderIntent, OrderStatus, Price, Qty, SCALE, Side, Strategy, SymbolId,
    TickSink, TimeInForce, VenueId,
};
use mm_metrics::{MarkoutConfig, PromotionVerdict, StressConfig, WalkForwardConfig};
use mm_recorder::{ArchiveHeader, TickWriter};
use mm_replay::{
    CrossVenueLeadLagMaker, CrossVenueLeadLagTaker, FillModel, InstrumentSpec, LatencyModel,
    LeadLagMakerConfig, LeadLagTakerConfig, MeanReversionFade, MeanReversionFadeConfig,
    RateLimitConfig, ReplayConfig, ReplayEngine, ReplayError, SimConfig, SimExchange,
    StrategyFactory, VenueRateLimit, calculate_fee_e8,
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
    let header = ArchiveHeader::new(ORIGIN_WALL_NS, vec!["SOL-USDT".to_string()]);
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
    let mut maker = StrategyFactory::build_strategy(
        "lead-lag-maker",
        VenueId::GateFutures,
        sym,
        InstrumentSpec::default(),
    )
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
    // Each fill's integer fee rounding (`|round(2x) - 2*round(x)| <= 1`) can contribute at most
    // 1 unit (`1e-8`) of discrepancy between 2 * baseline_fees and 2x_stress_fees.
    let max_fee_rounding_e8 = suite_path.baseline.fills.len() as i128;
    assert!(
        suite_path.fee_2x.total_fees_e8 >= suite_path.baseline.total_fees_e8 * 2 - max_fee_rounding_e8,
        "2x fee stress ({}) should double baseline fees ({}) within {} e8 rounding",
        suite_path.fee_2x.total_fees_e8,
        suite_path.baseline.total_fees_e8,
        max_fee_rounding_e8,
    );
    assert!(
        suite_path.baseline.walk_forward.report().is_some(),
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
        let seg_hdr = ArchiveHeader::new(
            ORIGIN_WALL_NS + (idx as i64) * 10_000_000_000,
            vec!["SOL-USDT".to_string()],
        );
        let mut w = TickWriter::create(&seg_path, &seg_hdr, 3).expect("create segment");
        for ev in *chunk {
            w.write_event(ev).expect("write seg event");
        }
        w.finish().expect("finish segment");
    }
    let mut maker_dir = StrategyFactory::build_strategy(
        "lead-lag-maker",
        VenueId::GateFutures,
        sym,
        InstrumentSpec::default(),
    )
    .unwrap();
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
        let s = StrategyFactory::build_strategy(
            name,
            VenueId::GateFutures,
            sym,
            InstrumentSpec::default(),
        )
        .expect("known strategy builds");
        assert_eq!(s.name(), *name);
    }
    let err = StrategyFactory::build_strategy(
        "nonexistent-strat",
        VenueId::GateFutures,
        sym,
        InstrumentSpec::default(),
    )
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

// ---------------------------------------------------------------------------
// 9. Upgraded strategy behavioral invariants (spread/fee adaptation, health
//    gating, pre-emptive adverse cancels, passive exits, entry limit caps)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn bbo_event_with_lag(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    mono_ns: u64,
    wire_lag_ns: u64,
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
            exchange_ts_ns: wall_ns - wire_lag_ns as i64,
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

#[test]
fn maker_quotes_competitively_on_tight_zero_fee_book_and_captures_wide_altcoin_spread() {
    let sym = SymbolId(0);

    // Part A: Tight 0.5 bps book on a 0-maker-fee venue (Lighter) -> competitive half-spread (< 1.5 bps).
    let mut maker_zero_fee =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::Lighter, sym));
    let mut intents = Vec::new();
    for (seq, (v, t)) in [
        (VenueId::BinanceFutures, 10 * MS),
        (VenueId::BybitLinear, 11 * MS),
        (VenueId::Lighter, 12 * MS),
    ]
    .into_iter()
    .enumerate()
    {
        maker_zero_fee.on_event(
            &bbo_event(v, sym, seq as u64 + 1, t, 99.9975, 20.0, 100.0025, 20.0),
            &mut intents,
        );
    }
    let bid_zero = intents
        .iter()
        .find(|i| i.side == Side::Bid && i.tif == TimeInForce::PostOnly)
        .expect("0-fee maker must quote bid");
    let ask_zero = intents
        .iter()
        .find(|i| i.side == Side::Ask && i.tif == TimeInForce::PostOnly)
        .expect("0-fee maker must quote ask");
    let zero_fee_half_spread_bps =
        ((ask_zero.price.raw() - bid_zero.price.raw()) as f64 / (2.0 * px(100.0) as f64))
            * 10_000.0;
    assert!(
        (0.5..=1.5).contains(&zero_fee_half_spread_bps),
        "0-fee tight book should quote competitively (~0.75bp half-spread), got {zero_fee_half_spread_bps:.2}bp"
    );
    assert!(bid_zero.price.raw() < px(100.0025) && ask_zero.price.raw() > px(99.9975));

    // Part B: Same tight 0.5 bps book on a 2 bps maker-fee venue (GateFutures) -> enforces fee floor!
    let mut maker_paid_cfg = LeadLagMakerConfig::for_target(VenueId::GateFutures, sym);
    maker_paid_cfg.min_half_spread_bps = 0.25; // Even if misconfigured low, fee floor must hold.
    let mut maker_paid = CrossVenueLeadLagMaker::new(maker_paid_cfg);
    let mut paid_intents = Vec::new();
    for (seq, (v, t)) in [
        (VenueId::BinanceFutures, 10 * MS),
        (VenueId::BybitLinear, 11 * MS),
        (VenueId::GateFutures, 12 * MS),
    ]
    .into_iter()
    .enumerate()
    {
        maker_paid.on_event(
            &bbo_event(v, sym, seq as u64 + 1, t, 99.9975, 20.0, 100.0025, 20.0),
            &mut paid_intents,
        );
    }
    let bid_paid = paid_intents
        .iter()
        .find(|i| i.side == Side::Bid)
        .expect("paid maker quotes bid");
    let ask_paid = paid_intents
        .iter()
        .find(|i| i.side == Side::Ask)
        .expect("paid maker quotes ask");
    let paid_half_spread_bps =
        ((ask_paid.price.raw() - bid_paid.price.raw()) as f64 / (2.0 * px(100.0) as f64))
            * 10_000.0;
    assert!(
        paid_half_spread_bps >= 2.45,
        "2bp maker-fee venue must never quote below maker_fee + min_edge (~2.5bp), got {paid_half_spread_bps:.2}bp"
    );

    // Part C: Wide 15 bps altcoin book (99.925 / 100.075) -> captures wide spread while improving BBO.
    let mut maker_wide =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::Lighter, sym));
    let mut wide_intents = Vec::new();
    maker_wide.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut wide_intents,
    );
    maker_wide.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut wide_intents,
    );
    maker_wide.on_event(
        &bbo_event(VenueId::Lighter, sym, 3, 12 * MS, 99.925, 20.0, 100.075, 20.0),
        &mut wide_intents,
    );
    let bid_wide = wide_intents
        .iter()
        .find(|i| i.side == Side::Bid)
        .expect("wide maker quotes bid");
    let ask_wide = wide_intents
        .iter()
        .find(|i| i.side == Side::Ask)
        .expect("wide maker quotes ask");
    let wide_full_spread_bps =
        ((ask_wide.price.raw() - bid_wide.price.raw()) as f64 / (px(100.0) as f64)) * 10_000.0;
    assert!(
        wide_full_spread_bps >= 11.0,
        "15bp altcoin book must capture wide spread (>= 11bp), got {wide_full_spread_bps:.2}bp"
    );
    assert!(
        bid_wide.price.raw() > px(99.925) && ask_wide.price.raw() < px(100.075),
        "wide altcoin quotes should slightly improve BBO (99.925/100.075), got {}/{}",
        bid_wide.price,
        ask_wide.price
    );
}

#[test]
fn maker_pauses_and_pulls_quotes_on_target_wire_lag_or_high_dispersion() {
    let sym = SymbolId(0);

    // Part A: Target excess wire lag > 100ms (Paradex-style lag spike) cancels resting quotes & pauses.
    let target = VenueId::Paradex;
    let mut maker = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(target, sym));
    let mut intents = Vec::new();
    maker.on_event(
        &bbo_event_with_lag(VenueId::BinanceFutures, sym, 1, 10 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    maker.on_event(
        &bbo_event_with_lag(VenueId::BybitLinear, sym, 2, 11 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    maker.on_event(
        &bbo_event_with_lag(target, sym, 3, 12 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    let bid_cid = intents
        .iter()
        .find(|i| i.side == Side::Bid && i.qty.raw() > 0)
        .expect("initial bid")
        .client_order_id;
    let ask_cid = intents
        .iter()
        .find(|i| i.side == Side::Ask && i.qty.raw() > 0)
        .expect("initial ask")
        .client_order_id;

    // Target venue suddenly reports +150ms excess wire lag (> 100ms ceiling).
    intents.clear();
    maker.on_event(
        &bbo_event_with_lag(target, sym, 4, 200 * MS, 150 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    assert!(
        intents.iter().any(|i| i.client_order_id == bid_cid && i.price.raw() == 0 && i.qty.raw() == 0),
        "must cancel resting bid on >100ms target wire lag, got {intents:?}"
    );
    assert!(
        intents.iter().any(|i| i.client_order_id == ask_cid && i.price.raw() == 0 && i.qty.raw() == 0),
        "must cancel resting ask on >100ms target wire lag, got {intents:?}"
    );

    // Acknowledge both cancels, then verify maker stays paused while lag persists.
    for cid in [bid_cid, ask_cid] {
        maker.on_execution_report(&ExecutionReport {
            client_order_id: cid,
            exchange_order_id: None,
            venue: target,
            symbol: sym,
            status: OrderStatus::Canceled,
            filled_qty: Qty::ZERO,
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: None,
            ts_wall_ns: ORIGIN_WALL_NS + (205 * MS) as i64,
        });
    }
    intents.clear();
    maker.on_event(
        &bbo_event_with_lag(target, sym, 5, 300 * MS, 150 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "maker must NOT post new quotes while target wire lag > 100ms, got {intents:?}"
    );

    // Recovery back to 0ms excess lag -> maker resumes quoting.
    maker.on_event(
        &bbo_event_with_lag(target, sym, 6, 400 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    assert!(
        intents.iter().any(|i| i.side == Side::Bid && i.qty.raw() > 0)
            && intents.iter().any(|i| i.side == Side::Ask && i.qty.raw() > 0),
        "maker must resume quoting once target wire lag recovers, got {intents:?}"
    );

    // Part B: Extreme cross-venue dispersion (> 15 bps) cancels resting quotes & pauses.
    let mut maker_disp =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::GateFutures, sym));
    let mut disp_intents = Vec::new();
    let leaders = [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::CoinbaseSpot,
    ];
    let mut seq = 1u64;
    for (idx, v) in leaders
        .into_iter()
        .chain(std::iter::once(VenueId::GateFutures))
        .enumerate()
    {
        maker_disp.on_event(
            &bbo_event(v, sym, seq, (10 + idx as u64) * MS, 99.99, 20.0, 100.01, 20.0),
            &mut disp_intents,
        );
        seq += 1;
    }
    let disp_bid_cid = disp_intents
        .iter()
        .find(|i| i.side == Side::Bid && i.qty.raw() > 0)
        .expect("calm bid")
        .client_order_id;
    let disp_ask_cid = disp_intents
        .iter()
        .find(|i| i.side == Side::Ask && i.qty.raw() > 0)
        .expect("calm ask")
        .client_order_id;

    // Split leaders wildly (+30bp vs -30bp) -> weighted MAD dispersion >> 15 bps.
    disp_intents.clear();
    let shocked = [
        (VenueId::BinanceFutures, 100.30),
        (VenueId::BybitLinear, 100.30),
        (VenueId::OkxSwap, 99.70),
        (VenueId::CoinbaseSpot, 99.70),
    ];
    for (idx, (v, mid)) in shocked.into_iter().enumerate() {
        maker_disp.on_event(
            &bbo_event(
                v,
                sym,
                seq,
                (100 + idx as u64) * MS,
                mid - 0.01,
                20.0,
                mid + 0.01,
                20.0,
            ),
            &mut disp_intents,
        );
        seq += 1;
    }
    assert!(
        disp_intents
            .iter()
            .any(|i| i.client_order_id == disp_bid_cid && i.price.raw() == 0 && i.qty.raw() == 0)
            && disp_intents
                .iter()
                .any(|i| i.client_order_id == disp_ask_cid && i.price.raw() == 0 && i.qty.raw() == 0),
        "high cross-venue dispersion (>15bp) must cancel both resting quotes, got {disp_intents:?}"
    );
}

#[test]
fn maker_preemptively_cancels_on_adverse_flow_and_lead_signal_before_fair_crosses_bid() {
    let sym = SymbolId(0);

    // Part A: Adverse local order-book imbalance + sell trade flow cancels resting bid while
    // fair_mid (100.00) is still strictly above the resting bid (~99.9925).
    let target = VenueId::Lighter;
    let mut maker = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(target, sym));
    let mut intents = Vec::new();
    maker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.9975, 20.0, 100.0025, 20.0),
        &mut intents,
    );
    maker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.9975, 20.0, 100.0025, 20.0),
        &mut intents,
    );
    maker.on_event(
        &bbo_event(target, sym, 3, 12 * MS, 99.9975, 20.0, 100.0025, 20.0),
        &mut intents,
    );
    let bid_intent = intents
        .iter()
        .find(|i| i.side == Side::Bid && i.qty.raw() > 0)
        .cloned()
        .expect("resting bid");
    let ask_intent = intents
        .iter()
        .find(|i| i.side == Side::Ask && i.qty.raw() > 0)
        .cloned()
        .expect("resting ask");
    assert!(bid_intent.price.raw() < px(100.0));

    // Heavy bearish OBI (-0.98) + aggressive sell trade while mid stays at 100.00 (> bid!).
    intents.clear();
    maker.on_event(
        &bbo_event(target, sym, 4, 20 * MS, 99.9975, 0.5, 100.0025, 50.0),
        &mut intents,
    );
    maker.on_event(
        &trade_event(target, sym, 5, 21 * MS, 99.9975, 25.0, Side::Ask),
        &mut intents,
    );
    assert!(
        intents
            .iter()
            .any(|i| i.client_order_id == bid_intent.client_order_id && i.price.raw() == 0),
        "adverse OBI + sell flow must pre-emptively cancel bid BEFORE fair crosses it, got {intents:?}"
    );
    assert!(
        !intents
            .iter()
            .any(|i| i.client_order_id == ask_intent.client_order_id && i.price.raw() == 0),
        "bearish flow must NOT cancel the non-vulnerable ask side, got {intents:?}"
    );

    // Part B: Trained cross-venue lead_signal_bps pre-emptively cancels bid when leader breaks
    // down before consensus fair_mid crosses the resting bid.
    let mut maker_rls =
        CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(VenueId::GateFutures, sym));
    let mut seq = 1u64;
    let mut t_ms = 100u64;
    let mut mid = 100.0_f64;
    let mut tmp = Vec::new();

    // Warm up 22 alternating lead-lag episodes (Binance leads Bybit, Okx, Gate by 260ms)
    // so FairValueEstimator's online RLS matures >= 16 samples and learns Binance's lead weight.
    let mut live_bid: Option<OrderIntent> = None;
    let ack_and_track = |maker: &mut CrossVenueLeadLagMaker,
                             intents: &mut Vec<OrderIntent>,
                             live_bid: &mut Option<OrderIntent>,
                             ts_ms: u64| {
        for intent in intents.drain(..) {
            if intent.price.raw() == 0 && intent.qty.raw() == 0 {
                if live_bid
                    .as_ref()
                    .is_some_and(|b| b.client_order_id == intent.client_order_id)
                {
                    *live_bid = None;
                }
                maker.on_execution_report(&ExecutionReport {
                    client_order_id: intent.client_order_id,
                    exchange_order_id: None,
                    venue: VenueId::GateFutures,
                    symbol: sym,
                    status: OrderStatus::Canceled,
                    filled_qty: Qty::ZERO,
                    avg_fill_price: None,
                    fee_e8: 0,
                    reject_reason: None,
                    ts_wall_ns: ORIGIN_WALL_NS + (ts_ms * MS) as i64,
                });
            } else if intent.side == Side::Bid {
                *live_bid = Some(intent);
            }
        }
    };

    for ep in 0..22 {
        let step = if ep % 2 == 0 { 0.08 } else { -0.08 };
        let next_mid = mid + step;
        // Aligned baseline
        for v in [
            VenueId::BinanceFutures,
            VenueId::BybitLinear,
            VenueId::OkxSwap,
            VenueId::GateFutures,
        ] {
            maker_rls.on_event(
                &bbo_event(v, sym, seq, t_ms * MS, mid - 0.01, 20.0, mid + 0.01, 20.0),
                &mut tmp,
            );
            seq += 1;
            t_ms += 1;
            ack_and_track(&mut maker_rls, &mut tmp, &mut live_bid, t_ms);
        }
        // Binance moves first
        t_ms += 10;
        maker_rls.on_event(
            &bbo_event(
                VenueId::BinanceFutures,
                sym,
                seq,
                t_ms * MS,
                next_mid - 0.01,
                20.0,
                next_mid + 0.01,
                20.0,
            ),
            &mut tmp,
        );
        seq += 1;
        ack_and_track(&mut maker_rls, &mut tmp, &mut live_bid, t_ms);
        // Others catch up 260ms later (> 250ms RLS horizon)
        t_ms += 260;
        for v in [VenueId::BybitLinear, VenueId::OkxSwap, VenueId::GateFutures] {
            maker_rls.on_event(
                &bbo_event(
                    v,
                    sym,
                    seq,
                    t_ms * MS,
                    next_mid - 0.01,
                    20.0,
                    next_mid + 0.01,
                    20.0,
                ),
                &mut tmp,
            );
            seq += 1;
            t_ms += 1;
            ack_and_track(&mut maker_rls, &mut tmp, &mut live_bid, t_ms);
        }
        mid = next_mid;
        t_ms += 300;
    }

    // Settle in calm aligned market at `mid` (all 4 venues aligned) so a fresh bid is resting.
    for _ in 0..2 {
        t_ms += 100;
        for v in [
            VenueId::BinanceFutures,
            VenueId::BybitLinear,
            VenueId::OkxSwap,
            VenueId::GateFutures,
        ] {
            maker_rls.on_event(
                &bbo_event(v, sym, seq, t_ms * MS, mid - 0.01, 20.0, mid + 0.01, 20.0),
                &mut tmp,
            );
            seq += 1;
            t_ms += 1;
            ack_and_track(&mut maker_rls, &mut tmp, &mut live_bid, t_ms);
        }
    }
    let resting_bid = live_bid.expect("maker must hold a live resting bid after RLS warmup");
    assert!(
        resting_bid.price.raw() < px(mid - 0.02),
        "resting bid should sit below calm mid ({mid}), got {}",
        resting_bid.price
    );
    tmp.clear();

    // Now Binance breaks down -4 bps while Bybit, Okx, Gate remain at `mid`.
    // Consensus stays near `mid` (above resting bid ~mid - 2.75bp), yet adverse lead_signal
    // must trigger a pre-emptive cancel before fair crosses the resting bid.
    t_ms += 10;
    let drop_mid = mid * (1.0 - 4.0e-4);
    maker_rls.on_event(
        &bbo_event(
            VenueId::BinanceFutures,
            sym,
            seq,
            t_ms * MS,
            drop_mid - 0.01,
            20.0,
            drop_mid + 0.01,
            20.0,
        ),
        &mut tmp,
    );
    assert!(
        tmp.iter()
            .any(|i| i.client_order_id == resting_bid.client_order_id && i.price.raw() == 0),
        "trained negative lead_signal_bps must pre-emptively cancel bid before fair crosses it, got {tmp:?}"
    );
}

#[test]
fn taker_rejects_wide_spread_and_lagged_traps_and_exits_passively_before_timeout() {
    let sym = SymbolId(0);

    // Part A: Paradex-style wide-spread trap (8bp spread, only 3.1bp apparent edge) -> REJECT!
    let mut taker_paradex =
        CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(VenueId::Paradex, sym));
    let mut intents = Vec::new();
    taker_paradex.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_paradex.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_paradex.on_event(
        &bbo_event(VenueId::Paradex, sym, 3, 12 * MS, 99.96, 20.0, 100.04, 20.0), // 8bp spread
        &mut intents,
    );
    // Leaders move +7.1bp to 100.071 -> only 3.1bp above target_ask (100.04), far below true round-trip cost.
    taker_paradex.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.061, 20.0, 100.081, 20.0),
        &mut intents,
    );
    taker_paradex.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.061, 20.0, 100.081, 20.0),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "taker must reject 3.1bp edge on 8bp spread Paradex-style trap, got {intents:?}"
    );

    // Part B: Extreme target spread (> 25 bps) rejected even on 0-fee Lighter with huge apparent edge.
    let mut taker_wide =
        CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(VenueId::Lighter, sym));
    taker_wide.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_wide.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_wide.on_event(
        &bbo_event(VenueId::Lighter, sym, 3, 12 * MS, 99.85, 20.0, 100.15, 20.0), // 30bp spread!
        &mut intents,
    );
    taker_wide.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.49, 20.0, 100.51, 20.0),
        &mut intents,
    );
    taker_wide.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.49, 20.0, 100.51, 20.0),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "taker must reject entries when target_spread_bps > 25bp, got {intents:?}"
    );

    // Part C: Lagged target (> 50ms excess wire lag) and < 3 fresh venues are both rejected.
    let mut taker_lag =
        CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(VenueId::Lighter, sym));
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::BinanceFutures, sym, 1, 10 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::Lighter, sym, 2, 11 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    // Only 2 fresh venues -> must reject even on +25bp jump!
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::BinanceFutures, sym, 3, 20 * MS, 0, 100.24, 20.0, 100.26, 20.0),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "taker must reject entries when fresh_venue_count < 3, got {intents:?}"
    );
    // Add 3rd venue, but spike target wire lag to +80ms (> 50ms ceiling) -> must STILL reject!
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::BybitLinear, sym, 4, 21 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::Lighter, sym, 5, 30 * MS, 80 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut intents,
    );
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::BinanceFutures, sym, 6, 40 * MS, 0, 100.24, 20.0, 100.26, 20.0),
        &mut intents,
    );
    taker_lag.on_event(
        &bbo_event_with_lag(VenueId::BybitLinear, sym, 7, 41 * MS, 0, 100.24, 20.0, 100.26, 20.0),
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "taker must reject entries when target excess wire lag > 50ms, got {intents:?}"
    );

    // Part D: Passive PostOnly exit before max_hold_ns timeout, then clean cancel -> IOC fallback on timeout.
    let mut cfg = LeadLagTakerConfig::for_target(VenueId::Lighter, sym);
    cfg.max_hold_ns = 1_000 * MS; // 1s hold timeout
    let mut taker = CrossVenueLeadLagTaker::new(cfg);
    let mut out = Vec::new();
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::Lighter, sym, 3, 12 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    // Leaders jump +20bp -> IOC buy entry fires!
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.19, 20.0, 100.21, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.19, 20.0, 100.21, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let entry = out[0].clone();
    assert_eq!(entry.side, Side::Bid);
    assert_eq!(entry.tif, TimeInForce::Ioc);
    assert!(!entry.reduce_only);

    // Simulate full fill at 100.01.
    taker.on_execution_report(&ExecutionReport {
        client_order_id: entry.client_order_id,
        exchange_order_id: None,
        venue: VenueId::Lighter,
        symbol: sym,
        status: OrderStatus::Filled,
        filled_qty: entry.qty,
        avg_fill_price: Some(Price(px(100.01))),
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: ORIGIN_WALL_NS + (22 * MS) as i64,
    });

    // Target catches up to 100.19 / 100.21 well before max_hold_ns -> MUST emit PostOnly passive exit!
    out.clear();
    taker.on_event(
        &bbo_event(VenueId::Lighter, sym, 6, 100 * MS, 100.19, 20.0, 100.21, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1, "expected single passive exit intent, got {out:?}");
    let passive_exit = out[0].clone();
    assert_eq!(passive_exit.side, Side::Ask);
    assert_eq!(passive_exit.tif, TimeInForce::PostOnly);
    assert!(passive_exit.reduce_only);
    assert!(
        passive_exit.price.raw() > px(100.19),
        "passive exit ask must rest strictly above target_bid (100.19), got {}",
        passive_exit.price
    );

    // Acknowledge resting PostOnly exit.
    taker.on_execution_report(&ExecutionReport {
        client_order_id: passive_exit.client_order_id,
        exchange_order_id: None,
        venue: VenueId::Lighter,
        symbol: sym,
        status: OrderStatus::New,
        filled_qty: Qty::ZERO,
        avg_fill_price: None,
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: ORIGIN_WALL_NS + (101 * MS) as i64,
    });

    // Advance past max_hold_ns (1s) -> MUST cancel passive exit FIRST (no simultaneous IOC!).
    out.clear();
    taker.on_event(
        &bbo_event(VenueId::Lighter, sym, 7, 1_100 * MS, 100.19, 20.0, 100.21, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1, "timeout must cancel passive exit first, got {out:?}");
    assert_eq!(out[0].client_order_id, passive_exit.client_order_id);
    assert_eq!(out[0].price.raw(), 0);
    assert_eq!(out[0].qty.raw(), 0);

    // Deliver terminal Canceled report -> next tick emits reduce-only IOC flatten!
    taker.on_execution_report(&ExecutionReport {
        client_order_id: passive_exit.client_order_id,
        exchange_order_id: None,
        venue: VenueId::Lighter,
        symbol: sym,
        status: OrderStatus::Canceled,
        filled_qty: Qty::ZERO,
        avg_fill_price: None,
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: ORIGIN_WALL_NS + (1_102 * MS) as i64,
    });
    out.clear();
    taker.on_event(
        &bbo_event(VenueId::Lighter, sym, 8, 1_105 * MS, 100.19, 20.0, 100.21, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1, "expected IOC flatten after cancel completes, got {out:?}");
    assert_eq!(out[0].side, Side::Ask);
    assert_eq!(out[0].tif, TimeInForce::Ioc);
    assert!(out[0].reduce_only);
}

#[test]
fn taker_caps_entry_limit_px_below_fair_mid_to_prevent_transit_slippage() {
    let sym = SymbolId(0);
    let target = VenueId::GateFutures;

    // 1. Direct intent check: BUY entry limit_px must stay tightly capped near target_ask (<= +0.5bp),
    //    never sweeping all the way up to zero-edge fair_mid (+30bp).
    let mut taker = CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(target, sym));
    let mut out = Vec::new();
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(target, sym, 3, 12 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    // Leaders jump +30bp to 100.30 while target ask stays at 100.01.
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.29, 20.0, 100.31, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.29, 20.0, 100.31, 20.0),
        &mut out,
    );
    let buy = out
        .iter()
        .find(|i| i.side == Side::Bid && i.tif == TimeInForce::Ioc)
        .expect("expected IOC buy entry");
    let max_allowed_buy = px(100.01 * (1.0 + 0.5e-4)) + 1;
    assert!(
        buy.price.raw() >= px(100.01) && buy.price.raw() <= max_allowed_buy,
        "BUY entry limit_px must be tightly capped near target_ask (100.01..+0.5bp), got {}",
        buy.price
    );
    assert!(
        buy.price.raw() < px(100.20),
        "BUY entry limit_px must never sweep toward zero-edge fair_mid (100.30), got {}",
        buy.price
    );

    // 2. Symmetric SELL entry check: leaders drop -30bp to 99.70 while target bid stays at 99.99.
    let mut taker_sell = CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(target, sym));
    let mut sell_out = Vec::new();
    taker_sell.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut sell_out,
    );
    taker_sell.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut sell_out,
    );
    taker_sell.on_event(
        &bbo_event(target, sym, 3, 12 * MS, 99.99, 20.0, 100.01, 20.0),
        &mut sell_out,
    );
    taker_sell.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 99.69, 20.0, 99.71, 20.0),
        &mut sell_out,
    );
    taker_sell.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 99.69, 20.0, 99.71, 20.0),
        &mut sell_out,
    );
    let sell = sell_out
        .iter()
        .find(|i| i.side == Side::Ask && i.tif == TimeInForce::Ioc)
        .expect("expected IOC sell entry");
    let min_allowed_sell = px(99.99 * (1.0 - 0.5e-4)) - 1;
    assert!(
        sell.price.raw() <= px(99.99) && sell.price.raw() >= min_allowed_sell,
        "SELL entry limit_px must be tightly capped near target_bid (99.99..-0.5bp), got {}",
        sell.price
    );
    assert!(
        sell.price.raw() > px(99.80),
        "SELL entry limit_px must never sweep toward zero-edge fair_mid (99.70), got {}",
        sell.price
    );

    // 3. End-to-end replay check: if someone else takes target_ask during 20ms transit so target
    //    reprices to 100.28/100.30 before our IOC arrives, tight limit_px produces 0 adverse fills!
    let race_tape = vec![
        bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.99, 20.0, 100.01, 20.0),
        bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.99, 20.0, 100.01, 20.0),
        bbo_event(target, sym, 3, 12 * MS, 99.99, 20.0, 100.01, 20.0),
        bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.29, 20.0, 100.31, 20.0),
        bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.29, 20.0, 100.31, 20.0),
        // Target reprices at 30ms BEFORE our 20ms-latency IOC arrives at 41ms!
        bbo_event(target, sym, 6, 30 * MS, 100.28, 20.0, 100.30, 20.0),
        bbo_event(target, sym, 7, 100 * MS, 100.28, 20.0, 100.30, 20.0),
    ];
    let cfg = ReplayConfig {
        target_venue: target,
        latency: LatencyModel::fixed(20 * MS, 20 * MS),
        ..ReplayConfig::default()
    };
    let mut race_taker = CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(target, sym));
    let rep = ReplayEngine::new(cfg)
        .run_events(&race_tape, &mut race_taker)
        .expect("transit race replay");
    assert_eq!(rep.stats.intents_emitted, 1);
    assert_eq!(
        rep.fills.len(),
        0,
        "tightly capped entry limit_px must expire unfilled instead of eating zero-edge transit fill at 100.30"
    );
}

#[test]
fn mean_reversion_fade_gates_lagged_or_wide_books_and_uses_passive_exit_before_timeout() {
    let sym = SymbolId(0);
    let target = VenueId::GateFutures; // taker_bps = 5.0 -> 2x taker = 10bp

    // 1. Rejects spike that does not cover spread + 2*taker_fee + uncertainty, and rejects lagged target.
    let mut fade = MeanReversionFade::new(MeanReversionFadeConfig::for_target(target, sym));
    let mut out = Vec::new();
    fade.on_event(
        &bbo_event_with_lag(VenueId::BinanceFutures, sym, 1, 10 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    fade.on_event(
        &bbo_event_with_lag(VenueId::BybitLinear, sym, 2, 11 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    fade.on_event(
        &bbo_event_with_lag(target, sym, 3, 12 * MS, 0, 99.99, 20.0, 100.01, 20.0),
        &mut out,
    );
    // Modest +11bp spike on GateFutures (fails 2*5bp taker + 2bp spread + uncertainty + buffer) -> REJECT!
    fade.on_event(
        &bbo_event_with_lag(target, sym, 4, 30 * MS, 0, 100.11, 20.0, 100.13, 20.0),
        &mut out,
    );
    assert!(out.is_empty(), "must reject spike below spread + 2*taker_fee, got {out:?}");

    // Huge +30bp spike, but with +80ms excess wire lag (> 50ms ceiling) -> REJECT!
    fade.on_event(
        &bbo_event_with_lag(target, sym, 5, 50 * MS, 80 * MS, 100.30, 20.0, 100.32, 20.0),
        &mut out,
    );
    assert!(out.is_empty(), "must reject lagged target spike (>50ms), got {out:?}");

    // Healthy +30bp spike -> fires tightly capped IOC sell, then rests passive PostOnly buy exit!
    fade.on_event(
        &bbo_event_with_lag(target, sym, 6, 70 * MS, 0, 100.30, 20.0, 100.32, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let entry = out[0].clone();
    assert_eq!(entry.side, Side::Ask);
    assert_eq!(entry.tif, TimeInForce::Ioc);
    assert!(
        entry.price.raw() >= px(100.30 * (1.0 - 0.5e-4)) - 1 && entry.price.raw() <= px(100.30),
        "fade SELL entry limit_px must be tightly capped near target_bid, got {}",
        entry.price
    );

    fade.on_execution_report(&ExecutionReport {
        client_order_id: entry.client_order_id,
        exchange_order_id: None,
        venue: target,
        symbol: sym,
        status: OrderStatus::Filled,
        filled_qty: entry.qty,
        avg_fill_price: Some(Price(px(100.30))),
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: ORIGIN_WALL_NS + (71 * MS) as i64,
    });

    out.clear();
    fade.on_event(
        &bbo_event_with_lag(target, sym, 7, 100 * MS, 0, 100.20, 20.0, 100.22, 20.0),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].side, Side::Bid);
    assert_eq!(out[0].tif, TimeInForce::PostOnly);
    assert!(out[0].reduce_only);
}

#[test]
fn unacked_cancel_and_ioc_watchdog_prevent_forced_flatten_deadlock() {
    let sym = SymbolId(0);
    let target = VenueId::Lighter;
    let mut cfg = LeadLagTakerConfig::for_target(target, sym);
    cfg.max_hold_ns = 1_000 * MS;
    cfg.cooldown_ns = 10 * MS;
    let mut taker = CrossVenueLeadLagTaker::new(cfg);
    let mut out = Vec::new();

    // Seed aligned books across 3 venues, then trigger IOC buy entry.
    for (seq, (v, t)) in [
        (VenueId::BinanceFutures, 10 * MS),
        (VenueId::BybitLinear, 11 * MS),
        (target, 12 * MS),
    ]
    .into_iter()
    .enumerate()
    {
        taker.on_event(
            &bbo_event(v, sym, seq as u64 + 1, t, 99.995, 20.0, 100.005, 20.0),
            &mut out,
        );
    }
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 4, 20 * MS, 100.12, 20.0, 100.13, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 5, 21 * MS, 100.12, 20.0, 100.13, 20.0),
        &mut out,
    );
    let entry = out.pop().expect("taker entry IOC");
    assert_eq!(entry.tif, TimeInForce::Ioc);

    // Part A: If the entry IOC report is NEVER delivered, watchdog clears `in_flight_ioc` after 2s
    // while keeping the order tracked in bookkeeper so any late fill still updates position!
    out.clear();
    // Refresh leaders + target at 2,100ms (> 2s IOC watchdog timeout) so fresh venues remain valid.
    taker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 6, 2_100 * MS, 100.12, 20.0, 100.13, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 7, 2_101 * MS, 100.12, 20.0, 100.13, 20.0),
        &mut out,
    );
    taker.on_event(
        &bbo_event(target, sym, 8, 2_102 * MS, 99.995, 20.0, 100.005, 20.0),
        &mut out,
    );
    assert!(
        taker.ioc_timeouts() >= 1,
        "dropped IOC submit report must trip watchdog instead of deadlocking forever"
    );
    // Verify a late fill on the timed-out first IOC is STILL tracked (not silently dropped!).
    taker.on_execution_report(&ExecutionReport {
        client_order_id: entry.client_order_id,
        exchange_order_id: None,
        venue: target,
        symbol: sym,
        status: OrderStatus::Filled,
        filled_qty: entry.qty,
        avg_fill_price: Some(Price(px(100.005))),
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: ORIGIN_WALL_NS + (2_103 * MS) as i64,
    });
    // Cancel any second entry order emitted on recovery so we cleanly test Part B passive exit.
    for intent in out.drain(..) {
        taker.on_execution_report(&ExecutionReport {
            client_order_id: intent.client_order_id,
            exchange_order_id: None,
            venue: target,
            symbol: sym,
            status: OrderStatus::Rejected,
            filled_qty: Qty(0),
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: Some("test cleanup".to_string()),
            ts_wall_ns: ORIGIN_WALL_NS + (2_104 * MS) as i64,
        });
    }

    // Part B: Position from the late fill triggers a passive PostOnly exit; then hit max_hold_ns
    // timeout (1s) and drop ALL cancel acknowledgments -> must retry cancel & escalate to IOC!
    out.clear();
    taker.on_event(
        &bbo_event(target, sym, 9, 2_150 * MS, 100.08, 20.0, 100.10, 20.0),
        &mut out,
    );
    assert_eq!(
        out.len(),
        1,
        "late fill on timed-out IOC must update position and spawn passive PostOnly exit"
    );
    assert_eq!(out[0].tif, TimeInForce::PostOnly);

    // Exceed max_hold_ns (1s) at 3,200ms, 3,500ms, 3,800ms WITHOUT ever acknowledging the cancel.
    let mut saw_forced_ioc = false;
    for (k, ts) in [3_200 * MS, 3_500 * MS, 3_800 * MS].into_iter().enumerate() {
        out.clear();
        taker.on_event(
            &bbo_event(target, sym, 10 + k as u64, ts, 100.08, 20.0, 100.10, 20.0),
            &mut out,
        );
        if out.iter().any(|i| i.tif == TimeInForce::Ioc && i.reduce_only) {
            saw_forced_ioc = true;
        }
    }
    assert!(
        taker.cancel_retries() >= 2 && saw_forced_ioc,
        "unacked cancel must retry and escalate to reduce-only IOC flatten; retries={}, saw_ioc={saw_forced_ioc}",
        taker.cancel_retries()
    );
}

#[test]
fn maker_enforces_paid_fee_cap_under_skew_and_pulls_quotes_on_silent_target() {
    let sym = SymbolId(0);
    let target = VenueId::GateFutures; // 2.0 bps maker fee
    let mut maker = CrossVenueLeadLagMaker::new(LeadLagMakerConfig::for_target(target, sym));
    let mut out = Vec::new();

    // Seed balanced books across 3 venues so fair_mid and biases anchor cleanly at 100.00.
    maker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 1, 10 * MS, 99.995, 20.0, 100.005, 20.0),
        &mut out,
    );
    maker.on_event(
        &bbo_event(VenueId::BybitLinear, sym, 2, 11 * MS, 99.995, 20.0, 100.005, 20.0),
        &mut out,
    );
    maker.on_event(
        &bbo_event(target, sym, 3, 12 * MS, 99.995, 20.0, 100.005, 20.0),
        &mut out,
    );
    // Cancel initial quotes cleanly so the next quote is placed under extreme bullish OBI + TFI.
    for intent in out.drain(..) {
        maker.on_execution_report(&ExecutionReport {
            client_order_id: intent.client_order_id,
            exchange_order_id: None,
            venue: target,
            symbol: sym,
            status: OrderStatus::Canceled,
            filled_qty: Qty(0),
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: None,
            ts_wall_ns: ORIGIN_WALL_NS + (13 * MS) as i64,
        });
    }
    // Now flip GateFutures to extreme bullish OBI (500 vs 1) + heavy buy trade after cooldown.
    maker.on_event(
        &bbo_event(target, sym, 4, 80 * MS, 99.995, 500.0, 100.005, 1.0),
        &mut out,
    );
    maker.on_event(
        &trade_event(target, sym, 5, 85 * MS, 100.005, 100.0, Side::Bid),
        &mut out,
    );
    let bid = out
        .iter()
        .find(|i| i.side == Side::Bid && i.tif == TimeInForce::PostOnly)
        .expect("maker posts bid");
    let bid_dist_bps = ((px(100.0) - bid.price.raw()) as f64 / px(100.0) as f64) * 10_000.0;
    let expected_min_bps = target.default_retail_fees().maker_bps.max(0.0) + 0.70;
    assert!(
        bid_dist_bps >= expected_min_bps,
        "paid-fee maker bid must NEVER be pushed inside maker_fee + min_edge ({expected_min_bps:.2} bps) by OBI skew; got {bid_dist_bps:.2} bps"
    );

    // Now silence target feed for >5.5s while leaders keep ticking -> maker must cancel resting quotes!
    out.clear();
    maker.on_event(
        &bbo_event(VenueId::BinanceFutures, sym, 6, 5_600 * MS, 99.995, 20.0, 100.005, 20.0),
        &mut out,
    );
    assert!(
        out.iter().any(|i| i.price.raw() == 0 && i.qty.raw() == 0),
        "silent/disconnected target feed (>5s) must pull resting maker quotes, got {out:?}"
    );
}

#[test]
fn taker_blocks_entries_on_structural_funding_basis_decoupling() {
    let sym = SymbolId(0);
    let target = VenueId::GateFutures;
    let mut taker = CrossVenueLeadLagTaker::new(LeadLagTakerConfig::for_target(target, sym));
    let mut out = Vec::new();

    // Target trades at +150 bps structural funding basis vs Binance/Bybit (like ZETA-USDT).
    for step in 0..5u64 {
        let t = (10 + step * 50) * MS;
        taker.on_event(
            &bbo_event(VenueId::BinanceFutures, sym, step * 3 + 1, t, 99.99, 20.0, 100.01, 20.0),
            &mut out,
        );
        taker.on_event(
            &bbo_event(VenueId::BybitLinear, sym, step * 3 + 2, t + MS, 99.99, 20.0, 100.01, 20.0),
            &mut out,
        );
        taker.on_event(
            &bbo_event(target, sym, step * 3 + 3, t + 2 * MS, 101.49, 20.0, 101.51, 20.0),
            &mut out,
        );
    }
    assert!(
        out.is_empty(),
        "structural +150 bps funding basis decoupling must NOT trigger taker IOC spam, got {out:?}"
    );
}

// ---------------------------------------------------------------------------
// 11. End-to-end offline stacked-signal seam: SignalMiner -> SignalModelArtifact -> Replay
// ---------------------------------------------------------------------------

#[test]
fn end_to_end_signal_mine_to_artifact_to_sim_exchange_replay_is_deterministic_and_fail_closed() {
    use mm_pricing::{
        ExportProvenanceContext, SignalMiner, SignalMinerConfig, SignalModelArtifact,
        SignalModelError,
    };
    use mm_replay::{InstrumentConfig, StrategyBuildConfig, StrategyKind, build_strategy_with_config};

    let sym = SymbolId(0);
    let target = VenueId::GateFutures;
    let leader = VenueId::BinanceFutures;

    // Build a deterministic 90s multi-venue tape where BinanceFutures leads GateFutures by 250ms
    // plus active aggressive trade prints so both maker & taker strategies get fills.
    let base_wall_ns: i64 = 1_796_800_000_000_000_000;
    let step_ns: i64 = 250 * MS as i64;
    let steps: usize = 360;
    let mut tape: Vec<NormalizedEvent> = Vec::with_capacity(steps * 4);
    let mut leader_mids: Vec<f64> = Vec::with_capacity(steps);
    let mut mid = 100.0_f64;
    for i in 0..steps {
        let delta_bps: f64 = match i % 16 {
            0..=3 => 3.0,
            4..=7 => -2.5,
            8..=11 => 3.5,
            _ => -3.0,
        };
        mid *= 1.0 + delta_bps * 1e-4;
        leader_mids.push(mid);
    }

    for (seq, i) in (1u64..).zip(0..steps) {
        let wall_ns = base_wall_ns + (i as i64) * step_ns;
        let mono_ns = 10_000 * MS + (i as u64) * (step_ns as u64);
        let l_mid = leader_mids[i];
        let g_mid = if i >= 1 { leader_mids[i - 1] } else { leader_mids[0] };
        let obi_shift: f64 = if l_mid > g_mid { 6.0 } else { -6.0 };

        // Leader BBO
        tape.push(NormalizedEvent {
            venue: leader,
            symbol: sym,
            seq,
            timings: EventTimings::from_wire(mono_ns, wall_ns, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(l_mid - 0.005),
                bid_qty: qty(20.0),
                ask_px: px(l_mid + 0.005),
                ask_qty: qty(20.0),
            },
        });
        // Target BBO (lagged by 1 step = 250ms, 4 bps wide)
        tape.push(NormalizedEvent {
            venue: target,
            symbol: sym,
            seq,
            timings: EventTimings::from_wire(mono_ns + 2 * MS, wall_ns + 2 * MS as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(g_mid - 0.02),
                bid_qty: qty((12.0 + obi_shift).max(1.0)),
                ask_px: px(g_mid + 0.02),
                ask_qty: qty((12.0 - obi_shift).max(1.0)),
            },
        });
        // Target crossing trades on both sides so resting PostOnly quotes get realistic fills
        let trade_side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
        let trade_px = if trade_side == Side::Bid {
            g_mid + 0.06
        } else {
            g_mid - 0.06
        };
        tape.push(NormalizedEvent {
            venue: target,
            symbol: sym,
            seq: seq + 10_000,
            timings: EventTimings::from_wire(mono_ns + 10 * MS, wall_ns + 10 * MS as i64, 0),
            payload: MarketEvent::Trade {
                price: px(trade_px),
                qty: qty(5.0),
                aggressor_side: trade_side,
                trade_id: seq,
            },
        });
    }

    // 1. Train SignalMiner strictly on Train/Val of the first half (zero lookahead into eval slice).
    let train_cut = tape.len() / 2;
    let mut miner_cfg = SignalMinerConfig::new(target, sym);
    miner_cfg.sample_ms = 250;
    miner_cfg.horizons_ms = vec![250, 500];
    miner_cfg.embargo_ms = Some(1_000);
    miner_cfg.ledger_trials = 5;
    let mut miner = SignalMiner::new(miner_cfg).expect("valid miner cfg");
    for ev in &tape[..train_cut] {
        miner.on_event(ev);
    }
    let mut mine_report = miner.finalize().expect("signal-mine report");
    mine_report.symbol_name = Some("BTC-USDT".to_string());
    assert!(mine_report.verdict.deflated_sharpe.is_some());

    // 2. Write SignalModelArtifact JSON to disk and reload it.
    let tmp_dir = std::env::temp_dir().join(format!("mm_stacked_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create temp dir");
    let model_path = tmp_dir.join("model.json");
    let artifact = SignalModelArtifact::from_report(
        &mine_report,
        ExportProvenanceContext {
            git_sha: Some("e2etest".to_string()),
            dataset_index_sha256: Some("e2edigest".to_string()),
            regime_gates: None,
        },
    )
    .expect("build artifact");
    artifact.write_json_file(&model_path).expect("write artifact JSON");
    let loaded = SignalModelArtifact::from_json_file(&model_path).expect("reload artifact JSON");
    assert_eq!(artifact.schema_version, loaded.schema_version);
    assert_eq!(artifact.target_venue, loaded.target_venue);
    assert_eq!(artifact.symbol, loaded.symbol);
    assert_eq!(artifact.primary_horizon_ms, loaded.primary_horizon_ms);
    assert_eq!(artifact.features.len(), loaded.features.len());
    for (a, b) in artifact.features.iter().zip(loaded.features.iter()) {
        assert_eq!(a.name, b.name);
        assert!((a.mean - b.mean).abs() < 1e-12);
        assert!((a.std - b.std).abs() < 1e-12);
        assert!((a.weight - b.weight).abs() < 1e-12);
    }

    // 3. Fail-closed checks on StrategyFactory seam:
    assert!(matches!(
        StrategyFactory::build_strategy("stacked-signal-maker", target, sym, InstrumentSpec::default()),
        Err(ReplayError::ModelRequired(_))
    ));
    assert!(matches!(
        StrategyFactory::build_strategy("stacked-signal-taker", target, sym, InstrumentSpec::default()),
        Err(ReplayError::ModelRequired(_))
    ));
    assert!(matches!(
        build_strategy_with_config(
            "stacked-signal-maker",
            VenueId::BybitLinear,
            sym,
            StrategyBuildConfig {
                instrument: InstrumentSpec::default(),
                signal_model: Some(loaded.clone()),
            }
        ),
        Err(ReplayError::SignalModel(SignalModelError::VenueMismatch { .. }))
    ));

    // 4. Replay on the strictly out-of-sample second half of the tape and verify deterministic
    //    fills, reports, and instrument compliance!
    let spec = InstrumentSpec {
        tick_e8: px(0.01),
        lot_e8: qty(0.01),
        min_notional_e8: px(5.0),
    };
    let replay_cfg = ReplayConfig {
        target_venue: target,
        latency: LatencyModel::fixed(5 * MS, 5 * MS),
        instruments: InstrumentConfig::uniform(spec),
        ..ReplayConfig::default()
    };
    let engine = ReplayEngine::try_new(replay_cfg).expect("replay engine");

    let run_once = |kind: StrategyKind| {
        let mut strat = StrategyFactory::build_strategy_from_kind(
            kind,
            target,
            sym,
            StrategyBuildConfig {
                instrument: spec,
                signal_model: Some(loaded.clone()),
            },
        )
        .expect("build stacked strategy");
        engine
            .run_events(&tape[train_cut..], strat.as_mut())
            .expect("replay stacked strategy")
    };

    let rep_maker_1 = run_once(StrategyKind::StackedSignalMaker);
    let rep_maker_2 = run_once(StrategyKind::StackedSignalMaker);
    assert_eq!(rep_maker_1.strategy_name, "stacked-signal-maker");
    assert_eq!(
        rep_maker_1, rep_maker_2,
        "stacked-signal-maker replay must be bit-for-bit deterministic"
    );
    assert!(
        !rep_maker_1.fills.is_empty(),
        "stacked-signal-maker should produce fills on OOS tape, intents={}",
        rep_maker_1.stats.intents_emitted
    );
    assert_eq!(rep_maker_1.stats.sim.orders_rejected_instrument, 0);

    let rep_taker_1 = run_once(StrategyKind::StackedSignalTaker);
    let rep_taker_2 = run_once(StrategyKind::StackedSignalTaker);
    assert_eq!(rep_taker_1.strategy_name, "stacked-signal-taker");
    assert_eq!(
        rep_taker_1, rep_taker_2,
        "stacked-signal-taker replay must be bit-for-bit deterministic"
    );
    assert_eq!(rep_taker_1.stats.sim.orders_rejected_instrument, 0);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn stacked_strategies_gate_fail_closed_on_missing_funding_features() {
    use mm_pricing::{
        EnsembleKind, ModelFeatureSpec, ModelProvenance, RequiredStreams,
        SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig, SignalModelArtifact,
    };
    use mm_replay::{
        StackedSignalMaker, StackedSignalMakerConfig, StackedSignalTaker, StackedSignalTakerConfig,
    };

    let sym = SymbolId(0);
    let target = VenueId::GateFutures;
    let artifact = SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: target,
        symbol: "BTC-USDT".to_string(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 0.5,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features: vec![ModelFeatureSpec {
            name: "funding_rate_bps".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 10.0,
        }],
        feature_config: SignalFeatureConfig::for_target(target),
        required_streams: RequiredStreams { funding: true },
        regime_gates: None,
        provenance: ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: None,
            deflated_sharpe: None,
            psr_prob: None,
            ledger_trials: 1,
            train_samples: 100,
            val_samples: 50,
            test_samples: 50,
        },
    };

    let mut maker =
        StackedSignalMaker::try_new(StackedSignalMakerConfig::for_target(target, sym), &artifact)
            .expect("build stacked maker");
    let mut taker =
        StackedSignalTaker::try_new(StackedSignalTakerConfig::for_target(target, sym), &artifact)
            .expect("build stacked taker");

    let t0 = 10_000 * MS;
    let bbo = NormalizedEvent {
        venue: target,
        symbol: sym,
        seq: 1,
        timings: EventTimings::from_wire(t0, t0 as i64, 0),
        payload: MarketEvent::Bbo {
            bid_px: px(99.98),
            bid_qty: qty(10.0),
            ask_px: px(100.02),
            ask_qty: qty(10.0),
        },
    };

    // Without MarkFunding: both strategies MUST refuse to emit any orders and increment
    // `missing_feature_blocks` + `missing_feature_terms_total`.
    let mut maker_intents = Vec::new();
    let mut taker_intents = Vec::new();
    maker.on_event(&bbo, &mut maker_intents);
    taker.on_event(&bbo, &mut taker_intents);
    assert!(maker_intents.is_empty(), "maker must not quote with missing funding feature");
    assert!(taker_intents.is_empty(), "taker must not enter with missing funding feature");
    assert_eq!(maker.missing_feature_blocks(), 1);
    assert_eq!(maker.missing_feature_terms_total(), 1);
    assert_eq!(taker.missing_feature_blocks(), 1);
    assert_eq!(taker.missing_feature_terms_total(), 1);

    // Once valid MarkFunding arrives (+2.5 bps -> +25 bps predicted return), both unblock cleanly!
    let mf = NormalizedEvent {
        venue: target,
        symbol: sym,
        seq: 2,
        timings: EventTimings::from_wire(t0 + 50 * MS, (t0 + 50 * MS) as i64, 0),
        payload: MarketEvent::MarkFunding {
            mark_px: px(100.02),
            index_px: px(100.00),
            funding_rate_e8: 25_000, // +2.5 bps
            next_funding_ts_ns: (t0 as i64) + 3_600_000_000_000,
        },
    };
    maker.on_event(&mf, &mut maker_intents);
    taker.on_event(&mf, &mut taker_intents);
    assert!(
        !maker_intents.is_empty(),
        "maker should resume quoting once required MarkFunding arrives"
    );
    assert!(
        !taker_intents.is_empty(),
        "taker should fire IOC entry once required MarkFunding arrives"
    );
    assert_eq!(maker.missing_feature_blocks(), 1);
    assert_eq!(taker.missing_feature_blocks(), 1);
}

#[test]
fn stacked_signal_maker_anchors_to_target_mid_without_double_counting_leader_fv() {
    use mm_pricing::{
        EnsembleKind, ModelFeatureSpec, ModelProvenance, RequiredStreams,
        SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig, SignalModelArtifact,
    };
    use mm_replay::{StackedSignalMaker, StackedSignalMakerConfig};

    let sym = SymbolId(0);
    let target = VenueId::GateFutures;
    let leader = VenueId::BinanceFutures;

    // Model uses a leader feature (`basis_demeaned_binance_futures`) with zero weight (predicts
    // 0.0 bps target move!) so any shift away from `target_mid` proves double-counting of `fv`.
    let artifact = SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: target,
        symbol: "BTC-USDT".to_string(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 1.0,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features: vec![ModelFeatureSpec {
            name: "basis_demeaned_binance_futures".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.0,
        }],
        feature_config: SignalFeatureConfig::for_target(target),
        required_streams: RequiredStreams { funding: false },
        regime_gates: None,
        provenance: ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: None,
            deflated_sharpe: None,
            psr_prob: None,
            ledger_trials: 1,
            train_samples: 100,
            val_samples: 50,
            test_samples: 50,
        },
    };

    let mut cfg = StackedSignalMakerConfig::for_target(target, sym);
    cfg.maker.min_half_spread_bps = 4.0;
    let mut maker = StackedSignalMaker::try_new(cfg, &artifact).expect("build stacked maker");

    let t0 = 10_000 * MS;
    let mut intents = Vec::new();
    // Seed both venues at 100.00 so basis initializes to 0.
    maker.on_event(
        &NormalizedEvent {
            venue: target,
            symbol: sym,
            seq: 1,
            timings: EventTimings::from_wire(t0, t0 as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(99.98),
                bid_qty: qty(10.0),
                ask_px: px(100.02),
                ask_qty: qty(10.0),
            },
        },
        &mut intents,
    );
    maker.on_event(
        &NormalizedEvent {
            venue: leader,
            symbol: sym,
            seq: 1,
            timings: EventTimings::from_wire(t0 + MS, (t0 + MS) as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(99.99),
                bid_qty: qty(10.0),
                ask_px: px(100.01),
                ask_qty: qty(10.0),
            },
        },
        &mut intents,
    );

    // Now move leader up +15 bps to 100.15 while target stays at 100.00 (quoting FV jumps ~+13 bps,
    // while model predicts 0 bps move). Reset fresh maker on that state to inspect quoted mid.
    let mut maker2 = StackedSignalMaker::try_new(cfg, &artifact).expect("build stacked maker 2");
    intents.clear();
    maker2.on_event(
        &NormalizedEvent {
            venue: target,
            symbol: sym,
            seq: 1,
            timings: EventTimings::from_wire(t0, t0 as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(99.98),
                bid_qty: qty(10.0),
                ask_px: px(100.02),
                ask_qty: qty(10.0),
            },
        },
        &mut intents,
    );
    // Leader jumps +15 bps -> quoting FV jumps well above 100.10, while target_mid = 100.00.
    maker2.on_event(
        &NormalizedEvent {
            venue: leader,
            symbol: sym,
            seq: 2,
            timings: EventTimings::from_wire(t0 + 2 * MS, (t0 + 2 * MS) as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(100.14),
                bid_qty: qty(10.0),
                ask_px: px(100.16),
                ask_qty: qty(10.0),
            },
        },
        &mut intents,
    );

    let bid_intent = intents
        .iter()
        .find(|i| i.side == Side::Bid && i.qty.raw() > 0)
        .expect("maker emitted bid");
    let ask_intent = intents
        .iter()
        .find(|i| i.side == Side::Ask && i.qty.raw() > 0)
        .expect("maker emitted ask");
    let quote_mid_e8 = (bid_intent.price.raw() + ask_intent.price.raw()) / 2;
    let quote_mid = quote_mid_e8 as f64 / SCALE as f64;
    // Anchored to target_mid (100.00), NOT quoting fair_mid (~100.13)!
    assert!(
        (quote_mid - 100.00).abs() < 0.02,
        "with 0-bps model prediction, maker quote mid must stay anchored near target_mid 100.00, got {quote_mid}"
    );
}

#[test]
fn stacked_signal_taker_derives_default_hold_horizon_from_model_primary_horizon_ms() {
    use mm_core::{OrderStatus, TimeInForce};
    use mm_pricing::{
        EnsembleKind, ModelFeatureSpec, ModelProvenance, RequiredStreams,
        SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig, SignalModelArtifact,
    };
    use mm_replay::{StackedSignalTaker, StackedSignalTakerConfig};

    let sym = SymbolId(0);
    let target = VenueId::GateFutures;

    let make_artifact = |horizon_ms: u64| SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: target,
        symbol: "BTC-USDT".to_string(),
        primary_horizon_ms: horizon_ms,
        sample_ms: 100,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 0.5,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features: vec![ModelFeatureSpec {
            name: "obi_l1".to_string(),
            mean: 0.0,
            std: 0.5,
            weight: 20.0,
        }],
        feature_config: SignalFeatureConfig::for_target(target),
        required_streams: RequiredStreams { funding: false },
        regime_gates: None,
        provenance: ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: None,
            deflated_sharpe: None,
            psr_prob: None,
            ledger_trials: 1,
            train_samples: 100,
            val_samples: 50,
            test_samples: 50,
        },
    };

    let art_200ms = make_artifact(200);
    let art_15s = make_artifact(15_000);

    let mut taker_200ms =
        StackedSignalTaker::try_new(StackedSignalTakerConfig::for_target(target, sym), &art_200ms)
            .expect("build 200ms taker");
    let taker_15s =
        StackedSignalTaker::try_new(StackedSignalTakerConfig::for_target(target, sym), &art_15s)
            .expect("build 15s taker");

    assert_eq!(taker_200ms.effective_max_hold_ns(), 200 * MS);
    assert_eq!(taker_15s.effective_max_hold_ns(), 15_000 * MS);

    // Behavioral check: open a position at t0, then advance 250ms (well below old hardcoded 5s!)
    // and verify the 200ms-horizon taker emits a reduce-only IOC flatten at 250ms!
    let t0 = 10_000 * MS;
    let mut intents = Vec::new();
    taker_200ms.on_event(
        &NormalizedEvent {
            venue: target,
            symbol: sym,
            seq: 1,
            timings: EventTimings::from_wire(t0, t0 as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(99.99),
                bid_qty: qty(18.0),
                ask_px: px(100.01),
                ask_qty: qty(2.0),
            },
        },
        &mut intents,
    );
    let entry = intents
        .iter()
        .find(|i| i.tif == TimeInForce::Ioc && !i.reduce_only)
        .expect("200ms taker should enter long IOC");
    // Simulate immediate full fill at t0.
    taker_200ms.on_execution_report(&mm_core::ExecutionReport {
        client_order_id: entry.client_order_id,
        exchange_order_id: None,
        venue: target,
        symbol: sym,
        status: OrderStatus::Filled,
        filled_qty: entry.qty,
        avg_fill_price: Some(Price(px(100.01))),
        fee_e8: 0,
        reject_reason: None,
        ts_wall_ns: t0 as i64,
    });

    // At t0 + 250ms (> 200ms model horizon, << 5_000ms legacy default), feed neutral BBO and
    // verify the strategy triggers forced reduce-only IOC flatten!
    intents.clear();
    taker_200ms.on_event(
        &NormalizedEvent {
            venue: target,
            symbol: sym,
            seq: 2,
            timings: EventTimings::from_wire(t0 + 250 * MS, (t0 + 250 * MS) as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(99.99),
                bid_qty: qty(10.0),
                ask_px: px(100.01),
                ask_qty: qty(10.0),
            },
        },
        &mut intents,
    );
    assert!(
        intents
            .iter()
            .any(|i| i.tif == TimeInForce::Ioc && i.reduce_only && i.side == Side::Ask),
        "200ms-horizon taker must flatten via reduce-only IOC at 250ms, got intents={intents:?}"
    );
}



