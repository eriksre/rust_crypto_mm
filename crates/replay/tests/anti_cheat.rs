//! Anti-cheat invariants of the execution simulator and promotion gate: a strategy must not be
//! able to earn backtest PnL from fills a real venue would never give it.

use mm_core::{
    BookLevel, ClientOrderId, EventTimings, ExecutionReport, Fill, MarketEvent, NormalizedEvent,
    OrderIntent, OrderStatus, Price, Qty, SCALE, Side, Strategy, SymbolId, TimeInForce, VenueId,
};
use mm_metrics::{MarkoutConfig, PromotionVerdict, StressConfig};
use mm_replay::{
    CalibrationSide, FillModel, InstrumentConfig, InstrumentSpec, LatencyModel, ReplayConfig,
    ReplayEngine, SimConfig, SimExchange, SimOutputs, StrategyFactory, WalkForwardOutcome,
    calibrate_events,
};

const ORIGIN_WALL_NS: i64 = 1_750_000_000_000_000_000;
const MS: u64 = 1_000_000;
const VENUE: VenueId = VenueId::GateFutures;
const SYM: SymbolId = SymbolId(0);

fn e8(v: f64) -> i64 {
    (v * SCALE as f64).round() as i64
}

fn timings(mono_ns: u64) -> EventTimings {
    let wall_ns = ORIGIN_WALL_NS + mono_ns as i64;
    EventTimings {
        exchange_ts_ns: wall_ns,
        wire_recv_mono_ns: mono_ns,
        wire_recv_wall_ns: wall_ns,
        parsed_mono_ns: mono_ns,
        deduped_mono_ns: mono_ns,
        winner_conn_id: 0,
    }
}

fn wall(mono_ns: u64) -> i64 {
    ORIGIN_WALL_NS + mono_ns as i64
}

fn bbo(seq: u64, mono_ns: u64, bid: f64, bid_qty: f64, ask: f64, ask_qty: f64) -> NormalizedEvent {
    NormalizedEvent {
        venue: VENUE,
        symbol: SYM,
        seq,
        timings: timings(mono_ns),
        payload: MarketEvent::Bbo {
            bid_px: e8(bid),
            bid_qty: e8(bid_qty),
            ask_px: e8(ask),
            ask_qty: e8(ask_qty),
        },
    }
}

fn snapshot(seq: u64, mono_ns: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> NormalizedEvent {
    let lv = |l: &[(f64, f64)]| {
        l.iter()
            .map(|&(p, q)| BookLevel::new(e8(p), e8(q)))
            .collect()
    };
    NormalizedEvent {
        venue: VENUE,
        symbol: SYM,
        seq,
        timings: timings(mono_ns),
        payload: MarketEvent::BookSnapshot {
            bids: lv(bids),
            asks: lv(asks),
        },
    }
}

fn trade(seq: u64, mono_ns: u64, price: f64, size: f64, aggressor: Side) -> NormalizedEvent {
    NormalizedEvent {
        venue: VENUE,
        symbol: SYM,
        seq,
        timings: timings(mono_ns),
        payload: MarketEvent::Trade {
            price: e8(price),
            qty: e8(size),
            aggressor_side: aggressor,
            trade_id: seq,
        },
    }
}

fn order(cid: u64, side: Side, price: f64, qty: f64, tif: TimeInForce) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VENUE,
        symbol: SYM,
        side,
        price: Price(e8(price)),
        qty: Qty(e8(qty)),
        tif,
        reduce_only: false,
        created_mono_ns: 0,
    }
}

fn sim(fill_model: FillModel, instruments: InstrumentConfig) -> SimExchange {
    SimExchange::try_new(SimConfig {
        fill_model,
        queue_capture_ratio: 0.5,
        latency: LatencyModel::fixed(MS, MS),
        instruments,
        ..SimConfig::default()
    })
    .expect("valid sim config")
}

/// Submits `intent` at `mono_ns` and delivers it after the 1ms submit latency.
fn submit_and_arrive(sim: &mut SimExchange, intent: OrderIntent, mono_ns: u64) -> SimOutputs {
    let mut out = sim.submit_order(intent, mono_ns, wall(mono_ns));
    out.extend(sim.advance_to(mono_ns + MS, wall(mono_ns + MS)));
    out
}

fn filled_qty(fills: &[Fill]) -> i64 {
    fills.iter().map(|f| f.qty.raw()).sum()
}

// ---------------------------------------------------------------------------
// Instrument filters
// ---------------------------------------------------------------------------

#[test]
fn orders_off_the_tick_or_lot_grid_or_below_min_notional_are_rejected() {
    let spec = InstrumentSpec {
        tick_e8: e8(0.01),
        lot_e8: e8(0.001),
        min_notional_e8: e8(5.0),
    };
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::uniform(spec));
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));

    let expect_reject = |out: &SimOutputs, reason: &str| {
        assert_eq!(out.reports.len(), 1, "{out:?}");
        let r = &out.reports[0];
        assert_eq!(r.status, OrderStatus::Rejected);
        let msg = r.reject_reason.as_deref().unwrap_or_default();
        assert!(msg.contains(reason), "expected '{reason}' in '{msg}'");
    };

    // The old strategy exploit: one 1e-8 increment above the best bid.
    let mut penny = order(1, Side::Bid, 99.99, 1.0, TimeInForce::PostOnly);
    penny.price = Price(e8(99.99) + 1);
    expect_reject(&ex.submit_order(penny, 20 * MS, wall(20 * MS)), "tick size");
    expect_reject(
        &ex.submit_order(
            order(2, Side::Bid, 99.98, 1.0005, TimeInForce::PostOnly),
            20 * MS,
            wall(20 * MS),
        ),
        "lot size",
    );
    // 0.04 * 99.98 = $3.99 < $5 minimum notional.
    expect_reject(
        &ex.submit_order(
            order(3, Side::Bid, 99.98, 0.04, TimeInForce::PostOnly),
            20 * MS,
            wall(20 * MS),
        ),
        "minimum notional",
    );
    assert_eq!(ex.stats().orders_rejected_instrument, 3);
    assert_eq!(
        ex.pending_action_count(),
        0,
        "rejected orders never reach the venue"
    );

    // Reduce-only dust can still flatten an open position (venues exempt it from the notional
    // minimum).
    let entry = submit_and_arrive(
        &mut ex,
        order(4, Side::Bid, 100.01, 0.1, TimeInForce::Ioc),
        25 * MS,
    );
    assert_eq!(filled_qty(&entry.fills), e8(0.1));
    let dust_exit = reduce_only(order(5, Side::Ask, 100.02, 0.04, TimeInForce::PostOnly));
    let legal = order(6, Side::Bid, 99.98, 1.0, TimeInForce::PostOnly);
    for (i, o) in [dust_exit, legal].into_iter().enumerate() {
        let out = submit_and_arrive(&mut ex, o, (30 + i as u64) * MS);
        assert_eq!(out.reports.len(), 1, "{out:?}");
        assert_eq!(out.reports[0].status, OrderStatus::New);
    }
    assert_eq!(ex.stats().orders_rejected_instrument, 3);
}

// ---------------------------------------------------------------------------
// Reduce-only
// ---------------------------------------------------------------------------

fn reduce_only(mut intent: OrderIntent) -> OrderIntent {
    intent.reduce_only = true;
    intent
}

fn position(ex: &SimExchange) -> i128 {
    ex.risk_guard()
        .ledger()
        .position(VENUE, SYM)
        .map_or(0, |p| p.qty_e8)
}

fn expect_reduce_only_reject(out: &SimOutputs) {
    assert_eq!(out.reports.len(), 1, "{out:?}");
    assert_eq!(out.reports[0].status, OrderStatus::Rejected);
    let msg = out.reports[0].reject_reason.as_deref().unwrap_or_default();
    assert!(msg.contains("reduce-only"), "{msg}");
    assert!(out.fills.is_empty());
}

#[test]
fn reduce_only_orders_must_shrink_the_position_without_flipping_it() {
    let spec = InstrumentSpec {
        tick_e8: e8(0.01),
        lot_e8: e8(0.001),
        min_notional_e8: e8(5.0),
    };
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::uniform(spec));
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));

    // Flat: reduce-only cannot open a position, and so cannot smuggle dust past min notional.
    for (cid, side) in [(1, Side::Ask), (2, Side::Bid)] {
        let out = ex.submit_order(
            reduce_only(order(cid, side, 100.00, 0.04, TimeInForce::Ioc)),
            20 * MS,
            wall(20 * MS),
        );
        expect_reduce_only_reject(&out);
    }
    assert_eq!(
        ex.pending_action_count(),
        0,
        "rejected before reaching the venue"
    );

    // Long 0.1.
    submit_and_arrive(
        &mut ex,
        order(3, Side::Bid, 100.01, 0.1, TimeInForce::Ioc),
        30 * MS,
    );
    assert_eq!(position(&ex), e8(0.1) as i128);

    // Same side (would increase) and larger than the position (would flip) are rejected.
    for (cid, side, qty) in [(4, Side::Bid, 0.04), (5, Side::Ask, 0.2)] {
        let out = ex.submit_order(
            reduce_only(order(cid, side, 100.01, qty, TimeInForce::Ioc)),
            40 * MS,
            wall(40 * MS),
        );
        expect_reduce_only_reject(&out);
    }

    // Resting reduce-only asks already claim part of the position.
    let out = submit_and_arrive(
        &mut ex,
        reduce_only(order(6, Side::Ask, 100.05, 0.06, TimeInForce::PostOnly)),
        50 * MS,
    );
    assert_eq!(out.reports[0].status, OrderStatus::New);
    let out = ex.submit_order(
        reduce_only(order(7, Side::Ask, 100.05, 0.05, TimeInForce::PostOnly)),
        60 * MS,
        wall(60 * MS),
    );
    expect_reduce_only_reject(&out);
    let out = submit_and_arrive(
        &mut ex,
        reduce_only(order(8, Side::Ask, 100.06, 0.04, TimeInForce::PostOnly)),
        70 * MS,
    );
    assert_eq!(
        out.reports[0].status,
        OrderStatus::New,
        "0.06 + 0.04 = position"
    );
    assert_eq!(ex.stats().orders_rejected_reduce_only, 5);
    assert_eq!(ex.stats().orders_rejected_instrument, 0);
}

#[test]
fn reduce_only_is_rechecked_when_the_order_reaches_the_venue() {
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));
    submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.01, 0.1, TimeInForce::Ioc),
        20 * MS,
    );

    // Both accepted on submit against the 0.1 long; the plain sell arrives first and flattens.
    let plain = ex.submit_order(
        order(2, Side::Ask, 99.99, 0.1, TimeInForce::Ioc),
        30 * MS,
        wall(30 * MS),
    );
    let exit = ex.submit_order(
        reduce_only(order(3, Side::Ask, 99.99, 0.1, TimeInForce::Ioc)),
        30 * MS,
        wall(30 * MS),
    );
    assert!(plain.reports.is_empty() && exit.reports.is_empty());
    let arrived = ex.advance_to(31 * MS, wall(31 * MS));

    assert_eq!(
        filled_qty(&arrived.fills),
        e8(0.1),
        "only the plain sell fills"
    );
    let exit_report = arrived
        .reports
        .iter()
        .find(|r| r.client_order_id == ClientOrderId(3))
        .expect("exit report");
    assert_eq!(exit_report.status, OrderStatus::Rejected);
    assert_eq!(exit_report.ts_wall_ns, wall(31 * MS));
    assert_eq!(position(&ex), 0, "never flipped short");
}

#[test]
fn a_resting_reduce_only_order_is_cancelled_once_other_fills_close_its_position() {
    let mut ex = sim(FillModel::Touch, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));
    submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.01, 0.1, TimeInForce::Ioc),
        20 * MS,
    );
    let out = submit_and_arrive(
        &mut ex,
        reduce_only(order(2, Side::Ask, 100.05, 0.1, TimeInForce::PostOnly)),
        30 * MS,
    );
    assert_eq!(out.reports[0].status, OrderStatus::New);
    // A plain sell closes the long while the reduce-only exit still rests.
    submit_and_arrive(
        &mut ex,
        order(3, Side::Ask, 99.99, 0.1, TimeInForce::Ioc),
        40 * MS,
    );
    assert_eq!(position(&ex), 0);

    // The market trades through the exit's price: it must not open a short.
    let out = ex.on_market_event(&trade(2, 50 * MS, 100.07, 1.0, Side::Bid));
    assert!(out.fills.is_empty(), "{:?}", out.fills);
    assert_eq!(out.reports.len(), 1, "{out:?}");
    assert_eq!(out.reports[0].client_order_id, ClientOrderId(2));
    assert_eq!(out.reports[0].status, OrderStatus::Canceled);
    assert_eq!(ex.active_order_count(), 0);
    assert_eq!(ex.stats().reduce_only_orders_cancelled, 1);
    assert_eq!(position(&ex), 0);
}

#[test]
fn a_reduce_only_order_whose_partial_fill_closes_its_position_is_cancelled_in_the_same_step() {
    let mut ex = sim(FillModel::Touch, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));
    submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.01, 0.1, TimeInForce::Ioc),
        20 * MS,
    );
    let out = submit_and_arrive(
        &mut ex,
        reduce_only(order(2, Side::Ask, 100.05, 0.1, TimeInForce::PostOnly)),
        30 * MS,
    );
    assert_eq!(out.reports[0].status, OrderStatus::New);
    // A plain sell takes 0.06 off the long: the resting exit can only reduce the 0.04 left.
    submit_and_arrive(
        &mut ex,
        order(3, Side::Ask, 99.99, 0.06, TimeInForce::Ioc),
        40 * MS,
    );
    assert_eq!(position(&ex), e8(0.04) as i128);

    // The market trades through the exit: it fills the 0.04, which closes the position, so its
    // 0.06 remainder can never reduce anything and is cancelled at once instead of resting.
    let out = ex.on_market_event(&trade(2, 50 * MS, 100.07, 1.0, Side::Bid));
    assert_eq!(filled_qty(&out.fills), e8(0.04));
    assert_eq!(position(&ex), 0);
    let reports: Vec<_> = out
        .reports
        .iter()
        .map(|r| (r.client_order_id, r.status, r.filled_qty))
        .collect();
    assert_eq!(
        reports,
        vec![
            (
                ClientOrderId(2),
                OrderStatus::PartiallyFilled,
                Qty(e8(0.04))
            ),
            (ClientOrderId(2), OrderStatus::Canceled, Qty(e8(0.04))),
        ]
    );
    assert_eq!(ex.active_order_count(), 0);
    assert_eq!(ex.stats().reduce_only_orders_cancelled, 1);
}

#[test]
fn baseline_strategies_only_submit_legal_tick_and_lot_orders() {
    // Coarse BTC-like grid: $0.01 tick, 0.001 lot. The tape's prices are all on the grid, so any
    // rejection means a strategy computed an off-grid price or size itself.
    let spec = InstrumentSpec {
        tick_e8: e8(0.01),
        lot_e8: e8(0.001),
        min_notional_e8: e8(5.0),
    };
    let tape = lead_lag_tape(12);
    let cfg = ReplayConfig {
        target_venue: VENUE,
        latency: LatencyModel::fixed(MS, MS),
        instruments: InstrumentConfig::uniform(spec),
        ..ReplayConfig::default()
    };
    let engine = ReplayEngine::try_new(cfg).expect("valid replay config");

    let mut total_intents = 0;
    for name in ["lead-lag-maker", "lead-lag-taker"] {
        let mut strategy =
            StrategyFactory::build_strategy(name, VENUE, SYM, spec).expect("known strategy");
        let report = engine.run_events(&tape, strategy.as_mut()).expect("replay");
        total_intents += report.stats.intents_emitted;
        assert_eq!(
            report.stats.sim.orders_rejected_instrument, 0,
            "{name} submitted orders that violate the instrument filters"
        );
        assert!(
            !report.fills.is_empty(),
            "{name} should trade on the lead-lag tape"
        );
        for fill in &report.fills {
            assert_eq!(
                fill.price.raw() % spec.tick_e8,
                0,
                "{name} off-tick fill {fill:?}"
            );
            assert_eq!(
                fill.qty.raw() % spec.lot_e8,
                0,
                "{name} off-lot fill {fill:?}"
            );
        }
    }
    assert!(total_intents > 0);
}

// ---------------------------------------------------------------------------
// Aggressive sweeps deplete displayed liquidity
// ---------------------------------------------------------------------------

#[test]
fn repeated_ioc_sweeps_deplete_a_stale_level_until_the_market_refreshes_it() {
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 1.0));

    // Three 0.6 IOC buys against a 1.0 ask with no market update in between.
    let mut fills_per_order = Vec::new();
    for i in 0..3u64 {
        let out = submit_and_arrive(
            &mut ex,
            order(i + 1, Side::Bid, 100.01, 0.6, TimeInForce::Ioc),
            (20 + 2 * i) * MS,
        );
        fills_per_order.push(filled_qty(&out.fills));
    }
    assert_eq!(fills_per_order, vec![e8(0.6), e8(0.4), 0]);

    // The venue re-sends the same stale level: what we took is still gone.
    ex.on_market_event(&bbo(2, 40 * MS, 99.99, 5.0, 100.01, 1.0));
    let out = submit_and_arrive(
        &mut ex,
        order(4, Side::Bid, 100.01, 0.6, TimeInForce::Ioc),
        41 * MS,
    );
    assert_eq!(filled_qty(&out.fills), 0);
    assert_eq!(out.reports[0].status, OrderStatus::Expired);

    // A FOK cannot be satisfied from liquidity we already consumed either.
    let out = submit_and_arrive(
        &mut ex,
        order(5, Side::Bid, 100.01, 0.1, TimeInForce::Fok),
        43 * MS,
    );
    assert_eq!(filled_qty(&out.fills), 0);

    // The level grows to 1.5: only the 0.5 added above our 1.0 footprint is new liquidity.
    ex.on_market_event(&bbo(3, 50 * MS, 99.99, 5.0, 100.01, 1.5));
    let out = submit_and_arrive(
        &mut ex,
        order(6, Side::Bid, 100.01, 2.0, TimeInForce::Ioc),
        51 * MS,
    );
    assert_eq!(filled_qty(&out.fills), e8(0.5));

    // The ask moves away and comes back: a fresh 1.0 is available again.
    ex.on_market_event(&bbo(4, 60 * MS, 100.00, 5.0, 100.02, 1.0));
    ex.on_market_event(&bbo(5, 70 * MS, 99.99, 5.0, 100.01, 1.0));
    let out = submit_and_arrive(
        &mut ex,
        order(7, Side::Bid, 100.01, 2.0, TimeInForce::Ioc),
        71 * MS,
    );
    assert_eq!(filled_qty(&out.fills), e8(1.0));
}

#[test]
fn sweeps_walk_and_deplete_every_l2_level() {
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::default());
    ex.on_market_event(&snapshot(
        1,
        10 * MS,
        &[(99.99, 5.0)],
        &[(100.01, 1.0), (100.02, 2.0), (100.05, 9.0)],
    ));

    let first = submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.02, 2.5, TimeInForce::Ioc),
        20 * MS,
    );
    let levels: Vec<(i64, i64)> = first
        .fills
        .iter()
        .map(|f| (f.price.raw(), f.qty.raw()))
        .collect();
    assert_eq!(levels, vec![(e8(100.01), e8(1.0)), (e8(100.02), e8(1.5))]);

    let second = submit_and_arrive(
        &mut ex,
        order(2, Side::Bid, 100.02, 2.5, TimeInForce::Ioc),
        22 * MS,
    );
    let levels: Vec<(i64, i64)> = second
        .fills
        .iter()
        .map(|f| (f.price.raw(), f.qty.raw()))
        .collect();
    assert_eq!(
        levels,
        vec![(e8(100.02), e8(0.5))],
        "only 0.5 remained at 100.02"
    );
}

#[test]
fn a_fresher_same_price_bbo_shrinks_the_l2_top_for_sweeps_and_queue_ahead() {
    let mut ex = sim(FillModel::Touch, InstrumentConfig::default());
    ex.on_market_event(&snapshot(
        1,
        10 * MS,
        &[(99.99, 5.0), (99.98, 5.0)],
        &[(100.01, 5.0), (100.02, 5.0)],
    ));
    // The BBO stream reports the same top prices with less size left (MEXC Futures publishes
    // both streams).
    ex.on_market_event(&bbo(2, 11 * MS, 99.99, 1.0, 100.01, 1.0));

    // A sweep takes only the 1.0 still shown at 100.01, then walks to 100.02.
    let out = submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.01, 2.0, TimeInForce::Ioc),
        20 * MS,
    );
    assert_eq!(filled_qty(&out.fills), e8(1.0));

    // A bid joining 99.99 queues behind 1.0, not the stale 5.0: a 1.5 sell print reaches it.
    submit_and_arrive(
        &mut ex,
        order(2, Side::Bid, 99.99, 1.0, TimeInForce::PostOnly),
        30 * MS,
    );
    let out = ex.on_market_event(&trade(3, 40 * MS, 99.99, 1.5, Side::Ask));
    assert_eq!(filled_qty(&out.fills), e8(0.5));
}

#[test]
fn deleting_the_last_level_of_a_side_leaves_no_stale_quote_to_fill_against() {
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::default());
    ex.on_market_event(&snapshot(1, 10 * MS, &[(99.99, 5.0)], &[(100.01, 1.0)]));
    // The last ask level is pulled: there is no ask to buy from.
    ex.on_market_event(&NormalizedEvent {
        venue: VENUE,
        symbol: SYM,
        seq: 2,
        timings: timings(11 * MS),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: e8(100.01),
            qty: 0,
            is_last_in_batch: true,
        },
    });
    assert_eq!(ex.bbo(VENUE, SYM), None);
    let out = submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.05, 1.0, TimeInForce::Ioc),
        20 * MS,
    );
    assert_eq!(filled_qty(&out.fills), 0, "{:?}", out.fills);

    // A snapshot with an empty bid side clears the quote the same way.
    ex.on_market_event(&snapshot(3, 30 * MS, &[(99.99, 5.0)], &[(100.01, 1.0)]));
    assert!(ex.bbo(VENUE, SYM).is_some());
    ex.on_market_event(&snapshot(4, 31 * MS, &[], &[(100.01, 1.0)]));
    assert_eq!(ex.bbo(VENUE, SYM), None);
    let out = submit_and_arrive(
        &mut ex,
        order(2, Side::Ask, 99.90, 1.0, TimeInForce::Ioc),
        40 * MS,
    );
    assert_eq!(filled_qty(&out.fills), 0, "{:?}", out.fills);

    // A crossed book no longer matches the exchange: neither side is fillable.
    ex.on_market_event(&snapshot(5, 50 * MS, &[(100.03, 5.0)], &[(100.01, 1.0)]));
    assert_eq!(ex.bbo(VENUE, SYM), None);
    for (cid, side, px) in [(3, Side::Bid, 100.05), (4, Side::Ask, 99.90)] {
        let out = submit_and_arrive(
            &mut ex,
            order(cid, side, px, 1.0, TimeInForce::Ioc),
            (60 + 2 * cid) * MS,
        );
        assert_eq!(filled_qty(&out.fills), 0, "{side:?}: {:?}", out.fills);
    }
}

// ---------------------------------------------------------------------------
// Passive fills: FIFO queue-ahead and BBO re-fill dedup
// ---------------------------------------------------------------------------

#[test]
fn resting_order_waits_for_the_fifo_queue_ahead_before_filling() {
    let mut ex = sim(FillModel::Touch, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 2.0, 100.01, 5.0));
    // Joins the back of a 2.0 queue at the best bid.
    let out = submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 99.99, 1.0, TimeInForce::PostOnly),
        20 * MS,
    );
    assert_eq!(out.reports[0].status, OrderStatus::New);

    // Sellers hit 1.5 at our price: all of it goes to the queue ahead (0.5 left ahead).
    let out = ex.on_market_event(&trade(2, 30 * MS, 99.99, 1.5, Side::Ask));
    assert!(
        out.fills.is_empty(),
        "queue ahead not cleared yet: {:?}",
        out.fills
    );

    // A buyer printing at our price lifts an ask, it never reaches resting bids.
    let out = ex.on_market_event(&trade(3, 40 * MS, 99.99, 3.0, Side::Bid));
    assert!(
        out.fills.is_empty(),
        "same-side print must not fill: {:?}",
        out.fills
    );

    // The next 1.0 sell clears the remaining 0.5 ahead; the other 0.5 reaches us.
    let out = ex.on_market_event(&trade(4, 50 * MS, 99.99, 1.0, Side::Ask));
    assert_eq!(filled_qty(&out.fills), e8(0.5));
    assert!(
        out.fills
            .iter()
            .all(|f| f.is_maker && f.price == Price(e8(99.99)))
    );
}

#[test]
fn cancels_ahead_shrink_the_queue_ahead() {
    let mut ex = sim(FillModel::Touch, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 2.0, 100.01, 5.0));
    submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 99.99, 1.0, TimeInForce::PostOnly),
        20 * MS,
    );

    // The displayed bid shrinks from 2.0 to 0.3 without trading: orders ahead of us cancelled.
    ex.on_market_event(&bbo(2, 30 * MS, 99.99, 0.3, 100.01, 5.0));
    let out = ex.on_market_event(&trade(3, 40 * MS, 99.99, 1.0, Side::Ask));
    assert_eq!(
        filled_qty(&out.fills),
        e8(0.7),
        "1.0 print minus 0.3 still ahead"
    );
}

#[test]
fn repeated_identical_crossing_bbo_ticks_fill_a_resting_order_only_once() {
    let mut ex = sim(FillModel::Pessimistic, InstrumentConfig::default());
    ex.on_market_event(&bbo(1, 10 * MS, 99.99, 5.0, 100.01, 5.0));
    // Improves the best bid, so nothing rests ahead of it.
    submit_and_arrive(
        &mut ex,
        order(1, Side::Bid, 100.00, 5.0, TimeInForce::PostOnly),
        20 * MS,
    );

    // The ask drops through our bid with 1.0 displayed, then the same tick repeats 5 more times.
    let mut fills = Vec::new();
    for i in 0..6u64 {
        let out = ex.on_market_event(&bbo(2 + i, (30 + i) * MS, 99.97, 5.0, 99.98, 1.0));
        fills.extend(out.fills);
    }
    // queue_capture_ratio 0.5 of the 1.0 displayed, exactly once.
    assert_eq!(filled_qty(&fills), e8(0.5));
    assert_eq!(fills.len(), 1);

    // More size shows up at the same price: only the capture of the added size is new.
    let out = ex.on_market_event(&bbo(10, 50 * MS, 99.97, 5.0, 99.98, 3.0));
    assert_eq!(
        filled_qty(&out.fills),
        e8(1.0),
        "0.5 * 3.0 - 0.5 already taken"
    );
}

// ---------------------------------------------------------------------------
// Fail-closed walk-forward promotion gate
// ---------------------------------------------------------------------------

/// Emits a scripted intent when the event with the matching `seq` arrives.
struct Scripted {
    script: Vec<(u64, OrderIntent)>,
}

impl Strategy for Scripted {
    fn name(&self) -> &str {
        "scripted"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        out_intents.extend(
            self.script
                .iter()
                .filter(|(seq, _)| *seq == event.seq)
                .map(|(_, intent)| intent.clone()),
        );
    }

    fn on_execution_report(&mut self, _report: &ExecutionReport) {}
}

#[test]
fn promotion_rejects_when_the_walk_forward_holdout_could_not_run() {
    // Two profitable round trips in 400ms: every stress gate check is set to pass, but the
    // recording is far shorter than the 5 minute purge gap so no holdout can be formed.
    let tape = vec![
        bbo(1, 10 * MS, 99.99, 10.0, 100.01, 10.0),
        bbo(2, 100 * MS, 100.49, 10.0, 100.51, 10.0),
        bbo(3, 200 * MS, 99.99, 10.0, 100.01, 10.0),
        bbo(4, 300 * MS, 100.49, 10.0, 100.51, 10.0),
        bbo(5, 400 * MS, 100.49, 10.0, 100.51, 10.0),
    ];
    let script = vec![
        (1, order(1, Side::Bid, 100.01, 1.0, TimeInForce::Ioc)),
        (2, order(2, Side::Ask, 100.49, 1.0, TimeInForce::Ioc)),
        (3, order(3, Side::Bid, 100.01, 1.0, TimeInForce::Ioc)),
        (4, order(4, Side::Ask, 100.49, 1.0, TimeInForce::Ioc)),
    ];
    let permissive = StressConfig {
        fee_multiplier: 1.0,
        taker_fee_multiplier: None,
        min_fee_bps_floor: None,
        adverse_slippage_bps: 0.0,
        zero_rebates_under_stress: false,
        min_fills: 0,
        min_baseline_net_pnl_e8: 1,
        min_baseline_sharpe: -1e12,
        max_baseline_drawdown_pct: 100.0,
        min_baseline_profit_factor: 0.0,
        min_baseline_t_stat: -1e12,
        require_stressed_positive_pnl: false,
        min_stressed_sharpe: -1e12,
        max_stressed_drawdown_pct: 100.0,
    };
    let cfg = ReplayConfig {
        target_venue: VENUE,
        latency: LatencyModel::fixed(MS, MS),
        fee_schedule: Some(mm_core::FeeSchedule {
            maker_bps: 0.0,
            taker_bps: 0.0,
        }),
        stress_config: permissive,
        ..ReplayConfig::default()
    };

    let suite = ReplayEngine::try_new(cfg)
        .expect("valid config")
        .run_stress_suite(&tape, || {
            Box::new(Scripted {
                script: script.clone(),
            })
        })
        .expect("stress suite");

    assert_eq!(suite.baseline.fills.len(), 4, "{:?}", suite.baseline.fills);
    assert!(suite.baseline.final_total_pnl_e8 > 0);
    assert!(
        suite.stress_gate.verdict.is_pass(),
        "{:?}",
        suite.stress_gate.verdict
    );
    assert!(matches!(
        suite.baseline.walk_forward,
        WalkForwardOutcome::Skipped { .. }
    ));
    match &suite.verdict {
        PromotionVerdict::Reject(reasons) => {
            assert_eq!(reasons.len(), 1, "{reasons:?}");
            assert!(
                reasons[0].starts_with("walk-forward holdout unavailable"),
                "{reasons:?}"
            );
        }
        PromotionVerdict::Pass => panic!("promotion passed without an out-of-sample holdout"),
    }
}

// ---------------------------------------------------------------------------
// Shadow-vs-replay calibration diff
// ---------------------------------------------------------------------------

fn calib_fill(cid: u64, price: f64, mono_ns: u64) -> Fill {
    Fill {
        client_order_id: ClientOrderId(cid),
        exchange_order_id: None,
        venue: VENUE,
        symbol: SYM,
        side: Side::Bid,
        price: Price(e8(price)),
        qty: Qty(e8(1.0)),
        fee_e8: 0,
        is_maker: true,
        fill_wall_ns: wall(mono_ns),
    }
}

#[test]
fn calibration_reports_exact_markout_and_fill_rate_gaps() {
    // Mid 100.00 until the 1s horizon, then 100.10.
    let events = vec![
        bbo(1, 0, 99.99, 1.0, 100.01, 1.0),
        bbo(2, 500 * MS, 99.99, 1.0, 100.01, 1.0),
        bbo(3, 1_200 * MS, 100.09, 1.0, 100.11, 1.0),
    ];
    let markout_cfg = MarkoutConfig {
        horizons_ms: vec![1_000],
        ..MarkoutConfig::default()
    };
    let shadow_fills = vec![calib_fill(1, 100.00, 100 * MS)];
    let replay_fills = vec![calib_fill(7, 100.01, 100 * MS)];

    let report = calibrate_events(
        &events,
        &markout_cfg,
        CalibrationSide {
            orders_submitted: 2,
            fills: &shadow_fills,
        },
        CalibrationSide {
            orders_submitted: 4,
            fills: &replay_fills,
        },
    );

    // Net markout of a buy = (future_mid - fill_px) / fill_px in bps, minus fees (zero here).
    let shadow_bps = (100.10 - 100.00) / 100.00 * 1e4;
    let replay_bps = (100.10 - 100.01) / 100.01 * 1e4;
    let gap = report
        .abs_shadow_minus_replay_markout_bps
        .expect("both sides have 1s samples");
    assert!((gap - (shadow_bps - replay_bps)).abs() < 1e-6, "gap {gap}");
    // Shadow filled 1 of 2 orders (50%), replay 1 of 4 (25%).
    assert_eq!(report.shadow_fill_rate_pct, Some(50.0));
    assert_eq!(report.replay_fill_rate_pct, Some(25.0));
    assert_eq!(report.abs_shadow_minus_replay_fill_rate_pct, Some(25.0));

    // A replay that reproduces the shadow exactly calibrates to zero error.
    let same = calibrate_events(
        &events,
        &markout_cfg,
        CalibrationSide {
            orders_submitted: 2,
            fills: &shadow_fills,
        },
        CalibrationSide {
            orders_submitted: 2,
            fills: &shadow_fills,
        },
    );
    assert_eq!(same.abs_shadow_minus_replay_markout_bps, Some(0.0));
    assert_eq!(same.abs_shadow_minus_replay_fill_rate_pct, Some(0.0));
}

// ---------------------------------------------------------------------------
// Tape
// ---------------------------------------------------------------------------

/// Leaders (Binance, Bybit) move 25 bps ~80ms before the target, which then prints through.
///
/// The target quotes on a $0.01 grid; the leaders quote on a finer grid with mids offset by
/// $0.0025, so cross-venue fair value falls between the target's ticks (as it does live when
/// leader venues have finer ticks than the traded venue).
fn lead_lag_tape(cycles: usize) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    let mut seq = 1;
    let mut push = |venue: VenueId, t_ms: u64, payload: MarketEvent, events: &mut Vec<_>| {
        events.push(NormalizedEvent {
            venue,
            symbol: SYM,
            seq,
            timings: timings(t_ms * MS),
            payload,
        });
        seq += 1;
    };
    let book = |mid: f64| MarketEvent::Bbo {
        bid_px: e8(mid - 0.01),
        bid_qty: e8(25.0),
        ask_px: e8(mid + 0.01),
        ask_qty: e8(25.0),
    };
    let leader_book = |mid: f64| book(mid + 0.0025);
    let print = |px: f64, aggressor: Side| MarketEvent::Trade {
        price: e8(px),
        qty: e8(10.0),
        aggressor_side: aggressor,
        trade_id: 0,
    };
    let all_books = |mid: f64| {
        [
            (VenueId::BinanceFutures, leader_book(mid)),
            (VenueId::BybitLinear, leader_book(mid)),
            (VENUE, book(mid)),
        ]
    };

    let mut t = 100;
    let mut mid = 100.0_f64;
    for _ in 0..4 {
        for (v, payload) in all_books(mid) {
            push(v, t, payload, &mut events);
            t += 10;
        }
    }
    for cycle in 0..cycles {
        let dir = if cycle % 2 == 0 { 1.0 } else { -1.0 };
        let new_mid = mid + dir * 0.25;
        push(
            VenueId::BinanceFutures,
            t,
            leader_book(new_mid),
            &mut events,
        );
        push(
            VenueId::BybitLinear,
            t + 2,
            leader_book(new_mid),
            &mut events,
        );
        push(VENUE, t + 15, book(mid), &mut events);
        push(VENUE, t + 80, book(new_mid), &mut events);
        let (sweep_px, aggressor) = if dir > 0.0 {
            (new_mid + 0.08, Side::Bid)
        } else {
            (new_mid - 0.08, Side::Ask)
        };
        push(VENUE, t + 90, print(sweep_px, aggressor), &mut events);
        push(
            VENUE,
            t + 350,
            print(new_mid - 0.06, Side::Ask),
            &mut events,
        );
        push(
            VENUE,
            t + 420,
            print(new_mid + 0.06, Side::Bid),
            &mut events,
        );
        for (v, payload) in all_books(new_mid) {
            push(v, t + 600, payload, &mut events);
        }
        mid = new_mid;
        t += 1_000;
    }
    for step in 1..=5 {
        push(VENUE, t + step * 500, book(mid), &mut events);
    }
    events
}
