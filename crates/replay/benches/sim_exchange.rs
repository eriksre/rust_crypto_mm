//! `SimExchange` cost per replayed tick: a BBO update against resting quotes, a quote's
//! submit -> ack -> cancel lifecycle, and quotes filled by trades through them.

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{
    ClientOrderId, EventTimings, MarketEvent, NormalizedEvent, OrderIntent, Price, Qty, SCALE,
    Side, SymbolId, TimeInForce, VenueId,
};
use mm_replay::{LatencyModel, RateLimitConfig, SimConfig, SimExchange, VenueRateLimit};
use mm_risk::RiskLimits;

const VENUE: VenueId = VenueId::GateFutures;
const SYMBOL: SymbolId = SymbolId(0);
const MS: u64 = 1_000_000;
const ORIGIN_WALL_NS: i64 = 1_796_800_000_000_000_000;

fn wall(mono_ns: u64) -> i64 {
    ORIGIN_WALL_NS + mono_ns as i64
}

fn event(seq: u64, mono_ns: u64, payload: MarketEvent) -> NormalizedEvent {
    NormalizedEvent {
        venue: VENUE,
        symbol: SYMBOL,
        seq,
        timings: EventTimings {
            exchange_ts_ns: wall(mono_ns),
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall(mono_ns),
            parsed_mono_ns: mono_ns,
            deduped_mono_ns: mono_ns,
            winner_conn_id: 0,
        },
        payload,
    }
}

fn bbo(seq: u64, mono_ns: u64, bid: i64, ask: i64) -> NormalizedEvent {
    event(
        seq,
        mono_ns,
        MarketEvent::Bbo {
            bid_px: bid,
            bid_qty: 5 * SCALE,
            ask_px: ask,
            ask_qty: 5 * SCALE,
        },
    )
}

fn trade(seq: u64, mono_ns: u64, price: i64, aggressor_side: Side) -> NormalizedEvent {
    event(
        seq,
        mono_ns,
        MarketEvent::Trade {
            price,
            qty: 10 * SCALE,
            aggressor_side,
            trade_id: seq,
        },
    )
}

fn quote(cid: u64, side: Side, price: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VENUE,
        symbol: SYMBOL,
        side,
        price: Price::from_raw(price),
        qty: Qty::from_raw(SCALE / 10),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 0,
    }
}

/// 1ms fixed latencies; rate limits far above the bench's order rate, so every iteration takes
/// the accepted path instead of measuring rejections.
fn sim() -> SimExchange {
    SimExchange::try_new(SimConfig {
        latency: LatencyModel::fixed(MS, MS),
        rate_limit: RateLimitConfig::uniform(VenueRateLimit {
            orders_per_sec: 1e9,
            order_burst: 1_000_000,
            cancels_per_sec: 1e9,
            cancel_burst: 1_000_000,
        }),
        risk_limits: RiskLimits {
            max_orders_per_window: u32::MAX,
            ..RiskLimits::default()
        },
        ..SimConfig::default()
    })
    .expect("valid sim config")
}

const MID: i64 = 100 * SCALE;
const TICK: i64 = SCALE / 10;

fn bench_sim(c: &mut Criterion) {
    let mut group = c.benchmark_group("sim_exchange");

    group.bench_function("bbo_update_with_two_resting_quotes", |b| {
        let mut sim = sim();
        let mut t = 10 * MS;
        sim.on_market_event(&bbo(1, t, MID - TICK, MID + TICK));
        sim.submit_order(quote(1, Side::Bid, MID - 10 * TICK), t, wall(t));
        sim.submit_order(quote(2, Side::Ask, MID + 10 * TICK), t, wall(t));
        sim.advance_to(t + MS, wall(t + MS));
        assert_eq!(sim.active_order_count(), 2, "both quotes must rest");
        let mut seq: u64 = 1;
        b.iter(|| {
            seq += 1;
            t += MS;
            // The BBO wiggles by one tick, far from both quotes: no fill, only book upkeep.
            let wiggle = if seq.is_multiple_of(2) { TICK } else { 0 };
            let out = sim.on_market_event(&bbo(seq, t, MID - TICK + wiggle, MID + TICK + wiggle));
            black_box(out)
        });
        assert_eq!(sim.active_order_count(), 2, "nothing may fill or cancel");
    });

    group.bench_function("quote_submit_ack_cancel_all", |b| {
        let mut sim = sim();
        let mut t = 10 * MS;
        let mut cid = 0;
        let mut step = |sim: &mut SimExchange| {
            t += 10 * MS;
            cid += 2;
            sim.on_market_event(&bbo(cid, t, MID - TICK, MID + TICK));
            let mut out = sim.submit_order(quote(cid, Side::Bid, MID - 2 * TICK), t, wall(t));
            out.extend(sim.submit_order(quote(cid + 1, Side::Ask, MID + 2 * TICK), t, wall(t)));
            out.extend(sim.advance_to(t + MS, wall(t + MS)));
            out.extend(sim.submit_cancel_all(VENUE, SYMBOL, t + MS, wall(t + MS)));
            out.extend(sim.advance_to(t + 2 * MS, wall(t + 2 * MS)));
            out
        };
        let first = step(&mut sim);
        assert_eq!(
            first.reports.len(),
            4,
            "two acks and two cancels: {first:?}"
        );
        assert_eq!(sim.active_order_count(), 0);
        b.iter(|| black_box(step(&mut sim)));
    });

    group.bench_function("two_quotes_filled_by_trades_through", |b| {
        let mut sim = sim();
        let mut t = 10 * MS;
        let mut cid = 0;
        let mut step = |sim: &mut SimExchange| {
            t += 10 * MS;
            cid += 2;
            sim.on_market_event(&bbo(cid, t, MID - TICK, MID + TICK));
            sim.submit_order(quote(cid, Side::Bid, MID - TICK), t, wall(t));
            sim.submit_order(quote(cid + 1, Side::Ask, MID + TICK), t, wall(t));
            sim.advance_to(t + MS, wall(t + MS));
            // Prints strictly through both quotes: each fills fully, the position stays flat.
            let mut out = sim.on_market_event(&trade(cid, t + MS, MID - 2 * TICK, Side::Ask));
            out.extend(sim.on_market_event(&trade(cid + 1, t + MS, MID + 2 * TICK, Side::Bid)));
            out
        };
        let first = step(&mut sim);
        assert_eq!(first.fills.len(), 2, "both quotes must fill: {first:?}");
        b.iter(|| black_box(step(&mut sim)));
    });

    group.finish();
}

criterion_group!(benches, bench_sim);
criterion_main!(benches);
