//! `HardRiskGuard` on the order path: the pre-trade check every submit pays, the post-trade
//! booking every fill pays, and the mark-to-market kill-switch check every market event pays.

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{
    ClientOrderId, Fill, OrderIntent, Price, Qty, RiskGuard, SCALE, Side, SymbolId, TimeInForce,
    VenueId,
};
use mm_risk::{HardRiskGuard, RiskLimits};

const VENUE: VenueId = VenueId::Lighter;
const SYMBOL: SymbolId = SymbolId(0);
const MID: i64 = 100 * SCALE;
const STEP_NS: u64 = 1_000;

/// Default canary limits, except the order-rate limit: the bench sends far more orders per
/// window than any strategy may, and a rate rejection would measure the reject path instead.
fn guard() -> HardRiskGuard {
    let limits = RiskLimits {
        max_orders_per_window: u32::MAX,
        ..RiskLimits::default()
    };
    let mut guard = HardRiskGuard::try_new(limits).expect("valid limits");
    guard.record_market_data(VENUE, SYMBOL, Price::from_raw(MID), 1);
    guard
}

fn quote(cid: u64, side: Side, price: i64, now: u64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VENUE,
        symbol: SYMBOL,
        side,
        price: Price::from_raw(price),
        qty: Qty::from_raw(SCALE / 10),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: now,
    }
}

fn bench_pre_trade(c: &mut Criterion) {
    let mut group = c.benchmark_group("risk_pre_trade");

    group.bench_function("two_sided_quote_check_reserve_release", |b| {
        let mut guard = guard();
        let mut now = 1;
        let mut cid = 0;
        let mut step = |guard: &mut HardRiskGuard| {
            now += STEP_NS;
            cid += 2;
            guard.record_market_data(VENUE, SYMBOL, Price::from_raw(MID), now);
            let batch = [
                quote(cid, Side::Bid, MID - SCALE / 10, now),
                quote(cid + 1, Side::Ask, MID + SCALE / 10, now),
            ];
            let decision = guard.check_and_reserve_batch(&batch, now);
            let allowed = decision.is_allowed();
            guard.release_open_order(ClientOrderId(cid));
            guard.release_open_order(ClientOrderId(cid + 1));
            allowed
        };
        assert!(
            step(&mut guard),
            "the benchmarked quote must pass the guard"
        );
        b.iter(|| black_box(step(&mut guard)));
    });

    group.bench_function("single_order_check_batch", |b| {
        let mut guard = guard();
        let mut now = 1;
        let mut step = |guard: &mut HardRiskGuard| {
            now += STEP_NS;
            guard.record_market_data(VENUE, SYMBOL, Price::from_raw(MID), now);
            let batch = [quote(1, Side::Bid, MID - SCALE / 10, now)];
            guard.check_batch(&batch, now).is_allowed()
        };
        assert!(
            step(&mut guard),
            "the benchmarked order must pass the guard"
        );
        b.iter(|| black_box(step(&mut guard)));
    });

    group.finish();
}

fn bench_post_trade(c: &mut Criterion) {
    let mut group = c.benchmark_group("risk_post_trade");

    group.bench_function("fill_booking_and_loss_kill_switch", |b| {
        let mut guard = guard();
        let mut n: u64 = 0;
        b.iter(|| {
            n += 1;
            // Alternating buys and sells at the mid with no fee keep the position and PnL flat,
            // so the kill-switch never trips mid-measurement.
            let side = if n.is_multiple_of(2) {
                Side::Bid
            } else {
                Side::Ask
            };
            guard.on_fill(&Fill {
                client_order_id: ClientOrderId(n),
                exchange_order_id: None,
                venue: VENUE,
                symbol: SYMBOL,
                side,
                price: Price::from_raw(MID),
                qty: Qty::from_raw(SCALE / 10),
                fee_e8: 0,
                is_maker: true,
                fill_wall_ns: 1,
            });
            black_box(guard.check_loss_kill_switch())
        });
        assert!(!guard.is_halted(), "a flat book must never halt");
    });

    group.bench_function("mark_to_market_update", |b| {
        let mut guard = guard();
        guard.on_fill(&Fill {
            client_order_id: ClientOrderId(1),
            exchange_order_id: None,
            venue: VENUE,
            symbol: SYMBOL,
            side: Side::Bid,
            price: Price::from_raw(MID),
            qty: Qty::from_raw(SCALE / 10),
            fee_e8: 0,
            is_maker: true,
            fill_wall_ns: 1,
        });
        let mut now = 1;
        b.iter(|| {
            now += STEP_NS;
            // +/- 1 tick around the entry: unrealized PnL moves, the cap is never near.
            let mid = MID
                + if (now / STEP_NS).is_multiple_of(2) {
                    1
                } else {
                    -1
                };
            guard.record_market_data(VENUE, SYMBOL, Price::from_raw(mid), now);
            black_box(guard.check_loss_kill_switch())
        });
        assert!(!guard.is_halted());
    });

    group.finish();
}

criterion_group!(benches, bench_pre_trade, bench_post_trade);
criterion_main!(benches);
