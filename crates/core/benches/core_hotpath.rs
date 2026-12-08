use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{BookLevel, L2Book, SCALE, Side, SymbolRegistry, parse_fixed_e8};

fn bench_parse_fixed_e8(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_fixed_e8");

    group.bench_function("typical_97423_50", |b| {
        b.iter(|| parse_fixed_e8(black_box(b"97423.50")))
    });

    group.bench_function("small_0_00012345", |b| {
        b.iter(|| parse_fixed_e8(black_box(b"0.00012345")))
    });

    group.bench_function("scientific_1_5e_minus_5", |b| {
        b.iter(|| parse_fixed_e8(black_box(b"1.5e-5")))
    });

    group.finish();
}

fn make_snapshot_levels() -> ([BookLevel; 10], [BookLevel; 10]) {
    let mut bids = [BookLevel::default(); 10];
    let mut asks = [BookLevel::default(); 10];
    for i in 0..10 {
        bids[i] = BookLevel::new((97_420 - i as i64 * 2) * SCALE, (i as i64 + 1) * SCALE);
        asks[i] = BookLevel::new((97_422 + i as i64 * 2) * SCALE, (i as i64 + 1) * SCALE);
    }
    (bids, asks)
}

fn bench_l2_book(c: &mut Criterion) {
    let mut group = c.benchmark_group("l2_book_10");
    let (bids, asks) = make_snapshot_levels();

    group.bench_function("apply_snapshot", |b| {
        let mut book = L2Book::<10>::new();
        let mut seq = 1u64;
        b.iter(|| {
            seq += 1;
            book.apply_snapshot(black_box(&bids), black_box(&asks), black_box(seq));
            black_box(book.bbo())
        });
    });

    group.bench_function("apply_delta_update_top", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        let top_bid = bids[0].price;
        let mut qty = SCALE;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            qty = if qty == SCALE { 2 * SCALE } else { SCALE };
            book.apply_delta(Side::Bid, black_box(top_bid), black_box(qty), seq);
            black_box(book.best_bid())
        });
    });

    group.bench_function("apply_delta_update_mid", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        let mid_bid = bids[4].price;
        let mut qty = SCALE;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            qty = if qty == SCALE { 2 * SCALE } else { SCALE };
            book.apply_delta(Side::Bid, black_box(mid_bid), black_box(qty), seq);
            black_box(book.bids()[4])
        });
    });

    group.bench_function("apply_delta_update_deep", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        let deep_bid = bids[9].price;
        let mut qty = SCALE;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            qty = if qty == SCALE { 2 * SCALE } else { SCALE };
            book.apply_delta(Side::Bid, black_box(deep_bid), black_box(qty), seq);
            black_box(book.bids()[9])
        });
    });

    group.bench_function("apply_delta_insert_delete_top", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        let new_top = bids[0].price + SCALE;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            book.apply_delta(Side::Bid, black_box(new_top), black_box(3 * SCALE), seq);
            seq += 1;
            book.apply_delta(Side::Bid, black_box(new_top), black_box(0), seq);
            black_box(book.best_bid())
        });
    });

    group.bench_function("apply_delta_insert_delete_mid", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        let mid_insert = bids[4].price + SCALE;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            book.apply_delta(Side::Bid, black_box(mid_insert), black_box(3 * SCALE), seq);
            seq += 1;
            book.apply_delta(Side::Bid, black_box(mid_insert), black_box(0), seq);
            black_box(book.bids().len())
        });
    });

    group.bench_function("apply_delta_insert_delete_deep", |b| {
        let mut book = L2Book::<10>::new();
        book.apply_snapshot(&bids, &asks, 1);
        // Remove bottom level first so insert lands at index 9, then delete it back.
        let deep_price = bids[9].price;
        let deep_qty = bids[9].qty;
        let mut seq = 2u64;
        b.iter(|| {
            seq += 1;
            book.apply_delta(Side::Bid, black_box(deep_price), black_box(0), seq);
            seq += 1;
            book.apply_delta(Side::Bid, black_box(deep_price), black_box(deep_qty), seq);
            black_box(book.bids().len())
        });
    });

    group.finish();
}

fn bench_symbol_registry(c: &mut Criterion) {
    let mut group = c.benchmark_group("symbol_registry");
    let reg = SymbolRegistry::with_defaults();

    group.bench_function("resolve_canonical_BTC-USDT", |b| {
        b.iter(|| reg.resolve_venue_symbol(black_box("BTC-USDT")))
    });

    group.bench_function("resolve_compact_BTCUSDT", |b| {
        b.iter(|| reg.resolve_venue_symbol(black_box("BTCUSDT")))
    });

    group.bench_function("resolve_lowercase_btcusdt", |b| {
        b.iter(|| reg.resolve_venue_symbol(black_box("btcusdt")))
    });

    group.bench_function("resolve_underscore_BTC_USDT", |b| {
        b.iter(|| reg.resolve_venue_symbol(black_box("BTC_USDT")))
    });

    group.bench_function("resolve_suffixed_BTC-USDT-SWAP", |b| {
        b.iter(|| reg.resolve_venue_symbol(black_box("BTC-USDT-SWAP")))
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_parse_fixed_e8,
    bench_l2_book,
    bench_symbol_registry
);
criterion_main!(benches);
