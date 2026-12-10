//! Parse cost of the DEX venue adapters on frames captured live (the same files the adapter
//! tests use), one frame per iteration into a reused output buffer. Covers every stream the
//! adapters subscribe: Hyperliquid `bbo` + `trades`, Aevo `book-ticker` + `trades`, Extended
//! depth-1 snapshots + `publicTrades`.

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{EventTimings, SymbolRegistry};
use mm_ingest::VenueAdapter;
use mm_ingest::venues::{AevoAdapter, ExtendedAdapter, HyperliquidAdapter};

macro_rules! fixture {
    ($path:literal) => {
        include_bytes!(concat!("../tests/fixtures/", $path))
    };
}

fn bench_frame(
    c: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    name: &str,
    adapter: &dyn VenueAdapter,
    frame: &[u8],
) {
    let registry = SymbolRegistry::with_defaults();
    let timings = EventTimings::from_wire(10_000_000, 1_796_826_496_700_000_000, 0);
    let mut out = Vec::with_capacity(16);
    // A frame that does not parse would benchmark the error path: fail loudly instead.
    let outcome = adapter.parse_frame(frame, &registry, timings, &mut out);
    assert!(
        matches!(outcome, mm_ingest::ParseOutcome::Events(n) if n > 0),
        "{name}: {outcome:?}"
    );
    c.bench_function(name, |b| {
        b.iter(|| {
            out.clear();
            let res = adapter.parse_frame(black_box(frame), &registry, timings, &mut out);
            black_box((res, out.len()))
        });
    });
}

fn bench_dex_parsers(c: &mut Criterion) {
    let mut group = c.benchmark_group("dex_parse_frame");

    let hyperliquid = HyperliquidAdapter::default();
    bench_frame(
        &mut group,
        "hyperliquid_bbo",
        &hyperliquid,
        br#"{"channel":"bbo","data":{"coin":"BTC","time":1796744761429,"bbo":[{"px":"46668.0","sz":"18.39156","n":81},{"px":"46669.0","sz":"0.73936","n":4}]}}"#,
    );
    bench_frame(
        &mut group,
        "hyperliquid_trades",
        &hyperliquid,
        br#"{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"46588.0","sz":"0.01","time":1796744670502,"hash":"0x1bd6941f","tid":927499684057770,"users":["0xf048","0xc887"]}]}"#,
    );

    let aevo = AevoAdapter;
    bench_frame(
        &mut group,
        "aevo_book_ticker",
        &aevo,
        fixture!("aevo/book_ticker_btc.json"),
    );
    bench_frame(
        &mut group,
        "aevo_trade",
        &aevo,
        fixture!("aevo/trade_buy_btc.json"),
    );

    let extended = ExtendedAdapter::default();
    bench_frame(
        &mut group,
        "extended_bbo_snapshot",
        &extended,
        fixture!("extended/bbo_btc_conn_a.json"),
    );
    bench_frame(
        &mut group,
        "extended_trades",
        &extended,
        fixture!("extended/trades_btc_live_buys.json"),
    );
    group.finish();
}

criterion_group!(benches, bench_dex_parsers);
criterion_main!(benches);
