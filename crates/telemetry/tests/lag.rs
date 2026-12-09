//! Exchange-to-wire lag window behind `exchange_lag_p50_ms`.

use mm_core::{EventTimings, FeedStatusKind, MarketEvent, NormalizedEvent, SymbolId, VenueId};
use mm_telemetry::ExchangeLagWindow;
use mm_telemetry::lag::LAG_WINDOW_CAPACITY;

const BASE_NS: i64 = 1_796_800_000_000_000_000;

fn event(venue: VenueId, exchange_ts_ns: i64, lag_ms: i64) -> NormalizedEvent {
    let mut timings = EventTimings::from_wire(1, exchange_ts_ns + lag_ms * 1_000_000, 0);
    timings.exchange_ts_ns = exchange_ts_ns;
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 0,
        timings,
        payload: MarketEvent::FeedStatus {
            conn_id: 0,
            status: FeedStatusKind::Connected,
        },
    }
}

#[test]
fn reports_per_venue_median_and_resets_each_interval() {
    let mut w = ExchangeLagWindow::new();
    for lag in [5, 1, 3, 100, 2] {
        w.observe(&event(VenueId::GateFutures, BASE_NS, lag));
    }
    w.observe(&event(VenueId::BinanceFutures, BASE_NS, -2));

    assert_eq!(
        w.take_p50_ms(VenueId::GateFutures),
        Some(3.0),
        "median ignores the 100ms outlier"
    );
    assert_eq!(
        w.take_p50_ms(VenueId::BinanceFutures),
        Some(-2.0),
        "negative skew is reported, not clamped"
    );
    assert_eq!(
        w.take_p50_ms(VenueId::GateFutures),
        None,
        "window resets after each report"
    );
}

#[test]
fn events_without_exchange_timestamp_are_not_zero_lag() {
    let mut w = ExchangeLagWindow::new();
    let mut ev = event(VenueId::BinanceSpot, BASE_NS, 7);
    ev.timings.exchange_ts_ns = 0; // e.g. Binance Spot bookTicker
    w.observe(&ev);
    assert_eq!(w.take_p50_ms(VenueId::BinanceSpot), None);
}

#[test]
fn window_is_bounded_and_keeps_the_newest_samples() {
    let mut w = ExchangeLagWindow::new();
    for _ in 0..LAG_WINDOW_CAPACITY {
        w.observe(&event(VenueId::OkxSwap, BASE_NS, 1_000));
    }
    // A full window's worth of newer samples evicts every old one.
    for _ in 0..LAG_WINDOW_CAPACITY {
        w.observe(&event(VenueId::OkxSwap, BASE_NS, 4));
    }
    assert_eq!(w.take_p50_ms(VenueId::OkxSwap), Some(4.0));
}
