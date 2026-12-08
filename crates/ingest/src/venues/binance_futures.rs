use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};

// Binance USD-M Futures splits public book streams (`/public/stream`) from
// market trade streams (`/market/stream`, required for `@aggTrade`).
const BINANCE_FUTURES_PUBLIC_STREAM_BASE: &str = "wss://fstream.binance.com/public/stream?streams=";
const BINANCE_FUTURES_MARKET_STREAM_BASE: &str = "wss://fstream.binance.com/market/stream?streams=";

/// Binance USD-M Perpetual Futures adapter (`bookTicker` + `aggTrade` combined streams).
pub struct BinanceFuturesAdapter;

#[derive(Deserialize)]
struct CombinedFrame<'a> {
    #[serde(borrow)]
    stream: &'a str,
    data: &'a RawValue,
}

#[derive(Deserialize)]
struct BinanceBookTicker<'a> {
    /// Order book updateId.
    u: u64,
    /// Symbol (e.g. `"BTCUSDT"`).
    #[serde(borrow)]
    s: &'a str,
    /// Best bid price.
    #[serde(borrow)]
    b: &'a str,
    /// Best bid qty.
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    /// Best ask price.
    #[serde(borrow)]
    a: &'a str,
    /// Best ask qty.
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
    /// Transaction time (ms).
    #[serde(rename = "T")]
    transact_ms: Option<i64>,
    /// Event time (ms).
    #[serde(rename = "E")]
    event_ms: i64,
}

#[derive(Deserialize)]
struct BinanceAggTrade<'a> {
    /// Aggregate trade ID (monotonically increasing per symbol).
    a: u64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
    /// Trade time (ms).
    #[serde(rename = "T")]
    trade_ms: i64,
    /// True if buyer is market maker (meaning seller is aggressor -> `Side::Ask`).
    m: bool,
}

impl VenueAdapter for BinanceFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BinanceFutures
    }

    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        let mut book_streams = Vec::with_capacity(symbols.len());
        let mut trade_streams = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let compact = sym.replace('-', "").to_ascii_lowercase();
            book_streams.push(format!("{compact}@bookTicker"));
            trade_streams.push(format!("{compact}@aggTrade"));
        }
        vec![
            format!(
                "{BINANCE_FUTURES_PUBLIC_STREAM_BASE}{}",
                book_streams.join("/")
            ),
            format!(
                "{BINANCE_FUTURES_MARKET_STREAM_BASE}{}",
                trade_streams.join("/")
            ),
        ]
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        // Binance combined streams subscribe via URL query parameters.
        Vec::new()
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        mut timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let frame: CombinedFrame<'_> = match serde_json::from_slice(bytes) {
            Ok(f) => f,
            Err(err) => return ParseOutcome::Error(format!("binance envelope: {err}")),
        };

        if frame.stream.ends_with("@bookTicker") {
            let tick: BinanceBookTicker<'_> = match serde_json::from_str(frame.data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("binance bookTicker: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tick.s) else {
                return ParseOutcome::Error(format!("unknown binance symbol '{}'", tick.s));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(tick.b.as_bytes()),
                parse_fixed_e8(tick.bid_qty.as_bytes()),
                parse_fixed_e8(tick.a.as_bytes()),
                parse_fixed_e8(tick.ask_qty.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid binance bookTicker numbers b={} B={} a={} A={}",
                    tick.b, tick.bid_qty, tick.a, tick.ask_qty
                ));
            };
            let ts_ms = tick.transact_ms.unwrap_or(tick.event_ms);
            timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::BinanceFutures,
                symbol,
                seq: tick.u,
                timings,
                payload: MarketEvent::Bbo {
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                },
            });
            ParseOutcome::Events(1)
        } else if frame.stream.ends_with("@aggTrade") {
            let tr: BinanceAggTrade<'_> = match serde_json::from_str(frame.data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("binance aggTrade: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
                return ParseOutcome::Error(format!("unknown binance symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid binance aggTrade numbers p={} q={}",
                    tr.p, tr.q
                ));
            };
            timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
            let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
            out.push(NormalizedEvent {
                venue: VenueId::BinanceFutures,
                symbol,
                seq: tr.a,
                timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: tr.a,
                },
            });
            ParseOutcome::Events(1)
        } else {
            ParseOutcome::Error(format!("unexpected binance stream '{}'", frame.stream))
        }
    }
}
