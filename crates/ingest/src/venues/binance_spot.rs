use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};

const BINANCE_SPOT_STREAM_BASE: &str = "wss://stream.binance.com:9443/stream?streams=";

/// Binance Spot adapter (`bookTicker` + `aggTrade` combined streams).
///
/// Note: Binance Spot `bookTicker` (and `depth5`) omit exchange timestamps, so
/// `timings.exchange_ts_ns` is intentionally left as `0` (never fabricated from local wall time).
pub struct BinanceSpotAdapter;

#[derive(Deserialize)]
struct CombinedFrame<'a> {
    #[serde(borrow)]
    stream: Option<&'a str>,
    data: Option<&'a RawValue>,
    result: Option<&'a RawValue>,
    id: Option<u64>,
}

#[derive(Deserialize)]
struct BinanceSpotBookTicker<'a> {
    /// Order book updateId.
    u: u64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    b: &'a str,
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    #[serde(borrow)]
    a: &'a str,
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
}

#[derive(Deserialize)]
struct BinanceSpotAggTrade<'a> {
    /// Aggregate trade ID (monotonically increasing per symbol).
    a: u64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
    #[serde(rename = "T")]
    trade_ms: i64,
    /// True if buyer is market maker (seller is aggressor -> `Side::Ask`).
    m: bool,
}

#[derive(Deserialize)]
struct BinanceSpotTrade<'a> {
    /// Trade ID (monotonically increasing per symbol).
    t: u64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
    #[serde(rename = "T")]
    trade_ms: i64,
    m: bool,
}

#[derive(Deserialize)]
struct BinanceSpotDepth5<'a> {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
}

impl VenueAdapter for BinanceSpotAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BinanceSpot
    }

    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        let mut streams = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let compact = sym.replace('-', "").to_ascii_lowercase();
            streams.push(format!("{compact}@bookTicker"));
            streams.push(format!("{compact}@aggTrade"));
        }
        vec![format!("{BINANCE_SPOT_STREAM_BASE}{}", streams.join("/"))]
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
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
            Err(err) => return ParseOutcome::Error(format!("binance-spot envelope: {err}")),
        };

        let (Some(stream), Some(raw_data)) = (frame.stream, frame.data) else {
            if frame.id.is_some() || frame.result.is_some() {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Error("binance-spot frame missing stream/data".to_string());
        };

        if stream.ends_with("@bookTicker") {
            let tick: BinanceSpotBookTicker<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("binance-spot bookTicker: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tick.s) else {
                return ParseOutcome::Error(format!("unknown binance-spot symbol '{}'", tick.s));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(tick.b.as_bytes()),
                parse_fixed_e8(tick.bid_qty.as_bytes()),
                parse_fixed_e8(tick.a.as_bytes()),
                parse_fixed_e8(tick.ask_qty.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid binance-spot bookTicker numbers b={} B={} a={} A={}",
                    tick.b, tick.bid_qty, tick.a, tick.ask_qty
                ));
            };
            // Binance Spot bookTicker omits exchange timestamps; keep exchange_ts_ns == 0.
            timings.exchange_ts_ns = 0;
            out.push(NormalizedEvent {
                venue: VenueId::BinanceSpot,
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
        } else if stream.ends_with("@aggTrade") {
            let tr: BinanceSpotAggTrade<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("binance-spot aggTrade: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
                return ParseOutcome::Error(format!("unknown binance-spot symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid binance-spot aggTrade numbers p={} q={}",
                    tr.p, tr.q
                ));
            };
            timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
            let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
            out.push(NormalizedEvent {
                venue: VenueId::BinanceSpot,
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
        } else if stream.ends_with("@trade") {
            let tr: BinanceSpotTrade<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("binance-spot trade: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
                return ParseOutcome::Error(format!("unknown binance-spot symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid binance-spot trade numbers p={} q={}",
                    tr.p, tr.q
                ));
            };
            timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
            let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
            out.push(NormalizedEvent {
                venue: VenueId::BinanceSpot,
                symbol,
                seq: tr.t,
                timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: tr.t,
                },
            });
            ParseOutcome::Events(1)
        } else if stream.contains("@depth") {
            let raw_sym = stream.split('@').next().unwrap_or("");
            let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                return ParseOutcome::Error(format!("unknown binance-spot depth symbol '{raw_sym}'"));
            };
            let depth: BinanceSpotDepth5<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(d) => d,
                Err(err) => return ParseOutcome::Error(format!("binance-spot depth: {err}")),
            };
            let mut bids = Vec::with_capacity(depth.bids.len());
            for [px_s, qty_s] in &depth.bids {
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(px_s.as_bytes()),
                    parse_fixed_e8(qty_s.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid binance-spot bid level [{px_s}, {qty_s}]"
                    ));
                };
                bids.push(BookLevel::new(price, qty));
            }
            let mut asks = Vec::with_capacity(depth.asks.len());
            for [px_s, qty_s] in &depth.asks {
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(px_s.as_bytes()),
                    parse_fixed_e8(qty_s.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid binance-spot ask level [{px_s}, {qty_s}]"
                    ));
                };
                asks.push(BookLevel::new(price, qty));
            }
            timings.exchange_ts_ns = 0;
            out.push(NormalizedEvent {
                venue: VenueId::BinanceSpot,
                symbol,
                seq: depth.last_update_id,
                timings,
                payload: MarketEvent::BookSnapshot { bids, asks },
            });
            ParseOutcome::Events(1)
        } else {
            ParseOutcome::Error(format!("unexpected binance-spot stream '{stream}'"))
        }
    }
}
