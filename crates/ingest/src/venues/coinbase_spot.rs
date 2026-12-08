use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, parse_iso8601_utc_ns, resolve_usd_or_base_symbol};

const COINBASE_EXCHANGE_WS: &str = "wss://ws-feed.exchange.coinbase.com";

/// Coinbase Exchange Spot adapter (`ticker` + `matches` + `heartbeat`).
///
/// Protocol notes (verified against live endpoint):
/// - Uses `wss://ws-feed.exchange.coinbase.com` (NOT Advanced Trade) because Coinbase Exchange
///   emits global cross-connection monotonic `sequence: u64` and `trade_id: u64` safe for
///   zero-allocation multi-connection racing.
/// - Timestamps (`time`) are ISO-8601 UTC with microsecond precision (`2026-12-08T15:44:40.811900Z`).
/// - On `match` / `last_match`, Coinbase's `side` field is the **maker** side:
///   `"sell"` => maker was ask => aggressor was Buy (`Side::Bid`);
///   `"buy"` => maker was bid => aggressor was Sell (`Side::Ask`).
pub struct CoinbaseSpotAdapter;

#[derive(Deserialize)]
struct CbHeader<'a> {
    #[serde(borrow, rename = "type")]
    msg_type: &'a str,
    #[serde(borrow)]
    message: Option<&'a str>,
    #[serde(borrow)]
    reason: Option<&'a str>,
}

#[derive(Deserialize)]
struct CbTicker<'a> {
    sequence: u64,
    #[serde(borrow)]
    product_id: &'a str,
    #[serde(borrow)]
    best_bid: Option<&'a str>,
    #[serde(borrow)]
    best_bid_size: Option<&'a str>,
    #[serde(borrow)]
    best_ask: Option<&'a str>,
    #[serde(borrow)]
    best_ask_size: Option<&'a str>,
    #[serde(borrow)]
    time: Option<&'a str>,
}

#[derive(Deserialize)]
struct CbMatch<'a> {
    trade_id: u64,
    #[serde(borrow)]
    product_id: &'a str,
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    size: &'a str,
    /// Maker order side (`"sell"` => buy aggressor, `"buy"` => sell aggressor).
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    time: &'a str,
}

fn canonical_to_coinbase_product(sym: &str) -> String {
    let base = canonical_base(sym).to_ascii_uppercase();
    format!("{base}-USD")
}

impl VenueAdapter for CoinbaseSpotAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::CoinbaseSpot
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![COINBASE_EXCHANGE_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let products: Vec<String> = symbols
            .iter()
            .map(|s| format!("\"{}\"", canonical_to_coinbase_product(s)))
            .collect();
        vec![format!(
            r#"{{"type":"subscribe","product_ids":[{}],"channels":["ticker","matches","heartbeat"]}}"#,
            products.join(",")
        )]
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let hdr: CbHeader<'_> = match serde_json::from_slice(bytes) {
            Ok(h) => h,
            Err(err) => return ParseOutcome::Error(format!("coinbase header: {err}")),
        };

        match hdr.msg_type {
            "subscriptions" | "heartbeat" => ParseOutcome::Control,
            "error" => ParseOutcome::Error(format!(
                "coinbase error: {} ({})",
                hdr.message.unwrap_or("unknown"),
                hdr.reason.unwrap_or("")
            )),
            "ticker" => {
                let tick: CbTicker<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("coinbase ticker: {err}")),
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, tick.product_id) else {
                    return ParseOutcome::Error(format!(
                        "unknown coinbase product_id '{}'",
                        tick.product_id
                    ));
                };
                let (Some(bid_str), Some(ask_str)) = (tick.best_bid, tick.best_ask) else {
                    return ParseOutcome::Control;
                };
                let (Some(bid_px), Some(ask_px)) = (
                    parse_fixed_e8(bid_str.as_bytes()),
                    parse_fixed_e8(ask_str.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid coinbase ticker best_bid={bid_str} best_ask={ask_str}"
                    ));
                };
                let bid_qty = match tick.best_bid_size {
                    Some(s) => match parse_fixed_e8(s.as_bytes()) {
                        Some(v) => v,
                        None => {
                            return ParseOutcome::Error(format!(
                                "invalid coinbase ticker best_bid_size={s}"
                            ));
                        }
                    },
                    None => 0,
                };
                let ask_qty = match tick.best_ask_size {
                    Some(s) => match parse_fixed_e8(s.as_bytes()) {
                        Some(v) => v,
                        None => {
                            return ParseOutcome::Error(format!(
                                "invalid coinbase ticker best_ask_size={s}"
                            ));
                        }
                    },
                    None => 0,
                };
                let ts_ns = match tick.time {
                    Some(t) => match parse_iso8601_utc_ns(t) {
                        Some(ns) => ns,
                        None => {
                            return ParseOutcome::Error(format!(
                                "invalid coinbase ticker time '{t}'"
                            ));
                        }
                    },
                    None => 0,
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ns;
                out.push(NormalizedEvent {
                    venue: VenueId::CoinbaseSpot,
                    symbol,
                    seq: tick.sequence,
                    timings: e_timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                ParseOutcome::Events(1)
            }
            "match" | "last_match" => {
                let m: CbMatch<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("coinbase match: {err}")),
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, m.product_id) else {
                    return ParseOutcome::Error(format!(
                        "unknown coinbase product_id '{}'",
                        m.product_id
                    ));
                };
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(m.price.as_bytes()),
                    parse_fixed_e8(m.size.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid coinbase match price={} size={}",
                        m.price, m.size
                    ));
                };
                // Coinbase `side` is maker side -> invert to get taker (aggressor) side.
                let aggressor_side = match m.side {
                    "sell" => Side::Bid,
                    "buy" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!(
                            "unknown coinbase match side '{other}'"
                        ));
                    }
                };
                let Some(ts_ns) = parse_iso8601_utc_ns(m.time) else {
                    return ParseOutcome::Error(format!("invalid coinbase match time '{}'", m.time));
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ns;
                out.push(NormalizedEvent {
                    venue: VenueId::CoinbaseSpot,
                    symbol,
                    seq: m.trade_id,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id: m.trade_id,
                    },
                });
                ParseOutcome::Events(1)
            }
            other => ParseOutcome::Error(format!("unexpected coinbase type '{other}'")),
        }
    }
}
