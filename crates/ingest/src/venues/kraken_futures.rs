use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{parse_or_hash_id, parse_raw_fixed_e8};

const KRAKEN_FUTURES_WS: &str = "wss://futures.kraken.com/ws/v1";

/// Kraken Futures WS v1 adapter, subscribed to sized BBO (`ticker`) + `trade`.
///
/// The full-depth `book` feed is deliberately NOT subscribed: from Tokyo it was 34-38% of all
/// recorded ticks (`~6.2 GB/day`) for a 316 ms London venue whose BBO the `ticker` feed already
/// carries (Squad 5 Tokyo segment `#35`; `knowledge/` `M-013`). `book` / `book_snapshot` frames
/// still parse (offline captures, or a future explicit depth subscription), and their per-product
/// `seq` is contiguous (`snapshot seq + 1, + 2, ...`; measured 279,428 / 279,428 contiguous deltas
/// across 6 products in a Tokyo recording), so the racer can flag real gaps.
pub struct KrakenFuturesAdapter;

#[derive(Deserialize)]
struct KrakenHeader<'a> {
    #[serde(borrow)]
    event: Option<&'a str>,
    #[serde(borrow)]
    message: Option<&'a str>,
    #[serde(borrow)]
    feed: Option<&'a str>,
}

#[derive(Deserialize)]
struct KrakenBookDelta<'a> {
    #[serde(borrow)]
    product_id: &'a str,
    #[serde(borrow)]
    side: &'a str,
    seq: u64,
    price: &'a RawValue,
    qty: &'a RawValue,
    timestamp: i64,
}

#[derive(Deserialize)]
struct KrakenBookSnapshotLevel<'a> {
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
}

#[derive(Deserialize)]
struct KrakenBookSnapshot<'a> {
    #[serde(borrow)]
    product_id: &'a str,
    seq: u64,
    timestamp: i64,
    #[serde(default)]
    bids: Vec<KrakenBookSnapshotLevel<'a>>,
    #[serde(default)]
    asks: Vec<KrakenBookSnapshotLevel<'a>>,
}

#[derive(Deserialize)]
struct KrakenTrade<'a> {
    #[serde(borrow)]
    product_id: &'a str,
    #[serde(borrow)]
    uid: Option<&'a str>,
    #[serde(borrow)]
    side: &'a str,
    time: i64,
    qty: &'a RawValue,
    price: &'a RawValue,
    seq: u64,
}

#[derive(Deserialize)]
struct KrakenTradeSnapshot<'a> {
    #[serde(borrow, default)]
    trades: Vec<KrakenTrade<'a>>,
}

#[derive(Deserialize)]
struct KrakenTicker<'a> {
    #[serde(borrow)]
    product_id: &'a str,
    bid: Option<&'a RawValue>,
    bid_size: Option<&'a RawValue>,
    ask: Option<&'a RawValue>,
    ask_size: Option<&'a RawValue>,
    time: Option<i64>,
}

/// Converts canonical symbol (`"BTC-USDT"` or `"BTC-USD"`) to Kraken Futures linear perp
/// (`"PF_XBTUSD"`, `"PF_ETHUSD"`, `"PF_SOLUSD"`).
fn canonical_to_kraken_product(sym: &str) -> String {
    if let Some((base, quote)) = sym.split_once('-') {
        let base_up = base.to_ascii_uppercase();
        let quote_up = quote.to_ascii_uppercase();
        let k_base = if base_up == "BTC" {
            "XBT"
        } else {
            base_up.as_str()
        };
        let k_quote = if quote_up == "USDT" || quote_up == "USDC" {
            "USD"
        } else {
            quote_up.as_str()
        };
        format!("PF_{k_base}{k_quote}")
    } else {
        sym.to_ascii_uppercase()
    }
}

/// Zero-allocation resolution of Kraken Futures `PF_XBTUSD` / `PF_ETHUSD` / `PF_SOLUSD`
/// against a `SymbolRegistry` holding either `BTC-USD` or `BTC-USDT`.
fn resolve_kraken_product(registry: &SymbolRegistry, raw: &str) -> Option<mm_core::SymbolId> {
    if let Some(id) = registry.resolve_venue_symbol(raw) {
        return Some(id);
    }
    let stripped = raw
        .strip_prefix("PF_")
        .or_else(|| raw.strip_prefix("PI_"))
        .unwrap_or(raw);
    let mut buf = [0u8; 32];
    let bytes = stripped.as_bytes();
    if bytes.len() + 1 > buf.len() {
        return None;
    }
    buf[..bytes.len()].copy_from_slice(bytes);
    if bytes.len() >= 3 && &buf[..3] == b"XBT" {
        buf[0] = b'B';
        buf[1] = b'T';
        buf[2] = b'C';
    }
    let mapped = std::str::from_utf8(&buf[..bytes.len()]).ok()?;
    if let Some(id) = registry.resolve_venue_symbol(mapped) {
        return Some(id);
    }
    // Fall back to USDT-quoted canonical pair when registry uses BASE-USDT for USD linear perps.
    if mapped.ends_with("USD") {
        buf[bytes.len()] = b'T';
        let mapped_usdt = std::str::from_utf8(&buf[..bytes.len() + 1]).ok()?;
        return registry.resolve_venue_symbol(mapped_usdt);
    }
    None
}

impl VenueAdapter for KrakenFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::KrakenFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![KRAKEN_FUTURES_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let products: Vec<String> = symbols
            .iter()
            .map(|s| format!("\"{}\"", canonical_to_kraken_product(s)))
            .collect();
        let prod_list = products.join(",");
        vec![
            format!(r#"{{"event":"subscribe","feed":"trade","product_ids":[{prod_list}]}}"#),
            format!(r#"{{"event":"subscribe","feed":"ticker","product_ids":[{prod_list}]}}"#),
            r#"{"event":"subscribe","feed":"heartbeat"}"#.to_string(),
        ]
    }

    fn book_seq_contiguous(&self) -> bool {
        true
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let hdr: KrakenHeader<'_> = match serde_json::from_slice(bytes) {
            Ok(h) => h,
            Err(err) => return ParseOutcome::Error(format!("kraken header: {err}")),
        };

        if let Some(event) = hdr.event {
            return match event {
                "info" | "subscribed" | "unsubscribed" => ParseOutcome::Control,
                "alert" | "error" => ParseOutcome::Error(format!(
                    "kraken {event}: {}",
                    hdr.message.unwrap_or("unknown")
                )),
                _ => ParseOutcome::Control,
            };
        }

        let Some(feed) = hdr.feed else {
            return ParseOutcome::Error("kraken frame missing event and feed".to_string());
        };

        match feed {
            "heartbeat" => ParseOutcome::Control,
            "book" => {
                let d: KrakenBookDelta<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("kraken book: {err}")),
                };
                let Some(symbol) = resolve_kraken_product(registry, d.product_id) else {
                    return ParseOutcome::Error(format!(
                        "unknown kraken product '{}'",
                        d.product_id
                    ));
                };
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(d.price), parse_raw_fixed_e8(d.qty))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid kraken book numbers price={} qty={}",
                        d.price.get(),
                        d.qty.get()
                    ));
                };
                let side = match d.side {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => return ParseOutcome::Error(format!("unknown kraken side '{other}'")),
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = d.timestamp.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::KrakenFutures,
                    symbol,
                    seq: d.seq,
                    timings: e_timings,
                    payload: MarketEvent::BookDelta {
                        side,
                        price,
                        qty,
                        is_last_in_batch: true,
                    },
                });
                ParseOutcome::Events(1)
            }
            "book_snapshot" => {
                let snap: KrakenBookSnapshot<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("kraken book_snapshot: {err}")),
                };
                let Some(symbol) = resolve_kraken_product(registry, snap.product_id) else {
                    return ParseOutcome::Error(format!(
                        "unknown kraken product '{}'",
                        snap.product_id
                    ));
                };
                let mut bids = Vec::with_capacity(snap.bids.len());
                for lvl in &snap.bids {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(lvl.price), parse_raw_fixed_e8(lvl.qty))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid kraken snapshot bid price={} qty={}",
                            lvl.price.get(),
                            lvl.qty.get()
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(snap.asks.len());
                for lvl in &snap.asks {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(lvl.price), parse_raw_fixed_e8(lvl.qty))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid kraken snapshot ask price={} qty={}",
                            lvl.price.get(),
                            lvl.qty.get()
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = snap.timestamp.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::KrakenFutures,
                    symbol,
                    seq: snap.seq,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                ParseOutcome::Events(1)
            }
            "trade" => {
                let tr: KrakenTrade<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("kraken trade: {err}")),
                };
                emit_kraken_trade(&tr, registry, timings, out)
            }
            "trade_snapshot" => {
                let snap: KrakenTradeSnapshot<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!("kraken trade_snapshot: {err}"));
                    }
                };
                let mut emitted = 0usize;
                for tr in &snap.trades {
                    match emit_kraken_trade(tr, registry, timings, out) {
                        ParseOutcome::Events(n) => emitted += n,
                        err => return err,
                    }
                }
                ParseOutcome::Events(emitted)
            }
            "ticker" => {
                let tick: KrakenTicker<'_> = match serde_json::from_slice(bytes) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("kraken ticker: {err}")),
                };
                let Some(symbol) = resolve_kraken_product(registry, tick.product_id) else {
                    return ParseOutcome::Error(format!(
                        "unknown kraken product '{}'",
                        tick.product_id
                    ));
                };
                let (Some(bid_raw), Some(bid_size_raw), Some(ask_raw), Some(ask_size_raw)) =
                    (tick.bid, tick.bid_size, tick.ask, tick.ask_size)
                else {
                    return ParseOutcome::Error(format!(
                        "kraken ticker {} missing bid/bid_size/ask/ask_size (bid={} bid_size={} ask={} ask_size={})",
                        tick.product_id,
                        tick.bid.is_some(),
                        tick.bid_size.is_some(),
                        tick.ask.is_some(),
                        tick.ask_size.is_some()
                    ));
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_raw_fixed_e8(bid_raw),
                    parse_raw_fixed_e8(bid_size_raw),
                    parse_raw_fixed_e8(ask_raw),
                    parse_raw_fixed_e8(ask_size_raw),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid kraken ticker numbers bid={} bid_size={} ask={} ask_size={}",
                        bid_raw.get(),
                        bid_size_raw.get(),
                        ask_raw.get(),
                        ask_size_raw.get()
                    ));
                };
                let Some(time_ms) = tick.time else {
                    return ParseOutcome::Error(format!(
                        "kraken ticker {} missing time",
                        tick.product_id
                    ));
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = time_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::KrakenFutures,
                    symbol,
                    seq: 0,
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
            "ticker_lite" => ParseOutcome::Error(
                "kraken ticker_lite carries no bid/ask sizes; only the sized `ticker` feed is supported"
                    .to_string(),
            ),
            other => ParseOutcome::Error(format!("unexpected kraken feed '{other}'")),
        }
    }
}

fn emit_kraken_trade(
    tr: &KrakenTrade<'_>,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let Some(symbol) = resolve_kraken_product(registry, tr.product_id) else {
        return ParseOutcome::Error(format!("unknown kraken product '{}'", tr.product_id));
    };
    let (Some(price), Some(qty)) = (parse_raw_fixed_e8(tr.price), parse_raw_fixed_e8(tr.qty))
    else {
        return ParseOutcome::Error(format!(
            "invalid kraken trade numbers price={} qty={}",
            tr.price.get(),
            tr.qty.get()
        ));
    };
    let aggressor_side = match tr.side {
        "buy" => Side::Bid,
        "sell" => Side::Ask,
        other => return ParseOutcome::Error(format!("unknown kraken trade side '{other}'")),
    };
    let trade_id = tr.uid.map(parse_or_hash_id).unwrap_or(tr.seq);
    let mut e_timings = timings;
    e_timings.exchange_ts_ns = tr.time.saturating_mul(1_000_000);
    out.push(NormalizedEvent {
        venue: VenueId::KrakenFutures,
        symbol,
        seq: tr.seq,
        timings: e_timings,
        payload: MarketEvent::Trade {
            price,
            qty,
            aggressor_side,
            trade_id,
        },
    });
    ParseOutcome::Events(1)
}
