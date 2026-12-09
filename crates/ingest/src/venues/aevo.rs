use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, parse_or_hash_id, resolve_usd_or_base_symbol};

const AEVO_WS: &str = "wss://ws.aevo.xyz";

/// Aevo perpetuals adapter (`book-ticker:<BASE>-PERP` + `trades:<BASE>-PERP`).
///
/// Protocol notes (captured live 2026-12-09 UTC, see `docs/venue_ws_specs.md`):
/// - One `{"op":"subscribe","data":[...]}` per symbol: Aevo rejects a whole subscribe batch with
///   `{"error":"CHANNEL_NOT_FOUND","data":[...]}` if any channel in it is unknown, so batching
///   symbols would let one unlisted coin silence every other one.
/// - Acks are `{"data":["book-ticker:BTC-PERP",...]}`; `{"op":"ping"}` answers
///   `{"data":{"success":true,"timestamp":"<ns>"}}`. Connections idle for 15 min (no client
///   operation) are dropped, so the adapter pings every 30 s.
/// - `book-ticker` and `trades` timestamps are **nanosecond** decimal strings (19 digits).
/// - `book-ticker` has no sequence number; its `timestamp` is identical across sockets for the
///   same update (193/193 shared updates on two live sockets), so `seq = 0` hash dedup is exact.
///   Each socket's first frame after subscribing is a snapshot stamped at subscribe time.
/// - `trades.side` is the **taker** side (15/15 live prints hit the prior touch on that side);
///   `trade_id` is an opaque base58 string, so it is FNV-hashed and `seq = 0`.
/// - Unthrottled `orderbook:`/`ticker:` channels return `CHANNEL_NOT_FOUND`; only the
///   `orderbook-100ms`/`ticker-500ms` throttled variants exist, both slower than `book-ticker`.
pub struct AevoAdapter;

#[derive(Deserialize)]
struct AevoEnvelope<'a> {
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

/// `{"op":"ping"}` response payload.
#[derive(Deserialize)]
struct AevoOpResult {
    success: bool,
}

#[derive(Deserialize)]
struct AevoLevel<'a> {
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    amount: &'a str,
}

#[derive(Deserialize)]
struct AevoBookTicker<'a> {
    #[serde(borrow)]
    instrument_name: &'a str,
    #[serde(borrow)]
    bid: AevoLevel<'a>,
    #[serde(borrow)]
    ask: AevoLevel<'a>,
}

#[derive(Deserialize)]
struct AevoBookTickerData<'a> {
    /// Book update time, nanoseconds since epoch as a decimal string.
    #[serde(borrow)]
    timestamp: &'a str,
    #[serde(borrow)]
    tickers: Vec<AevoBookTicker<'a>>,
}

#[derive(Deserialize)]
struct AevoTrade<'a> {
    #[serde(borrow)]
    trade_id: &'a str,
    #[serde(borrow)]
    instrument_name: &'a str,
    /// Taker side: `"buy"` lifted the ask, `"sell"` hit the bid.
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    amount: &'a str,
    /// Match time, nanoseconds since epoch as a decimal string.
    #[serde(borrow)]
    created_timestamp: &'a str,
}

fn canonical_to_aevo_instrument(sym: &str) -> String {
    format!("{}-PERP", canonical_base(sym).to_ascii_uppercase())
}

/// Smallest 19-digit epoch-nanosecond value (2001-09-09 UTC).
const MIN_EPOCH_NS: i64 = 1_000_000_000_000_000_000;

/// Parses a 19-digit nanosecond epoch string. Shorter values mean Aevo changed units, which must
/// surface as a parse error rather than a timestamp off by 10^3..10^9. Signs (`-`, `+`, which
/// `str::parse` would accept) and zero-padded values are rejected as well.
#[inline]
fn parse_epoch_ns(s: &str) -> Option<i64> {
    if s.len() != 19 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok().filter(|&ts| ts >= MIN_EPOCH_NS)
}

impl AevoAdapter {
    fn parse_book_ticker(
        raw: &RawValue,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let data: AevoBookTickerData<'_> = match serde_json::from_str(raw.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("aevo book-ticker: {err}")),
        };
        let Some(exchange_ts_ns) = parse_epoch_ns(data.timestamp) else {
            return ParseOutcome::Error(format!(
                "aevo book-ticker timestamp '{}' is not 19-digit epoch ns",
                data.timestamp
            ));
        };
        if data.tickers.is_empty() {
            return ParseOutcome::Error("aevo book-ticker with empty tickers".to_string());
        }
        let start = out.len();
        for t in &data.tickers {
            let Some(symbol) = resolve_usd_or_base_symbol(registry, t.instrument_name) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "unknown aevo instrument '{}'",
                    t.instrument_name
                ));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(t.bid.price.as_bytes()),
                parse_fixed_e8(t.bid.amount.as_bytes()),
                parse_fixed_e8(t.ask.price.as_bytes()),
                parse_fixed_e8(t.ask.amount.as_bytes()),
            ) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "invalid aevo book-ticker {} bid={}@{} ask={}@{}",
                    t.instrument_name, t.bid.amount, t.bid.price, t.ask.amount, t.ask.price
                ));
            };
            if bid_px <= 0 || bid_qty <= 0 || ask_px <= 0 || ask_qty <= 0 {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "non-positive aevo book-ticker {} bid={}@{} ask={}@{}",
                    t.instrument_name, t.bid.amount, t.bid.price, t.ask.amount, t.ask.price
                ));
            }
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = exchange_ts_ns;
            out.push(NormalizedEvent {
                venue: VenueId::Aevo,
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
        }
        ParseOutcome::Events(out.len() - start)
    }

    fn parse_trade(
        raw: &RawValue,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let tr: AevoTrade<'_> = match serde_json::from_str(raw.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("aevo trade: {err}")),
        };
        let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.instrument_name) else {
            return ParseOutcome::Error(format!(
                "unknown aevo instrument '{}'",
                tr.instrument_name
            ));
        };
        let aggressor_side = match tr.side {
            "buy" => Side::Bid,
            "sell" => Side::Ask,
            other => return ParseOutcome::Error(format!("aevo trade side '{other}'")),
        };
        let (Some(price), Some(qty)) = (
            parse_fixed_e8(tr.price.as_bytes()),
            parse_fixed_e8(tr.amount.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid aevo trade price={} amount={}",
                tr.price, tr.amount
            ));
        };
        if price <= 0 || qty <= 0 {
            return ParseOutcome::Error(format!(
                "non-positive aevo trade price={} amount={}",
                tr.price, tr.amount
            ));
        }
        let Some(exchange_ts_ns) = parse_epoch_ns(tr.created_timestamp) else {
            return ParseOutcome::Error(format!(
                "aevo trade created_timestamp '{}' is not 19-digit epoch ns",
                tr.created_timestamp
            ));
        };
        if tr.trade_id.is_empty() {
            return ParseOutcome::Error("aevo trade with empty trade_id".to_string());
        }
        let mut e_timings = timings;
        e_timings.exchange_ts_ns = exchange_ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::Aevo,
            symbol,
            seq: 0,
            timings: e_timings,
            payload: MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                trade_id: parse_or_hash_id(tr.trade_id),
            },
        });
        ParseOutcome::Events(1)
    }
}

impl VenueAdapter for AevoAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Aevo
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![AEVO_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        // Several canonical symbols (`BTC-USDT`, `BTC-USDC`) map to one Aevo instrument; subscribe
        // to it once.
        let mut instruments: Vec<String> = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let inst = canonical_to_aevo_instrument(sym);
            if !instruments.contains(&inst) {
                instruments.push(inst);
            }
        }
        instruments
            .iter()
            .map(|inst| {
                format!(r#"{{"op":"subscribe","data":["book-ticker:{inst}","trades:{inst}"]}}"#)
            })
            .collect()
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(30))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"op":"ping"}"#.to_string())
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: AevoEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("aevo envelope: {err}")),
        };

        if let Some(err) = env.error {
            let data = env.data.map_or("null", RawValue::get);
            return ParseOutcome::Error(format!("aevo error {} for {data}", err.get()));
        }

        let Some(data) = env.data else {
            return ParseOutcome::Error("aevo frame missing data".to_string());
        };

        let Some(channel) = env.channel else {
            // Control frames carry no channel: a subscribe ack lists the channels as a JSON array,
            // a ping response is an object with `success`.
            if data.get().starts_with('[') {
                return ParseOutcome::Control;
            }
            return match serde_json::from_str::<AevoOpResult>(data.get()) {
                Ok(AevoOpResult { success: true }) => ParseOutcome::Control,
                Ok(AevoOpResult { success: false }) => {
                    ParseOutcome::Error(format!("aevo operation failed: {}", data.get()))
                }
                Err(err) => ParseOutcome::Error(format!("aevo control frame: {err}")),
            };
        };

        if channel.starts_with("book-ticker:") {
            return Self::parse_book_ticker(data, registry, timings, out);
        }
        if channel.starts_with("trades:") {
            return Self::parse_trade(data, registry, timings, out);
        }
        ParseOutcome::Error(format!("unexpected aevo channel '{channel}'"))
    }
}
