use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};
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
/// - An empty book side (`null`, or price `"0"` with amount `"0"`) is a one-sided book on a thin
///   market, not a malformed frame: it is emitted with that side as `(0, 0)`, the convention
///   every consumer reads as "no two-sided quote" (Hyperliquid's one-sided `bbo` does the same),
///   so the previous quote is cleared rather than left standing. A zero price with a non-zero
///   size (or the reverse) is still an error.
/// - Valid `book-ticker` and `trades` frames are parsed in one zero-allocation pass
///   ([`JsonCursor`]); anything else falls back to the typed `serde_json` path, which owns every
///   error message.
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
    /// A level object, or `null` for an empty side. Required: a missing key is an error.
    #[serde(borrow)]
    bid: &'a RawValue,
    #[serde(borrow)]
    ask: &'a RawValue,
}

/// One side of a `book-ticker`: `Ok(None)` for an empty side, `Err` for a malformed level.
fn book_side(raw: &RawValue) -> Result<Option<(i64, i64, AevoLevel<'_>)>, String> {
    if raw.get() == "null" {
        return Ok(None);
    }
    let level: AevoLevel<'_> =
        serde_json::from_str(raw.get()).map_err(|err| format!("aevo book-ticker level: {err}"))?;
    let (Some(px), Some(qty)) = (
        parse_fixed_e8(level.price.as_bytes()),
        parse_fixed_e8(level.amount.as_bytes()),
    ) else {
        return Err(format!(
            "invalid aevo book-ticker level {}@{}",
            level.amount, level.price
        ));
    };
    if px == 0 && qty == 0 {
        return Ok(None);
    }
    Ok(Some((px, qty, level)))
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
            let (bid, ask) = match (book_side(t.bid), book_side(t.ask)) {
                (Ok(bid), Ok(ask)) => (bid, ask),
                (Err(msg), _) | (_, Err(msg)) => {
                    out.truncate(start);
                    return ParseOutcome::Error(format!("{msg} on {}", t.instrument_name));
                }
            };
            for (label, side) in [("bid", &bid), ("ask", &ask)] {
                if let Some((px, qty, level)) = side
                    && (*px <= 0 || *qty <= 0)
                {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "non-positive aevo book-ticker {} {label}={}@{}",
                        t.instrument_name, level.amount, level.price
                    ));
                }
            }
            // An empty side is (0, 0): "no two-sided quote" downstream.
            let (bid_px, bid_qty) = bid.map_or((0, 0), |(px, qty, _)| (px, qty));
            let (ask_px, ask_qty) = ask.map_or((0, 0), |(px, qty, _)| (px, qty));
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
        let start_len = out.len();
        match parse_aevo_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                Self::parse_serde(bytes, registry, timings, out)
            }
        }
    }
}

impl AevoAdapter {
    #[cold]
    fn parse_serde(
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

/// Zero-allocation pass over a valid two-sided `book-ticker` or a valid `trades` frame. Returns
/// `NeedsFallback` for anything else (control frames, errors, empty sides, bad values).
#[inline]
fn parse_aevo_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    #[derive(Clone, Copy)]
    enum Channel {
        BookTicker,
        Trades,
    }
    let mut cur = JsonCursor::new(bytes);
    let mut channel: Option<Channel> = None;
    let mut outcome: Option<ParseOutcome> = None;
    cur.read_object(|k, c| match k {
        b"channel" => {
            let ch = c.read_raw_str()?;
            channel = Some(if ch.starts_with(b"book-ticker:") {
                Channel::BookTicker
            } else if ch.starts_with(b"trades:") {
                Channel::Trades
            } else {
                return Err(FastJsonErr::NeedsFallback);
            });
            Ok(())
        }
        b"data" => {
            outcome = Some(match channel {
                Some(Channel::BookTicker) => fast_book_ticker(c, registry, timings, out)?,
                Some(Channel::Trades) => fast_trade(c, registry, timings, out)?,
                None => return Err(FastJsonErr::NeedsFallback),
            });
            Ok(())
        }
        // An `error` key (or anything the fast path does not know) goes to the typed path.
        b"error" => Err(FastJsonErr::NeedsFallback),
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    outcome.ok_or(FastJsonErr::NeedsFallback)
}

fn fast_level<'a>(c: &mut JsonCursor<'a>) -> Result<(i64, i64), FastJsonErr> {
    let mut px: Option<&[u8]> = None;
    let mut qty: Option<&[u8]> = None;
    c.read_object(|k, lc| match k {
        b"price" => {
            px = Some(lc.read_raw_str()?);
            Ok(())
        }
        b"amount" => {
            qty = Some(lc.read_raw_str()?);
            Ok(())
        }
        _ => lc.skip_value(),
    })?;
    match (px.and_then(parse_fixed_e8), qty.and_then(parse_fixed_e8)) {
        (Some(px), Some(qty)) if px > 0 && qty > 0 => Ok((px, qty)),
        _ => Err(FastJsonErr::NeedsFallback),
    }
}

fn fast_book_ticker(
    c: &mut JsonCursor<'_>,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let start = out.len();
    let mut exchange_ts_ns: Option<i64> = None;
    let mut saw_tickers = false;
    c.read_object(|k, dc| match k {
        b"timestamp" => {
            exchange_ts_ns = Some(parse_epoch_ns(dc.read_str()?).ok_or(FastJsonErr::NeedsFallback)?);
            Ok(())
        }
        b"tickers" => {
            // Tickers are pushed before `timestamp` is known only if Aevo reorders keys.
            let ts = exchange_ts_ns.ok_or(FastJsonErr::NeedsFallback)?;
            saw_tickers = true;
            dc.read_array(|tc| {
                let mut name: Option<&str> = None;
                let mut bid: Option<(i64, i64)> = None;
                let mut ask: Option<(i64, i64)> = None;
                tc.read_object(|tk, fc| match tk {
                    b"instrument_name" => {
                        name = Some(fc.read_str()?);
                        Ok(())
                    }
                    b"bid" => {
                        bid = Some(fast_level(fc)?);
                        Ok(())
                    }
                    b"ask" => {
                        ask = Some(fast_level(fc)?);
                        Ok(())
                    }
                    _ => fc.skip_value(),
                })?;
                let (Some(name), Some((bid_px, bid_qty)), Some((ask_px, ask_qty))) =
                    (name, bid, ask)
                else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                let symbol =
                    resolve_usd_or_base_symbol(registry, name).ok_or(FastJsonErr::NeedsFallback)?;
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts;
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
                Ok(())
            })
        }
        _ => dc.skip_value(),
    })?;
    if !saw_tickers || out.len() == start {
        return Err(FastJsonErr::NeedsFallback);
    }
    Ok(ParseOutcome::Events(out.len() - start))
}

fn fast_trade(
    c: &mut JsonCursor<'_>,
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut trade_id: Option<&str> = None;
    let mut name: Option<&str> = None;
    let mut side: Option<&[u8]> = None;
    let mut price: Option<&[u8]> = None;
    let mut amount: Option<&[u8]> = None;
    let mut created: Option<&str> = None;
    c.read_object(|k, fc| match k {
        b"trade_id" => {
            trade_id = Some(fc.read_str()?);
            Ok(())
        }
        b"instrument_name" => {
            name = Some(fc.read_str()?);
            Ok(())
        }
        b"side" => {
            side = Some(fc.read_raw_str()?);
            Ok(())
        }
        b"price" => {
            price = Some(fc.read_raw_str()?);
            Ok(())
        }
        b"amount" => {
            amount = Some(fc.read_raw_str()?);
            Ok(())
        }
        b"created_timestamp" => {
            created = Some(fc.read_str()?);
            Ok(())
        }
        _ => fc.skip_value(),
    })?;
    let (Some(trade_id), Some(name), Some(side), Some(price), Some(amount), Some(created)) =
        (trade_id, name, side, price, amount, created)
    else {
        return Err(FastJsonErr::NeedsFallback);
    };
    let aggressor_side = match side {
        b"buy" => Side::Bid,
        b"sell" => Side::Ask,
        _ => return Err(FastJsonErr::NeedsFallback),
    };
    let (Some(price), Some(qty), Some(exchange_ts_ns)) = (
        parse_fixed_e8(price),
        parse_fixed_e8(amount),
        parse_epoch_ns(created),
    ) else {
        return Err(FastJsonErr::NeedsFallback);
    };
    if price <= 0 || qty <= 0 || trade_id.is_empty() {
        return Err(FastJsonErr::NeedsFallback);
    }
    let symbol = resolve_usd_or_base_symbol(registry, name).ok_or(FastJsonErr::NeedsFallback)?;
    timings.exchange_ts_ns = exchange_ts_ns;
    out.push(NormalizedEvent {
        venue: VenueId::Aevo,
        symbol,
        seq: 0,
        timings,
        payload: MarketEvent::Trade {
            price,
            qty,
            aggressor_side,
            trade_id: parse_or_hash_id(trade_id),
        },
    });
    Ok(ParseOutcome::Events(1))
}
