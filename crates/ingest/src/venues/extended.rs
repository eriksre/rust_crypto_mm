use mm_core::{
    EventTimings, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolRegistry,
    VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};
use crate::venues::{canonical_base, epoch_ms_to_ns, resolve_usd_or_base_symbol};

const EXTENDED_STREAM_BASE: &str =
    "wss://api.starknet.extended.exchange/stream.extended.exchange/v1";

/// Per-connection `seq` of the historical trade replay every `publicTrades` socket receives
/// first on (re)connect.
const CONNECT_REPLAY_SEQ: u64 = 1;

/// Extended (ex-x10, Starknet) perpetuals adapter: `orderbooks/<BASE>-USD?depth=1` (BBO) +
/// `publicTrades/<BASE>-USD`.
///
/// Protocol notes (captured live 2026-12-09 UTC, see `docs/venue_ws_specs.md`):
/// - The stream is chosen by URL path; there is no subscribe message. Each symbol therefore needs
///   two URLs, and every URL becomes its own racing group of sockets.
/// - The ALB rejects upgrades without a `User-Agent` (HTTP 403); `crate::ws` always sends one.
/// - An unlisted market upgrades fine and then sends nothing (no error frame).
/// - `?depth=1` pushes a full one-level `SNAPSHOT` (`"d":"1"`) every ~10 ms. Top-level `ts` is
///   epoch **milliseconds**.
/// - Top-level `seq` is a **per-connection** counter starting at 1 (two sockets carried the same
///   `ts`/payload as `seq` 35 and `seq` 1), so it is never a dedup key. Every event emits
///   `seq = 0` and dedups on `(exchange_ts, payload)`, which matched exactly across sockets.
/// - Every `publicTrades` (re)connect first sends the last 50 trades as one frame with `seq` 1,
///   up to minutes old. That frame is a `Control`: emitting it would replay stale prints into
///   strategies and recordings and book minutes of fake "latency saved" when a second socket's
///   replay duplicates trades the first socket already delivered live.
/// - Trades: `S` is the **taker** side (401/410 live prints hit that side's touch; the rest swept
///   several levels). `T` is epoch ms. `i` is a snowflake-style id that jumps by about 2^22 per
///   millisecond, so it cannot serve as `seq` (every print would count as a sequence gap and
///   any reordering across sockets would fall outside the 64-entry window). It is kept as
///   `trade_id`, which the dedup hash includes, so same-millisecond prints with identical
///   price, size and side stay distinct.
/// - `tT = DELEVERAGE` (auto-deleveraging at the bankruptcy price, off the order book) is skipped
///   because it is not a market print; `TRADE` and `LIQUIDATION` are emitted.
/// - Server sends an RFC 6455 ping every 15 s and expects a pong within 10 s (handled by
///   `racer.rs`).
/// - Depth-1 snapshots and live trades are parsed in one zero-allocation pass ([`JsonCursor`]);
///   anything unusual (an error case, the connect replay, an escaped string) is re-parsed by the
///   typed `serde_json` path, which owns every error message.
///
/// Opt-in [`ExtraStreams`]: `liquidations` also emits a [`MarketEvent::Liquidation`] (fill
/// price, taker side `S`, snowflake id) for every live `tT = LIQUIDATION` print, which stays on
/// the trade tape as a `Trade` too. `funding` is ignored (`prices/mark` and `funding/` are
/// separate per-market sockets, not wired yet).
#[derive(Debug, Clone, Copy, Default)]
pub struct ExtendedAdapter {
    extra: ExtraStreams,
}

impl ExtendedAdapter {
    pub fn new(extra: ExtraStreams) -> Self {
        Self { extra }
    }
}

#[derive(Deserialize)]
struct ExtendedEnvelope<'a> {
    /// `SNAPSHOT`/`DELTA` for order books; absent on `publicTrades`.
    #[serde(borrow, rename = "type")]
    msg_type: Option<&'a str>,
    #[serde(borrow)]
    data: &'a RawValue,
    /// Message generation time, epoch milliseconds. Required on order-book frames; trades carry
    /// their own match time `T`.
    ts: Option<i64>,
    /// Per-connection message counter (1 = first frame on this socket). Only used to recognise
    /// the connect-time trade replay; never copied into `NormalizedEvent::seq`.
    seq: Option<u64>,
}

#[derive(Deserialize)]
struct ExtendedLevel<'a> {
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
}

/// `?depth=1` order-book snapshot. The fixed one-element arrays reject an empty side or a
/// multi-level book instead of silently picking a level.
#[derive(Deserialize)]
struct ExtendedDepth1<'a> {
    #[serde(borrow)]
    m: &'a str,
    #[serde(borrow)]
    b: [ExtendedLevel<'a>; 1],
    #[serde(borrow)]
    a: [ExtendedLevel<'a>; 1],
    /// Book depth marker: `"1"` for `?depth=1`, `"f"` for the full book.
    #[serde(borrow)]
    d: &'a str,
}

#[derive(Deserialize)]
struct ExtendedTrade<'a> {
    i: u64,
    #[serde(borrow)]
    m: &'a str,
    /// Taker side: `BUY` or `SELL`.
    #[serde(borrow, rename = "S")]
    side: &'a str,
    /// `TRADE`, `LIQUIDATION`, or `DELEVERAGE`.
    #[serde(borrow, rename = "tT")]
    trade_type: &'a str,
    /// Match time, epoch milliseconds.
    #[serde(rename = "T")]
    trade_ts_ms: i64,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
}

fn canonical_to_extended_market(sym: &str) -> String {
    format!("{}-USD", canonical_base(sym).to_ascii_uppercase())
}

impl ExtendedAdapter {
    fn parse_bbo(
        data: &RawValue,
        ts_ms: Option<i64>,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let book: ExtendedDepth1<'_> = match serde_json::from_str(data.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("extended depth-1 snapshot: {err}")),
        };
        if book.d != "1" {
            return ParseOutcome::Error(format!(
                "extended SNAPSHOT for {} has depth '{}', adapter only subscribes ?depth=1",
                book.m, book.d
            ));
        }
        let Some(symbol) = resolve_usd_or_base_symbol(registry, book.m) else {
            return ParseOutcome::Error(format!("unknown extended market '{}'", book.m));
        };
        let Some(ts_ms) = ts_ms else {
            return ParseOutcome::Error(format!("extended SNAPSHOT for {} missing ts", book.m));
        };
        let Some(exchange_ts_ns) = epoch_ms_to_ns(ts_ms) else {
            return ParseOutcome::Error(format!("extended ts {ts_ms} is not 13-digit epoch ms"));
        };
        let [bid] = &book.b;
        let [ask] = &book.a;
        let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
            parse_fixed_e8(bid.p.as_bytes()),
            parse_fixed_e8(bid.q.as_bytes()),
            parse_fixed_e8(ask.p.as_bytes()),
            parse_fixed_e8(ask.q.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid extended BBO {} bid={}@{} ask={}@{}",
                book.m, bid.q, bid.p, ask.q, ask.p
            ));
        };
        if bid_px <= 0 || bid_qty <= 0 || ask_px <= 0 || ask_qty <= 0 {
            return ParseOutcome::Error(format!(
                "non-positive extended BBO {} bid={}@{} ask={}@{}",
                book.m, bid.q, bid.p, ask.q, ask.p
            ));
        }
        let mut e_timings = timings;
        e_timings.exchange_ts_ns = exchange_ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::Extended,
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

    fn parse_trades(
        &self,
        data: &RawValue,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let trades: Vec<ExtendedTrade<'_>> = match serde_json::from_str(data.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("extended publicTrades: {err}")),
        };
        if trades.is_empty() {
            return ParseOutcome::Error("extended publicTrades frame with no trades".to_string());
        }
        let start = out.len();
        for tr in &trades {
            if tr.i == 0 {
                out.truncate(start);
                return ParseOutcome::Error(format!("extended trade with id 0 on {}", tr.m));
            }
            let is_liquidation = match tr.trade_type {
                "TRADE" => false,
                "LIQUIDATION" => true,
                "DELEVERAGE" => continue,
                other => {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "extended trade {} has unknown tT '{other}'",
                        tr.i
                    ));
                }
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.m) else {
                out.truncate(start);
                return ParseOutcome::Error(format!("unknown extended market '{}'", tr.m));
            };
            let aggressor_side = match tr.side {
                "BUY" => Side::Bid,
                "SELL" => Side::Ask,
                other => {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "extended trade {} has side '{other}'",
                        tr.i
                    ));
                }
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "invalid extended trade {} p={} q={}",
                    tr.i, tr.p, tr.q
                ));
            };
            if price <= 0 || qty <= 0 {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "non-positive extended trade {} p={} q={}",
                    tr.i, tr.p, tr.q
                ));
            }
            let Some(exchange_ts_ns) = epoch_ms_to_ns(tr.trade_ts_ms) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "extended trade {} T {} is not 13-digit epoch ms",
                    tr.i, tr.trade_ts_ms
                ));
            };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = exchange_ts_ns;
            out.push(NormalizedEvent {
                venue: VenueId::Extended,
                symbol,
                // Snowflake ids are not a contiguous sequence; dedup hashes `(T, payload)`
                // instead, and the payload carries `i` as `trade_id`.
                seq: 0,
                timings: e_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: tr.i,
                },
            });
            if is_liquidation && self.extra.liquidations {
                out.push(NormalizedEvent {
                    venue: VenueId::Extended,
                    symbol,
                    seq: 0,
                    timings: e_timings,
                    payload: MarketEvent::Liquidation {
                        side: aggressor_side,
                        price,
                        price_kind: LiquidationPriceKind::Fill,
                        qty,
                        trade_id: Some(tr.i),
                    },
                });
            }
        }
        match out.len() - start {
            // Every entry was an off-book DELEVERAGE fill.
            0 => ParseOutcome::Control,
            n => ParseOutcome::Events(n),
        }
    }
}

impl VenueAdapter for ExtendedAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Extended
    }

    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        // Several canonical symbols (`BTC-USDT`, `BTC-USDC`) map to one Extended market; opening
        // its streams twice would only double the sockets and duplicates.
        let mut markets: Vec<String> = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let market = canonical_to_extended_market(sym);
            if !markets.contains(&market) {
                markets.push(market);
            }
        }
        let mut urls = Vec::with_capacity(markets.len() * 2);
        for market in &markets {
            urls.push(format!(
                "{EXTENDED_STREAM_BASE}/orderbooks/{market}?depth=1"
            ));
            urls.push(format!("{EXTENDED_STREAM_BASE}/publicTrades/{market}"));
        }
        urls
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        Vec::new()
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let start_len = out.len();
        match self.parse_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                self.parse_serde(bytes, registry, timings, out)
            }
        }
    }
}

impl ExtendedAdapter {
    #[cold]
    fn parse_serde(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: ExtendedEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("extended envelope: {err}")),
        };
        match env.msg_type {
            Some("SNAPSHOT") => Self::parse_bbo(env.data, env.ts, registry, timings, out),
            None => match env.seq {
                // Connect-time replay of the last 50 trades: history, not live prints.
                // Verify `data` is a JSON array so error/status/non-trade frames with seq=1
                // fail loudly rather than being silently swallowed as Control.
                Some(CONNECT_REPLAY_SEQ) if env.data.get().starts_with('[') => {
                    ParseOutcome::Control
                }
                Some(CONNECT_REPLAY_SEQ) => ParseOutcome::Error(
                    "extended seq=1 frame without type has non-array data payload".to_string(),
                ),
                Some(seq) if seq > CONNECT_REPLAY_SEQ => {
                    self.parse_trades(env.data, registry, timings, out)
                }
                Some(seq) => ParseOutcome::Error(format!(
                    "extended publicTrades frame has seq {seq}; per-connection seq starts at 1"
                )),
                None => ParseOutcome::Error(
                    "extended publicTrades frame missing seq; cannot tell the connect replay \
                     from live trades"
                        .to_string(),
                ),
            },
            Some(other) => ParseOutcome::Error(format!(
                "unexpected extended message type '{other}' (adapter subscribes depth-1 \
                 snapshots and publicTrades only)"
            )),
        }
    }
}

impl ExtendedAdapter {
    /// Zero-allocation pass over a valid depth-1 snapshot or live trade frame. Returns
    /// `NeedsFallback` for anything else so `parse_serde` reports it.
    #[inline]
    fn parse_fast(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> Result<ParseOutcome, FastJsonErr> {
        let mut cur = JsonCursor::new(bytes);
        let mut msg_type: Option<&[u8]> = None;
        let mut data: Option<&[u8]> = None;
        let mut ts: Option<i64> = None;
        let mut seq: Option<u64> = None;
        cur.read_object(|k, c| match k {
            b"type" => {
                msg_type = Some(c.read_raw_str()?);
                Ok(())
            }
            b"data" => {
                data = Some(c.read_raw_value()?);
                Ok(())
            }
            b"ts" => {
                ts = Some(c.read_i64()?);
                Ok(())
            }
            b"seq" => {
                seq = Some(c.read_u64()?);
                Ok(())
            }
            _ => c.skip_value(),
        })?;
        cur.expect_eof()?;
        let data = data.ok_or(FastJsonErr::NeedsFallback)?;
        match (msg_type, seq) {
            (Some(b"SNAPSHOT"), _) => {
                let ts_ns = ts.and_then(epoch_ms_to_ns).ok_or(FastJsonErr::NeedsFallback)?;
                fast_depth1(data, ts_ns, registry, timings, out)
            }
            (None, Some(seq)) if seq > CONNECT_REPLAY_SEQ => {
                self.fast_trades(data, registry, timings, out)
            }
            _ => Err(FastJsonErr::NeedsFallback),
        }
    }

    fn fast_trades(
        &self,
        data: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> Result<ParseOutcome, FastJsonErr> {
        let start = out.len();
        let mut cur = JsonCursor::new(data);
        cur.read_array(|tc| {
            let mut i: Option<u64> = None;
            let mut m: Option<&str> = None;
            let mut side: Option<&[u8]> = None;
            let mut trade_type: Option<&[u8]> = None;
            let mut t_ms: Option<i64> = None;
            let mut p: Option<&[u8]> = None;
            let mut q: Option<&[u8]> = None;
            tc.read_object(|k, fc| match k {
                b"i" => {
                    i = Some(fc.read_u64()?);
                    Ok(())
                }
                b"m" => {
                    m = Some(fc.read_str()?);
                    Ok(())
                }
                b"S" => {
                    side = Some(fc.read_raw_str()?);
                    Ok(())
                }
                b"tT" => {
                    trade_type = Some(fc.read_raw_str()?);
                    Ok(())
                }
                b"T" => {
                    t_ms = Some(fc.read_i64()?);
                    Ok(())
                }
                b"p" => {
                    p = Some(fc.read_raw_str()?);
                    Ok(())
                }
                b"q" => {
                    q = Some(fc.read_raw_str()?);
                    Ok(())
                }
                _ => fc.skip_value(),
            })?;
            let (Some(i), Some(m), Some(side), Some(trade_type), Some(t_ms), Some(p), Some(q)) =
                (i, m, side, trade_type, t_ms, p, q)
            else {
                return Err(FastJsonErr::NeedsFallback);
            };
            let is_liquidation = match trade_type {
                b"TRADE" => false,
                b"LIQUIDATION" => true,
                b"DELEVERAGE" => return Ok(()),
                _ => return Err(FastJsonErr::NeedsFallback),
            };
            let aggressor_side = match side {
                b"BUY" => Side::Bid,
                b"SELL" => Side::Ask,
                _ => return Err(FastJsonErr::NeedsFallback),
            };
            let symbol =
                resolve_usd_or_base_symbol(registry, m).ok_or(FastJsonErr::NeedsFallback)?;
            let (Some(price), Some(qty)) = (parse_fixed_e8(p), parse_fixed_e8(q)) else {
                return Err(FastJsonErr::NeedsFallback);
            };
            let exchange_ts_ns = epoch_ms_to_ns(t_ms).ok_or(FastJsonErr::NeedsFallback)?;
            if i == 0 || price <= 0 || qty <= 0 {
                return Err(FastJsonErr::NeedsFallback);
            }
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = exchange_ts_ns;
            out.push(NormalizedEvent {
                venue: VenueId::Extended,
                symbol,
                seq: 0,
                timings: e_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: i,
                },
            });
            if is_liquidation && self.extra.liquidations {
                out.push(NormalizedEvent {
                    venue: VenueId::Extended,
                    symbol,
                    seq: 0,
                    timings: e_timings,
                    payload: MarketEvent::Liquidation {
                        side: aggressor_side,
                        price,
                        price_kind: LiquidationPriceKind::Fill,
                        qty,
                        trade_id: Some(i),
                    },
                });
            }
            Ok(())
        })?;
        cur.expect_eof()?;
        match out.len() - start {
            // Empty array, or only off-book DELEVERAGE fills: let the typed path decide.
            0 => Err(FastJsonErr::NeedsFallback),
            n => Ok(ParseOutcome::Events(n)),
        }
    }
}

/// Valid `?depth=1` snapshot: exactly one positive level per side.
fn fast_depth1(
    data: &[u8],
    exchange_ts_ns: i64,
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(data);
    let mut m: Option<&str> = None;
    let mut d: Option<&[u8]> = None;
    let mut bid: Option<(&[u8], &[u8])> = None;
    let mut ask: Option<(&[u8], &[u8])> = None;
    cur.read_object(|k, c| match k {
        b"m" => {
            m = Some(c.read_str()?);
            Ok(())
        }
        b"d" => {
            d = Some(c.read_raw_str()?);
            Ok(())
        }
        b"b" | b"a" => {
            let mut level: Option<(&[u8], &[u8])> = None;
            let mut count = 0usize;
            c.read_array(|lc| {
                count += 1;
                let mut p: Option<&[u8]> = None;
                let mut q: Option<&[u8]> = None;
                lc.read_object(|lk, vc| match lk {
                    b"p" => {
                        p = Some(vc.read_raw_str()?);
                        Ok(())
                    }
                    b"q" => {
                        q = Some(vc.read_raw_str()?);
                        Ok(())
                    }
                    _ => vc.skip_value(),
                })?;
                level = p.zip(q);
                Ok(())
            })?;
            if count != 1 {
                return Err(FastJsonErr::NeedsFallback);
            }
            if k == b"b" {
                bid = level;
            } else {
                ask = level;
            }
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    let (Some(m), Some(b"1"), Some((bp, bq)), Some((ap, aq))) = (m, d, bid, ask) else {
        return Err(FastJsonErr::NeedsFallback);
    };
    let symbol = resolve_usd_or_base_symbol(registry, m).ok_or(FastJsonErr::NeedsFallback)?;
    let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
        parse_fixed_e8(bp),
        parse_fixed_e8(bq),
        parse_fixed_e8(ap),
        parse_fixed_e8(aq),
    ) else {
        return Err(FastJsonErr::NeedsFallback);
    };
    if bid_px <= 0 || bid_qty <= 0 || ask_px <= 0 || ask_qty <= 0 {
        return Err(FastJsonErr::NeedsFallback);
    }
    timings.exchange_ts_ns = exchange_ts_ns;
    out.push(NormalizedEvent {
        venue: VenueId::Extended,
        symbol,
        seq: 0,
        timings,
        payload: MarketEvent::Bbo {
            bid_px,
            bid_qty,
            ask_px,
            ask_qty,
        },
    });
    Ok(ParseOutcome::Events(1))
}

#[cfg(test)]
mod tests {
    use crate::venues::epoch_ms_to_ns;

    #[test]
    fn epoch_ms_to_ns_rejects_values_that_overflow_nanoseconds() {
        assert_eq!(
            epoch_ms_to_ns(1_796_826_496_641),
            Some(1_796_826_496_641_000_000)
        );
        // Largest millisecond value whose nanosecond form still fits in i64.
        assert_eq!(
            epoch_ms_to_ns(9_223_372_036_854),
            Some(9_223_372_036_854_000_000)
        );
        assert_eq!(epoch_ms_to_ns(9_223_372_036_855), None);
        assert_eq!(epoch_ms_to_ns(9_500_000_000_000), None);
        assert_eq!(epoch_ms_to_ns(9_999_999_999_999), None);
        assert_eq!(epoch_ms_to_ns(999_999_999_999), None);
        assert_eq!(epoch_ms_to_ns(-1_796_826_496_641), None);
    }
}
