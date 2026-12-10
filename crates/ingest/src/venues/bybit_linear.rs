use std::time::Duration;

use mm_core::{
    EventTimings, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolId,
    SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::conn_state::{ConnSymbolTable, conn_out_of_range};
use crate::venues::deriv::{
    MarkFundingState, MarkFundingUpdate, funding_fraction_e8, non_negative_qty, positive_px,
    positive_qty,
};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};
use crate::venues::{epoch_ms_to_ns, parse_or_hash_id};

const BYBIT_LINEAR_WS: &str = "wss://stream.bybit.com/v5/public/linear";
/// `req_id` prefix of the per-symbol extra-topic subscribe messages.
const EXTRA_REQ_ID_PREFIX: &str = "extra-";

/// Bybit v5 USDT Linear Perpetuals adapter (`orderbook.1` + `publicTrade`).
///
/// `orderbook.1` is turned into complete [`MarketEvent::Bbo`] events only. Bybit documents
/// `snapshot` and one-sided `delta` frames for it (live 2026-12-09: 85,591 frames over 4 minutes
/// on 18 symbols were all two-sided snapshots). A delta carries forward the side it does not
/// mention from the same connection's last top of book; a BBO that would be one-sided or crossed
/// is withheld and reported as a parse error instead.
///
/// The top of book is kept per `(conn_id, symbol)` in a [`ConnSymbolTable`]: each racing socket is
/// an independent replica of the feed, and sharing state would let a lagging socket's older update
/// overwrite a newer one. Each connection only ever locks its own slot (an index by `SymbolId`,
/// no hashing), so racing sockets never contend on the parse path. A connection's entries are
/// dropped when its socket closes ([`VenueAdapter::on_disconnect`]) and when a subscription is
/// acknowledged on it, so a reconnected socket never completes a delta with a level from the
/// previous session.
///
/// Opt-in [`ExtraStreams`] (each symbol's extra topics go in their own subscribe message: Bybit
/// rejects a whole subscribe batch if any topic in it is invalid, so a bad symbol can only lose
/// its own extra topics, never the BBO/trade subscription):
/// - `funding`: `tickers.<SYM>` -> [`MarketEvent::MarkFunding`] + [`MarketEvent::OpenInterest`].
///   The first frame is a snapshot; deltas list only changed fields (~10 Hz). Mark/index/funding
///   are merged per connection from that snapshot, and an event is emitted only when one of them
///   changes and all are known; open interest (`openInterest`, base asset) is emitted whenever a
///   frame carries it.
/// - `liquidations`: `allLiquidation.<SYM>` -> [`MarketEvent::Liquidation`] (500 ms batches).
///   Bybit documents `S` as the **position** side: `Buy` = a long was liquidated, i.e. a forced
///   sell (`Side::Ask`). `p` is the bankruptcy price, `v` the executed size. (The legacy
///   `liquidation.<SYM>` topic answers `handler not found`.)
#[derive(Default)]
pub struct BybitLinearAdapter {
    extra: ExtraStreams,
    tops: ConnSymbolTable<TopOfBook>,
    tickers: ConnSymbolTable<MarkFundingState>,
}

impl BybitLinearAdapter {
    pub fn new(extra: ExtraStreams) -> Self {
        Self {
            extra,
            ..Self::default()
        }
    }
}

/// Last known best level of each side, `(price, qty)` in fixed-point `1e-8`.
#[derive(Debug, Default, Clone, Copy)]
struct TopOfBook {
    bid: Option<(i64, i64)>,
    ask: Option<(i64, i64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BookFrameKind {
    Snapshot,
    Delta,
}

impl BookFrameKind {
    fn parse(raw: &[u8]) -> Option<Self> {
        match raw {
            b"snapshot" => Some(Self::Snapshot),
            b"delta" => Some(Self::Delta),
            _ => None,
        }
    }
}

/// Zero-size levels tracked per frame side. A depth-1 frame lists one or two; past this many, any
/// cached level may have been removed, so the side is treated as unknown.
const MAX_TRACKED_REMOVALS: usize = 8;

/// One side of an `orderbook.1` frame.
#[derive(Debug, Clone, Copy)]
struct SideUpdate {
    side: Side,
    /// Best listed level with a non-zero size (highest bid, lowest ask): the side's new best.
    best: Option<(i64, i64)>,
    /// Prices of the listed zero-size levels: those levels were removed.
    removed: [i64; MAX_TRACKED_REMOVALS],
    removed_len: usize,
    /// More removals than `removed` holds.
    removed_overflow: bool,
}

impl SideUpdate {
    fn new(side: Side) -> Self {
        Self {
            side,
            best: None,
            removed: [0; MAX_TRACKED_REMOVALS],
            removed_len: 0,
            removed_overflow: false,
        }
    }

    /// Adds one listed level. Callers have checked `px > 0 && qty >= 0`.
    #[inline]
    fn push(&mut self, px: i64, qty: i64) {
        if qty > 0 {
            // Ties take the later entry: the most recent size for that price.
            let better = self.best.is_none_or(|(best_px, _)| match self.side {
                Side::Bid => px >= best_px,
                Side::Ask => px <= best_px,
            });
            if better {
                self.best = Some((px, qty));
            }
        } else if self.removed_len < MAX_TRACKED_REMOVALS {
            self.removed[self.removed_len] = px;
            self.removed_len += 1;
        } else {
            self.removed_overflow = true;
        }
    }

    #[inline]
    fn removes(&self, px: i64) -> bool {
        self.removed_overflow || self.removed[..self.removed_len].contains(&px)
    }

    /// Applies a delta to the cached best level of this side: a listed non-zero level becomes the
    /// new best; otherwise a cached level the frame removed leaves the side unknown.
    #[inline]
    fn apply_delta(&self, cached: &mut Option<(i64, i64)>) {
        if let Some(best) = self.best {
            *cached = Some(best);
        } else if cached.is_some_and(|(px, _)| self.removes(px)) {
            *cached = None;
        }
    }
}

/// Fields of one `orderbook.1` frame, shared by the fast and `serde` parsers.
struct BookFrame<'a> {
    kind: BookFrameKind,
    venue_symbol: &'a str,
    symbol: SymbolId,
    seq: u64,
    bid: SideUpdate,
    ask: SideUpdate,
}

#[derive(Deserialize)]
struct BybitEnvelope<'a> {
    #[serde(borrow)]
    op: Option<&'a str>,
    /// Echo of the subscribe message's `req_id` on acks.
    #[serde(borrow)]
    req_id: Option<&'a str>,
    success: Option<bool>,
    #[serde(borrow)]
    ret_msg: Option<&'a str>,
    #[serde(borrow)]
    topic: Option<&'a str>,
    #[serde(borrow, rename = "type")]
    frame_type: Option<&'a str>,
    ts: Option<i64>,
    cts: Option<i64>,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BybitOrderbookData<'a> {
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow, default)]
    b: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    a: Vec<[&'a str; 2]>,
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    u: u64,
}

/// `tickers.<SYM>` data: a snapshot lists every field, a delta only the changed ones.
#[derive(Deserialize)]
struct BybitTicker<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    #[serde(borrow, rename = "markPrice")]
    mark_price: Option<&'a str>,
    #[serde(borrow, rename = "indexPrice")]
    index_price: Option<&'a str>,
    #[serde(borrow, rename = "fundingRate")]
    funding_rate: Option<&'a str>,
    #[serde(borrow, rename = "nextFundingTime")]
    next_funding_time: Option<&'a str>,
    #[serde(borrow, rename = "openInterest")]
    open_interest: Option<&'a str>,
}

/// One `allLiquidation.<SYM>` entry.
#[derive(Deserialize)]
struct BybitLiquidation<'a> {
    #[serde(rename = "T")]
    ts_ms: i64,
    #[serde(borrow)]
    s: &'a str,
    /// Position side that was liquidated (`Buy` = long).
    #[serde(borrow, rename = "S")]
    position_side: &'a str,
    /// Executed size.
    #[serde(borrow)]
    v: &'a str,
    /// Bankruptcy price.
    #[serde(borrow)]
    p: &'a str,
}

#[derive(Deserialize)]
struct BybitTrade<'a> {
    #[serde(rename = "T")]
    trade_ms: i64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow, rename = "S")]
    side: &'a str,
    #[serde(borrow)]
    v: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    i: &'a str,
}

impl VenueAdapter for BybitLinearAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BybitLinear
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![BYBIT_LINEAR_WS.to_string()]
    }

    /// `stream.bytick.com` is a distinct CloudFront distribution (`long_tail_venues.md`) serving
    /// the identical feed: live 2026-12-09, 3,887 shared `orderbook.1` seqs had 0 payload
    /// mismatches against `stream.bybit.com` and the trade sets matched.
    fn alt_ws_hosts(&self) -> &'static [&'static str] {
        &["stream.bytick.com"]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut args = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let compact = sym.replace('-', "").to_ascii_uppercase();
            args.push(format!("\"orderbook.1.{compact}\""));
            args.push(format!("\"publicTrade.{compact}\""));
        }
        let mut msgs = vec![format!(
            r#"{{"op":"subscribe","args":[{}]}}"#,
            args.join(",")
        )];
        if self.extra.funding || self.extra.liquidations {
            for sym in symbols {
                let compact = sym.replace('-', "").to_ascii_uppercase();
                let mut extra = Vec::with_capacity(2);
                if self.extra.funding {
                    extra.push(format!("\"tickers.{compact}\""));
                }
                if self.extra.liquidations {
                    extra.push(format!("\"allLiquidation.{compact}\""));
                }
                // Tagged so its ack is told apart from the BBO/trade subscription's.
                msgs.push(format!(
                    r#"{{"req_id":"{EXTRA_REQ_ID_PREFIX}{compact}","op":"subscribe","args":[{}]}}"#,
                    extra.join(",")
                ));
            }
        }
        msgs
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(20))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"op":"ping"}"#.to_string())
    }

    fn on_disconnect(&self, conn_id: u8) {
        self.forget_conn(conn_id);
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let start_len = out.len();
        match parse_bybit_orderbook1_fast(self, bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_bybit_serde(self, bytes, registry, timings, out)
            }
        }
    }
}

impl BybitLinearAdapter {
    /// Drops every top of book and ticker `conn_id` carries: its next session starts from
    /// snapshots.
    fn forget_conn(&self, conn_id: u8) {
        self.tops.forget_conn(conn_id);
        self.tickers.forget_conn(conn_id);
    }

    /// A subscribe ack on `conn_id`. The BBO/trade subscription's ack opens a new book session
    /// (its tops are dropped); an extra-topic ack (`req_id` tagged) drops nothing: it can arrive
    /// after another symbol's ticker snapshot on the same socket, and wiping that would leave
    /// the symbol's deltas unable to complete until a reconnect. Ticker state is replaced by
    /// its own snapshot and dropped on disconnect.
    fn on_subscribe_ack(&self, conn_id: u8, req_id: Option<&str>) {
        if !req_id.is_some_and(|id| id.starts_with(EXTRA_REQ_ID_PREFIX)) {
            self.tops.forget_conn(conn_id);
        }
    }

    /// Applies one `orderbook.1` frame to this connection's top of book and emits a complete BBO.
    fn emit_top_of_book(
        &self,
        frame: &BookFrame<'_>,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let conn_id = timings.winner_conn_id;
        self.tops
            .with(conn_id, frame.symbol, |top| {
                Self::apply_top_of_book(top, frame, conn_id, timings, out)
            })
            .unwrap_or_else(|| ParseOutcome::Error(conn_out_of_range("bybit", conn_id)))
    }

    fn apply_top_of_book(
        top: &mut TopOfBook,
        frame: &BookFrame<'_>,
        conn_id: u8,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        match frame.kind {
            BookFrameKind::Snapshot => {
                top.bid = frame.bid.best;
                top.ask = frame.ask.best;
            }
            BookFrameKind::Delta => {
                frame.bid.apply_delta(&mut top.bid);
                frame.ask.apply_delta(&mut top.ask);
            }
        }

        let (Some((bid_px, bid_qty)), Some((ask_px, ask_qty))) = (top.bid, top.ask) else {
            let unknown = match (top.bid, top.ask) {
                (None, None) => "both sides",
                (None, Some(_)) => "bid side",
                _ => "ask side",
            };
            return ParseOutcome::Error(format!(
                "bybit orderbook.1 {:?} for '{}' on conn {conn_id} leaves the {unknown} unknown; BBO withheld",
                frame.kind, frame.venue_symbol
            ));
        };
        if bid_px >= ask_px {
            // The side this frame did not set a new best for is the stale one; drop it until it
            // updates. A stored complete book is never crossed, so a cross needs at least one new
            // best: when both are new, the venue itself sent a crossed book.
            let stale = match (frame.bid.best.is_some(), frame.ask.best.is_some()) {
                (true, false) => {
                    top.ask = None;
                    "ask"
                }
                (false, true) => {
                    top.bid = None;
                    "bid"
                }
                _ => {
                    *top = TopOfBook::default();
                    "neither (venue sent it)"
                }
            };
            return ParseOutcome::Error(format!(
                "bybit orderbook.1 {:?} for '{}' on conn {conn_id} would cross (bid {bid_px} >= ask {ask_px}); stale side: {stale}; BBO withheld",
                frame.kind, frame.venue_symbol
            ));
        }
        out.push(NormalizedEvent {
            venue: VenueId::BybitLinear,
            symbol: frame.symbol,
            seq: frame.seq,
            timings,
            payload: MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            },
        });
        ParseOutcome::Events(1)
    }
}

/// A book level as fixed-point `(price, size)`; `None` unless `price > 0` and `size >= 0` (size `0`
/// removes the level).
#[inline]
fn valid_level(px: &[u8], qty: &[u8]) -> Option<(i64, i64)> {
    match (parse_fixed_e8(px), parse_fixed_e8(qty)) {
        (Some(px), Some(qty)) if px > 0 && qty >= 0 => Some((px, qty)),
        _ => None,
    }
}

#[cold]
fn invalid_level(label: &str, px: &str, qty: &str) -> String {
    format!("invalid bybit {label} level [{px}, {qty}]: need price > 0 and size >= 0")
}

/// Zero-allocation single-pass fast path for Bybit `orderbook.1.*` frames.
#[inline]
fn parse_bybit_orderbook1_fast(
    adapter: &BybitLinearAdapter,
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut topic: Option<&[u8]> = None;
    let mut frame_type: Option<&[u8]> = None;
    let mut ts: Option<i64> = None;
    let mut cts: Option<i64> = None;
    let mut saw_data = false;

    let mut sym_str: Option<&str> = None;
    let mut seq: u64 = 0;
    let mut u_val: u64 = 0;
    let mut bid = SideUpdate::new(Side::Bid);
    let mut ask = SideUpdate::new(Side::Ask);
    let mut num_error: Option<ParseOutcome> = None;

    cur.read_object(|key, c| match key {
        b"op" => Err(FastJsonErr::NeedsFallback),
        b"topic" => {
            let t = c.read_raw_str()?;
            if !t.starts_with(b"orderbook.1.") {
                return Err(FastJsonErr::NeedsFallback);
            }
            topic = Some(t);
            Ok(())
        }
        b"type" => {
            frame_type = Some(c.read_raw_str()?);
            Ok(())
        }
        b"ts" => {
            ts = Some(c.read_i64()?);
            Ok(())
        }
        b"cts" => {
            cts = Some(c.read_i64()?);
            Ok(())
        }
        b"data" => {
            if topic.is_none() {
                return Err(FastJsonErr::NeedsFallback);
            }
            saw_data = true;
            c.read_object(|dk, dc| match dk {
                b"s" => {
                    sym_str = Some(dc.read_str()?);
                    Ok(())
                }
                b"seq" => {
                    seq = dc.read_u64()?;
                    Ok(())
                }
                b"u" => {
                    u_val = dc.read_u64()?;
                    Ok(())
                }
                b"b" | b"a" => {
                    let (side, label) = if dk == b"b" {
                        (&mut bid, "bid")
                    } else {
                        (&mut ask, "ask")
                    };
                    dc.read_array(|ac| {
                        ac.expect_byte(b'[')?;
                        let px_b = ac.read_raw_str()?;
                        ac.expect_byte(b',')?;
                        let qty_b = ac.read_raw_str()?;
                        ac.expect_byte(b']')?;
                        if num_error.is_none() {
                            match valid_level(px_b, qty_b) {
                                Some((px, qty)) => side.push(px, qty),
                                None => {
                                    num_error = Some(ParseOutcome::Error(invalid_level(
                                        label,
                                        &String::from_utf8_lossy(px_b),
                                        &String::from_utf8_lossy(qty_b),
                                    )));
                                }
                            }
                        }
                        Ok(())
                    })
                }
                _ => dc.skip_value(),
            })
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;

    if let Some(err) = num_error {
        return Ok(err);
    }
    if !saw_data {
        return Err(FastJsonErr::NeedsFallback);
    }
    let Some(s) = sym_str else {
        return Err(FastJsonErr::NeedsFallback);
    };
    let Some(kind) = frame_type.and_then(BookFrameKind::parse) else {
        return Ok(ParseOutcome::Error(format!(
            "bybit orderbook.1 frame for '{s}' has missing or unknown type {:?}",
            frame_type.map(String::from_utf8_lossy)
        )));
    };
    let Some(symbol) = registry.resolve_venue_symbol(s) else {
        return Ok(ParseOutcome::Error(format!("unknown bybit symbol '{s}'")));
    };
    let ts_ms = cts.or(ts).unwrap_or(0);
    timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
    let frame = BookFrame {
        kind,
        venue_symbol: s,
        symbol,
        seq: if seq > 0 { seq } else { u_val },
        bid,
        ask,
    };
    Ok(adapter.emit_top_of_book(&frame, timings, out))
}

#[cold]
fn parse_bybit_serde(
    adapter: &BybitLinearAdapter,
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let env: BybitEnvelope<'_> = match serde_json::from_slice(bytes) {
        Ok(e) => e,
        Err(err) => return ParseOutcome::Error(format!("bybit envelope: {err}")),
    };

    if let Some(op) = env.op {
        if op == "subscribe" {
            adapter.on_subscribe_ack(timings.winner_conn_id, env.req_id);
        }
        if env.success == Some(false) {
            return ParseOutcome::Error(format!(
                "bybit op '{op}' failed: {}",
                env.ret_msg.unwrap_or("unknown")
            ));
        }
        return ParseOutcome::Control;
    }
    if env.ret_msg == Some("pong") {
        return ParseOutcome::Control;
    }

    let Some(topic) = env.topic else {
        return ParseOutcome::Error("bybit frame missing topic and op".to_string());
    };
    let Some(raw_data) = env.data else {
        return ParseOutcome::Error(format!("bybit topic '{topic}' missing data"));
    };

    if topic.starts_with("orderbook.1.") {
        let ob: BybitOrderbookData<'_> = match serde_json::from_str(raw_data.get()) {
            Ok(d) => d,
            Err(err) => return ParseOutcome::Error(format!("bybit orderbook.1: {err}")),
        };
        let Some(kind) = env
            .frame_type
            .and_then(|t| BookFrameKind::parse(t.as_bytes()))
        else {
            return ParseOutcome::Error(format!(
                "bybit orderbook.1 frame for '{}' has missing or unknown type {:?}",
                ob.s, env.frame_type
            ));
        };
        let Some(symbol) = registry.resolve_venue_symbol(ob.s) else {
            return ParseOutcome::Error(format!("unknown bybit symbol '{}'", ob.s));
        };
        let ts_ms = env.cts.or(env.ts).unwrap_or(0);
        timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);

        let mut sides = [SideUpdate::new(Side::Bid), SideUpdate::new(Side::Ask)];
        for (side, levels, label) in [(0, &ob.b, "bid"), (1, &ob.a, "ask")] {
            for [px_s, qty_s] in levels {
                let Some((px, qty)) = valid_level(px_s.as_bytes(), qty_s.as_bytes()) else {
                    return ParseOutcome::Error(invalid_level(label, px_s, qty_s));
                };
                sides[side].push(px, qty);
            }
        }
        let frame = BookFrame {
            kind,
            venue_symbol: ob.s,
            symbol,
            seq: if ob.seq > 0 { ob.seq } else { ob.u },
            bid: sides[0],
            ask: sides[1],
        };
        adapter.emit_top_of_book(&frame, timings, out)
    } else if topic.starts_with("publicTrade.") {
        let trades: Vec<BybitTrade<'_>> = match serde_json::from_str(raw_data.get()) {
            Ok(t) => t,
            Err(err) => return ParseOutcome::Error(format!("bybit publicTrade: {err}")),
        };
        let mut emitted = 0usize;
        for tr in trades {
            let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
                return ParseOutcome::Error(format!("unknown bybit symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.v.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid bybit trade numbers p={} v={}",
                    tr.p, tr.v
                ));
            };
            let aggressor_side = match tr.side {
                "Buy" => Side::Bid,
                "Sell" => Side::Ask,
                other => {
                    return ParseOutcome::Error(format!("unknown bybit trade side '{other}'"));
                }
            };
            let mut t_timings = timings;
            t_timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: 0,
                timings: t_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: parse_or_hash_id(tr.i),
                },
            });
            emitted += 1;
        }
        ParseOutcome::Events(emitted)
    } else if topic.starts_with("tickers.") {
        adapter.parse_ticker(raw_data, env.frame_type, env.ts, registry, timings, out)
    } else if topic.starts_with("allLiquidation.") {
        parse_all_liquidation(raw_data, registry, timings, out)
    } else {
        ParseOutcome::Error(format!("unexpected bybit topic '{topic}'"))
    }
}

impl BybitLinearAdapter {
    /// `tickers.<SYM>`: merges mark/index/funding into this connection's state and emits open
    /// interest whenever the frame carries it.
    fn parse_ticker(
        &self,
        raw: &RawValue,
        frame_type: Option<&str>,
        ts_ms: Option<i64>,
        registry: &SymbolRegistry,
        mut timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let t: BybitTicker<'_> = match serde_json::from_str(raw.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("bybit tickers: {err}")),
        };
        let Some(symbol) = registry.resolve_venue_symbol(t.symbol) else {
            return ParseOutcome::Error(format!("unknown bybit symbol '{}'", t.symbol));
        };
        let is_snapshot = match frame_type {
            Some("snapshot") => true,
            Some("delta") => false,
            other => {
                return ParseOutcome::Error(format!(
                    "bybit tickers frame for '{}' has missing or unknown type {other:?}",
                    t.symbol
                ));
            }
        };
        let Some(ts_ns) = ts_ms.and_then(epoch_ms_to_ns) else {
            return ParseOutcome::Error(format!(
                "bybit tickers frame for '{}' has ts {ts_ms:?}, not 13-digit epoch ms",
                t.symbol
            ));
        };
        timings.exchange_ts_ns = ts_ns;

        // Every field present must be valid; an empty string is how Bybit blanks a field it
        // does not have (e.g. pre-listing), which is not a value.
        let px = |label: &str, raw: Option<&str>| -> Result<Option<i64>, String> {
            raw.map(|v| {
                positive_px(v.as_bytes())
                    .ok_or_else(|| format!("bybit tickers {} {label}='{v}' is not a price > 0", t.symbol))
            })
            .transpose()
        };
        let update = (|| -> Result<(MarkFundingUpdate, Option<i64>), String> {
            let funding_rate_e8 = t
                .funding_rate
                .map(|v| {
                    funding_fraction_e8(v.as_bytes()).ok_or_else(|| {
                        format!("bybit tickers {} fundingRate='{v}' is not a number", t.symbol)
                    })
                })
                .transpose()?;
            let next_funding_ts_ns = t
                .next_funding_time
                .map(|v| {
                    v.parse::<i64>().ok().and_then(epoch_ms_to_ns).ok_or_else(|| {
                        format!(
                            "bybit tickers {} nextFundingTime='{v}' is not 13-digit epoch ms",
                            t.symbol
                        )
                    })
                })
                .transpose()?;
            let open_interest = t
                .open_interest
                .map(|v| {
                    non_negative_qty(v.as_bytes()).ok_or_else(|| {
                        format!("bybit tickers {} openInterest='{v}' is not a size >= 0", t.symbol)
                    })
                })
                .transpose()?;
            Ok((
                MarkFundingUpdate {
                    mark_px: px("markPrice", t.mark_price)?,
                    index_px: px("indexPrice", t.index_price)?,
                    funding_rate_e8,
                    next_funding_ts_ns,
                },
                open_interest,
            ))
        })();
        let (update, open_interest) = match update {
            Ok(u) => u,
            Err(msg) => return ParseOutcome::Error(msg),
        };

        let conn_id = timings.winner_conn_id;
        let Some(mark_funding) = self.tickers.with(conn_id, symbol, |state| {
            if is_snapshot {
                // A snapshot replaces the state; a field it omits is unknown, not carried over.
                *state = MarkFundingState::default();
            }
            state.apply(update, ts_ns)
        }) else {
            return ParseOutcome::Error(conn_out_of_range("bybit", conn_id));
        };

        let start = out.len();
        if let Some((payload, as_of_ns)) = mark_funding {
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = as_of_ns;
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: 0,
                timings: e_timings,
                payload,
            });
        }
        if let Some(open_interest) = open_interest {
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: 0,
                timings,
                payload: MarketEvent::OpenInterest { open_interest },
            });
        }
        match out.len() - start {
            // A delta that moved only fields this adapter does not track (last price, volume).
            0 => ParseOutcome::Control,
            n => ParseOutcome::Events(n),
        }
    }
}

/// `allLiquidation.<SYM>`: a batch of liquidations coalesced over 500 ms.
fn parse_all_liquidation(
    raw: &RawValue,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let liqs: Vec<BybitLiquidation<'_>> = match serde_json::from_str(raw.get()) {
        Ok(v) => v,
        Err(err) => return ParseOutcome::Error(format!("bybit allLiquidation: {err}")),
    };
    if liqs.is_empty() {
        return ParseOutcome::Error("bybit allLiquidation frame with no entries".to_string());
    }
    let start = out.len();
    for l in &liqs {
        let fail = |out: &mut Vec<NormalizedEvent>, msg: String| {
            out.truncate(start);
            ParseOutcome::Error(msg)
        };
        let Some(symbol) = registry.resolve_venue_symbol(l.s) else {
            return fail(out, format!("unknown bybit symbol '{}'", l.s));
        };
        // `S` is the liquidated position's side: a long (`Buy`) is closed by a forced sell.
        let side = match l.position_side {
            "Buy" => Side::Ask,
            "Sell" => Side::Bid,
            other => {
                return fail(out, format!("bybit allLiquidation {} has side '{other}'", l.s));
            }
        };
        let (Some(price), Some(qty)) = (positive_px(l.p.as_bytes()), positive_qty(l.v.as_bytes()))
        else {
            return fail(
                out,
                format!("invalid bybit allLiquidation {} p={} v={}", l.s, l.p, l.v),
            );
        };
        let Some(ts_ns) = epoch_ms_to_ns(l.ts_ms) else {
            return fail(
                out,
                format!("bybit allLiquidation {} T={} is not 13-digit epoch ms", l.s, l.ts_ms),
            );
        };
        let mut e_timings = timings;
        e_timings.exchange_ts_ns = ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::BybitLinear,
            symbol,
            seq: 0,
            timings: e_timings,
            payload: MarketEvent::Liquidation {
                side,
                price,
                price_kind: LiquidationPriceKind::Bankruptcy,
                qty,
                trade_id: None,
            },
        });
    }
    ParseOutcome::Events(out.len() - start)
}
