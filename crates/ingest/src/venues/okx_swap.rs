use std::time::Duration;

use mm_core::{
    EventTimings, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolRegistry,
    VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::conn_state::{ConnSymbolTable, conn_out_of_range};
use crate::venues::deriv::{
    MarkFundingState, MarkFundingUpdate, funding_fraction_e8, non_negative_qty, positive_px,
    positive_qty,
};
use crate::venues::epoch_ms_to_ns;
use crate::venues::json_fast::{FastJsonErr, JsonCursor, parse_ascii_i64};

const OKX_PUBLIC_WS: &str = "wss://ws.okx.com/ws/v5/public";

/// OKX v5 Perpetual Swap adapter (`bbo-tbt` + `trades`).
///
/// Opt-in [`ExtraStreams`] on the same socket:
/// - `funding`: OKX splits perp reference state over three channels: `mark-price`
///   (`<SYM>-SWAP`, ~5 Hz), `index-tickers` (`<SYM>`, ~6 Hz) and `funding-rate` (`<SYM>-SWAP`,
///   pushed on change, with the upcoming settlement `fundingTime`). They are merged per
///   connection and a [`MarketEvent::MarkFunding`] is emitted on every change once all three
///   have arrived on that socket, stamped with the newest component's `ts`. `open-interest`
///   (`oi`, contracts) -> [`MarketEvent::OpenInterest`].
/// - `liquidations`: `liquidation-orders` (`instType: SWAP`, every swap; unregistered
///   instruments are filtered) -> [`MarketEvent::Liquidation`] with the **bankruptcy** price
///   `bkPx` and size `sz` in contracts. `side` is the forced order's side (`sell` closes a
///   long, matching `posSide: long`). Unthrottled, unlike Binance.
#[derive(Default)]
pub struct OkxSwapAdapter {
    extra: ExtraStreams,
    mark_funding: ConnSymbolTable<MarkFundingState>,
}

impl OkxSwapAdapter {
    pub fn new(extra: ExtraStreams) -> Self {
        Self {
            extra,
            ..Self::default()
        }
    }
}

#[derive(Deserialize)]
struct OkxMarkPrice<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    #[serde(borrow, rename = "markPx")]
    mark_px: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

#[derive(Deserialize)]
struct OkxIndexTicker<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    #[serde(borrow, rename = "idxPx")]
    idx_px: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

#[derive(Deserialize)]
struct OkxFundingRate<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    /// Rate for the period settling at `fundingTime`.
    #[serde(borrow, rename = "fundingRate")]
    funding_rate: &'a str,
    /// Upcoming settlement time (ms).
    #[serde(borrow, rename = "fundingTime")]
    funding_time: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

#[derive(Deserialize)]
struct OkxOpenInterest<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    /// Open interest in contracts.
    #[serde(borrow)]
    oi: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

#[derive(Deserialize)]
struct OkxLiquidationEntry<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    #[serde(borrow)]
    details: Vec<OkxLiquidationDetail<'a>>,
}

#[derive(Deserialize)]
struct OkxLiquidationDetail<'a> {
    /// Bankruptcy price.
    #[serde(borrow, rename = "bkPx")]
    bk_px: &'a str,
    /// Forced order side (`sell` closes a long).
    #[serde(borrow)]
    side: &'a str,
    /// Size in contracts.
    #[serde(borrow)]
    sz: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

/// Parses an OKX string millisecond timestamp to nanoseconds.
#[inline]
fn okx_ts_ns(raw: &str) -> Option<i64> {
    raw.parse::<i64>().ok().and_then(epoch_ms_to_ns)
}

#[derive(Deserialize)]
struct OkxEnvelope<'a> {
    #[serde(borrow)]
    event: Option<&'a str>,
    #[serde(borrow)]
    code: Option<&'a str>,
    #[serde(borrow)]
    msg: Option<&'a str>,
    arg: Option<OkxArg<'a>>,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct OkxArg<'a> {
    #[serde(borrow)]
    channel: &'a str,
    /// Absent on instrument-type subscriptions (`liquidation-orders`, `instType: SWAP`).
    #[serde(borrow, rename = "instId", default)]
    inst_id: &'a str,
}

#[derive(Deserialize)]
struct OkxBboEntry<'a> {
    #[serde(borrow)]
    bids: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    ts: &'a str,
    #[serde(rename = "seqId")]
    seq_id: u64,
}

#[derive(Deserialize)]
struct OkxTradeEntry<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    #[serde(borrow, rename = "tradeId")]
    trade_id: &'a str,
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

impl VenueAdapter for OkxSwapAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::OkxSwap
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![OKX_PUBLIC_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut args = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let inst_id = format!("{}-SWAP", sym.to_ascii_uppercase());
            args.push(format!(
                r#"{{"channel":"bbo-tbt","instId":"{inst_id}"}}"#
            ));
            args.push(format!(r#"{{"channel":"trades","instId":"{inst_id}"}}"#));
            if self.extra.funding {
                let index_id = sym.to_ascii_uppercase();
                args.push(format!(
                    r#"{{"channel":"mark-price","instId":"{inst_id}"}}"#
                ));
                args.push(format!(
                    r#"{{"channel":"index-tickers","instId":"{index_id}"}}"#
                ));
                args.push(format!(
                    r#"{{"channel":"funding-rate","instId":"{inst_id}"}}"#
                ));
                args.push(format!(
                    r#"{{"channel":"open-interest","instId":"{inst_id}"}}"#
                ));
            }
        }
        if self.extra.liquidations {
            args.push(r#"{"channel":"liquidation-orders","instType":"SWAP"}"#.to_string());
        }
        vec![format!(
            r#"{{"op":"subscribe","args":[{}]}}"#,
            args.join(",")
        )]
    }

    fn on_disconnect(&self, conn_id: u8) {
        self.mark_funding.forget_conn(conn_id);
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(20))
    }

    fn ping_message(&self) -> Option<String> {
        Some("ping".to_string())
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        if frame == b"ping" {
            Some("pong".to_string())
        } else {
            None
        }
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        if bytes == b"pong" {
            return ParseOutcome::Control;
        }
        let start_len = out.len();
        match parse_okx_bbo_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_okx_serde(self, bytes, registry, timings, out)
            }
        }
    }
}

/// Zero-allocation single-pass fast path for OKX `bbo-tbt` frames (eliminates 3 Vec allocations).
#[inline]
fn parse_okx_bbo_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut is_bbo = false;
    let mut inst_id: Option<&str> = None;
    let mut emitted = 0usize;
    let mut early_err: Option<ParseOutcome> = None;
    let mut saw_data = false;

    cur.read_object(|key, c| match key {
        b"event" => Err(FastJsonErr::NeedsFallback),
        b"arg" => c.read_object(|ak, ac| match ak {
            b"channel" => {
                if ac.read_raw_str()? != b"bbo-tbt" {
                    return Err(FastJsonErr::NeedsFallback);
                }
                is_bbo = true;
                Ok(())
            }
            b"instId" => {
                inst_id = Some(ac.read_str()?);
                Ok(())
            }
            _ => ac.skip_value(),
        }),
        b"data" => {
            if !is_bbo {
                return Err(FastJsonErr::NeedsFallback);
            }
            let Some(inst) = inst_id else {
                return Err(FastJsonErr::NeedsFallback);
            };
            let Some(symbol) = registry.resolve_venue_symbol(inst) else {
                early_err = Some(ParseOutcome::Error(format!("unknown okx instId '{inst}'")));
                return c.skip_value();
            };
            saw_data = true;

            c.read_array(|ec| {
                let mut bid_px_b: Option<&[u8]> = None;
                let mut bid_qty_b: Option<&[u8]> = None;
                let mut ask_px_b: Option<&[u8]> = None;
                let mut ask_qty_b: Option<&[u8]> = None;
                let mut ts_b: Option<&[u8]> = None;
                let mut seq_id: Option<u64> = None;

                ec.read_object(|dk, dc| match dk {
                    b"bids" => {
                        let mut first = true;
                        dc.read_array(|lc| {
                            if first {
                                first = false;
                                lc.expect_byte(b'[')?;
                                bid_px_b = Some(lc.read_raw_str()?);
                                lc.expect_byte(b',')?;
                                bid_qty_b = Some(lc.read_raw_str()?);
                                // Consume remaining 2 fields `[px, qty, _, numOrders]` (or any extras)
                                while lc.peek() == Some(b',') {
                                    lc.expect_byte(b',')?;
                                    lc.skip_value()?;
                                }
                                lc.expect_byte(b']')
                            } else {
                                lc.skip_value()
                            }
                        })
                    }
                    b"asks" => {
                        let mut first = true;
                        dc.read_array(|lc| {
                            if first {
                                first = false;
                                lc.expect_byte(b'[')?;
                                ask_px_b = Some(lc.read_raw_str()?);
                                lc.expect_byte(b',')?;
                                ask_qty_b = Some(lc.read_raw_str()?);
                                while lc.peek() == Some(b',') {
                                    lc.expect_byte(b',')?;
                                    lc.skip_value()?;
                                }
                                lc.expect_byte(b']')
                            } else {
                                lc.skip_value()
                            }
                        })
                    }
                    b"ts" => {
                        ts_b = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"seqId" => {
                        seq_id = Some(dc.read_u64()?);
                        Ok(())
                    }
                    _ => dc.skip_value(),
                })?;

                if early_err.is_some() {
                    return Ok(());
                }
                let (Some(ts_raw), Some(seq)) = (ts_b, seq_id) else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                let (Some(bp), Some(bq), Some(ap), Some(aq)) =
                    (bid_px_b, bid_qty_b, ask_px_b, ask_qty_b)
                else {
                    return Ok(());
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_fixed_e8(bp),
                    parse_fixed_e8(bq),
                    parse_fixed_e8(ap),
                    parse_fixed_e8(aq),
                ) else {
                    early_err = Some(ParseOutcome::Error(format!(
                        "invalid okx bbo numbers bid=[{}, {}] ask=[{}, {}]",
                        String::from_utf8_lossy(bp),
                        String::from_utf8_lossy(bq),
                        String::from_utf8_lossy(ap),
                        String::from_utf8_lossy(aq),
                    )));
                    return Ok(());
                };
                let Some(ts_ms) = parse_ascii_i64(ts_raw) else {
                    early_err = Some(ParseOutcome::Error(format!(
                        "invalid okx bbo ts '{}'",
                        String::from_utf8_lossy(ts_raw),
                    )));
                    return Ok(());
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq,
                    timings: e_timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                emitted += 1;
                Ok(())
            })
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;
    if let Some(err) = early_err {
        return Ok(err);
    }
    if !saw_data {
        return Err(FastJsonErr::NeedsFallback);
    }
    Ok(ParseOutcome::Events(emitted))
}

#[cold]
fn parse_okx_serde(
    adapter: &OkxSwapAdapter,
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let env: OkxEnvelope<'_> = match serde_json::from_slice(bytes) {
        Ok(e) => e,
        Err(err) => return ParseOutcome::Error(format!("okx envelope: {err}")),
    };

    if let Some(event) = env.event {
        if event == "error" {
            return ParseOutcome::Error(format!(
                "okx error code={} msg={}",
                env.code.unwrap_or(""),
                env.msg.unwrap_or("")
            ));
        }
        // Subscribe acks arrive one per channel and can interleave with the first pushes, so
        // they never reset merged state (a later ack would wipe an earlier channel's snapshot);
        // `on_disconnect` drops it whenever the socket closes.
        return ParseOutcome::Control;
    }

    let Some(arg) = env.arg else {
        return ParseOutcome::Error("okx frame missing arg".to_string());
    };
    let Some(raw_data) = env.data else {
        return ParseOutcome::Error(format!("okx channel '{}' missing data", arg.channel));
    };

    match arg.channel {
        "bbo-tbt" => {
            let entries: Vec<OkxBboEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx bbo-tbt: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(arg.inst_id) else {
                return ParseOutcome::Error(format!("unknown okx instId '{}'", arg.inst_id));
            };
            let mut emitted = 0usize;
            for entry in entries {
                let (Some(bid), Some(ask)) = (entry.bids.first(), entry.asks.first()) else {
                    continue;
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_fixed_e8(bid[0].as_bytes()),
                    parse_fixed_e8(bid[1].as_bytes()),
                    parse_fixed_e8(ask[0].as_bytes()),
                    parse_fixed_e8(ask[1].as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid okx bbo numbers bid={:?} ask={:?}",
                        bid, ask
                    ));
                };
                let ts_ms = match entry.ts.parse::<i64>() {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx bbo ts '{}': {err}",
                            entry.ts
                        ));
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq: entry.seq_id,
                    timings: e_timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                emitted += 1;
            }
            ParseOutcome::Events(emitted)
        }
        "trades" => {
            let entries: Vec<OkxTradeEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx trades: {err}")),
            };
            let mut emitted = 0usize;
            for tr in entries {
                let Some(symbol) = registry.resolve_venue_symbol(tr.inst_id) else {
                    return ParseOutcome::Error(format!("unknown okx instId '{}'", tr.inst_id));
                };
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(tr.px.as_bytes()),
                    parse_fixed_e8(tr.sz.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid okx trade numbers px={} sz={}",
                        tr.px, tr.sz
                    ));
                };
                let trade_id = match tr.trade_id.parse::<u64>() {
                    Ok(id) => id,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx tradeId '{}': {err}",
                            tr.trade_id
                        ));
                    }
                };
                let ts_ms = match tr.ts.parse::<i64>() {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx trade ts '{}': {err}",
                            tr.ts
                        ));
                    }
                };
                let aggressor_side = match tr.side {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!(
                            "unknown okx trade side '{other}'"
                        ));
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq: trade_id,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id,
                    },
                });
                emitted += 1;
            }
            ParseOutcome::Events(emitted)
        }
        "mark-price" => {
            let entries: Vec<OkxMarkPrice<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx mark-price: {err}")),
            };
            adapter.merge_mark_funding(registry, timings, out, entries.iter().map(|e| {
                let update = positive_px(e.mark_px.as_bytes()).map(|mark_px| MarkFundingUpdate {
                    mark_px: Some(mark_px),
                    ..MarkFundingUpdate::default()
                });
                (e.inst_id, e.ts, update.ok_or_else(|| format!("okx mark-price {} markPx='{}' is not a price > 0", e.inst_id, e.mark_px)))
            }))
        }
        "index-tickers" => {
            let entries: Vec<OkxIndexTicker<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx index-tickers: {err}")),
            };
            adapter.merge_mark_funding(registry, timings, out, entries.iter().map(|e| {
                let update = positive_px(e.idx_px.as_bytes()).map(|index_px| MarkFundingUpdate {
                    index_px: Some(index_px),
                    ..MarkFundingUpdate::default()
                });
                (e.inst_id, e.ts, update.ok_or_else(|| format!("okx index-tickers {} idxPx='{}' is not a price > 0", e.inst_id, e.idx_px)))
            }))
        }
        "funding-rate" => {
            let entries: Vec<OkxFundingRate<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx funding-rate: {err}")),
            };
            adapter.merge_mark_funding(registry, timings, out, entries.iter().map(|e| {
                let update = match (
                    funding_fraction_e8(e.funding_rate.as_bytes()),
                    okx_ts_ns(e.funding_time),
                ) {
                    (Some(rate), Some(next)) => Ok(MarkFundingUpdate {
                        funding_rate_e8: Some(rate),
                        next_funding_ts_ns: Some(next),
                        ..MarkFundingUpdate::default()
                    }),
                    _ => Err(format!(
                        "okx funding-rate {} fundingRate='{}' fundingTime='{}': need a rate and 13-digit epoch ms",
                        e.inst_id, e.funding_rate, e.funding_time
                    )),
                };
                (e.inst_id, e.ts, update)
            }))
        }
        "open-interest" => {
            let entries: Vec<OkxOpenInterest<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx open-interest: {err}")),
            };
            let start = out.len();
            for e in &entries {
                let Some(symbol) = registry.resolve_venue_symbol(e.inst_id) else {
                    out.truncate(start);
                    return ParseOutcome::Error(format!("unknown okx instId '{}'", e.inst_id));
                };
                let (Some(open_interest), Some(ts_ns)) =
                    (non_negative_qty(e.oi.as_bytes()), okx_ts_ns(e.ts))
                else {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "invalid okx open-interest {} oi='{}' ts='{}'",
                        e.inst_id, e.oi, e.ts
                    ));
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ns;
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq: 0,
                    timings: e_timings,
                    payload: MarketEvent::OpenInterest { open_interest },
                });
            }
            ParseOutcome::Events(out.len() - start)
        }
        "liquidation-orders" => {
            let entries: Vec<OkxLiquidationEntry<'_>> = match serde_json::from_str(raw_data.get())
            {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx liquidation-orders: {err}")),
            };
            let start = out.len();
            for e in &entries {
                // The channel carries every swap; only registered instruments are recorded.
                let Some(symbol) = registry.resolve_venue_symbol(e.inst_id) else {
                    continue;
                };
                for d in &e.details {
                    let side = match d.side {
                        "sell" => Side::Ask,
                        "buy" => Side::Bid,
                        other => {
                            out.truncate(start);
                            return ParseOutcome::Error(format!(
                                "okx liquidation-orders {} has side '{other}'",
                                e.inst_id
                            ));
                        }
                    };
                    let (Some(price), Some(qty), Some(ts_ns)) = (
                        positive_px(d.bk_px.as_bytes()),
                        positive_qty(d.sz.as_bytes()),
                        okx_ts_ns(d.ts),
                    ) else {
                        out.truncate(start);
                        return ParseOutcome::Error(format!(
                            "invalid okx liquidation-orders {} bkPx='{}' sz='{}' ts='{}'",
                            e.inst_id, d.bk_px, d.sz, d.ts
                        ));
                    };
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ns;
                    out.push(NormalizedEvent {
                        venue: VenueId::OkxSwap,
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
            }
            match out.len() - start {
                0 => ParseOutcome::Control,
                n => ParseOutcome::Events(n),
            }
        }
        other => ParseOutcome::Error(format!("unexpected okx channel '{other}'")),
    }
}

impl OkxSwapAdapter {
    /// Folds one channel's entries (`(instId, ts, update or error)`) into this connection's
    /// mark/index/funding state, emitting a [`MarketEvent::MarkFunding`] per completed change.
    fn merge_mark_funding<'a>(
        &self,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
        entries: impl Iterator<Item = (&'a str, &'a str, Result<MarkFundingUpdate, String>)>,
    ) -> ParseOutcome {
        let start = out.len();
        let conn_id = timings.winner_conn_id;
        for (inst_id, ts, update) in entries {
            let fail = |out: &mut Vec<NormalizedEvent>, msg: String| {
                out.truncate(start);
                ParseOutcome::Error(msg)
            };
            // `index-tickers` instIds are `BTC-USDT`, the others `BTC-USDT-SWAP`; both resolve.
            let Some(symbol) = registry.resolve_venue_symbol(inst_id) else {
                return fail(out, format!("unknown okx instId '{inst_id}'"));
            };
            let update = match update {
                Ok(u) => u,
                Err(msg) => return fail(out, msg),
            };
            let Some(ts_ns) = okx_ts_ns(ts) else {
                return fail(out, format!("okx {inst_id} ts '{ts}' is not 13-digit epoch ms"));
            };
            let Some(emitted) = self
                .mark_funding
                .with(conn_id, symbol, |state| state.apply(update, ts_ns))
            else {
                return fail(out, conn_out_of_range("okx", conn_id));
            };
            if let Some((payload, as_of_ns)) = emitted {
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = as_of_ns;
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq: 0,
                    timings: e_timings,
                    payload,
                });
            }
        }
        match out.len() - start {
            // A component arrived before the others on this socket, or repeated the last value.
            0 => ParseOutcome::Control,
            n => ParseOutcome::Events(n),
        }
    }
}
