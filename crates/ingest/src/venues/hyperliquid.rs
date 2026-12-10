use std::time::Duration;

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::conn_state::{ConnSymbolTable, conn_out_of_range};
use crate::venues::deriv::{funding_fraction_e8, non_negative_qty, positive_px};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};
use crate::venues::{canonical_base, resolve_usd_or_base_symbol};

/// `api-ui.hyperliquid.xyz` won 70.1% vs 29.9% of contested ticks against `api.hyperliquid.xyz` in a
/// live Tokyo `apne1-az4` race (Squad 2, `tokyo_ws_race_hyperliquid.json`). `api2.hyperliquid.xyz`
/// is deliberately not raced: Wave 2A's Tokyo WS pings on it spiked to 143.4 ms p95 / 209.2 ms max
/// while `api-ui` held 2.55 ms p50 / 7.32 ms max (`research/cex/wave2_adversarial_verify.md` §2C).
const HYPERLIQUID_WS: &str = "wss://api-ui.hyperliquid.xyz/ws";

/// Hyperliquid DEX Perpetuals adapter (`bbo` + `trades`, optional `l2Book`).
///
/// Protocol notes (verified against live endpoint):
/// - Symbols are bare base tickers (`"BTC"`, `"ETH"`, `"SOL"`).
/// - `bbo` and `l2Book` carry NO exchange sequence number -> emit `seq = 0` so
///   `PacketDeduplicator` deduplicates racing sockets via `(exchange_ts_ns, payload_hash)`.
/// - `trades` carry a 50-bit hash `tid: u64` (NOT monotonically increasing!) -> keep `trade_id = tid`
///   in `MarketEvent::Trade` and emit `seq = 0` so `PacketDeduplicator` deduplicates across racing
///   connections via `(exchange_ts_ns, payload_hash(price, qty, side, trade_id))` without dropping
///   valid trades whose `tid` is numerically lower than a prior trade's `tid`.
/// - Client MUST send `{"method":"ping"}` every <50s (server drops idle sockets at 60s).
/// - `bbo` and `trades` frames are parsed in one zero-allocation pass ([`JsonCursor`]); any other
///   channel, an escaped string or an unexpected shape falls back to typed `serde_json`.
///
/// Opt-in [`ExtraStreams`]:
/// - `funding`: `activeAssetCtx` (1 Hz per coin, HyperCore and HIP-3) ->
///   [`MarketEvent::MarkFunding`] (`markPx`, `oraclePx` as the index, `funding` = the current
///   hourly rate) and [`MarketEvent::OpenInterest`] (`openInterest`, base asset). The frame has
///   no timestamp and no next funding time, so `exchange_ts_ns` and `next_funding_ts_ns` are 0
///   (unknown). Without a timestamp, dedup matches payloads alone, so each connection only
///   emits a value that changed since its previous frame (an unchanged 1 Hz repeat would also
///   look like a duplicate of itself).
/// - `liquidations`: ignored; Hyperliquid has no public liquidation channel.
#[derive(Default)]
pub struct HyperliquidAdapter {
    extra: ExtraStreams,
    ctx: ConnSymbolTable<LastCtx>,
}

impl HyperliquidAdapter {
    pub fn new(extra: ExtraStreams) -> Self {
        Self {
            extra,
            ..Self::default()
        }
    }
}

/// Last `activeAssetCtx` values emitted on one connection for one coin.
#[derive(Debug, Default, Clone)]
struct LastCtx {
    mark_funding: Option<MarketEvent>,
    open_interest: Option<i64>,
}

#[derive(Deserialize)]
struct HlActiveAssetCtx<'a> {
    #[serde(borrow)]
    coin: &'a str,
    #[serde(borrow)]
    ctx: HlPerpCtx<'a>,
}

#[derive(Deserialize)]
struct HlPerpCtx<'a> {
    /// Current hourly funding rate (fraction).
    #[serde(borrow)]
    funding: &'a str,
    #[serde(borrow, rename = "openInterest")]
    open_interest: &'a str,
    #[serde(borrow, rename = "oraclePx")]
    oracle_px: &'a str,
    #[serde(borrow, rename = "markPx")]
    mark_px: &'a str,
}

#[derive(Deserialize)]
struct HlEnvelope<'a> {
    #[serde(borrow)]
    channel: &'a str,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct HlLevel<'a> {
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
}

#[derive(Deserialize)]
struct HlBboData<'a> {
    #[serde(borrow)]
    coin: &'a str,
    /// Exchange timestamp in milliseconds.
    time: i64,
    /// `[best_bid, best_ask]` — either side may be `null` on a one-sided book.
    #[serde(borrow)]
    bbo: [Option<HlLevel<'a>>; 2],
}

#[derive(Deserialize)]
struct HlTrade<'a> {
    #[serde(borrow)]
    coin: &'a str,
    /// `"B"` = buy aggressor (hit ask), `"A"` = sell aggressor (hit bid).
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
    /// Exchange timestamp in milliseconds.
    time: i64,
    /// Global trade identifier.
    tid: u64,
}

#[derive(Deserialize)]
struct HlL2BookData<'a> {
    #[serde(borrow)]
    coin: &'a str,
    /// Exchange timestamp in milliseconds.
    time: i64,
    #[serde(borrow)]
    levels: [Vec<HlLevel<'a>>; 2],
}

impl VenueAdapter for HyperliquidAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Hyperliquid
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![HYPERLIQUID_WS.to_string()]
    }

    /// `api.hyperliquid.xyz` serves the same `/ws` streams; the Tokyo race above deduplicated
    /// its ticks against `api-ui`'s, so odd racing sockets dial it.
    fn alt_ws_hosts(&self) -> &'static [&'static str] {
        &["api.hyperliquid.xyz"]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let coin = canonical_base(sym).to_ascii_uppercase();
            msgs.push(format!(
                r#"{{"method":"subscribe","subscription":{{"type":"bbo","coin":"{coin}"}}}}"#
            ));
            msgs.push(format!(
                r#"{{"method":"subscribe","subscription":{{"type":"trades","coin":"{coin}"}}}}"#
            ));
            if self.extra.funding {
                msgs.push(format!(
                    r#"{{"method":"subscribe","subscription":{{"type":"activeAssetCtx","coin":"{coin}"}}}}"#
                ));
            }
        }
        msgs
    }

    fn on_disconnect(&self, conn_id: u8) {
        self.ctx.forget_conn(conn_id);
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(30))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"method":"ping"}"#.to_string())
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let start_len = out.len();
        match parse_hl_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                self.parse_serde(bytes, registry, timings, out)
            }
        }
    }
}

impl HyperliquidAdapter {
    #[cold]
    fn parse_serde(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: HlEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("hyperliquid envelope: {err}")),
        };

        match env.channel {
            // One response per subscription, interleaved with the first pushes: never a reset
            // point (`on_disconnect` drops per-socket state).
            "subscriptionResponse" | "pong" => ParseOutcome::Control,
            "activeAssetCtx" => {
                let Some(raw_data) = env.data else {
                    return ParseOutcome::Error(
                        "hyperliquid activeAssetCtx missing data".to_string(),
                    );
                };
                self.parse_active_asset_ctx(raw_data, registry, timings, out)
            }
            "error" => {
                let detail = env.data.map(|d| d.get()).unwrap_or("unknown");
                ParseOutcome::Error(format!("hyperliquid error: {detail}"))
            }
            "bbo" => {
                let Some(raw_data) = env.data else {
                    return ParseOutcome::Error("hyperliquid bbo missing data".to_string());
                };
                let bbo: HlBboData<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("hyperliquid bbo: {err}")),
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, bbo.coin) else {
                    return ParseOutcome::Error(format!(
                        "unknown hyperliquid coin '{}'",
                        bbo.coin
                    ));
                };
                let [bid_opt, ask_opt] = bbo.bbo;
                if bid_opt.is_none() && ask_opt.is_none() {
                    return ParseOutcome::Control;
                }
                let (bid_px, bid_qty) = match bid_opt {
                    Some(lvl) => {
                        let (Some(px), Some(sz)) = (
                            parse_fixed_e8(lvl.px.as_bytes()),
                            parse_fixed_e8(lvl.sz.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid hyperliquid bbo bid px={} sz={}",
                                lvl.px, lvl.sz
                            ));
                        };
                        (px, sz)
                    }
                    None => (0, 0),
                };
                let (ask_px, ask_qty) = match ask_opt {
                    Some(lvl) => {
                        let (Some(px), Some(sz)) = (
                            parse_fixed_e8(lvl.px.as_bytes()),
                            parse_fixed_e8(lvl.sz.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid hyperliquid bbo ask px={} sz={}",
                                lvl.px, lvl.sz
                            ));
                        };
                        (px, sz)
                    }
                    None => (0, 0),
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = bbo.time.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::Hyperliquid,
                    symbol,
                    // No exchange sequence on Hyperliquid bbo -> hash dedup on (exchange_ts_ns, bbo).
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
            "trades" => {
                let Some(raw_data) = env.data else {
                    return ParseOutcome::Error("hyperliquid trades missing data".to_string());
                };
                let trades: Vec<HlTrade<'_>> = match serde_json::from_str(raw_data.get()) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("hyperliquid trades: {err}")),
                };
                let mut emitted = 0usize;
                for tr in trades {
                    let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.coin) else {
                        return ParseOutcome::Error(format!(
                            "unknown hyperliquid coin '{}'",
                            tr.coin
                        ));
                    };
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(tr.px.as_bytes()),
                        parse_fixed_e8(tr.sz.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid hyperliquid trade px={} sz={}",
                            tr.px, tr.sz
                        ));
                    };
                    let aggressor_side = match tr.side {
                        "B" => Side::Bid,
                        "A" => Side::Ask,
                        other => {
                            return ParseOutcome::Error(format!(
                                "unknown hyperliquid trade side '{other}'"
                            ));
                        }
                    };
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = tr.time.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::Hyperliquid,
                        symbol,
                        // Hyperliquid `tid` is a 50-bit non-monotonic hash; use `seq = 0` so
                        // `PacketDeduplicator` matches `(exchange_ts_ns, payload_hash(.., trade_id))`.
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::Trade {
                            price,
                            qty,
                            aggressor_side,
                            trade_id: tr.tid,
                        },
                    });
                    emitted += 1;
                }
                ParseOutcome::Events(emitted)
            }
            "l2Book" => {
                let Some(raw_data) = env.data else {
                    return ParseOutcome::Error("hyperliquid l2Book missing data".to_string());
                };
                let book: HlL2BookData<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("hyperliquid l2Book: {err}")),
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, book.coin) else {
                    return ParseOutcome::Error(format!(
                        "unknown hyperliquid coin '{}'",
                        book.coin
                    ));
                };
                let [raw_bids, raw_asks] = book.levels;
                let mut bids = Vec::with_capacity(raw_bids.len());
                for lvl in raw_bids {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(lvl.px.as_bytes()),
                        parse_fixed_e8(lvl.sz.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid hyperliquid l2Book bid px={} sz={}",
                            lvl.px, lvl.sz
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(raw_asks.len());
                for lvl in raw_asks {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(lvl.px.as_bytes()),
                        parse_fixed_e8(lvl.sz.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid hyperliquid l2Book ask px={} sz={}",
                            lvl.px, lvl.sz
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = book.time.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::Hyperliquid,
                    symbol,
                    seq: 0,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                ParseOutcome::Events(1)
            }
            other => ParseOutcome::Error(format!("unexpected hyperliquid channel '{other}'")),
        }
    }

    fn parse_active_asset_ctx(
        &self,
        raw: &RawValue,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let ctx: HlActiveAssetCtx<'_> = match serde_json::from_str(raw.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("hyperliquid activeAssetCtx: {err}")),
        };
        let Some(symbol) = resolve_usd_or_base_symbol(registry, ctx.coin) else {
            return ParseOutcome::Error(format!("unknown hyperliquid coin '{}'", ctx.coin));
        };
        let c = &ctx.ctx;
        let (Some(mark_px), Some(index_px), Some(funding_rate_e8), Some(open_interest)) = (
            positive_px(c.mark_px.as_bytes()),
            positive_px(c.oracle_px.as_bytes()),
            funding_fraction_e8(c.funding.as_bytes()),
            non_negative_qty(c.open_interest.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid hyperliquid activeAssetCtx {} markPx={} oraclePx={} funding={} openInterest={}",
                ctx.coin, c.mark_px, c.oracle_px, c.funding, c.open_interest
            ));
        };
        let mark_funding = MarketEvent::MarkFunding {
            mark_px,
            index_px,
            funding_rate_e8,
            // Hourly funding; the frame does not say when the next settlement is.
            next_funding_ts_ns: 0,
        };
        let conn_id = timings.winner_conn_id;
        let Some((emit_mf, emit_oi)) = self.ctx.with(conn_id, symbol, |last| {
            let emit_mf = last.mark_funding.as_ref() != Some(&mark_funding);
            let emit_oi = last.open_interest != Some(open_interest);
            last.mark_funding = Some(mark_funding.clone());
            last.open_interest = Some(open_interest);
            (emit_mf, emit_oi)
        }) else {
            return ParseOutcome::Error(conn_out_of_range("hyperliquid", conn_id));
        };
        let mut e_timings = timings;
        // No exchange timestamp on activeAssetCtx.
        e_timings.exchange_ts_ns = 0;
        let start = out.len();
        if emit_mf {
            out.push(NormalizedEvent {
                venue: VenueId::Hyperliquid,
                symbol,
                seq: 0,
                timings: e_timings,
                payload: mark_funding,
            });
        }
        if emit_oi {
            out.push(NormalizedEvent {
                venue: VenueId::Hyperliquid,
                symbol,
                seq: 0,
                timings: e_timings,
                payload: MarketEvent::OpenInterest { open_interest },
            });
        }
        match out.len() - start {
            0 => ParseOutcome::Control,
            n => ParseOutcome::Events(n),
        }
    }
}

/// Zero-allocation single pass over `bbo` and `trades` frames (the per-tick hot path).
///
/// Mirrors the `serde` path's outcomes exactly; any other channel, an escaped string, a field
/// missing, or an unexpected shape returns `NeedsFallback` so the typed parser reports it.
#[inline]
fn parse_hl_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut channel: Option<&[u8]> = None;
    let mut outcome: Option<ParseOutcome> = None;
    cur.read_object(|key, c| match key {
        b"channel" => {
            let ch = c.read_raw_str()?;
            if ch != b"bbo" && ch != b"trades" {
                return Err(FastJsonErr::NeedsFallback);
            }
            channel = Some(ch);
            Ok(())
        }
        b"data" => {
            outcome = Some(match channel {
                Some(b"bbo") => hl_fast_bbo(c, registry, timings, out)?,
                Some(b"trades") => hl_fast_trades(c, registry, timings, out)?,
                _ => return Err(FastJsonErr::NeedsFallback),
            });
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    outcome.ok_or(FastJsonErr::NeedsFallback)
}

/// One `{"px","sz"}` level: raw price and size bytes.
type RawLevel<'a> = (&'a [u8], &'a [u8]);

fn hl_fast_level<'a>(c: &mut JsonCursor<'a>) -> Result<RawLevel<'a>, FastJsonErr> {
    let mut px: Option<&[u8]> = None;
    let mut sz: Option<&[u8]> = None;
    c.read_object(|k, lc| match k {
        b"px" => {
            px = Some(lc.read_raw_str()?);
            Ok(())
        }
        b"sz" => {
            sz = Some(lc.read_raw_str()?);
            Ok(())
        }
        _ => lc.skip_value(),
    })?;
    match (px, sz) {
        (Some(px), Some(sz)) => Ok((px, sz)),
        _ => Err(FastJsonErr::NeedsFallback),
    }
}

fn hl_fast_bbo(
    c: &mut JsonCursor<'_>,
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut coin: Option<&str> = None;
    let mut time: Option<i64> = None;
    let mut levels: [Option<RawLevel<'_>>; 2] = [None, None];
    let mut level_count = 0usize;
    c.read_object(|k, dc| match k {
        b"coin" => {
            coin = Some(dc.read_str()?);
            Ok(())
        }
        b"time" => {
            time = Some(dc.read_i64()?);
            Ok(())
        }
        b"bbo" => dc.read_array(|lc| {
            if level_count >= 2 {
                return Err(FastJsonErr::NeedsFallback);
            }
            if !lc.try_read_null() {
                levels[level_count] = Some(hl_fast_level(lc)?);
            }
            level_count += 1;
            Ok(())
        }),
        _ => dc.skip_value(),
    })?;
    let (Some(coin), Some(time)) = (coin, time) else {
        return Err(FastJsonErr::NeedsFallback);
    };
    if level_count != 2 {
        return Err(FastJsonErr::NeedsFallback);
    }
    let Some(symbol) = resolve_usd_or_base_symbol(registry, coin) else {
        return Ok(ParseOutcome::Error(format!("unknown hyperliquid coin '{coin}'")));
    };
    let [bid, ask] = levels;
    if bid.is_none() && ask.is_none() {
        return Ok(ParseOutcome::Control);
    }
    // A missing side keeps the `serde` path's convention: (0, 0), which every consumer reads as
    // "no two-sided quote".
    let side = |lvl: Option<RawLevel<'_>>, label: &str| -> Result<(i64, i64), ParseOutcome> {
        match lvl {
            None => Ok((0, 0)),
            Some((px, sz)) => match (parse_fixed_e8(px), parse_fixed_e8(sz)) {
                (Some(px), Some(sz)) => Ok((px, sz)),
                _ => Err(ParseOutcome::Error(format!(
                    "invalid hyperliquid bbo {label} px={} sz={}",
                    String::from_utf8_lossy(px),
                    String::from_utf8_lossy(sz)
                ))),
            },
        }
    };
    let (bid_px, bid_qty) = match side(bid, "bid") {
        Ok(v) => v,
        Err(e) => return Ok(e),
    };
    let (ask_px, ask_qty) = match side(ask, "ask") {
        Ok(v) => v,
        Err(e) => return Ok(e),
    };
    timings.exchange_ts_ns = time.saturating_mul(1_000_000);
    out.push(NormalizedEvent {
        venue: VenueId::Hyperliquid,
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

fn hl_fast_trades(
    c: &mut JsonCursor<'_>,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let start = out.len();
    let mut error: Option<ParseOutcome> = None;
    c.read_array(|tc| {
        let mut coin: Option<&str> = None;
        let mut side: Option<&[u8]> = None;
        let mut px: Option<&[u8]> = None;
        let mut sz: Option<&[u8]> = None;
        let mut time: Option<i64> = None;
        let mut tid: Option<u64> = None;
        tc.read_object(|k, fc| match k {
            b"coin" => {
                coin = Some(fc.read_str()?);
                Ok(())
            }
            b"side" => {
                side = Some(fc.read_raw_str()?);
                Ok(())
            }
            b"px" => {
                px = Some(fc.read_raw_str()?);
                Ok(())
            }
            b"sz" => {
                sz = Some(fc.read_raw_str()?);
                Ok(())
            }
            b"time" => {
                time = Some(fc.read_i64()?);
                Ok(())
            }
            b"tid" => {
                tid = Some(fc.read_u64()?);
                Ok(())
            }
            _ => fc.skip_value(),
        })?;
        let (Some(coin), Some(side), Some(px), Some(sz), Some(time), Some(tid)) =
            (coin, side, px, sz, time, tid)
        else {
            return Err(FastJsonErr::NeedsFallback);
        };
        if error.is_some() {
            return Ok(());
        }
        let Some(symbol) = resolve_usd_or_base_symbol(registry, coin) else {
            error = Some(ParseOutcome::Error(format!("unknown hyperliquid coin '{coin}'")));
            return Ok(());
        };
        let (Some(price), Some(qty)) = (parse_fixed_e8(px), parse_fixed_e8(sz)) else {
            error = Some(ParseOutcome::Error(format!(
                "invalid hyperliquid trade px={} sz={}",
                String::from_utf8_lossy(px),
                String::from_utf8_lossy(sz)
            )));
            return Ok(());
        };
        let aggressor_side = match side {
            b"B" => Side::Bid,
            b"A" => Side::Ask,
            other => {
                error = Some(ParseOutcome::Error(format!(
                    "unknown hyperliquid trade side '{}'",
                    String::from_utf8_lossy(other)
                )));
                return Ok(());
            }
        };
        let mut e_timings = timings;
        e_timings.exchange_ts_ns = time.saturating_mul(1_000_000);
        out.push(NormalizedEvent {
            venue: VenueId::Hyperliquid,
            symbol,
            // `tid` is a non-monotonic hash: dedup on (time, payload incl. trade_id).
            seq: 0,
            timings: e_timings,
            payload: MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                trade_id: tid,
            },
        });
        Ok(())
    })?;
    if let Some(err) = error {
        out.truncate(start);
        return Ok(err);
    }
    Ok(ParseOutcome::Events(out.len() - start))
}
