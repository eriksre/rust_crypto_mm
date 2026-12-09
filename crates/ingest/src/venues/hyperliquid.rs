use std::time::Duration;

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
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
pub struct HyperliquidAdapter;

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
        }
        msgs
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
        let env: HlEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("hyperliquid envelope: {err}")),
        };

        match env.channel {
            "subscriptionResponse" | "pong" => ParseOutcome::Control,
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
}
