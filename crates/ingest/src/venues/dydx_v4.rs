use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{
    canonical_base, parse_iso8601_utc_ns, parse_or_hash_id, resolve_usd_or_base_symbol,
};

const DYDX_V4_WS: &str = "wss://indexer.dydx.trade/v4/ws";

/// dYdX v4 Indexer WebSocket adapter (`v4_orderbook` + `v4_trades`).
///
/// Protocol notes (verified against live endpoint):
/// - **CRITICAL:** `message_id` is strictly **per-connection** (starts at 0 on each socket) and
///   MUST NEVER be used as `NormalizedEvent.seq` across racing connections!
/// - `v4_orderbook` snapshots (`type: "subscribed"`) carry `{"price":"...","size":"..."}` objects
///   and deltas (`type: "channel_data"`) carry `["price","size"]` arrays with NO exchange timestamp
///   and NO global sequence -> emit `seq = 0`, `exchange_ts_ns = 0` for content-hash dedup.
/// - `v4_trades` carry global hex `id` and ISO-8601 `createdAt` (ms precision).
///
/// ## Known Transport Limitation (`HTTP 426 Upgrade Required` / `permessage-deflate`)
/// The public Cloudflare-fronted endpoint (`wss://indexer.dydx.trade/v4/ws`) requires RFC 7692
/// `permessage-deflate` WebSocket compression and rejects clients that do not negotiate it with
/// `HTTP 426 Upgrade Required` (`"This WebSocket endpoint requires permessage-deflate compression"`).
///
/// `tokio-tungstenite 0.26` / `tungstenite 0.26` does **not** implement RFC 7692
/// `permessage-deflate`: it never negotiates `Sec-WebSocket-Extensions: permessage-deflate`, has no
/// per-message inflate decompression state, and unconditionally rejects any frame with `RSV1` set
/// (`ProtocolError::NonZeroReservedBits`). Connecting to the public `indexer.dydx.trade` endpoint
/// therefore fails during WS upgrade (surfaced loudly with the HTTP 426 body and explanation by
/// [`crate::ws::WsError::WsHandshake`]) until either a `permessage-deflate`-capable WS transport /
/// local proxy is used or a self-hosted dYdX v4 indexer without the Cloudflare deflate gate is
/// configured.
pub struct DydxV4Adapter;

#[derive(Deserialize)]
struct DydxEnvelope<'a> {
    #[serde(borrow, rename = "type")]
    msg_type: &'a str,
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(borrow)]
    id: Option<&'a str>,
    #[serde(borrow)]
    message: Option<&'a str>,
    contents: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct DydxObSnapshotLevel<'a> {
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    size: &'a str,
}

#[derive(Deserialize)]
struct DydxObSnapshotContents<'a> {
    #[serde(borrow, default)]
    bids: Vec<DydxObSnapshotLevel<'a>>,
    #[serde(borrow, default)]
    asks: Vec<DydxObSnapshotLevel<'a>>,
}

#[derive(Deserialize)]
struct DydxObDeltaContents<'a> {
    #[serde(borrow, default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(Deserialize)]
struct DydxTradesContents<'a> {
    #[serde(borrow, default)]
    trades: Vec<DydxTrade<'a>>,
}

#[derive(Deserialize)]
struct DydxTrade<'a> {
    #[serde(borrow)]
    id: &'a str,
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    size: &'a str,
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow, rename = "createdAt")]
    created_at: &'a str,
}

fn canonical_to_dydx_market(sym: &str) -> String {
    let base = canonical_base(sym).to_ascii_uppercase();
    format!("{base}-USD")
}

impl VenueAdapter for DydxV4Adapter {
    fn venue_id(&self) -> VenueId {
        VenueId::DydxV4
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![DYDX_V4_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let market = canonical_to_dydx_market(sym);
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"v4_orderbook","id":"{market}"}}"#
            ));
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"v4_trades","id":"{market}"}}"#
            ));
        }
        msgs
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: DydxEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("dydx envelope: {err}")),
        };

        match env.msg_type {
            "connected" | "unsubscribed" => return ParseOutcome::Control,
            "error" => {
                return ParseOutcome::Error(format!(
                    "dydx error: {}",
                    env.message.unwrap_or("unknown")
                ));
            }
            "subscribed" | "channel_data" => {}
            other => {
                return ParseOutcome::Error(format!("unexpected dydx message type '{other}'"));
            }
        }

        let Some(channel) = env.channel else {
            return ParseOutcome::Error("dydx frame missing channel".to_string());
        };
        let Some(raw_contents) = env.contents else {
            return ParseOutcome::Control;
        };

        match channel {
            "v4_orderbook" => {
                let Some(market) = env.id else {
                    return ParseOutcome::Error("dydx v4_orderbook missing id".to_string());
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, market) else {
                    return ParseOutcome::Error(format!("unknown dydx market '{market}'"));
                };

                // Orderbook snapshots & deltas have NO exchange timestamp -> keep exchange_ts_ns = 0.
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = 0;

                if env.msg_type == "subscribed" {
                    let snap: DydxObSnapshotContents<'_> =
                        match serde_json::from_str(raw_contents.get()) {
                            Ok(v) => v,
                            Err(err) => {
                                return ParseOutcome::Error(format!(
                                    "dydx v4_orderbook snapshot: {err}"
                                ));
                            }
                        };
                    let mut bids = Vec::with_capacity(snap.bids.len());
                    for lvl in snap.bids {
                        let (Some(price), Some(qty)) = (
                            parse_fixed_e8(lvl.price.as_bytes()),
                            parse_fixed_e8(lvl.size.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid dydx snapshot bid price={} size={}",
                                lvl.price, lvl.size
                            ));
                        };
                        bids.push(BookLevel::new(price, qty));
                    }
                    let mut asks = Vec::with_capacity(snap.asks.len());
                    for lvl in snap.asks {
                        let (Some(price), Some(qty)) = (
                            parse_fixed_e8(lvl.price.as_bytes()),
                            parse_fixed_e8(lvl.size.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid dydx snapshot ask price={} size={}",
                                lvl.price, lvl.size
                            ));
                        };
                        asks.push(BookLevel::new(price, qty));
                    }
                    out.push(NormalizedEvent {
                        venue: VenueId::DydxV4,
                        symbol,
                        // NEVER use per-connection `message_id` as cross-connection seq!
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::BookSnapshot { bids, asks },
                    });
                    return ParseOutcome::Events(1);
                }

                let delta: DydxObDeltaContents<'_> = match serde_json::from_str(raw_contents.get())
                {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!("dydx v4_orderbook delta: {err}"));
                    }
                };
                let total = delta.bids.len() + delta.asks.len();
                if total == 0 {
                    return ParseOutcome::Control;
                }
                let mut emitted = 0usize;
                for [px_str, sz_str] in delta.bids {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(px_str.as_bytes()),
                        parse_fixed_e8(sz_str.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid dydx delta bid [{px_str}, {sz_str}]"
                        ));
                    };
                    emitted += 1;
                    out.push(NormalizedEvent {
                        venue: VenueId::DydxV4,
                        symbol,
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Bid,
                            price,
                            qty,
                            is_last_in_batch: emitted == total,
                        },
                    });
                }
                for [px_str, sz_str] in delta.asks {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(px_str.as_bytes()),
                        parse_fixed_e8(sz_str.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid dydx delta ask [{px_str}, {sz_str}]"
                        ));
                    };
                    emitted += 1;
                    out.push(NormalizedEvent {
                        venue: VenueId::DydxV4,
                        symbol,
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Ask,
                            price,
                            qty,
                            is_last_in_batch: emitted == total,
                        },
                    });
                }
                ParseOutcome::Events(emitted)
            }
            "v4_trades" => {
                // Initial `subscribed` payload on `v4_trades` is a historical backfill (~1000 old
                // trades); ignore it so reconnects never replay stale prints into live strategy state.
                if env.msg_type == "subscribed" {
                    return ParseOutcome::Control;
                }
                let Some(market) = env.id else {
                    return ParseOutcome::Error("dydx v4_trades missing id".to_string());
                };
                let Some(symbol) = resolve_usd_or_base_symbol(registry, market) else {
                    return ParseOutcome::Error(format!("unknown dydx market '{market}'"));
                };
                let body: DydxTradesContents<'_> = match serde_json::from_str(raw_contents.get()) {
                    Ok(v) => v,
                    Err(err) => return ParseOutcome::Error(format!("dydx v4_trades: {err}")),
                };
                if body.trades.is_empty() {
                    return ParseOutcome::Control;
                }
                let mut emitted = 0usize;
                for tr in body.trades {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(tr.price.as_bytes()),
                        parse_fixed_e8(tr.size.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid dydx trade price={} size={}",
                            tr.price, tr.size
                        ));
                    };
                    let aggressor_side = match tr.side {
                        "BUY" | "buy" => Side::Bid,
                        "SELL" | "sell" => Side::Ask,
                        other => {
                            return ParseOutcome::Error(format!(
                                "unknown dydx trade side '{other}'"
                            ));
                        }
                    };
                    let Some(ts_ns) = parse_iso8601_utc_ns(tr.created_at) else {
                        return ParseOutcome::Error(format!(
                            "invalid dydx trade createdAt '{}'",
                            tr.created_at
                        ));
                    };
                    let trade_id = parse_or_hash_id(tr.id);
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ns;
                    // Use seq = 0 so cross-connection dedup matches `(exchange_ts_ns, payload_hash)`
                    // (which incorporates the unique `trade_id`), avoiding false drops from
                    // non-monotonic hex hashes or reverse-ordered initial snapshots.
                    out.push(NormalizedEvent {
                        venue: VenueId::DydxV4,
                        symbol,
                        seq: 0,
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
            other => ParseOutcome::Error(format!("unexpected dydx channel '{other}'")),
        }
    }
}
