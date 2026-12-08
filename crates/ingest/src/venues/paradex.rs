use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, parse_or_hash_id, resolve_usd_or_base_symbol};

const PARADEX_WS_SBE: &str = "wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3";

const SBE_HEADER_LEN: usize = 8;
const PARADEX_SBE_SCHEMA_ID: u16 = 1;
const SBE_INT64_NULL: i64 = i64::MIN;

// Paradex SBE template IDs (from official `paradex_1_0.xml`, schema 1:3).
const TEMPLATE_TRADE: u16 = 1;
const TEMPLATE_BBO: u16 = 2;
const TEMPLATE_BOOK: u16 = 3;
const TEMPLATE_MARKET_SUMMARY: u16 = 4;
const TEMPLATE_FUNDING_DATA: u16 = 5;
const TEMPLATE_FUNDING_COMPARISON: u16 = 6;
const TEMPLATE_HEARTBEAT: u16 = 40;
const TEMPLATE_SUBSCRIBED: u16 = 41;

const TRADE_MIN_BLOCK_LEN: usize = 50;
const BBO_MIN_BLOCK_LEN: usize = 48;
const BOOK_MIN_BLOCK_LEN: usize = 89;

/// Paradex DEX Perpetuals adapter with hybrid JSON-RPC 2.0 control + zero-copy SBE binary decoding.
///
/// Protocol notes (verified against live endpoint + `paradex_1_0.xml` schema `1:3`):
/// - Connection URL MUST carry `?sbeSchemaId=1&sbeSchemaVersion=3` (plain `/v1` returns HTTP 400).
/// - Subscribe requests and acks/errors are JSON-RPC 2.0 UTF-8 text frames.
/// - Market-data frames are uncompressed little-endian SBE binary frames (opcode 0x2).
/// - All SBE prices/quantities use fixed exponent `-8` (`int64` mantissa * 1e-8), matching
///   `mm-core` fixed-point `1e-8` directly with zero scaling or floating-point math!
/// - All SBE timestamps are `int64` microseconds UTC (`* 1_000` -> ns).
pub struct ParadexAdapter;

#[derive(Deserialize)]
struct ParadexJsonRpc<'a> {
    error: Option<&'a RawValue>,
    result: Option<&'a RawValue>,
    #[serde(borrow)]
    method: Option<&'a str>,
}

fn canonical_to_paradex_market(sym: &str) -> String {
    let base = canonical_base(sym).to_ascii_uppercase();
    format!("{base}-USD-PERP")
}

#[inline]
fn is_json_rpc_frame(bytes: &[u8]) -> bool {
    if bytes.len() < 2 || bytes[0] != b'{' {
        return false;
    }
    // JSON-RPC objects begin with `{"` (or `{` + ASCII whitespace); SBE headers with
    // blockLength == 123 (`0x7b`) have high byte `0x00`, never `"` or whitespace.
    bytes[1] == b'"' || bytes[1].is_ascii_whitespace()
}

#[inline]
fn read_u16_le(buf: &[u8], offset: usize) -> Option<u16> {
    let slice = buf.get(offset..offset + 2)?;
    Some(u16::from_le_bytes([slice[0], slice[1]]))
}

#[inline]
fn read_i64_le(buf: &[u8], offset: usize) -> Option<i64> {
    let slice = buf.get(offset..offset + 8)?;
    Some(i64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

#[inline]
fn read_var_string8(buf: &[u8], offset: usize) -> Option<(&str, usize)> {
    let len = *buf.get(offset)? as usize;
    let start = offset + 1;
    let end = start.checked_add(len)?;
    let s = std::str::from_utf8(buf.get(start..end)?).ok()?;
    Some((s, end))
}

#[inline]
fn null_i64_to_zero(v: i64) -> i64 {
    if v == SBE_INT64_NULL { 0 } else { v }
}

impl VenueAdapter for ParadexAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Paradex
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![PARADEX_WS_SBE.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        let mut req_id = 1u32;
        for sym in symbols {
            let market = canonical_to_paradex_market(sym);
            msgs.push(format!(
                r#"{{"jsonrpc":"2.0","method":"subscribe","params":{{"channel":"bbo.{market}"}},"id":{req_id}}}"#
            ));
            req_id += 1;
            msgs.push(format!(
                r#"{{"jsonrpc":"2.0","method":"subscribe","params":{{"channel":"trades.{market}"}},"id":{req_id}}}"#
            ));
            req_id += 1;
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
        if is_json_rpc_frame(bytes) {
            let rpc: ParadexJsonRpc<'_> = match serde_json::from_slice(bytes) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("paradex json-rpc: {err}")),
            };
            if let Some(err_raw) = rpc.error {
                if err_raw.get() != "null" {
                    return ParseOutcome::Error(format!("paradex rpc error: {}", err_raw.get()));
                }
            }
            if rpc.result.is_some() || rpc.method.is_some() {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Error("paradex json-rpc frame missing result/method".to_string());
        }

        if bytes.len() < SBE_HEADER_LEN {
            return ParseOutcome::Error(format!(
                "paradex SBE frame too short: {} bytes",
                bytes.len()
            ));
        }

        let block_len = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        let template_id = u16::from_le_bytes([bytes[2], bytes[3]]);
        let schema_id = u16::from_le_bytes([bytes[4], bytes[5]]);
        let _version = u16::from_le_bytes([bytes[6], bytes[7]]);

        if schema_id != PARADEX_SBE_SCHEMA_ID {
            return ParseOutcome::Error(format!(
                "unexpected paradex SBE schemaId={schema_id} (expected {PARADEX_SBE_SCHEMA_ID})"
            ));
        }

        let var_offset = SBE_HEADER_LEN.saturating_add(block_len);
        if bytes.len() < var_offset {
            return ParseOutcome::Error(format!(
                "paradex SBE frame truncated: len={} < header+block={var_offset}",
                bytes.len()
            ));
        }

        match template_id {
            TEMPLATE_HEARTBEAT | TEMPLATE_SUBSCRIBED => ParseOutcome::Control,
            TEMPLATE_BBO => parse_sbe_bbo(bytes, block_len, var_offset, registry, timings, out),
            TEMPLATE_TRADE => parse_sbe_trade(bytes, block_len, var_offset, registry, timings, out),
            TEMPLATE_BOOK => parse_sbe_book(bytes, block_len, var_offset, registry, timings, out),
            TEMPLATE_MARKET_SUMMARY | TEMPLATE_FUNDING_DATA | TEMPLATE_FUNDING_COMPARISON => {
                ParseOutcome::Control
            }
            other => ParseOutcome::Error(format!("unknown paradex SBE templateId={other}")),
        }
    }
}

fn parse_sbe_bbo(
    bytes: &[u8],
    block_len: usize,
    var_offset: usize,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    if block_len < BBO_MIN_BLOCK_LEN {
        return ParseOutcome::Error(format!(
            "paradex SBE BboEvent blockLength={block_len} < {BBO_MIN_BLOCK_LEN}"
        ));
    }
    let ts_us = read_i64_le(bytes, SBE_HEADER_LEN).unwrap();
    let seq_raw = read_i64_le(bytes, SBE_HEADER_LEN + 8).unwrap();
    let bid_px = null_i64_to_zero(read_i64_le(bytes, SBE_HEADER_LEN + 16).unwrap());
    let bid_qty = null_i64_to_zero(read_i64_le(bytes, SBE_HEADER_LEN + 24).unwrap());
    let ask_px = null_i64_to_zero(read_i64_le(bytes, SBE_HEADER_LEN + 32).unwrap());
    let ask_qty = null_i64_to_zero(read_i64_le(bytes, SBE_HEADER_LEN + 40).unwrap());

    let Some((market, _)) = read_var_string8(bytes, var_offset) else {
        return ParseOutcome::Error("paradex SBE BboEvent truncated market varString8".to_string());
    };
    let Some(symbol) = resolve_usd_or_base_symbol(registry, market) else {
        return ParseOutcome::Error(format!("unknown paradex market '{market}'"));
    };

    let mut e_timings = timings;
    e_timings.exchange_ts_ns = if ts_us > 0 {
        ts_us.saturating_mul(1_000)
    } else {
        0
    };
    out.push(NormalizedEvent {
        venue: VenueId::Paradex,
        symbol,
        seq: if seq_raw > 0 { seq_raw as u64 } else { 0 },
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

fn parse_sbe_trade(
    bytes: &[u8],
    block_len: usize,
    var_offset: usize,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    if block_len < TRADE_MIN_BLOCK_LEN {
        return ParseOutcome::Error(format!(
            "paradex SBE TradeEvent blockLength={block_len} < {TRADE_MIN_BLOCK_LEN}"
        ));
    }
    let ts_us = read_i64_le(bytes, SBE_HEADER_LEN).unwrap();
    let _seq_raw = read_i64_le(bytes, SBE_HEADER_LEN + 8).unwrap();
    let trade_id_low = read_i64_le(bytes, SBE_HEADER_LEN + 16).unwrap();
    let side_raw = bytes[SBE_HEADER_LEN + 24];
    let price = read_i64_le(bytes, SBE_HEADER_LEN + 25).unwrap();
    let size = read_i64_le(bytes, SBE_HEADER_LEN + 33).unwrap();
    let created_at_us = read_i64_le(bytes, SBE_HEADER_LEN + 41).unwrap();

    let aggressor_side = match side_raw {
        1 => Side::Bid,
        2 => Side::Ask,
        other => {
            return ParseOutcome::Error(format!("unknown paradex SBE trade side={other}"));
        }
    };
    if price == SBE_INT64_NULL || size == SBE_INT64_NULL {
        return ParseOutcome::Error("paradex SBE TradeEvent null price or size".to_string());
    }

    let Some((market, next_off)) = read_var_string8(bytes, var_offset) else {
        return ParseOutcome::Error(
            "paradex SBE TradeEvent truncated market varString8".to_string(),
        );
    };
    let Some(symbol) = resolve_usd_or_base_symbol(registry, market) else {
        return ParseOutcome::Error(format!("unknown paradex market '{market}'"));
    };

    // Schema 1:2+ appends `tradeIdStr` (varString8) carrying the full 28-digit trade ID.
    // Prefer `tradeIdStr` when present; fall back to `tradeId` low 64 bits if absent.
    let trade_id = if next_off < bytes.len() {
        match read_var_string8(bytes, next_off) {
            Some((id_str, _)) if !id_str.is_empty() => parse_or_hash_id(id_str),
            Some(_) => trade_id_low as u64,
            None => {
                return ParseOutcome::Error(
                    "paradex SBE TradeEvent truncated tradeIdStr varString8".to_string(),
                );
            }
        }
    } else {
        trade_id_low as u64
    };

    let best_ts_us = if created_at_us > 0 {
        created_at_us
    } else {
        ts_us
    };
    let mut e_timings = timings;
    e_timings.exchange_ts_ns = if best_ts_us > 0 {
        best_ts_us.saturating_mul(1_000)
    } else {
        0
    };

    // Use `seq = 0` so multiple fills sharing one matching-engine `seq` (or block trades with
    // `seq == 0`) never collide in `PacketDeduplicator`, while cross-connection duplicates are
    // caught identically via `(exchange_ts_ns, payload_hash(price, qty, side, trade_id))`.
    out.push(NormalizedEvent {
        venue: VenueId::Paradex,
        symbol,
        seq: 0,
        timings: e_timings,
        payload: MarketEvent::Trade {
            price,
            qty: size,
            aggressor_side,
            trade_id,
        },
    });
    ParseOutcome::Events(1)
}

fn parse_sbe_book(
    bytes: &[u8],
    block_len: usize,
    var_offset: usize,
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    if block_len < BOOK_MIN_BLOCK_LEN {
        return ParseOutcome::Error(format!(
            "paradex SBE BookEvent blockLength={block_len} < {BOOK_MIN_BLOCK_LEN}"
        ));
    }
    let ts_us = read_i64_le(bytes, SBE_HEADER_LEN).unwrap();
    let seq_raw = read_i64_le(bytes, SBE_HEADER_LEN + 8).unwrap();
    let pkg_type = bytes[SBE_HEADER_LEN + 16];

    let mut pos = var_offset;
    let (Some(bid_blk), Some(bid_cnt)) = (read_u16_le(bytes, pos), read_u16_le(bytes, pos + 2))
    else {
        return ParseOutcome::Error("paradex SBE BookEvent truncated bids group header".to_string());
    };
    pos += 4;
    let bid_blk = bid_blk as usize;
    let bid_cnt = bid_cnt as usize;
    if bid_cnt > 0 && bid_blk < 16 {
        return ParseOutcome::Error(format!(
            "paradex SBE BookEvent invalid bids group blockLength={bid_blk}"
        ));
    }
    let bid_bytes = match bid_cnt.checked_mul(bid_blk) {
        Some(n) if pos.saturating_add(n) <= bytes.len() => n,
        _ => return ParseOutcome::Error("paradex SBE BookEvent truncated bids group".to_string()),
    };
    let bids_start = pos;
    pos += bid_bytes;

    let (Some(ask_blk), Some(ask_cnt)) = (read_u16_le(bytes, pos), read_u16_le(bytes, pos + 2))
    else {
        return ParseOutcome::Error("paradex SBE BookEvent truncated asks group header".to_string());
    };
    pos += 4;
    let ask_blk = ask_blk as usize;
    let ask_cnt = ask_cnt as usize;
    if ask_cnt > 0 && ask_blk < 16 {
        return ParseOutcome::Error(format!(
            "paradex SBE BookEvent invalid asks group blockLength={ask_blk}"
        ));
    }
    let ask_bytes = match ask_cnt.checked_mul(ask_blk) {
        Some(n) if pos.saturating_add(n) <= bytes.len() => n,
        _ => return ParseOutcome::Error("paradex SBE BookEvent truncated asks group".to_string()),
    };
    let asks_start = pos;
    pos += ask_bytes;

    let Some((market, _)) = read_var_string8(bytes, pos) else {
        return ParseOutcome::Error(
            "paradex SBE BookEvent truncated market varString8".to_string(),
        );
    };
    let Some(symbol) = resolve_usd_or_base_symbol(registry, market) else {
        return ParseOutcome::Error(format!("unknown paradex market '{market}'"));
    };

    let mut e_timings = timings;
    e_timings.exchange_ts_ns = if ts_us > 0 {
        ts_us.saturating_mul(1_000)
    } else {
        0
    };

    match pkg_type {
        // SNAPSHOT
        0 => {
            let mut bids = Vec::with_capacity(bid_cnt);
            for i in 0..bid_cnt {
                let off = bids_start + i * bid_blk;
                let price = read_i64_le(bytes, off).unwrap();
                let qty = read_i64_le(bytes, off + 8).unwrap();
                bids.push(BookLevel::new(price, qty));
            }
            let mut asks = Vec::with_capacity(ask_cnt);
            for i in 0..ask_cnt {
                let off = asks_start + i * ask_blk;
                let price = read_i64_le(bytes, off).unwrap();
                let qty = read_i64_le(bytes, off + 8).unwrap();
                asks.push(BookLevel::new(price, qty));
            }
            out.push(NormalizedEvent {
                venue: VenueId::Paradex,
                symbol,
                seq: if seq_raw > 0 { seq_raw as u64 } else { 0 },
                timings: e_timings,
                payload: MarketEvent::BookSnapshot { bids, asks },
            });
            ParseOutcome::Events(1)
        }
        // DELTA
        1 => {
            let total = bid_cnt + ask_cnt;
            if total == 0 {
                return ParseOutcome::Control;
            }
            let delta_seq = if total == 1 && seq_raw > 0 {
                seq_raw as u64
            } else {
                0
            };
            let mut emitted = 0usize;
            for i in 0..bid_cnt {
                let off = bids_start + i * bid_blk;
                let price = read_i64_le(bytes, off).unwrap();
                let qty = read_i64_le(bytes, off + 8).unwrap();
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Paradex,
                    symbol,
                    seq: delta_seq,
                    timings: e_timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Bid,
                        price,
                        qty,
                        is_last_in_batch: emitted == total,
                    },
                });
            }
            for i in 0..ask_cnt {
                let off = asks_start + i * ask_blk;
                let price = read_i64_le(bytes, off).unwrap();
                let qty = read_i64_le(bytes, off + 8).unwrap();
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Paradex,
                    symbol,
                    seq: delta_seq,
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
        other => ParseOutcome::Error(format!("unknown paradex SBE BookEvent pkgType={other}")),
    }
}
