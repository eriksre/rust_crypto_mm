use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, epoch_ms_to_ns, parse_raw_fixed_e8, resolve_usd_or_base_symbol};

const DERIBIT_WS: &str = "wss://www.deribit.com/ws/api/v2";

/// Deribit JSON-RPC 2.0 public market-data adapter (`quote.<inst>` + `trades.<inst>.100ms`).
///
/// Protocol notes (verified against live endpoint):
/// - Symbols: `BTC-PERPETUAL`, `ETH-PERPETUAL` (inverse USD perps), and
///   `SOL_USDC-PERPETUAL` (linear USDC perp; other coins map to `<BASE>_USDC-PERPETUAL`).
/// - Sends `public/set_heartbeat` (30s) at connect and replies `public/test` on server
///   `heartbeat` `test_request` frames.
/// - `quote` carries millisecond `timestamp` and NO sequence number -> `seq = 0` for
///   `(exchange_ts_ns, payload_hash)` dedup across racing connections.
/// - `trades` carries global monotonic `trade_seq: u64` and millisecond `timestamp`.
///   Off-book prints (`block_trade_id`, `combo_trade_id`, `combo_id`, `block_rfq_id`) execute
///   outside the live CLOB BBO and are filtered out so they cannot trigger false trade-through
///   signals; regular on-book CLOB prints (including exchange liquidations) are kept.
/// - Note: Deribit restricts `.raw` subscriptions to authenticated sessions; public feeds use
///   `.100ms` for trades and real-time `quote.<instrument>` for BBO. Parser accepts both.
///
/// Opt-in [`ExtraStreams`] on the same socket (the `quote`/`trades` subscription is unchanged):
/// - `funding`: `ticker.<perp>.100ms` -> [`MarketEvent::MarkFunding`] (`mark_price`,
///   `index_price`, `funding_8h` = the rate normalised to 8 h; Deribit accrues funding
///   continuously, so `next_funding_ts_ns` is 0 = unknown) and [`MarketEvent::OpenInterest`]
///   (`open_interest`, in the instrument's amount unit: USD on inverse BTC/ETH perps). Plus
///   `deribit_volatility_index.{btc,eth}_usd` (1 Hz DVOL, `volatility` in vol points) ->
///   [`MarketEvent::VolatilityIndex`] on the BTC/ETH symbol. Option IV surfaces
///   (`markprice.options.*`, per-option tickers) are not wired: an option has no identity in the
///   `BASE-QUOTE` symbol registry.
/// - `liquidations`: ignored; on-book liquidation prints already arrive as trades.
#[derive(Debug, Clone, Copy, Default)]
pub struct DeribitAdapter {
    extra: ExtraStreams,
}

impl DeribitAdapter {
    pub fn new(extra: ExtraStreams) -> Self {
        Self { extra }
    }
}

#[derive(Deserialize)]
struct DeribitTicker<'a> {
    timestamp: i64,
    #[serde(borrow)]
    instrument_name: &'a str,
    mark_price: &'a RawValue,
    index_price: &'a RawValue,
    /// Funding rate normalised to 8 hours (fraction, may be in scientific notation).
    funding_8h: &'a RawValue,
    open_interest: &'a RawValue,
}

#[derive(Deserialize)]
struct DeribitVolIndex<'a> {
    timestamp: i64,
    /// `btc_usd` / `eth_usd`.
    #[serde(borrow)]
    index_name: &'a str,
    volatility: &'a RawValue,
}

/// Underlyings Deribit publishes a DVOL index for.
const DVOL_BASES: [&str; 2] = ["BTC", "ETH"];

#[derive(Deserialize)]
struct DeribitEnvelope<'a> {
    #[serde(borrow)]
    method: Option<&'a str>,
    params: Option<&'a RawValue>,
    result: Option<&'a RawValue>,
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct DeribitHeartbeatParams<'a> {
    #[serde(borrow, rename = "type")]
    hb_type: &'a str,
}

#[derive(Deserialize)]
struct DeribitSubParams<'a> {
    #[serde(borrow)]
    channel: &'a str,
    data: &'a RawValue,
}

#[derive(Deserialize)]
struct DeribitQuote<'a> {
    timestamp: i64,
    #[serde(borrow)]
    instrument_name: &'a str,
    best_bid_price: &'a RawValue,
    best_bid_amount: &'a RawValue,
    best_ask_price: &'a RawValue,
    best_ask_amount: &'a RawValue,
}

#[derive(Deserialize)]
struct DeribitTrade<'a> {
    timestamp: i64,
    #[serde(borrow)]
    instrument_name: &'a str,
    price: &'a RawValue,
    amount: &'a RawValue,
    #[serde(borrow)]
    direction: &'a str,
    trade_seq: u64,
    #[serde(borrow, default)]
    block_trade_id: Option<&'a RawValue>,
    #[serde(borrow, default)]
    combo_trade_id: Option<&'a RawValue>,
    #[serde(borrow, default)]
    combo_id: Option<&'a RawValue>,
    #[serde(borrow, default)]
    block_rfq_id: Option<&'a RawValue>,
}

#[inline]
fn is_present_raw_id(v: Option<&RawValue>) -> bool {
    let Some(raw) = v else {
        return false;
    };
    let s = raw.get().trim();
    !s.is_empty() && s != "null" && s != "\"\""
}

impl DeribitTrade<'_> {
    /// Returns `true` for off-book prints (block trades, combo trades, block RFQ prints)
    /// that execute outside the live CLOB BBO.
    #[inline]
    fn is_off_book(&self) -> bool {
        is_present_raw_id(self.block_trade_id)
            || is_present_raw_id(self.combo_trade_id)
            || is_present_raw_id(self.combo_id)
            || is_present_raw_id(self.block_rfq_id)
    }
}

#[derive(Deserialize)]
struct DeribitBook<'a> {
    timestamp: i64,
    #[serde(borrow, rename = "type")]
    book_type: &'a str,
    change_id: u64,
    #[serde(borrow)]
    instrument_name: &'a str,
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 3]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 3]>,
}

fn canonical_to_deribit_instrument(sym: &str) -> String {
    let base = canonical_base(sym).to_ascii_uppercase();
    match base.as_str() {
        "BTC" | "ETH" => format!("{base}-PERPETUAL"),
        other => format!("{other}_USDC-PERPETUAL"),
    }
}

impl VenueAdapter for DeribitAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Deribit
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![DERIBIT_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut channels = Vec::with_capacity(symbols.len() * 4);
        let mut dvol_bases: Vec<String> = Vec::new();
        for sym in symbols {
            let inst = canonical_to_deribit_instrument(sym);
            channels.push(format!("\"quote.{inst}\""));
            channels.push(format!("\"trades.{inst}.100ms\""));
            if self.extra.funding {
                channels.push(format!("\"ticker.{inst}.100ms\""));
                let base = canonical_base(sym).to_ascii_uppercase();
                if DVOL_BASES.contains(&base.as_str()) && !dvol_bases.contains(&base) {
                    channels.push(format!(
                        "\"deribit_volatility_index.{}_usd\"",
                        base.to_ascii_lowercase()
                    ));
                    dvol_bases.push(base);
                }
            }
        }
        vec![
            r#"{"jsonrpc":"2.0","id":1,"method":"public/set_heartbeat","params":{"interval":30}}"#
                .to_string(),
            format!(
                r#"{{"jsonrpc":"2.0","id":2,"method":"public/subscribe","params":{{"channels":[{}]}}}}"#,
                channels.join(",")
            ),
        ]
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        if frame.len() <= 256 && frame.windows(12).any(|w| w == b"test_request") {
            let env: DeribitEnvelope<'_> = serde_json::from_slice(frame).ok()?;
            if env.method == Some("heartbeat")
                && let Some(raw_params) = env.params
                && let Ok(hp) = serde_json::from_str::<DeribitHeartbeatParams<'_>>(raw_params.get())
                && hp.hb_type == "test_request"
            {
                return Some(
                    r#"{"jsonrpc":"2.0","id":999,"method":"public/test","params":{}}"#.to_string(),
                );
            }
        }
        None
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: DeribitEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("deribit envelope: {err}")),
        };

        if let Some(err_raw) = env.error
            && err_raw.get() != "null"
        {
            return ParseOutcome::Error(format!("deribit rpc error: {}", err_raw.get()));
        }

        match env.method {
            None => {
                if env.result.is_some() {
                    return ParseOutcome::Control;
                }
                return ParseOutcome::Error("deribit frame missing method and result".to_string());
            }
            Some("heartbeat") => return ParseOutcome::Control,
            Some("subscription") => {}
            Some(other) => {
                return ParseOutcome::Error(format!("unexpected deribit method '{other}'"));
            }
        }

        let Some(raw_params) = env.params else {
            return ParseOutcome::Error("deribit subscription missing params".to_string());
        };
        let sub: DeribitSubParams<'_> = match serde_json::from_str(raw_params.get()) {
            Ok(s) => s,
            Err(err) => return ParseOutcome::Error(format!("deribit params: {err}")),
        };

        if sub.channel.starts_with("quote.") {
            let q: DeribitQuote<'_> = match serde_json::from_str(sub.data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("deribit quote: {err}")),
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, q.instrument_name) else {
                return ParseOutcome::Error(format!(
                    "unknown deribit instrument '{}'",
                    q.instrument_name
                ));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_raw_fixed_e8(q.best_bid_price),
                parse_raw_fixed_e8(q.best_bid_amount),
                parse_raw_fixed_e8(q.best_ask_price),
                parse_raw_fixed_e8(q.best_ask_amount),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid deribit quote bp={} ba={} ap={} aa={}",
                    q.best_bid_price.get(),
                    q.best_bid_amount.get(),
                    q.best_ask_price.get(),
                    q.best_ask_amount.get()
                ));
            };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = q.timestamp.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::Deribit,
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
            return ParseOutcome::Events(1);
        }

        if sub.channel.starts_with("trades.") {
            let trades: Vec<DeribitTrade<'_>> = match serde_json::from_str(sub.data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("deribit trades: {err}")),
            };
            let mut emitted = 0usize;
            for tr in trades {
                if tr.is_off_book() {
                    continue;
                }
                let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.instrument_name) else {
                    return ParseOutcome::Error(format!(
                        "unknown deribit instrument '{}'",
                        tr.instrument_name
                    ));
                };
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(tr.price), parse_raw_fixed_e8(tr.amount))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid deribit trade price={} amount={}",
                        tr.price.get(),
                        tr.amount.get()
                    ));
                };
                let aggressor_side = match tr.direction {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!(
                            "unknown deribit trade direction '{other}'"
                        ));
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = tr.timestamp.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::Deribit,
                    symbol,
                    seq: tr.trade_seq,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id: tr.trade_seq,
                    },
                });
                emitted += 1;
            }
            if emitted == 0 {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Events(emitted);
        }

        if sub.channel.starts_with("book.") {
            let bk: DeribitBook<'_> = match serde_json::from_str(sub.data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("deribit book: {err}")),
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, bk.instrument_name) else {
                return ParseOutcome::Error(format!(
                    "unknown deribit instrument '{}'",
                    bk.instrument_name
                ));
            };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = bk.timestamp.saturating_mul(1_000_000);

            if bk.book_type == "snapshot" {
                let mut bids = Vec::with_capacity(bk.bids.len());
                for [_act, px_raw, qty_raw] in &bk.bids {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid deribit snapshot bid [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(bk.asks.len());
                for [_act, px_raw, qty_raw] in &bk.asks {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid deribit snapshot ask [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                out.push(NormalizedEvent {
                    venue: VenueId::Deribit,
                    symbol,
                    seq: bk.change_id,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                return ParseOutcome::Events(1);
            }

            let total = bk.bids.len() + bk.asks.len();
            if total == 0 {
                return ParseOutcome::Control;
            }
            let delta_seq = if total == 1 { bk.change_id } else { 0 };
            let mut emitted = 0usize;
            for [_act, px_raw, qty_raw] in &bk.bids {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid deribit change bid [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Deribit,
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
            for [_act, px_raw, qty_raw] in &bk.asks {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid deribit change ask [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Deribit,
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
            return ParseOutcome::Events(emitted);
        }

        if sub.channel.starts_with("ticker.") {
            return parse_ticker(sub.data, registry, timings, out);
        }

        if sub.channel.starts_with("deribit_volatility_index.") {
            return parse_vol_index(sub.data, registry, timings, out);
        }

        ParseOutcome::Error(format!("unexpected deribit channel '{}'", sub.channel))
    }
}

/// `ticker.<perp>.100ms` -> mark/index/funding + open interest.
fn parse_ticker(
    raw: &RawValue,
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let t: DeribitTicker<'_> = match serde_json::from_str(raw.get()) {
        Ok(v) => v,
        Err(err) => return ParseOutcome::Error(format!("deribit ticker: {err}")),
    };
    let Some(symbol) = resolve_usd_or_base_symbol(registry, t.instrument_name) else {
        return ParseOutcome::Error(format!(
            "unknown deribit instrument '{}'",
            t.instrument_name
        ));
    };
    let (Some(mark_px), Some(index_px), Some(funding_rate_e8), Some(open_interest)) = (
        parse_raw_fixed_e8(t.mark_price).filter(|&v| v > 0),
        parse_raw_fixed_e8(t.index_price).filter(|&v| v > 0),
        parse_raw_fixed_e8(t.funding_8h),
        parse_raw_fixed_e8(t.open_interest).filter(|&v| v >= 0),
    ) else {
        return ParseOutcome::Error(format!(
            "invalid deribit ticker {} mark_price={} index_price={} funding_8h={} open_interest={}",
            t.instrument_name,
            t.mark_price.get(),
            t.index_price.get(),
            t.funding_8h.get(),
            t.open_interest.get()
        ));
    };
    let Some(ts_ns) = epoch_ms_to_ns(t.timestamp) else {
        return ParseOutcome::Error(format!(
            "deribit ticker {} timestamp {} is not 13-digit epoch ms",
            t.instrument_name, t.timestamp
        ));
    };
    timings.exchange_ts_ns = ts_ns;
    out.push(NormalizedEvent {
        venue: VenueId::Deribit,
        symbol,
        seq: 0,
        timings,
        payload: MarketEvent::MarkFunding {
            mark_px,
            index_px,
            funding_rate_e8,
            // Continuous funding: no discrete next settlement on this stream.
            next_funding_ts_ns: 0,
        },
    });
    out.push(NormalizedEvent {
        venue: VenueId::Deribit,
        symbol,
        seq: 0,
        timings,
        payload: MarketEvent::OpenInterest { open_interest },
    });
    ParseOutcome::Events(2)
}

/// `deribit_volatility_index.<ccy>_usd` -> DVOL level on that underlying's symbol.
fn parse_vol_index(
    raw: &RawValue,
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let v: DeribitVolIndex<'_> = match serde_json::from_str(raw.get()) {
        Ok(v) => v,
        Err(err) => return ParseOutcome::Error(format!("deribit volatility index: {err}")),
    };
    let Some(base) = v.index_name.strip_suffix("_usd") else {
        return ParseOutcome::Error(format!(
            "deribit volatility index name '{}' is not <ccy>_usd",
            v.index_name
        ));
    };
    // 1 Hz stream: the allocation is irrelevant.
    let base_upper = base.to_ascii_uppercase();
    let Some(symbol) = resolve_usd_or_base_symbol(registry, &base_upper) else {
        return ParseOutcome::Error(format!(
            "deribit volatility index '{}' has no registered {base_upper} symbol",
            v.index_name
        ));
    };
    let Some(value) = parse_raw_fixed_e8(v.volatility).filter(|&x| x > 0) else {
        return ParseOutcome::Error(format!(
            "invalid deribit volatility index {} volatility={}",
            v.index_name,
            v.volatility.get()
        ));
    };
    let Some(ts_ns) = epoch_ms_to_ns(v.timestamp) else {
        return ParseOutcome::Error(format!(
            "deribit volatility index {} timestamp {} is not 13-digit epoch ms",
            v.index_name, v.timestamp
        ));
    };
    timings.exchange_ts_ns = ts_ns;
    out.push(NormalizedEvent {
        venue: VenueId::Deribit,
        symbol,
        seq: 0,
        timings,
        payload: MarketEvent::VolatilityIndex { value },
    });
    ParseOutcome::Events(1)
}
