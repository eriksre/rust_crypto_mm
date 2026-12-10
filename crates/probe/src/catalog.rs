//! Built-in endpoint catalog (primary + alternate / market-maker / WS-API / regional hosts) and
//! user candidate files.
//!
//! Catalog entries are leads, not facts: an MM or regional host that returns NXDOMAIN or 403
//! from our vantage is itself a finding. Role tags say why a host is in the list; `note` says
//! what we expect from it. The DNS search in [`crate::search`] finds hosts not listed here.

use mm_core::VenueId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::servertime::{TimeSpec, TimeUnit};
use crate::target::{Target, TargetError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointRole {
    /// The documented public endpoint our adapters use.
    Primary,
    /// Documented alternate domain / port / path for the same service.
    Alternate,
    /// Market-maker program endpoint (often access-listed).
    MarketMaker,
    /// Order entry or request/response over WebSocket.
    WsApi,
    /// Region- or cloud-specific host (e.g. AWS-hosted mirror).
    Regional,
    /// Binary (SBE) encoded market data.
    Sbe,
    /// Market-data-only mirror.
    MarketDataOnly,
    /// Authenticated / user-data stream host.
    Authenticated,
    /// Not documented; plausible naming pattern worth checking.
    Speculative,
    /// From a user candidates file or DNS search.
    Custom,
}

/// One endpoint to probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Candidate {
    pub venue: Option<VenueId>,
    pub target: Target,
    pub role: EndpointRole,
    pub note: String,
    /// Set when `target` is a REST time endpoint we can read a server timestamp from.
    pub time: Option<TimeSpec>,
}

struct Builtin {
    venue: VenueId,
    url: &'static str,
    role: EndpointRole,
    note: &'static str,
    time: Option<(&'static str, TimeUnit)>,
}

const fn e(
    venue: VenueId,
    url: &'static str,
    role: EndpointRole,
    note: &'static str,
    time: Option<(&'static str, TimeUnit)>,
) -> Builtin {
    Builtin {
        venue,
        url,
        role,
        note,
        time,
    }
}

use EndpointRole as R;
use TimeUnit as U;
use VenueId as V;

const BINANCE_FAPI_TIME: Option<(&str, TimeUnit)> = Some(("/serverTime", U::Ms));
const BINANCE_API_TIME: Option<(&str, TimeUnit)> = Some(("/serverTime", U::Ms));
const BYBIT_TIME: Option<(&str, TimeUnit)> = Some(("/result/timeNano", U::Ns));
const OKX_TIME: Option<(&str, TimeUnit)> = Some(("/data/0/ts", U::Ms));
const GATE_TIME: Option<(&str, TimeUnit)> = Some(("/server_time", U::Ms));
const HTX_TIME: Option<(&str, TimeUnit)> = Some(("/ts", U::Ms));

#[rustfmt::skip]
const BUILTIN: &[Builtin] = &[
    // Binance USD-M futures
    e(V::BinanceFutures, "https://fapi.binance.com/fapi/v1/time", R::Primary, "USD-M REST", BINANCE_FAPI_TIME),
    e(V::BinanceFutures, "https://fapi-mm.binance.com/fapi/v1/time", R::MarketMaker, "USD-M REST for MM program accounts", BINANCE_FAPI_TIME),
    e(V::BinanceFutures, "https://fapi1.binance.com/fapi/v1/time", R::Speculative, "numbered fapi mirror (spot has api1..4)", BINANCE_FAPI_TIME),
    e(V::BinanceFutures, "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker", R::Primary, "book/BBO streams", None),
    e(V::BinanceFutures, "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade", R::Primary, "trade/mark streams (aggTrade only works here)", None),
    e(V::BinanceFutures, "wss://fstream-mm.binance.com/public/stream?streams=btcusdt@bookTicker", R::MarketMaker, "MM market-data stream host", None),
    e(V::BinanceFutures, "wss://fstream-auth.binance.com/ws", R::Authenticated, "user-data stream host", None),
    e(V::BinanceFutures, "wss://ws-fapi.binance.com/ws-fapi/v1", R::WsApi, "USD-M WebSocket API (order.place / order.cancel / order.modify)", None),
    e(V::BinanceFutures, "wss://ws-fapi-mm.binance.com/ws-fapi/v1", R::Speculative, "MM variant of the futures WS-API", None),
    // Binance spot
    e(V::BinanceSpot, "https://api.binance.com/api/v3/time", R::Primary, "spot REST", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://api1.binance.com/api/v3/time", R::Alternate, "documented alternate (performance) REST host", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://api2.binance.com/api/v3/time", R::Alternate, "documented alternate REST host", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://api3.binance.com/api/v3/time", R::Alternate, "documented alternate REST host", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://api4.binance.com/api/v3/time", R::Alternate, "documented alternate REST host", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://api-gcp.binance.com/api/v3/time", R::Regional, "GCP-hosted REST host", BINANCE_API_TIME),
    e(V::BinanceSpot, "https://data-api.binance.vision/api/v3/time", R::MarketDataOnly, "public market-data-only REST", BINANCE_API_TIME),
    e(V::BinanceSpot, "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker", R::Primary, "spot streams, port 9443", None),
    e(V::BinanceSpot, "wss://stream.binance.com:443/stream?streams=btcusdt@bookTicker", R::Alternate, "spot streams, port 443", None),
    e(V::BinanceSpot, "wss://stream-sbe.binance.com:9443/ws/btcusdt@bestBidAsk", R::Sbe, "SBE market data (needs X-MBX-APIKEY; expect 401 without)", None),
    e(V::BinanceSpot, "wss://data-stream.binance.vision/stream?streams=btcusdt@bookTicker", R::MarketDataOnly, "market-data-only stream mirror", None),
    e(V::BinanceSpot, "wss://ws-api.binance.com:443/ws-api/v3", R::WsApi, "spot WebSocket API", None),
    // Bybit
    e(V::BybitLinear, "https://api.bybit.com/v5/market/time", R::Primary, "v5 REST", BYBIT_TIME),
    e(V::BybitLinear, "https://api.bytick.com/v5/market/time", R::Alternate, "documented alternate REST domain", BYBIT_TIME),
    e(V::BybitLinear, "wss://stream.bybit.com/v5/public/linear", R::Primary, "linear public streams", None),
    e(V::BybitLinear, "wss://stream.bytick.com/v5/public/linear", R::Alternate, "alternate stream domain", None),
    e(V::BybitLinear, "wss://stream.bybit.com/v5/trade", R::WsApi, "WS order entry (order.create / order.create-batch)", None),
    e(V::BybitLinear, "wss://stream.bytick.com/v5/trade", R::WsApi, "alternate WS order entry domain: won 91.5% of Tokyo races, ping 2.8 vs 5.4 ms (Squad 2)", None),
    e(V::BybitLinear, "wss://stream.bybit.com/v5/private", R::Authenticated, "private streams", None),
    // OKX
    e(V::OkxSwap, "https://www.okx.com/api/v5/public/time", R::Primary, "v5 REST", OKX_TIME),
    e(V::OkxSwap, "https://aws.okx.com/api/v5/public/time", R::Regional, "AWS-hosted REST domain", OKX_TIME),
    e(V::OkxSwap, "wss://ws.okx.com/ws/v5/public", R::Primary, "public WS, port 443", None),
    e(V::OkxSwap, "wss://wsaws.okx.com/ws/v5/public", R::Regional, "AWS-hosted public WS", None),
    e(V::OkxSwap, "wss://ws.okx.com:8443/ws/v5/public", R::Alternate, "legacy port 8443 (being retired, M-003)", None),
    e(V::OkxSwap, "wss://ws.okx.com/ws/v5/private", R::WsApi, "private WS with order / batch-orders ops", None),
    e(V::OkxSwap, "wss://wsaws.okx.com/ws/v5/private", R::Regional, "AWS-hosted private WS", None),
    // Gate
    e(V::GateFutures, "https://api.gateio.ws/api/v4/spot/time", R::Primary, "v4 REST", GATE_TIME),
    e(V::GateFutures, "https://fx-api.gateio.ws/api/v4/futures/usdt/order_book?contract=BTC_USDT&limit=1", R::Alternate, "futures-dedicated REST host, 0.65 ms vs 14 ms (M-011); /spot/time 404s here. Same-AZ apne1-az4 gateway: --resolve fx-api.gateio.ws=52.69.217.12", Some(("/current", U::S))),
    e(V::GateFutures, "https://api-pub.gateio.ws/api/v4/spot/time", R::Speculative, "public-only REST domain pattern", GATE_TIME),
    e(V::GateFutures, "wss://fx-ws.gateio.ws/v4/ws/usdt", R::Primary, "USDT futures WS (also futures.order_place WS-API)", None),
    e(V::GateFutures, "wss://ws.gateio.ws/v4/ws/usdt", R::Speculative, "non-fx WS host pattern", None),
    e(V::GateFutures, "wss://fx-webws.gateio.live/v4/ws/usdt", R::Speculative, "web-client futures WS host", None),
    // Bitget
    e(V::BitgetFutures, "https://api.bitget.com/api/v2/public/time", R::Primary, "v2 REST", Some(("/data/serverTime", U::Ms))),
    e(V::BitgetFutures, "wss://ws.bitget.com/v2/ws/public", R::Primary, "v2 public WS", None),
    e(V::BitgetFutures, "wss://ws.bitget.com/v2/ws/private", R::WsApi, "v2 private WS (trade op)", None),
    e(V::BitgetFutures, "https://api-aws.bitget.com/api/v2/public/time", R::Speculative, "AWS host pattern", Some(("/data/serverTime", U::Ms))),
    // KuCoin futures
    e(V::KucoinFutures, "https://api-futures.kucoin.com/api/v1/timestamp", R::Primary, "futures REST", Some(("/data", U::Ms))),
    e(V::KucoinFutures, "wss://ws-api-futures.kucoin.com/", R::Primary, "futures WS (needs bullet token; expect 4xx upgrade without)", None),
    e(V::KucoinFutures, "wss://wsapi.kucoin.com/v1/private", R::WsApi, "unified WS order-entry API", None),
    // MEXC
    e(V::MexcFutures, "https://contract.mexc.com/api/v1/contract/ping", R::Primary, "contract REST", Some(("/data", U::Ms))),
    e(V::MexcFutures, "https://futures.mexc.com/api/v1/contract/ping", R::Alternate, "web futures REST domain", Some(("/data", U::Ms))),
    e(V::MexcFutures, "wss://contract.mexc.com/edge", R::Primary, "contract WS", None),
    e(V::MexcFutures, "https://api.mexc.com/api/v3/time", R::Alternate, "spot REST", Some(("/serverTime", U::Ms))),
    // HTX
    e(V::HtxLinear, "https://api.hbdm.com/api/v1/timestamp", R::Primary, "derivatives REST", HTX_TIME),
    e(V::HtxLinear, "https://api.hbdm.vn/api/v1/timestamp", R::Regional, "documented alternate domain for AWS clients", HTX_TIME),
    e(V::HtxLinear, "wss://api.hbdm.com/linear-swap-ws", R::Primary, "linear swap WS (gzip)", None),
    e(V::HtxLinear, "wss://api.hbdm.vn/linear-swap-ws", R::Regional, "linear swap WS on AWS domain", None),
    e(V::HtxLinear, "https://api-aws.huobi.pro/v1/common/timestamp", R::Regional, "spot AWS-hosted REST", Some(("/data", U::Ms))),
    // Kraken futures
    e(V::KrakenFutures, "https://futures.kraken.com/derivatives/api/v3/tickers/PF_XBTUSD", R::Primary, "futures REST", Some(("/serverTime", U::Iso))),
    e(V::KrakenFutures, "wss://futures.kraken.com/ws/v1", R::Primary, "futures WS", None),
    // BingX
    e(V::BingxSwap, "https://open-api.bingx.com/openApi/swap/v2/server/time", R::Primary, "swap REST", Some(("/data/serverTime", U::Ms))),
    e(V::BingxSwap, "wss://open-api-swap.bingx.com/swap-market", R::Primary, "swap market WS (gzip)", None),
    // Coinbase
    e(V::CoinbaseSpot, "https://api.exchange.coinbase.com/time", R::Primary, "Exchange REST", Some(("/iso", U::Iso))),
    e(V::CoinbaseSpot, "wss://ws-feed.exchange.coinbase.com", R::Primary, "Exchange feed", None),
    e(V::CoinbaseSpot, "wss://ws-direct.exchange.coinbase.com", R::Authenticated, "direct feed (authenticated, lower latency)", None),
    e(V::CoinbaseSpot, "wss://advanced-trade-ws.coinbase.com", R::Alternate, "Advanced Trade WS", None),
    // Hyperliquid
    e(V::Hyperliquid, "https://api-ui.hyperliquid.xyz/info", R::Primary, "default info/exchange REST (POST): web-UI host, fastest /exchange from Tokyo (Squad 2)", None),
    e(V::Hyperliquid, "wss://api-ui.hyperliquid.xyz/ws", R::Primary, "default WS (also WS post for orders): wins 70% of races vs api (M-016)", None),
    e(V::Hyperliquid, "https://api.hyperliquid.xyz/info", R::Alternate, "documented REST host; /exchange tail spikes to 118 ms from Tokyo (Squad 2)", None),
    e(V::Hyperliquid, "wss://api.hyperliquid.xyz/ws", R::Alternate, "documented WS host", None),
    e(V::Hyperliquid, "wss://api2.hyperliquid.xyz/ws", R::Alternate, "WS pings spike to 209 ms (M-016)", None),
    // Lighter
    e(V::Lighter, "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks", R::Primary, "REST", None),
    e(V::Lighter, "wss://mainnet.zklighter.elliot.ai/stream", R::Primary, "WS (market data + jsonapi/sendtx)", None),
    // dYdX v4
    e(V::DydxV4, "https://indexer.dydx.trade/v4/time", R::Primary, "indexer REST", Some(("/iso", U::Iso))),
    e(V::DydxV4, "wss://indexer.dydx.trade/v4/ws", R::Primary, "indexer WS", None),
    e(V::DydxV4, "https://oegs.dydx.trade/status", R::Alternate, "Order Entry Gateway Service: official RPC/gRPC host orders are broadcast to", None),
    e(V::DydxV4, "https://dydx-rest.publicnode.com/dydxprotocol/clob/block_rate", R::Alternate, "public full-node REST (Cosmos tx broadcast); this path returns the per-account block rate limits", None),
    // Paradex
    e(V::Paradex, "https://api.prod.paradex.trade/v1/system/time", R::Primary, "REST", Some(("/server_time", U::Ms))),
    e(V::Paradex, "wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3", R::Primary, "WS (SBE)", None),
    // Backpack
    e(V::Backpack, "https://api.backpack.exchange/api/v1/time", R::Primary, "REST", Some(("", U::Ms))),
    e(V::Backpack, "wss://ws.backpack.exchange", R::Primary, "WS", None),
    // Deribit
    e(V::Deribit, "https://www.deribit.com/api/v2/public/get_time", R::Primary, "JSON-RPC over HTTP", Some(("/result", U::Ms))),
    e(V::Deribit, "wss://www.deribit.com/ws/api/v2", R::Primary, "JSON-RPC over WS (market data + orders)", None),
    e(V::Deribit, "https://streams.deribit.com/api/v2/public/get_time", R::Speculative, "dedicated streaming host pattern", Some(("/result", U::Ms))),
    // Aevo (`/time` reports whole seconds only, too coarse for clock offset)
    e(V::Aevo, "https://api.aevo.xyz/time", R::Primary, "REST", None),
    e(V::Aevo, "wss://ws.aevo.xyz", R::Primary, "WS (market data + orders)", None),
    // Extended (REST and WS reject requests without a User-Agent)
    e(V::Extended, "https://api.starknet.extended.exchange/api/v1/info/markets?market=BTC-USD", R::Primary, "REST", None),
    e(V::Extended, "wss://api.starknet.extended.exchange/stream.extended.exchange/v1/orderbooks/BTC-USD?depth=1", R::Primary, "public stream WS (stream chosen by path)", None),
    e(V::Extended, "https://api.extended.exchange/api/v1/info/markets?market=BTC-USD", R::Speculative, "non-Starknet domain", None),
    // SIGNAL_ONLY reference feeds (research/cex/squad4_external_feeds_signal_stacking.md)
    e(V::UpbitSpot, "https://api.upbit.com/v1/market/all", R::Primary, "KRW/USDT spot REST catalog", None),
    e(V::UpbitSpot, "wss://api.upbit.com/websocket/v1", R::Primary, "KRW/USDT spot WS (trade + orderbook)", None),
    e(V::BithumbSpot, "wss://ws-api.bithumb.com/websocket/v1", R::Primary, "KRW spot WS v1 (Upbit wire format)", None),
    e(V::BithumbSpot, "wss://pubwss.bithumb.com/pub/ws", R::Speculative, "legacy KRW spot WS (17.7 Hz vs 40.4 Hz on v1)", None),
    e(V::SwissquoteEcn, "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/XAU/USD", R::Primary, "bank FX/metals ECN quotes (REST poll)", None),
];

/// Built-in candidates for `venues` (all venues when empty).
pub fn builtin_candidates(venues: &[VenueId]) -> Vec<Candidate> {
    BUILTIN
        .iter()
        .filter(|b| venues.is_empty() || venues.contains(&b.venue))
        .map(|b| Candidate {
            venue: Some(b.venue),
            target: Target::parse(b.url).expect("builtin catalog URLs are valid"),
            role: b.role,
            note: b.note.to_string(),
            time: b.time.map(|(p, u)| TimeSpec::new(p, u)),
        })
        .collect()
}

/// Apex domains per venue for DNS search ([`crate::search`]).
pub fn venue_domains(venue: VenueId) -> &'static [&'static str] {
    match venue {
        V::BinanceFutures | V::BinanceSpot => &["binance.com", "binance.vision"],
        V::BybitLinear => &["bybit.com", "bytick.com"],
        V::OkxSwap => &["okx.com"],
        V::GateFutures => &["gateio.ws", "gate.io"],
        V::MexcFutures => &["mexc.com"],
        V::BitgetFutures => &["bitget.com"],
        V::KucoinFutures => &["kucoin.com"],
        V::HtxLinear => &["hbdm.com", "hbdm.vn", "huobi.pro"],
        V::KrakenFutures => &["kraken.com"],
        V::BingxSwap => &["bingx.com"],
        V::CoinbaseSpot => &["coinbase.com", "exchange.coinbase.com"],
        V::Hyperliquid => &["hyperliquid.xyz"],
        V::Lighter => &["zklighter.elliot.ai", "lighter.xyz"],
        V::DydxV4 => &["dydx.trade"],
        V::Paradex => &["prod.paradex.trade", "paradex.trade"],
        V::Backpack => &["backpack.exchange"],
        V::Deribit => &["deribit.com"],
        V::Aevo => &["aevo.xyz"],
        V::Extended => &["extended.exchange"],
        V::UpbitSpot => &["upbit.com"],
        V::BithumbSpot => &["bithumb.com"],
        V::SwissquoteEcn => &["swissquote.com"],
    }
}

#[derive(Debug, Error)]
pub enum CandidateFileError {
    #[error("line {line}: {reason}")]
    Line { line: usize, reason: String },
    #[error("YAML candidates: {0}")]
    Yaml(String),
    #[error(transparent)]
    Target(#[from] TargetError),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct YamlCandidate {
    url: String,
    venue: Option<String>,
    role: Option<EndpointRole>,
    note: Option<String>,
    time_pointer: Option<String>,
    time_unit: Option<TimeUnit>,
}

/// Parses a candidates file.
///
/// Text format (one per line, `#` comments): `URL` or `VENUE URL`; bare hosts mean
/// `https://host/`. YAML format (`.yaml`/`.yml`): a list of
/// `{url, venue?, role?, note?, time_pointer?, time_unit?}`.
pub fn parse_candidates(text: &str, yaml: bool) -> Result<Vec<Candidate>, CandidateFileError> {
    if yaml {
        let rows: Vec<YamlCandidate> =
            serde_yaml::from_str(text).map_err(|e| CandidateFileError::Yaml(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for (idx, row) in rows.into_iter().enumerate() {
            let venue = match row.venue.as_deref() {
                Some(v) => Some(
                    v.parse::<VenueId>()
                        .map_err(|e| CandidateFileError::Yaml(format!("entry {}: {e}", idx + 1)))?,
                ),
                None => None,
            };
            let time = match (row.time_pointer, row.time_unit) {
                (Some(p), Some(u)) => Some(TimeSpec {
                    pointer: p,
                    unit: u,
                }),
                (None, None) => None,
                _ => {
                    return Err(CandidateFileError::Yaml(format!(
                        "entry {}: time_pointer and time_unit must be set together",
                        idx + 1
                    )));
                }
            };
            out.push(Candidate {
                venue,
                target: Target::parse(&row.url)?,
                role: row.role.unwrap_or(EndpointRole::Custom),
                note: row.note.unwrap_or_default(),
                time,
            });
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    for (idx, raw_line) in text.lines().enumerate() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let (venue, url) = match parts.as_slice() {
            [url] => (None, *url),
            [venue, url] => {
                let v = venue
                    .parse::<VenueId>()
                    .map_err(|e| CandidateFileError::Line {
                        line: idx + 1,
                        reason: e.to_string(),
                    })?;
                (Some(v), *url)
            }
            _ => {
                return Err(CandidateFileError::Line {
                    line: idx + 1,
                    reason: format!("expected 'URL' or 'VENUE URL', got '{line}'"),
                });
            }
        };
        let target = Target::parse(url).map_err(|e| CandidateFileError::Line {
            line: idx + 1,
            reason: e.to_string(),
        })?;
        out.push(Candidate {
            venue,
            target,
            role: EndpointRole::Custom,
            note: String::new(),
            time: None,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_catalog_covers_every_venue_with_a_primary() {
        let all = builtin_candidates(&[]);
        for v in VenueId::all() {
            assert!(
                all.iter()
                    .any(|c| c.venue == Some(*v) && c.role == EndpointRole::Primary),
                "{v} has no primary endpoint"
            );
        }
    }

    #[test]
    fn venue_filter_applies() {
        let only = builtin_candidates(&[VenueId::BybitLinear]);
        assert!(!only.is_empty());
        assert!(only.iter().all(|c| c.venue == Some(VenueId::BybitLinear)));
    }

    #[test]
    fn text_candidates_parse_with_comments_and_venues() {
        let text = "# hidden hosts\nfstream-mm.binance.com\nbinance-futures wss://fstream-mm.binance.com/ws  # mm\n\n";
        let c = parse_candidates(text, false).unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(c[0].venue, None);
        assert_eq!(c[0].target.url, "https://fstream-mm.binance.com/");
        assert_eq!(c[1].venue, Some(VenueId::BinanceFutures));
        assert_eq!(c[1].target.port, 443);
    }

    #[test]
    fn bad_candidate_lines_name_the_line() {
        let err =
            parse_candidates("ok.example.com\nnot-a-venue https://x.com\n", false).unwrap_err();
        assert!(err.to_string().starts_with("line 2:"), "{err}");
    }

    #[test]
    fn shipped_example_candidates_file_parses() {
        let text = include_str!("../../../config/probe_candidates.example.yaml");
        let c = parse_candidates(text, true).unwrap();
        assert_eq!(c.len(), 3);
        assert!(c.iter().all(|x| x.venue.is_some()));
    }

    #[test]
    fn yaml_candidates_with_time_spec() {
        let yaml = r#"
- url: https://fapi-mm.binance.com/fapi/v1/time
  venue: binance-futures
  role: market_maker
  time_pointer: /serverTime
  time_unit: ms
- url: wss://example.org/ws
"#;
        let c = parse_candidates(yaml, true).unwrap();
        assert_eq!(c[0].role, EndpointRole::MarketMaker);
        assert_eq!(c[0].time.as_ref().unwrap().unit, TimeUnit::Ms);
        assert_eq!(c[1].role, EndpointRole::Custom);
        assert!(parse_candidates("- url: x.com\n  time_unit: ms\n", true).is_err());
    }
}
