//! Direct-from-source REST scanners, one per venue.
//!
//! Each scanner fetches the venue's own public instrument list (required: failure fails the
//! venue) plus tickers / books / funding (optional: failure becomes a warning and the affected
//! fields stay `None`). Only USD-quoted (USDT/USDC/USD) perpetuals are returned.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use mm_core::VenueId;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use super::dec::{Dec, OptDec, OptWholeUsd, Rows, truncate};
use super::model::{MarketRow, hyperliquid_tick_e8, is_usd_quote, normalize_base};

const E8: i128 = 100_000_000;

/// Best bid, best ask (`1e-8` fixed point).
type Bbo = (Option<i64>, Option<i64>);

/// Default public REST base URL per venue (no aggregators).
pub fn default_base_url(venue: VenueId) -> Option<&'static str> {
    Some(match venue {
        VenueId::BinanceFutures => "https://fapi.binance.com",
        VenueId::BybitLinear => "https://api.bybit.com",
        VenueId::OkxSwap => "https://www.okx.com",
        VenueId::GateFutures => "https://api.gateio.ws",
        VenueId::BitgetFutures => "https://api.bitget.com",
        VenueId::MexcFutures => "https://contract.mexc.com",
        VenueId::KucoinFutures => "https://api-futures.kucoin.com",
        VenueId::HtxLinear => "https://api.hbdm.com",
        VenueId::BingxSwap => "https://open-api.bingx.com",
        VenueId::Hyperliquid => "https://api.hyperliquid.xyz",
        VenueId::Backpack => "https://api.backpack.exchange",
        VenueId::Paradex => "https://api.prod.paradex.trade",
        VenueId::Lighter => "https://mainnet.zklighter.elliot.ai",
        VenueId::DydxV4 => "https://indexer.dydx.trade",
        VenueId::KrakenFutures => "https://futures.kraken.com",
        VenueId::Deribit => "https://www.deribit.com",
        VenueId::BinanceSpot | VenueId::CoinbaseSpot => return None,
        // No markets scanner yet; `scan` names the gap if one is requested explicitly.
        VenueId::Aevo | VenueId::Extended => return None,
        // SIGNAL_ONLY spot/FX reference feeds have no perpetual markets to scan.
        VenueId::UpbitSpot | VenueId::BithumbSpot | VenueId::SwissquoteEcn => return None,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchErrorKind {
    Timeout,
    Transport,
    Throttled,
    HttpStatus,
    Body,
    Decode,
    Api,
}

#[derive(Debug, Clone)]
pub struct FetchError {
    pub url: String,
    pub kind: FetchErrorKind,
    pub detail: String,
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} {}: {}", self.kind, self.url, self.detail)
    }
}

pub struct VenueOutput {
    pub rows: Vec<MarketRow>,
    pub warnings: Vec<String>,
}

pub struct ScanCtx {
    pub client: reqwest::Client,
    pub max_body_bytes: usize,
    /// Max per-symbol book requests for venues without a bulk BBO endpoint.
    pub book_limit: usize,
    pub book_concurrency: usize,
}

impl ScanCtx {
    pub fn new(
        timeout: Duration,
        book_limit: usize,
        book_concurrency: usize,
    ) -> reqwest::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(timeout)
                .connect_timeout(timeout)
                .user_agent(crate::http1::USER_AGENT)
                .build()?,
            max_body_bytes: 64 * 1024 * 1024,
            book_limit,
            book_concurrency,
        })
    }

    async fn get<T: DeserializeOwned>(&self, url: impl AsRef<str>) -> Result<T, FetchError> {
        let url = url.as_ref();
        let resp = self.client.get(url).send().await;
        self.finish(url, resp).await
    }

    async fn post<T: DeserializeOwned>(
        &self,
        url: impl AsRef<str>,
        body: String,
    ) -> Result<T, FetchError> {
        let url = url.as_ref();
        let resp = self
            .client
            .post(url)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await;
        self.finish(url, resp).await
    }

    async fn finish<T: DeserializeOwned>(
        &self,
        url: &str,
        resp: reqwest::Result<reqwest::Response>,
    ) -> Result<T, FetchError> {
        let err = |kind, detail: String| FetchError {
            url: url.to_string(),
            kind,
            detail,
        };
        let mut resp = resp.map_err(|e| {
            let kind = if e.is_timeout() {
                FetchErrorKind::Timeout
            } else {
                FetchErrorKind::Transport
            };
            err(kind, error_chain(&e))
        })?;
        let status = resp.status();
        if status.as_u16() == 429 || status.as_u16() == 418 {
            let retry = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
                .to_string();
            return Err(err(
                FetchErrorKind::Throttled,
                format!("HTTP {status} (retry-after {retry})"),
            ));
        }
        let mut body = Vec::new();
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if body.len() + chunk.len() > self.max_body_bytes {
                        return Err(err(
                            FetchErrorKind::Body,
                            format!("body exceeds {} bytes", self.max_body_bytes),
                        ));
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(e) => {
                    let kind = if e.is_timeout() {
                        FetchErrorKind::Timeout
                    } else {
                        FetchErrorKind::Body
                    };
                    return Err(err(kind, error_chain(&e)));
                }
            }
        }
        if !status.is_success() {
            return Err(err(
                FetchErrorKind::HttpStatus,
                format!("HTTP {status}: {}", crate::stage::snippet(&body, 200)),
            ));
        }
        serde_json::from_slice(&body).map_err(|e| {
            err(
                FetchErrorKind::Decode,
                format!("{e}: {}", crate::stage::snippet(&body, 200)),
            )
        })
    }

    /// Fetches best bid/ask for up to `book_limit` symbols (caller orders them by priority).
    /// The first `429`/`418` stops every request not yet sent; skipped symbols are reported.
    async fn books<F, Fut>(
        &self,
        what: &str,
        symbols: Vec<String>,
        warnings: &mut Vec<String>,
        fetch: F,
    ) -> HashMap<String, Bbo>
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Result<Bbo, FetchError>>,
    {
        let total = symbols.len();
        let take: Vec<String> = symbols.into_iter().take(self.book_limit).collect();
        if take.len() < total {
            warnings.push(format!(
                "{what}: fetched books for top {} of {total} markets by volume (raise --book-limit for more)",
                take.len()
            ));
        }
        let throttled = AtomicBool::new(false);
        let not_sent = AtomicUsize::new(0);
        let (fetch, throttled_ref, not_sent_ref) = (&fetch, &throttled, &not_sent);
        let results: Vec<(String, Result<Bbo, FetchError>)> = futures_util::stream::iter(take)
            .map(|s| async move {
                if throttled_ref.load(Ordering::Relaxed) {
                    not_sent_ref.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                let r = fetch(s.clone()).await;
                if matches!(&r, Err(e) if e.kind == FetchErrorKind::Throttled) {
                    throttled_ref.store(true, Ordering::Relaxed);
                }
                Some((s, r))
            })
            .buffer_unordered(self.book_concurrency.max(1))
            .filter_map(std::future::ready)
            .collect()
            .await;
        let mut out = HashMap::with_capacity(results.len());
        let mut failed = 0usize;
        let mut first: Option<String> = None;
        for (s, r) in results {
            match r {
                Ok(bbo) => {
                    out.insert(s, bbo);
                }
                Err(e) => {
                    failed += 1;
                    first.get_or_insert_with(|| e.to_string());
                }
            }
        }
        if failed > 0 {
            warnings.push(format!(
                "{what}: {failed} book requests failed (first: {})",
                first.unwrap_or_default()
            ));
        }
        let not_sent = not_sent.into_inner();
        if not_sent > 0 {
            warnings.push(format!(
                "{what}: throttled; {not_sent} book requests not sent"
            ));
        }
        out
    }
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut s = e.to_string();
    let mut src = e.source();
    while let Some(inner) = src {
        s.push_str(": ");
        s.push_str(&inner.to_string());
        src = inner.source();
    }
    s
}

fn optional<T>(what: &str, r: Result<T, FetchError>, warnings: &mut Vec<String>) -> Option<T> {
    match r {
        Ok(v) => Some(v),
        Err(e) => {
            warnings.push(format!("{what} unavailable: {e}"));
            None
        }
    }
}

fn api_err(url: &str, detail: String) -> FetchError {
    FetchError {
        url: url.to_string(),
        kind: FetchErrorKind::Api,
        detail,
    }
}

fn contracts_notional_usd(
    contracts_e8: Option<i64>,
    ct_val_e8: Option<i64>,
    px_e8: Option<i64>,
) -> Option<i64> {
    let (c, v, p) = (contracts_e8?, ct_val_e8?, px_e8?);
    let base_e8 = (c as i128).checked_mul(v as i128)? / E8;
    i64::try_from(base_e8.checked_mul(p as i128)? / E8 / E8).ok()
}

/// `10^exp` in `1e-8` fixed point; `None` outside the fixed-point range.
fn pow10_e8(exp: i32) -> Option<i64> {
    let e = exp.checked_add(8)?;
    (0..=18).contains(&e).then(|| 10i64.pow(e as u32))
}

/// Tick for a venue that states `decimals` price decimals (`10^-decimals`).
fn tick_from_decimals_e8(decimals: i32) -> Option<i64> {
    pow10_e8(decimals.checked_neg()?)
}

/// `base` + `path`, with a validated base URL.
fn venue_url(base: &str, path: &str) -> Result<url::Url, FetchError> {
    let raw = format!("{base}{path}");
    url::Url::parse(&raw).map_err(|e| api_err(&raw, format!("invalid URL: {e}")))
}

/// Hyperliquid `l2Book` request body; the coin name is JSON-escaped.
fn hyperliquid_book_body(coin: &str) -> String {
    serde_json::json!({ "type": "l2Book", "coin": coin }).to_string()
}

/// Backpack depth URL; the symbol is query-encoded.
fn backpack_depth_url(base: &str, symbol: &str) -> Result<String, FetchError> {
    let mut u = venue_url(base, "/api/v1/depth")?;
    u.query_pairs_mut().append_pair("symbol", symbol);
    Ok(u.to_string())
}

/// dYdX order book URL; the ticker is one percent-encoded path segment.
fn dydx_book_url(base: &str, ticker: &str) -> Result<String, FetchError> {
    let mut u = venue_url(base, "/v4/orderbooks/perpetualMarket")?;
    let raw = u.to_string();
    u.path_segments_mut()
        .map_err(|()| api_err(&raw, "URL cannot take path segments".to_string()))?
        .push(ticker);
    Ok(u.to_string())
}

fn best_bid_ask(
    bids: impl Iterator<Item = i64>,
    asks: impl Iterator<Item = i64>,
) -> (Option<i64>, Option<i64>) {
    (bids.max(), asks.min())
}

/// Collects rows whose tick is representable and positive; the rest are counted in a warning.
struct RowSink {
    venue: VenueId,
    rows: Vec<MarketRow>,
    sub_resolution: usize,
}

impl RowSink {
    fn new(venue: VenueId) -> Self {
        Self {
            venue,
            rows: Vec::new(),
            sub_resolution: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        symbol: &str,
        base: &str,
        quote: &str,
        tick_e8: Option<i64>,
        bid_ask: (Option<i64>, Option<i64>),
        last_e8: Option<i64>,
        volume_24h_usd: Option<i64>,
        funding: (Option<i64>, Option<u32>),
    ) {
        let Some(tick_e8) = tick_e8.filter(|t| *t > 0) else {
            self.sub_resolution += 1;
            return;
        };
        let (base, base_multiplier) = normalize_base(base);
        self.rows.push(MarketRow {
            venue: self.venue,
            symbol: symbol.to_string(),
            base,
            base_multiplier,
            quote: quote.to_ascii_uppercase(),
            tick_e8,
            bid_e8: bid_ask.0,
            ask_e8: bid_ask.1,
            last_e8,
            volume_24h_usd,
            funding_rate_e8: funding.0,
            funding_interval_h: funding.1,
        });
    }

    fn finish(self, mut warnings: Vec<String>) -> VenueOutput {
        if self.sub_resolution > 0 {
            warnings.push(format!(
                "skipped {} markets whose tick is non-positive or outside the 1e-8 fixed-point range",
                self.sub_resolution
            ));
        }
        VenueOutput {
            rows: self.rows,
            warnings,
        }
    }
}

pub async fn scan(ctx: &ScanCtx, venue: VenueId, base: &str) -> Result<VenueOutput, FetchError> {
    match venue {
        VenueId::BinanceFutures => binance_futures(ctx, base).await,
        VenueId::BybitLinear => bybit(ctx, base).await,
        VenueId::OkxSwap => okx(ctx, base).await,
        VenueId::GateFutures => gate(ctx, base).await,
        VenueId::BitgetFutures => bitget(ctx, base).await,
        VenueId::MexcFutures => mexc(ctx, base).await,
        VenueId::KucoinFutures => kucoin(ctx, base).await,
        VenueId::HtxLinear => htx(ctx, base).await,
        VenueId::BingxSwap => bingx(ctx, base).await,
        VenueId::Hyperliquid => hyperliquid(ctx, base).await,
        VenueId::Backpack => backpack(ctx, base).await,
        VenueId::Paradex => paradex(ctx, base).await,
        VenueId::Lighter => lighter(ctx, base).await,
        VenueId::DydxV4 => dydx(ctx, base).await,
        VenueId::KrakenFutures => kraken(ctx, base).await,
        VenueId::Deribit => deribit(ctx, base).await,
        VenueId::Aevo | VenueId::Extended => Err(FetchError {
            url: String::new(),
            kind: FetchErrorKind::Api,
            detail: format!(
                "{venue} has no markets scanner yet; only its public WS market data is wired"
            ),
        }),
        VenueId::BinanceSpot
        | VenueId::CoinbaseSpot
        | VenueId::UpbitSpot
        | VenueId::BithumbSpot
        | VenueId::SwissquoteEcn => Err(FetchError {
            url: String::new(),
            kind: FetchErrorKind::Api,
            detail: format!(
                "{venue} is a spot reference venue; the markets scanner covers perpetuals"
            ),
        }),
    }
}

// ---------------------------------------------------------------- Binance USD-M futures

#[derive(Deserialize)]
struct BnExchangeInfo {
    symbols: Rows<BnSymbol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BnSymbol {
    symbol: String,
    contract_type: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    filters: Vec<BnFilter>,
}

#[derive(Deserialize)]
struct BnFilter {
    #[serde(rename = "filterType")]
    filter_type: String,
    #[serde(rename = "tickSize", default)]
    tick_size: OptDec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BnBook {
    symbol: String,
    #[serde(default)]
    bid_price: OptDec,
    #[serde(default)]
    ask_price: OptDec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Bn24h {
    symbol: String,
    #[serde(default)]
    last_price: OptDec,
    #[serde(default)]
    quote_volume: OptWholeUsd,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BnPremium {
    symbol: String,
    #[serde(default)]
    last_funding_rate: OptDec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BnFundingInfo {
    symbol: String,
    funding_interval_hours: u32,
}

async fn binance_futures(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let info_url = format!("{base}/fapi/v1/exchangeInfo");
    let (info, books, t24, prem, finfo) = tokio::join!(
        ctx.get::<BnExchangeInfo>(&info_url),
        ctx.get::<Rows<BnBook>>(format!("{base}/fapi/v1/ticker/bookTicker")),
        ctx.get::<Rows<Bn24h>>(format!("{base}/fapi/v1/ticker/24hr")),
        ctx.get::<Rows<BnPremium>>(format!("{base}/fapi/v1/premiumIndex")),
        ctx.get::<Rows<BnFundingInfo>>(format!("{base}/fapi/v1/fundingInfo")),
    );
    let symbols = info?.symbols.take("exchangeInfo", &mut w);
    let books: HashMap<_, _> = optional("bookTicker", books, &mut w)
        .map(|r| r.take("bookTicker", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|b| (b.symbol.clone(), b))
        .collect();
    let t24: HashMap<_, _> = optional("24hr ticker", t24, &mut w)
        .map(|r| r.take("24hr ticker", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.symbol.clone(), t))
        .collect();
    let prem: HashMap<_, _> = optional("premiumIndex", prem, &mut w)
        .map(|r| r.take("premiumIndex", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|p| (p.symbol.clone(), p))
        .collect();
    // fundingInfo lists only symbols whose interval differs from Binance's 8h default; if it
    // could not be fetched the interval is unknown for every symbol.
    let funding_h: Option<HashMap<_, _>> = optional("fundingInfo", finfo, &mut w).map(|r| {
        r.take("fundingInfo", &mut w)
            .into_iter()
            .map(|f| (f.symbol, f.funding_interval_hours))
            .collect()
    });

    let mut sink = RowSink::new(VenueId::BinanceFutures);
    for s in symbols {
        if s.contract_type != "PERPETUAL" || s.status != "TRADING" || !is_usd_quote(&s.quote_asset)
        {
            continue;
        }
        let tick = s
            .filters
            .iter()
            .find(|f| f.filter_type == "PRICE_FILTER")
            .and_then(|f| f.tick_size.0);
        let book = books.get(&s.symbol);
        let t = t24.get(&s.symbol);
        sink.push(
            &s.symbol,
            &s.base_asset,
            &s.quote_asset,
            tick,
            (
                book.and_then(|b| b.bid_price.0),
                book.and_then(|b| b.ask_price.0),
            ),
            t.and_then(|t| t.last_price.0),
            t.and_then(|t| t.quote_volume.0),
            (
                prem.get(&s.symbol).and_then(|p| p.last_funding_rate.0),
                funding_h
                    .as_ref()
                    .map(|h| h.get(&s.symbol).copied().unwrap_or(8)),
            ),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Bybit linear

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct BybitResp<T> {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<BybitList<T>>,
}

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct BybitList<T> {
    list: Rows<T>,
    #[serde(rename = "nextPageCursor", default)]
    next_page_cursor: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitInstrument {
    symbol: String,
    contract_type: String,
    status: String,
    base_coin: String,
    quote_coin: String,
    price_filter: BybitPriceFilter,
    /// Minutes.
    #[serde(default)]
    funding_interval: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitPriceFilter {
    tick_size: Dec,
}

#[derive(Deserialize)]
struct BybitTicker {
    symbol: String,
    #[serde(rename = "bid1Price", default)]
    bid: OptDec,
    #[serde(rename = "ask1Price", default)]
    ask: OptDec,
    #[serde(rename = "lastPrice", default)]
    last: OptDec,
    #[serde(rename = "turnover24h", default)]
    turnover: OptWholeUsd,
    #[serde(rename = "fundingRate", default)]
    funding: OptDec,
}

fn bybit_unwrap<T>(url: &str, r: BybitResp<T>) -> Result<BybitList<T>, FetchError> {
    if r.ret_code != 0 {
        return Err(api_err(
            url,
            format!("retCode {}: {}", r.ret_code, r.ret_msg),
        ));
    }
    r.result
        .ok_or_else(|| api_err(url, "missing result".to_string()))
}

async fn bybit(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let mut instruments = Vec::new();
    let mut cursor = String::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    for page in 0..10 {
        let mut u = url::Url::parse(&format!("{base}/v5/market/instruments-info"))
            .map_err(|e| api_err(base, e.to_string()))?;
        u.query_pairs_mut()
            .append_pair("category", "linear")
            .append_pair("limit", "1000");
        if !cursor.is_empty() {
            u.query_pairs_mut().append_pair("cursor", &cursor);
        }
        let url = u.to_string();
        let list = bybit_unwrap(&url, ctx.get::<BybitResp<BybitInstrument>>(&url).await?)?;
        instruments.extend(list.list.take("instruments-info", &mut w));
        cursor = list.next_page_cursor;
        if cursor.is_empty() {
            break;
        }
        if !seen_cursors.insert(cursor.clone()) {
            w.push(format!(
                "instruments-info: cursor '{}' repeated; stopped paginating",
                truncate(&cursor, 40)
            ));
            break;
        }
        if page == 9 {
            w.push("instruments-info: stopped after 10 pages".to_string());
        }
    }
    let tick_url = format!("{base}/v5/market/tickers?category=linear");
    let tickers: HashMap<_, _> = optional(
        "tickers",
        match ctx.get::<BybitResp<BybitTicker>>(&tick_url).await {
            Ok(r) => bybit_unwrap(&tick_url, r),
            Err(e) => Err(e),
        },
        &mut w,
    )
    .map(|l| l.list.take("tickers", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|t| (t.symbol.clone(), t))
    .collect();

    let mut sink = RowSink::new(VenueId::BybitLinear);
    for i in instruments {
        if i.contract_type != "LinearPerpetual"
            || i.status != "Trading"
            || !is_usd_quote(&i.quote_coin)
        {
            continue;
        }
        let t = tickers.get(&i.symbol);
        let interval_h = i
            .funding_interval
            .filter(|m| *m > 0 && m % 60 == 0)
            .map(|m| m / 60);
        sink.push(
            &i.symbol,
            &i.base_coin,
            &i.quote_coin,
            Some(i.price_filter.tick_size.0),
            (t.and_then(|t| t.bid.0), t.and_then(|t| t.ask.0)),
            t.and_then(|t| t.last.0),
            t.and_then(|t| t.turnover.0),
            (t.and_then(|t| t.funding.0), interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- OKX swap

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct OkxResp<T> {
    code: String,
    #[serde(default)]
    msg: String,
    data: Rows<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OkxInst {
    inst_id: String,
    #[serde(default)]
    ct_type: String,
    /// Base units per contract.
    #[serde(default)]
    ct_val: OptDec,
    settle_ccy: String,
    tick_sz: Dec,
    state: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OkxTicker {
    inst_id: String,
    #[serde(default)]
    last: OptDec,
    #[serde(default)]
    bid_px: OptDec,
    #[serde(default)]
    ask_px: OptDec,
    /// 24h volume in contracts (`volCcy24h`, in base units, overflows `1e-8` i64 for meme coins).
    #[serde(default)]
    vol24h: OptDec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OkxFunding {
    inst_id: String,
    #[serde(default)]
    funding_rate: OptDec,
    #[serde(default)]
    funding_time: String,
    #[serde(default)]
    next_funding_time: String,
}

fn okx_unwrap<T>(url: &str, r: OkxResp<T>) -> Result<Rows<T>, FetchError> {
    if r.code != "0" {
        return Err(api_err(url, format!("code {}: {}", r.code, r.msg)));
    }
    Ok(r.data)
}

async fn okx(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let inst_url = format!("{base}/api/v5/public/instruments?instType=SWAP");
    let tick_url = format!("{base}/api/v5/market/tickers?instType=SWAP");
    let fund_url = format!("{base}/api/v5/public/funding-rate?instId=ANY");
    let (inst, tick, fund) = tokio::join!(
        ctx.get::<OkxResp<OkxInst>>(&inst_url),
        ctx.get::<OkxResp<OkxTicker>>(&tick_url),
        ctx.get::<OkxResp<OkxFunding>>(&fund_url),
    );
    let inst = okx_unwrap(&inst_url, inst?)?.take("instruments", &mut w);
    let tickers: HashMap<_, _> = optional(
        "tickers",
        tick.and_then(|r| okx_unwrap(&tick_url, r)),
        &mut w,
    )
    .map(|r| r.take("tickers", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|t| (t.inst_id.clone(), t))
    .collect();
    let funding: HashMap<_, _> = optional(
        "funding-rate",
        fund.and_then(|r| okx_unwrap(&fund_url, r)),
        &mut w,
    )
    .map(|r| r.take("funding-rate", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|f| (f.inst_id.clone(), f))
    .collect();

    let mut sink = RowSink::new(VenueId::OkxSwap);
    for i in inst {
        if i.state != "live" || i.ct_type != "linear" || !is_usd_quote(&i.settle_ccy) {
            continue;
        }
        let mut parts = i.inst_id.split('-');
        let (Some(b), Some(q)) = (parts.next(), parts.next()) else {
            continue;
        };
        let t = tickers.get(&i.inst_id);
        let last = t.and_then(|t| t.last.0);
        let f = funding.get(&i.inst_id);
        let interval_h = f.and_then(|f| {
            let a: i64 = f.funding_time.parse().ok()?;
            let b: i64 = f.next_funding_time.parse().ok()?;
            let ms = b.checked_sub(a)?;
            if ms <= 0 || ms % 3_600_000 != 0 {
                return None;
            }
            u32::try_from(ms / 3_600_000).ok()
        });
        sink.push(
            &i.inst_id,
            b,
            q,
            Some(i.tick_sz.0),
            (t.and_then(|t| t.bid_px.0), t.and_then(|t| t.ask_px.0)),
            last,
            contracts_notional_usd(t.and_then(|t| t.vol24h.0), i.ct_val.0, last),
            (f.and_then(|f| f.funding_rate.0), interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Gate USDT futures

#[derive(Deserialize)]
struct GateContract {
    name: String,
    order_price_round: Dec,
    #[serde(default)]
    funding_rate: OptDec,
    /// Seconds.
    #[serde(default)]
    funding_interval: Option<u64>,
    #[serde(default)]
    in_delisting: bool,
}

#[derive(Deserialize)]
struct GateTicker {
    contract: String,
    #[serde(default)]
    last: OptDec,
    #[serde(default)]
    highest_bid: OptDec,
    #[serde(default)]
    lowest_ask: OptDec,
    #[serde(default)]
    volume_24h_quote: OptWholeUsd,
}

async fn gate(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let (contracts, tickers) = tokio::join!(
        ctx.get::<Rows<GateContract>>(format!("{base}/api/v4/futures/usdt/contracts")),
        ctx.get::<Rows<GateTicker>>(format!("{base}/api/v4/futures/usdt/tickers")),
    );
    let contracts = contracts?.take("contracts", &mut w);
    let tickers: HashMap<_, _> = optional("tickers", tickers, &mut w)
        .map(|r| r.take("tickers", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.contract.clone(), t))
        .collect();
    let mut sink = RowSink::new(VenueId::GateFutures);
    for c in contracts {
        if c.in_delisting {
            continue;
        }
        let Some((b, q)) = c.name.split_once('_') else {
            continue;
        };
        let t = tickers.get(&c.name);
        let interval_h = c
            .funding_interval
            .filter(|s| *s > 0 && s % 3600 == 0)
            .and_then(|s| u32::try_from(s / 3600).ok());
        sink.push(
            &c.name,
            b,
            q,
            Some(c.order_price_round.0),
            (
                t.and_then(|t| t.highest_bid.0),
                t.and_then(|t| t.lowest_ask.0),
            ),
            t.and_then(|t| t.last.0),
            t.and_then(|t| t.volume_24h_quote.0),
            (c.funding_rate.0, interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Bitget USDT futures

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct BitgetResp<T> {
    code: String,
    #[serde(default)]
    msg: String,
    data: Rows<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BitgetContract {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    price_place: String,
    price_end_step: String,
    symbol_status: String,
    #[serde(default)]
    fund_interval: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BitgetTicker {
    symbol: String,
    #[serde(default)]
    last_pr: OptDec,
    #[serde(default)]
    bid_pr: OptDec,
    #[serde(default)]
    ask_pr: OptDec,
    #[serde(default)]
    usdt_volume: OptWholeUsd,
    #[serde(default)]
    funding_rate: OptDec,
}

fn bitget_unwrap<T>(url: &str, r: BitgetResp<T>) -> Result<Rows<T>, FetchError> {
    if r.code != "00000" {
        return Err(api_err(url, format!("code {}: {}", r.code, r.msg)));
    }
    Ok(r.data)
}

async fn bitget(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let c_url = format!("{base}/api/v2/mix/market/contracts?productType=USDT-FUTURES");
    let t_url = format!("{base}/api/v2/mix/market/tickers?productType=USDT-FUTURES");
    let (c, t) = tokio::join!(
        ctx.get::<BitgetResp<BitgetContract>>(&c_url),
        ctx.get::<BitgetResp<BitgetTicker>>(&t_url)
    );
    let contracts = bitget_unwrap(&c_url, c?)?.take("contracts", &mut w);
    let tickers: HashMap<_, _> =
        optional("tickers", t.and_then(|r| bitget_unwrap(&t_url, r)), &mut w)
            .map(|r| r.take("tickers", &mut w))
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.symbol.clone(), t))
            .collect();
    let mut sink = RowSink::new(VenueId::BitgetFutures);
    for c in contracts {
        if c.symbol_status != "normal" || !is_usd_quote(&c.quote_coin) {
            continue;
        }
        // tick = priceEndStep * 10^-pricePlace
        let tick = match (
            c.price_place.parse::<i32>(),
            c.price_end_step.parse::<i64>(),
        ) {
            (Ok(place), Ok(step)) => tick_from_decimals_e8(place).and_then(|p| p.checked_mul(step)),
            _ => {
                w.push(format!(
                    "{}: invalid pricePlace/priceEndStep '{}'/'{}'",
                    c.symbol, c.price_place, c.price_end_step
                ));
                continue;
            }
        };
        let t = tickers.get(&c.symbol);
        let interval_h = c
            .fund_interval
            .as_deref()
            .and_then(|s| s.parse::<u32>().ok());
        sink.push(
            &c.symbol,
            &c.base_coin,
            &c.quote_coin,
            tick,
            (t.and_then(|t| t.bid_pr.0), t.and_then(|t| t.ask_pr.0)),
            t.and_then(|t| t.last_pr.0),
            t.and_then(|t| t.usdt_volume.0),
            (t.and_then(|t| t.funding_rate.0), interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- MEXC futures

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct MexcResp<T> {
    success: bool,
    #[serde(default)]
    code: i64,
    #[serde(default)]
    data: Rows<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MexcContract {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    price_unit: Dec,
    state: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MexcTicker {
    symbol: String,
    #[serde(default)]
    last_price: OptDec,
    #[serde(default)]
    bid1: OptDec,
    #[serde(default)]
    ask1: OptDec,
    #[serde(default)]
    amount24: OptWholeUsd,
    #[serde(default)]
    funding_rate: OptDec,
}

fn mexc_unwrap<T>(url: &str, r: MexcResp<T>) -> Result<Rows<T>, FetchError> {
    if !r.success {
        return Err(api_err(url, format!("success=false code {}", r.code)));
    }
    Ok(r.data)
}

async fn mexc(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let c_url = format!("{base}/api/v1/contract/detail");
    let t_url = format!("{base}/api/v1/contract/ticker");
    let (c, t) = tokio::join!(
        ctx.get::<MexcResp<MexcContract>>(&c_url),
        ctx.get::<MexcResp<MexcTicker>>(&t_url)
    );
    let contracts = mexc_unwrap(&c_url, c?)?.take("contract/detail", &mut w);
    let tickers: HashMap<_, _> = optional("ticker", t.and_then(|r| mexc_unwrap(&t_url, r)), &mut w)
        .map(|r| r.take("ticker", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.symbol.clone(), t))
        .collect();
    let mut sink = RowSink::new(VenueId::MexcFutures);
    for c in contracts {
        if c.state != 0 || !is_usd_quote(&c.quote_coin) {
            continue;
        }
        let t = tickers.get(&c.symbol);
        sink.push(
            &c.symbol,
            &c.base_coin,
            &c.quote_coin,
            Some(c.price_unit.0),
            (t.and_then(|t| t.bid1.0), t.and_then(|t| t.ask1.0)),
            t.and_then(|t| t.last_price.0),
            t.and_then(|t| t.amount24.0),
            // The ticker does not state the funding interval.
            (t.and_then(|t| t.funding_rate.0), None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- KuCoin futures

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct KucoinResp<T> {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    data: Rows<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KucoinContract {
    symbol: String,
    base_currency: String,
    quote_currency: String,
    #[serde(rename = "type")]
    kind: String,
    tick_size: Dec,
    status: String,
    #[serde(default)]
    is_inverse: bool,
    #[serde(default)]
    turnover_of24h: OptWholeUsd,
    #[serde(default)]
    last_trade_price: OptDec,
    #[serde(default)]
    funding_fee_rate: OptDec,
    /// Milliseconds.
    #[serde(default)]
    funding_rate_granularity: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KucoinTicker {
    symbol: String,
    #[serde(default)]
    best_bid_price: OptDec,
    #[serde(default)]
    best_ask_price: OptDec,
}

fn kucoin_unwrap<T>(url: &str, r: KucoinResp<T>) -> Result<Rows<T>, FetchError> {
    if r.code != "200000" {
        return Err(api_err(
            url,
            format!("code {}: {}", r.code, r.msg.unwrap_or_default()),
        ));
    }
    Ok(r.data)
}

async fn kucoin(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let c_url = format!("{base}/api/v1/contracts/active");
    let t_url = format!("{base}/api/v1/allTickers");
    let (c, t) = tokio::join!(
        ctx.get::<KucoinResp<KucoinContract>>(&c_url),
        ctx.get::<KucoinResp<KucoinTicker>>(&t_url)
    );
    let contracts = kucoin_unwrap(&c_url, c?)?.take("contracts/active", &mut w);
    let tickers: HashMap<_, _> = optional(
        "allTickers",
        t.and_then(|r| kucoin_unwrap(&t_url, r)),
        &mut w,
    )
    .map(|r| r.take("allTickers", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|t| (t.symbol.clone(), t))
    .collect();
    let mut sink = RowSink::new(VenueId::KucoinFutures);
    for c in contracts {
        // FFWCSX = perpetual swap.
        if c.kind != "FFWCSX"
            || c.status != "Open"
            || c.is_inverse
            || !is_usd_quote(&c.quote_currency)
        {
            continue;
        }
        let t = tickers.get(&c.symbol);
        let interval_h = c
            .funding_rate_granularity
            .filter(|ms| *ms > 0 && ms % 3_600_000 == 0)
            .and_then(|ms| u32::try_from(ms / 3_600_000).ok());
        sink.push(
            &c.symbol,
            &c.base_currency,
            &c.quote_currency,
            Some(c.tick_size.0),
            (
                t.and_then(|t| t.best_bid_price.0),
                t.and_then(|t| t.best_ask_price.0),
            ),
            c.last_trade_price.0,
            c.turnover_of24h.0,
            (c.funding_fee_rate.0, interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- HTX linear swap

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct HtxResp<T> {
    status: String,
    #[serde(default, rename = "err-msg")]
    err_msg: Option<String>,
    #[serde(default)]
    data: Rows<T>,
}

#[derive(Deserialize)]
struct HtxContract {
    contract_code: String,
    symbol: String,
    price_tick: Dec,
    contract_status: i64,
}

#[derive(Deserialize)]
struct HtxTicks {
    status: String,
    #[serde(default)]
    ticks: Rows<HtxTick>,
}

#[derive(Deserialize)]
struct HtxTick {
    contract_code: String,
    #[serde(default)]
    close: OptDec,
    #[serde(default)]
    bid: Option<Vec<Dec>>,
    #[serde(default)]
    ask: Option<Vec<Dec>>,
    #[serde(default)]
    trade_turnover: OptWholeUsd,
}

#[derive(Deserialize)]
struct HtxFunding {
    contract_code: String,
    #[serde(default)]
    funding_rate: OptDec,
}

fn htx_unwrap<T>(url: &str, r: HtxResp<T>) -> Result<Rows<T>, FetchError> {
    if r.status != "ok" {
        return Err(api_err(
            url,
            format!("status {}: {}", r.status, r.err_msg.unwrap_or_default()),
        ));
    }
    Ok(r.data)
}

async fn htx(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let c_url = format!("{base}/linear-swap-api/v1/swap_contract_info?business_type=swap");
    let t_url = format!("{base}/linear-swap-ex/market/detail/batch_merged?business_type=swap");
    let f_url = format!("{base}/linear-swap-api/v1/swap_batch_funding_rate");
    let (c, t, f) = tokio::join!(
        ctx.get::<HtxResp<HtxContract>>(&c_url),
        ctx.get::<HtxTicks>(&t_url),
        ctx.get::<HtxResp<HtxFunding>>(&f_url)
    );
    let contracts = htx_unwrap(&c_url, c?)?.take("swap_contract_info", &mut w);
    let ticks = t.and_then(|r| {
        if r.status == "ok" {
            Ok(r.ticks)
        } else {
            Err(api_err(&t_url, format!("status {}", r.status)))
        }
    });
    let ticks: HashMap<_, _> = optional("batch_merged", ticks, &mut w)
        .map(|r| r.take("batch_merged", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.contract_code.clone(), t))
        .collect();
    let funding: HashMap<_, _> = optional(
        "swap_batch_funding_rate",
        f.and_then(|r| htx_unwrap(&f_url, r)),
        &mut w,
    )
    .map(|r| r.take("swap_batch_funding_rate", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|f| (f.contract_code, f.funding_rate.0))
    .collect();
    let mut sink = RowSink::new(VenueId::HtxLinear);
    for c in contracts {
        // 1 = listed and trading.
        if c.contract_status != 1 {
            continue;
        }
        let Some((_, quote)) = c.contract_code.split_once('-') else {
            continue;
        };
        if !is_usd_quote(quote) {
            continue;
        }
        let t = ticks.get(&c.contract_code);
        let first = |v: Option<&Vec<Dec>>| v.and_then(|x| x.first()).map(|d| d.0);
        sink.push(
            &c.contract_code,
            &c.symbol,
            quote,
            Some(c.price_tick.0),
            (
                first(t.and_then(|t| t.bid.as_ref())),
                first(t.and_then(|t| t.ask.as_ref())),
            ),
            t.and_then(|t| t.close.0),
            t.and_then(|t| t.trade_turnover.0),
            (funding.get(&c.contract_code).copied().flatten(), None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- BingX perpetual swap

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct BingxResp<T> {
    code: i64,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Rows<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BingxContract {
    symbol: String,
    price_precision: i32,
    status: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BingxTicker {
    symbol: String,
    #[serde(default)]
    last_price: OptDec,
    #[serde(default)]
    bid_price: OptDec,
    #[serde(default)]
    ask_price: OptDec,
    #[serde(default)]
    quote_volume: OptWholeUsd,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BingxPremium {
    symbol: String,
    #[serde(default)]
    last_funding_rate: OptDec,
}

fn bingx_unwrap<T>(url: &str, r: BingxResp<T>) -> Result<Rows<T>, FetchError> {
    if r.code != 0 {
        return Err(api_err(url, format!("code {}: {}", r.code, r.msg)));
    }
    Ok(r.data)
}

async fn bingx(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let c_url = format!("{base}/openApi/swap/v2/quote/contracts");
    let t_url = format!("{base}/openApi/swap/v2/quote/ticker");
    let p_url = format!("{base}/openApi/swap/v2/quote/premiumIndex");
    let (c, t, p) = tokio::join!(
        ctx.get::<BingxResp<BingxContract>>(&c_url),
        ctx.get::<BingxResp<BingxTicker>>(&t_url),
        ctx.get::<BingxResp<BingxPremium>>(&p_url)
    );
    let contracts = bingx_unwrap(&c_url, c?)?.take("contracts", &mut w);
    let tickers: HashMap<_, _> =
        optional("ticker", t.and_then(|r| bingx_unwrap(&t_url, r)), &mut w)
            .map(|r| r.take("ticker", &mut w))
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.symbol.clone(), t))
            .collect();
    let prem: HashMap<_, _> = optional(
        "premiumIndex",
        p.and_then(|r| bingx_unwrap(&p_url, r)),
        &mut w,
    )
    .map(|r| r.take("premiumIndex", &mut w))
    .unwrap_or_default()
    .into_iter()
    .map(|p| (p.symbol, p.last_funding_rate.0))
    .collect();
    let mut sink = RowSink::new(VenueId::BingxSwap);
    for c in contracts {
        if c.status != 1 {
            continue;
        }
        let Some((b, q)) = c.symbol.split_once('-') else {
            continue;
        };
        if !is_usd_quote(q) {
            continue;
        }
        let t = tickers.get(&c.symbol);
        sink.push(
            &c.symbol,
            b,
            q,
            tick_from_decimals_e8(c.price_precision),
            (t.and_then(|t| t.bid_price.0), t.and_then(|t| t.ask_price.0)),
            t.and_then(|t| t.last_price.0),
            t.and_then(|t| t.quote_volume.0),
            (prem.get(&c.symbol).copied().flatten(), None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Hyperliquid

#[derive(Deserialize)]
struct HlMeta {
    universe: Vec<HlAsset>,
}

#[derive(Deserialize)]
struct HlAsset {
    name: String,
    #[serde(rename = "szDecimals")]
    sz_decimals: u32,
    #[serde(rename = "isDelisted", default)]
    is_delisted: bool,
}

#[derive(Deserialize)]
struct HlCtx {
    #[serde(default)]
    funding: OptDec,
    #[serde(rename = "dayNtlVlm", default)]
    day_ntl_vlm: OptWholeUsd,
    #[serde(rename = "markPx", default)]
    mark_px: OptDec,
    #[serde(rename = "midPx", default)]
    mid_px: OptDec,
}

#[derive(Deserialize)]
struct HlBook {
    levels: Vec<Vec<HlLevel>>,
}

#[derive(Deserialize)]
struct HlLevel {
    px: Dec,
}

async fn hyperliquid(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let url = format!("{base}/info");
    // Strict decode: meta and contexts align by index, so no row may be skipped.
    let (meta, ctxs): (HlMeta, Vec<HlCtx>) = ctx
        .post(&url, r#"{"type":"metaAndAssetCtxs"}"#.to_string())
        .await?;
    if meta.universe.len() != ctxs.len() {
        return Err(api_err(
            &url,
            format!(
                "universe has {} assets but {} contexts",
                meta.universe.len(),
                ctxs.len()
            ),
        ));
    }
    let mut assets: Vec<(HlAsset, HlCtx)> = meta
        .universe
        .into_iter()
        .zip(ctxs)
        .filter(|(a, _)| !a.is_delisted)
        .collect();
    assets.sort_by_key(|(_, c)| std::cmp::Reverse(c.day_ntl_vlm.0.unwrap_or(0)));
    let names: Vec<String> = assets.iter().map(|(a, _)| a.name.clone()).collect();
    let books = ctx
        .books("l2Book", names, &mut w, |coin| {
            let url = url.clone();
            async move {
                let b: HlBook = ctx.post(&url, hyperliquid_book_body(&coin)).await?;
                let side = |i: usize| b.levels.get(i).into_iter().flatten().map(|l| l.px.0);
                Ok(best_bid_ask(side(0), side(1)))
            }
        })
        .await;
    let mut sink = RowSink::new(VenueId::Hyperliquid);
    for (a, c) in assets {
        let ref_px = c.mid_px.0.or(c.mark_px.0);
        sink.push(
            &a.name,
            &a.name,
            "USD",
            ref_px.and_then(|p| hyperliquid_tick_e8(p, a.sz_decimals)),
            books.get(&a.name).copied().unwrap_or((None, None)),
            c.mark_px.0,
            c.day_ntl_vlm.0,
            (c.funding.0, Some(1)),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Backpack

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BpMarket {
    symbol: String,
    base_symbol: String,
    quote_symbol: String,
    market_type: String,
    #[serde(default)]
    order_book_state: String,
    filters: BpFilters,
}

#[derive(Deserialize)]
struct BpFilters {
    price: BpPriceFilter,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BpPriceFilter {
    tick_size: Dec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BpTicker {
    symbol: String,
    #[serde(default)]
    last_price: OptDec,
    #[serde(default)]
    quote_volume: OptWholeUsd,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BpMark {
    symbol: String,
    #[serde(default)]
    funding_rate: OptDec,
}

#[derive(Deserialize)]
struct BpDepth {
    bids: Vec<(Dec, Dec)>,
    asks: Vec<(Dec, Dec)>,
}

async fn backpack(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let (m, t, mk) = tokio::join!(
        ctx.get::<Rows<BpMarket>>(format!("{base}/api/v1/markets")),
        ctx.get::<Rows<BpTicker>>(format!("{base}/api/v1/tickers")),
        ctx.get::<Rows<BpMark>>(format!("{base}/api/v1/markPrices")),
    );
    let markets = m?.take("markets", &mut w);
    let tickers: HashMap<_, _> = optional("tickers", t, &mut w)
        .map(|r| r.take("tickers", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.symbol.clone(), t))
        .collect();
    let marks: HashMap<_, _> = optional("markPrices", mk, &mut w)
        .map(|r| r.take("markPrices", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|m| (m.symbol, m.funding_rate.0))
        .collect();
    let mut perps: Vec<BpMarket> = markets
        .into_iter()
        .filter(|m| {
            m.market_type == "PERP" && m.order_book_state == "Open" && is_usd_quote(&m.quote_symbol)
        })
        .collect();
    perps.sort_by_key(|m| {
        std::cmp::Reverse(
            tickers
                .get(&m.symbol)
                .and_then(|t| t.quote_volume.0)
                .unwrap_or(0),
        )
    });
    let books = ctx
        .books(
            "depth",
            perps.iter().map(|m| m.symbol.clone()).collect(),
            &mut w,
            |sym| async move {
                let d: BpDepth = ctx.get(backpack_depth_url(base, &sym)?).await?;
                Ok(best_bid_ask(
                    d.bids.iter().map(|l| l.0.0),
                    d.asks.iter().map(|l| l.0.0),
                ))
            },
        )
        .await;
    let mut sink = RowSink::new(VenueId::Backpack);
    for m in perps {
        let t = tickers.get(&m.symbol);
        sink.push(
            &m.symbol,
            &m.base_symbol,
            &m.quote_symbol,
            Some(m.filters.price.tick_size.0),
            books.get(&m.symbol).copied().unwrap_or((None, None)),
            t.and_then(|t| t.last_price.0),
            t.and_then(|t| t.quote_volume.0),
            (marks.get(&m.symbol).copied().flatten(), None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Paradex

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct PdxList<T> {
    results: Rows<T>,
}

#[derive(Deserialize)]
struct PdxMarket {
    symbol: String,
    base_currency: String,
    quote_currency: String,
    asset_kind: String,
    price_tick_size: Dec,
    #[serde(default)]
    funding_period_hours: OptDec,
}

#[derive(Deserialize)]
struct PdxSummary {
    symbol: String,
    #[serde(default)]
    bid: OptDec,
    #[serde(default)]
    ask: OptDec,
    #[serde(default)]
    last_traded_price: OptDec,
    #[serde(default)]
    volume_24h: OptWholeUsd,
    #[serde(default)]
    funding_rate: OptDec,
}

async fn paradex(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let (m, s) = tokio::join!(
        ctx.get::<PdxList<PdxMarket>>(format!("{base}/v1/markets")),
        ctx.get::<PdxList<PdxSummary>>(format!("{base}/v1/markets/summary?market=ALL")),
    );
    let markets = m?.results.take("markets", &mut w);
    let summaries: HashMap<_, _> = optional("markets/summary", s, &mut w)
        .map(|r| r.results.take("markets/summary", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|s| (s.symbol.clone(), s))
        .collect();
    let mut sink = RowSink::new(VenueId::Paradex);
    for m in markets {
        if m.asset_kind != "PERP" || !is_usd_quote(&m.quote_currency) {
            continue;
        }
        let s = summaries.get(&m.symbol);
        let interval_h = m
            .funding_period_hours
            .0
            .filter(|h| *h > 0 && h % 100_000_000 == 0)
            .and_then(|h| u32::try_from(h / 100_000_000).ok());
        sink.push(
            &m.symbol,
            &m.base_currency,
            &m.quote_currency,
            Some(m.price_tick_size.0),
            (s.and_then(|s| s.bid.0), s.and_then(|s| s.ask.0)),
            s.and_then(|s| s.last_traded_price.0),
            s.and_then(|s| s.volume_24h.0),
            (s.and_then(|s| s.funding_rate.0), interval_h),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Lighter

#[derive(Deserialize)]
struct LtDetails {
    order_book_details: Rows<LtMarket>,
}

#[derive(Deserialize)]
struct LtMarket {
    symbol: String,
    market_id: u32,
    status: String,
    supported_price_decimals: i32,
    #[serde(default)]
    market_type: Option<String>,
    #[serde(default)]
    last_trade_price: OptDec,
    #[serde(default)]
    daily_quote_token_volume: OptWholeUsd,
}

#[derive(Deserialize)]
struct LtOrders {
    #[serde(default)]
    bids: Vec<LtOrder>,
    #[serde(default)]
    asks: Vec<LtOrder>,
}

#[derive(Deserialize)]
struct LtOrder {
    price: Dec,
}

async fn lighter(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let details: LtDetails = ctx.get(format!("{base}/api/v1/orderBookDetails")).await?;
    let mut markets: Vec<LtMarket> = details
        .order_book_details
        .take("orderBookDetails", &mut w)
        .into_iter()
        .filter(|m| m.status == "active" && m.market_type.as_deref().is_none_or(|t| t == "perp"))
        .collect();
    markets.sort_by_key(|m| std::cmp::Reverse(m.daily_quote_token_volume.0.unwrap_or(0)));
    let id_by_symbol: HashMap<String, u32> = markets
        .iter()
        .map(|m| (m.symbol.clone(), m.market_id))
        .collect();
    let books = ctx
        .books(
            "orderBookOrders",
            markets.iter().map(|m| m.symbol.clone()).collect(),
            &mut w,
            |sym| {
                let id = id_by_symbol[&sym];
                async move {
                    let o: LtOrders = ctx
                        .get(format!(
                            "{base}/api/v1/orderBookOrders?market_id={id}&limit=1"
                        ))
                        .await?;
                    Ok(best_bid_ask(
                        o.bids.iter().map(|x| x.price.0),
                        o.asks.iter().map(|x| x.price.0),
                    ))
                }
            },
        )
        .await;
    let mut sink = RowSink::new(VenueId::Lighter);
    for m in markets {
        sink.push(
            &m.symbol,
            &m.symbol,
            "USD",
            tick_from_decimals_e8(m.supported_price_decimals),
            books.get(&m.symbol).copied().unwrap_or((None, None)),
            m.last_trade_price.0,
            m.daily_quote_token_volume.0,
            // Funding is not part of orderBookDetails.
            (None, None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- dYdX v4

#[derive(Deserialize)]
struct DydxMarkets {
    markets: HashMap<String, Box<RawValue>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DydxMarket {
    ticker: String,
    status: String,
    tick_size: Dec,
    #[serde(default)]
    oracle_price: OptDec,
    #[serde(rename = "volume24H", default)]
    volume_24h: OptWholeUsd,
    #[serde(default)]
    next_funding_rate: OptDec,
}

#[derive(Deserialize)]
struct DydxBook {
    #[serde(default)]
    bids: Vec<DydxLevel>,
    #[serde(default)]
    asks: Vec<DydxLevel>,
}

#[derive(Deserialize)]
struct DydxLevel {
    price: Dec,
}

async fn dydx(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let raw: DydxMarkets = ctx.get(format!("{base}/v4/perpetualMarkets")).await?;
    let total = raw.markets.len();
    let mut skipped = 0usize;
    let mut first_err = None;
    let mut markets = Vec::with_capacity(total);
    for (name, v) in raw.markets {
        match serde_json::from_str::<DydxMarket>(v.get()) {
            Ok(m) => markets.push(m),
            Err(e) => {
                skipped += 1;
                first_err
                    .get_or_insert_with(|| format!("{name}: {e} in {}", truncate(v.get(), 120)));
            }
        }
    }
    if skipped > 0 {
        w.push(format!(
            "perpetualMarkets: skipped {skipped} of {total} rows (first: {})",
            first_err.unwrap_or_default()
        ));
    }
    markets.retain(|m| {
        m.status == "ACTIVE"
            && m.ticker
                .split_once('-')
                .is_some_and(|(_, q)| is_usd_quote(q))
    });
    markets.sort_by_key(|m| std::cmp::Reverse(m.volume_24h.0.unwrap_or(0)));
    let books = ctx
        .books(
            "orderbooks",
            markets.iter().map(|m| m.ticker.clone()).collect(),
            &mut w,
            |t| async move {
                let b: DydxBook = ctx.get(dydx_book_url(base, &t)?).await?;
                Ok(best_bid_ask(
                    b.bids.iter().map(|l| l.price.0),
                    b.asks.iter().map(|l| l.price.0),
                ))
            },
        )
        .await;
    let mut sink = RowSink::new(VenueId::DydxV4);
    for m in markets {
        let Some((b, q)) = m.ticker.split_once('-') else {
            continue;
        };
        sink.push(
            &m.ticker,
            b,
            q,
            Some(m.tick_size.0),
            books.get(&m.ticker).copied().unwrap_or((None, None)),
            m.oracle_price.0,
            m.volume_24h.0,
            // dYdX funding is paid hourly.
            (m.next_funding_rate.0, Some(1)),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Kraken futures

#[derive(Deserialize)]
struct KrInstruments {
    result: String,
    #[serde(default)]
    instruments: Rows<KrInstrument>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KrInstrument {
    symbol: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    tradeable: bool,
    tick_size: Dec,
}

#[derive(Deserialize)]
struct KrTickers {
    result: String,
    #[serde(default)]
    tickers: Rows<KrTicker>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KrTicker {
    symbol: String,
    #[serde(default)]
    bid: OptDec,
    #[serde(default)]
    ask: OptDec,
    #[serde(default)]
    last: OptDec,
    #[serde(default)]
    volume_quote: OptWholeUsd,
    #[serde(default)]
    suspended: bool,
}

async fn kraken(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let i_url = format!("{base}/derivatives/api/v3/instruments");
    let t_url = format!("{base}/derivatives/api/v3/tickers");
    let (i, t) = tokio::join!(
        ctx.get::<KrInstruments>(&i_url),
        ctx.get::<KrTickers>(&t_url)
    );
    let i = i?;
    if i.result != "success" {
        return Err(api_err(&i_url, format!("result {}", i.result)));
    }
    let instruments = i.instruments.take("instruments", &mut w);
    let t = t.and_then(|r| {
        if r.result == "success" {
            Ok(r.tickers)
        } else {
            Err(api_err(&t_url, format!("result {}", r.result)))
        }
    });
    let tickers: HashMap<_, _> = optional("tickers", t, &mut w)
        .map(|r| r.take("tickers", &mut w))
        .unwrap_or_default()
        .into_iter()
        .map(|t| (t.symbol.clone(), t))
        .collect();
    let mut sink = RowSink::new(VenueId::KrakenFutures);
    for ins in instruments {
        // Linear multi-collateral perpetuals: PF_<BASE>USD.
        if ins.kind != "flexible_futures" || !ins.tradeable {
            continue;
        }
        let Some(pair) = ins.symbol.strip_prefix("PF_") else {
            continue;
        };
        let Some(b) = pair.strip_suffix("USD") else {
            continue;
        };
        let t = tickers.get(&ins.symbol).filter(|t| !t.suspended);
        sink.push(
            &ins.symbol,
            b,
            "USD",
            Some(ins.tick_size.0),
            (t.and_then(|t| t.bid.0), t.and_then(|t| t.ask.0)),
            t.and_then(|t| t.last.0),
            t.and_then(|t| t.volume_quote.0),
            // Ticker `fundingRate` is an absolute (per-contract) rate, not comparable to the
            // relative rates other venues report.
            (None, None),
        );
    }
    Ok(sink.finish(w))
}

// ---------------------------------------------------------------- Deribit

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct DrResp<T> {
    result: Rows<T>,
}

#[derive(Deserialize)]
struct DrInstrument {
    instrument_name: String,
    settlement_period: String,
    tick_size: Dec,
    base_currency: String,
    quote_currency: String,
    is_active: bool,
    #[serde(default)]
    tick_size_steps: Vec<DrTickStep>,
}

#[derive(Deserialize)]
struct DrTickStep {
    above_price: Dec,
    tick_size: Dec,
}

#[derive(Deserialize)]
struct DrSummary {
    instrument_name: String,
    #[serde(default)]
    bid_price: OptDec,
    #[serde(default)]
    ask_price: OptDec,
    #[serde(default)]
    last: OptDec,
    #[serde(default)]
    volume_usd: OptWholeUsd,
    #[serde(default)]
    funding_8h: OptDec,
}

const DERIBIT_CURRENCIES: &[&str] = &["BTC", "ETH", "USDC", "USDT"];

async fn deribit(ctx: &ScanCtx, base: &str) -> Result<VenueOutput, FetchError> {
    let mut w = Vec::new();
    let mut instruments = Vec::new();
    let mut summaries = HashMap::new();
    for cur in DERIBIT_CURRENCIES {
        let i_url = format!("{base}/api/v2/public/get_instruments?currency={cur}&kind=future");
        let s_url =
            format!("{base}/api/v2/public/get_book_summary_by_currency?currency={cur}&kind=future");
        let (i, s) = tokio::join!(
            ctx.get::<DrResp<DrInstrument>>(&i_url),
            ctx.get::<DrResp<DrSummary>>(&s_url)
        );
        instruments.extend(i?.result.take(&format!("get_instruments {cur}"), &mut w));
        if let Some(s) = optional(&format!("book summary {cur}"), s, &mut w) {
            for s in s.result.take(&format!("book summary {cur}"), &mut w) {
                summaries.insert(s.instrument_name.clone(), s);
            }
        }
    }
    let mut sink = RowSink::new(VenueId::Deribit);
    for i in instruments {
        if i.settlement_period != "perpetual" || !i.is_active || !is_usd_quote(&i.quote_currency) {
            continue;
        }
        let s = summaries.get(&i.instrument_name);
        let (bid, ask) = (s.and_then(|s| s.bid_price.0), s.and_then(|s| s.ask_price.0));
        let ref_px = match (bid, ask) {
            (Some(b), Some(a)) => Some(((b as i128 + a as i128) / 2) as i64),
            _ => s.and_then(|s| s.last.0),
        };
        // Price-dependent tick: the step with the highest `above_price` below the price.
        let tick = ref_px
            .and_then(|p| {
                i.tick_size_steps
                    .iter()
                    .filter(|st| st.above_price.0 <= p)
                    .max_by_key(|st| st.above_price.0)
                    .map(|st| st.tick_size.0)
            })
            .unwrap_or(i.tick_size.0);
        sink.push(
            &i.instrument_name,
            &i.base_currency,
            &i.quote_currency,
            Some(tick),
            (bid, ask),
            s.and_then(|s| s.last.0),
            s.and_then(|s| s.volume_usd.0),
            (s.and_then(|s| s.funding_8h.0), Some(8)),
        );
    }
    Ok(sink.finish(w))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_symbol_requests_encode_hostile_symbol_names() {
        let nasty = r#"A"B\C&d=1#x?y/z"#;
        let body: serde_json::Value = serde_json::from_str(&hyperliquid_book_body(nasty)).unwrap();
        assert_eq!(body["type"], "l2Book");
        assert_eq!(body["coin"], nasty);

        let u = url::Url::parse(&backpack_depth_url("https://bp.example", nasty).unwrap()).unwrap();
        assert_eq!(u.path(), "/api/v1/depth");
        let pairs: Vec<(String, String)> = u.query_pairs().into_owned().collect();
        assert_eq!(pairs, vec![("symbol".to_string(), nasty.to_string())]);
        assert!(u.fragment().is_none());

        let u = url::Url::parse(&dydx_book_url("https://dydx.example", nasty).unwrap()).unwrap();
        let segs: Vec<&str> = u.path_segments().unwrap().collect();
        assert_eq!(segs.len(), 4, "{segs:?}");
        assert_eq!(segs[..3], ["v4", "orderbooks", "perpetualMarket"]);
        assert!(u.query().is_none() && u.fragment().is_none());
    }

    #[test]
    fn remote_tick_and_notional_inputs_never_overflow() {
        assert_eq!(tick_from_decimals_e8(i32::MIN), None);
        assert_eq!(tick_from_decimals_e8(i32::MAX), None);
        assert_eq!(pow10_e8(i32::MAX), None);
        assert_eq!(tick_from_decimals_e8(2), Some(1_000_000));
        assert_eq!(
            contracts_notional_usd(Some(i64::MAX), Some(i64::MAX), Some(i64::MAX)),
            None
        );
        // 1,000 contracts x 0.01 BTC x $97,000 = $970,000.
        assert_eq!(
            contracts_notional_usd(
                Some(1_000 * 100_000_000),
                Some(1_000_000),
                Some(97_000 * 100_000_000)
            ),
            Some(970_000)
        );
    }
}
