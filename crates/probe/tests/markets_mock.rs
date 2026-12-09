//! `mm probe markets` against a local mock serving real venue response shapes: metrics,
//! leader overlap, ranking, and explicit per-venue failure / partial-data reporting.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{MockReq, MockResp, spawn_http};
use mm_core::VenueId;
use mm_probe::markets::{Flag, MarketScanConfig, ScoreParams, scan_markets};

fn venue_api(req: &MockReq) -> MockResp {
    let path = req.path.split('?').next().unwrap_or("");
    let json = |body: &str| {
        MockResp::new(200, body.to_string()).header("Content-Type", "application/json")
    };
    match path {
        // Binance USD-M (reference leader)
        "/fapi/v1/exchangeInfo" => json(
            r#"{"timezone":"UTC","symbols":[
              {"symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
               "filters":[{"filterType":"PRICE_FILTER","minPrice":"556.80","maxPrice":"4529764","tickSize":"0.10"},{"filterType":"LOT_SIZE","stepSize":"0.001"}]},
              {"symbol":"SOLUSDT","pair":"SOLUSDT","contractType":"PERPETUAL","status":"TRADING","baseAsset":"SOL","quoteAsset":"USDT","marginAsset":"USDT",
               "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.0100"}]},
              {"symbol":"ETHUSDT_250328","pair":"ETHUSDT","contractType":"CURRENT_QUARTER","status":"TRADING","baseAsset":"ETH","quoteAsset":"USDT","marginAsset":"USDT",
               "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"}]}
            ]}"#,
        ),
        "/fapi/v1/ticker/bookTicker" => json(
            r#"[{"symbol":"BTCUSDT","bidPrice":"97000.00","bidQty":"5","askPrice":"97000.10","askQty":"3","time":1},
                {"symbol":"SOLUSDT","bidPrice":"150.00","bidQty":"5","askPrice":"150.01","askQty":"3","time":1}]"#,
        ),
        "/fapi/v1/ticker/24hr" => json(
            r#"[{"symbol":"BTCUSDT","lastPrice":"97000.00","quoteVolume":"123456789012.55"},
                {"symbol":"SOLUSDT","lastPrice":"150.00","quoteVolume":"900000000"}]"#,
        ),
        "/fapi/v1/premiumIndex" => json(
            r#"[{"symbol":"BTCUSDT","markPrice":"97000","lastFundingRate":"0.00010000","nextFundingTime":1},
                {"symbol":"SOLUSDT","markPrice":"150","lastFundingRate":"0.00005000","nextFundingTime":1},
                {"symbol":"ETHUSDT_250328","markPrice":"3500","lastFundingRate":"","nextFundingTime":0}]"#,
        ),
        "/fapi/v1/fundingInfo" => json(
            r#"[{"symbol":"SOLUSDT","adjustedFundingRateCap":"0.02","adjustedFundingRateFloor":"-0.02","fundingIntervalHours":4,"disclaimer":false}]"#,
        ),
        // Gate USDT futures (long tail, ranked)
        "/api/v4/futures/usdt/contracts" => json(
            r#"[{"name":"BTC_USDT","type":"direct","quanto_multiplier":"0.0001","order_price_round":"0.1","funding_rate":"0.0001","funding_interval":28800,"in_delisting":false},
                {"name":"SOL_USDT","type":"direct","quanto_multiplier":"1","order_price_round":"0.01","funding_rate":"0.0002","funding_interval":14400,"in_delisting":false},
                {"name":"ORPHAN_USDT","type":"direct","quanto_multiplier":"10","order_price_round":"0.0001","funding_rate":"0.0003","funding_interval":28800,"in_delisting":false},
                {"name":"DEAD_USDT","type":"direct","quanto_multiplier":"10","order_price_round":"0.0001","funding_rate":"0","funding_interval":28800,"in_delisting":true}]"#,
        ),
        "/api/v4/futures/usdt/tickers" => json(
            r#"[{"contract":"BTC_USDT","last":"97000","highest_bid":"96990.0","lowest_ask":"97010.0","volume_24h_quote":"50000000"},
                {"contract":"SOL_USDT","last":"150.00","highest_bid":"149.90","lowest_ask":"150.10","volume_24h_quote":"5000000"},
                {"contract":"ORPHAN_USDT","last":"1.0050","highest_bid":"1.0000","lowest_ask":"1.0100","volume_24h_quote":"2000000"},
                {"contract":"BAD_USDT","last":"1","highest_bid":"oops","lowest_ask":"1.1","volume_24h_quote":"1"}]"#,
        ),
        // Bitget: instrument list fails -> venue error.
        "/api/v2/mix/market/contracts" => MockResp::new(500, "upstream exploded"),
        "/api/v2/mix/market/tickers" => json(r#"{"code":"00000","msg":"success","data":[]}"#),
        // MEXC: instruments fine, tickers throttled -> partial data with a warning.
        "/api/v1/contract/detail" => json(
            r#"{"success":true,"code":0,"data":[{"symbol":"BTC_USDT","baseCoin":"BTC","quoteCoin":"USDT","settleCoin":"USDT","contractSize":0.0001,"priceUnit":0.1,"state":0}]}"#,
        ),
        "/api/v1/contract/ticker" => MockResp::new(429, "slow down").header("Retry-After", "2"),
        _ => MockResp::new(404, format!("no mock for {path}")),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scan_computes_metrics_ranks_and_preserves_venue_errors() {
    let addr = spawn_http(venue_api).await;
    let base = format!("http://{addr}");
    let ranked = vec![
        VenueId::GateFutures,
        VenueId::BitgetFutures,
        VenueId::MexcFutures,
    ];
    let base_urls: HashMap<VenueId, String> = [
        VenueId::GateFutures,
        VenueId::BitgetFutures,
        VenueId::MexcFutures,
        VenueId::BinanceFutures,
    ]
    .into_iter()
    .map(|v| (v, base.clone()))
    .collect();

    let report = scan_markets(MarketScanConfig {
        venues: ranked,
        reference_venues: vec![VenueId::BinanceFutures],
        timeout: Duration::from_secs(5),
        book_limit: 10,
        book_concurrency: 2,
        base_urls,
        params: ScoreParams::default(),
    })
    .await
    .unwrap();

    // Every requested venue appears, in request order, with an explicit outcome.
    let order: Vec<VenueId> = report.venues.iter().map(|v| v.venue).collect();
    assert_eq!(
        order,
        vec![
            VenueId::GateFutures,
            VenueId::BitgetFutures,
            VenueId::MexcFutures,
            VenueId::BinanceFutures
        ]
    );
    let scan = |v: VenueId| report.venues.iter().find(|s| s.venue == v).unwrap();

    let gate = scan(VenueId::GateFutures);
    assert!(gate.ok && gate.ranked);
    assert_eq!(gate.markets, 3, "delisting contract excluded");
    assert!(
        gate.warnings
            .iter()
            .any(|w| w.starts_with("tickers: skipped 1 of 4 rows")),
        "{:?}",
        gate.warnings
    );

    let bitget = scan(VenueId::BitgetFutures);
    assert!(!bitget.ok);
    let err = bitget.error.as_deref().unwrap();
    assert!(err.contains("HttpStatus") && err.contains("500"), "{err}");

    let mexc = scan(VenueId::MexcFutures);
    assert!(mexc.ok);
    assert!(
        mexc.warnings
            .iter()
            .any(|w| w.contains("ticker unavailable") && w.contains("Throttled")),
        "{:?}",
        mexc.warnings
    );

    let binance = scan(VenueId::BinanceFutures);
    assert!(binance.ok && !binance.ranked);
    assert_eq!(binance.markets, 2, "quarterly contract excluded");

    let m = |v: VenueId, sym: &str| {
        report
            .markets
            .iter()
            .find(|m| m.row.venue == v && m.row.symbol == sym)
            .unwrap_or_else(|| panic!("{v} {sym} missing"))
    };
    let close = |a: f64, b: f64| (a - b).abs() < 1e-3;

    // Gate SOL: 0.20 wide at 150 -> 13.333 bps; tick 0.01 -> 0.667 bps; 2 bp per 4h -> 4 bp/8h.
    let sol = m(VenueId::GateFutures, "SOL_USDT");
    assert_eq!(sol.mid_e8, Some(15_000_000_000));
    assert!(close(sol.spread_bps.unwrap(), 13.333));
    assert!(close(sol.tick_bps.unwrap(), 0.6667));
    assert!(close(sol.spread_ticks.unwrap(), 20.0));
    assert!(close(sol.funding_bps_8h.unwrap(), 4.0));
    assert_eq!(sol.row.volume_24h_usd, Some(5_000_000));
    assert_eq!(sol.leader_overlap, 1);
    // Edge 13.333/2 - 2 = 4.667 bps; x $5M x 1% = $23.33/day.
    assert!(close(sol.maker_capacity_usd_day.unwrap(), 23.333));
    assert_eq!(sol.maker_rank, Some(1));

    // Gate BTC: 2.06 bps spread cannot cover a 2 bp maker fee -> not a maker opportunity, but
    // the cheapest market to take on (1.03 + 5 bps).
    let btc = m(VenueId::GateFutures, "BTC_USDT");
    assert!(btc.maker_edge_bps.unwrap() < 0.0);
    assert_eq!(btc.maker_rank, None);
    assert_eq!(btc.taker_rank, Some(1));
    assert_eq!(sol.taker_rank, Some(2));

    // No leader lists ORPHAN: flagged and unranked.
    let orphan = m(VenueId::GateFutures, "ORPHAN_USDT");
    assert_eq!(orphan.leader_overlap, 0);
    assert!(orphan.flags.contains(&Flag::NoLeaderReference));
    assert_eq!((orphan.maker_rank, orphan.taker_rank), (None, None));

    // Reference leader: parsed, interval-aware funding, never ranked.
    let bsol = m(VenueId::BinanceFutures, "SOLUSDT");
    assert_eq!(bsol.row.funding_interval_h, Some(4));
    assert!(close(bsol.funding_bps_8h.unwrap(), 1.0));
    // $123.5B 24h volume is beyond the `1e-8` i64 range; the row keeps volume and last price.
    let bbtc = m(VenueId::BinanceFutures, "BTCUSDT");
    assert_eq!(bbtc.row.volume_24h_usd, Some(123_456_789_012));
    assert_eq!(bbtc.row.last_e8, Some(97_000 * 100_000_000));
    assert_eq!(bbtc.row.funding_interval_h, Some(8));
    assert_eq!((bbtc.maker_rank, bbtc.taker_rank), (None, None));

    // MEXC without tickers: listed, flagged, unscored.
    let mbtc = m(VenueId::MexcFutures, "BTC_USDT");
    assert!(mbtc.flags.contains(&Flag::NoBbo));
    assert_eq!(mbtc.row.tick_e8, 10_000_000);
    assert!(mbtc.maker_capacity_usd_day.is_none());
    assert_eq!((mbtc.maker_rank, mbtc.taker_rank), (None, None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scan_stops_on_throttle_reports_api_errors_and_filters_non_usd() {
    let book_requests = Arc::new(AtomicUsize::new(0));
    let bybit_pages = Arc::new(AtomicUsize::new(0));
    let (books, pages) = (book_requests.clone(), bybit_pages.clone());
    let addr = spawn_http(move |req: &MockReq| {
        let path = req.path.split('?').next().unwrap_or("");
        let json = |body: &str| MockResp::new(200, body.to_string());
        match path {
            // Lighter: five markets, every per-symbol book request throttled.
            "/api/v1/orderBookDetails" => json(
                r#"{"code":200,"order_book_details":[
                  {"symbol":"AAA","market_id":1,"status":"active","supported_price_decimals":2,"last_trade_price":"1.00","daily_quote_token_volume":"5000"},
                  {"symbol":"BBB","market_id":2,"status":"active","supported_price_decimals":2,"last_trade_price":"1.00","daily_quote_token_volume":"4000"},
                  {"symbol":"CCC","market_id":3,"status":"active","supported_price_decimals":2,"last_trade_price":"1.00","daily_quote_token_volume":"3000"},
                  {"symbol":"DDD","market_id":4,"status":"active","supported_price_decimals":2,"last_trade_price":"1.00","daily_quote_token_volume":"2000"},
                  {"symbol":"EEE","market_id":5,"status":"active","supported_price_decimals":2,"last_trade_price":"1.00","daily_quote_token_volume":"1000"}]}"#,
            ),
            "/api/v1/orderBookOrders" => {
                books.fetch_add(1, Ordering::SeqCst);
                MockResp::new(429, "slow down")
            }
            // KuCoin: rate-limit error envelope with `data: null`.
            "/api/v1/contracts/active" => {
                json(r#"{"code":"429000","msg":"Too many requests","data":null}"#)
            }
            // dYdX: one USD market, one that is not USD-quoted.
            "/v4/perpetualMarkets" => json(
                r#"{"markets":{
                  "BTC-USD":{"ticker":"BTC-USD","status":"ACTIVE","tickSize":"1","oraclePrice":"97000","volume24H":"1000000","nextFundingRate":"0.00001"},
                  "FOO-BTC":{"ticker":"FOO-BTC","status":"ACTIVE","tickSize":"0.0001","oraclePrice":"0.01","volume24H":"5","nextFundingRate":"0"}}}"#,
            ),
            p if p.starts_with("/v4/orderbooks/perpetualMarket/") => json(
                r#"{"bids":[{"price":"96999","size":"1"}],"asks":[{"price":"97001","size":"1"}]}"#,
            ),
            // Bybit: the cursor never advances.
            "/v5/market/instruments-info" => {
                pages.fetch_add(1, Ordering::SeqCst);
                json(
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[
                      {"symbol":"BTCUSDT","contractType":"LinearPerpetual","status":"Trading","baseCoin":"BTC","quoteCoin":"USDT","priceFilter":{"tickSize":"0.10"},"fundingInterval":480}],
                      "nextPageCursor":"stuck"}}"#,
                )
            }
            _ => MockResp::new(404, format!("no mock for {path}")),
        }
    })
    .await;
    let base = format!("http://{addr}");
    let venues = vec![
        VenueId::Lighter,
        VenueId::KucoinFutures,
        VenueId::DydxV4,
        VenueId::BybitLinear,
    ];
    let report = scan_markets(MarketScanConfig {
        venues: venues.clone(),
        reference_venues: Vec::new(),
        timeout: Duration::from_secs(5),
        book_limit: 10,
        book_concurrency: 1,
        base_urls: venues.iter().map(|v| (*v, base.clone())).collect(),
        params: ScoreParams::default(),
    })
    .await
    .unwrap();
    let scan = |v: VenueId| report.venues.iter().find(|s| s.venue == v).unwrap();

    let lighter = scan(VenueId::Lighter);
    assert!(lighter.ok);
    assert_eq!(lighter.markets, 5);
    assert_eq!(
        book_requests.load(Ordering::SeqCst),
        1,
        "no book request after the first 429"
    );
    assert!(
        lighter
            .warnings
            .iter()
            .any(|w| w.contains("throttled; 4 book requests not sent")),
        "{:?}",
        lighter.warnings
    );

    let kucoin = scan(VenueId::KucoinFutures);
    assert!(!kucoin.ok);
    let err = kucoin.error.as_deref().unwrap();
    assert!(err.starts_with("Api") && err.contains("429000"), "{err}");

    let dydx = scan(VenueId::DydxV4);
    assert!(dydx.ok);
    assert_eq!(dydx.markets, 1, "non-USD market excluded");
    assert!(report.markets.iter().all(|m| m.row.symbol != "FOO-BTC"));

    let bybit = scan(VenueId::BybitLinear);
    assert!(bybit.ok);
    assert_eq!(
        bybit_pages.load(Ordering::SeqCst),
        2,
        "stops at the repeated cursor"
    );
    assert!(
        bybit.warnings.iter().any(|w| w.contains("repeated")),
        "{:?}",
        bybit.warnings
    );
}
