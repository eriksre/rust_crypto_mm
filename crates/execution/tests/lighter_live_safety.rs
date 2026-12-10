//! `LighterExecutionGateway` live-safety promises, driven against a local WS server:
//! - `account_orders` updates become cumulative fill/status reports (once per change) and teach
//!   the gateway the exchange `order_index` needed to cancel;
//! - FOK is refused instead of being downgraded to IOC;
//! - cancelling an order whose `order_index` is unknown fails loudly instead of guessing;
//! - private subscriptions are renewed with a fresh auth token and the WS reconnects after drops;
//! - the kill-switch `cancel_all` re-syncs a stale nonce instead of failing, and only reports
//!   success once the venue shows the market clear;
//! - a slow stale-nonce re-sync racing that `cancel_all` can never store its older reading over
//!   the nonce the cancel committed;
//! - client order ids outside Lighter's positive-i64 range are refused before signing;
//! - a venue that closes instead of greeting fails the connect;
//! - a cancel tx that fails on-chain never reports its (still resting) order as terminal;
//! - with a dedicated taker key, IOC orders sign with it while maker orders and cancels keep the
//!   maker key, each key with its own nonce sequence (re-synced per key from the venue);
//! - account equity is the venue's `total_asset_value`, and market ids above `u8` decode.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use mm_core::{
    CancelRequest, ClientOrderId, ExecutionGateway, GatewayError, MonotonicClock, OrderIntent,
    OrderStatus, Price, Qty, SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use mm_execution::{
    LighterCancelOrderSignReq, LighterConfig, LighterCreateOrderSignReq, LighterExecutionGateway,
    LighterMarketMeta, LighterSigner, SignedLighterTx,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, accept_async};

const BTC: SymbolId = SymbolId(0);

#[derive(Default)]
struct RecordingSigner {
    sign_calls: AtomicUsize,
    tokens_issued: AtomicUsize,
    creates: Mutex<Vec<LighterCreateOrderSignReq>>,
    cancels: Mutex<Vec<LighterCancelOrderSignReq>>,
}

#[async_trait]
impl LighterSigner for RecordingSigner {
    async fn sign_create_order(
        &self,
        req: LighterCreateOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        self.sign_calls.fetch_add(1, Ordering::SeqCst);
        self.creates.lock().push(req);
        Ok(SignedLighterTx {
            tx_type: 14,
            tx_info: format!("order-{}", req.nonce),
            tx_hash: format!("0xorder{}", req.nonce),
        })
    }

    async fn sign_cancel_order(
        &self,
        req: LighterCancelOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        self.sign_calls.fetch_add(1, Ordering::SeqCst);
        self.cancels.lock().push(req);
        Ok(SignedLighterTx {
            tx_type: 15,
            tx_info: format!("cancel-{}", req.nonce),
            tx_hash: format!("0xcancel{}", req.nonce),
        })
    }

    async fn create_auth_token(&self, deadline_unix_secs: i64) -> Result<String, GatewayError> {
        let n = self.tokens_issued.fetch_add(1, Ordering::SeqCst);
        Ok(format!("tok-{n}-{deadline_unix_secs}"))
    }
}

fn gateway(
    ws_url: String,
    signer: Arc<RecordingSigner>,
    cfg: LighterConfig,
) -> LighterExecutionGateway {
    let gw = LighterExecutionGateway::new(
        LighterConfig {
            ws_url,
            account_index: 7,
            ..cfg
        },
        signer,
        None,
        MonotonicClock::new(),
    )
    .unwrap();
    gw.register_market(
        BTC,
        LighterMarketMeta {
            market_index: 1,
            price_decimals: 2,
            size_decimals: 4,
        },
    );
    gw.nonce_manager().sync_from_remote(100);
    gw
}

fn order_json(
    cid: u64,
    order_index: i64,
    status: &str,
    filled_base: &str,
    filled_quote: &str,
) -> String {
    format!(
        r#"{{"order_index":{order_index},"client_order_index":{cid},"order_id":"{order_index}","client_order_id":"{cid}","market_index":1,"owner_account_index":7,"initial_base_amount":"0.0100","price":"95000.00","nonce":1,"remaining_base_amount":"0.0060","is_ask":false,"base_size":100,"base_price":9500000,"filled_base_amount":"{filled_base}","filled_quote_amount":"{filled_quote}","side":"buy","type":"limit","time_in_force":"good-till-time","reduce_only":false,"trigger_price":"0","order_expiry":0,"status":"{status}","block_height":1,"timestamp":1700000000}}"#
    )
}

async fn push_orders(ws: &mut WebSocketStream<TcpStream>, kind: &str, orders: &[String]) {
    ws.send(Message::Text(
        format!(
            r#"{{"channel":"account_orders:1","type":"{kind}","account":7,"nonce":1,"orders":{{"1":[{}]}}}}"#,
            orders.join(",")
        )
        .into(),
    ))
    .await
    .unwrap();
}

fn extract_json_str_field(json: &str, key: &str) -> Option<String> {
    let needle = format!(r#""{key}":""#);
    let start = json.find(&needle)? + needle.len();
    let end = json[start..].find('"')?;
    Some(json[start..start + end].to_string())
}

fn intent(cid: u64, tif: TimeInForce) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::Lighter,
        symbol: BTC,
        side: Side::Bid,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(SCALE / 100),
        tif,
        reduce_only: false,
        created_mono_ns: 1,
    }
}

#[tokio::test]
async fn account_orders_updates_become_cumulative_reports_and_enable_cancels() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("account_orders/1/7") {
                push_orders(
                    &mut ws,
                    "subscribed/account_orders",
                    &[order_json(70, 501, "open", "0", "0")],
                )
                .await;
                let partial = order_json(70, 501, "open", "0.0040", "380.00");
                push_orders(
                    &mut ws,
                    "update/account_orders",
                    std::slice::from_ref(&partial),
                )
                .await;
                // Unchanged snapshot (e.g. after an auth refresh) must not re-emit.
                push_orders(&mut ws, "update/account_orders", &[partial]).await;
                push_orders(
                    &mut ws,
                    "update/account_orders",
                    &[order_json(70, 501, "filled", "0.0100", "950.10")],
                )
                .await;
                push_orders(&mut ws, "update/account_orders", &[r#"{"order_index":9,"client_order_index":9,"market_index":1,"status":"open"}"#.to_string()]).await;
                push_orders(
                    &mut ws,
                    "update/account_orders",
                    &[order_json(80, 502, "canceled-post-only", "0", "0")],
                )
                .await;
                push_orders(
                    &mut ws,
                    "update/account_orders",
                    &[order_json(90, 555, "open", "0", "0")],
                )
                .await;
            } else if txt.contains("jsonapi/sendtxbatch") {
                let id = extract_json_str_field(&txt, "id").unwrap();
                ws.send(Message::Text(
                    format!(r#"{{"id":"{id}","code":200}}"#).into(),
                ))
                .await
                .unwrap();
            }
        }
    });

    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{addr}"),
        Arc::clone(&signer),
        LighterConfig::default(),
    );
    gw.connect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let reports = gw.poll_reports().await.unwrap();
    let seen: Vec<(u64, OrderStatus, i64)> = reports
        .iter()
        .map(|r| (r.client_order_id.0, r.status, r.filled_qty.raw()))
        .collect();
    assert_eq!(
        seen,
        vec![
            (70, OrderStatus::New, 0),
            (70, OrderStatus::PartiallyFilled, 400_000),
            (70, OrderStatus::Filled, 1_000_000),
            (80, OrderStatus::Rejected, 0),
            (90, OrderStatus::New, 0),
        ]
    );
    assert_eq!(
        reports[1].avg_fill_price,
        Some(Price::from_raw(95_000 * SCALE))
    );
    assert_eq!(
        reports[2].avg_fill_price,
        Some(Price::from_raw(95_010 * SCALE))
    );
    assert_eq!(
        gw.order_parse_errors(),
        1,
        "schema-violating order must be counted"
    );

    // account_orders taught the gateway order 90's exchange index, so its cancel targets 555.
    gw.cancel(&[CancelRequest {
        client_order_id: ClientOrderId(90),
        venue: VenueId::Lighter,
        symbol: BTC,
    }])
    .await
    .unwrap();
    let cancels = signer.cancels.lock().clone();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].cancel_index, 555);

    drop(gw);
    server.abort();
}

#[tokio::test]
async fn fok_orders_are_refused_instead_of_downgraded_to_ioc() {
    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        "ws://127.0.0.1:9".into(),
        Arc::clone(&signer),
        LighterConfig::default(),
    );
    let tokens_before = gw.rate_limiter().available_tokens(u64::MAX / 2);

    let res = gw.submit(&[intent(1, TimeInForce::Fok)]).await;
    assert!(
        matches!(&res, Err(GatewayError::InvalidRequest(msg)) if msg.contains("FOK")),
        "{res:?}"
    );
    assert_eq!(signer.sign_calls.load(Ordering::SeqCst), 0);
    assert_eq!(gw.nonce_manager().current(), Some(100), "no nonce consumed");
    assert_eq!(
        gw.rate_limiter().available_tokens(u64::MAX / 2),
        tokens_before
    );
}

#[tokio::test]
async fn cancel_with_unknown_order_index_fails_loudly_without_signing() {
    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        "ws://127.0.0.1:9".into(),
        Arc::clone(&signer),
        LighterConfig::default(),
    );

    let res = gw
        .cancel(&[CancelRequest {
            client_order_id: ClientOrderId(42),
            venue: VenueId::Lighter,
            symbol: BTC,
        }])
        .await;
    assert!(
        matches!(&res, Err(GatewayError::InvalidRequest(msg)) if msg.contains("unknown Lighter order_index")),
        "{res:?}"
    );
    assert_eq!(signer.sign_calls.load(Ordering::SeqCst), 0);
    assert!(signer.cancels.lock().is_empty());
}

#[tokio::test]
async fn private_subscriptions_renew_the_auth_token_and_reconnect_after_drops() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut auths_per_conn = Vec::new();
        for conn in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
                .await
                .unwrap();
            let mut auths = Vec::new();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                if txt.contains("account_tx/7") {
                    auths.push(extract_json_str_field(&txt, "auth").unwrap());
                    // Connection 1 is dropped by the venue once the token was renewed.
                    if conn == 0 && auths.len() == 2 {
                        break;
                    }
                }
            }
            auths_per_conn.push(auths);
        }
        auths_per_conn
    });

    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{addr}"),
        Arc::clone(&signer),
        LighterConfig {
            auth_refresh_interval: Duration::from_millis(80),
            reconnect_base_delay: Duration::from_millis(10),
            reconnect_max_delay: Duration::from_millis(50),
            ..LighterConfig::default()
        },
    );
    gw.connect().await.unwrap();
    assert!(!gw.nonce_manager().needs_refresh());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while gw.ws_reconnects() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "never reconnected");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(gw.auth_refreshes() >= 1);
    assert!(
        gw.nonce_manager().needs_refresh(),
        "a dropped connection leaves nonce state unknown"
    );

    drop(gw);
    let auths = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server should see the gateway close")
        .unwrap();
    assert_eq!(auths.len(), 2);
    assert_eq!(auths[0].len(), 2);
    assert_ne!(auths[0][0], auths[0][1], "renewal must use a fresh token");
    assert!(!auths[1].is_empty(), "reconnected socket must resubscribe");
    assert!(!auths[0].contains(&auths[1][0]));
}

/// Minimal keep-alive HTTP/1.1 server for Lighter REST: active orders + nextNonce. The first
/// `listings_with_order` active-order queries show order 1001; later ones show the market clear.
async fn serve_lighter_rest(
    listener: TcpListener,
    nonce_hits: Arc<AtomicUsize>,
    listings_with_order: usize,
) {
    let listings = Arc::new(AtomicUsize::new(0));
    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let hits = Arc::clone(&nonce_hits);
        let listings = Arc::clone(&listings);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            loop {
                let n = match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = if req.contains("/api/v1/accountActiveOrders") {
                    if listings.fetch_add(1, Ordering::SeqCst) < listings_with_order {
                        r#"{"orders":[{"order_index":1001,"client_order_index":1,"market_index":1,"price":"95000","remaining_base_amount":"0.01","is_ask":false}]}"#
                    } else {
                        r#"{"orders":[]}"#
                    }
                } else if req.contains("/api/v1/nextNonce") {
                    hits.fetch_add(1, Ordering::SeqCst);
                    r#"{"code":200,"nonce":500}"#
                } else {
                    "{}"
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[tokio::test]
async fn kill_switch_cancel_all_resyncs_a_stale_nonce_instead_of_failing() {
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let nonce_hits = Arc::new(AtomicUsize::new(0));
    let rest = tokio::spawn(serve_lighter_rest(
        rest_listener,
        Arc::clone(&nonce_hits),
        1,
    ));

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("jsonapi/sendtxbatch") {
                let id = extract_json_str_field(&txt, "id").unwrap();
                ws.send(Message::Text(
                    format!(r#"{{"id":"{id}","code":200}}"#).into(),
                ))
                .await
                .unwrap();
            }
        }
    });

    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{ws_addr}"),
        Arc::clone(&signer),
        LighterConfig {
            rest_base_url: format!("http://{rest_addr}"),
            ..LighterConfig::default()
        },
    );
    gw.connect().await.unwrap();
    // e.g. a previous batch timed out or the WS reconnected: nonce state is unknown.
    gw.nonce_manager().mark_needs_refresh();

    gw.cancel_all(VenueId::Lighter, BTC).await.unwrap();
    assert_eq!(nonce_hits.load(Ordering::SeqCst), 1);
    assert_eq!(gw.nonce_manager().current(), Some(501));
    let cancels = signer.cancels.lock().clone();
    assert_eq!(cancels.len(), 1);
    assert_eq!((cancels[0].cancel_index, cancels[0].nonce), (1001, 500));

    drop(gw);
    ws_server.abort();
    rest.abort();
}

/// WS venue that greets, answers every `sendtxbatch` with code 200, and ignores everything else.
async fn accepting_ws_venue(listener: TcpListener) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
        .await
        .unwrap();
    while let Some(Ok(Message::Text(txt))) = ws.next().await {
        if txt.contains("jsonapi/sendtxbatch") {
            let id = extract_json_str_field(&txt, "id").unwrap();
            ws.send(Message::Text(
                format!(r#"{{"id":"{id}","code":200}}"#).into(),
            ))
            .await
            .unwrap();
        }
    }
}

/// Lighter REST whose FIRST `nextNonce` reply is held back by `first_nonce_delay` (a slow read
/// taken before the kill-switch cancels land); every reading is `500`. Active orders: order 1001
/// on the first listing, the market clear afterwards.
async fn serve_slow_first_nonce_rest(
    listener: TcpListener,
    nonce_hits: Arc<AtomicUsize>,
    first_nonce_delay: Duration,
) {
    let listings = Arc::new(AtomicUsize::new(0));
    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let hits = Arc::clone(&nonce_hits);
        let listings = Arc::clone(&listings);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            loop {
                let n = match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = if req.contains("/api/v1/accountActiveOrders") {
                    if listings.fetch_add(1, Ordering::SeqCst) == 0 {
                        r#"{"orders":[{"order_index":1001,"client_order_index":1,"market_index":1,"price":"95000","remaining_base_amount":"0.01","is_ask":false}]}"#
                    } else {
                        r#"{"orders":[]}"#
                    }
                } else if req.contains("/api/v1/nextNonce") {
                    if hits.fetch_add(1, Ordering::SeqCst) == 0 {
                        tokio::time::sleep(first_nonce_delay).await;
                    }
                    r#"{"code":200,"nonce":500}"#
                } else {
                    "{}"
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[tokio::test]
async fn a_stale_nonce_resync_racing_the_kill_switch_cancel_all_never_regresses_the_nonce() {
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let nonce_hits = Arc::new(AtomicUsize::new(0));
    let rest = tokio::spawn(serve_slow_first_nonce_rest(
        rest_listener,
        Arc::clone(&nonce_hits),
        Duration::from_millis(300),
    ));
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(accepting_ws_venue(ws_listener));

    let signer = Arc::new(RecordingSigner::default());
    let gw = Arc::new(gateway(
        format!("ws://{ws_addr}"),
        Arc::clone(&signer),
        LighterConfig {
            rest_base_url: format!("http://{rest_addr}"),
            ..LighterConfig::default()
        },
    ));
    gw.connect().await.unwrap();
    gw.nonce_manager().mark_needs_refresh();

    // The engine's periodic re-sync reads nextNonce first; its reply is slow.
    let resync = tokio::spawn({
        let gw = Arc::clone(&gw);
        async move { gw.reconcile_stale_nonces().await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while nonce_hits.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the re-sync never reached the venue");

    // A halt's cancel_all runs meanwhile and spends nonce 500 on its cancel.
    gw.cancel_all(VenueId::Lighter, BTC).await.unwrap();
    resync.await.unwrap().unwrap();

    let cancels = signer.cancels.lock().clone();
    assert_eq!(
        cancels.iter().map(|c| c.nonce).collect::<Vec<_>>(),
        vec![500]
    );
    assert_eq!(
        gw.nonce_manager().current(),
        Some(501),
        "the slow pre-cancel reading (500) must not overwrite the nonce the cancel committed"
    );

    ws_server.abort();
    rest.abort();
}

#[tokio::test]
async fn kill_switch_cancel_all_fails_while_the_venue_still_shows_active_orders() {
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let rest = tokio::spawn(serve_lighter_rest(
        rest_listener,
        Arc::new(AtomicUsize::new(0)),
        usize::MAX,
    ));
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(accepting_ws_venue(ws_listener));

    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{ws_addr}"),
        Arc::clone(&signer),
        LighterConfig {
            rest_base_url: format!("http://{rest_addr}"),
            ..LighterConfig::default()
        },
    );
    gw.connect().await.unwrap();

    // The batch was accepted, but the order is still active: the kill-switch must keep the
    // instrument pending (and retry) instead of treating the market as clear.
    let err = gw.cancel_all(VenueId::Lighter, BTC).await.unwrap_err();
    assert!(
        matches!(&err, GatewayError::Timeout(msg) if msg.contains("still active")),
        "{err:?}"
    );
    assert_eq!(signer.cancels.lock().len(), 1);

    drop(gw);
    ws_server.abort();
    rest.abort();
}

#[tokio::test]
async fn client_order_ids_outside_lighters_range_are_refused_before_signing() {
    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        "ws://127.0.0.1:9".into(),
        Arc::clone(&signer),
        LighterConfig::default(),
    );
    let tokens_before = gw.rate_limiter().available_tokens(1);
    for cid in [0, i64::MAX as u64 + 1, u64::MAX] {
        let res = gw.submit(&[intent(cid, TimeInForce::PostOnly)]).await;
        assert!(
            matches!(&res, Err(GatewayError::InvalidRequest(msg)) if msg.contains("client_order_index")),
            "cid {cid}: {res:?}"
        );
    }
    assert_eq!(signer.sign_calls.load(Ordering::SeqCst), 0);
    assert_eq!(gw.rate_limiter().available_tokens(1), tokens_before);
}

#[tokio::test]
async fn connect_fails_when_the_venue_closes_instead_of_greeting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.close(None).await.unwrap();
    });
    let gw = gateway(
        format!("ws://{addr}"),
        Arc::new(RecordingSigner::default()),
        LighterConfig::default(),
    );
    let res = gw.connect().await;
    assert!(
        matches!(&res, Err(GatewayError::Connection(msg)) if msg.contains("greeting")),
        "{res:?}"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn a_cancel_tx_failing_on_chain_keeps_the_order_live_and_cancellable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();
        let mut batches = 0;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("account_orders/1/7") {
                push_orders(
                    &mut ws,
                    "subscribed/account_orders",
                    &[order_json(90, 555, "open", "0", "0")],
                )
                .await;
            } else if txt.contains("jsonapi/sendtxbatch") {
                batches += 1;
                let id = extract_json_str_field(&txt, "id").unwrap();
                ws.send(Message::Text(
                    format!(r#"{{"id":"{id}","code":200}}"#).into(),
                ))
                .await
                .unwrap();
                if batches == 1 {
                    // The first cancel is accepted, then fails on-chain.
                    ws.send(Message::Text(
                        r#"{"type":"update/account_tx","txs":[{"hash":"0xcancel100","status":2,"executed_at":1700000001,"event_info":"{\"ae\":\"cancel failed\"}"}]}"#.into(),
                    ))
                    .await
                    .unwrap();
                }
            }
        }
    });

    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{addr}"),
        Arc::clone(&signer),
        LighterConfig::default(),
    );
    gw.connect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let cancel = CancelRequest {
        client_order_id: ClientOrderId(90),
        venue: VenueId::Lighter,
        symbol: BTC,
    };
    gw.cancel(std::slice::from_ref(&cancel)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let reports = gw.poll_reports().await.unwrap();
    assert!(
        !reports
            .iter()
            .any(|r| r.client_order_id == ClientOrderId(90) && r.status.is_terminal()),
        "a failed cancel must not report the resting order terminal: {reports:?}"
    );
    assert_eq!(gw.failed_cancel_txs(), 1);

    // The order is still known, so it can be cancelled again (after the nonce re-sync the
    // app error requires).
    gw.nonce_manager().sync_from_remote(101);
    gw.cancel(&[cancel]).await.unwrap();
    let cancels = signer.cancels.lock().clone();
    assert_eq!(cancels.len(), 2);
    assert_eq!(cancels[1].cancel_index, 555);

    drop(gw);
    server.abort();
}

/// Gateway with maker key 3 and a dedicated taker key 4 on account 7.
fn two_key_gateway(
    ws_url: String,
    rest_base_url: String,
    maker: Arc<RecordingSigner>,
    taker: Arc<RecordingSigner>,
) -> LighterExecutionGateway {
    let gw = LighterExecutionGateway::new(
        LighterConfig {
            ws_url,
            rest_base_url,
            account_index: 7,
            api_key_index: 3,
            taker_api_key_index: Some(4),
            ..LighterConfig::default()
        },
        maker,
        Some(taker),
        MonotonicClock::new(),
    )
    .unwrap();
    gw.register_market(
        BTC,
        LighterMarketMeta {
            market_index: 1,
            price_decimals: 2,
            size_decimals: 4,
        },
    );
    gw
}

fn signed_creates(signer: &RecordingSigner) -> Vec<(i64, TimeInForce, i64)> {
    signer
        .creates
        .lock()
        .iter()
        .map(|r| (r.client_order_index, r.tif, r.nonce))
        .collect()
}

#[tokio::test]
async fn ioc_orders_sign_with_the_taker_key_while_maker_orders_and_cancels_keep_their_own_nonces()
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("account_orders/1/7") {
                push_orders(
                    &mut ws,
                    "subscribed/account_orders",
                    &[order_json(90, 555, "open", "0", "0")],
                )
                .await;
            } else if txt.contains("jsonapi/sendtxbatch") {
                let id = extract_json_str_field(&txt, "id").unwrap();
                ws.send(Message::Text(
                    format!(r#"{{"id":"{id}","code":200}}"#).into(),
                ))
                .await
                .unwrap();
            }
        }
    });

    let maker = Arc::new(RecordingSigner::default());
    let taker = Arc::new(RecordingSigner::default());
    let gw = two_key_gateway(
        format!("ws://{addr}"),
        "http://127.0.0.1:9".into(),
        Arc::clone(&maker),
        Arc::clone(&taker),
    );
    gw.nonce_manager().sync_from_remote(100);
    let taker_nonce = gw.taker_nonce_manager().expect("taker key configured");
    taker_nonce.sync_from_remote(500);
    gw.connect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    gw.submit(&[intent(1, TimeInForce::PostOnly)]).await.unwrap();
    gw.submit(&[intent(2, TimeInForce::Ioc)]).await.unwrap();
    gw.submit(&[intent(3, TimeInForce::Ioc)]).await.unwrap();
    gw.cancel(&[CancelRequest {
        client_order_id: ClientOrderId(90),
        venue: VenueId::Lighter,
        symbol: BTC,
    }])
    .await
    .unwrap();

    assert_eq!(signed_creates(&maker), vec![(1, TimeInForce::PostOnly, 100)]);
    assert_eq!(
        signed_creates(&taker),
        vec![(2, TimeInForce::Ioc, 500), (3, TimeInForce::Ioc, 501)]
    );
    let maker_cancels: Vec<(i64, i64)> = maker
        .cancels
        .lock()
        .iter()
        .map(|c| (c.cancel_index, c.nonce))
        .collect();
    assert_eq!(maker_cancels, vec![(555, 101)], "cancels use the maker key");
    assert!(taker.cancels.lock().is_empty());
    assert_eq!(gw.nonce_manager().current(), Some(102));
    assert_eq!(taker_nonce.current(), Some(502));
    assert_eq!(gw.single_key_taker_orders(), 0);

    drop(gw);
    server.abort();
}

#[tokio::test]
async fn a_batch_mixing_taker_and_maker_orders_is_refused_before_signing() {
    let maker = Arc::new(RecordingSigner::default());
    let taker = Arc::new(RecordingSigner::default());
    let gw = two_key_gateway(
        "ws://127.0.0.1:9".into(),
        "http://127.0.0.1:9".into(),
        Arc::clone(&maker),
        Arc::clone(&taker),
    );
    gw.nonce_manager().sync_from_remote(100);
    gw.taker_nonce_manager().unwrap().sync_from_remote(500);

    let res = gw
        .submit(&[intent(1, TimeInForce::PostOnly), intent(2, TimeInForce::Ioc)])
        .await;
    assert!(
        matches!(&res, Err(GatewayError::InvalidRequest(msg)) if msg.contains("separate batches")),
        "{res:?}"
    );
    assert_eq!(maker.sign_calls.load(Ordering::SeqCst), 0);
    assert_eq!(taker.sign_calls.load(Ordering::SeqCst), 0);
    assert_eq!(gw.nonce_manager().current(), Some(100));
    assert_eq!(gw.taker_nonce_manager().unwrap().current(), Some(500));
}

#[tokio::test]
async fn without_a_taker_key_ioc_orders_use_the_maker_key_and_are_counted() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(accepting_ws_venue(listener));
    let signer = Arc::new(RecordingSigner::default());
    let gw = gateway(
        format!("ws://{addr}"),
        Arc::clone(&signer),
        LighterConfig::default(),
    );
    assert!(gw.taker_nonce_manager().is_none());
    gw.connect().await.unwrap();

    gw.submit(&[intent(5, TimeInForce::Ioc)]).await.unwrap();
    assert_eq!(signed_creates(&signer), vec![(5, TimeInForce::Ioc, 100)]);
    assert_eq!(gw.single_key_taker_orders(), 1);

    drop(gw);
    server.abort();
}

#[test]
fn a_taker_key_must_differ_from_the_maker_key_and_come_with_its_signer() {
    let signer = || -> Arc<dyn LighterSigner> { Arc::new(RecordingSigner::default()) };
    let cfg = |taker_api_key_index| LighterConfig {
        api_key_index: 3,
        taker_api_key_index,
        ..LighterConfig::default()
    };
    let shared = LighterExecutionGateway::new(
        cfg(Some(3)),
        signer(),
        Some(signer()),
        MonotonicClock::new(),
    );
    assert!(matches!(shared, Err(GatewayError::InvalidRequest(_))));
    let unsigned = LighterExecutionGateway::new(cfg(Some(4)), signer(), None, MonotonicClock::new());
    assert!(matches!(unsigned, Err(GatewayError::InvalidRequest(_))));
    let unindexed =
        LighterExecutionGateway::new(cfg(None), signer(), Some(signer()), MonotonicClock::new());
    assert!(matches!(unindexed, Err(GatewayError::InvalidRequest(_))));
}

/// Keep-alive HTTP/1.1 server answering every request with `respond(request_text)` and
/// recording each request line.
async fn serve_rest_with(
    listener: TcpListener,
    requests: Arc<Mutex<Vec<String>>>,
    respond: fn(&str) -> String,
) {
    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let requests = Arc::clone(&requests);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            loop {
                let n = match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                requests
                    .lock()
                    .push(req.lines().next().unwrap_or_default().to_string());
                let body = respond(&req);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[tokio::test]
async fn stale_nonces_resync_per_api_key_from_the_venue() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let rest = tokio::spawn(serve_rest_with(listener, Arc::clone(&requests), |req| {
        if req.contains("api_key_index=4") {
            r#"{"code":200,"nonce":500}"#.to_string()
        } else {
            r#"{"code":200,"nonce":100}"#.to_string()
        }
    }));
    let gw = two_key_gateway(
        "ws://127.0.0.1:9".into(),
        format!("http://{addr}"),
        Arc::new(RecordingSigner::default()),
        Arc::new(RecordingSigner::default()),
    );
    let taker_nonce = gw.taker_nonce_manager().unwrap();
    assert!(gw.nonce_manager().needs_refresh() && taker_nonce.needs_refresh());

    assert_eq!(gw.reconcile_stale_nonces().await.unwrap(), 2);
    assert_eq!(gw.nonce_manager().current(), Some(100));
    assert_eq!(taker_nonce.current(), Some(500));

    // Only the key whose nonce went stale is re-synced.
    taker_nonce.mark_needs_refresh();
    assert_eq!(gw.reconcile_stale_nonces().await.unwrap(), 1);
    assert!(!taker_nonce.needs_refresh());
    let reqs = requests.lock().clone();
    let count = |key: &str| reqs.iter().filter(|r| r.contains(key)).count();
    assert_eq!(count("api_key_index=3"), 1, "{reqs:?}");
    assert_eq!(count("api_key_index=4"), 2, "{reqs:?}");

    rest.abort();
}

#[tokio::test]
async fn account_equity_is_the_venues_total_asset_value_and_a_missing_value_fails_loudly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let rest = tokio::spawn(serve_rest_with(listener, Arc::clone(&requests), |req| {
        if req.contains("value=7") {
            r#"{"code":200,"total":1,"accounts":[{"index":7,"collateral":"560.000000","total_asset_value":"571.887716","positions":[]}]}"#.to_string()
        } else {
            r#"{"code":200,"total":1,"accounts":[{"index":8,"collateral":"10.0","positions":[]}]}"#.to_string()
        }
    }));
    let equity_of = |account_index| {
        LighterExecutionGateway::new(
            LighterConfig {
                rest_base_url: format!("http://{addr}"),
                account_index,
                ..LighterConfig::default()
            },
            Arc::new(RecordingSigner::default()),
            None,
            MonotonicClock::new(),
        )
        .unwrap()
    };

    let equity = equity_of(7).fetch_account_equity_e8().await.unwrap();
    assert_eq!(equity, 57_188_771_600, "571.887716 USDC at 1e-8");
    let missing = equity_of(8).fetch_account_equity_e8().await;
    assert!(
        matches!(&missing, Err(GatewayError::Internal(msg)) if msg.contains("total_asset_value")),
        "{missing:?}"
    );

    rest.abort();
}

#[tokio::test]
async fn market_ids_above_u8_decode_from_the_live_catalog_shape() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let rest = tokio::spawn(serve_rest_with(listener, Arc::new(Mutex::new(Vec::new())), |_| {
        r#"{"code":200,"order_book_details":[{"symbol":"ETH","market_id":0,"market_type":"perp","price_decimals":2,"size_decimals":4},{"symbol":"NET","market_id":14793,"market_type":"perp","price_decimals":2,"size_decimals":4}],"spot_order_book_details":[{"symbol":"ETH/USDC","market_id":2048,"market_type":"spot","price_decimals":2,"size_decimals":4}]}"#.to_string()
    }));
    let gw = gateway(
        "ws://127.0.0.1:9".into(),
        Arc::new(RecordingSigner::default()),
        LighterConfig {
            rest_base_url: format!("http://{addr}"),
            ..LighterConfig::default()
        },
    );

    let markets = gw.fetch_market_details().await.unwrap();
    let net = markets
        .iter()
        .find(|(symbol, _)| symbol == "NET")
        .map(|(_, meta)| meta.market_index);
    assert_eq!(net, Some(14_793));

    rest.abort();
}
