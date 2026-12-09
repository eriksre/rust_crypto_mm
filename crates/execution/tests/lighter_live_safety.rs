//! `LighterExecutionGateway` live-safety promises, driven against a local WS server:
//! - `account_orders` updates become cumulative fill/status reports (once per change) and teach
//!   the gateway the exchange `order_index` needed to cancel;
//! - FOK is refused instead of being downgraded to IOC;
//! - cancelling an order whose `order_index` is unknown fails loudly instead of guessing;
//! - private subscriptions are renewed with a fresh auth token and the WS reconnects after drops;
//! - the kill-switch `cancel_all` re-syncs a stale nonce instead of failing, and only reports
//!   success once the venue shows the market clear;
//! - client order ids outside Lighter's positive-i64 range are refused before signing;
//! - a venue that closes instead of greeting fails the connect;
//! - a cancel tx that fails on-chain never reports its (still resting) order as terminal.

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
    cancels: Mutex<Vec<LighterCancelOrderSignReq>>,
}

#[async_trait]
impl LighterSigner for RecordingSigner {
    async fn sign_create_order(
        &self,
        req: LighterCreateOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        self.sign_calls.fetch_add(1, Ordering::SeqCst);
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
