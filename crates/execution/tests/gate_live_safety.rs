//! `GateExecutionGateway` live-safety promises, driven against a local WS server:
//! - partial `futures.usertrades` fills report `PartiallyFilled` with cumulative qty/VWAP/fees and
//!   only the trade completing the submitted size reports `Filled`;
//! - the trade size sign decides the fill side;
//! - an unparseable fee is counted and blocks new orders instead of silently becoming `0`;
//! - the private WS reconnects after the venue drops it;
//! - the default REST host is the futures-dedicated `fx-api.gateio.ws`;
//! - orders the venue finishes (IOC remainder killed in the placement reply, venue-side cancel on
//!   `futures.orders`) get terminal reports, so the risk guard releases their exposure;
//! - a cancel only succeeds when the venue confirms every order;
//! - no order is sent on a socket before its login and subscriptions completed;
//! - account equity is the signed futures account's `total + unrealised_pnl`, never a silent `0`.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{
    CancelRequest, ClientOrderId, ExecutionGateway, Fill, GatewayError, MonotonicClock,
    OrderIntent, OrderStatus, Price, Qty, SCALE, Side, SymbolRegistry, TimeInForce, VenueId,
};
use mm_execution::{
    GATE_DEFAULT_REST_BASE, GateConfig, GateCredentials, GateExecutionGateway, RiskGuardedGateway,
};
use mm_risk::{HaltPolicy, HardRiskGuard, RiskLimits};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, accept_async};

fn extract_json_str_field(json: &str, key: &str) -> Option<String> {
    let needle = format!(r#""{key}":""#);
    let start = json.find(&needle)? + needle.len();
    let end = json[start..].find('"')?;
    Some(json[start..start + end].to_string())
}

async fn reply_ok(ws: &mut WebSocketStream<TcpStream>, txt: &str, result: &str) {
    let req_id = extract_json_str_field(txt, "req_id").unwrap();
    ws.send(Message::Text(
        format!(
            r#"{{"request_id":"{req_id}","header":{{"status":"200"}},"data":{{"result":{result}}}}}"#
        )
        .into(),
    ))
    .await
    .unwrap();
}

async fn push_trade(
    ws: &mut WebSocketStream<TcpStream>,
    cid: u64,
    size: i64,
    price: &str,
    fee: &str,
) {
    ws.send(Message::Text(
        format!(
            r#"{{"channel":"futures.usertrades","event":"update","result":[{{"order_id":"9001","text":"t-{cid}","contract":"BTC_USDT","size":{size},"price":"{price}","fee":"{fee}","role":"maker","create_time_ms":1700000000000}}]}}"#
        )
        .into(),
    ))
    .await
    .unwrap();
}

fn order(cid: u64, side: Side, qty_e8: i64) -> OrderIntent {
    order_tif(cid, side, qty_e8, TimeInForce::PostOnly)
}

fn order_tif(cid: u64, side: Side, qty_e8: i64, tif: TimeInForce) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::GateFutures,
        symbol: SymbolRegistry::with_defaults().get("BTC-USDT").unwrap(),
        side,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(qty_e8),
        tif,
        reduce_only: false,
        created_mono_ns: 1,
    }
}

fn gateway(addr: std::net::SocketAddr) -> GateExecutionGateway {
    let cfg = GateConfig {
        ws_url: format!("ws://{addr}"),
        reconnect_base_delay: Duration::from_millis(10),
        reconnect_max_delay: Duration::from_millis(50),
        ..GateConfig::default()
    };
    let creds = GateCredentials::new("k".into(), "s".into(), None).unwrap();
    let symbols = SymbolRegistry::with_defaults();
    let btc = symbols.get("BTC-USDT").unwrap();
    let gw = GateExecutionGateway::new(cfg, creds, symbols, MonotonicClock::new()).unwrap();
    gw.register_contract_meta(btc, SCALE / 1000); // 0.001 BTC per contract
    gw
}

#[test]
fn default_rest_host_is_the_futures_dedicated_fx_api() {
    assert_eq!(GATE_DEFAULT_REST_BASE, "https://fx-api.gateio.ws");
    assert_eq!(
        GateConfig::default().rest_base_url,
        "https://fx-api.gateio.ws"
    );
}

#[tokio::test]
async fn partial_fills_accumulate_signed_sides_and_bad_fees_block_new_orders() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut batches = 0;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
            } else if txt.contains("futures.order_batch_place") {
                batches += 1;
                if batches == 1 {
                    // Bid 0.01 BTC = 10 contracts: fills 4 then 6 contracts.
                    reply_ok(
                        &mut ws,
                        &txt,
                        r#"[{"id":9001,"text":"t-50","succeeded":true}]"#,
                    )
                    .await;
                    push_trade(&mut ws, 50, 4, "95000", "0.0019").await;
                    push_trade(&mut ws, 50, 6, "94990", "0.00285").await;
                } else {
                    // Ask 0.005 BTC = 5 contracts: one sell trade with a garbage fee.
                    reply_ok(
                        &mut ws,
                        &txt,
                        r#"[{"id":9002,"text":"t-51","succeeded":true}]"#,
                    )
                    .await;
                    push_trade(&mut ws, 51, -2, "95010", "n/a").await;
                }
            }
        }
    });

    let gw = gateway(addr);
    gw.connect().await.unwrap();
    gw.submit(&[order(50, Side::Bid, SCALE / 100)])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let reports = gw.poll_reports().await.unwrap();
    let fills: Vec<_> = reports
        .iter()
        .filter(|r| r.filled_qty.is_positive())
        .collect();
    assert_eq!(fills.len(), 2, "{reports:?}");
    assert_eq!(fills[0].status, OrderStatus::PartiallyFilled);
    assert_eq!(fills[0].filled_qty, Qty::from_raw(4 * SCALE / 1000));
    assert_eq!(fills[1].status, OrderStatus::Filled);
    assert_eq!(fills[1].filled_qty, Qty::from_raw(SCALE / 100));
    // VWAP = (4 x 95000 + 6 x 94990) / 10 = 94994; fees are cumulative.
    assert_eq!(
        fills[1].avg_fill_price,
        Some(Price::from_raw(94_994 * SCALE))
    );
    assert_eq!(fills[1].fee_e8, 475_000); // 0.0019 + 0.00285 USDT

    let venue_fills = gw.poll_fills();
    assert_eq!(venue_fills.len(), 2);
    assert!(
        venue_fills
            .iter()
            .all(|f| f.side == Side::Bid && f.is_maker)
    );
    assert_eq!(venue_fills[1].qty, Qty::from_raw(6 * SCALE / 1000));
    assert_eq!(venue_fills[1].price, Price::from_raw(94_990 * SCALE));

    // Sell order: negative trade size -> Ask fill; the garbage fee is counted, never coerced quietly.
    gw.submit(&[order(51, Side::Ask, SCALE / 200)])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reports = gw.poll_reports().await.unwrap();
    let sell = reports
        .iter()
        .find(|r| r.client_order_id == ClientOrderId(51) && r.filled_qty.is_positive())
        .expect("sell trade must still update the position");
    assert_eq!(sell.status, OrderStatus::PartiallyFilled);
    assert_eq!(sell.filled_qty, Qty::from_raw(2 * SCALE / 1000));
    let sell_fill = gw.poll_fills();
    assert_eq!(sell_fill.len(), 1);
    assert_eq!(sell_fill[0].side, Side::Ask);
    assert_eq!(gw.fee_parse_errors(), 1);

    let blocked = gw.submit(&[order(52, Side::Bid, SCALE / 100)]).await;
    assert!(
        matches!(&blocked, Err(GatewayError::Rejected(msg)) if msg.contains("fee accounting degraded")),
        "{blocked:?}"
    );
    // Once the queued reports are delivered, the degraded fee accounting surfaces as an
    // `Internal` error on every poll (a risk wrapper halts on it) instead of staying silent.
    let degraded = gw.poll_reports().await;
    assert!(
        matches!(&degraded, Err(GatewayError::Internal(msg)) if msg.contains("fee accounting degraded")),
        "{degraded:?}"
    );

    drop(gw);
    server.abort();
}

/// Drains venue fills until `n` arrived (fills and reports are queued by the same trade).
async fn await_fills(gw: &GateExecutionGateway, n: usize) -> Vec<Fill> {
    let mut got = Vec::new();
    for _ in 0..200 {
        got.extend(gw.poll_fills());
        if got.len() >= n {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("expected {n} fill(s) within 2s, got {got:?}");
}

#[tokio::test]
async fn degraded_fee_accounting_fails_every_poll_after_the_bad_fee_trade_was_delivered() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (more_trades_tx, more_trades_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut more_trades_rx = Some(more_trades_rx);
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
            } else if txt.contains("futures.order_batch_place") {
                // Ask 0.005 BTC = 5 contracts: 2 fill with a garbage fee, later 3 with a valid one.
                reply_ok(
                    &mut ws,
                    &txt,
                    r#"[{"id":9003,"text":"t-60","succeeded":true}]"#,
                )
                .await;
                push_trade(&mut ws, 60, -2, "95010", "n/a").await;
                if let Some(rx) = more_trades_rx.take() {
                    rx.await.unwrap();
                }
                push_trade(&mut ws, 60, -3, "95010", "0.0014").await;
            }
        }
    });

    let gw = gateway(addr);
    gw.connect().await.unwrap();
    gw.submit(&[order(60, Side::Ask, SCALE / 200)])
        .await
        .unwrap();
    await_fills(&gw, 1).await;
    assert_eq!(gw.fee_parse_errors(), 1);

    // The poll right after the bad-fee trade still delivers its position update.
    let reports = gw.poll_reports().await.unwrap();
    assert!(
        reports
            .iter()
            .any(|r| r.client_order_id == ClientOrderId(60)
                && r.filled_qty == Qty::from_raw(2 * SCALE / 1000)),
        "{reports:?}"
    );

    // New reports queue up afterwards; the degraded fee accounting must still fail every poll
    // instead of handing them out as if the fees were trustworthy.
    more_trades_tx.send(()).unwrap();
    await_fills(&gw, 1).await;
    for _ in 0..2 {
        let degraded = gw.poll_reports().await;
        assert!(
            matches!(&degraded, Err(GatewayError::Internal(msg)) if msg.contains("fee accounting degraded")),
            "{degraded:?}"
        );
    }

    drop(gw);
    server.abort();
}

#[tokio::test]
async fn private_ws_reconnects_and_resubscribes_after_the_venue_drops_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // Connection 1: login, then the venue drops the socket.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
            } else if txt.contains("futures.usertrades") {
                break;
            }
        }
        drop(ws);

        // Connection 2: login + resubscribe + an order round-trip.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut resubscribed = false;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
            } else if txt.contains("futures.usertrades") {
                resubscribed = true;
            } else if txt.contains("futures.order_batch_place") {
                reply_ok(
                    &mut ws,
                    &txt,
                    r#"[{"id":7,"text":"t-60","succeeded":true}]"#,
                )
                .await;
            }
        }
        resubscribed
    });

    let gw = gateway(addr);
    gw.connect().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while gw.ws_reconnects() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "gateway never reconnected"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let acks = gw
        .submit(&[order(60, Side::Bid, SCALE / 100)])
        .await
        .unwrap();
    assert_eq!(acks[0].exchange_order_id.as_ref().unwrap().0, "7");

    drop(gw);
    let resubscribed = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server should observe the gateway closing")
        .unwrap();
    assert!(
        resubscribed,
        "reconnected socket must resubscribe futures.usertrades"
    );
}

fn guard_limits() -> RiskLimits {
    RiskLimits {
        max_order_notional_e8: 2_000 * SCALE as i128,
        max_symbol_position_notional_e8: 5_000 * SCALE as i128,
        max_portfolio_gross_notional_e8: 10_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 10_000 * SCALE as i128,
        max_daily_loss_e8: 35 * SCALE,
        max_orders_per_window: 100,
        rate_window_ns: 1_000_000_000,
        max_price_deviation_bps: 100,
        max_market_data_age_ns: 60_000_000_000,
        heartbeat_timeout_ns: 60_000_000_000,
        halt_policy: HaltPolicy::RejectAll,
    }
}

#[tokio::test]
async fn venue_finished_orders_release_reserved_exposure_in_the_risk_guard() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (push_tx, mut push_rx) = tokio::sync::mpsc::channel::<String>(4);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut saw_orders_subscribe = false;
        let mut batches = 0;
        loop {
            tokio::select! {
                frame = ws.next() => {
                    let Some(Ok(Message::Text(txt))) = frame else { break };
                    if txt.contains("futures.login") {
                        reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
                    } else if txt.contains(r#""channel":"futures.orders""#) {
                        saw_orders_subscribe = true;
                    } else if txt.contains("futures.order_batch_place") {
                        batches += 1;
                        let result = match batches {
                            // IOC killed by the venue with nothing filled.
                            1 => r#"[{"id":9201,"text":"t-70","succeeded":true,"status":"finished","size":10,"left":10,"finish_as":"ioc"}]"#,
                            // IOC filled 4 of 10, remainder killed.
                            2 => r#"[{"id":9202,"text":"t-71","succeeded":true,"status":"finished","size":10,"left":6,"finish_as":"ioc"}]"#,
                            // Resting maker order.
                            _ => r#"[{"id":9203,"text":"t-72","succeeded":true,"status":"open","size":10,"left":10}]"#,
                        };
                        reply_ok(&mut ws, &txt, result).await;
                        if batches == 2 {
                            push_trade(&mut ws, 71, 4, "95000", "0.0019").await;
                        }
                    }
                }
                Some(frame) = push_rx.recv() => {
                    ws.send(Message::Text(frame.into())).await.unwrap();
                }
            }
        }
        saw_orders_subscribe
    });

    let gw = gateway(addr);
    gw.connect().await.unwrap();
    let btc = SymbolRegistry::with_defaults().get("BTC-USDT").unwrap();
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(guard_limits()).unwrap()));
    let guarded = RiskGuardedGateway::new(gw, Arc::clone(&guard), MonotonicClock::new());
    guarded.update_reference_mid(VenueId::GateFutures, btc, Price::from_raw(95_000 * SCALE));

    // 1. IOC finished in the placement reply with nothing filled: terminal at once.
    guarded
        .submit(&[order_tif(70, Side::Bid, SCALE / 100, TimeInForce::Ioc)])
        .await
        .unwrap();
    let reports = guarded.poll_reports().await.unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0].status, OrderStatus::Canceled);
    assert!(guard.lock().open_order(ClientOrderId(70)).is_none());

    // 2. IOC partially filled: the terminal report carries the partial fill into the position.
    guarded
        .submit(&[order_tif(71, Side::Bid, SCALE / 100, TimeInForce::Ioc)])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reports = guarded.poll_reports().await.unwrap();
    let terminal = reports
        .iter()
        .find(|r| r.status.is_terminal())
        .expect("partially filled IOC must end with a terminal report");
    assert_eq!(terminal.status, OrderStatus::Canceled);
    assert_eq!(terminal.filled_qty, Qty::from_raw(4 * SCALE / 1000));
    assert!(guard.lock().open_order(ClientOrderId(71)).is_none());
    assert_eq!(
        guard
            .lock()
            .ledger()
            .position(VenueId::GateFutures, btc)
            .unwrap()
            .qty_e8,
        (4 * SCALE / 1000) as i128
    );

    // 3. A resting order the venue later cancels on its own (STP, liquidation, maintenance).
    guarded
        .submit(&[order(72, Side::Bid, SCALE / 100)])
        .await
        .unwrap();
    assert!(guard.lock().open_order(ClientOrderId(72)).is_some());
    push_tx
        .send(r#"{"channel":"futures.orders","event":"update","result":[{"id":9203,"text":"t-72","contract":"BTC_USDT","status":"finished","size":10,"left":10,"finish_as":"cancelled"}]}"#.to_string())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reports = guarded.poll_reports().await.unwrap();
    assert!(
        reports
            .iter()
            .any(|r| r.client_order_id == ClientOrderId(72) && r.status == OrderStatus::Canceled),
        "{reports:?}"
    );
    assert!(guard.lock().open_order(ClientOrderId(72)).is_none());
    assert_eq!(guard.lock().open_order_count(), 0);

    drop(guarded);
    let saw_orders_subscribe = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert!(
        saw_orders_subscribe,
        "gateway must subscribe futures.orders"
    );
}

#[tokio::test]
async fn cancel_succeeds_only_when_the_venue_confirms_every_order() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut cancels = 0;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
            } else if txt.contains("futures.order_cancel_ids") {
                cancels += 1;
                let result = if cancels == 1 {
                    r#"[{"id":"t-80","succeeded":true},{"id":"t-81","succeeded":false,"message":"ORDER_NOT_FOUND"}]"#
                } else {
                    r#"[{"id":"t-80","succeeded":true},{"id":"t-81","succeeded":true}]"#
                };
                reply_ok(&mut ws, &txt, result).await;
            }
        }
    });

    let gw = gateway(addr);
    gw.connect().await.unwrap();
    let btc = SymbolRegistry::with_defaults().get("BTC-USDT").unwrap();
    let cancels = [80, 81].map(|cid| CancelRequest {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::GateFutures,
        symbol: btc,
    });

    // A transport-level 200 is not a cancel: one unconfirmed order fails the call.
    let partial = gw.cancel(&cancels).await;
    assert!(
        matches!(&partial, Err(GatewayError::Rejected(msg)) if msg.contains("t-81") && msg.contains("ORDER_NOT_FOUND")),
        "{partial:?}"
    );
    gw.cancel(&cancels).await.unwrap();

    drop(gw);
    server.abort();
}

#[tokio::test]
async fn no_order_is_sent_before_login_and_subscriptions_complete() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut logged_in = false;
        let mut orders_before_login = 0;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                // A slow login: the gateway must not use the socket meanwhile.
                tokio::time::sleep(Duration::from_millis(300)).await;
                reply_ok(&mut ws, &txt, r#"{"uid":"424242"}"#).await;
                logged_in = true;
            } else if txt.contains("futures.order_batch_place") && !logged_in {
                orders_before_login += 1;
            }
        }
        orders_before_login
    });

    let gw = Arc::new(gateway(addr));
    let connecting = tokio::spawn({
        let gw = Arc::clone(&gw);
        async move { gw.connect().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let early = gw.submit(&[order(90, Side::Bid, SCALE / 100)]).await;
    assert!(
        matches!(&early, Err(GatewayError::Connection(_))),
        "a submit during login must fail as not connected, got {early:?}"
    );
    connecting.await.unwrap().unwrap();

    drop(gw);
    let orders_before_login = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(orders_before_login, 0);
}

/// One-request HTTP/1.1 server: returns the request text and answers with `body`.
async fn serve_one_rest_reply(listener: TcpListener, body: &'static str) -> String {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut buf = vec![0u8; 8192];
    let n = sock.read(&mut buf).await.unwrap();
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(resp.as_bytes()).await.unwrap();
    String::from_utf8_lossy(&buf[..n]).to_string()
}

fn rest_gateway(addr: std::net::SocketAddr) -> GateExecutionGateway {
    let cfg = GateConfig {
        rest_base_url: format!("http://{addr}"),
        max_idempotent_retries: 0,
        ..GateConfig::default()
    };
    let creds = GateCredentials::new("k".into(), "s".into(), None).unwrap();
    GateExecutionGateway::new(cfg, creds, SymbolRegistry::with_defaults(), MonotonicClock::new())
        .unwrap()
}

#[tokio::test]
async fn account_equity_is_total_plus_unrealised_pnl_and_bad_values_fail_loudly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_one_rest_reply(
        listener,
        r#"{"total":"100.5","unrealised_pnl":"-3.25","position_margin":"10","order_margin":"0","available":"90.5","currency":"USDT"}"#,
    ));
    let equity = rest_gateway(addr).fetch_account_equity_e8().await.unwrap();
    assert_eq!(equity, 9_725_000_000, "100.5 - 3.25 USDT at 1e-8");
    let request = server.await.unwrap();
    assert!(request.starts_with("GET /api/v4/futures/usdt/accounts"), "{request}");
    assert!(request.to_ascii_lowercase().contains("\r\nsign: "), "request must be signed");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_one_rest_reply(
        listener,
        r#"{"total":"100.5","unrealised_pnl":"","currency":"USDT"}"#,
    ));
    let bad = rest_gateway(addr).fetch_account_equity_e8().await;
    assert!(
        matches!(&bad, Err(GatewayError::Internal(msg)) if msg.contains("unrealised_pnl")),
        "{bad:?}"
    );
    server.await.unwrap();
}
