//! `GateExecutionGateway` live-safety promises, driven against a local WS server:
//! - partial `futures.usertrades` fills report `PartiallyFilled` with cumulative qty/VWAP/fees and
//!   only the trade completing the submitted size reports `Filled`;
//! - the trade size sign decides the fill side;
//! - an unparseable fee is counted and blocks new orders instead of silently becoming `0`;
//! - the private WS reconnects after the venue drops it;
//! - the default REST host is the futures-dedicated `fx-api.gateio.ws`.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{
    ClientOrderId, ExecutionGateway, GatewayError, MonotonicClock, OrderIntent, OrderStatus, Price,
    Qty, SCALE, Side, SymbolRegistry, TimeInForce, VenueId,
};
use mm_execution::{GATE_DEFAULT_REST_BASE, GateConfig, GateCredentials, GateExecutionGateway};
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
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::GateFutures,
        symbol: SymbolRegistry::with_defaults().get("BTC-USDT").unwrap(),
        side,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(qty_e8),
        tif: TimeInForce::PostOnly,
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
