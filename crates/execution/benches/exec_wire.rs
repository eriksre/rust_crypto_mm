//! Wire encoding and decoding on the live gateways' order path: what each submit pays to build
//! its signed message, and what each private-WS push costs to decode.

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{Price, Qty, SCALE, Side, SymbolId};
use mm_execution::gate::{GateWsCancelResult, GateWsUserTrade};
use mm_execution::lighter::{LighterWsFrame, LighterWsOrder, lighter_order_to_report};
use mm_execution::{
    GateCredentials, GateOrderParam, GateWsIncomingFrame, LIGHTER_TX_TYPE_CANCEL_ORDER,
    LIGHTER_TX_TYPE_CREATE_ORDER, LighterAccountTx, SignedLighterTx, base_qty_to_gate_contracts,
    build_gate_cancel_ids_payload, build_gate_order_batch_payload, build_sendtxbatch_msg,
    format_gate_client_order_id, parse_account_tx_outcome, scale_price_from_e8, scale_size_from_e8,
    validate_gate_ws_response,
};

const GATE_PLACE_REPLY: &str = r#"{"request_id":"place-42","header":{"status":"200","channel":"futures.order_batch_place"},"data":{"result":[{"succeeded":true,"id":58123001,"text":"t-1765000000000001","status":"open","finish_as":"_new","left":-10,"size":-10}]}}"#;
const GATE_USERTRADES_PUSH: &str = r#"{"channel":"futures.usertrades","event":"update","result":[{"order_id":"58123001","text":"t-1765000000000001","contract":"BTC_USDT","size":-10,"price":"96000.5","fee":"0.0048","role":"maker","create_time_ms":1796826475151}]}"#;
const GATE_CANCEL_REPLY: &str =
    r#"[{"id":"t-1765000000000001","succeeded":true},{"id":58123002,"succeeded":true}]"#;
const LIGHTER_ACCOUNT_ORDERS_PUSH: &str = r#"{"channel":"account_orders:1","type":"update/account_orders","account":7,"nonce":1,"orders":{"1":[{"order_index":281474976710657,"client_order_index":1765000000000001,"market_index":1,"initial_base_amount":"0.50","filled_base_amount":"0.20","filled_quote_amount":"19200.10","is_ask":false,"status":"open","price":"96000.5"}]}}"#;

fn bench_gate(c: &mut Criterion) {
    let mut group = c.benchmark_group("gate_wire");
    let credentials = GateCredentials::new(
        "bench-key-0123456789".into(),
        "bench-secret-0123456789abcdef".into(),
        Some("424242".into()),
    )
    .expect("valid bench credentials");

    group.bench_function("order_batch_place_build_and_sign_2_orders", |b| {
        b.iter(|| {
            let orders: Vec<GateOrderParam> = [(1, Side::Bid, 95_999), (2, Side::Ask, 96_001)]
                .into_iter()
                .map(|(cid, side, px)| GateOrderParam {
                    contract: "BTC_USDT".into(),
                    size: base_qty_to_gate_contracts(
                        Qty::from_raw(SCALE / 1_000),
                        side,
                        SCALE / 10_000,
                    )
                    .expect("bench qty fits"),
                    price: Price::from_raw(px * SCALE).to_string(),
                    tif: "poc".into(),
                    text: format_gate_client_order_id(mm_core::ClientOrderId(
                        1_765_000_000_000_000 + cid,
                    ))
                    .expect("bench id fits"),
                    reduce_only: false,
                })
                .collect();
            black_box(build_gate_order_batch_payload(
                &credentials,
                "place-42".into(),
                black_box(&orders),
                1_796_826_475,
            ))
        });
    });

    group.bench_function("cancel_ids_build_and_sign_2_orders", |b| {
        let ids = [
            "t-1765000000000001".to_string(),
            "t-1765000000000002".to_string(),
        ];
        b.iter(|| {
            black_box(build_gate_cancel_ids_payload(
                &credentials,
                "cancel-43".into(),
                black_box(&ids),
                1_796_826_475,
            ))
        });
    });

    group.bench_function("place_reply_decode_and_validate", |b| {
        b.iter(|| {
            let frame: GateWsIncomingFrame =
                serde_json::from_str(black_box(GATE_PLACE_REPLY)).expect("valid reply");
            black_box(validate_gate_ws_response(&frame))
        });
    });

    group.bench_function("usertrades_push_decode", |b| {
        b.iter(|| {
            let frame: GateWsIncomingFrame =
                serde_json::from_str(black_box(GATE_USERTRADES_PUSH)).expect("valid push");
            let raw = frame.result.as_deref().expect("push carries a result");
            let trades: Vec<GateWsUserTrade> =
                serde_json::from_str(raw.get()).expect("valid trades");
            black_box(trades)
        });
    });

    group.bench_function("cancel_reply_results_decode", |b| {
        b.iter(|| {
            let results: Vec<GateWsCancelResult> =
                serde_json::from_str(black_box(GATE_CANCEL_REPLY)).expect("valid results");
            black_box(results)
        });
    });

    group.finish();
}

fn bench_lighter(c: &mut Criterion) {
    let mut group = c.benchmark_group("lighter_wire");

    group.bench_function("sendtxbatch_build_and_encode_2_txs", |b| {
        let txs = [
            SignedLighterTx {
                tx_type: LIGHTER_TX_TYPE_CREATE_ORDER,
                tx_info: r#"{"AccountIndex":7,"OrderBookIndex":1,"ClientOrderIndex":1765000000000001,"BaseAmount":5000,"Price":9600050,"IsAsk":0,"Type":0,"TimeInForce":2,"Nonce":101,"Sig":"0xaaaa"}"#.into(),
                tx_hash: "0x111".into(),
            },
            SignedLighterTx {
                tx_type: LIGHTER_TX_TYPE_CANCEL_ORDER,
                tx_info: r#"{"AccountIndex":7,"MarketIndex":1,"Index":1765000000000000,"Nonce":102,"Sig":"0xbbbb"}"#.into(),
                tx_hash: "0x222".into(),
            },
        ];
        b.iter(|| {
            let msg = build_sendtxbatch_msg("txb-42".into(), black_box(&txs)).expect("valid batch");
            black_box(serde_json::to_string(&msg))
        });
    });

    group.bench_function("order_scaling", |b| {
        b.iter(|| {
            black_box((
                scale_price_from_e8(black_box(Price::from_raw(96_000 * SCALE + SCALE / 2)), 2),
                scale_size_from_e8(black_box(Qty::from_raw(SCALE / 200)), 4),
            ))
        });
    });

    group.bench_function("account_orders_push_decode_to_report", |b| {
        b.iter(|| {
            let frame: LighterWsFrame =
                serde_json::from_str(black_box(LIGHTER_ACCOUNT_ORDERS_PUSH)).expect("valid push");
            let raw = frame.orders.as_deref().expect("push carries orders");
            let by_market: std::collections::HashMap<&str, Vec<LighterWsOrder>> =
                serde_json::from_str(raw.get()).expect("valid orders");
            let reports: Vec<_> = by_market
                .values()
                .flatten()
                .map(|order| lighter_order_to_report(order, SymbolId(0), 1_796_826_475_151_000_000))
                .collect();
            black_box(reports)
        });
    });

    group.bench_function("account_tx_outcome", |b| {
        let tx = LighterAccountTx {
            hash: Some("0x111".into()),
            status: Some(2),
            executed_at: Some(1_796_826_475),
            event_info: Some(r#"{"mo":{"i":281474976710657,"u":1765000000000001}}"#.into()),
        };
        b.iter(|| black_box(parse_account_tx_outcome(black_box(&tx))));
    });

    group.finish();
}

criterion_group!(benches, bench_gate, bench_lighter);
criterion_main!(benches);
