//! `mm probe exec-model --auth-probe` against a local, stateful Gate.io futures double (REST v4 +
//! WS order API). No real venue is contacted and no real order is placed.
//!
//! Promises under test:
//! (a) no order is sent when the BBO is stale, crossed, or one-sided, or the distance is below
//!     the 15% floor; every order that is sent is post-only and >= 15% beyond the touch;
//! (b) single vs batch vs amend round trips, intra-batch matching-engine spread, gateway
//!     processing time and per-order rate-limit cost are measured as the venue produced them;
//! (c) every resting probe order is cancelled even when a batch reply is lost mid-run or the
//!     run is interrupted, and a cleanup that cannot verify an empty book fails loudly;
//! (d) API keys and secrets never reach the report or the logs, even when the venue echoes them.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockReq, MockResp, now_ms, spawn_http};
use futures_util::{SinkExt, StreamExt};
use mm_core::MonotonicClock;
use mm_execution::sign_gate_rest;
use mm_probe::auth::gate::{GateAuthConfig, GateAuthVenue};
use mm_probe::auth::guard::Refusal;
use mm_probe::auth::secrets::ApiKeyPair;
use mm_probe::auth::{
    AmendKind, AuthProbeConfig, AuthProbeReport, ProbeStatus, Scenario, Via, run_auth_probe,
};
use mm_probe::endpoints::{EndpointProbeConfig, PinnedAddr, ProbeContext};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;

const KEY: &str = "gk_live_9f8e7d6c5b4a39281706";
const SECRET: &str = "gs_secret_00112233445566778899aabbccddeeff";
const MS: u64 = 1_000_000;

const PLACE_DELAY: Duration = Duration::from_millis(30);
const BATCH_PLACE_DELAY: Duration = Duration::from_millis(60);
const CANCEL_DELAY: Duration = Duration::from_millis(10);
const AMEND_DELAY: Duration = Duration::from_millis(40);
/// Gateway in -> out the double reports (`X-In-Time` / `X-Out-Time`, microseconds).
const REST_GATEWAY_US: i64 = 150;
const WS_GATEWAY_US: i64 = 80;
/// Matching-engine stamps inside one batch are this far apart.
const BATCH_TS_STEP_MS: i64 = 2;

#[derive(Debug, Clone)]
struct MOrder {
    id: i64,
    text: String,
    size: i64,
    price: String,
    create_ms: i64,
    open: bool,
}

#[derive(Debug, Clone)]
struct Sent {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

#[derive(Default)]
struct Knobs {
    book_age_ms: i64,
    crossed: bool,
    no_asks: bool,
    /// The n-th batch place rests its orders but answers 502 (reply lost).
    lose_batch_place_reply: Option<usize>,
    /// Every cancel path (single, batch, cancel-all) answers 500 and cancels nothing.
    cancels_broken: bool,
    /// Bodies and headers echo the key and the secret (a venue bug the probe must contain).
    echo_credentials: bool,
    /// Fires when this many orders have been placed.
    notify_after_orders: Option<(usize, oneshot::Sender<()>)>,
    /// The n-th single cancel finds its order already gone (as if it had filled).
    vanish_on_cancel: Option<usize>,
    /// The book reads 60s stale once this many orders have been placed.
    book_stale_after_orders: Option<usize>,
    /// Cancel-all answers 500 and cancels nothing (single cancels still work).
    cancel_all_broken: bool,
    /// The first n single REST cancels answer 500 and cancel nothing.
    fail_single_cancels: usize,
}

#[derive(Default)]
struct State {
    knobs: Knobs,
    next_id: i64,
    orders: BTreeMap<i64, MOrder>,
    remain: i64,
    batch_places: usize,
    single_cancels: usize,
    orders_placed: usize,
    cancel_all_calls: usize,
    log: Vec<Sent>,
    ws_frames: Vec<String>,
}

type Shared = Arc<Mutex<State>>;

fn order_json(o: &MOrder) -> serde_json::Value {
    serde_json::json!({
        "id": o.id,
        "contract": "DOGE_USDT",
        "create_time": serde_json::Number::from_f64(o.create_ms as f64 / 1000.0)
            .map(serde_json::Value::Number)
            .unwrap_or_default(),
        "status": if o.open { "open" } else { "finished" },
        "finish_as": if o.open { "_new" } else { "cancelled" },
        "size": o.size,
        "left": o.size,
        "price": o.price,
        "tif": "poc",
        "text": o.text,
    })
}

impl State {
    fn place(&mut self, v: &serde_json::Value, create_ms: i64) -> serde_json::Value {
        self.next_id += 1;
        let o = MOrder {
            id: self.next_id,
            text: v["text"].as_str().unwrap_or_default().to_string(),
            size: v["size"].as_i64().unwrap_or_default(),
            price: v["price"].as_str().unwrap_or_default().to_string(),
            create_ms,
            open: true,
        };
        let j = order_json(&o);
        self.orders.insert(o.id, o);
        self.orders_placed += 1;
        if let Some((n, _)) = &self.knobs.notify_after_orders
            && self.orders_placed >= *n
            && let Some((_, tx)) = self.knobs.notify_after_orders.take()
        {
            let _ = tx.send(());
        }
        j
    }

    fn cancel(&mut self, id: i64) -> Option<serde_json::Value> {
        let o = self.orders.get_mut(&id).filter(|o| o.open)?;
        o.open = false;
        Some(order_json(o))
    }

    fn open(&self) -> Vec<&MOrder> {
        self.orders.values().filter(|o| o.open).collect()
    }

    fn book(&self) -> serde_json::Value {
        let stale = self
            .knobs
            .book_stale_after_orders
            .is_some_and(|n| self.orders_placed >= n);
        let age_ms = if stale {
            60_000
        } else {
            self.knobs.book_age_ms
        };
        let current_ms = now_ms() - age_ms;
        let (bid, ask) = if self.knobs.crossed {
            ("0.10020", "0.10010")
        } else {
            ("0.10000", "0.10010")
        };
        serde_json::json!({
            "current": current_ms as f64 / 1000.0,
            "bids": [{"p": bid, "s": 100}],
            "asks": if self.knobs.no_asks { serde_json::json!([]) } else { serde_json::json!([{"p": ask, "s": 100}]) },
        })
    }
}

fn gateway_headers(resp: MockResp, st: &State) -> MockResp {
    let in_us = now_ms() * 1_000;
    let mut r = resp
        .header("X-In-Time", &in_us.to_string())
        .header("X-Out-Time", &(in_us + REST_GATEWAY_US).to_string())
        .header("X-Gate-RateLimit-Requests-Remain", &st.remain.to_string())
        .header("X-Gate-RateLimit-Limit", "100")
        .header("X-Gate-RateLimit-Reset-Timestamp", "1700000000000");
    if st.knobs.echo_credentials {
        r = r.header("X-Echo", &format!("key={KEY} secret={SECRET}"));
    }
    r
}

fn rest_handler(state: Shared) -> impl Fn(&MockReq) -> MockResp + Send + Sync + 'static {
    move |req: &MockReq| {
        let mut st = state.lock().unwrap();
        let body = String::from_utf8_lossy(&req.body).to_string();
        st.log.push(Sent {
            method: req.method.clone(),
            path: req.path.clone(),
            headers: req.headers.clone(),
            body: body.clone(),
        });
        let (path, query) = req.path.split_once('?').unwrap_or((req.path.as_str(), ""));
        let public =
            req.method == "GET" && (path.ends_with("/order_book") || path.contains("/contracts/"));
        if !public {
            let ts = req.header("Timestamp").unwrap_or_default().to_string();
            let expect = sign_gate_rest(
                SECRET,
                &req.method,
                path,
                query,
                &body,
                ts.parse().unwrap_or_default(),
            );
            if req.header("KEY") != Some(KEY) || req.header("SIGN") != Some(expect.as_str()) {
                return MockResp::new(401, r#"{"label":"INVALID_SIGNATURE","message":"bad sign"}"#);
            }
        }
        let p = "/api/v4/futures/usdt";
        match (req.method.as_str(), path) {
            ("GET", x) if x == format!("{p}/contracts/DOGE_USDT") => MockResp::new(
                200,
                r#"{"name":"DOGE_USDT","quanto_multiplier":"10","order_price_round":"0.00001","order_size_min":1,"in_delisting":false}"#,
            ),
            ("GET", x) if x == format!("{p}/order_book") => {
                MockResp::new(200, st.book().to_string())
            }
            ("GET", "/api/v4/wallet/fee") => {
                let echo = if st.knobs.echo_credentials {
                    format!(",\"debug\":\"{KEY}/{SECRET}\"")
                } else {
                    String::new()
                };
                MockResp::new(
                    200,
                    format!(
                        r#"{{"futures_maker_fee":"0.00015","futures_taker_fee":"0.0005","tier":2{echo}}}"#
                    ),
                )
            }
            ("GET", "/api/v4/account/rate_limit") => MockResp::new(404, r#"{"label":"NOT_FOUND"}"#),
            ("GET", x) if x == format!("{p}/orders") => {
                let list: Vec<_> = st.open().into_iter().map(order_json).collect();
                MockResp::new(200, serde_json::Value::Array(list).to_string())
            }
            ("POST", x) if x == format!("{p}/orders") => {
                let v: serde_json::Value = serde_json::from_str(&body).unwrap();
                if st.knobs.echo_credentials {
                    return gateway_headers(
                        MockResp::new(
                            400,
                            format!(
                                r#"{{"label":"INVALID_PARAM_VALUE","message":"key {KEY} secret {SECRET}"}}"#
                            ),
                        ),
                        &st,
                    );
                }
                st.remain -= 1;
                let j = st.place(&v, now_ms());
                gateway_headers(MockResp::new(201, j.to_string()), &st).delay(PLACE_DELAY)
            }
            ("POST", x) if x == format!("{p}/batch_orders") => {
                let v: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
                st.remain -= v.len() as i64;
                st.batch_places += 1;
                let base = now_ms();
                let out: Vec<_> = v
                    .iter()
                    .enumerate()
                    .map(|(i, o)| {
                        let mut j = st.place(o, base + BATCH_TS_STEP_MS * i as i64);
                        j["succeeded"] = serde_json::Value::Bool(true);
                        j
                    })
                    .collect();
                if st.knobs.lose_batch_place_reply == Some(st.batch_places) {
                    return MockResp::new(502, "bad gateway");
                }
                gateway_headers(
                    MockResp::new(200, serde_json::Value::Array(out).to_string()),
                    &st,
                )
                .delay(BATCH_PLACE_DELAY)
            }
            ("DELETE", x) if x == format!("{p}/orders") => {
                st.cancel_all_calls += 1;
                if st.knobs.cancels_broken || st.knobs.cancel_all_broken {
                    return MockResp::new(500, "internal");
                }
                let ids: Vec<i64> = st.open().iter().map(|o| o.id).collect();
                let out: Vec<_> = ids.into_iter().filter_map(|id| st.cancel(id)).collect();
                gateway_headers(
                    MockResp::new(200, serde_json::Value::Array(out).to_string()),
                    &st,
                )
            }
            ("DELETE", x) if x.starts_with(&format!("{p}/orders/")) => {
                if st.knobs.cancels_broken {
                    return MockResp::new(500, "internal");
                }
                let id: i64 = x.rsplit('/').next().unwrap().parse().unwrap();
                st.single_cancels += 1;
                if st.single_cancels <= st.knobs.fail_single_cancels {
                    return MockResp::new(500, "internal");
                }
                if st.knobs.vanish_on_cancel == Some(st.single_cancels) {
                    st.cancel(id);
                }
                match st.cancel(id) {
                    Some(j) => {
                        gateway_headers(MockResp::new(200, j.to_string()), &st).delay(CANCEL_DELAY)
                    }
                    None => MockResp::new(404, r#"{"label":"ORDER_NOT_FOUND","message":"gone"}"#),
                }
            }
            ("POST", x) if x == format!("{p}/batch_cancel_orders") => {
                if st.knobs.cancels_broken {
                    return MockResp::new(500, "internal");
                }
                let ids: Vec<String> = serde_json::from_str(&body).unwrap();
                let out: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        let ok = st.cancel(id.parse().unwrap()).is_some();
                        if ok {
                            serde_json::json!({"id": id, "succeeded": true})
                        } else {
                            serde_json::json!({"id": id, "succeeded": false, "label": "ORDER_NOT_FOUND"})
                        }
                    })
                    .collect();
                gateway_headers(
                    MockResp::new(200, serde_json::Value::Array(out).to_string()),
                    &st,
                )
                .delay(CANCEL_DELAY * 2)
            }
            ("PUT", x) if x.starts_with(&format!("{p}/orders/")) => {
                let id: i64 = x.rsplit('/').next().unwrap().parse().unwrap();
                let v: serde_json::Value = serde_json::from_str(&body).unwrap();
                match st.orders.get_mut(&id).filter(|o| o.open) {
                    Some(o) => {
                        o.price = v["price"].as_str().unwrap().to_string();
                        o.size = v["size"].as_i64().unwrap();
                        let j = order_json(o);
                        gateway_headers(MockResp::new(200, j.to_string()), &st).delay(AMEND_DELAY)
                    }
                    None => MockResp::new(404, r#"{"label":"ORDER_NOT_FOUND"}"#),
                }
            }
            _ => MockResp::new(404, r#"{"label":"NOT_FOUND"}"#),
        }
    }
}

/// Gate WS order API double sharing the REST double's order book.
async fn spawn_gate_ws(state: Shared) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let state = state.clone();
            tokio::spawn(async move {
                let Ok(ws) = tokio_tungstenite::accept_async(sock).await else {
                    return;
                };
                let (mut sink, mut stream) = ws.split();
                while let Some(Ok(msg)) = stream.next().await {
                    let Message::Text(t) = msg else { continue };
                    let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
                    state.lock().unwrap().ws_frames.push(t.to_string());
                    let channel = v["channel"].as_str().unwrap_or_default().to_string();
                    let req_id = v["payload"]["req_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    let param = &v["payload"]["req_param"];
                    let ack = serde_json::json!({"request_id": req_id, "ack": true, "header": {"status": "200", "channel": channel}});
                    if sink
                        .send(Message::Text(ack.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let (result, delay) = {
                        let mut st = state.lock().unwrap();
                        let base = now_ms();
                        match channel.as_str() {
                            "futures.login" => (serde_json::json!({"uid": "1"}), Duration::ZERO),
                            "futures.order_place" => (st.place(param, base), PLACE_DELAY),
                            "futures.order_batch_place" => {
                                let out: Vec<_> = param
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .enumerate()
                                    .map(|(i, o)| {
                                        let mut j = st.place(o, base + BATCH_TS_STEP_MS * i as i64);
                                        j["succeeded"] = serde_json::Value::Bool(true);
                                        j
                                    })
                                    .collect();
                                (serde_json::Value::Array(out), BATCH_PLACE_DELAY)
                            }
                            "futures.order_cancel" => {
                                let id: i64 = param["order_id"].as_str().unwrap().parse().unwrap();
                                (st.cancel(id).unwrap_or_default(), CANCEL_DELAY)
                            }
                            "futures.order_cancel_ids" => {
                                let out: Vec<_> = param
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .map(|id| {
                                        let id = id.as_str().unwrap();
                                        let ok = st.cancel(id.parse().unwrap()).is_some();
                                        serde_json::json!({"id": id, "succeeded": ok})
                                    })
                                    .collect();
                                (serde_json::Value::Array(out), CANCEL_DELAY * 2)
                            }
                            "futures.order_amend" => {
                                let id: i64 = param["order_id"].as_str().unwrap().parse().unwrap();
                                let o = st.orders.get_mut(&id).unwrap();
                                o.price = param["price"].as_str().unwrap().to_string();
                                o.size = param["size"].as_i64().unwrap();
                                (order_json(o), AMEND_DELAY)
                            }
                            other => panic!("unexpected WS channel {other}"),
                        }
                    };
                    tokio::time::sleep(delay).await;
                    let in_us = now_ms() * 1_000;
                    let echo = if state.lock().unwrap().knobs.echo_credentials {
                        format!("{KEY}:{SECRET}")
                    } else {
                        String::new()
                    };
                    let reply = serde_json::json!({
                        "request_id": req_id,
                        "ack": false,
                        "header": {"status": "200", "channel": channel, "x_in_time": in_us, "x_out_time": in_us + WS_GATEWAY_US, "echo": echo},
                        "data": {"result": result},
                    });
                    if sink
                        .send(Message::Text(reply.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    addr
}

struct Harness {
    state: Shared,
    ctx: Arc<ProbeContext>,
}

async fn harness(knobs: Knobs) -> Harness {
    let state: Shared = Arc::new(Mutex::new(State {
        knobs,
        remain: 100_000,
        ..State::default()
    }));
    let rest = spawn_http(rest_handler(state.clone())).await;
    let ws = spawn_gate_ws(state.clone()).await;
    let pin = |a: SocketAddr| {
        vec![PinnedAddr {
            ip: a.ip(),
            port: Some(a.port()),
        }]
    };
    let pinned = HashMap::from([
        ("gate-rest.mock".to_string(), pin(rest)),
        ("gate-ws.mock".to_string(), pin(ws)),
    ]);
    let ctx = Arc::new(ProbeContext::new(
        EndpointProbeConfig {
            stage_timeout: Duration::from_millis(1_500),
            pinned,
            ..EndpointProbeConfig::default()
        },
        None,
    ));
    Harness { state, ctx }
}

impl Harness {
    async fn venue(&self) -> GateAuthVenue {
        let cfg = GateAuthConfig {
            rest_base: "http://gate-rest.mock".into(),
            ws_url: "ws://gate-ws.mock/v4/ws/usdt".into(),
            settle: "usdt".into(),
            contract: "DOGE_USDT".into(),
        };
        let keys = ApiKeyPair {
            key: KEY.into(),
            secret: SECRET.into(),
        };
        GateAuthVenue::new(&self.ctx, cfg, keys).await.unwrap()
    }

    async fn run(&self, cfg: &AuthProbeConfig) -> AuthProbeReport {
        self.run_until(cfg, std::future::pending()).await
    }

    async fn run_until(
        &self,
        cfg: &AuthProbeConfig,
        shutdown: impl std::future::Future<Output = String>,
    ) -> AuthProbeReport {
        let mut venue = self.venue().await;
        run_auth_probe(
            &mut venue,
            cfg,
            MonotonicClock::new(),
            0xabcd_ef01,
            shutdown,
        )
        .await
    }

    fn order_requests(&self) -> Vec<Sent> {
        self.state
            .lock()
            .unwrap()
            .log
            .iter()
            .filter(|s| s.method != "GET")
            .cloned()
            .collect()
    }

    fn open_orders(&self) -> usize {
        self.state.lock().unwrap().open().len()
    }
}

fn cfg(scenarios: &[Scenario], samples: u32) -> AuthProbeConfig {
    AuthProbeConfig {
        samples,
        pace: Duration::ZERO,
        scenarios: scenarios.to_vec(),
        ..AuthProbeConfig::default()
    }
}

// ------------------------------------------------------------------------------------- (a)

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_to_place_anything_on_a_stale_crossed_or_one_sided_book() {
    for (knobs, expect) in [
        (
            Knobs {
                book_age_ms: 10_000,
                ..Knobs::default()
            },
            "bbo_stale",
        ),
        (
            Knobs {
                crossed: true,
                ..Knobs::default()
            },
            "bbo_crossed",
        ),
        (
            Knobs {
                no_asks: true,
                ..Knobs::default()
            },
            "bbo_missing_side",
        ),
    ] {
        let h = harness(knobs).await;
        let report = h.run(&cfg(&[Scenario::RestSingle], 3)).await;
        let refusal = serde_json::to_value(report.refusal.as_ref().expect(expect)).unwrap();
        assert_eq!(refusal["reason"], expect, "{report:#?}");
        assert!(matches!(report.status, ProbeStatus::Refused { .. }));
        assert!(
            h.order_requests().is_empty(),
            "{expect}: no order request may be sent: {:?}",
            h.order_requests()
        );
        assert!(report.cleanup.nothing_sent && report.cleanup_confirmed());
        assert_eq!(report.orders_sent, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_distance_below_fifteen_percent_is_refused_before_any_request() {
    let h = harness(Knobs::default()).await;
    let report = h
        .run(&AuthProbeConfig {
            distance_bps: 1_499,
            ..cfg(&[Scenario::RestSingle], 3)
        })
        .await;
    assert!(matches!(
        report.refusal,
        Some(Refusal::DistanceBelowFloor {
            distance_bps: 1_499,
            floor_bps: 1_500
        })
    ));
    assert!(
        h.state.lock().unwrap().log.is_empty(),
        "not even a read is sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_batch_size_is_refused_before_any_request() {
    let h = harness(Knobs::default()).await;
    let report = h
        .run(&AuthProbeConfig {
            batch_sizes: vec![2, 0],
            ..cfg(&[Scenario::RestBatch], 3)
        })
        .await;
    assert!(
        matches!(&report.status, ProbeStatus::Refused { reason } if reason.contains("batch sizes")),
        "{report:#?}"
    );
    assert!(
        h.state.lock().unwrap().log.is_empty(),
        "not even a read is sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_book_that_goes_stale_mid_run_stops_placement_and_cleans_up() {
    let (tx, rx) = oneshot::channel();
    let h = harness(Knobs {
        notify_after_orders: Some((2, tx)),
        ..Knobs::default()
    })
    .await;
    let state = h.state.clone();
    tokio::spawn(async move {
        if rx.await.is_ok() {
            state.lock().unwrap().knobs.book_age_ms = 60_000;
        }
    });
    let report = h.run(&cfg(&[Scenario::RestSingle], 10)).await;
    assert!(
        matches!(report.refusal, Some(Refusal::BboStale { .. })),
        "{report:#?}"
    );
    assert_eq!(report.single_vs_batch[0].samples_ok, 2);
    assert_eq!(
        h.order_requests()
            .iter()
            .filter(|s| s.method == "POST")
            .count(),
        2,
        "nothing placed after the book went stale"
    );
    assert!(report.cleanup.verified_empty);
    assert_eq!(h.open_orders(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_second_rate_limit_batch_is_never_priced_off_the_first_batchs_quote() {
    // The book goes stale while the first batch is placed: the second may not go out.
    let h = harness(Knobs {
        book_stale_after_orders: Some(1),
        ..Knobs::default()
    })
    .await;
    let report = h
        .run(&AuthProbeConfig {
            batch_sizes: vec![2],
            ..cfg(&[Scenario::RateLimitCost], 1)
        })
        .await;
    assert!(
        matches!(report.refusal, Some(Refusal::BboStale { .. })),
        "{report:#?}"
    );
    let placements = h
        .order_requests()
        .iter()
        .filter(|s| s.method == "POST" && s.path.ends_with("/orders"))
        .count();
    assert_eq!(placements, 1, "only the first batch (k=1) was placed");
    assert!(report.cleanup.verified_empty);
    assert_eq!(h.open_orders(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_price_amend_that_would_lift_a_sell_past_the_notional_cap_is_refused_unsent() {
    // One DOGE_USDT contract is 10 DOGE. The sell rests at 0.12012 (20% over the 0.10010 ask):
    // $1.2012, under a $1.205 cap. Its price amend moves 1% further out, to 0.12113: $1.2113.
    let cap_e8 = 120_500_000;
    let h = harness(Knobs::default()).await;
    let report = h
        .run(&AuthProbeConfig {
            max_order_notional_e8: cap_e8,
            ..cfg(&[Scenario::Amend], 2)
        })
        .await;
    assert!(
        matches!(
            report.refusal,
            Some(Refusal::NotionalAboveCap {
                notional_e8: 121_130_000,
                cap_e8: 120_500_000
            })
        ),
        "{report:#?}"
    );
    let st = h.state.lock().unwrap();
    let sells_placed = st
        .log
        .iter()
        .filter(|s| s.method == "POST" && s.body.contains("\"size\":-"))
        .count();
    assert_eq!(sells_placed, 1, "the sell under the cap was placed");
    for amend in st.log.iter().filter(|s| s.method == "PUT") {
        let v: serde_json::Value = serde_json::from_str(&amend.body).unwrap();
        let px: f64 = v["price"].as_str().unwrap().parse().unwrap();
        let notional = 10.0 * px * v["size"].as_i64().unwrap().unsigned_abs() as f64;
        assert!(
            notional <= 1.205,
            "amend past the cap was sent: {}",
            amend.body
        );
    }
    drop(st);
    assert!(report.cleanup.verified_empty);
    assert_eq!(h.open_orders(), 0);
}

// ------------------------------------------------------------------------------------- (b)

fn within(summary_p50_ns: u64, floor: Duration) -> bool {
    let floor = floor.as_nanos() as u64;
    summary_p50_ns >= floor && summary_p50_ns < floor + 40 * MS
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn measures_single_batch_ws_amend_and_rate_limit_cost_as_the_venue_produced_them() {
    let h = harness(Knobs::default()).await;
    let report = h.run(&cfg(&Scenario::ALL, 3)).await;
    assert_eq!(report.status, ProbeStatus::Completed, "{report:#?}");
    assert!(report.is_clean_success());
    assert_eq!(h.open_orders(), 0, "every probe order is gone");

    let svb = |name: &str| {
        report
            .single_vs_batch
            .iter()
            .find(|s| s.scenario == name)
            .unwrap_or_else(|| panic!("{name} missing"))
    };
    for (name, place, cancel, k) in [
        ("rest_single", PLACE_DELAY, CANCEL_DELAY, 1),
        ("rest_batch_k2", BATCH_PLACE_DELAY, CANCEL_DELAY * 2, 2),
        ("rest_batch_k5", BATCH_PLACE_DELAY, CANCEL_DELAY * 2, 5),
        ("ws_single", PLACE_DELAY, CANCEL_DELAY, 1),
        ("ws_batch_k5", BATCH_PLACE_DELAY, CANCEL_DELAY * 2, 5),
    ] {
        let s = svb(name);
        assert_eq!(s.samples_ok, 3, "{name}: {:?}", s.failures);
        let p = s.place_rtt.unwrap();
        assert!(within(p.p50_ns, place), "{name} place p50 {}", p.p50_ns);
        let c = s.cancel_rtt.unwrap();
        assert!(within(c.p50_ns, cancel), "{name} cancel p50 {}", c.p50_ns);
        assert_eq!(s.k, k);
        assert_eq!(s.place_p50_per_order_ns, Some(p.p50_ns / k as u64));
        // Matching-engine stamps exist for every order, so ingress/egress have k per sample.
        assert_eq!(s.ingress.unwrap().n, 3 * k, "{name}");
        assert_eq!(s.orders_missing_exchange_ts, 0);
        let gateway = if s.via == Via::Rest {
            REST_GATEWAY_US
        } else {
            WS_GATEWAY_US
        };
        assert_eq!(
            s.server_processing.unwrap().p50_ns,
            gateway as u64 * 1_000,
            "{name}"
        );
        match k {
            1 => assert!(s.intra_batch_spread.is_none()),
            k => assert_eq!(
                s.intra_batch_spread.unwrap().p50_ns,
                (k as u64 - 1) * BATCH_TS_STEP_MS as u64 * MS,
                "{name}: batch stamps span (k-1) steps"
            ),
        }
    }

    for via in [Via::Rest, Via::Ws] {
        let a = report
            .amend
            .iter()
            .find(|a| a.via == via && a.kind == AmendKind::Price)
            .unwrap();
        assert_eq!(a.samples_ok, 3, "{:?}", a.failures);
        assert!(within(a.amend_rtt.unwrap().p50_ns, AMEND_DELAY));
        assert_eq!((a.id_preserved, a.id_changed), (3, 0));
        assert_eq!(a.create_ts_preserved, 3);
        let cr = report.cancel_replace.iter().find(|c| c.via == via).unwrap();
        assert_eq!(cr.samples_ok, 3, "{:?}", cr.failures);
        assert!(within(
            cr.cancel_plus_place.unwrap().p50_ns,
            PLACE_DELAY + CANCEL_DELAY
        ));
    }
    let size_down = report
        .amend
        .iter()
        .find(|a| a.via == Via::Rest && a.kind == AmendKind::SizeDown)
        .unwrap();
    assert_eq!(size_down.samples_ok, 3, "{:?}", size_down.failures);

    // The double charges one quota unit per order: a batch of k costs k per request, 1 per order.
    for k in [1usize, 2, 5] {
        let r = report
            .rate_limit_cost
            .iter()
            .find(|r| r.via == Via::Rest && r.k == k)
            .unwrap();
        assert_eq!(r.cost_per_request, vec![k as i64; 3], "k={k}: {r:?}");
        assert_eq!(r.cost_per_order, Some(1.0));
        assert_eq!(
            r.bucket.as_deref(),
            Some("x-gate-ratelimit-requests-remain")
        );
    }
    let ws_rl = report
        .rate_limit_cost
        .iter()
        .find(|r| r.via == Via::Ws && r.k == 1)
        .unwrap();
    assert!(ws_rl.cost_per_request.is_empty() && !ws_rl.failures.is_empty());

    // A-003: the account's real fee tier is read and compared with the catalog default.
    let acct = report.account.as_ref().unwrap();
    assert_eq!(acct.observed_maker_bps, Some(1.5));
    assert_eq!(acct.observed_taker_bps, Some(5.0));
    assert_eq!(acct.matches_catalog, Some(false));
    assert!(acct.snapshot.as_ref().unwrap().notes[0].contains("/api/v4/account/rate_limit"));

    // Wire-level safety: every order was post-only and >= 15% beyond the touch (0.10000/0.10010).
    // `(order or amend body, is_new_order)` from every REST and WS request.
    let st = h.state.lock().unwrap();
    let mut orders: Vec<(serde_json::Value, bool)> = Vec::new();
    for s in st
        .log
        .iter()
        .filter(|s| s.method == "POST" || s.method == "PUT")
    {
        match serde_json::from_str::<serde_json::Value>(&s.body).unwrap() {
            serde_json::Value::Array(a) if s.path.ends_with("batch_orders") => {
                orders.extend(a.into_iter().map(|o| (o, true)))
            }
            v if s.method == "PUT" => orders.push((v, false)),
            v if s.path.ends_with("/orders") => orders.push((v, true)),
            _ => {}
        }
    }
    for f in &st.ws_frames {
        let v: serde_json::Value = serde_json::from_str(f).unwrap();
        let param = v["payload"]["req_param"].clone();
        match v["channel"].as_str().unwrap() {
            "futures.order_place" => orders.push((param, true)),
            "futures.order_amend" => orders.push((param, false)),
            "futures.order_batch_place" => {
                orders.extend(param.as_array().unwrap().iter().map(|o| (o.clone(), true)))
            }
            _ => {}
        }
    }
    assert!(orders.len() > 50, "{}", orders.len());
    for (o, is_new) in &orders {
        let px: f64 = o["price"].as_str().unwrap().parse().unwrap();
        let size = o["size"].as_i64().unwrap();
        if size > 0 {
            assert!(px <= 0.10000 * 0.85 + 1e-12, "buy {px} within 15% of bid");
        } else {
            assert!(px >= 0.10010 * 1.15 - 1e-12, "sell {px} within 15% of ask");
        }
        if *is_new {
            assert_eq!(o["tif"], "poc", "post-only: {o}");
        }
    }
}

// ------------------------------------------------------------------------------------- (c)

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_batch_reply_is_cleaned_up_by_cancel_all_and_the_run_continues() {
    let h = harness(Knobs {
        lose_batch_place_reply: Some(2),
        ..Knobs::default()
    })
    .await;
    let report = h
        .run(&AuthProbeConfig {
            batch_sizes: vec![5],
            ..cfg(&[Scenario::RestBatch], 4)
        })
        .await;
    assert_eq!(report.status, ProbeStatus::Completed, "{report:#?}");
    let s = &report.single_vs_batch[0];
    assert_eq!(s.samples_ok, 3, "one of four samples lost its reply");
    assert!(s.failures[0].contains("Ambiguous"), "{:?}", s.failures);
    assert!(
        h.state.lock().unwrap().cancel_all_calls >= 1,
        "the lost batch's orders (ids never learned) can only go via cancel-all"
    );
    assert_eq!(h.open_orders(), 0);
    assert!(report.cleanup.verified_empty);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_mid_run_still_cancels_every_resting_order() {
    let (tx, rx) = oneshot::channel();
    let h = harness(Knobs {
        notify_after_orders: Some((7, tx)),
        ..Knobs::default()
    })
    .await;
    let shutdown = async move {
        let _ = rx.await;
        "SIGINT".to_string()
    };
    let report = h
        .run_until(
            &cfg(&[Scenario::RestBatch, Scenario::RestSingle], 20),
            shutdown,
        )
        .await;
    assert_eq!(
        report.status,
        ProbeStatus::Interrupted {
            signal: "SIGINT".into()
        }
    );
    assert!(report.cleanup.verified_empty, "{:?}", report.cleanup);
    assert_eq!(h.open_orders(), 0);
    assert!(h.state.lock().unwrap().orders_placed >= 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_gone_before_its_cancel_is_flagged_as_a_possible_fill() {
    let h = harness(Knobs {
        vanish_on_cancel: Some(2),
        ..Knobs::default()
    })
    .await;
    let report = h.run(&cfg(&[Scenario::RestSingle], 3)).await;
    assert_eq!(
        report.unexpected_fills.len(),
        1,
        "{:?}",
        report.unexpected_fills
    );
    assert!(report.unexpected_fills[0].starts_with("possible fill"));
    assert!(
        !report.is_clean_success(),
        "the command must exit non-zero so the operator checks positions"
    );
    assert_eq!(report.single_vs_batch[0].samples_ok, 2);
    assert!(report.cleanup.verified_empty);
    assert_eq!(h.open_orders(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stragglers_cancelled_on_the_last_cleanup_attempt_are_verified_by_one_more_read() {
    // Cancel-all never works and single cancels fail until the last cleanup attempt: the step's
    // own cancel, cleanup's first pass, and the straggler cancels of attempts 1 and 2.
    let h = harness(Knobs {
        cancel_all_broken: true,
        fail_single_cancels: 4,
        ..Knobs::default()
    })
    .await;
    let report = h.run(&cfg(&[Scenario::RestSingle], 1)).await;
    assert_eq!(
        report.status,
        ProbeStatus::Completed,
        "the step's cleanup verified the book empty and the run went on: {report:#?}"
    );
    let s = &report.single_vs_batch[0];
    assert_eq!((s.samples_ok, s.failures.len()), (0, 1), "{:?}", s.failures);
    assert_eq!(h.state.lock().unwrap().single_cancels, 5);
    assert!(report.cleanup.verified_empty);
    assert_eq!(h.open_orders(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverifiable_cleanup_is_reported_as_unconfirmed_and_fails_the_run() {
    let h = harness(Knobs {
        cancels_broken: true,
        ..Knobs::default()
    })
    .await;
    let report = h.run(&cfg(&[Scenario::RestSingle], 2)).await;
    assert!(
        matches!(report.status, ProbeStatus::Aborted { .. }),
        "{report:#?}"
    );
    assert!(!report.is_clean_success());
    assert!(!report.cleanup.verified_empty);
    assert_eq!(report.cleanup.still_open.len(), 1);
    assert_eq!(
        report.cleanup.unconfirmed_client_ids,
        vec!["t-mmpabcdef010".to_string()]
    );
    // Every cleanup cancel attempt (the first pass and each retry) failed and is reported.
    let cancel_errors = report
        .cleanup
        .errors
        .iter()
        .filter(|e| e.op == "cancel")
        .count();
    assert!(
        report.cleanup.per_order_cancels >= 2,
        "{:?}",
        report.cleanup
    );
    assert_eq!(cancel_errors, report.cleanup.per_order_cancels as usize);
    assert_eq!(
        report
            .cleanup
            .errors
            .iter()
            .filter(|e| e.op == "cancel_all")
            .count(),
        report.cleanup.cancel_all_attempts as usize
    );
    assert_eq!(h.open_orders(), 1, "the double really kept the order");
}

// ------------------------------------------------------------------------------------- (d)

#[derive(Clone, Default)]
struct LogSink(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn keys_and_secrets_never_reach_the_report_or_the_logs() {
    let sink = LogSink::default();
    let writer = sink.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    // The double echoes the key and secret in bodies, headers and WS frames, and rejects every
    // REST single place with them in the error text.
    let h = harness(Knobs {
        echo_credentials: true,
        ..Knobs::default()
    })
    .await;
    let report = h
        .run(&cfg(&[Scenario::RestSingle, Scenario::WsSingle], 2))
        .await;
    let json = serde_json::to_string(&report).unwrap();
    let logs = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
    assert!(
        json.contains("[REDACTED]"),
        "the echo reached the report only in redacted form: {json}"
    );
    assert!(!logs.is_empty(), "the run logged its failures");
    for secret in [KEY, SECRET] {
        assert!(!json.contains(secret), "report leaks {secret}");
        assert!(!logs.contains(secret), "logs leak {secret}: {logs}");
        assert!(!format!("{report:?}").contains(secret));
    }
    assert_eq!(h.open_orders(), 0);
    // Only the key and a signature go on the wire; the secret never does.
    let st = h.state.lock().unwrap();
    for sent in &st.log {
        assert!(!sent.body.contains(SECRET), "{sent:?}");
        assert!(
            sent.headers.iter().all(|(_, v)| !v.contains(SECRET)),
            "{sent:?}"
        );
    }
    assert!(st.ws_frames.iter().all(|f| !f.contains(SECRET)));
}
