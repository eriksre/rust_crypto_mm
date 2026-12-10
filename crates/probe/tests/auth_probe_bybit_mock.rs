//! Bybit v5 auth-probe driver end to end against a local REST + `/v5/trade` WS double that
//! verifies every signature, keeps a per-endpoint `X-Bapi-Limit-Status` bucket (batches cost one
//! unit per order, as documented), and stamps batch orders `createAt` 3 ms apart.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockReq, MockResp, now_ms, spawn_http};
use futures_util::{SinkExt, StreamExt};
use mm_core::MonotonicClock;
use mm_probe::auth::bybit::{BybitAuthConfig, BybitAuthVenue, bybit_sign};
use mm_probe::auth::secrets::ApiKeyPair;
use mm_probe::auth::{AmendKind, AuthProbeConfig, ProbeStatus, Scenario, Via, run_auth_probe};
use mm_probe::endpoints::{EndpointProbeConfig, PinnedAddr, ProbeContext};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const KEY: &str = "bybit_key_0123456789";
const SECRET: &str = "bybit_secret_abcdefabcdef0123";
const STEP_MS: i64 = 3;

#[derive(Default)]
struct State {
    next_id: u64,
    /// order id -> (link id, created ms, open)
    orders: BTreeMap<String, (String, i64, bool)>,
    remaining: HashMap<String, i64>,
    bad_signatures: usize,
    placed: Vec<Value>,
}

impl State {
    fn charge(&mut self, bucket: &str, n: i64) -> i64 {
        let r = self.remaining.entry(bucket.to_string()).or_insert(1_000);
        *r -= n;
        *r
    }

    fn place(&mut self, o: &Value, created: i64) -> Value {
        self.next_id += 1;
        let id = format!("ord-{}", self.next_id);
        let link = o["orderLinkId"].as_str().unwrap().to_string();
        self.orders
            .insert(id.clone(), (link.clone(), created, true));
        self.placed.push(o.clone());
        json!({"orderId": id, "orderLinkId": link, "createAt": created.to_string()})
    }

    fn cancel(&mut self, id: &str) -> bool {
        match self.orders.get_mut(id) {
            Some(o) if o.2 => {
                o.2 = false;
                true
            }
            _ => false,
        }
    }

    fn open(&self) -> Vec<Value> {
        self.orders
            .iter()
            .filter(|(_, o)| o.2)
            .map(|(id, (link, created, _))| {
                json!({"orderId": id, "orderLinkId": link, "side": "Buy", "price": "0.08", "orderStatus": "New", "createdTime": created.to_string()})
            })
            .collect()
    }

    /// `(result, retExtInfo)` for one order operation shared by REST and WS.
    fn op(&mut self, op: &str, args: &Value) -> (Value, Value, i64) {
        let base = now_ms();
        match op {
            "create" => {
                let r = self.place(args, base);
                (
                    json!({"orderId": r["orderId"], "orderLinkId": r["orderLinkId"]}),
                    json!({}),
                    0,
                )
            }
            "create-batch" => {
                let reqs = args["request"].as_array().unwrap().clone();
                let list: Vec<_> = reqs
                    .iter()
                    .enumerate()
                    .map(|(i, o)| self.place(o, base + STEP_MS * i as i64))
                    .collect();
                let ext: Vec<_> = reqs
                    .iter()
                    .map(|_| json!({"code": 0, "msg": "OK"}))
                    .collect();
                (json!({"list": list}), json!({"list": ext}), 0)
            }
            "cancel" => {
                let id = args["orderId"].as_str().unwrap();
                if self.cancel(id) {
                    (json!({"orderId": id}), json!({}), 0)
                } else {
                    (json!({}), json!({}), 110001)
                }
            }
            "cancel-batch" => {
                let reqs = args["request"].as_array().unwrap().clone();
                let ext: Vec<_> = reqs
                    .iter()
                    .map(|r| {
                        let ok = self.cancel(r["orderId"].as_str().unwrap());
                        json!({"code": if ok { 0 } else { 110001 }, "msg": ""})
                    })
                    .collect();
                let list: Vec<_> = reqs
                    .iter()
                    .map(|r| json!({"orderId": r["orderId"]}))
                    .collect();
                (json!({"list": list}), json!({"list": ext}), 0)
            }
            "amend" => {
                let id = args["orderId"].as_str().unwrap();
                let link = self.orders.get(id).map(|o| o.0.clone()).unwrap_or_default();
                (json!({"orderId": id, "orderLinkId": link}), json!({}), 0)
            }
            other => panic!("unexpected op {other}"),
        }
    }
}

type Shared = Arc<Mutex<State>>;

fn envelope(ret_code: i64, result: Value, ext: Value) -> String {
    json!({"retCode": ret_code, "retMsg": if ret_code == 0 { "OK" } else { "error" }, "result": result, "retExtInfo": ext, "time": now_ms()}).to_string()
}

fn rest(state: Shared) -> impl Fn(&MockReq) -> MockResp + Send + Sync + 'static {
    move |req: &MockReq| {
        let mut st = state.lock().unwrap();
        let body = String::from_utf8_lossy(&req.body).to_string();
        let (path, query) = req.path.split_once('?').unwrap_or((req.path.as_str(), ""));
        let public = path.starts_with("/v5/market/");
        if !public {
            let ts = req.header("X-BAPI-TIMESTAMP").unwrap_or_default();
            let payload = if req.method == "GET" {
                query
            } else {
                body.as_str()
            };
            let expect = bybit_sign(SECRET, &format!("{ts}{KEY}5000{payload}"));
            if req.header("X-BAPI-API-KEY") != Some(KEY)
                || req.header("X-BAPI-SIGN") != Some(expect.as_str())
            {
                st.bad_signatures += 1;
                return MockResp::new(200, envelope(10004, json!({}), json!({})));
            }
        }
        let ok = |result: Value| MockResp::new(200, envelope(0, result, json!({})));
        match path {
            "/v5/market/instruments-info" => {
                ok(json!({"list": [{"symbol": "DOGEUSDT", "status": "Trading",
                "priceFilter": {"tickSize": "0.00001"},
                "lotSizeFilter": {"minOrderQty": "1", "qtyStep": "1", "minNotionalValue": "5"}}]}))
            }
            "/v5/market/orderbook" => ok(
                json!({"s": "DOGEUSDT", "b": [["0.10000", "100"]], "a": [["0.10010", "100"]], "ts": now_ms()}),
            ),
            "/v5/account/fee-rate" => ok(
                json!({"list": [{"symbol": "DOGEUSDT", "makerFeeRate": "0.0002", "takerFeeRate": "0.00055"}]}),
            ),
            "/v5/user/query-api" => ok(json!({"vipLevel": "No VIP", "mktMakerLevel": "0"})),
            "/v5/order/realtime" => ok(json!({"list": st.open()})),
            "/v5/order/cancel-all" => {
                let ids: Vec<String> = st
                    .orders
                    .iter()
                    .filter(|(_, o)| o.2)
                    .map(|(id, _)| id.clone())
                    .collect();
                let list: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        st.cancel(id);
                        json!({"orderId": id})
                    })
                    .collect();
                ok(json!({"list": list, "success": "1"}))
            }
            p if p.starts_with("/v5/order/") => {
                let op = p.trim_start_matches("/v5/order/").to_string();
                let args: Value = serde_json::from_str(&body).unwrap();
                let n = args["request"].as_array().map_or(1, |a| a.len()) as i64;
                let remaining = st.charge(&op, n);
                let (result, ext, code) = st.op(&op, &args);
                MockResp::new(200, envelope(code, result, ext))
                    .header("X-Bapi-Limit", "10")
                    .header("X-Bapi-Limit-Status", &remaining.to_string())
                    .header("X-Bapi-Limit-Reset-Timestamp", "1700000000000")
            }
            _ => MockResp::new(404, "{}"),
        }
    }
}

async fn spawn_trade_ws(state: Shared) -> SocketAddr {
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
                let mut authed = false;
                while let Some(Ok(Message::Text(t))) = stream.next().await {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    let reply = if v["op"] == "auth" {
                        let expires = v["args"][1].as_i64().unwrap();
                        authed = v["args"][0] == KEY
                            && v["args"][2]
                                == bybit_sign(SECRET, &format!("GET/realtime{expires}")).as_str();
                        json!({"op": "auth", "retCode": if authed { 0 } else { 10004 }, "retMsg": "OK"})
                    } else {
                        assert!(authed, "order op before auth");
                        let op = v["op"]
                            .as_str()
                            .unwrap()
                            .trim_start_matches("order.")
                            .to_string();
                        let args = &v["args"][0];
                        let mut st = state.lock().unwrap();
                        let n = args["request"].as_array().map_or(1, |a| a.len()) as i64;
                        let remaining = st.charge(&format!("ws-{op}"), n);
                        let (data, ext, code) = st.op(&op, args);
                        json!({"reqId": v["reqId"], "retCode": code, "retMsg": "OK", "op": v["op"], "data": data, "retExtInfo": ext,
                               "header": {"X-Bapi-Limit": "10", "X-Bapi-Limit-Status": remaining.to_string(),
                                          "X-Bapi-Limit-Reset-Timestamp": "1700000000000", "Timenow": now_ms().to_string()}})
                    };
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bybit_driver_measures_every_scenario_and_leaves_no_order_behind() {
    let state: Shared = Arc::new(Mutex::new(State::default()));
    let rest_addr = spawn_http(rest(state.clone())).await;
    let ws_addr = spawn_trade_ws(state.clone()).await;
    let pin = |a: SocketAddr| {
        vec![PinnedAddr {
            ip: a.ip(),
            port: Some(a.port()),
        }]
    };
    let ctx = ProbeContext::new(
        EndpointProbeConfig {
            stage_timeout: Duration::from_millis(1_500),
            pinned: HashMap::from([
                ("bybit-rest.mock".to_string(), pin(rest_addr)),
                ("bybit-ws.mock".to_string(), pin(ws_addr)),
            ]),
            ..EndpointProbeConfig::default()
        },
        None,
    );
    let cfg = BybitAuthConfig {
        rest_base: "http://bybit-rest.mock".into(),
        ws_url: "ws://bybit-ws.mock/v5/trade".into(),
        category: "linear".into(),
        symbol: "DOGEUSDT".into(),
    };
    let keys = ApiKeyPair {
        key: KEY.into(),
        secret: SECRET.into(),
    };
    let mut venue = BybitAuthVenue::new(&ctx, cfg, keys).await.unwrap();
    let report = run_auth_probe(
        &mut venue,
        &AuthProbeConfig {
            samples: 2,
            pace: Duration::ZERO,
            scenarios: Scenario::ALL.to_vec(),
            ..AuthProbeConfig::default()
        },
        MonotonicClock::new(),
        7,
        std::future::pending(),
    )
    .await;

    assert_eq!(report.status, ProbeStatus::Completed, "{report:#?}");
    assert!(report.is_clean_success());
    let st = state.lock().unwrap();
    assert_eq!(st.bad_signatures, 0, "every signed request verified");
    assert!(st.orders.values().all(|o| !o.2), "no order left open");
    for o in &st.placed {
        assert_eq!(o["timeInForce"], "PostOnly");
        // Minimum notional 5 USDT with margin: never below it at the probe price.
        let notional = o["qty"].as_str().unwrap().parse::<f64>().unwrap()
            * o["price"].as_str().unwrap().parse::<f64>().unwrap();
        assert!((5.0..=25.0).contains(&notional), "{o}");
    }
    drop(st);

    for s in &report.single_vs_batch {
        assert_eq!(s.samples_ok, 2, "{}: {:?}", s.scenario, s.failures);
        assert_eq!(
            s.orders_missing_exchange_ts, 0,
            "{}: single acks are backfilled from realtime",
            s.scenario
        );
        if s.k > 1 {
            assert_eq!(
                s.intra_batch_spread.unwrap().p50_ns,
                (s.k as u64 - 1) * STEP_MS as u64 * 1_000_000
            );
        }
    }
    for via in [Via::Rest, Via::Ws] {
        for k in [1usize, 2, 5] {
            let r = report
                .rate_limit_cost
                .iter()
                .find(|r| r.via == via && r.k == k)
                .unwrap();
            assert_eq!(
                r.cost_per_request,
                vec![k as i64; 2],
                "{via:?} k={k}: {r:?}"
            );
            assert_eq!(r.cost_per_order, Some(1.0));
        }
        let a = report
            .amend
            .iter()
            .find(|a| a.via == via && a.kind == AmendKind::Price)
            .unwrap();
        assert_eq!((a.samples_ok, a.id_preserved), (2, 2), "{:?}", a.failures);
    }
    let acct = report.account.as_ref().unwrap();
    assert_eq!(acct.matches_catalog, Some(true), "{acct:?}");
    assert_eq!(
        acct.snapshot.as_ref().unwrap().tier.as_deref(),
        Some("vip=No VIP mm=\"0\"")
    );
}
