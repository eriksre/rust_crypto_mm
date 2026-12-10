//! Hyperliquid auth-probe driver end to end against a local `/info` + `/exchange` + WS `post`
//! double. The double re-signs every action with the agent key to verify the driver's
//! phantom-agent EIP-712 signatures, counts address-based requests per order (as documented),
//! stamps every order of one action with the same block time, and checks that open-order and
//! fee reads name the trading account, never the agent signer.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockReq, MockResp, now_ms, spawn_http};
use futures_util::{SinkExt, StreamExt};
use mm_core::MonotonicClock;
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{HlExchangeAction, HlExchangeRequest, sign_l1_action};
use mm_probe::auth::hyperliquid::{HlAuthConfig, HlAuthVenue, HlCredentials};
use mm_probe::auth::{AuthProbeConfig, ProbeStatus, Scenario, Via, run_auth_probe};
use mm_probe::endpoints::{EndpointProbeConfig, PinnedAddr, ProbeContext};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Hardhat account #0: a public test key.
const AGENT_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const ACCOUNT: &str = "0x0000000000000000000000000000000000000abc";

#[derive(Default)]
struct State {
    next_oid: u64,
    /// oid -> (cloid, block ms, side, px, open)
    orders: BTreeMap<u64, (String, i64, String, String, bool)>,
    used: i64,
    bad_signatures: usize,
    wrong_user: usize,
    nonces: Vec<u64>,
    placed: Vec<Value>,
}

type Shared = Arc<Mutex<State>>;

impl State {
    /// Verifies and applies one signed `/exchange` payload; returns the exchange reply.
    fn exchange(&mut self, payload: &Value) -> Value {
        let req: HlExchangeRequest = serde_json::from_value(payload.clone()).unwrap();
        let signer = LocalEvmSigner::from_hex_key(AGENT_KEY, None).unwrap();
        let expect = sign_l1_action(
            &signer,
            &req.action,
            None,
            req.nonce,
            req.expires_after,
            true,
        )
        .unwrap();
        if expect.request.signature != req.signature {
            self.bad_signatures += 1;
            return json!({"status": "err", "response": "User or API Wallet does not exist."});
        }
        self.nonces.push(req.nonce);
        let block = now_ms();
        match req.action {
            HlExchangeAction::Order { orders, .. } => {
                self.used += orders.len() as i64;
                let statuses: Vec<_> = orders
                    .iter()
                    .map(|o| {
                        self.next_oid += 1;
                        let side = if o.b { "B" } else { "A" };
                        self.orders.insert(
                            self.next_oid,
                            (
                                o.c.clone().unwrap_or_default(),
                                block,
                                side.into(),
                                o.p.clone(),
                                true,
                            ),
                        );
                        self.placed.push(serde_json::to_value(o).unwrap());
                        json!({"resting": {"oid": self.next_oid}})
                    })
                    .collect();
                json!({"status": "ok", "response": {"type": "order", "data": {"statuses": statuses}}})
            }
            HlExchangeAction::Cancel { cancels } => {
                self.used += cancels.len() as i64;
                let statuses: Vec<_> = cancels
                    .iter()
                    .map(|c| match self.orders.get_mut(&c.o) {
                        Some(o) if o.4 => {
                            o.4 = false;
                            json!("success")
                        }
                        _ => json!({"error": "Order was never placed, already canceled, or filled. asset=1"}),
                    })
                    .collect();
                json!({"status": "ok", "response": {"type": "cancel", "data": {"statuses": statuses}}})
            }
            other => panic!("unexpected action {other:?}"),
        }
    }

    fn info(&mut self, body: &Value) -> Value {
        if let Some(user) = body.get("user")
            && user != ACCOUNT
        {
            self.wrong_user += 1;
        }
        match body["type"].as_str().unwrap() {
            "meta" => json!({"universe": [{"name": "BTC", "szDecimals": 5}, {"name": "DOGE", "szDecimals": 0}]}),
            "l2Book" => json!({"coin": "DOGE", "time": now_ms(), "levels": [
                [{"px": "0.1", "sz": "1000", "n": 1}], [{"px": "0.1001", "sz": "1000", "n": 1}]]}),
            "userFees" => json!({"userAddRate": "0.00015", "userCrossRate": "0.00045", "activeReferralDiscount": "0.0"}),
            "userRateLimit" => json!({"cumVlm": "0.0", "nRequestsUsed": self.used, "nRequestsCap": 10000}),
            "frontendOpenOrders" => Value::Array(
                self.orders
                    .iter()
                    .filter(|(_, o)| o.4)
                    .map(|(oid, (cloid, ts, side, px, _))| {
                        json!({"coin": "DOGE", "oid": oid, "limitPx": px, "side": side, "sz": "130", "timestamp": ts, "cloid": cloid})
                    })
                    .collect(),
            ),
            other => panic!("unexpected info {other}"),
        }
    }
}

async fn spawn_ws(state: Shared) -> SocketAddr {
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
                while let Some(Ok(Message::Text(t))) = stream.next().await {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    assert_eq!(v["method"], "post");
                    assert_eq!(v["request"]["type"], "action");
                    let payload = state.lock().unwrap().exchange(&v["request"]["payload"]);
                    let reply = json!({"channel": "post", "data": {"id": v["id"], "response": {"type": "action", "payload": payload}}});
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
async fn hyperliquid_driver_measures_batches_counts_address_quota_and_cleans_up() {
    let state: Shared = Arc::new(Mutex::new(State::default()));
    let st = state.clone();
    let rest_addr = spawn_http(move |req: &MockReq| {
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let mut s = st.lock().unwrap();
        match req.path.as_str() {
            "/info" => MockResp::new(200, s.info(&body).to_string()),
            "/exchange" => MockResp::new(200, s.exchange(&body).to_string()),
            _ => MockResp::new(404, "{}"),
        }
    })
    .await;
    let ws_addr = spawn_ws(state.clone()).await;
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
                ("hl-rest.mock".to_string(), pin(rest_addr)),
                ("hl-ws.mock".to_string(), pin(ws_addr)),
            ]),
            ..EndpointProbeConfig::default()
        },
        None,
    );
    let cfg = HlAuthConfig {
        rest_base: "http://hl-rest.mock".into(),
        ws_url: "ws://hl-ws.mock/ws".into(),
        coin: "DOGE".into(),
        mainnet: true,
    };
    let creds = HlCredentials::new(AGENT_KEY, ACCOUNT).unwrap();
    let mut venue = HlAuthVenue::new(&ctx, cfg, creds).await.unwrap();
    let report = run_auth_probe(
        &mut venue,
        &AuthProbeConfig {
            samples: 2,
            pace: Duration::ZERO,
            scenarios: Scenario::ALL.to_vec(),
            ..AuthProbeConfig::default()
        },
        MonotonicClock::new(),
        0x0102_0304,
        std::future::pending(),
    )
    .await;

    assert_eq!(report.status, ProbeStatus::Completed, "{report:#?}");
    assert!(report.is_clean_success());
    {
        let s = state.lock().unwrap();
        assert_eq!(
            s.bad_signatures, 0,
            "every action re-signs to the same signature"
        );
        assert_eq!(
            s.wrong_user, 0,
            "reads name the trading account, never the agent"
        );
        assert!(s.orders.values().all(|o| !o.4), "nothing left resting");
        assert!(
            s.nonces.windows(2).all(|w| w[0] < w[1]),
            "nonces strictly increase"
        );
        for o in &s.placed {
            assert_eq!(o["t"]["limit"]["tif"], "Alo", "post-only: {o}");
            assert!(
                o["c"].as_str().unwrap().starts_with("0x6d6d700001020304"),
                "{o}"
            );
            let px: f64 = o["p"].as_str().unwrap().parse().unwrap();
            let sz: f64 = o["s"].as_str().unwrap().parse().unwrap();
            if o["b"] == true {
                assert!(px <= 0.1 * 0.85 + 1e-12, "{o}");
            } else {
                assert!(px >= 0.1001 * 1.15 - 1e-12, "{o}");
            }
            assert!(px * sz >= 10.0, "Hyperliquid's $10 minimum: {o}");
        }
    }

    for s in &report.single_vs_batch {
        assert_eq!(s.samples_ok, 2, "{}: {:?}", s.scenario, s.failures);
        assert_eq!(s.orders_missing_exchange_ts, 0, "{}", s.scenario);
        if s.k > 1 {
            assert_eq!(
                s.intra_batch_spread.unwrap().p50_ns,
                0,
                "{}: one block time per action",
                s.scenario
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
            assert_eq!(r.bucket.as_deref(), Some("userRateLimit"));
        }
        let cr = report.cancel_replace.iter().find(|c| c.via == via).unwrap();
        assert_eq!(cr.samples_ok, 2, "{:?}", cr.failures);
    }
    assert!(
        report
            .amend
            .iter()
            .all(|a| a.skipped.as_deref().is_some_and(|w| w.contains("modify"))),
        "native amend is reported as unsupported, not silently skipped"
    );
    assert_eq!(report.account.as_ref().unwrap().matches_catalog, Some(true));
}
