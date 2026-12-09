//! `mm probe exec-model` building blocks against local mocks: unsigned reject probes (path
//! existence, rate-limit headers, throttle stop), server clock skew and timestamp granularity,
//! and WS-API application round trip.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockReq, MockResp, now_ns, refused_addr, spawn_http};
use futures_util::{SinkExt, StreamExt};
use mm_probe::catalog::{Candidate, EndpointRole};
use mm_probe::endpoints::MAX_CONSECUTIVE_FAILURES;
use mm_probe::endpoints::{EndpointProbeConfig, PinnedAddr, ProbeContext, probe_endpoints};
use mm_probe::exec::{PathVerdict, WsPing, probe_path, surface_target, ws_app_ping};
use mm_probe::fingerprint::RateLimitField;
use mm_probe::servertime::{TimeSpec, TimeUnit};
use mm_probe::stage::{FailureKind, Stage};
use mm_probe::target::Target;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

fn ctx(samples: u32, pinned: HashMap<String, Vec<PinnedAddr>>) -> Arc<ProbeContext> {
    Arc::new(ProbeContext::new(
        EndpointProbeConfig {
            samples,
            dns_rounds: 1,
            stage_timeout: Duration::from_millis(1000),
            pinned,
            ..EndpointProbeConfig::default()
        },
        None,
    ))
}

type Seen = Arc<Mutex<Vec<(String, String, Vec<(String, String)>, Vec<u8>)>>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reject_probes_classify_paths_parse_rate_limits_and_stay_unsigned() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let addr = spawn_http(move |req: &MockReq| {
        log.lock().unwrap().push((
            req.method.clone(),
            req.path.clone(),
            req.headers.clone(),
            req.body.clone(),
        ));
        match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/fapi/v1/order") => {
                MockResp::new(401, r#"{"code":-2014,"msg":"API-key format invalid."}"#)
                    .header("X-MBX-USED-WEIGHT-1M", "3")
                    .header("X-MBX-ORDER-COUNT-10S", "0")
            }
            ("DELETE", "/api/v4/futures/usdt/orders/0") => {
                MockResp::new(401, r#"{"label":"MISSING_REQUIRED_HEADER"}"#)
                    .header("X-Gate-RateLimit-Requests-Remain", "99")
                    .header("X-Gate-RateLimit-Limit", "100")
            }
            ("POST", "/limited") => MockResp::new(429, "slow down").header("Retry-After", "7"),
            ("PATCH", "/fapi/v1/order") => MockResp::new(401, "{}"),
            ("GET", "/moved") => MockResp::new(301, "").header("Location", "https://elsewhere/"),
            _ => MockResp::new(404, "not found"),
        }
    })
    .await;
    let ctx = ctx(3, HashMap::new());

    let single = probe_path(
        &ctx,
        "POST",
        &Target::parse("http://exec.mock/fapi/v1/order").unwrap(),
        addr,
        2,
    )
    .await;
    assert_eq!(single.status, Some(401));
    assert_eq!(single.verdict, PathVerdict::Exists);
    assert_eq!(
        single.rtt.unwrap().n,
        2,
        "both samples reuse the keep-alive connection"
    );
    let w = single
        .rate_limits
        .iter()
        .find(|h| h.name == "x-mbx-used-weight-1m")
        .unwrap();
    assert_eq!(
        (w.field, w.window.as_deref(), w.numeric),
        (RateLimitField::Used, Some("1m"), Some(3))
    );
    assert!(single.body_snippet.contains("-2014"));

    let batch = probe_path(
        &ctx,
        "POST",
        &Target::parse("http://exec.mock/fapi/v1/batchOrders").unwrap(),
        addr,
        2,
    )
    .await;
    assert_eq!(batch.verdict, PathVerdict::NotFound);

    let cancel = probe_path(
        &ctx,
        "DELETE",
        &surface_target("http://exec.mock/api/v4/futures/usdt/orders/{id}").unwrap(),
        addr,
        1,
    )
    .await;
    assert_eq!(cancel.verdict, PathVerdict::Exists);
    let remain = cancel
        .rate_limits
        .iter()
        .find(|h| h.name == "x-gate-ratelimit-requests-remain")
        .unwrap();
    assert_eq!(
        (remain.field, remain.numeric),
        (RateLimitField::Remaining, Some(99))
    );

    let limited = probe_path(
        &ctx,
        "POST",
        &Target::parse("http://exec.mock/limited").unwrap(),
        addr,
        5,
    )
    .await;
    assert_eq!(limited.verdict, PathVerdict::Throttled);
    assert_eq!(limited.rtt.unwrap().n, 1, "stops at the first 429");
    let ra = limited
        .rate_limits
        .iter()
        .find(|h| h.name == "retry-after")
        .unwrap();
    assert_eq!(
        (ra.field, ra.numeric),
        (RateLimitField::RetryAfter, Some(7))
    );

    let amend = probe_path(
        &ctx,
        "PATCH",
        &Target::parse("http://exec.mock/fapi/v1/order").unwrap(),
        addr,
        1,
    )
    .await;
    assert_eq!(amend.verdict, PathVerdict::Exists);

    let moved = probe_path(
        &ctx,
        "GET",
        &Target::parse("http://exec.mock/moved").unwrap(),
        addr,
        1,
    )
    .await;
    assert_eq!(
        moved.verdict,
        PathVerdict::Redirect,
        "a redirect does not prove the path exists"
    );

    // Read-only promise: no credentials or signatures ever sent; bodies are empty JSON, and
    // only requests with a body declare a content type.
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2 + 2 + 1 + 1 + 1 + 1);
    for (method, _, headers, body) in seen.iter() {
        for (k, _) in headers {
            let k = k.to_ascii_lowercase();
            assert!(
                !k.contains("key")
                    && !k.contains("sign")
                    && !k.contains("auth")
                    && !k.contains("passphrase"),
                "credential-like header sent: {k}"
            );
        }
        let content_type = headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        match method.as_str() {
            "POST" | "PUT" | "PATCH" => assert!(body == b"{}" && content_type, "{method}"),
            _ => assert!(body.is_empty() && !content_type, "{method}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_clock_skew_and_microsecond_granularity() {
    const BEHIND_NS: i64 = 40_000_000;
    // Bybit-style nanosecond field that really ticks in microseconds, 40 ms behind us.
    let addr = spawn_http(|_req: &MockReq| {
        let t = now_ns() - BEHIND_NS;
        let t = t - t % 1_000;
        MockResp::new(
            200,
            format!(
                r#"{{"retCode":0,"result":{{"timeSecond":"{}","timeNano":"{t}"}}}}"#,
                t / 1_000_000_000
            ),
        )
        .header("X-Bapi-Limit", "600")
        .header("X-Bapi-Limit-Status", "599")
    })
    .await;
    let mut pinned = HashMap::new();
    pinned.insert(
        "clock.mock".to_string(),
        vec![PinnedAddr {
            ip: addr.ip(),
            port: Some(addr.port()),
        }],
    );
    let reports = probe_endpoints(
        ctx(6, pinned),
        vec![Candidate {
            venue: None,
            target: Target::parse("http://clock.mock/v5/market/time").unwrap(),
            role: EndpointRole::Primary,
            note: String::new(),
            time: Some(TimeSpec::new("/result/timeNano", TimeUnit::Ns)),
        }],
    )
    .await;
    let ip = reports[0].best_ip().unwrap();
    let clock = ip.clock.expect("clock estimate");
    assert_eq!(
        clock.effective_resolution_ns, 1_000,
        "ns field with µs ticks"
    );
    assert!(
        (clock.offset_ns + BEHIND_NS).unsigned_abs() <= clock.uncertainty_ns + 1_000_000,
        "offset {} ns ± {} ns, expected -{BEHIND_NS}",
        clock.offset_ns,
        clock.uncertainty_ns
    );
    let rl = &ip.fingerprint.as_ref().unwrap().rate_limits;
    let field = |n: &str| rl.iter().find(|h| h.name == n).unwrap().field;
    assert_eq!(field("x-bapi-limit"), RateLimitField::Limit);
    assert_eq!(field("x-bapi-limit-status"), RateLimitField::Remaining);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_api_app_round_trip_is_timed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                // Unrelated push traffic first, then pong 5 ms after each ping.
                ws.send(Message::Text(r#"{"event":"welcome"}"#.into()))
                    .await
                    .unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg
                        && t.as_str() == "ping"
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        if ws.send(Message::Text("pong".into())).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let ping = WsPing {
        url: "ws://wsapi.mock/ws",
        request: "ping",
        expect: "pong",
    };
    let report = ws_app_ping(&ctx(5, HashMap::new()), &ping, addr, 5).await;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert!(report.handshake_us.is_some());
    let rtt = report.app_rtt.unwrap();
    assert_eq!(rtt.n, 5);
    assert!(rtt.min_ns >= 5_000_000, "min {} ns", rtt.min_ns);
    assert!(rtt.p50_ns < 500_000_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reject_probe_gives_up_on_a_dead_address() {
    let dead = refused_addr().await;
    let obs = probe_path(
        &ctx(1, HashMap::new()),
        "POST",
        &Target::parse("http://exec.mock/fapi/v1/order").unwrap(),
        dead,
        10,
    )
    .await;
    assert_eq!(obs.verdict, PathVerdict::NoResponse);
    assert_eq!(obs.failures.len(), MAX_CONSECUTIVE_FAILURES as usize);
    assert!(
        obs.failures
            .iter()
            .all(|f| f.error.stage == Stage::TcpConnect && f.error.kind == FailureKind::Refused)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_reply_to_a_timed_out_ping_is_not_timed_as_the_next_one() {
    // First connection: the reply to ping 0 comes after the 1 s stage timeout and every later
    // reply after 400 ms. Reused, the late "pong" would be credited to ping 1 (~200 ms).
    // Fresh connections answer in 5 ms.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conns = Arc::new(AtomicUsize::new(0));
    let accepted = conns.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let conn_idx = accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                let (sink, mut stream) = ws.split();
                let sink = Arc::new(tokio::sync::Mutex::new(sink));
                let mut pings = 0u32;
                while let Some(Ok(msg)) = stream.next().await {
                    if !matches!(&msg, Message::Text(t) if t.as_str() == "ping") {
                        continue;
                    }
                    let delay = match (conn_idx, pings) {
                        (0, 0) => Duration::from_millis(1200),
                        (0, _) => Duration::from_millis(400),
                        _ => Duration::from_millis(5),
                    };
                    pings += 1;
                    let sink = sink.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        let _ = sink.lock().await.send(Message::Text("pong".into())).await;
                    });
                }
            });
        }
    });
    let ping = WsPing {
        url: "ws://wsapi.mock/ws",
        request: "ping",
        expect: "pong",
    };
    let report = ws_app_ping(&ctx(5, HashMap::new()), &ping, addr, 4).await;
    assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
    assert_eq!(report.failures[0].sample, Some(0));
    assert_eq!(report.failures[0].error.kind, FailureKind::Timeout);
    let rtt = report.app_rtt.unwrap();
    assert_eq!(rtt.n, 3);
    assert!(
        rtt.max_ns < 100_000_000,
        "a late reply was credited to a later ping: max {} ns",
        rtt.max_ns
    );
    assert_eq!(
        conns.load(Ordering::SeqCst),
        2,
        "timed-out connection replaced once"
    );
}
