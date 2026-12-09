//! `TelemetryPublisher` behaviour against a local mock of the control-plane Worker.
//!
//! Field lists below are copied from the TypeScript interfaces in
//! `infra/cloudflare/src/index.ts` (the contract), not derived from the Rust structs.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use mm_telemetry::control_plane::RetryPolicy;
use mm_telemetry::schema::TELEMETRY_MAX_BYTES;
use mm_telemetry::{
    ApiToken, ControlPlaneEndpoint, MarkoutSide, MarkoutSummary, PublishError, RiskState,
    TelemetryBatch, TelemetryConfig, TelemetryPublisher, TelemetryRecord, VenueSnapshot,
};
use serde_json::Value;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const TOKEN: &str = "test-token-0123456789abcdef";

const SNAPSHOT_FIELDS: &[&str] = &[
    "ts_ms",
    "host",
    "venue",
    "accepted",
    "dups",
    "dedup_pct",
    "parse_errors",
    "parse_p50_us",
    "saved_p95_us",
    "exchange_lag_p50_ms",
];
const MARKOUT_FIELDS: &[&str] = &[
    "ts_ms",
    "venue",
    "symbol",
    "side",
    "fills",
    "gross_edge_bps",
    "net_1s_bps",
    "net_10s_bps",
    "net_60s_bps",
    "realized_pnl_usd",
];
const RISK_FIELDS: &[&str] = &[
    "ts_ms",
    "host",
    "halted",
    "halt_reason",
    "gross_notional_usd",
    "net_notional_usd",
    "daily_pnl_usd",
];

fn config(server: &MockServer) -> TelemetryConfig {
    let mut cfg = TelemetryConfig::new(
        ControlPlaneEndpoint::parse(&server.uri()).expect("loopback mock URL"),
        ApiToken::new(TOKEN).expect("valid test token"),
    );
    cfg.linger = Duration::from_millis(20);
    cfg.http_timeout = Duration::from_millis(500);
    cfg.retry = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(40),
    };
    cfg
}

fn snapshot(ts_ms: i64) -> VenueSnapshot {
    VenueSnapshot {
        ts_ms,
        host: "mm-tokyo-1".into(),
        venue: "binance-futures".into(),
        accepted: 12_450,
        dups: 11_980,
        dedup_pct: 49.0,
        parse_errors: 0,
        parse_p50_us: 4.2,
        saved_p95_us: 420.5,
        exchange_lag_p50_ms: 2.1,
    }
}

fn markout() -> MarkoutSummary {
    MarkoutSummary {
        ts_ms: 1_796_800_000_000,
        venue: "gate-futures".into(),
        symbol: "BTC-USDT".into(),
        side: MarkoutSide::Both,
        fills: 12,
        gross_edge_bps: 1.5,
        net_1s_bps: 0.4,
        net_10s_bps: -0.2,
        net_60s_bps: -1.1,
        realized_pnl_usd: 3.25,
    }
}

fn risk() -> RiskState {
    RiskState {
        ts_ms: 1_796_800_000_000,
        host: "mm-tokyo-1".into(),
        halted: false,
        halt_reason: None,
        gross_notional_usd: 1250.0,
        net_notional_usd: -150.0,
        daily_pnl_usd: 18.45,
    }
}

/// Local implementation of the Worker's success contract (`handlePostTelemetry`): HTTP 200 with
/// `{ ok: true, ingested: { snapshots, markouts, risk } }` counting the rows it received.
#[derive(Clone)]
struct Ingests {
    delay: Duration,
}

impl Respond for Ingests {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).expect("request body is JSON");
        let rows = |k: &str| body[k].as_array().map_or(0, Vec::len);
        ResponseTemplate::new(200)
            .set_body_json(serde_json::json!({
                "ok": true,
                "ingested": {
                    "snapshots": rows("snapshots"),
                    "markouts": rows("markouts"),
                    "risk": rows("risk"),
                },
            }))
            .set_delay(self.delay)
    }
}

fn ok_response() -> Ingests {
    Ingests {
        delay: Duration::ZERO,
    }
}

fn keys(v: &Value) -> BTreeSet<String> {
    v.as_object()
        .expect("JSON object")
        .keys()
        .cloned()
        .collect()
}

fn expected(fields: &[&str]) -> BTreeSet<String> {
    fields.iter().map(|f| f.to_string()).collect()
}

fn bodies(requests: &[Request]) -> Vec<Value> {
    requests
        .iter()
        .map(|r| serde_json::from_slice(&r.body).expect("request body is JSON"))
        .collect()
}

#[tokio::test]
async fn batch_matches_worker_schema_and_carries_bearer_token() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
        .and(header("content-type", "application/json"))
        .respond_with(ok_response())
        .expect(1)
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    publisher.try_publish(snapshot(1_796_800_000_000)).unwrap();
    publisher.try_publish(markout()).unwrap();
    publisher.try_publish(risk()).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;

    assert_eq!(stats.sent_records, 3);
    assert_eq!(stats.sent_batches, 1);
    assert_eq!(stats.lost_records, 0);

    let body = &bodies(&server.received_requests().await.unwrap())[0];
    assert_eq!(keys(body), expected(&["snapshots", "markouts", "risk"]));
    let snap = &body["snapshots"][0];
    let mark = &body["markouts"][0];
    let risk = &body["risk"][0];
    assert_eq!(keys(snap), expected(SNAPSHOT_FIELDS));
    assert_eq!(keys(mark), expected(MARKOUT_FIELDS));
    assert_eq!(keys(risk), expected(RISK_FIELDS));

    assert_eq!(snap["venue"], "binance-futures");
    assert_eq!(snap["accepted"], 12_450);
    assert_eq!(snap["dedup_pct"], 49.0);
    assert_eq!(mark["side"], "BOTH");
    assert_eq!(risk["halted"], false);
    assert!(
        risk["halt_reason"].is_null(),
        "no halt reason must be JSON null, not \"\""
    );
}

#[tokio::test]
async fn full_queue_drops_and_counts_without_waiting() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let mut cfg = config(&server);
    cfg.queue_capacity = 4;
    let publisher = TelemetryPublisher::spawn(cfg).unwrap();

    // Current-thread runtime: the sender cannot drain until we yield, so the queue state is exact.
    let started = Instant::now();
    let results: Vec<_> = (1..=10)
        .map(|i| publisher.try_publish(snapshot(i)))
        .collect();
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "try_publish must not wait"
    );

    assert!(results[..4].iter().all(Result::is_ok));
    assert!(
        results[4..]
            .iter()
            .all(|r| *r == Err(PublishError::QueueFull))
    );
    let before = publisher.stats();
    assert_eq!((before.enqueued, before.dropped_queue_full), (4, 6));

    let after = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!(after.sent_records, 4);
    assert_eq!(after.dropped_queue_full, 6);
    let sent_ts: Vec<i64> = bodies(&server.received_requests().await.unwrap())
        .iter()
        .flat_map(|b| b["snapshots"].as_array().unwrap().clone())
        .map(|s| s["ts_ms"].as_i64().unwrap())
        .collect();
    assert_eq!(
        sent_ts,
        vec![1, 2, 3, 4],
        "the first four records are the ones delivered"
    );
}

#[tokio::test]
async fn hung_worker_times_out_retries_then_counts_loss_while_producers_stay_unblocked() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .respond_with(Ingests {
            delay: Duration::from_secs(30),
        })
        .mount(&server)
        .await;

    let mut cfg = config(&server);
    cfg.queue_capacity = 8;
    cfg.http_timeout = Duration::from_millis(150);
    cfg.retry.max_attempts = 2;
    let publisher = TelemetryPublisher::spawn(cfg).unwrap();

    publisher.try_publish(snapshot(1)).unwrap();
    publisher.try_publish(risk()).unwrap();
    // Let the sender pick the batch up and block on the hung Worker.
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Producers keep going while the sender is stuck: never blocked, overflow counted.
    let started = Instant::now();
    let outcomes: Vec<_> = (10..40)
        .map(|i| publisher.try_publish(snapshot(i)))
        .collect();
    assert!(started.elapsed() < Duration::from_millis(50));
    let queued = outcomes.iter().filter(|r| r.is_ok()).count() as u64;
    assert_eq!(
        queued, 8,
        "exactly the queue capacity is accepted while the sender is stuck"
    );

    let started = Instant::now();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "timeouts bound the flush"
    );

    assert_eq!(stats.sent_records, 0);
    assert_eq!(stats.dropped_queue_full, 30 - queued);
    assert_eq!(
        stats.lost_records, stats.enqueued,
        "every queued record is accounted as lost"
    );
    assert_eq!(
        stats.failed_batches, 2,
        "first batch + the queued remainder"
    );
    assert_eq!(stats.retries, 2, "one retry per batch");
    assert_eq!(server.received_requests().await.unwrap().len(), 4);
}

#[tokio::test]
async fn validation_rejection_is_not_retried() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "validation_error", "message": "Field 'host' length must be in 1..128"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    publisher.try_publish(snapshot(1)).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!(
        (stats.failed_batches, stats.lost_records, stats.retries),
        (1, 1, 0)
    );
}

#[tokio::test]
async fn transient_server_error_is_retried_until_accepted() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/telemetry"))
        .respond_with(ok_response())
        .with_priority(2)
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    publisher.try_publish(snapshot(1)).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!(
        (stats.sent_records, stats.failed_batches, stats.retries),
        (1, 0, 1)
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn invalid_records_are_rejected_before_they_can_poison_a_batch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    let mut nan = snapshot(1);
    nan.dedup_pct = f64::NAN;
    let mut over = snapshot(2);
    over.dedup_pct = 100.5;
    let mut blank_host = risk();
    blank_host.host = "   ".into();
    let bad: [TelemetryRecord; 3] = [nan.into(), over.into(), blank_host.into()];
    for record in bad {
        assert!(matches!(
            publisher.try_publish(record),
            Err(PublishError::Invalid(_))
        ));
    }
    publisher.try_publish(snapshot(3)).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!((stats.rejected_invalid, stats.sent_records), (3, 1));
}

#[tokio::test]
async fn batches_never_exceed_worker_array_caps() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    for i in 1..=450 {
        publisher.try_publish(snapshot(i)).unwrap();
    }
    for _ in 0..60 {
        publisher.try_publish(risk()).unwrap();
    }
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!(stats.sent_records, 510);

    let bodies = bodies(&server.received_requests().await.unwrap());
    let mut snapshots = 0;
    let mut risk_rows = 0;
    for b in &bodies {
        let s = b["snapshots"].as_array().unwrap().len();
        let r = b["risk"].as_array().unwrap().len();
        assert!(
            s <= 200 && r <= 50,
            "batch exceeds Worker caps: {s} snapshots, {r} risk"
        );
        snapshots += s;
        risk_rows += r;
    }
    assert_eq!((snapshots, risk_rows), (450, 60));
}

#[tokio::test]
async fn oversized_batches_are_split_under_worker_body_limit() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    // Max-length strings of control characters: each escapes to 6 JSON bytes (`\u0001`), so 200
    // valid snapshots serialise to well over the Worker's 256 KiB body limit.
    for i in 1..=200 {
        let mut s = snapshot(i);
        s.host = "\u{1}".repeat(128);
        s.venue = "\u{1}".repeat(64);
        publisher.try_publish(s).unwrap();
    }
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!((stats.sent_records, stats.lost_records), (200, 0));

    let requests = server.received_requests().await.unwrap();
    assert!(requests.len() >= 2, "oversized batch must be split");
    for r in &requests {
        assert!(
            r.body.len() <= TELEMETRY_MAX_BYTES,
            "request body {} bytes",
            r.body.len()
        );
    }
}

#[tokio::test]
async fn a_2xx_that_is_not_the_worker_is_a_failed_batch_not_a_delivery() {
    let server = MockServer::start().await;
    // E.g. an access-login page or a misrouted URL answering 200 with HTML.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<html>Sign in</html>"))
        .expect(1)
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    publisher.try_publish(snapshot(1)).unwrap();
    publisher.try_publish(risk()).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!(
        (stats.sent_records, stats.lost_records, stats.failed_batches),
        (0, 2, 1)
    );
}

#[tokio::test]
async fn a_worker_confirming_fewer_rows_than_sent_is_a_failed_batch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "ok": true, "ingested": { "snapshots": 1, "markouts": 0, "risk": 0 }
        })))
        .mount(&server)
        .await;

    let publisher = TelemetryPublisher::spawn(config(&server)).unwrap();
    publisher.try_publish(snapshot(1)).unwrap();
    publisher.try_publish(snapshot(2)).unwrap();
    let stats = publisher.shutdown(Duration::from_secs(5)).await;
    assert_eq!((stats.sent_records, stats.lost_records), (0, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_deadline_accounts_every_record_exactly_once() {
    // Responses land right around the deadline, so some shutdowns abort a sender that is
    // finishing a POST on another worker thread.
    for delay_ms in [80u64, 95, 100, 105, 120] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(Ingests {
                delay: Duration::from_millis(delay_ms),
            })
            .mount(&server)
            .await;
        let mut cfg = config(&server);
        cfg.linger = Duration::ZERO;
        let publisher = TelemetryPublisher::spawn(cfg).unwrap();
        for i in 1..=5 {
            publisher.try_publish(snapshot(i)).unwrap();
        }
        let stats = publisher.shutdown(Duration::from_millis(100)).await;
        assert_eq!(stats.enqueued, 5);
        assert_eq!(
            stats.sent_records + stats.lost_records,
            stats.enqueued,
            "delay {delay_ms}ms: {stats:?}"
        );
    }
}

#[tokio::test]
async fn a_retry_policy_or_timeout_that_cannot_send_is_rejected_at_start() {
    let server = MockServer::start().await;
    let mut cfg = config(&server);
    cfg.retry.max_attempts = 0;
    assert!(TelemetryPublisher::spawn(cfg).is_err());

    let mut cfg = config(&server);
    cfg.http_timeout = Duration::ZERO;
    assert!(TelemetryPublisher::spawn(cfg).is_err());
}

#[test]
fn splitting_a_batch_always_leaves_two_non_empty_halves_in_order() {
    let batch = |s: usize, m: usize, r: usize| {
        let mut b = TelemetryBatch::default();
        for i in 0..s {
            b.push(snapshot(i as i64 + 1).into());
        }
        for _ in 0..m {
            b.push(markout().into());
        }
        for _ in 0..r {
            b.push(risk().into());
        }
        b
    };
    let lens = |b: &TelemetryBatch| (b.snapshots.len(), b.markouts.len(), b.risk.len());

    // One record per array: halving each array separately would leave the first half empty.
    let (first, second) = batch(1, 0, 1).split_in_half();
    assert_eq!((lens(&first), lens(&second)), ((1, 0, 0), (0, 0, 1)));
    let (first, second) = batch(1, 1, 1).split_in_half();
    assert_eq!((lens(&first), lens(&second)), ((1, 1, 0), (0, 0, 1)));
    let (first, second) = batch(5, 0, 0).split_in_half();
    assert_eq!((lens(&first), lens(&second)), ((3, 0, 0), (2, 0, 0)));
    assert_eq!(first.snapshots[0].ts_ms, 1, "records keep their order");
    assert_eq!(second.snapshots[0].ts_ms, 4);
}
