//! `mm probe endpoints` behavior against local mock servers: one hostname pinned to four
//! "IPs" (a fast origin, a slow origin, a refused port, a blackhole) must yield per-IP stage
//! timings, correct ranking, attributed failures, header fingerprints, and clock offset.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::{MockReq, MockResp, now_ms, refused_addr, spawn_blackhole, spawn_http};
use mm_core::VenueId;
use mm_probe::catalog::{Candidate, EndpointRole};
use mm_probe::endpoints::{
    EndpointProbeConfig, IpSource, MAX_CONSECUTIVE_FAILURES, PinnedAddr, ProbeContext,
    probe_endpoints,
};
use mm_probe::fingerprint::{Edge, RateLimitField};
use mm_probe::resolve::AddrFamily;
use mm_probe::servertime::{TimeSpec, TimeUnit};
use mm_probe::stage::{FailureKind, Stage};
use mm_probe::target::Target;

const SERVER_AHEAD_MS: i64 = 250;

fn venue_handler(req: &MockReq) -> MockResp {
    if req.is_upgrade() {
        return MockResp::upgrade();
    }
    match req.path.as_str() {
        "/time" => MockResp::new(
            200,
            format!(r#"{{"serverTime":{}}}"#, now_ms() + SERVER_AHEAD_MS),
        )
        .header("Content-Type", "application/json")
        .header("Server", "cloudflare")
        .header("CF-RAY", "8f1a2b3c4d5e6f70-NRT")
        .header("X-MBX-USED-WEIGHT-1M", "7"),
        _ => MockResp::new(400, "plain GET on a WS path"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_ip_fanout_ranks_attributes_and_fingerprints() {
    let fast = spawn_http(venue_handler).await;
    let slow = spawn_http(|r| venue_handler(r).delay(Duration::from_millis(30))).await;
    let refused = refused_addr().await;
    let blackhole = spawn_blackhole().await;

    let pin = |a: std::net::SocketAddr| PinnedAddr {
        ip: a.ip(),
        port: Some(a.port()),
    };
    let mut pinned = HashMap::new();
    pinned.insert(
        "venue.mock".to_string(),
        vec![pin(refused), pin(slow), pin(blackhole), pin(fast)],
    );
    let samples = 5;
    let cfg = EndpointProbeConfig {
        samples,
        dns_rounds: 1,
        family: AddrFamily::V4,
        concurrency: 8,
        stage_timeout: Duration::from_millis(300),
        max_ips_per_host: 16,
        ws_upgrade: true,
        pinned,
    };
    let candidates = vec![
        Candidate {
            venue: Some(VenueId::BinanceFutures),
            target: Target::parse("http://venue.mock/time").unwrap(),
            role: EndpointRole::Primary,
            note: String::new(),
            time: Some(TimeSpec::new("/serverTime", TimeUnit::Ms)),
        },
        Candidate {
            venue: Some(VenueId::BinanceFutures),
            target: Target::parse("ws://venue.mock/ws").unwrap(),
            role: EndpointRole::WsApi,
            note: String::new(),
            time: None,
        },
    ];

    let reports = probe_endpoints(Arc::new(ProbeContext::new(cfg, None)), candidates).await;
    assert_eq!(reports.len(), 2);
    let rest = &reports[0];
    assert_eq!(rest.ip_source, IpSource::Pinned);
    assert_eq!(rest.per_ip.len(), 4, "every pinned address is probed");

    // Ranking: answered IPs by warm TTFB, then TCP-only (blackhole), then never connected.
    let order: Vec<_> = rest.per_ip.iter().map(|ip| ip.addr).collect();
    assert_eq!(order, vec![fast, slow, blackhole, refused]);
    assert_eq!(rest.best_ip().unwrap().addr, fast);

    // Fast origin: full per-stage samples, keep-alive reused, no failures.
    let f = &rest.per_ip[0];
    assert_eq!(f.tcp_connect.unwrap().n, samples as usize);
    assert!(f.tls_handshake.is_none(), "plain http has no TLS stage");
    assert_eq!(f.http_first_request.unwrap().n, 1);
    assert_eq!(f.http_warm.unwrap().n, samples as usize);
    assert_eq!(f.http_status, Some(200));
    assert_eq!(f.keepalive_reconnects, 0);
    assert!(f.failures.is_empty(), "{:?}", f.failures);

    // Header fingerprint: Cloudflare PoP and Binance-style weight header.
    let fp = f.fingerprint.as_ref().unwrap();
    assert_eq!(
        fp.edge,
        Edge::Cloudflare {
            colo: Some("NRT".into())
        }
    );
    let w = fp
        .rate_limits
        .iter()
        .find(|h| h.name == "x-mbx-used-weight-1m")
        .unwrap();
    assert_eq!(
        (w.field, w.window.as_deref(), w.numeric),
        (RateLimitField::Used, Some("1m"), Some(7))
    );

    // Server clock 250 ms ahead (truncated to ms): estimate must bracket it.
    let clock = f.clock.unwrap();
    let err_ns = (clock.offset_ns - SERVER_AHEAD_MS * 1_000_000).unsigned_abs();
    assert!(
        err_ns <= clock.uncertainty_ns + 2_000_000,
        "offset {} ns, uncertainty {} ns",
        clock.offset_ns,
        clock.uncertainty_ns
    );
    assert_eq!(clock.effective_resolution_ns, 1_000_000);

    // Slow origin: same TCP terminator speed, 30 ms more behind it.
    let s = &rest.per_ip[1];
    assert!(s.http_warm.unwrap().p50_ns >= 30_000_000);
    assert!(s.behind_edge_ns.unwrap() >= 25_000_000);
    assert!(f.behind_edge_ns.unwrap() < 25_000_000);

    // Blackhole: connects, never answers; warm phase gives up after two timeouts.
    let b = &rest.per_ip[2];
    assert_eq!(b.tcp_connect.unwrap().n, samples as usize);
    assert!(b.http_warm.is_none());
    assert_eq!(b.failures.len(), 2);
    assert!(
        b.failures
            .iter()
            .all(|x| x.error.stage == Stage::HttpRequest && x.error.kind == FailureKind::Timeout)
    );

    // Refused: connect attempts stop after the consecutive-failure limit, each attributed to
    // the TCP stage.
    let r = &rest.per_ip[3];
    assert!(r.tcp_connect.is_none());
    assert_eq!(r.failures.len(), MAX_CONSECUTIVE_FAILURES as usize);
    assert!(
        r.failures
            .iter()
            .all(|x| x.error.stage == Stage::TcpConnect && x.error.kind == FailureKind::Refused)
    );

    // WS candidate on the same pinned set: upgrade timed on the live origins.
    let ws = &reports[1];
    let wf = ws.per_ip.iter().find(|ip| ip.addr == fast).unwrap();
    assert_eq!(wf.ws_upgrade_status, Some(101));
    assert_eq!(wf.ws_upgrade.unwrap().n, samples as usize);
    let wr = ws.per_ip.iter().find(|ip| ip.addr == refused).unwrap();
    assert!(wr.ws_upgrade.is_none());
}

#[tokio::test]
async fn dns_failure_is_reported_not_dropped() {
    // An IPv6 literal under an IPv4-only family fails resolution without any network I/O.
    let cfg = EndpointProbeConfig {
        samples: 1,
        dns_rounds: 1,
        family: AddrFamily::V4,
        ..EndpointProbeConfig::default()
    };
    let candidates = vec![Candidate {
        venue: None,
        target: Target::parse("http://[::1]/").unwrap(),
        role: EndpointRole::Custom,
        note: String::new(),
        time: None,
    }];
    let reports = probe_endpoints(Arc::new(ProbeContext::new(cfg, None)), candidates).await;
    assert_eq!(reports.len(), 1);
    let err = reports[0].dns_error.as_ref().expect("DNS error recorded");
    assert_eq!(err.stage, Stage::Dns);
    assert!(reports[0].per_ip.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_ws_upgrades_stop_after_consecutive_failures() {
    // The origin answers HTTP but rejects every upgrade with 403.
    let addr = spawn_http(|req: &MockReq| {
        if req.is_upgrade() {
            MockResp::new(403, "forbidden")
        } else {
            MockResp::new(200, "{}")
        }
    })
    .await;
    let mut pinned = HashMap::new();
    pinned.insert(
        "ws.mock".to_string(),
        vec![PinnedAddr {
            ip: addr.ip(),
            port: Some(addr.port()),
        }],
    );
    let cfg = EndpointProbeConfig {
        samples: 6,
        dns_rounds: 1,
        stage_timeout: Duration::from_millis(1000),
        pinned,
        ..EndpointProbeConfig::default()
    };
    let reports = probe_endpoints(
        Arc::new(ProbeContext::new(cfg, None)),
        vec![Candidate {
            venue: None,
            target: Target::parse("ws://ws.mock/stream").unwrap(),
            role: EndpointRole::WsApi,
            note: String::new(),
            time: None,
        }],
    )
    .await;
    let ip = &reports[0].per_ip[0];
    assert_eq!(ip.ws_upgrade_status, Some(403));
    assert!(ip.ws_upgrade.is_none());
    let upgrade_failures: Vec<_> = ip
        .failures
        .iter()
        .filter(|f| f.error.stage == Stage::WsUpgrade)
        .collect();
    assert_eq!(upgrade_failures.len(), MAX_CONSECUTIVE_FAILURES as usize);
    assert!(
        upgrade_failures
            .iter()
            .all(|f| f.error.kind == FailureKind::HttpStatus)
    );
}
