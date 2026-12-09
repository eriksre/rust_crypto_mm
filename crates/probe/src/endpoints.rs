//! `mm probe endpoints`: resolve every IP behind each candidate and fingerprint each IP.
//!
//! Per IP, sequentially (so samples don't compete with each other):
//! 1. `samples` fresh connections -> TCP connect and TLS handshake times.
//! 2. Keep-alive requests on one connection -> time to first byte. The first request on a
//!    connection is reported separately from the warm ones (servers often do lazy work there).
//!    Warm TTFB minus TCP connect RTT approximates the edge->origin leg behind a CDN.
//! 3. For `ws(s)://` targets, `samples` RFC 6455 upgrades -> time to `101`.
//! 4. Headers of the first response -> edge provider / PoP / rate-limit state; time endpoint
//!    bodies -> server clock offset and timestamp resolution.
//!
//! Different IPs run concurrently under one semaphore; every failure is kept with its stage.
//! A phase stops after [`MAX_CONSECUTIVE_FAILURES`] failures in a row so a blackholed IP costs
//! a couple of timeouts, not one per sample.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use mm_core::{MonotonicClock, VenueId};
use mm_ingest::{WsTransport, default_tls_config};
use rustls::ClientConfig;
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::aws::{AwsMatch, AwsRanges};
use crate::catalog::{Candidate, EndpointRole};
use crate::conn::{open_conn, probe_socket_config};
use crate::fingerprint::{Fingerprint, fingerprint};
use crate::http1::{HttpConn, HttpLimits, HttpRequest, ws_upgrade_headers};
use crate::resolve::{AddrFamily, resolve_all};
use crate::servertime::{
    ClockEstimate, ClockSample, TimeSpec, estimate_offset, extract_server_time,
};
use crate::stage::{FailureKind, SampleFailure, Stage, StageError, snippet};
use crate::stats::NsSummary;
use crate::target::Target;

/// Consecutive failures after which the keep-alive or upgrade phase gives up on an IP.
pub const MAX_CONSECUTIVE_FAILURES: u32 = 2;

#[derive(Debug, Clone)]
pub struct EndpointProbeConfig {
    pub samples: u32,
    pub dns_rounds: u32,
    pub family: AddrFamily,
    /// Maximum IP probes in flight.
    pub concurrency: usize,
    /// Budget for each individual stage (DNS round, connect, handshake, request).
    pub stage_timeout: Duration,
    pub max_ips_per_host: usize,
    pub ws_upgrade: bool,
    /// Host (lowercase, IPv6 without brackets) -> addresses to probe instead of DNS
    /// (`--resolve host=ip[:port][;ip...]`).
    pub pinned: HashMap<String, Vec<PinnedAddr>>,
}

/// A pinned address; `port: None` means "use the candidate URL's port".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinnedAddr {
    pub ip: IpAddr,
    pub port: Option<u16>,
}

impl std::str::FromStr for PinnedAddr {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        if let Ok(ip) = s.parse::<IpAddr>() {
            return Ok(Self { ip, port: None });
        }
        s.parse::<SocketAddr>()
            .map(|a| Self {
                ip: a.ip(),
                port: Some(a.port()),
            })
            .map_err(|_| format!("'{s}' is not an IP or IP:port"))
    }
}

impl Default for EndpointProbeConfig {
    fn default() -> Self {
        Self {
            samples: 5,
            dns_rounds: 3,
            family: AddrFamily::V4,
            concurrency: 16,
            stage_timeout: Duration::from_secs(3),
            max_ips_per_host: 16,
            ws_upgrade: true,
            pinned: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IpSource {
    Dns,
    Pinned,
}

#[derive(Debug, Clone, Serialize)]
pub struct EndpointReport {
    pub venue: Option<VenueId>,
    pub url: String,
    pub host: String,
    pub port: u16,
    pub role: EndpointRole,
    pub note: String,
    pub ip_source: IpSource,
    pub dns_error: Option<StageError>,
    pub dns_rounds_ok: u32,
    pub dns_rounds_failed: u32,
    /// Resolved addresses skipped by `--family`.
    pub ips_filtered_out: Vec<IpAddr>,
    /// Resolved addresses skipped by `max_ips_per_host`.
    pub ips_truncated: Vec<SocketAddr>,
    /// Sorted by [`IpReport::rank_key`]: fastest warm TTFB first, then TCP-only, then dead IPs.
    pub per_ip: Vec<IpReport>,
}

impl EndpointReport {
    /// Fastest IP with at least a successful TCP connect.
    pub fn best_ip(&self) -> Option<&IpReport> {
        self.per_ip.first().filter(|ip| ip.rank_key().0 < 2)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IpReport {
    pub addr: SocketAddr,
    pub aws: Option<AwsMatch>,
    pub tcp_connect: Option<NsSummary>,
    pub tls_handshake: Option<NsSummary>,
    /// TTFB of the first request on a new connection.
    pub http_first_request: Option<NsSummary>,
    /// TTFB of keep-alive requests on an already-used connection.
    pub http_warm: Option<NsSummary>,
    pub http_status: Option<u16>,
    /// `http_warm.p50 - tcp_connect.p50`: time spent behind the TCP terminator (CDN edge ->
    /// origin and server processing). Near zero means the TCP peer is the origin.
    pub behind_edge_ns: Option<i64>,
    pub keepalive_reconnects: u32,
    pub ws_upgrade: Option<NsSummary>,
    pub ws_upgrade_status: Option<u16>,
    pub fingerprint: Option<Fingerprint>,
    pub clock: Option<ClockEstimate>,
    pub failures: Vec<SampleFailure>,
}

impl IpReport {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            aws: None,
            tcp_connect: None,
            tls_handshake: None,
            http_first_request: None,
            http_warm: None,
            http_status: None,
            behind_edge_ns: None,
            keepalive_reconnects: 0,
            ws_upgrade: None,
            ws_upgrade_status: None,
            fingerprint: None,
            clock: None,
            failures: Vec::new(),
        }
    }

    /// Ranking key `(tier, p50_ns)`: tier 0 ranks by warm TTFB, tier 1 (no HTTP answer) by
    /// TCP connect, tier 2 never connected. Metrics are only compared within a tier.
    pub fn rank_key(&self) -> (u8, u64) {
        match (self.http_warm, self.tcp_connect) {
            (Some(w), _) => (0, w.p50_ns),
            (None, Some(t)) => (1, t.p50_ns),
            (None, None) => (2, u64::MAX),
        }
    }
}

/// Shared, read-only context for one probe run.
pub struct ProbeContext {
    pub cfg: EndpointProbeConfig,
    pub clock: MonotonicClock,
    pub tls: Arc<ClientConfig>,
    pub aws: Option<Arc<AwsRanges>>,
}

impl ProbeContext {
    pub fn new(cfg: EndpointProbeConfig, aws: Option<Arc<AwsRanges>>) -> Self {
        Self {
            cfg,
            clock: MonotonicClock::new(),
            tls: default_tls_config(),
            aws,
        }
    }
}

/// Probes every candidate on every resolved IP.
pub async fn probe_endpoints(
    ctx: Arc<ProbeContext>,
    candidates: Vec<Candidate>,
) -> Vec<EndpointReport> {
    let sem = Arc::new(Semaphore::new(ctx.cfg.concurrency.max(1)));

    // 1. Resolve each distinct (host, port) once.
    let mut hosts: Vec<(String, u16)> = Vec::new();
    let mut seen = HashSet::new();
    for c in &candidates {
        let key = (c.target.host.clone(), c.target.port);
        if seen.insert(key.clone()) {
            hosts.push(key);
        }
    }
    let mut dns_tasks = JoinSet::new();
    for (host, port) in hosts {
        let ctx = ctx.clone();
        let sem = sem.clone();
        dns_tasks.spawn(async move {
            let _permit = sem.acquire_owned().await.expect("semaphore never closed");
            let res = if let Some(pins) = ctx.cfg.pinned.get(&host) {
                let addrs: Vec<SocketAddr> = pins
                    .iter()
                    .map(|p| SocketAddr::new(p.ip, p.port.unwrap_or(port)))
                    .collect();
                Ok((addrs, Vec::new(), 0, 0, IpSource::Pinned))
            } else {
                resolve_all(
                    &host,
                    port,
                    ctx.cfg.dns_rounds,
                    ctx.cfg.stage_timeout,
                    ctx.cfg.family,
                )
                .await
                .map(|r| {
                    let addrs: Vec<SocketAddr> =
                        r.ips.iter().map(|ip| SocketAddr::new(*ip, port)).collect();
                    (
                        addrs,
                        r.filtered_out,
                        r.rounds_ok,
                        r.rounds_failed,
                        IpSource::Dns,
                    )
                })
            };
            ((host, port), res)
        });
    }
    let mut resolved = HashMap::new();
    while let Some(joined) = dns_tasks.join_next().await {
        let (key, res) = joined.expect("DNS task panicked");
        resolved.insert(key, res);
    }

    // 2. Build reports and fan out one probe per (candidate, IP).
    let mut reports: Vec<EndpointReport> = Vec::with_capacity(candidates.len());
    let mut ip_tasks = JoinSet::new();
    for (idx, cand) in candidates.into_iter().enumerate() {
        let key = (cand.target.host.clone(), cand.target.port);
        let mut report = EndpointReport {
            venue: cand.venue,
            url: cand.target.url.clone(),
            host: cand.target.host.clone(),
            port: cand.target.port,
            role: cand.role,
            note: cand.note.clone(),
            ip_source: IpSource::Dns,
            dns_error: None,
            dns_rounds_ok: 0,
            dns_rounds_failed: 0,
            ips_filtered_out: Vec::new(),
            ips_truncated: Vec::new(),
            per_ip: Vec::new(),
        };
        match resolved.get(&key).expect("every host was resolved") {
            Err(err) => {
                debug!(host = %cand.target.host, error = %err, "endpoint DNS failed");
                report.dns_error = Some(err.clone());
            }
            Ok((addrs, filtered, ok, failed, source)) => {
                report.ip_source = *source;
                report.dns_rounds_ok = *ok;
                report.dns_rounds_failed = *failed;
                report.ips_filtered_out = filtered.clone();
                let keep = addrs.len().min(ctx.cfg.max_ips_per_host.max(1));
                report.ips_truncated = addrs[keep..].to_vec();
                for &addr in &addrs[..keep] {
                    let ctx = ctx.clone();
                    let sem = sem.clone();
                    let target = cand.target.clone();
                    let time = cand.time.clone();
                    ip_tasks.spawn(async move {
                        let _permit = sem.acquire_owned().await.expect("semaphore never closed");
                        let r = probe_addr(&ctx, &target, addr, time.as_ref()).await;
                        (idx, r)
                    });
                }
            }
        }
        reports.push(report);
    }
    while let Some(joined) = ip_tasks.join_next().await {
        let (idx, ip_report) = joined.expect("IP probe task panicked");
        reports[idx].per_ip.push(ip_report);
    }
    for r in &mut reports {
        r.per_ip.sort_by_key(IpReport::rank_key);
    }
    reports
}

/// Probes one target pinned to one socket address. See the module docs for the stage sequence.
pub async fn probe_addr(
    ctx: &ProbeContext,
    target: &Target,
    addr: SocketAddr,
    time: Option<&TimeSpec>,
) -> IpReport {
    let cfg = &ctx.cfg;
    let ip = addr.ip();
    let socket = probe_socket_config(cfg.stage_timeout);
    let samples = cfg.samples.max(1);
    let mut report = IpReport::new(addr);
    report.aws = ctx.aws.as_ref().and_then(|a| a.lookup(ip));

    // 1. Fresh connections: TCP + TLS timings. Keep the last one for keep-alive requests, but
    //    only if it is the newest attempt: after a later failure it is stale, not fresh.
    let mut tcp = Vec::new();
    let mut tls = Vec::new();
    let mut conn: Option<HttpConn<WsTransport>> = None;
    let mut consecutive_failures = 0u32;
    for i in 0..samples {
        if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            break;
        }
        match open_conn(target, addr, &socket, &ctx.tls, &ctx.clock).await {
            Ok(c) => {
                consecutive_failures = 0;
                tcp.push(c.tcp_connect_ns);
                if let Some(t) = c.tls_handshake_ns {
                    tls.push(t);
                }
                conn = Some(HttpConn::new(c.stream));
            }
            Err(error) => {
                warn!(host = %target.host, %addr, sample = i, %error, "probe connect failed");
                report.failures.push(SampleFailure {
                    sample: Some(i),
                    error,
                });
                consecutive_failures += 1;
                conn = None;
            }
        }
    }
    report.tcp_connect = NsSummary::from_samples(&tcp);
    report.tls_handshake = NsSummary::from_samples(&tls);
    if tcp.is_empty() {
        return report;
    }

    // 2. Keep-alive requests.
    let host_header = target.host_header();
    let mut fresh = true;
    let mut first_req = Vec::new();
    let mut warm = Vec::new();
    let mut clock_samples = Vec::new();
    let mut time_failure_logged = false;
    let mut consecutive_failures = 0u32;
    let max_attempts = samples * 2 + 1;
    for attempt in 0..max_attempts {
        if warm.len() as u32 >= samples || consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            break;
        }
        if conn.is_none() {
            match open_conn(target, addr, &socket, &ctx.tls, &ctx.clock).await {
                Ok(c) => {
                    report.keepalive_reconnects += 1;
                    conn = Some(HttpConn::new(c.stream));
                    fresh = true;
                }
                Err(error) => {
                    report.failures.push(SampleFailure {
                        sample: Some(attempt),
                        error,
                    });
                    consecutive_failures += 1;
                    continue;
                }
            }
        }
        let c = conn.as_mut().expect("connection ensured above");
        let req = HttpRequest {
            method: "GET",
            path: &target.path_and_query,
            host_header: &host_header,
            extra_headers: &[],
            body: &[],
        };
        match c
            .round_trip(
                &req,
                HttpLimits::default(),
                &ctx.clock,
                cfg.stage_timeout,
                Stage::HttpRequest,
            )
            .await
        {
            Ok((resp, timing)) => {
                consecutive_failures = 0;
                if fresh {
                    first_req.push(timing.ttfb_ns());
                } else {
                    warm.push(timing.ttfb_ns());
                }
                fresh = false;
                if report.fingerprint.is_none() {
                    report.fingerprint = Some(fingerprint(&resp.headers));
                    report.http_status = Some(resp.status);
                }
                if let Some(spec) = time {
                    if resp.status == 200 {
                        match extract_server_time(&resp.body, spec) {
                            Ok(stamp) => clock_samples.push(ClockSample {
                                sent_wall_ns: ctx.clock.mono_to_wall_ns(timing.sent_mono_ns),
                                recv_wall_ns: ctx.clock.mono_to_wall_ns(timing.first_byte_mono_ns),
                                server: stamp,
                            }),
                            Err(reason) if !time_failure_logged => {
                                time_failure_logged = true;
                                report.failures.push(SampleFailure {
                                    sample: Some(attempt),
                                    error: StageError::new(
                                        Stage::ServerTime,
                                        FailureKind::Protocol,
                                        reason,
                                    ),
                                });
                            }
                            Err(_) => {}
                        }
                    } else if !time_failure_logged {
                        time_failure_logged = true;
                        report.failures.push(SampleFailure {
                            sample: Some(attempt),
                            error: StageError::new(
                                Stage::ServerTime,
                                FailureKind::HttpStatus,
                                format!(
                                    "time endpoint returned HTTP {}: {}",
                                    resp.status,
                                    snippet(&resp.body, 160)
                                ),
                            ),
                        });
                    }
                }
                if !resp.reusable {
                    conn = None;
                }
            }
            Err(error) => {
                report.failures.push(SampleFailure {
                    sample: Some(attempt),
                    error,
                });
                consecutive_failures += 1;
                conn = None;
            }
        }
    }
    report.http_first_request = NsSummary::from_samples(&first_req);
    report.http_warm = NsSummary::from_samples(&warm);
    report.clock = estimate_offset(&clock_samples);
    if let (Some(w), Some(t)) = (report.http_warm, report.tcp_connect) {
        report.behind_edge_ns = Some(w.p50_ns as i64 - t.p50_ns as i64);
    }
    drop(conn);

    // 3. WebSocket upgrades.
    if target.scheme.is_ws() && cfg.ws_upgrade {
        let mut upgrades = Vec::new();
        let mut consecutive_failures = 0u32;
        for i in 0..samples {
            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                break;
            }
            match ws_upgrade_once(ctx, target, addr, &host_header).await {
                Ok((status, ttfb, headers)) => {
                    report.ws_upgrade_status = Some(status);
                    if report.fingerprint.is_none() {
                        report.fingerprint = Some(fingerprint(&headers));
                    }
                    if status == 101 {
                        consecutive_failures = 0;
                        upgrades.push(ttfb);
                    } else {
                        // A refused upgrade will be refused again; stop like any other failure.
                        consecutive_failures += 1;
                        report.failures.push(SampleFailure {
                            sample: Some(i),
                            error: StageError::new(
                                Stage::WsUpgrade,
                                FailureKind::HttpStatus,
                                format!("upgrade answered HTTP {status}"),
                            ),
                        });
                    }
                }
                Err(error) => {
                    consecutive_failures += 1;
                    report.failures.push(SampleFailure {
                        sample: Some(i),
                        error,
                    });
                }
            }
        }
        report.ws_upgrade = NsSummary::from_samples(&upgrades);
    }

    report
}

async fn ws_upgrade_once(
    ctx: &ProbeContext,
    target: &Target,
    addr: SocketAddr,
    host_header: &str,
) -> Result<(u16, u64, Vec<(String, String)>), StageError> {
    let socket = probe_socket_config(ctx.cfg.stage_timeout);
    let c = open_conn(target, addr, &socket, &ctx.tls, &ctx.clock).await?;
    let mut conn = HttpConn::new(c.stream);
    let key = tokio_tungstenite::tungstenite::handshake::client::generate_key();
    let hdrs = ws_upgrade_headers(&key);
    let extra: Vec<(&str, &str)> = hdrs.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let req = HttpRequest {
        method: "GET",
        path: &target.path_and_query,
        host_header,
        extra_headers: &extra,
        body: &[],
    };
    let (resp, timing) = conn
        .round_trip(
            &req,
            HttpLimits::default(),
            &ctx.clock,
            ctx.cfg.stage_timeout,
            Stage::WsUpgrade,
        )
        .await?;
    Ok((resp.status, timing.ttfb_ns(), resp.headers))
}
