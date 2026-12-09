//! `mm probe ws-race`: N simultaneous WebSocket connections to candidate endpoints or pinned
//! IPs for one venue, fed through the production venue parser, with per-event winner
//! attribution and microsecond lead/lag distributions.
//!
//! Each contender is a task that stamps the monotonic clock right after the socket read (before
//! decompression or parsing), parses with the venue adapter, and sends the frame's distinct
//! event keys to a single tracker task over a bounded channel. A full channel drops the
//! arrival and counts it per contender; a non-zero count means attribution is incomplete.

pub mod tracker;

use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use flate2::read::GzDecoder;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use mm_core::{EventTimings, MonotonicClock, NormalizedEvent, SymbolRegistry, VenueId};
use mm_ingest::{
    ConnectionPlan, ParseOutcome, SocketConfig, VenueAdapter, WsStream, connect_ws, connect_ws_at,
    default_tls_config,
};
use serde::Serialize;
use tokio::sync::{mpsc, watch};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use url::Url;

use crate::resolve::{AddrFamily, resolve_all};
use crate::stage::snippet;
pub use tracker::{ContenderResult, MAX_CONTENDERS, RaceKey, RaceTracker, UsQuantiles};

/// Where a contender connects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ContenderEndpoint {
    /// The adapter's own URL `url_idx`, optionally on another `host[:port]`.
    Adapter {
        url_idx: usize,
        host: Option<String>,
    },
    /// A fully custom URL; subscriptions still come from the adapter.
    Url { url: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ContenderSpec {
    pub label: String,
    pub endpoint: ContenderEndpoint,
    /// Pin the TCP connection to this address (SNI / `Host` stay the URL host).
    pub addr: Option<SocketAddr>,
}

#[derive(Debug, Clone)]
pub struct RaceConfig {
    pub symbols: Vec<String>,
    pub duration: Duration,
    pub socket: SocketConfig,
    pub settle: Duration,
    pub pending_capacity: usize,
    pub channel_capacity: usize,
    pub plan_timeout: Duration,
    pub max_reconnect_backoff: Duration,
}

impl RaceConfig {
    pub fn new(symbols: Vec<String>, duration: Duration) -> Self {
        Self {
            symbols,
            duration,
            socket: SocketConfig::default(),
            settle: Duration::from_secs(5),
            pending_capacity: 262_144,
            channel_capacity: 65_536,
            plan_timeout: Duration::from_secs(10),
            max_reconnect_backoff: Duration::from_secs(5),
        }
    }
}

/// Distinct peer addresses recorded per contender; further new peers only set
/// [`ConnStats::peer_addrs_truncated`].
const MAX_RECORDED_PEERS: usize = 16;

/// Bound on a WebSocket `Close` sent while shutting down or abandoning a connection.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Default, Serialize)]
pub struct ConnStats {
    pub url: Option<String>,
    /// TCP peers this contender was connected to, distinct, in first-connect order.
    pub peer_addrs: Vec<SocketAddr>,
    /// More than [`MAX_RECORDED_PEERS`] distinct peers were seen; the rest are not listed.
    pub peer_addrs_truncated: bool,
    pub connects: u32,
    pub connect_failures: u32,
    pub disconnects: u32,
    /// TCP + TLS + WS handshake of the first successful connect.
    pub first_handshake_us: Option<f64>,
    pub frames: u64,
    pub events: u64,
    pub parse_errors: u64,
    pub control_frames: u64,
    pub channel_dropped: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContenderReport {
    pub label: String,
    pub endpoint: ContenderEndpoint,
    /// The pinned address, or for an unpinned contender the peer of its first successful
    /// connection (`conn.peer_addrs` lists every peer it used). `None` if it never connected.
    pub addr: Option<SocketAddr>,
    pub conn: ConnStats,
    pub race: ContenderResult,
}

#[derive(Debug, Clone, Serialize)]
pub struct RaceReport {
    pub venue: VenueId,
    pub symbols: Vec<String>,
    pub duration_s: f64,
    pub contested_keys: u64,
    pub uncontested_keys: u64,
    /// Contested keys whose earliest stamp was shared by several contenders.
    pub tied_keys: u64,
    pub evicted_incomplete: u64,
    pub same_contender_repeats: u64,
    /// Arrivals for keys already attributed (after the settle window or an eviction).
    pub late_arrivals: u64,
    /// Contender with the strictly highest win rate over at least 100 contested keys. `None` when
    /// no contender qualifies, none won a key outright, or several share the top rate.
    pub leader: Option<usize>,
    pub contenders: Vec<ContenderReport>,
}

/// Contested keys a contender must have delivered before it can be named the race leader.
const MIN_LEADER_CONTESTED_KEYS: u64 = 100;

/// See [`RaceReport::leader`]. Picking one of several tied contenders would report an
/// arbitrary (input-order) winner, so a tie has no leader.
fn race_leader(results: &[ContenderResult]) -> Option<usize> {
    let eligible: Vec<(&ContenderResult, f64)> = results
        .iter()
        .filter(|c| c.wins + c.losses + c.ties >= MIN_LEADER_CONTESTED_KEYS)
        .filter_map(|c| Some((c, c.win_rate?)))
        .collect();
    let &(best, best_rate) = eligible.iter().max_by(|a, b| a.1.total_cmp(&b.1))?;
    let tied = eligible
        .iter()
        .filter(|(_, rate)| *rate == best_rate)
        .count()
        > 1;
    (best.wins > 0 && !tied).then_some(best.contender)
}

struct Arrival {
    contender: u8,
    mono_ns: u64,
    keys: Vec<RaceKey>,
}

/// Runs the race for `cfg.duration` (or until `stop` resolves, e.g. Ctrl-C) and returns
/// per-contender attribution for whatever was observed.
pub async fn run_race(
    adapter: Arc<dyn VenueAdapter>,
    registry: Arc<SymbolRegistry>,
    specs: Vec<ContenderSpec>,
    cfg: RaceConfig,
    stop: impl std::future::Future<Output = ()>,
) -> Result<RaceReport, String> {
    if specs.is_empty() || specs.len() > MAX_CONTENDERS {
        return Err(format!(
            "need 1..={MAX_CONTENDERS} contenders, got {}",
            specs.len()
        ));
    }
    let clock = MonotonicClock::new();
    let tls = default_tls_config();
    let (tx, mut rx) = mpsc::channel::<Arrival>(cfg.channel_capacity.max(1));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let settle_ns = cfg.settle.as_nanos() as u64;
    let n = specs.len();
    let capacity = cfg.pending_capacity;

    let tracker_task = tokio::spawn(async move {
        let mut tracker = RaceTracker::new(n, capacity, settle_ns);
        while let Some(a) = rx.recv().await {
            for key in a.keys {
                tracker.record(key, a.contender as usize, a.mono_ns);
            }
        }
        tracker.finish()
    });

    let symbols = Arc::new(cfg.symbols.clone());
    let mut cfg = cfg;
    cfg.socket.offer_permessage_deflate = adapter.requires_permessage_deflate();
    let mut tasks = Vec::with_capacity(n);
    for (idx, spec) in specs.iter().enumerate() {
        let p = ContenderTask {
            idx: idx as u8,
            spec: spec.clone(),
            adapter: adapter.clone(),
            registry: registry.clone(),
            symbols: symbols.clone(),
            clock,
            tls: tls.clone(),
            tx: tx.clone(),
            cfg: cfg.clone(),
        };
        tasks.push(tokio::spawn(run_contender(p, shutdown_rx.clone())));
    }
    drop(tx);

    let started = clock.now_mono_ns();
    tokio::select! {
        _ = sleep(cfg.duration) => {}
        _ = stop => info!(venue = %adapter.venue_id(), "race stopped early; reporting partial results"),
    }
    let _ = shutdown_tx.send(true);
    let mut conn_stats = Vec::with_capacity(n);
    for t in tasks {
        conn_stats.push(
            t.await
                .map_err(|e| format!("contender task panicked: {e}"))?,
        );
    }
    let summary = tracker_task
        .await
        .map_err(|e| format!("tracker task panicked: {e}"))?;
    let duration_s = clock.now_mono_ns().saturating_sub(started) as f64 / 1e9;

    let leader = race_leader(&summary.contenders);

    let contenders = specs
        .into_iter()
        .zip(conn_stats)
        .zip(summary.contenders)
        .map(|((spec, conn), race)| ContenderReport {
            label: spec.label,
            endpoint: spec.endpoint,
            addr: spec.addr.or_else(|| conn.peer_addrs.first().copied()),
            conn,
            race,
        })
        .collect();

    Ok(RaceReport {
        venue: adapter.venue_id(),
        symbols: cfg.symbols,
        duration_s,
        contested_keys: summary.contested_keys,
        uncontested_keys: summary.uncontested_keys,
        tied_keys: summary.tied_keys,
        evicted_incomplete: summary.evicted_incomplete,
        same_contender_repeats: summary.same_contender_repeats,
        late_arrivals: summary.late_arrivals,
        leader,
        contenders,
    })
}

struct ContenderTask {
    idx: u8,
    spec: ContenderSpec,
    adapter: Arc<dyn VenueAdapter>,
    registry: Arc<SymbolRegistry>,
    symbols: Arc<Vec<String>>,
    clock: MonotonicClock,
    tls: Arc<rustls::ClientConfig>,
    tx: mpsc::Sender<Arrival>,
    cfg: RaceConfig,
}

async fn run_contender(p: ContenderTask, mut shutdown: watch::Receiver<bool>) -> ConnStats {
    let venue = p.adapter.venue_id();
    let label = p.spec.label.clone();
    let mut stats = ConnStats::default();
    let initial_backoff = Duration::from_millis(250);
    let mut backoff = initial_backoff;
    let mut attempt: u32 = 0;
    let mut parsed: Vec<NormalizedEvent> = Vec::with_capacity(32);
    let mut last_warn_mono: u64 = 0;

    while !*shutdown.borrow() {
        attempt += 1;
        let connected = tokio::select! {
            res = connect_once(&p) => res,
            _ = shutdown.changed() => break,
        };
        let Connected {
            ws,
            url,
            plan,
            handshake_ns,
            peer,
        } = match connected {
            Ok(v) => v,
            Err(reason) => {
                stats.connect_failures += 1;
                warn!(venue = %venue, contender = %label, attempt, sleep_ms = backoff.as_millis() as u64, reason = %reason, "race contender connect failed");
                stats.last_error = Some(reason);
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    break;
                }
                backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.idx);
                continue;
            }
        };
        stats.connects += 1;
        stats.url = Some(url);
        if !stats.peer_addrs.contains(&peer) {
            if stats.peer_addrs.len() < MAX_RECORDED_PEERS {
                stats.peer_addrs.push(peer);
            } else {
                stats.peer_addrs_truncated = true;
            }
        }
        if stats.first_handshake_us.is_none() {
            stats.first_handshake_us = Some(handshake_ns as f64 / 1_000.0);
        }
        let (mut sink, mut stream) = ws.split();

        let subscribed = tokio::select! {
            r = subscribe(&p, &plan, &mut sink, &mut stream) => r,
            _ = shutdown.changed() => {
                close_bounded(&mut sink, &label).await;
                break;
            }
        };
        if let Err(reason) = subscribed {
            stats.connect_failures += 1;
            warn!(venue = %venue, contender = %label, attempt, reason = %reason, "race contender subscribe failed");
            stats.last_error = Some(reason);
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                break;
            }
            backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.idx);
            continue;
        }
        info!(venue = %venue, contender = %label, "race contender connected");
        backoff = initial_backoff;
        attempt = 0;

        let hb_enabled = plan.heartbeat_interval.is_some() && plan.ping_message.is_some();
        let mut hb = interval(plan.heartbeat_interval.unwrap_or(Duration::from_secs(3600)));
        hb.set_missed_tick_behavior(MissedTickBehavior::Delay);
        hb.tick().await;

        let send_limit = p.cfg.socket.handshake_timeout;
        let mut shutting_down = false;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        close_bounded(&mut sink, &label).await;
                        shutting_down = true;
                        break;
                    }
                }
                _ = hb.tick(), if hb_enabled => {
                    if let Some(ping) = &plan.ping_message
                        && let Err(e) = send_bounded(&mut sink, Message::Text(ping.clone().into()), send_limit, "heartbeat").await
                    {
                        stats.last_error = Some(e);
                        break;
                    }
                }
                msg = stream.next() => {
                    // Stamp before decompression or parsing.
                    let wire_mono = p.clock.now_mono_ns();
                    let payload: Vec<u8> = match msg {
                        Some(Ok(Message::Text(t))) => t.as_bytes().to_vec(),
                        Some(Ok(Message::Binary(b))) => {
                            if p.adapter.needs_gzip_decompress() {
                                match gunzip_bounded(&b, p.cfg.socket.max_frame_size) {
                                    Ok(v) => v,
                                    Err(e) => {
                                        stats.parse_errors += 1;
                                        stats.last_error = Some(e);
                                        continue;
                                    }
                                }
                            } else {
                                b.to_vec()
                            }
                        }
                        Some(Ok(Message::Ping(x))) => {
                            if let Err(e) = send_bounded(&mut sink, Message::Pong(x), send_limit, "pong").await {
                                stats.last_error = Some(e);
                                break;
                            }
                            continue;
                        }
                        Some(Ok(Message::Close(frame))) => {
                            stats.last_error = Some(format!("closed by remote: {frame:?}"));
                            break;
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(e)) => {
                            stats.last_error = Some(format!("stream error: {e}"));
                            break;
                        }
                        None => {
                            stats.last_error = Some("stream ended".to_string());
                            break;
                        }
                    };
                    stats.frames += 1;
                    if let Some(pong) = p.adapter.pong_response(&payload) {
                        stats.control_frames += 1;
                        if let Err(e) = send_bounded(&mut sink, Message::Text(pong.into()), send_limit, "app pong").await {
                            stats.last_error = Some(e);
                            break;
                        }
                        continue;
                    }
                    parsed.clear();
                    let timings = EventTimings::from_wire(wire_mono, p.clock.mono_to_wall_ns(wire_mono), p.idx);
                    match p.adapter.parse_frame(&payload, &p.registry, timings, &mut parsed) {
                        ParseOutcome::Events(_) => {
                            stats.events += parsed.len() as u64;
                            let mut keys: Vec<RaceKey> = Vec::with_capacity(parsed.len());
                            for ev in &parsed {
                                if let Some(k) = RaceKey::from_event(ev)
                                    && !keys.contains(&k)
                                {
                                    keys.push(k);
                                }
                            }
                            if !keys.is_empty()
                                && p.tx.try_send(Arrival { contender: p.idx, mono_ns: wire_mono, keys }).is_err()
                            {
                                stats.channel_dropped += 1;
                            }
                        }
                        ParseOutcome::Control => stats.control_frames += 1,
                        ParseOutcome::Error(reason) => {
                            stats.parse_errors += 1;
                            if wire_mono.saturating_sub(last_warn_mono) >= 1_000_000_000 {
                                last_warn_mono = wire_mono;
                                warn!(venue = %venue, contender = %label, reason = %reason, snippet = %snippet(&payload, 200), "race frame parse error");
                            }
                        }
                    }
                }
            }
        }
        // Per-connection parser state (e.g. Bybit's carried-forward top of book) belongs to the
        // socket that just closed; the reconnect must start from its own snapshot.
        p.adapter.on_disconnect(p.idx);
        if shutting_down {
            break;
        }
        stats.disconnects += 1;
        warn!(venue = %venue, contender = %label, sleep_ms = backoff.as_millis() as u64, reason = ?stats.last_error, "race contender disconnected; reconnecting");
        if sleep_or_shutdown(backoff, &mut shutdown).await {
            break;
        }
        backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.idx);
    }
    stats
}

type WsSink = SplitSink<WsStream, Message>;
type WsRead = SplitStream<WsStream>;

struct Connected {
    ws: WsStream,
    url: String,
    plan: ConnectionPlan,
    handshake_ns: u64,
    peer: SocketAddr,
}

async fn connect_once(p: &ContenderTask) -> Result<Connected, String> {
    let plan = timeout(
        p.cfg.plan_timeout,
        p.adapter.resolve_connection_plan(&p.symbols),
    )
    .await
    .map_err(|_| "connection plan timed out".to_string())?
    .map_err(|e| format!("connection plan failed: {e}"))?;
    let url = endpoint_url(&p.spec.endpoint, &plan.urls)?;
    let t0 = p.clock.now_mono_ns();
    let ws = match p.spec.addr {
        Some(addr) => connect_ws_at(&url, addr, &p.cfg.socket, p.tls.clone()).await,
        // Contender index rotates through the resolved IPs so unpinned contenders on the same
        // host spread across edges instead of all landing on the first record.
        None => connect_ws(&url, &p.cfg.socket, p.tls.clone(), p.idx as usize).await,
    }
    .map_err(|e| e.to_string())?;
    let handshake_ns = p.clock.now_mono_ns().saturating_sub(t0);
    let peer = ws
        .get_ref()
        .peer_addr()
        .map_err(|e| format!("connected socket has no peer address: {e}"))?;
    Ok(Connected {
        ws,
        url,
        plan,
        handshake_ns,
        peer,
    })
}

/// Optional welcome read, then the adapter's subscriptions; every step is time-bounded.
async fn subscribe(
    p: &ContenderTask,
    plan: &ConnectionPlan,
    sink: &mut WsSink,
    stream: &mut WsRead,
) -> Result<(), String> {
    let limit = p.cfg.socket.handshake_timeout;
    if p.adapter.wait_for_welcome_before_subscribe() {
        match timeout(limit, stream.next()).await {
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => return Err(format!("welcome read failed: {e}")),
            Ok(None) => return Err("closed before welcome".to_string()),
            Err(_) => return Err("welcome timed out".to_string()),
        }
    }
    for msg in &plan.subscribe_messages {
        send_bounded(sink, Message::Text(msg.clone().into()), limit, "subscribe").await?;
    }
    Ok(())
}

/// Sends one frame within `limit`, so a stalled peer (full send buffer, half-open TCP) cannot
/// block the contender or its shutdown.
async fn send_bounded(
    sink: &mut WsSink,
    msg: Message,
    limit: Duration,
    what: &str,
) -> Result<(), String> {
    match timeout(limit, sink.send(msg)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(format!("{what} send failed: {e}")),
        Err(_) => Err(format!(
            "{what} send timed out after {} ms",
            limit.as_millis()
        )),
    }
}

/// Best-effort `Close` on shutdown; the connection is dropped either way.
async fn close_bounded(sink: &mut WsSink, label: &str) {
    if let Err(e) = send_bounded(sink, Message::Close(None), CLOSE_TIMEOUT, "close").await {
        debug!(contender = %label, error = %e, "race contender close not delivered");
    }
}

/// Resolves a contender endpoint against the adapter's current URLs.
pub fn endpoint_url(endpoint: &ContenderEndpoint, plan_urls: &[String]) -> Result<String, String> {
    match endpoint {
        ContenderEndpoint::Url { url } => Ok(url.clone()),
        ContenderEndpoint::Adapter { url_idx, host } => {
            let base = plan_urls.get(*url_idx).ok_or_else(|| {
                format!(
                    "adapter has {} URL(s); url index {url_idx} out of range",
                    plan_urls.len()
                )
            })?;
            match host {
                None => Ok(base.clone()),
                Some(h) => replace_host(base, h),
            }
        }
    }
}

/// Replaces the host (and port, if given) of `url`, keeping path and query.
///
/// Accepts `host`, `host:port`, a bare IPv4/IPv6 address, `[ipv6]`, or `[ipv6]:port`.
pub fn replace_host(url: &str, host_port: &str) -> Result<String, String> {
    let mut u = Url::parse(url).map_err(|e| format!("invalid URL '{url}': {e}"))?;
    let bad_port = || format!("invalid port in '{host_port}'");
    if let Ok(ip) = host_port.parse::<IpAddr>() {
        u.set_ip_host(ip)
            .map_err(|_| format!("cannot set host on '{url}'"))?;
        return Ok(u.to_string());
    }
    let (host, port) = if let Some(rest) = host_port.strip_prefix('[') {
        let (inside, after) = rest
            .split_once(']')
            .ok_or_else(|| format!("unclosed '[' in '{host_port}'"))?;
        let port = match after {
            "" => None,
            p => Some(
                p.strip_prefix(':')
                    .and_then(|p| p.parse::<u16>().ok())
                    .ok_or_else(bad_port)?,
            ),
        };
        (format!("[{inside}]"), port)
    } else {
        match host_port.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                Some(p.parse::<u16>().map_err(|_| bad_port())?),
            ),
            None => (host_port.to_string(), None),
        }
    };
    u.set_host(Some(&host))
        .map_err(|e| format!("invalid host '{host}': {e}"))?;
    if port.is_some() {
        u.set_port(port)
            .map_err(|_| format!("cannot set port on '{url}'"))?;
    }
    Ok(u.to_string())
}

/// How to build the contender set.
#[derive(Debug, Clone)]
pub struct ContenderOptions {
    pub url_idx: usize,
    pub include_primary: bool,
    pub alt_hosts: Vec<String>,
    pub urls: Vec<String>,
    /// One contender per resolved IP of each endpoint's host.
    pub fanout_ips: bool,
    pub family: AddrFamily,
    pub max_ips_per_host: usize,
    pub conns_per_endpoint: usize,
    pub dns_timeout: Duration,
}

/// Builds contenders: primary / alternate-host / custom endpoints, optionally fanned out to
/// every resolved IP, each repeated `conns_per_endpoint` times.
pub async fn build_contenders(
    adapter: &dyn VenueAdapter,
    symbols: &[String],
    opts: &ContenderOptions,
) -> Result<Vec<ContenderSpec>, String> {
    let plan = timeout(
        Duration::from_secs(10),
        adapter.resolve_connection_plan(symbols),
    )
    .await
    .map_err(|_| "connection plan timed out".to_string())?
    .map_err(|e| format!("connection plan failed: {e}"))?;

    let mut endpoints = Vec::new();
    if opts.include_primary {
        endpoints.push(ContenderEndpoint::Adapter {
            url_idx: opts.url_idx,
            host: None,
        });
    }
    for h in &opts.alt_hosts {
        endpoints.push(ContenderEndpoint::Adapter {
            url_idx: opts.url_idx,
            host: Some(h.clone()),
        });
    }
    for u in &opts.urls {
        endpoints.push(ContenderEndpoint::Url { url: u.clone() });
    }

    let mut specs = Vec::new();
    for ep in endpoints {
        let url = endpoint_url(&ep, &plan.urls)?;
        let parsed = Url::parse(&url).map_err(|e| format!("invalid URL '{url}': {e}"))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(format!(
                "URL for {} embeds credentials; credentials in URLs are not supported",
                parsed.host_str().unwrap_or("?")
            ));
        }
        let url_host = parsed
            .host_str()
            .ok_or_else(|| format!("URL '{url}' has no host"))?;
        // `host_str` keeps IPv6 literals bracketed; resolution needs the bare address.
        let host = url_host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(url_host)
            .to_string();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| format!("URL '{url}' has no port"))?;
        let host_label = match parsed.port() {
            Some(p) => format!("{url_host}:{p}"),
            None => url_host.to_string(),
        };
        let bases: Vec<(String, Option<SocketAddr>)> = if opts.fanout_ips {
            let r = resolve_all(&host, port, 3, opts.dns_timeout, opts.family)
                .await
                .map_err(|e| format!("resolve {host}: {e}"))?;
            r.ips
                .into_iter()
                .take(opts.max_ips_per_host.max(1))
                .map(|ip| {
                    let addr = SocketAddr::new(ip, port);
                    (format!("{host_label}@{ip}"), Some(addr))
                })
                .collect()
        } else {
            vec![(host_label, None)]
        };
        for (label, addr) in bases {
            for k in 0..opts.conns_per_endpoint.max(1) {
                let label = if opts.conns_per_endpoint > 1 {
                    format!("{label}#{k}")
                } else {
                    label.clone()
                };
                specs.push(ContenderSpec {
                    label,
                    endpoint: ep.clone(),
                    addr,
                });
            }
        }
    }
    if specs.len() > MAX_CONTENDERS {
        return Err(format!(
            "{} contenders exceeds the maximum of {MAX_CONTENDERS}",
            specs.len()
        ));
    }
    Ok(specs)
}

async fn sleep_or_shutdown(d: Duration, rx: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = sleep(d) => *rx.borrow(),
        _ = rx.changed() => true,
    }
}

fn next_backoff(current: Duration, max: Duration, idx: u8) -> Duration {
    let jitter = Duration::from_millis(((idx as u64 + 1) * 37) % 150);
    (current.saturating_mul(2) + jitter).min(max)
}

fn gunzip_bounded(input: &[u8], max: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(input.len().saturating_mul(4).min(max.saturating_add(1)));
    let mut dec = GzDecoder::new(input).take(max as u64 + 1);
    dec.read_to_end(&mut out)
        .map_err(|e| format!("gzip decompression failed: {e}"))?;
    if out.len() > max {
        return Err(format!("decompressed frame exceeds {max} bytes"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replace_host_keeps_path_query_and_optional_port() {
        let base = "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker";
        assert_eq!(
            replace_host(base, "fstream-mm.binance.com").unwrap(),
            "wss://fstream-mm.binance.com/public/stream?streams=btcusdt@bookTicker"
        );
        assert_eq!(
            replace_host(
                "wss://stream.binance.com:9443/stream?streams=x",
                "stream.binance.com:443"
            )
            .unwrap(),
            "wss://stream.binance.com/stream?streams=x"
        );
        assert_eq!(
            replace_host("ws://a.example/ws", "127.0.0.1:9001").unwrap(),
            "ws://127.0.0.1:9001/ws"
        );
    }

    #[test]
    fn replace_host_accepts_ipv6_with_and_without_brackets() {
        let base = "wss://fstream.binance.com/public/stream?streams=x";
        // Unbracketed IPv6 ending in digits must not be split into host + port.
        assert_eq!(
            replace_host(base, "2001:db8::8080").unwrap(),
            "wss://[2001:db8::8080]/public/stream?streams=x"
        );
        assert_eq!(
            replace_host(base, "[2001:db8::1]").unwrap(),
            "wss://[2001:db8::1]/public/stream?streams=x"
        );
        assert_eq!(
            replace_host(base, "[::1]:9443").unwrap(),
            "wss://[::1]:9443/public/stream?streams=x"
        );
        assert!(replace_host(base, "[::1]9443").is_err());
        assert!(replace_host(base, "host:notaport").is_err());
    }

    #[test]
    fn endpoint_url_rejects_out_of_range_index() {
        let urls = vec!["wss://a/x".to_string()];
        assert!(
            endpoint_url(
                &ContenderEndpoint::Adapter {
                    url_idx: 1,
                    host: None
                },
                &urls
            )
            .is_err()
        );
    }

    fn result(contender: usize, wins: u64, losses: u64, ties: u64) -> ContenderResult {
        let contested = wins + losses + ties;
        ContenderResult {
            contender,
            keys_seen: contested,
            wins,
            losses,
            ties,
            solo: 0,
            late: 0,
            win_rate: (contested > 0).then(|| wins as f64 / contested as f64),
            lead: None,
            lag: None,
        }
    }

    #[test]
    fn leader_is_the_eligible_contender_with_the_strictly_best_win_rate() {
        let results = [
            result(0, 30, 70, 0),
            result(1, 70, 30, 0),
            // A perfect record over too few contested keys does not qualify.
            result(2, 99, 0, 0),
        ];
        assert_eq!(race_leader(&results), Some(1));
    }

    #[test]
    fn a_race_where_every_key_tied_has_no_leader() {
        let results = [
            result(0, 0, 0, 150),
            result(1, 0, 0, 150),
            result(2, 0, 0, 150),
        ];
        assert_eq!(race_leader(&results), None);
    }

    #[test]
    fn contenders_tied_for_the_top_win_rate_have_no_leader() {
        let results = [
            result(0, 40, 60, 0),
            result(1, 40, 60, 0),
            result(2, 20, 80, 0),
        ];
        assert_eq!(race_leader(&results), None);
        // Same rate over different key counts is still a tie.
        let results = [result(0, 50, 50, 0), result(1, 100, 100, 0)];
        assert_eq!(race_leader(&results), None);
    }
}
