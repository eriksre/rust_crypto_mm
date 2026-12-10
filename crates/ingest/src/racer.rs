use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use flate2::read::GzDecoder;
use futures_util::{SinkExt, StreamExt};
use mm_core::{
    EventTimings, FeedStatusKind, MarketEvent, MonotonicClock, NormalizedEvent, SymbolId,
    SymbolRegistry, VenueId,
};
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_rustls::rustls::ClientConfig;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use url::Url;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::dedup::{DedupOutcome, MAX_CONNS, PacketDeduplicator, RaceStatsSnapshot};
use crate::shard_churn::{ShardChurnConfig, ShardGroup, run_shard_churn_supervisor};
use crate::ws::{
    SocketConfig, WS_USER_AGENT, connect_ws, connect_ws_pinned, default_tls_config,
};

const WELCOME_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on sending the Close frame before dropping a socket (churn or shutdown), so a stalled
/// peer cannot keep a task alive.
const CLOSE_FRAME_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_RETAINED_GUNZIP_CAP: usize = 256 * 1024;
/// Minimum interval between rate-limited per-connection warnings (parse errors, sequence gaps).
const WARN_INTERVAL_NS: u64 = 1_000_000_000;
/// HTTP poll transport: TCP+TLS connect bound and whole-request bound (headers and body).
const POLL_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const POLL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest HTTP poll response body accepted; one byte more is an error.
const MAX_POLL_BODY_BYTES: usize = 256 * 1024;

/// Configuration for [`MultiConnRacer`].
#[derive(Debug, Clone)]
pub struct RacerConfig {
    /// Independent WS connections per venue URL (`1..=4`, default `2`).
    pub conns_per_venue: u8,
    pub socket: SocketConfig,
    /// Bounded output channel capacity for deduplicated `NormalizedEvent`s.
    pub event_channel_capacity: usize,
    pub initial_reconnect_backoff: Duration,
    pub max_reconnect_backoff: Duration,
    /// Adaptive slow load-balancer shard churn (`M-011`), active when `conns_per_venue >= 2`.
    /// `None` disables it (e.g. for deterministic tests).
    pub shard_churn: Option<ShardChurnConfig>,
    /// Operator-pinned edge addresses per WS hostname (e.g. a measured same-AZ IP, `M-010`).
    ///
    /// A racing socket whose URL host (plan host or alternate host) has an entry dials these
    /// instead of resolving DNS, spread and rotated across reconnects and churns exactly like
    /// DNS A records. Every key must be a host some adapter dials. Hostnames are
    /// case-insensitive: [`MultiConnRacer::new`] lowercases the keys (as URL parsing lowercases
    /// hosts) and merges keys that differ only in case.
    pub pinned_ws_addrs: HashMap<String, Vec<SocketAddr>>,
}

impl Default for RacerConfig {
    fn default() -> Self {
        Self {
            conns_per_venue: 2,
            socket: SocketConfig::default(),
            event_channel_capacity: 16_384,
            initial_reconnect_backoff: Duration::from_millis(250),
            max_reconnect_backoff: Duration::from_secs(10),
            shard_churn: Some(ShardChurnConfig::default()),
            pinned_ws_addrs: HashMap::new(),
        }
    }
}

/// Handle to a running [`MultiConnRacer`], allowing telemetry snapshots and clean shutdown.
pub struct RacerHandle {
    shutdown_tx: watch::Sender<bool>,
    /// Per-venue sharded deduplicators: zero cross-venue lock contention.
    venue_dedups: HashMap<VenueId, Arc<Mutex<PacketDeduplicator>>>,
    conns_per_venue: u8,
    tasks: Vec<JoinHandle<()>>,
}

impl RacerHandle {
    /// Returns a point-in-time snapshot of per-venue race & dedup statistics.
    pub fn stats_snapshot(&self) -> HashMap<VenueId, RaceStatsSnapshot> {
        let mut out = HashMap::with_capacity(self.venue_dedups.len());
        for (&venue, dedup) in &self.venue_dedups {
            if let Some(snap) = dedup.lock().stats_for(venue, self.conns_per_venue) {
                out.insert(venue, snap);
            }
        }
        out
    }

    /// [`Self::stats_snapshot`], then starts a new latency interval per venue: each snapshot's
    /// `interval` covers exactly the time since the previous call. For the ONE periodic
    /// telemetry consumer; the snapshot [`Self::shutdown`] returns covers the last interval.
    pub fn take_interval_snapshot(&self) -> HashMap<VenueId, RaceStatsSnapshot> {
        let mut out = HashMap::with_capacity(self.venue_dedups.len());
        for (&venue, dedup) in &self.venue_dedups {
            if let Some(snap) = dedup.lock().take_interval(venue, self.conns_per_venue) {
                out.insert(venue, snap);
            }
        }
        out
    }

    /// Signals all connection loops to shut down and awaits task completion.
    pub async fn shutdown(mut self) -> HashMap<VenueId, RaceStatsSnapshot> {
        let _ = self.shutdown_tx.send(true);
        for task in std::mem::take(&mut self.tasks) {
            let _ = task.await;
        }
        self.stats_snapshot()
    }
}

impl Drop for RacerHandle {
    /// Dropping the handle without [`RacerHandle::shutdown`] still stops every spawned task: they
    /// see `true` instead of a closed channel, close their sockets, and exit.
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

/// Spawns `N` (`1..=4`) independent TCP+TLS WebSocket connections per venue adapter,
/// parses frames concurrently, stamps monotonic wire timestamps before parsing,
/// deduplicates across connections per venue in O(1), and forwards winners into a bounded channel.
pub struct MultiConnRacer {
    cfg: RacerConfig,
    clock: MonotonicClock,
    registry: Arc<SymbolRegistry>,
    symbols: Vec<String>,
    adapters: Vec<Arc<dyn VenueAdapter>>,
}

impl MultiConnRacer {
    pub fn new(
        mut cfg: RacerConfig,
        clock: MonotonicClock,
        registry: Arc<SymbolRegistry>,
        symbols: Vec<String>,
        adapters: Vec<Arc<dyn VenueAdapter>>,
    ) -> Result<Self, String> {
        if cfg.conns_per_venue == 0 || (cfg.conns_per_venue as usize) > MAX_CONNS {
            return Err(format!(
                "conns_per_venue must be in 1..={MAX_CONNS}, got {}",
                cfg.conns_per_venue
            ));
        }
        if cfg.event_channel_capacity == 0 {
            return Err("event_channel_capacity must be > 0".to_string());
        }
        if symbols.is_empty() {
            return Err("at least one symbol is required".to_string());
        }
        if adapters.is_empty() {
            return Err("at least one venue adapter is required".to_string());
        }
        if let Some(churn) = &cfg.shard_churn {
            churn.validate()?;
        }
        cfg.pinned_ws_addrs = normalize_pinned_ws_addrs(std::mem::take(&mut cfg.pinned_ws_addrs));
        validate_pinned_ws_addrs(&cfg.pinned_ws_addrs, &adapters, &symbols)?;
        Ok(Self {
            cfg,
            clock,
            registry,
            symbols,
            adapters,
        })
    }

    /// Starts all connection tasks and returns the bounded event receiver + racer handle.
    pub fn start(self) -> (mpsc::Receiver<NormalizedEvent>, RacerHandle) {
        let (event_tx, event_rx) = mpsc::channel(self.cfg.event_channel_capacity);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tls_config = default_tls_config();
        let symbols = Arc::new(self.symbols);

        let mut venue_dedups: HashMap<VenueId, Arc<Mutex<PacketDeduplicator>>> =
            HashMap::with_capacity(self.adapters.len());
        let mut venue_groups: HashMap<VenueId, Vec<Arc<ShardGroup>>> = HashMap::new();
        let mut tasks = Vec::new();
        // A single connection has nobody to race, so churn needs at least two.
        let churn_cfg = self
            .cfg
            .shard_churn
            .clone()
            .filter(|_| self.cfg.conns_per_venue >= 2);

        for adapter in self.adapters {
            let venue = adapter.venue_id();
            let venue_dedup = venue_dedups
                .entry(venue)
                .or_insert_with(|| {
                    let mut d = PacketDeduplicator::default();
                    d.ensure_venue(venue);
                    Arc::new(Mutex::new(d))
                })
                .clone();

            // Each URL returned by `ws_urls` forms one racing group of `conns_per_venue` sockets.
            // Dynamic-URL adapters (e.g. KuCoin) return 1 placeholder URL (or empty -> 1 group)
            // and resolve the live endpoint inside `resolve_connection_plan`.
            let url_count = adapter.ws_urls(&symbols).len().max(1);
            let mut task_cfg = self.cfg.clone();
            task_cfg.socket.offer_permessage_deflate = adapter.requires_permessage_deflate();

            // REST-only venues: each racing connection polls each URL; no sockets to churn.
            if let Some(poll_interval) = adapter.http_poll_interval() {
                for url_idx in 0..url_count {
                    for conn_id in 0..self.cfg.conns_per_venue {
                        let params = ConnTaskParams {
                            adapter: adapter.clone(),
                            symbols: symbols.clone(),
                            url_idx,
                            conn_id,
                            cfg: task_cfg.clone(),
                            clock: self.clock,
                            registry: self.registry.clone(),
                            dedup: venue_dedup.clone(),
                            event_tx: event_tx.clone(),
                            shutdown_rx: shutdown_rx.clone(),
                            tls_config: tls_config.clone(),
                            shard: None,
                        };
                        tasks.push(tokio::spawn(run_poll_loop(params, poll_interval)));
                    }
                }
                continue;
            }

            for url_idx in 0..url_count {
                let group = churn_cfg.is_some().then(|| {
                    let group = Arc::new(ShardGroup::new(self.cfg.conns_per_venue));
                    venue_groups.entry(venue).or_default().push(group.clone());
                    group
                });
                for conn_id in 0..self.cfg.conns_per_venue {
                    let params = ConnTaskParams {
                        adapter: adapter.clone(),
                        symbols: symbols.clone(),
                        url_idx,
                        conn_id,
                        cfg: task_cfg.clone(),
                        clock: self.clock,
                        registry: self.registry.clone(),
                        dedup: venue_dedup.clone(),
                        event_tx: event_tx.clone(),
                        shutdown_rx: shutdown_rx.clone(),
                        tls_config: tls_config.clone(),
                        shard: group.as_ref().map(|group| ConnShard {
                            churn_rx: group.churn_receiver(conn_id),
                            group: group.clone(),
                        }),
                    };
                    tasks.push(tokio::spawn(run_connection_loop(params)));
                }
            }
        }

        if let Some(churn_cfg) = churn_cfg.as_ref() {
            for (venue, groups) in venue_groups {
                tasks.push(tokio::spawn(run_shard_churn_supervisor(
                    venue,
                    groups,
                    churn_cfg.clone(),
                    venue_dedups[&venue].clone(),
                    shutdown_rx.clone(),
                )));
            }
        }

        let handle = RacerHandle {
            shutdown_tx,
            venue_dedups,
            conns_per_venue: self.cfg.conns_per_venue,
            tasks,
        };
        (event_rx, handle)
    }
}

/// Lowercases pinned hostnames, which are matched against URL-parsed (lowercase) hosts. Keys
/// that differ only in case pin the same host: their addresses merge in key order, each address
/// once.
fn normalize_pinned_ws_addrs(
    pinned: HashMap<String, Vec<SocketAddr>>,
) -> HashMap<String, Vec<SocketAddr>> {
    let mut entries: Vec<(String, Vec<SocketAddr>)> = pinned.into_iter().collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out: HashMap<String, Vec<SocketAddr>> = HashMap::with_capacity(entries.len());
    for (host, addrs) in entries {
        let merged = out.entry(host.to_ascii_lowercase()).or_default();
        for addr in addrs {
            if !merged.contains(&addr) {
                merged.push(addr);
            }
        }
    }
    out
}

/// Rejects pinned addresses that could never be dialed: an empty list, or a key that is not the
/// host of any adapter URL or alternate host (a typo would otherwise silently fall back to DNS).
fn validate_pinned_ws_addrs(
    pinned: &HashMap<String, Vec<SocketAddr>>,
    adapters: &[Arc<dyn VenueAdapter>],
    symbols: &[String],
) -> Result<(), String> {
    if pinned.is_empty() {
        return Ok(());
    }
    let mut dialed: HashSet<String> = HashSet::new();
    for adapter in adapters {
        // Polled HTTP venues resolve through DNS only; a pin for them would be ignored.
        if adapter.http_poll_interval().is_some() {
            continue;
        }
        for url in adapter.ws_urls(symbols) {
            if let Some(host) = Url::parse(&url)
                .ok()
                .and_then(|u| u.host_str().map(str::to_owned))
            {
                dialed.insert(host);
            }
        }
        dialed.extend(
            adapter
                .alt_ws_hosts()
                .iter()
                .map(|h| h.to_ascii_lowercase()),
        );
    }
    for (host, addrs) in pinned {
        if addrs.is_empty() {
            return Err(format!(
                "pinned_ws_addrs for '{host}' is empty: omit the host to resolve it through DNS"
            ));
        }
        if !dialed.contains(host) {
            let mut known: Vec<&str> = dialed.iter().map(String::as_str).collect();
            known.sort_unstable();
            return Err(format!(
                "pinned_ws_addrs host '{host}' is not dialed by any selected venue (hosts: {})",
                known.join(", ")
            ));
        }
    }
    Ok(())
}

struct ConnTaskParams {
    adapter: Arc<dyn VenueAdapter>,
    symbols: Arc<Vec<String>>,
    url_idx: usize,
    conn_id: u8,
    cfg: RacerConfig,
    clock: MonotonicClock,
    registry: Arc<SymbolRegistry>,
    /// Per-venue sharded deduplicator (only contended by this venue's racing sockets).
    dedup: Arc<Mutex<PacketDeduplicator>>,
    event_tx: mpsc::Sender<NormalizedEvent>,
    shutdown_rx: watch::Receiver<bool>,
    tls_config: Arc<ClientConfig>,
    /// `None` when shard churn is off (disabled, or a single connection per venue): no race score
    /// is kept and duplicates cost no extra atomics.
    shard: Option<ConnShard>,
}

/// This connection's link to its racing group's shard churn supervisor.
struct ConnShard {
    /// Race score of this connection's group, read by the supervisor.
    group: Arc<ShardGroup>,
    /// Changes when the supervisor churns this connection.
    churn_rx: watch::Receiver<u64>,
}

/// Resolves when the shard churn supervisor asks this connection to reconnect; never when churn
/// is off.
async fn churn_requested(shard: Option<&mut ConnShard>) {
    // The sender lives in the group this task holds, so `changed()` cannot fail while it runs.
    if let Some(shard) = shard
        && shard.churn_rx.changed().await.is_ok()
    {
        return;
    }
    std::future::pending::<()>().await;
}

async fn run_connection_loop(mut p: ConnTaskParams) {
    let venue = p.adapter.venue_id();
    let mut backoff = p.cfg.initial_reconnect_backoff;
    let mut attempt: u32 = 0;
    // Each churn shifts this connection to the next host (when the adapter has alternates) and the
    // next DNS slot, so the redraw covers other CDNs and edge IPs as well as other load-balancer
    // shards behind the same IP.
    let mut churns: usize = 0;
    let mut scratch = FrameScratch::default();
    let mut gunzip_buf: Vec<u8> = Vec::with_capacity(4096);

    loop {
        if *p.shutdown_rx.borrow() {
            return;
        }
        attempt = attempt.saturating_add(1);

        let plan = tokio::select! {
            res = p.adapter.resolve_connection_plan(&p.symbols) => match res {
                Ok(plan) => plan,
                Err(err) => {
                    warn!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        attempt,
                        next_backoff_ms = backoff.as_millis() as u64,
                        error = %err,
                        "WS connection plan resolution failed"
                    );
                    if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                        return;
                    }
                    backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
                    continue;
                }
            },
            res = p.shutdown_rx.changed() => {
                if is_shutdown(res, &p.shutdown_rx) {
                    return;
                }
                continue;
            }
        };

        let Some(plan_url) = plan.urls.get(p.url_idx) else {
            warn!(
                venue = %venue,
                conn_id = p.conn_id,
                url_idx = p.url_idx,
                url_count = plan.urls.len(),
                "resolved connection plan missing url_idx"
            );
            if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                return;
            }
            backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
            continue;
        };
        let url = match url_for_conn(plan_url, p.adapter.alt_ws_hosts(), p.conn_id, churns) {
            Ok(url) => url,
            Err(reason) => {
                warn!(
                    venue = %venue,
                    conn_id = p.conn_id,
                    url = %plan_url,
                    reason = %reason,
                    "cannot apply alternate WS host"
                );
                if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                    return;
                }
                backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
                continue;
            }
        };

        // On initial connect (`attempt == 1`), `url_idx + conn_id` assigns each racing socket a
        // distinct canonical DNS IP slot. Subsequent failed reconnect attempts use an odd stride
        // (`>= conns_per_venue`) so retrying sockets rotate across power-of-two DNS pools (2/4/8
        // A-records) instead of repeating the same slot modulo pool size.
        let n_conns = (p.cfg.conns_per_venue.max(1)) as usize;
        let stride = if n_conns.is_multiple_of(2) {
            n_conns + 1
        } else {
            n_conns
        };
        let addr_index = p.url_idx.saturating_add(p.conn_id as usize).saturating_add(
            (attempt.saturating_sub(1) as usize)
                .saturating_add(churns)
                .saturating_mul(stride),
        );
        let pinned_addrs = pinned_addrs_for(&url, &p.cfg.pinned_ws_addrs);
        let connect_fut = async {
            match pinned_addrs {
                Some(addrs) => {
                    connect_ws_pinned(&url, addrs, &p.cfg.socket, p.tls_config.clone(), addr_index)
                        .await
                }
                None => connect_ws(&url, &p.cfg.socket, p.tls_config.clone(), addr_index).await,
            }
        };
        let ws = tokio::select! {
            res = connect_fut => match res {
                Ok(ws) => ws,
                Err(err) => {
                    if err.is_upgrade_required_426() {
                        tracing::error!(
                            venue = %venue,
                            conn_id = p.conn_id,
                            attempt,
                            url = %url,
                            next_backoff_ms = p.cfg.max_reconnect_backoff.as_millis() as u64,
                            error = %err,
                            "WS endpoint rejected handshake with HTTP 426 Upgrade Required; backing off to max_reconnect_backoff"
                        );
                        if sleep_or_shutdown(p.cfg.max_reconnect_backoff, &mut p.shutdown_rx).await {
                            return;
                        }
                        continue;
                    }
                    warn!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        attempt,
                        url = %url,
                        pinned_addrs = ?pinned_addrs,
                        next_backoff_ms = backoff.as_millis() as u64,
                        error = %err,
                        "WS connect failed"
                    );
                    if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                        return;
                    }
                    backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
                    continue;
                }
            },
            res = p.shutdown_rx.changed() => {
                if is_shutdown(res, &p.shutdown_rx) {
                    return;
                }
                continue;
            }
        };

        let peer_addr = ws.get_ref().peer_addr().ok();
        let (mut sink, mut stream) = ws.split();

        // Optional welcome handshake (e.g. KuCoin sends `{"type":"welcome"}` before subscriptions).
        if p.adapter.wait_for_welcome_before_subscribe() {
            let welcome_res = tokio::select! {
                res = timeout(WELCOME_TIMEOUT, async {
                    while let Some(msg) = stream.next().await {
                        match msg {
                            Ok(Message::Text(text)) => {
                                let pair = p.clock.now_pair();
                                return Ok((text, pair));
                            }
                            Ok(Message::Ping(payload)) => {
                                let _ = sink.send(Message::Pong(payload)).await;
                            }
                            Ok(Message::Pong(_)) => {}
                            Ok(Message::Close(_)) => return Err("closed before welcome".to_string()),
                            Ok(_) => {}
                            Err(err) => return Err(format!("stream error before welcome: {err}")),
                        }
                    }
                    Err("EOF before welcome".to_string())
                }) => match res {
                    Ok(Ok(frame)) => Some(frame),
                    Ok(Err(reason)) => {
                        warn!(venue = %venue, conn_id = p.conn_id, reason = %reason, "WS welcome failed");
                        None
                    }
                    Err(_) => {
                        warn!(venue = %venue, conn_id = p.conn_id, "WS welcome timed out");
                        None
                    }
                },
                res = p.shutdown_rx.changed() => {
                    if is_shutdown(res, &p.shutdown_rx) {
                        let _ = timeout(CLOSE_FRAME_TIMEOUT, sink.send(Message::Close(None))).await;
                        return;
                    }
                    None
                }
            };
            let Some((text, (wire_mono_ns, wire_wall_ns))) = welcome_res else {
                if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                    return;
                }
                backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
                continue;
            };
            process_frame(text.as_bytes(), wire_mono_ns, wire_wall_ns, &p, &mut scratch);
        }

        let mut sub_ok = true;
        for msg in &plan.subscribe_messages {
            if let Err(err) = sink.send(Message::Text(msg.clone().into())).await {
                warn!(
                    venue = %venue,
                    conn_id = p.conn_id,
                    error = %err,
                    "WS subscribe send failed"
                );
                sub_ok = false;
                break;
            }
        }
        if !sub_ok {
            // The welcome frame may already have reached the adapter on this socket.
            p.adapter.on_disconnect(p.conn_id);
            if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                return;
            }
            backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
            continue;
        }

        backoff = p.cfg.initial_reconnect_backoff;
        attempt = 0;
        if let Some(shard) = &mut p.shard {
            shard.group.mark_connected(p.conn_id);
            // A churn requested for the previous socket has already been carried out.
            shard.churn_rx.borrow_and_update();
        }
        info!(
            venue = %venue,
            conn_id = p.conn_id,
            url = %url,
            pinned = pinned_addrs.is_some(),
            peer = %peer_addr.map_or_else(|| "unknown".to_string(), |a| a.to_string()),
            "WS connected and subscribed"
        );
        emit_status(&p.event_tx, &p.clock, venue, p.conn_id, FeedStatusKind::Connected);

        let hb_enabled = plan.heartbeat_interval.is_some() && plan.ping_message.is_some();
        let hb_dur = plan
            .heartbeat_interval
            .unwrap_or(Duration::from_secs(3600));
        let mut hb = interval(hb_dur);
        hb.set_missed_tick_behavior(MissedTickBehavior::Delay);
        hb.tick().await; // consume immediate first tick

        loop {
            tokio::select! {
                biased;
                res = p.shutdown_rx.changed() => {
                    if is_shutdown(res, &p.shutdown_rx) {
                        let _ = timeout(CLOSE_FRAME_TIMEOUT, sink.send(Message::Close(None))).await;
                        // The adapter may outlive this racer; drop what it holds for this socket.
                        p.adapter.on_disconnect(p.conn_id);
                        return;
                    }
                }
                _ = churn_requested(p.shard.as_mut()) => {
                    churns += 1;
                    info!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        url = %url,
                        peer = %peer_addr.map_or_else(|| "unknown".to_string(), |a| a.to_string()),
                        "shard churn: closing slow connection to redraw its load-balancer shard"
                    );
                    match timeout(CLOSE_FRAME_TIMEOUT, sink.send(Message::Close(None))).await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            debug!(venue = %venue, conn_id = p.conn_id, error = %err, "churn close frame send failed");
                        }
                        Err(_) => {
                            debug!(venue = %venue, conn_id = p.conn_id, "churn close frame send timed out");
                        }
                    }
                    break;
                }
                _ = hb.tick(), if hb_enabled => {
                    if let Some(ref ping) = plan.ping_message
                        && let Err(err) = sink.send(Message::Text(ping.clone().into())).await
                    {
                        warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS heartbeat send failed");
                        break;
                    }
                }
                maybe_msg = stream.next() => {
                    // Stamp monotonic + calibrated wall clock IMMEDIATELY upon socket read, BEFORE parsing!
                    let (wire_mono_ns, wire_wall_ns) = p.clock.now_pair();
                    match maybe_msg {
                        Some(Ok(Message::Text(text))) => {
                            let raw = text.as_bytes();
                            if let Some(pong) = p.adapter.pong_response(raw) {
                                if let Err(err) = sink.send(Message::Text(pong.into())).await {
                                    warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS text pong failed");
                                    break;
                                }
                                p.dedup.lock().record_control_frame(venue);
                                continue;
                            }
                            process_frame(raw, wire_mono_ns, wire_wall_ns, &p, &mut scratch);
                        }
                        Some(Ok(Message::Binary(bin))) => {
                            let is_gzip = p.adapter.needs_gzip_decompress();
                            let slice: &[u8] = if is_gzip {
                                let max_bytes = p.cfg.socket.max_frame_size;
                                match decompress_gzip_bounded(
                                    bin.as_ref(),
                                    &mut gunzip_buf,
                                    max_bytes,
                                ) {
                                    Ok(()) => &gunzip_buf,
                                    Err(err) => {
                                        p.dedup.lock().record_parse_error(venue);
                                        if wire_mono_ns.saturating_sub(scratch.last_parse_warn_mono_ns)
                                            >= WARN_INTERVAL_NS
                                        {
                                            warn!(
                                                venue = %venue,
                                                conn_id = p.conn_id,
                                                max_frame_size = max_bytes,
                                                suppressed = scratch.suppressed_parse_warns,
                                                error = %err,
                                                "gzip decompression rejected"
                                            );
                                            scratch.last_parse_warn_mono_ns = wire_mono_ns;
                                            scratch.suppressed_parse_warns = 0;
                                        } else {
                                            scratch.suppressed_parse_warns += 1;
                                        }
                                        continue;
                                    }
                                }
                            } else {
                                bin.as_ref()
                            };

                            if let Some(pong) = p.adapter.pong_response(slice) {
                                if is_gzip {
                                    shrink_gunzip_buf(&mut gunzip_buf, p.cfg.socket.max_frame_size);
                                }
                                if let Err(err) = sink.send(Message::Text(pong.into())).await {
                                    warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS binary pong failed");
                                    break;
                                }
                                p.dedup.lock().record_control_frame(venue);
                                continue;
                            }

                            process_frame(slice, wire_mono_ns, wire_wall_ns, &p, &mut scratch);
                            if is_gzip {
                                shrink_gunzip_buf(&mut gunzip_buf, p.cfg.socket.max_frame_size);
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if let Err(err) = sink.send(Message::Pong(payload)).await {
                                warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS pong send failed");
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(frame))) => {
                            debug!(venue = %venue, conn_id = p.conn_id, frame = ?frame, "WS closed by remote");
                            break;
                        }
                        Some(Ok(Message::Frame(_))) => {}
                        Some(Err(err)) => {
                            warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS stream error");
                            break;
                        }
                        None => {
                            debug!(venue = %venue, conn_id = p.conn_id, "WS stream ended");
                            break;
                        }
                    }
                }
            }
        }

        if let Some(shard) = &p.shard {
            shard.group.mark_disconnected(p.conn_id);
        }
        // Per-connection parser state (e.g. a carried-forward top of book) belongs to the socket
        // that just closed; the next socket on this `conn_id` starts from its own snapshot.
        p.adapter.on_disconnect(p.conn_id);
        emit_status(
            &p.event_tx,
            &p.clock,
            venue,
            p.conn_id,
            FeedStatusKind::Disconnected,
        );
        if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
            return;
        }
        backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
    }
}

/// Reusable per-connection buffers and warning rate-limit state.
#[derive(Default)]
struct FrameScratch {
    parsed: Vec<NormalizedEvent>,
    accepted: Vec<NormalizedEvent>,
    last_parse_warn_mono_ns: u64,
    suppressed_parse_warns: u64,
    last_gap_warn_mono_ns: u64,
    suppressed_gap_warns: u64,
}

fn process_frame(
    raw: &[u8],
    wire_mono_ns: u64,
    wire_wall_ns: i64,
    p: &ConnTaskParams,
    s: &mut FrameScratch,
) {
    let timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, p.conn_id);
    s.parsed.clear();
    let outcome = p
        .adapter
        .parse_frame(raw, &p.registry, timings, &mut s.parsed);
    forward_parsed(outcome, raw, wire_mono_ns, p, s);
}

/// Dedups and forwards what one frame (or HTTP poll body) parsed into `s.parsed`, or counts and
/// rate-limit-logs its control/error outcome.
fn forward_parsed(
    outcome: ParseOutcome,
    raw: &[u8],
    wire_mono_ns: u64,
    p: &ConnTaskParams,
    s: &mut FrameScratch,
) {
    let venue = p.adapter.venue_id();
    match outcome {
        ParseOutcome::Events(_) => {
            if s.parsed.is_empty() {
                return;
            }
            let parsed_mono_ns = p.clock.now_mono_ns();
            let book_seq_contiguous = p.adapter.book_seq_contiguous();
            let mut first_gap: Option<(SymbolId, u64, u64)> = None;
            // Acquire the per-venue dedup mutex once per frame (multi-event Lighter/MEXC/Gate
            // delta frames included) and never hold it across `try_send`.
            {
                let mut dedup = p.dedup.lock();
                for mut ev in s.parsed.drain(..) {
                    ev.timings.parsed_mono_ns = parsed_mono_ns;
                    match dedup.check_and_record(&ev) {
                        DedupOutcome::Accept { seq_gap } => {
                            // A skipped sequence on a contiguous delta stream means book updates
                            // were lost: announce it BEFORE the delta so L2 consumers stop
                            // trusting the book until the next snapshot. A snapshot after a gap
                            // re-seeds the whole book, so it needs no announcement.
                            if let Some((expected, got)) = seq_gap
                                && book_seq_contiguous
                                && matches!(ev.payload, MarketEvent::BookDelta { .. })
                            {
                                first_gap.get_or_insert((ev.symbol, expected, got));
                                s.accepted
                                    .push(sequence_gap_status(&ev, p.conn_id, expected, got));
                            }
                            s.accepted.push(ev);
                        }
                        DedupOutcome::Duplicate { winner_conn_id, .. } => {
                            record_lost_race(p, winner_conn_id);
                        }
                        // Trailing by more than the seen window: the slowest shards land here.
                        DedupOutcome::Stale { leader_conn_id } => {
                            record_lost_race(p, leader_conn_id);
                        }
                    }
                }
            }

            if let Some((symbol, expected, got)) = first_gap {
                if wire_mono_ns.saturating_sub(s.last_gap_warn_mono_ns) >= WARN_INTERVAL_NS {
                    warn!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        symbol = %p.registry.name(symbol).unwrap_or("?"),
                        expected,
                        got,
                        missing = got.saturating_sub(expected),
                        suppressed = s.suppressed_gap_warns,
                        "book sequence gap: emitted FeedStatus::SequenceGap, book unseeded until next snapshot"
                    );
                    s.last_gap_warn_mono_ns = wire_mono_ns;
                    s.suppressed_gap_warns = 0;
                } else {
                    s.suppressed_gap_warns += 1;
                }
            }

            if s.accepted.is_empty() {
                return;
            }
            let deduped_mono_ns = p.clock.now_mono_ns();
            let mut dropped = 0u64;
            for mut ev in s.accepted.drain(..) {
                ev.timings.deduped_mono_ns = deduped_mono_ns;
                if p.event_tx.try_send(ev).is_err() {
                    dropped += 1;
                }
            }
            if dropped > 0 {
                let mut dedup = p.dedup.lock();
                for _ in 0..dropped {
                    dedup.record_channel_drop(venue);
                }
            }
        }
        ParseOutcome::Control => {
            p.dedup.lock().record_control_frame(venue);
        }
        ParseOutcome::Error(reason) => {
            p.dedup.lock().record_parse_error(venue);
            // Rate-limit parse error warnings to at most once per second per connection.
            if wire_mono_ns.saturating_sub(s.last_parse_warn_mono_ns) >= WARN_INTERVAL_NS {
                let snippet = String::from_utf8_lossy(&raw[..raw.len().min(200)]);
                warn!(
                    venue = %venue,
                    conn_id = p.conn_id,
                    reason = %reason,
                    suppressed = s.suppressed_parse_warns,
                    snippet = %snippet,
                    "WS frame parse error"
                );
                s.last_parse_warn_mono_ns = wire_mono_ns;
                s.suppressed_parse_warns = 0;
            } else {
                s.suppressed_parse_warns += 1;
            }
        }
    }
}

/// Polls one HTTP quote URL per `interval` on behalf of a REST-only venue
/// ([`VenueAdapter::http_poll_interval`]), feeding each body through the same parse, dedup and
/// output path as a WebSocket frame.
///
/// Racing connections start staggered evenly across one interval, so `N` connections sample the
/// endpoint `N` times per interval between them and dedup keeps the first copy of each quote. A
/// failed poll logs, backs off with the reconnect schedule, and reports `Disconnected` once (with
/// [`VenueAdapter::on_disconnect`]); the next good poll reports `Connected` again.
async fn run_poll_loop(mut p: ConnTaskParams, interval: Duration) {
    let venue = p.adapter.venue_id();
    let client = match reqwest::Client::builder()
        .connect_timeout(POLL_CONNECT_TIMEOUT)
        .timeout(POLL_REQUEST_TIMEOUT)
        .tcp_nodelay(true)
        .user_agent(WS_USER_AGENT)
        .build()
    {
        Ok(client) => client,
        Err(err) => {
            tracing::error!(venue = %venue, conn_id = p.conn_id, error = %err, "HTTP poll client build failed; this connection stays down");
            return;
        }
    };
    let mut scratch = FrameScratch::default();
    let mut backoff = p.cfg.initial_reconnect_backoff;
    let mut healthy = false;

    let stagger = interval.saturating_mul(u32::from(p.conn_id))
        / u32::from(p.cfg.conns_per_venue.max(1));
    if sleep_or_shutdown(stagger, &mut p.shutdown_rx).await {
        return;
    }
    let mut tick = interval_at_now(interval);
    loop {
        tokio::select! {
            biased;
            res = p.shutdown_rx.changed() => {
                if is_shutdown(res, &p.shutdown_rx) {
                    p.adapter.on_disconnect(p.conn_id);
                    return;
                }
                continue;
            }
            _ = tick.tick() => {}
        }

        let result = match p.adapter.resolve_connection_plan(&p.symbols).await {
            Ok(plan) => match plan.urls.get(p.url_idx) {
                Some(url) => poll_once(&client, url, &p.clock)
                    .await
                    .map(|polled| (url.clone(), polled)),
                None => Err(format!(
                    "connection plan has {} urls, missing url_idx {}",
                    plan.urls.len(),
                    p.url_idx
                )),
            },
            Err(err) => Err(format!("connection plan resolution failed: {err}")),
        };

        match result {
            Ok((url, (body, wire_mono_ns, wire_wall_ns))) => {
                if !healthy {
                    healthy = true;
                    info!(venue = %venue, conn_id = p.conn_id, url = %url, "HTTP poll connected");
                    emit_status(&p.event_tx, &p.clock, venue, p.conn_id, FeedStatusKind::Connected);
                }
                backoff = p.cfg.initial_reconnect_backoff;
                let timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, p.conn_id);
                scratch.parsed.clear();
                let outcome = p.adapter.parse_poll_response(
                    &url,
                    &body,
                    &p.registry,
                    timings,
                    &mut scratch.parsed,
                );
                forward_parsed(outcome, &body, wire_mono_ns, &p, &mut scratch);
            }
            Err(reason) => {
                warn!(
                    venue = %venue,
                    conn_id = p.conn_id,
                    url_idx = p.url_idx,
                    next_backoff_ms = backoff.as_millis() as u64,
                    reason = %reason,
                    "HTTP poll failed"
                );
                if healthy {
                    healthy = false;
                    p.adapter.on_disconnect(p.conn_id);
                    emit_status(&p.event_tx, &p.clock, venue, p.conn_id, FeedStatusKind::Disconnected);
                }
                if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                    return;
                }
                backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
            }
        }
    }
}

/// An interval whose first tick fires immediately and that delays (never bursts) after a slow
/// poll.
fn interval_at_now(period: Duration) -> tokio::time::Interval {
    let mut tick = interval(period);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tick
}

/// One `GET`: a non-2xx status or a body over [`MAX_POLL_BODY_BYTES`] is an error. Returns the
/// body with monotonic + wall stamps taken right after its last byte was read (before parsing).
async fn poll_once(
    client: &reqwest::Client,
    url: &str,
    clock: &MonotonicClock,
) -> Result<(Vec<u8>, u64, i64), String> {
    let mut resp = client
        .get(url)
        .send()
        .await
        .map_err(|err| format!("request failed: {err}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    let mut body = Vec::with_capacity(4096);
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|err| format!("body read failed: {err}"))?
    {
        if body.len() + chunk.len() > MAX_POLL_BODY_BYTES {
            return Err(format!("body exceeds {MAX_POLL_BODY_BYTES} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    let (mono, wall) = clock.now_pair();
    Ok((body, mono, wall))
}

/// Scores a frame this connection delivered after `winner` already had it (a duplicate, or an
/// update `winner` had already superseded) in this connection group's race.
///
/// The winner is attributed within this connection's racing group: each URL group carries its
/// own stream set, so the frame's first copy came from a socket in the same group. A connection
/// re-delivering its own frame is not a race.
#[inline]
fn record_lost_race(p: &ConnTaskParams, winner: u8) {
    if winner != p.conn_id
        && let Some(shard) = &p.shard
    {
        shard.group.record_contest(winner, p.conn_id);
    }
}

/// `FeedStatus::SequenceGap` for `ev`'s venue + symbol, stamped with `ev`'s arrival timings.
fn sequence_gap_status(
    ev: &NormalizedEvent,
    conn_id: u8,
    expected: u64,
    got: u64,
) -> NormalizedEvent {
    NormalizedEvent {
        venue: ev.venue,
        symbol: ev.symbol,
        seq: 0,
        timings: ev.timings,
        payload: MarketEvent::FeedStatus {
            conn_id,
            status: FeedStatusKind::SequenceGap { expected, got },
        },
    }
}

/// Operator-pinned addresses for `url`'s host, if any.
fn pinned_addrs_for<'a>(
    url: &str,
    pinned: &'a HashMap<String, Vec<SocketAddr>>,
) -> Option<&'a [SocketAddr]> {
    if pinned.is_empty() {
        return None;
    }
    let parsed = Url::parse(url).ok()?;
    pinned.get(parsed.host_str()?).map(Vec::as_slice)
}

/// Racing sockets rotate over `[plan host, alt hosts...]` by `conn_id`, and each shard churn
/// moves the churned connection one host further. A host that is systematically slower (another
/// CDN in front of the same origin) therefore cannot trap the connection pinned to it: after its
/// first churn it races on the next host's pool instead of redrawing the same losing host.
fn url_for_conn(
    url: &str,
    alt_hosts: &[&str],
    conn_id: u8,
    churns: usize,
) -> Result<String, String> {
    let slot = (conn_id as usize).wrapping_add(churns) % (alt_hosts.len() + 1);
    if slot == 0 {
        return Ok(url.to_string());
    }
    let alt = alt_hosts[slot - 1];
    let mut parsed = Url::parse(url).map_err(|e| format!("invalid WS url '{url}': {e}"))?;
    parsed
        .set_host(Some(alt))
        .map_err(|e| format!("invalid alternate host '{alt}': {e}"))?;
    Ok(parsed.into())
}

fn emit_status(
    tx: &mpsc::Sender<NormalizedEvent>,
    clock: &MonotonicClock,
    venue: VenueId,
    conn_id: u8,
    status: FeedStatusKind,
) {
    let (mono, wall) = clock.now_pair();
    let mut timings = EventTimings::from_wire(mono, wall, conn_id);
    timings.parsed_mono_ns = mono;
    timings.deduped_mono_ns = mono;
    let _ = tx.try_send(NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 0,
        timings,
        payload: MarketEvent::FeedStatus { conn_id, status },
    });
}

async fn sleep_or_shutdown(dur: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = sleep(dur) => *shutdown_rx.borrow(),
        res = shutdown_rx.changed() => is_shutdown(res, shutdown_rx),
    }
}

/// Interprets one `shutdown_rx.changed()` result. A closed channel (the handle is gone) counts as
/// shutdown: `changed()` on it resolves immediately forever, so looping on it would spin.
fn is_shutdown(changed: Result<(), watch::error::RecvError>, rx: &watch::Receiver<bool>) -> bool {
    changed.is_err() || *rx.borrow()
}

fn next_backoff(current: Duration, max: Duration, conn_id: u8) -> Duration {
    let doubled = current.saturating_mul(2).min(max);
    // Deterministic small per-connection jitter so racing sockets don't reconnect in lockstep.
    let jitter_ms = ((conn_id as u64 + 1) * 37) % 150;
    (doubled + Duration::from_millis(jitter_ms)).min(max)
}

#[derive(Debug)]
enum GzipDecompressError {
    Oversized { max_bytes: usize },
    Io(std::io::Error),
}

impl std::fmt::Display for GzipDecompressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Oversized { max_bytes } => {
                write!(
                    f,
                    "decompressed gzip frame exceeds max_frame_size ({max_bytes} bytes)"
                )
            }
            Self::Io(err) => write!(f, "gzip decompression failed: {err}"),
        }
    }
}

fn shrink_gunzip_buf(buf: &mut Vec<u8>, max_frame_size: usize) {
    let retain_cap = max_frame_size.min(MAX_RETAINED_GUNZIP_CAP);
    buf.clear();
    if buf.capacity() > retain_cap {
        buf.shrink_to(retain_cap);
    }
}

fn decompress_gzip_bounded(
    input: &[u8],
    out: &mut Vec<u8>,
    max_frame_size: usize,
) -> Result<(), GzipDecompressError> {
    out.clear();
    let limit = (max_frame_size as u64).saturating_add(1);
    let mut decoder = GzDecoder::new(input).take(limit);
    if let Err(err) = decoder.read_to_end(out) {
        shrink_gunzip_buf(out, max_frame_size);
        return Err(GzipDecompressError::Io(err));
    }
    if out.len() > max_frame_size {
        shrink_gunzip_buf(out, max_frame_size);
        return Err(GzipDecompressError::Oversized {
            max_bytes: max_frame_size,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{Compression, write::GzEncoder};

    use std::sync::Arc;
    use std::time::Duration;

    use mm_core::{EventTimings, MonotonicClock, NormalizedEvent, SymbolRegistry, VenueId};
    use url::Url;

    use super::{
        GzipDecompressError, MAX_RETAINED_GUNZIP_CAP, MultiConnRacer, RacerConfig,
        decompress_gzip_bounded, normalize_pinned_ws_addrs, shrink_gunzip_buf, url_for_conn,
    };
    use crate::adapter::{ParseOutcome, VenueAdapter};
    use crate::shard_churn::ShardChurnConfig;

    fn gzip_bytes(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn pinned_hostnames_lowercase_and_case_variants_merge_each_address_once() {
        use std::collections::HashMap;
        use std::net::SocketAddr;

        let a = SocketAddr::from(([10, 0, 0, 1], 443));
        let b = SocketAddr::from(([10, 0, 0, 2], 443));
        let normalized = normalize_pinned_ws_addrs(HashMap::from([
            ("Feed.Example".to_string(), vec![a, b]),
            ("feed.example".to_string(), vec![b]),
            ("ALT.example".to_string(), vec![b]),
        ]));
        assert_eq!(
            normalized,
            HashMap::from([
                ("feed.example".to_string(), vec![a, b]),
                ("alt.example".to_string(), vec![b]),
            ])
        );
    }

    #[test]
    fn bounded_gzip_rejects_bomb_without_oom_and_shrinks_buffer() {
        // 4 MiB of zeros compresses to ~4 KiB on the wire (1000x gzip bomb).
        let bomb = gzip_bytes(&vec![0u8; 4 * 1024 * 1024]);
        assert!(bomb.len() < 8_192, "expected high compression ratio");

        let mut buf = Vec::with_capacity(1024);
        let max_frame = 4_096;
        let err = decompress_gzip_bounded(&bomb, &mut buf, max_frame)
            .expect_err("oversized gzip bomb must be rejected");
        assert!(matches!(
            err,
            GzipDecompressError::Oversized { max_bytes: 4_096 }
        ));
        assert!(buf.is_empty());
        assert!(
            buf.capacity() <= max_frame * 2,
            "buffer capacity must stay bounded after rejecting bomb, got {}",
            buf.capacity()
        );

        // Exact-limit valid payload succeeds, and oversized retention capacity shrinks cleanly.
        let exact = vec![b'a'; max_frame];
        let exact_gz = gzip_bytes(&exact);
        decompress_gzip_bounded(&exact_gz, &mut buf, max_frame)
            .expect("payload equal to max_frame_size must succeed");
        assert_eq!(buf, exact);

        let mut big = Vec::with_capacity(MAX_RETAINED_GUNZIP_CAP * 4);
        big.extend_from_slice(&[1u8; 64]);
        shrink_gunzip_buf(&mut big, 8 * 1024 * 1024);
        assert!(big.is_empty());
        assert!(big.capacity() <= MAX_RETAINED_GUNZIP_CAP);
    }

    #[test]
    fn a_churned_connection_moves_on_to_the_next_host() {
        let url = "wss://stream.bybit.com/v5/public/linear";
        let alt = ["stream.bytick.com"];
        let host = |conn_id, churns| {
            let url = url_for_conn(url, &alt, conn_id, churns).unwrap();
            Url::parse(&url).unwrap().host_str().unwrap().to_string()
        };
        assert_eq!(host(0, 0), "stream.bybit.com");
        assert_eq!(host(1, 0), "stream.bytick.com");
        // Churning the alternate-host loser puts it on the primary host's pool...
        assert_eq!(host(1, 1), "stream.bybit.com");
        // ...and a further churn moves it on again, so no host can hold a connection for good.
        assert_eq!(host(1, 2), "stream.bytick.com");
        assert_eq!(host(0, 1), "stream.bytick.com");
        // Without alternates every churn redraws the plan host.
        assert_eq!(url_for_conn(url, &[], 1, 5).unwrap(), url);
    }

    /// Every connection attempt is refused: the connection tasks sit in their reconnect loop.
    struct RefusedVenue {
        url: String,
    }

    impl VenueAdapter for RefusedVenue {
        fn venue_id(&self) -> VenueId {
            VenueId::BinanceFutures
        }

        fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
            vec![self.url.clone()]
        }

        fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
            Vec::new()
        }

        fn parse_frame(
            &self,
            _bytes: &[u8],
            _registry: &SymbolRegistry,
            _timings: EventTimings,
            _out: &mut Vec<NormalizedEvent>,
        ) -> ParseOutcome {
            ParseOutcome::Control
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_the_handle_without_shutdown_stops_every_task_including_the_churn_supervisor()
    {
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/feed", closed.local_addr().unwrap());
        drop(closed);

        let racer = MultiConnRacer::new(
            RacerConfig {
                conns_per_venue: 2,
                initial_reconnect_backoff: Duration::from_millis(20),
                max_reconnect_backoff: Duration::from_millis(50),
                shard_churn: Some(ShardChurnConfig::default()),
                ..RacerConfig::default()
            },
            MonotonicClock::new(),
            Arc::new(SymbolRegistry::with_defaults()),
            vec!["BTC-USDT".to_string()],
            vec![Arc::new(RefusedVenue { url })],
        )
        .unwrap();
        let (_events, mut handle) = racer.start();
        let tasks = std::mem::take(&mut handle.tasks);
        assert_eq!(
            tasks.len(),
            3,
            "two connection tasks and one churn supervisor"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            tasks.iter().all(|t| !t.is_finished()),
            "tasks run while the handle lives"
        );

        drop(handle);
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("every task must exit once the handle is dropped")
                .expect("task must not panic");
        }
    }
}
