use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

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
use crate::shard_churn::{ShardChurnConfig, ShardScoreboard};
use crate::ws::{SocketConfig, connect_ws, connect_ws_at, default_tls_config};

const WELCOME_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RETAINED_GUNZIP_CAP: usize = 256 * 1024;
/// Minimum interval between rate-limited per-connection warnings (parse errors, sequence gaps).
const WARN_INTERVAL_NS: u64 = 1_000_000_000;

/// One endpoint a racing socket may connect to.
///
/// `host` replaces the host of the adapter's URL, so it drives TLS SNI, certificate verification,
/// and the HTTP `Host` header. `pinned_addr` dials that exact `IP:port` through [`connect_ws_at`]
/// instead of resolving DNS, to race a measured same-AZ edge IP or distinct LB shards behind one
/// hostname (`M-011`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsContender {
    pub host: String,
    pub pinned_addr: Option<SocketAddr>,
}

impl WsContender {
    /// Contender resolved through DNS (racing sockets spread across its A records).
    pub fn host(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            pinned_addr: None,
        }
    }

    /// Contender dialing one exact `IP:port` while presenting `host` for TLS and HTTP.
    pub fn pinned(host: impl Into<String>, addr: SocketAddr) -> Self {
        Self {
            host: host.into(),
            pinned_addr: Some(addr),
        }
    }
}

/// Configuration for [`MultiConnRacer`].
#[derive(Debug, Clone)]
pub struct RacerConfig {
    /// Independent WS connections per venue URL (`1..=MAX_CONNS`, default `2`).
    pub conns_per_venue: u8,
    pub socket: SocketConfig,
    /// Bounded output channel capacity for deduplicated `NormalizedEvent`s.
    pub event_channel_capacity: usize,
    pub initial_reconnect_backoff: Duration,
    pub max_reconnect_backoff: Duration,
    /// Explicit per-venue contender pools (e.g. operator-measured same-AZ IPs) that replace the
    /// adapter's [`VenueAdapter::ws_host_pool`]. Racing socket `i` starts on contender
    /// `i % len`; each churn or failed connect attempt moves it to the next contender.
    pub contenders: HashMap<VenueId, Vec<WsContender>>,
    /// Adaptive slow-shard churn (`None` disables). Only racing groups with >= 2 sockets are
    /// judged, and the group's top winner is never recycled.
    pub shard_churn: Option<ShardChurnConfig>,
}

impl Default for RacerConfig {
    fn default() -> Self {
        Self {
            conns_per_venue: 2,
            socket: SocketConfig::default(),
            event_channel_capacity: 16_384,
            initial_reconnect_backoff: Duration::from_millis(250),
            max_reconnect_backoff: Duration::from_secs(10),
            contenders: HashMap::new(),
            shard_churn: Some(ShardChurnConfig::default()),
        }
    }
}

/// Per-venue race state shared by the venue's sockets and its shard churner under one lock, so
/// each frame's dedup verdicts and the shard scoreboard update together.
struct VenueRace {
    dedup: PacketDeduplicator,
    shards: ShardScoreboard,
}

/// Handle to a running [`MultiConnRacer`], allowing telemetry snapshots and clean shutdown.
pub struct RacerHandle {
    shutdown_tx: watch::Sender<bool>,
    /// Per-venue sharded race state: zero cross-venue lock contention.
    venue_races: HashMap<VenueId, Arc<Mutex<VenueRace>>>,
    conns_per_venue: u8,
    tasks: Vec<JoinHandle<()>>,
}

impl RacerHandle {
    /// Returns a point-in-time snapshot of per-venue race & dedup statistics.
    pub fn stats_snapshot(&self) -> HashMap<VenueId, RaceStatsSnapshot> {
        let mut out = HashMap::with_capacity(self.venue_races.len());
        for (&venue, race) in &self.venue_races {
            if let Some(snap) = race.lock().dedup.stats_for(venue, self.conns_per_venue) {
                out.insert(venue, snap);
            }
        }
        out
    }

    /// Signals all connection loops to shut down and awaits task completion.
    pub async fn shutdown(self) -> HashMap<VenueId, RaceStatsSnapshot> {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
        let mut out = HashMap::with_capacity(self.venue_races.len());
        for (&venue, race) in &self.venue_races {
            if let Some(snap) = race.lock().dedup.stats_for(venue, self.conns_per_venue) {
                out.insert(venue, snap);
            }
        }
        out
    }
}

/// Spawns `N` (`1..=MAX_CONNS`) independent TCP+TLS WebSocket connections per venue URL,
/// parses frames concurrently, stamps monotonic wire timestamps before parsing,
/// deduplicates across connections per venue in O(1), and forwards winners into a bounded channel.
///
/// Sockets are spread across the venue's contender pool (alternate hosts and/or pinned IPs), and
/// an optional per-venue churner recycles a socket stuck on a slow load-balancer shard.
pub struct MultiConnRacer {
    cfg: RacerConfig,
    clock: MonotonicClock,
    registry: Arc<SymbolRegistry>,
    symbols: Vec<String>,
    adapters: Vec<Arc<dyn VenueAdapter>>,
}

impl MultiConnRacer {
    pub fn new(
        cfg: RacerConfig,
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

        let mut seen = HashSet::with_capacity(adapters.len());
        for adapter in &adapters {
            let venue = adapter.venue_id();
            if !seen.insert(venue) {
                return Err(format!(
                    "duplicate adapter for venue {venue}: each venue races one adapter"
                ));
            }
            for host in adapter.ws_host_pool() {
                validate_contender_host(venue, host)?;
            }
        }
        for (venue, pool) in &cfg.contenders {
            if pool.is_empty() {
                return Err(format!(
                    "contenders for {venue} is empty: omit the venue to use the adapter's host pool"
                ));
            }
            for contender in pool {
                validate_contender_host(*venue, &contender.host)?;
            }
        }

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
        let cfg = Arc::new(self.cfg);
        let conns = cfg.conns_per_venue;

        let mut venue_races: HashMap<VenueId, Arc<Mutex<VenueRace>>> =
            HashMap::with_capacity(self.adapters.len());
        let mut tasks = Vec::new();

        for adapter in self.adapters {
            let venue = adapter.venue_id();

            // Each URL returned by `ws_urls` forms one racing group of `conns_per_venue` sockets.
            // Dynamic-URL adapters (e.g. KuCoin) return 1 placeholder URL (or empty -> 1 group)
            // and resolve the live endpoint inside `resolve_connection_plan`.
            let group_count = adapter.ws_urls(&symbols).len().max(1);

            let mut dedup = PacketDeduplicator::default();
            dedup.ensure_venue(venue);
            let race = Arc::new(Mutex::new(VenueRace {
                dedup,
                shards: ShardScoreboard::new(group_count, conns, Instant::now()),
            }));
            venue_races.insert(venue, race.clone());

            let contenders: Arc<[WsContender]> = match cfg.contenders.get(&venue) {
                Some(explicit) => explicit.clone().into(),
                None => adapter
                    .ws_host_pool()
                    .iter()
                    .map(|host| WsContender::host(*host))
                    .collect(),
            };

            let churn_cfg = cfg.shard_churn.clone().filter(|_| conns >= 2);
            let mut churn_signals: Vec<Vec<watch::Sender<u64>>> = Vec::with_capacity(group_count);
            for url_idx in 0..group_count {
                let mut group_signals = Vec::with_capacity(conns as usize);
                for conn_id in 0..conns {
                    let churn_rx = churn_cfg.as_ref().map(|_| {
                        let (tx, rx) = watch::channel(0u64);
                        group_signals.push(tx);
                        rx
                    });
                    let task_cfg = ConnTaskParams {
                        adapter: adapter.clone(),
                        symbols: symbols.clone(),
                        url_idx,
                        conn_id,
                        cfg: cfg.clone(),
                        clock: self.clock,
                        registry: self.registry.clone(),
                        race: race.clone(),
                        contenders: contenders.clone(),
                        churn_rx,
                        event_tx: event_tx.clone(),
                        shutdown_rx: shutdown_rx.clone(),
                        tls_config: tls_config.clone(),
                    };
                    tasks.push(tokio::spawn(run_connection_loop(task_cfg)));
                }
                churn_signals.push(group_signals);
            }

            if let Some(churn_cfg) = churn_cfg {
                tasks.push(tokio::spawn(run_shard_churner(
                    venue,
                    race,
                    churn_cfg,
                    churn_signals,
                    shutdown_rx.clone(),
                )));
            }
        }

        let handle = RacerHandle {
            shutdown_tx,
            venue_races,
            conns_per_venue: conns,
            tasks,
        };
        (event_rx, handle)
    }
}

fn validate_contender_host(venue: VenueId, host: &str) -> Result<(), String> {
    let parsed = Url::parse(&format!("wss://{host}/"))
        .map_err(|e| format!("invalid WS contender host '{host}' for {venue}: {e}"))?;
    if parsed.host_str() != Some(host) {
        return Err(format!(
            "invalid WS contender host '{host}' for {venue}: must be a bare hostname or IP (no scheme, port, or path)"
        ));
    }
    Ok(())
}

/// Replaces the host of `url` with a contender host, keeping scheme, port, path, and query.
fn url_with_host(url: &str, host: &str) -> Result<String, String> {
    let mut parsed = Url::parse(url).map_err(|e| format!("invalid WS url '{url}': {e}"))?;
    parsed
        .set_host(Some(host))
        .map_err(|e| format!("cannot set contender host '{host}' on '{url}': {e}"))?;
    Ok(parsed.into())
}

/// Evaluates the venue's shard scoreboard every `eval_interval` and signals each nominated
/// socket to reconnect. Decisions and the churn counter update under the race lock; the signal
/// is sent after releasing it.
async fn run_shard_churner(
    venue: VenueId,
    race: Arc<Mutex<VenueRace>>,
    cfg: ShardChurnConfig,
    signals: Vec<Vec<watch::Sender<u64>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut tick = interval(cfg.eval_interval);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tick.tick().await; // consume immediate first tick

    loop {
        tokio::select! {
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    return;
                }
            }
            _ = tick.tick() => {
                let decisions = {
                    let mut race = race.lock();
                    let decisions = race.shards.evaluate(&cfg, Instant::now());
                    for _ in &decisions {
                        race.dedup.record_shard_churn(venue);
                    }
                    decisions
                };
                for d in decisions {
                    info!(
                        venue = %venue,
                        url_idx = d.group,
                        conn_id = d.conn_id,
                        win_share = d.win_share,
                        contested = d.contested,
                        loss_lag_p50_us = d.loss_lag_p50_ns as f64 / 1_000.0,
                        top_conn_id = d.top_conn_id,
                        top_win_share = d.top_win_share,
                        "recycling slow WS shard; top winner stays connected"
                    );
                    signals[d.group][d.conn_id as usize].send_modify(|n| *n += 1);
                }
            }
        }
    }
}

/// Resolves when the churner nominates this socket. Never resolves when churn is disabled or the
/// churner has stopped (it only stops at shutdown, which the connection loop handles itself).
async fn churn_requested(rx: &mut Option<watch::Receiver<u64>>) {
    match rx {
        Some(rx) => {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

struct ConnTaskParams {
    adapter: Arc<dyn VenueAdapter>,
    symbols: Arc<Vec<String>>,
    url_idx: usize,
    conn_id: u8,
    cfg: Arc<RacerConfig>,
    clock: MonotonicClock,
    registry: Arc<SymbolRegistry>,
    /// Per-venue sharded race state (only contended by this venue's sockets and churner).
    race: Arc<Mutex<VenueRace>>,
    /// Contender pool for this venue (empty: connect to the adapter URL's own host via DNS).
    contenders: Arc<[WsContender]>,
    /// Churn nominations from the venue's shard churner (`None` when churn is off).
    churn_rx: Option<watch::Receiver<u64>>,
    event_tx: mpsc::Sender<NormalizedEvent>,
    shutdown_rx: watch::Receiver<bool>,
    tls_config: Arc<ClientConfig>,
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

async fn run_connection_loop(mut p: ConnTaskParams) {
    let venue = p.adapter.venue_id();
    let mut backoff = p.cfg.initial_reconnect_backoff;
    let mut attempt: u32 = 0;
    // Times the shard churner recycled this socket; each moves it to the next contender/IP slot.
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
            _ = p.shutdown_rx.changed() => {
                if *p.shutdown_rx.borrow() {
                    return;
                }
                continue;
            }
        };

        let Some(url) = plan.urls.get(p.url_idx) else {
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

        // On initial connect (`rotation == 0`), `url_idx + conn_id` assigns each racing socket a
        // distinct canonical DNS IP slot and contender `conn_id % len`. Failed attempts and shard
        // churns advance `rotation`: contenders step by one, DNS slots by an odd stride
        // (`>= conns_per_venue`) so retrying sockets rotate across power-of-two DNS pools (2/4/8
        // A-records) instead of repeating the same slot modulo pool size.
        let rotation = churns.saturating_add(attempt.saturating_sub(1) as usize);
        let n_conns = (p.cfg.conns_per_venue.max(1)) as usize;
        let stride = if n_conns.is_multiple_of(2) {
            n_conns + 1
        } else {
            n_conns
        };
        let addr_index = p
            .url_idx
            .saturating_add(p.conn_id as usize)
            .saturating_add(rotation.saturating_mul(stride));
        let (target_url, pinned_addr) = if p.contenders.is_empty() {
            (url.clone(), None)
        } else {
            let contender =
                &p.contenders[(p.conn_id as usize).saturating_add(rotation) % p.contenders.len()];
            match url_with_host(url, &contender.host) {
                Ok(target) => (target, contender.pinned_addr),
                Err(err) => {
                    warn!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        attempt,
                        next_backoff_ms = backoff.as_millis() as u64,
                        error = %err,
                        "WS contender URL rejected"
                    );
                    if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                        return;
                    }
                    backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
                    continue;
                }
            }
        };

        let connect_fut = async {
            match pinned_addr {
                Some(addr) => {
                    connect_ws_at(&target_url, addr, &p.cfg.socket, p.tls_config.clone()).await
                }
                None => {
                    connect_ws(&target_url, &p.cfg.socket, p.tls_config.clone(), addr_index).await
                }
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
                            url = %target_url,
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
                        url = %target_url,
                        pinned_addr = ?pinned_addr,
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
            _ = p.shutdown_rx.changed() => {
                if *p.shutdown_rx.borrow() {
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
                _ = p.shutdown_rx.changed() => {
                    if *p.shutdown_rx.borrow() {
                        let _ = sink.send(Message::Close(None)).await;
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
            if sleep_or_shutdown(backoff, &mut p.shutdown_rx).await {
                return;
            }
            backoff = next_backoff(backoff, p.cfg.max_reconnect_backoff, p.conn_id);
            continue;
        }

        backoff = p.cfg.initial_reconnect_backoff;
        attempt = 0;
        // The group's socket set changed: restart its race window, and ignore any churn
        // nomination aimed at the shard this socket just replaced.
        p.race
            .lock()
            .shards
            .on_group_reconnected(p.url_idx, Instant::now());
        if let Some(rx) = p.churn_rx.as_mut() {
            rx.borrow_and_update();
        }
        info!(
            venue = %venue,
            conn_id = p.conn_id,
            url = %target_url,
            pinned_addr = ?pinned_addr,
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
                _ = p.shutdown_rx.changed() => {
                    if *p.shutdown_rx.borrow() {
                        let _ = sink.send(Message::Close(None)).await;
                        return;
                    }
                }
                _ = hb.tick(), if hb_enabled => {
                    if let Some(ref ping) = plan.ping_message
                        && let Err(err) = sink.send(Message::Text(ping.clone().into())).await
                    {
                        warn!(venue = %venue, conn_id = p.conn_id, error = %err, "WS heartbeat send failed");
                        break;
                    }
                }
                _ = churn_requested(&mut p.churn_rx) => {
                    churns = churns.saturating_add(1);
                    info!(
                        venue = %venue,
                        conn_id = p.conn_id,
                        url_idx = p.url_idx,
                        url = %target_url,
                        peer = %peer_addr.map_or_else(|| "unknown".to_string(), |a| a.to_string()),
                        churns,
                        "closing slow WS shard; reconnecting on next contender"
                    );
                    let _ = sink.send(Message::Close(None)).await;
                    break;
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
                                p.race.lock().dedup.record_control_frame(venue);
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
                                        p.race.lock().dedup.record_parse_error(venue);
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
                                p.race.lock().dedup.record_control_frame(venue);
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

fn process_frame(
    raw: &[u8],
    wire_mono_ns: u64,
    wire_wall_ns: i64,
    p: &ConnTaskParams,
    s: &mut FrameScratch,
) {
    let venue = p.adapter.venue_id();
    s.parsed.clear();
    let timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, p.conn_id);

    match p.adapter.parse_frame(raw, &p.registry, timings, &mut s.parsed) {
        ParseOutcome::Events(_) => {
            if s.parsed.is_empty() {
                return;
            }
            let parsed_mono_ns = p.clock.now_mono_ns();
            let book_seq_contiguous = p.adapter.book_seq_contiguous();
            let mut first_gap: Option<(SymbolId, u64, u64)> = None;
            // Acquire the per-venue race lock once per frame (multi-event Lighter/MEXC/Gate delta
            // frames included) and never hold it across `try_send`.
            {
                let mut race = p.race.lock();
                for mut ev in s.parsed.drain(..) {
                    ev.timings.parsed_mono_ns = parsed_mono_ns;
                    match race.dedup.check_and_record(&ev) {
                        DedupOutcome::Accept { seq_gap } => {
                            // A skipped sequence on a contiguous delta stream means book updates
                            // were lost: announce it BEFORE the delta so L2 consumers stop trusting
                            // the book until the next snapshot. A snapshot after a gap re-seeds
                            // the whole book, so it needs no announcement.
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
                        DedupOutcome::Duplicate {
                            winner_conn_id,
                            latency_saved_ns,
                        } => {
                            race.shards.record_contest(
                                p.url_idx,
                                winner_conn_id,
                                p.conn_id,
                                latency_saved_ns,
                            );
                        }
                        // Trailing by more than the seen window: the worst shards land here.
                        DedupOutcome::Stale {
                            leader_conn_id,
                            behind_ns,
                        } => {
                            race.shards.record_contest(
                                p.url_idx,
                                leader_conn_id,
                                p.conn_id,
                                behind_ns,
                            );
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
                let mut race = p.race.lock();
                for _ in 0..dropped {
                    race.dedup.record_channel_drop(venue);
                }
            }
        }
        ParseOutcome::Control => {
            p.race.lock().dedup.record_control_frame(venue);
        }
        ParseOutcome::Error(reason) => {
            p.race.lock().dedup.record_parse_error(venue);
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
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
    }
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

    use super::{
        GzipDecompressError, MAX_RETAINED_GUNZIP_CAP, decompress_gzip_bounded, shrink_gunzip_buf,
    };

    fn gzip_bytes(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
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
}
