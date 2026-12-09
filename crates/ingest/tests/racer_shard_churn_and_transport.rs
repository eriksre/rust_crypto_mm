//! End-to-end `MultiConnRacer` behaviour against local mock venues: adaptive load-balancer shard
//! churn, alternate-host racing, pinned edge addresses, and `permessage-deflate`-gated endpoints
//! (dYdX from Tokyo).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{
    EventTimings, FeedStatusKind, MarketEvent, MonotonicClock, NormalizedEvent, SCALE, Side,
    SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_ingest::venues::DydxV4Adapter;
use mm_ingest::{
    DedupOutcome, MultiConnRacer, PacketDeduplicator, ParseOutcome, RaceStatsSnapshot, RacerConfig,
    ShardChurnConfig, VenueAdapter,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

// ---------------------------------------------------------------------------------------------
// Mock racing venue: one frame per millisecond, fanned out to every socket with a per-socket delay.
// ---------------------------------------------------------------------------------------------

/// How the mock venue treats the `k`-th accepted socket (a stand-in for the LB shard it lands on).
#[derive(Clone, Copy)]
enum Shard {
    Fast,
    Slow(Duration),
    /// Slow, then the venue closes the socket after `after`.
    SlowThenClosed {
        delay: Duration,
        after: Duration,
    },
    /// The venue drops the TCP connection before the WS handshake.
    Refused,
}

#[derive(Debug, Default, Clone)]
struct SocketLog {
    host: String,
    closed_by_client: bool,
    closed_by_venue: bool,
}

#[derive(Default)]
struct VenueLog {
    /// Keyed by accept order `k`, the index `Shard` roles are assigned by.
    sockets: Mutex<BTreeMap<usize, SocketLog>>,
    refused: Mutex<u32>,
}

impl VenueLog {
    fn sockets(&self) -> BTreeMap<usize, SocketLog> {
        self.sockets.lock().unwrap().clone()
    }
}

async fn spawn_racing_venue(shard_for: fn(usize) -> Shard) -> (SocketAddr, Arc<VenueLog>) {
    spawn_racing_venue_by_host(shard_for, |_| None).await
}

/// Like [`spawn_racing_venue`], but `host_delay` can override a socket's delay by the `Host` it
/// dialed: one load-balancer pool per hostname (e.g. a slower CDN in front of the same origin).
async fn spawn_racing_venue_by_host(
    shard_for: fn(usize) -> Shard,
    host_delay: fn(&str) -> Option<Duration>,
) -> (SocketAddr, Arc<VenueLog>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let log = Arc::new(VenueLog::default());
    let (frames_tx, _) = broadcast::channel::<(u64, Instant)>(4_096);

    let tick_tx = frames_tx.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(1));
        let mut seq = 0u64;
        loop {
            tick.tick().await;
            seq += 1;
            let _ = tick_tx.send((seq, Instant::now()));
        }
    });

    let accept_log = log.clone();
    tokio::spawn(async move {
        let mut accepted = 0usize;
        while let Ok((tcp, _)) = listener.accept().await {
            let k = accepted;
            accepted += 1;
            let (delay, close_after) = match shard_for(k) {
                Shard::Refused => {
                    *accept_log.refused.lock().unwrap() += 1;
                    drop(tcp);
                    continue;
                }
                Shard::Fast => (Duration::ZERO, None),
                Shard::Slow(delay) => (delay, None),
                Shard::SlowThenClosed { delay, after } => (delay, Some(after)),
            };
            let log = accept_log.clone();
            let frames = frames_tx.subscribe();
            tokio::spawn(serve_racing_socket(
                k,
                tcp,
                log,
                frames,
                delay,
                close_after,
                host_delay,
            ));
        }
    });
    (addr, log)
}

async fn serve_racing_socket(
    k: usize,
    tcp: TcpStream,
    log: Arc<VenueLog>,
    mut frames: broadcast::Receiver<(u64, Instant)>,
    delay: Duration,
    close_after: Option<Duration>,
    host_delay: fn(&str) -> Option<Duration>,
) {
    let host = Arc::new(Mutex::new(String::new()));
    let host_cb = host.clone();
    #[expect(
        clippy::result_large_err,
        reason = "callback signature is fixed by tungstenite's accept_hdr_async"
    )]
    let ws = tokio_tungstenite::accept_hdr_async(tcp, move |req: &Request, resp: Response| {
        *host_cb.lock().unwrap() = req
            .headers()
            .get("host")
            .map(|h| h.to_str().unwrap().to_string())
            .unwrap_or_default();
        Ok(resp)
    })
    .await
    .unwrap();
    let host = host.lock().unwrap().clone();
    let delay = host_delay(&host).unwrap_or(delay);
    log.sockets.lock().unwrap().insert(
        k,
        SocketLog {
            host,
            ..SocketLog::default()
        },
    );
    let (mut sink, mut stream) = ws.split();
    let opened = Instant::now();
    loop {
        tokio::select! {
            msg = stream.next() => match msg {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                    log.sockets.lock().unwrap().get_mut(&k).unwrap().closed_by_client = true;
                    return;
                }
                Some(Ok(_)) => {}
            },
            frame = frames.recv() => match frame {
                Ok((seq, generated)) => {
                    if close_after.is_some_and(|after| opened.elapsed() >= after) {
                        log.sockets.lock().unwrap().get_mut(&k).unwrap().closed_by_venue = true;
                        let _ = sink.send(Message::Close(None)).await;
                        return;
                    }
                    tokio::time::sleep_until(generated + delay).await;
                    if sink.send(Message::Text(seq.to_string().into())).await.is_err() {
                        // The client closed first; its Close may not have been read yet.
                        log.sockets.lock().unwrap().get_mut(&k).unwrap().closed_by_client = true;
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return,
            },
        }
    }
}

/// Parses the mock venue's `"<seq>"` frames into sequenced BBOs.
struct SeqBboAdapter {
    url: String,
    alt_hosts: &'static [&'static str],
    /// `conn_id`s passed to `on_disconnect`, in call order.
    disconnects: Mutex<Vec<u8>>,
}

impl SeqBboAdapter {
    fn new(url: String, alt_hosts: &'static [&'static str]) -> Arc<Self> {
        Arc::new(Self {
            url,
            alt_hosts,
            disconnects: Mutex::new(Vec::new()),
        })
    }
}

impl VenueAdapter for SeqBboAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BinanceFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![self.url.clone()]
    }

    fn alt_ws_hosts(&self) -> &'static [&'static str] {
        self.alt_hosts
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        vec!["subscribe".to_string()]
    }

    fn on_disconnect(&self, conn_id: u8) {
        self.disconnects.lock().unwrap().push(conn_id);
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let Some(seq) = std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()) else {
            return ParseOutcome::Error("not a seq frame".to_string());
        };
        out.push(NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: registry.get("BTC-USDT").unwrap(),
            seq,
            timings,
            payload: MarketEvent::Bbo {
                bid_px: 100 * SCALE,
                bid_qty: SCALE,
                ask_px: 101 * SCALE,
                ask_qty: SCALE,
            },
        });
        ParseOutcome::Events(1)
    }
}

struct RunResult {
    stats: RaceStatsSnapshot,
    /// `conn_id`s that reported `Disconnected` before shutdown.
    disconnected_conns: BTreeSet<u8>,
    /// One `conn_id` per `Disconnected` status read before shutdown.
    disconnect_events: Vec<u8>,
    /// `on_disconnect` calls the adapter received before shutdown.
    on_disconnect_before_shutdown: Vec<u8>,
    sockets_before_shutdown: BTreeMap<usize, SocketLog>,
    elapsed: Duration,
}

async fn run_racer(
    adapter: Arc<SeqBboAdapter>,
    cfg: RacerConfig,
    log: &VenueLog,
    run_for: Duration,
) -> RunResult {
    let racer = MultiConnRacer::new(
        cfg,
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![adapter.clone()],
    )
    .unwrap();
    let started = Instant::now();
    let (mut rx, handle) = racer.start();
    let mut disconnected_conns = BTreeSet::new();
    let mut disconnect_events = Vec::new();
    let deadline = started + run_for;
    while let Ok(Some(ev)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        if let MarketEvent::FeedStatus {
            conn_id,
            status: FeedStatusKind::Disconnected,
        } = ev.payload
        {
            disconnected_conns.insert(conn_id);
            disconnect_events.push(conn_id);
        }
    }
    let on_disconnect_before_shutdown = adapter.disconnects.lock().unwrap().clone();
    let sockets_before_shutdown = log.sockets();
    let elapsed = started.elapsed();
    let mut stats = handle.shutdown().await;
    RunResult {
        stats: stats.remove(&VenueId::BinanceFutures).unwrap(),
        disconnected_conns,
        disconnect_events,
        on_disconnect_before_shutdown,
        sockets_before_shutdown,
        elapsed,
    }
}

fn racing_cfg(shard_churn: Option<ShardChurnConfig>) -> RacerConfig {
    RacerConfig {
        conns_per_venue: 2,
        initial_reconnect_backoff: Duration::from_millis(20),
        max_reconnect_backoff: Duration::from_millis(200),
        shard_churn,
        ..RacerConfig::default()
    }
}

const EPOCH: Duration = Duration::from_millis(300);

fn fast_churn() -> ShardChurnConfig {
    ShardChurnConfig {
        interval: EPOCH,
        min_contested: 50,
        loser_ratio: 0.35,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_churn_redraws_only_the_slow_loser_and_never_drops_the_winner() {
    // The first socket lands on a fast shard; every later socket (including the churned
    // connection's replacements) lands 3 ms behind it.
    let (addr, log) = spawn_racing_venue(|k| {
        if k == 0 {
            Shard::Fast
        } else {
            Shard::Slow(Duration::from_millis(3))
        }
    })
    .await;
    let adapter = SeqBboAdapter::new(format!("ws://{addr}/feed"), &[]);

    let run = run_racer(
        adapter,
        racing_cfg(Some(fast_churn())),
        &log,
        Duration::from_millis(1_600),
    )
    .await;

    let sockets = &run.sockets_before_shutdown;
    assert!(
        !sockets[&0].closed_by_client,
        "the winning connection's socket must never be churned: {sockets:?}"
    );
    assert!(
        sockets[&1].closed_by_client && sockets.contains_key(&2),
        "the slow socket must be closed by the racer and replaced: {sockets:?}"
    );
    assert_eq!(
        run.disconnected_conns.len(),
        1,
        "only the losing conn_id may ever disconnect: {:?}",
        run.disconnected_conns
    );
    // At most one churn per epoch per venue, so a permanently slow shard cannot storm.
    let max_churns = run.elapsed.as_millis() as u64 / EPOCH.as_millis() as u64;
    assert!(
        (1..=max_churns).contains(&run.stats.shard_churns),
        "expected 1..={max_churns} churns in {:?}, got {}",
        run.elapsed,
        run.stats.shard_churns
    );
    assert_eq!(
        sockets.values().filter(|s| s.closed_by_client).count() as u64,
        run.stats.shard_churns,
        "every churn closes exactly one slow socket"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_churn_never_fires_while_only_one_connection_is_up() {
    // The slow socket races (and loses) for 120 ms, then the venue closes it and refuses every
    // reconnect, so at the first evaluation only the winner is up.
    let (addr, log) = spawn_racing_venue(|k| match k {
        0 => Shard::Fast,
        1 => Shard::SlowThenClosed {
            delay: Duration::from_millis(3),
            after: Duration::from_millis(120),
        },
        _ => Shard::Refused,
    })
    .await;
    let adapter = SeqBboAdapter::new(format!("ws://{addr}/feed"), &[]);

    let run = run_racer(
        adapter,
        racing_cfg(Some(fast_churn())),
        &log,
        Duration::from_millis(1_100),
    )
    .await;

    let sockets = &run.sockets_before_shutdown;
    assert!(
        sockets[&1].closed_by_venue,
        "scenario: slow socket must have raced then dropped: {sockets:?}"
    );
    assert!(
        *log.refused.lock().unwrap() > 0,
        "scenario: its reconnects must be refused"
    );
    assert!(
        run.stats.duplicates_dropped > 0,
        "scenario: the two sockets must have raced"
    );
    assert_eq!(run.stats.shard_churns, 0);
    assert!(
        !sockets[&0].closed_by_client,
        "the only live connection must be kept: {sockets:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alternate_host_is_dialed_by_odd_connections() {
    let (addr, log) = spawn_racing_venue(|_| Shard::Fast).await;
    let adapter = SeqBboAdapter::new(
        format!("ws://127.0.0.1:{}/feed", addr.port()),
        &["localhost"],
    );

    let run = run_racer(adapter, racing_cfg(None), &log, Duration::from_millis(400)).await;

    let hosts: BTreeSet<String> = run
        .sockets_before_shutdown
        .values()
        .map(|s| s.host.clone())
        .collect();
    let expected: BTreeSet<String> = [
        format!("127.0.0.1:{}", addr.port()),
        format!("localhost:{}", addr.port()),
    ]
    .into();
    assert_eq!(hosts, expected);
    assert!(
        run.stats.duplicates_dropped > 0,
        "both hosts must carry the raced feed"
    );
}

fn seq_bbo(seq: u64, conn_id: u8, wire_mono_ns: u64) -> NormalizedEvent {
    NormalizedEvent {
        venue: VenueId::BinanceFutures,
        symbol: SymbolRegistry::with_defaults().get("BTC-USDT").unwrap(),
        seq,
        timings: EventTimings::from_wire(wire_mono_ns, 0, conn_id),
        payload: MarketEvent::Bbo {
            bid_px: 100 * SCALE,
            bid_qty: SCALE,
            ask_px: 101 * SCALE,
            ask_qty: SCALE,
        },
    }
}

#[test]
fn a_duplicate_older_than_the_seen_window_is_lost_to_the_leader_without_a_saving_sample() {
    const MS: u64 = 1_000_000;
    let mut dedup = PacketDeduplicator::default();
    // One frame per ms. Conn 0 delivers on time, conn 1 100 frames late (past the 64-frame seen
    // window), conn 2 10 frames late (inside it).
    for t in 1..=300u64 {
        assert!(matches!(
            dedup.check_and_record(&seq_bbo(t, 0, t * MS)),
            DedupOutcome::Accept { .. }
        ));
        if t > 100 {
            assert_eq!(
                dedup.check_and_record(&seq_bbo(t - 100, 1, t * MS)),
                DedupOutcome::Stale { leader_conn_id: 0 },
                "the lagging connection must lose to the high-water connection"
            );
        }
        if t > 10 {
            assert_eq!(
                dedup.check_and_record(&seq_bbo(t - 10, 2, t * MS)),
                DedupOutcome::Duplicate {
                    winner_conn_id: 0,
                    latency_saved_ns: 10 * MS,
                }
            );
        }
    }
    let stats = dedup.stats_for(VenueId::BinanceFutures, 3).unwrap();
    assert_eq!(stats.duplicates_dropped, 200 + 290);
    // Only conn 2's measured savings reach the histogram; conn 1's are unknown, not zero.
    assert_eq!(stats.saved_samples, 290);
    // HdrHistogram keeps 3 significant digits.
    assert!(
        (stats.saved_max_us - 10_000.0).abs() <= 10.0,
        "{}",
        stats.saved_max_us
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lagging_past_the_dedup_window_is_still_churned() {
    // Every socket after the first lags 150 frames (150 ms at one frame per ms), so none of its
    // duplicates is still in the 64-entry seen window when it arrives.
    let (addr, log) = spawn_racing_venue(|k| {
        if k == 0 {
            Shard::Fast
        } else {
            Shard::Slow(Duration::from_millis(150))
        }
    })
    .await;
    let adapter = SeqBboAdapter::new(format!("ws://{addr}/feed"), &[]);

    let run = run_racer(
        adapter.clone(),
        racing_cfg(Some(fast_churn())),
        &log,
        Duration::from_millis(1_600),
    )
    .await;

    let sockets = &run.sockets_before_shutdown;
    assert!(
        !sockets[&0].closed_by_client,
        "the leading connection must keep its socket: {sockets:?}"
    );
    assert!(
        sockets[&1].closed_by_client && sockets.contains_key(&2),
        "the lagging socket must be churned and replaced: {sockets:?}"
    );
    assert!(run.stats.shard_churns >= 1);
    assert!(
        run.stats.duplicates_dropped > 0,
        "scenario: the sockets raced"
    );
    assert_eq!(
        run.stats.saved_samples, 0,
        "duplicates past the window have no measurable saving and must stay out of the histogram"
    );

    // Which conn_id drew the fast shard depends on accept order; the other one is churned.
    assert_eq!(
        run.disconnected_conns.len(),
        1,
        "only the lagging conn_id may disconnect: {:?}",
        run.disconnected_conns
    );
    let loser = *run.disconnected_conns.first().unwrap();
    let leader = 1 - loser;

    // The racer releases per-connection parser state each time a socket closes...
    let count = |calls: &[u8], conn: u8| calls.iter().filter(|&&c| c == conn).count();
    let before = &run.on_disconnect_before_shutdown;
    assert!(
        count(before, loser) >= count(&run.disconnect_events, loser),
        "conn {loser} disconnected {} times but on_disconnect saw {before:?}",
        count(&run.disconnect_events, loser)
    );
    // ...and at shutdown, where the never-churned leader closes for the first time.
    assert_eq!(count(before, leader), 0, "{before:?}");
    let after = adapter.disconnects.lock().unwrap().clone();
    assert_eq!(count(&after, leader), 1, "{after:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_churned_alternate_host_loser_reconnects_to_the_primary_host() {
    // The alternate host is a slower CDN in front of the same feed: every socket dialed through
    // it lags 3 ms, whichever backend it lands on.
    let (addr, log) = spawn_racing_venue_by_host(
        |_| Shard::Fast,
        |host| {
            host.starts_with("localhost")
                .then_some(Duration::from_millis(3))
        },
    )
    .await;
    let primary = format!("127.0.0.1:{}", addr.port());
    let alternate = format!("localhost:{}", addr.port());
    let adapter = SeqBboAdapter::new(format!("ws://{primary}/feed"), &["localhost"]);

    let run = run_racer(
        adapter,
        racing_cfg(Some(fast_churn())),
        &log,
        Duration::from_millis(1_000),
    )
    .await;

    let sockets = &run.sockets_before_shutdown;
    let first_alternate = sockets
        .values()
        .find(|s| s.host == alternate)
        .expect("conn 1 starts on the alternate host");
    assert!(
        first_alternate.closed_by_client && run.stats.shard_churns >= 1,
        "the slow alternate-host connection must be churned: {sockets:?}"
    );
    assert!(
        sockets.values().filter(|s| s.host == primary).count() >= 2,
        "after its churn the loser must race on the primary host, not redraw the slow one: {sockets:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_racer_handle_without_shutdown_closes_every_socket_and_ends_the_stream() {
    let (addr, log) = spawn_racing_venue(|_| Shard::Fast).await;
    let racer = MultiConnRacer::new(
        racing_cfg(Some(fast_churn())),
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![SeqBboAdapter::new(format!("ws://{addr}/feed"), &[])],
    )
    .unwrap();
    let (mut rx, handle) = racer.start();

    let mut connected = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while connected.len() < 2 {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("both connections must come up")
            .expect("stream open while the handle lives");
        if let MarketEvent::FeedStatus {
            conn_id,
            status: FeedStatusKind::Connected,
        } = ev.payload
        {
            connected.insert(conn_id);
        }
    }

    drop(handle);
    // Every connection task exits, dropping its event sender, so the stream ends.
    tokio::time::timeout(Duration::from_secs(3), async {
        while rx.recv().await.is_some() {}
    })
    .await
    .expect("connection tasks must stop once the handle is dropped");
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log.sockets().values().all(|s| s.closed_by_client) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let sockets = log.sockets();
    assert_eq!(sockets.len(), 2, "{sockets:?}");
    assert!(
        sockets.values().all(|s| s.closed_by_client),
        "every socket must be closed by the racer: {sockets:?}"
    );
}

/// `ws://<host>:<port>/feed` for a host that DNS can never resolve.
fn unresolvable_url(host: &str, port: u16) -> String {
    format!("ws://{host}:{port}/feed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pinned_hosts_are_dialed_at_their_pinned_address_and_keep_their_hostname() {
    let (addr, log) = spawn_racing_venue(|_| Shard::Fast).await;
    let adapter = SeqBboAdapter::new(
        unresolvable_url("feed.invalid", addr.port()),
        &["alt.invalid"],
    );
    let mut cfg = racing_cfg(None);
    cfg.pinned_ws_addrs = HashMap::from([
        ("feed.invalid".to_string(), vec![addr]),
        ("alt.invalid".to_string(), vec![addr]),
    ]);

    let run = run_racer(adapter, cfg, &log, Duration::from_millis(400)).await;

    let hosts: BTreeSet<String> = run
        .sockets_before_shutdown
        .values()
        .map(|s| s.host.clone())
        .collect();
    let expected: BTreeSet<String> = [
        format!("feed.invalid:{}", addr.port()),
        format!("alt.invalid:{}", addr.port()),
    ]
    .into();
    assert_eq!(
        hosts, expected,
        "each racing socket presents its own hostname to the pinned address"
    );
    assert!(
        run.stats.duplicates_dropped > 0,
        "both pinned sockets must carry the raced feed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_pinned_address_falls_back_to_the_next_one_without_a_reconnect_backoff() {
    let (addr, log) = spawn_racing_venue(|_| Shard::Fast).await;
    let dead = {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        closed.local_addr().unwrap()
    };
    let adapter = SeqBboAdapter::new(unresolvable_url("feed.invalid", addr.port()), &[]);
    let mut cfg = racing_cfg(None);
    // Racing sockets start on different pinned addresses, so one of them starts on the dead one.
    cfg.pinned_ws_addrs = HashMap::from([("feed.invalid".to_string(), vec![dead, addr])]);
    // A failed connect attempt would park its socket far beyond this test's run.
    cfg.initial_reconnect_backoff = Duration::from_secs(10);
    cfg.max_reconnect_backoff = Duration::from_secs(10);

    let run = run_racer(adapter, cfg, &log, Duration::from_millis(400)).await;

    assert_eq!(
        run.sockets_before_shutdown.len(),
        2,
        "both racing sockets must reach the live pinned address in their first attempt"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pinned_hostname_matches_its_url_host_case_insensitively() {
    let (addr, log) = spawn_racing_venue(|_| Shard::Fast).await;
    let adapter = SeqBboAdapter::new(unresolvable_url("feed.invalid", addr.port()), &[]);
    let mut cfg = racing_cfg(None);
    cfg.pinned_ws_addrs = HashMap::from([("FEED.Invalid".to_string(), vec![addr])]);
    // Falling back to DNS would fail and park both sockets far beyond this test's run.
    cfg.initial_reconnect_backoff = Duration::from_secs(10);
    cfg.max_reconnect_backoff = Duration::from_secs(10);

    let run = run_racer(adapter, cfg, &log, Duration::from_millis(400)).await;

    assert_eq!(run.sockets_before_shutdown.len(), 2);
}

#[test]
fn pinned_addresses_that_could_never_be_dialed_are_rejected() {
    let adapter = || -> Arc<dyn VenueAdapter> {
        SeqBboAdapter::new(unresolvable_url("feed.invalid", 443), &["alt.invalid"])
    };
    let new_racer = |pinned: HashMap<String, Vec<SocketAddr>>| {
        let mut cfg = racing_cfg(None);
        cfg.pinned_ws_addrs = pinned;
        MultiConnRacer::new(
            cfg,
            MonotonicClock::new(),
            Arc::new(SymbolRegistry::with_defaults()),
            vec!["BTC-USDT".to_string()],
            vec![adapter()],
        )
        .map(|_| ())
    };
    let addr = SocketAddr::from(([127, 0, 0, 1], 443));

    assert!(new_racer(HashMap::from([("alt.invalid".to_string(), vec![addr])])).is_ok());
    let typo = new_racer(HashMap::from([("fed.invalid".to_string(), vec![addr])]))
        .expect_err("a host no venue dials must be rejected, not silently ignored");
    assert!(typo.contains("fed.invalid"), "{typo}");
    let empty = new_racer(HashMap::from([("feed.invalid".to_string(), vec![])]))
        .expect_err("an empty pinned list must be rejected");
    assert!(empty.contains("feed.invalid"), "{empty}");
}

// ---------------------------------------------------------------------------------------------
// dYdX behind a Cloudflare-style `permessage-deflate` gate (what the Tokyo NRT POP does).
// ---------------------------------------------------------------------------------------------

/// Real `DydxV4Adapter` pointed at a local URL.
struct LocalDydx {
    url: String,
}

impl VenueAdapter for LocalDydx {
    fn venue_id(&self) -> VenueId {
        DydxV4Adapter.venue_id()
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![self.url.clone()]
    }

    fn requires_permessage_deflate(&self) -> bool {
        DydxV4Adapter.requires_permessage_deflate()
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        DydxV4Adapter.subscribe_messages(symbols)
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        DydxV4Adapter.parse_frame(bytes, registry, timings, out)
    }
}

const GATE_426_BODY: &str = "This WebSocket endpoint requires permessage-deflate compression.";

/// Unmasked server frame.
fn server_frame(fin: bool, rsv1: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut f = vec![(u8::from(fin) << 7) | (u8::from(rsv1) << 6) | opcode];
    match payload.len() {
        n if n < 126 => f.push(n as u8),
        n if n <= u16::MAX as usize => {
            f.push(126);
            f.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            f.push(127);
            f.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    f.extend_from_slice(payload);
    f
}

/// RFC 7692 message compression with context takeover: sync flush, strip the trailing
/// `00 00 ff ff`.
fn deflate_message(c: &mut flate2::Compress, msg: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(msg.len() + 64);
    let before = c.total_in();
    while (c.total_in() - before) < msg.len() as u64
        || out.len() < 4
        || !out.ends_with(&[0, 0, 0xff, 0xff])
    {
        out.reserve(256);
        let consumed = (c.total_in() - before) as usize;
        c.compress_vec(&msg[consumed..], &mut out, flate2::FlushCompress::Sync)
            .unwrap();
    }
    out.truncate(out.len() - 4);
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dydx_streams_through_a_permessage_deflate_gate() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (offered_tx, mut offered_rx) = mpsc::unbounded_channel::<bool>();

    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let offered_tx = offered_tx.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    tcp.read_exact(&mut byte).await.unwrap();
                    head.push(byte[0]);
                }
                let head = String::from_utf8(head).unwrap();
                let header = |name: &str| {
                    head.lines().find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.trim()
                            .eq_ignore_ascii_case(name)
                            .then(|| v.trim().to_string())
                    })
                };
                let offered = header("sec-websocket-extensions")
                    .is_some_and(|v| v.contains("permessage-deflate"));
                offered_tx.send(offered).unwrap();
                if !offered {
                    let resp = format!(
                        "HTTP/1.1 426 Upgrade Required\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{GATE_426_BODY}",
                        GATE_426_BODY.len()
                    );
                    tcp.write_all(resp.as_bytes()).await.unwrap();
                    return;
                }
                let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(
                    header("sec-websocket-key").unwrap().as_bytes(),
                );
                let mut c = flate2::Compress::new(flate2::Compression::default(), false);

                // The first compressed message shares the TCP write with the 101 response.
                let mut first = format!(
                    "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover\r\n\r\n"
                )
                .into_bytes();
                let connected = br#"{"type":"connected","connection_id":"c-1","message_id":0}"#;
                first.extend(server_frame(
                    true,
                    true,
                    0x1,
                    &deflate_message(&mut c, connected),
                ));
                tcp.write_all(&first).await.unwrap();

                // Wait for the client's subscriptions before streaming channel data.
                let mut buf = [0u8; 1024];
                let _ = tcp.read(&mut buf).await.unwrap();

                // Order book snapshot: compressed, fragmented, with a ping between fragments.
                let snapshot = br#"{"type":"subscribed","connection_id":"c-1","message_id":1,"channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[{"price":"46550","size":"4.2028"},{"price":"46549","size":"1"}],"asks":[{"price":"46552","size":"1.5"}]}}"#;
                let z = deflate_message(&mut c, snapshot);
                let (z1, z2) = z.split_at(z.len() / 2);
                let mut burst = server_frame(false, true, 0x1, z1);
                burst.extend(server_frame(true, false, 0x9, b"ping"));
                burst.extend(server_frame(true, false, 0x0, z2));
                // Trade: compressed, back-references the snapshot's dictionary (context takeover).
                let trade = br#"{"type":"channel_data","connection_id":"c-1","message_id":2,"channel":"v4_trades","id":"BTC-USD","contents":{"trades":[{"id":"06fb09fd0000000200000002","side":"SELL","size":"0.0001","price":"46550","type":"LIMIT","createdAt":"2026-12-08T15:42:47.649Z","createdAtHeight":"117115389"}]}}"#;
                burst.extend(server_frame(
                    true,
                    true,
                    0x1,
                    &deflate_message(&mut c, trade),
                ));
                // Uncompressed message after negotiation (RFC 7692 allows it).
                let delta = br#"{"type":"channel_data","connection_id":"c-1","message_id":3,"id":"BTC-USD","channel":"v4_orderbook","version":"1.0.0","contents":{"bids":[["46549","0"]]}}"#;
                burst.extend(server_frame(true, false, 0x1, delta));
                tcp.write_all(&burst).await.unwrap();
                while tcp.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            });
        }
    });

    let cfg = RacerConfig {
        conns_per_venue: 1,
        shard_churn: None,
        ..RacerConfig::default()
    };
    let racer = MultiConnRacer::new(
        cfg,
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![Arc::new(LocalDydx {
            url: format!("ws://{addr}/v4/ws"),
        })],
    )
    .unwrap();
    let (mut rx, handle) = racer.start();

    let mut market = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while market.len() < 3 {
        let Ok(Some(ev)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            break;
        };
        if !matches!(ev.payload, MarketEvent::FeedStatus { .. }) {
            market.push(ev.payload);
        }
    }
    let stats = handle.shutdown().await;

    assert_eq!(
        offered_rx.recv().await,
        Some(true),
        "first upgrade must offer permessage-deflate"
    );
    let px = |s: &[u8]| parse_fixed_e8(s).unwrap();
    assert_eq!(
        market.len(),
        3,
        "snapshot, trade and delta must all arrive: {market:?}"
    );
    let MarketEvent::BookSnapshot { bids, asks } = &market[0] else {
        panic!("expected snapshot first, got {:?}", market[0]);
    };
    assert_eq!((bids.len(), asks.len()), (2, 1));
    assert_eq!((bids[0].price, bids[0].qty), (px(b"46550"), px(b"4.2028")));
    assert!(
        matches!(
            market[1],
            MarketEvent::Trade { price, qty, aggressor_side: Side::Ask, .. }
                if price == px(b"46550") && qty == px(b"0.0001")
        ),
        "trade decoded from a context-takeover message: {:?}",
        market[1]
    );
    assert!(matches!(
        market[2],
        MarketEvent::BookDelta {
            side: Side::Bid,
            qty: 0,
            ..
        }
    ));
    let s = &stats[&VenueId::DydxV4];
    assert_eq!(s.parse_errors, 0);
    // `connected` is a control frame; it arrived compressed in the same segment as the 101.
    assert_eq!(s.control_frames, 1);
}
