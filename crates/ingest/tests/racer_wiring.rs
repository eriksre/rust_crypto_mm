//! End-to-end `MultiConnRacer` behavior against local WebSocket servers: sequence-gap status
//! emission, contender host/IP pinning, and adaptive slow-shard churn.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{
    BookLevel, EventTimings, FeedStatusKind, MarketEvent, MonotonicClock, NormalizedEvent, SCALE,
    Side, SymbolId, SymbolRegistry, VenueId,
};
use mm_ingest::{
    MultiConnRacer, ParseOutcome, RacerConfig, ShardChurnConfig, VenueAdapter, WsContender,
};
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

/// Test venue speaking `snap:<seq>`, `delta:<seq>`, and `bbo:<seq>` text frames.
struct ScriptedAdapter {
    url: String,
    book_seq_contiguous: bool,
}

impl VenueAdapter for ScriptedAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::KrakenFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![self.url.clone()]
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        vec!["sub".to_string()]
    }

    fn book_seq_contiguous(&self) -> bool {
        self.book_seq_contiguous
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        _registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let text = std::str::from_utf8(bytes).expect("utf8 test frame");
        let Some((kind, seq)) = text.split_once(':') else {
            return ParseOutcome::Error(format!("bad test frame {text}"));
        };
        let seq: u64 = seq.parse().expect("numeric seq");
        let px = 100 * SCALE + seq as i64;
        let payload = match kind {
            "snap" => MarketEvent::BookSnapshot {
                bids: vec![BookLevel::new(px, SCALE)],
                asks: vec![BookLevel::new(px + SCALE, SCALE)],
            },
            "delta" => MarketEvent::BookDelta {
                side: Side::Bid,
                price: px,
                qty: SCALE,
                is_last_in_batch: true,
            },
            "bbo" => MarketEvent::Bbo {
                bid_px: px,
                bid_qty: SCALE,
                ask_px: px + SCALE,
                ask_qty: SCALE,
            },
            other => return ParseOutcome::Error(format!("unknown test frame kind {other}")),
        };
        out.push(NormalizedEvent {
            venue: VenueId::KrakenFutures,
            symbol: SymbolId(0),
            seq,
            timings,
            payload,
        });
        ParseOutcome::Events(1)
    }
}

fn single_conn_cfg() -> RacerConfig {
    RacerConfig {
        conns_per_venue: 1,
        shard_churn: None,
        ..RacerConfig::default()
    }
}

/// Serves `frames` to one client after its subscribe message, then idles until closed.
async fn serve_script(frames: Vec<&'static str>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = ws.next().await; // subscribe
        for frame in frames {
            ws.send(Message::Text(frame.into())).await.unwrap();
        }
        while let Some(Ok(_)) = ws.next().await {}
    });
    (addr, srv)
}

/// Runs the scripted feed through a 1-socket racer and returns every non-connection event.
async fn race_script(book_seq_contiguous: bool, frames: Vec<&'static str>) -> Vec<MarketEvent> {
    let expected_market_events = frames.len();
    let (addr, srv) = serve_script(frames).await;
    let adapter: Arc<dyn VenueAdapter> = Arc::new(ScriptedAdapter {
        url: format!("ws://{addr}"),
        book_seq_contiguous,
    });
    let racer = MultiConnRacer::new(
        single_conn_cfg(),
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![adapter],
    )
    .unwrap();
    let (mut rx, handle) = racer.start();

    let mut got = Vec::new();
    let mut market_events = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while market_events < expected_market_events {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("racer delivered the whole script in time")
            .expect("racer channel open");
        match ev.payload {
            MarketEvent::FeedStatus {
                status: FeedStatusKind::Connected | FeedStatusKind::Disconnected,
                ..
            } => {}
            MarketEvent::FeedStatus { .. } => {
                assert_eq!(ev.symbol, SymbolId(0), "gap status names the gapped symbol");
                got.push(ev.payload);
            }
            other => {
                market_events += 1;
                got.push(other);
            }
        }
    }
    handle.shutdown().await;
    srv.abort();
    got
}

fn kinds(events: &[MarketEvent]) -> Vec<String> {
    events
        .iter()
        .map(|e| match e {
            MarketEvent::BookSnapshot { .. } => "snap".to_string(),
            MarketEvent::BookDelta { price, .. } => format!("delta@{}", price - 100 * SCALE),
            MarketEvent::Bbo { .. } => "bbo".to_string(),
            MarketEvent::FeedStatus {
                status: FeedStatusKind::SequenceGap { expected, got },
                ..
            } => format!("gap {expected}->{got}"),
            other => format!("{other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_skipped_book_delta_sequence_is_announced_before_the_delta_on_contiguous_venues() {
    let frames = vec![
        "snap:1", "delta:2", "delta:5", // 3 and 4 lost
        "snap:10", // a snapshot after a jump re-seeds the whole book: no announcement
        "delta:11", "bbo:20", "bbo:40", // BBO sequence jumps are normal
    ];
    let events = race_script(true, frames).await;
    assert_eq!(
        kinds(&events),
        vec![
            "snap", "delta@2", "gap 3->5", "delta@5", "snap", "delta@11", "bbo", "bbo"
        ]
    );
}

#[tokio::test]
async fn venues_whose_book_seq_legitimately_jumps_never_emit_sequence_gaps() {
    let frames = vec!["snap:1", "delta:2", "delta:5", "delta:900"];
    let events = race_script(false, frames).await;
    assert_eq!(
        kinds(&events),
        vec!["snap", "delta@2", "delta@5", "delta@900"]
    );
}

/// What the churn test's server observed about one accepted connection.
#[derive(Debug, Clone)]
struct ServerConn {
    host: String,
    slow: bool,
    closed_by_client: bool,
}

#[tokio::test]
async fn a_socket_stuck_on_a_slow_shard_is_recycled_onto_the_next_contender_while_the_winner_stays()
{
    const SLOW_DELAY: Duration = Duration::from_millis(5);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conns: Arc<Mutex<Vec<ServerConn>>> = Arc::new(Mutex::new(Vec::new()));

    // One tick source fans out to every connection; the second accepted connection plays the
    // slow LB shard and delivers each tick 5 ms late.
    let (tick_tx, _) = broadcast::channel::<(u64, tokio::time::Instant)>(8_192);
    let producer_tx = tick_tx.clone();
    let producer = tokio::spawn(async move {
        let mut seq = 0u64;
        let mut every = tokio::time::interval(Duration::from_millis(1));
        loop {
            every.tick().await;
            seq += 1;
            let _ = producer_tx.send((seq, tokio::time::Instant::now()));
        }
    });

    let srv_conns = conns.clone();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let host = Arc::new(Mutex::new(String::new()));
            let host_cb = host.clone();
            // The callback's `Result<Response, ErrorResponse>` is tungstenite's fixed signature.
            #[allow(clippy::result_large_err)]
            let mut ws = tokio_tungstenite::accept_hdr_async(
                stream,
                move |req: &Request, resp: Response| {
                    *host_cb.lock() = req
                        .headers()
                        .get("host")
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            let (idx, slow) = {
                let mut all = srv_conns.lock();
                let idx = all.len();
                let slow = idx == 1;
                all.push(ServerConn {
                    host: host.lock().clone(),
                    slow,
                    closed_by_client: false,
                });
                (idx, slow)
            };
            let mut ticks = tick_tx.subscribe();
            let task_conns = srv_conns.clone();
            tokio::spawn(async move {
                let _ = ws.next().await; // subscribe
                loop {
                    tokio::select! {
                        tick = ticks.recv() => {
                            let Ok((seq, produced_at)) = tick else { continue };
                            if slow {
                                tokio::time::sleep_until(produced_at + SLOW_DELAY).await;
                            }
                            if ws.send(Message::Text(format!("bbo:{seq}").into())).await.is_err() {
                                break;
                            }
                        }
                        msg = ws.next() => match msg {
                            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                                task_conns.lock()[idx].closed_by_client = true;
                                break;
                            }
                            Some(Ok(_)) => {}
                        },
                    }
                }
            });
        }
    });

    let port = addr.port();
    let pinned = SocketAddr::from(([127, 0, 0, 1], port));
    let mut cfg = RacerConfig {
        conns_per_venue: 2,
        shard_churn: Some(ShardChurnConfig {
            eval_interval: Duration::from_millis(100),
            cooldown: Duration::from_secs(30),
            min_contested: 30,
            max_loser_win_share: 0.15,
            min_loser_lag_p50: Duration::from_millis(1),
        }),
        ..RacerConfig::default()
    };
    // Two contenders pinned to the same server: they differ only in the presented host, which
    // the server records, so the test can see which contender each socket used.
    cfg.contenders.insert(
        VenueId::KrakenFutures,
        vec![
            WsContender::pinned("127.0.0.1", pinned),
            WsContender::pinned("localhost", pinned),
        ],
    );
    let adapter: Arc<dyn VenueAdapter> = Arc::new(ScriptedAdapter {
        url: format!("ws://unresolvable.invalid:{port}/"),
        book_seq_contiguous: false,
    });
    let racer = MultiConnRacer::new(
        cfg,
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![adapter],
    )
    .unwrap();
    let (mut rx, handle) = racer.start();
    let drain = tokio::spawn(async move {
        let mut disconnects = Vec::new();
        while let Some(ev) = rx.recv().await {
            if let MarketEvent::FeedStatus {
                conn_id,
                status: FeedStatusKind::Disconnected,
            } = ev.payload
            {
                disconnects.push(conn_id);
            }
        }
        disconnects
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let seen = conns.lock().clone();
        if seen.len() >= 3 && seen[1].closed_by_client {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow shard was not recycled in time: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Let the replacement race for a while: the cooldown must keep it from being churned again.
    tokio::time::sleep(Duration::from_millis(400)).await;

    let seen = conns.lock().clone();
    let stats = handle.shutdown().await;
    producer.abort();
    server.abort();
    let disconnects = drain.await.unwrap();

    assert_eq!(seen.len(), 3, "exactly one reconnect: {seen:?}");
    assert!(seen[1].slow && seen[1].closed_by_client, "{seen:?}");
    assert!(
        !seen[0].closed_by_client,
        "the winning socket must never be recycled: {seen:?}"
    );
    let mut first_hosts = vec![seen[0].host.clone(), seen[1].host.clone()];
    first_hosts.sort();
    assert_eq!(
        first_hosts,
        vec![format!("127.0.0.1:{port}"), format!("localhost:{port}")],
        "racing sockets start on distinct contenders"
    );
    assert_ne!(
        seen[2].host, seen[1].host,
        "the recycled socket moves to the next contender"
    );
    assert_eq!(stats[&VenueId::KrakenFutures].shard_churns, 1);
    assert_eq!(
        disconnects.len(),
        1,
        "only the churned socket disconnected before shutdown: {disconnects:?}"
    );
}
