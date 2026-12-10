//! `mm probe ws-race` end to end against two local WebSocket servers fed by one source.
//! Server B forwards every frame 30 ms after server A. Contenders connect IP-pinned under a
//! fake hostname and frames go through the production Binance futures parser.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{EventTimings, NormalizedEvent, SymbolRegistry, VenueId};
use mm_ingest::venues::BinanceFuturesAdapter;
use mm_ingest::{ParseOutcome, VenueAdapter};
use mm_probe::race::{ContenderEndpoint, ContenderSpec, RaceConfig, run_race};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::tungstenite::Message;

const FRAMES: u64 = 200;
const B_DELAY: Duration = Duration::from_millis(30);

fn book_ticker(u: u64) -> String {
    format!(
        r#"{{"stream":"btcusdt@bookTicker","data":{{"e":"bookTicker","u":{u},"s":"BTCUSDT","b":"97000.10","B":"1.500","a":"97000.20","A":"2.000","T":1733700000000,"E":1733700000001}}}}"#
    )
}

/// WS server that forwards source frames `delay` after they were emitted.
async fn spawn_ws(
    tx: broadcast::Sender<(Instant, String)>,
    delay: Duration,
    connected: Arc<AtomicUsize>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let mut rx = tx.subscribe();
            let connected = connected.clone();
            tokio::spawn(async move {
                let Ok(ws) = tokio_tungstenite::accept_async(sock).await else {
                    return;
                };
                let (mut sink, mut stream) = ws.split();
                // Drain client frames (subscriptions, pongs) in the background.
                tokio::spawn(async move { while stream.next().await.is_some() {} });
                connected.fetch_add(1, Ordering::SeqCst);
                while let Ok((emitted, frame)) = rx.recv().await {
                    sleep_until(emitted + delay).await;
                    if sink.send(Message::Text(frame.into())).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn race_attributes_winner_and_measures_lead() {
    let (tx, _) = broadcast::channel::<(Instant, String)>(4096);
    let connected = Arc::new(AtomicUsize::new(0));
    let a = spawn_ws(tx.clone(), Duration::ZERO, connected.clone()).await;
    let b = spawn_ws(tx.clone(), B_DELAY, connected.clone()).await;

    // Source: wait for both contenders, then emit one bookTicker every 2 ms.
    let source_tx = tx.clone();
    let source_connected = connected.clone();
    tokio::spawn(async move {
        while source_connected.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for u in 1..=FRAMES {
            let _ = source_tx.send((Instant::now(), book_ticker(u)));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    let url = "ws://race.mock/public/stream?streams=btcusdt@bookTicker".to_string();
    let specs = vec![
        ContenderSpec {
            label: "fast".into(),
            endpoint: ContenderEndpoint::Url { url: url.clone() },
            addr: Some(a),
        },
        ContenderSpec {
            label: "slow".into(),
            endpoint: ContenderEndpoint::Url { url },
            addr: Some(b),
        },
    ];
    let symbols = vec!["BTC-USDT".to_string()];
    let registry = Arc::new(SymbolRegistry::from_symbols(&symbols).unwrap());
    let report = run_race(
        Arc::new(BinanceFuturesAdapter::default()),
        registry,
        specs,
        RaceConfig::new(symbols, Duration::from_millis(2500)),
        std::future::pending::<()>(),
    )
    .await
    .unwrap();

    assert_eq!(
        report.contested_keys, FRAMES,
        "every update delivered by both"
    );
    assert_eq!(report.uncontested_keys, 0);
    let fast = &report.contenders[0];
    let slow = &report.contenders[1];
    assert_eq!(fast.conn.frames, FRAMES);
    assert_eq!(slow.conn.frames, FRAMES);
    assert_eq!(fast.conn.parse_errors + slow.conn.parse_errors, 0);
    assert_eq!(fast.conn.channel_dropped + slow.conn.channel_dropped, 0);

    // The undelayed server wins (allow a couple of scheduler hiccups on a loaded machine).
    assert!(fast.race.win_rate.unwrap() >= 0.99, "{:?}", fast.race);
    assert_eq!(fast.race.wins + slow.race.wins, FRAMES);
    assert_eq!(report.leader, Some(0));

    // Lead tracks the injected 30 ms delay.
    let lead = fast.race.lead.unwrap();
    assert!(
        (20_000.0..=200_000.0).contains(&lead.p50_us),
        "lead p50 {} us",
        lead.p50_us
    );
    let lag = slow.race.lag.unwrap();
    assert!(
        (20_000.0..=200_000.0).contains(&lag.p50_us),
        "lag p50 {} us",
        lag.p50_us
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unpinned_contenders_report_the_peer_they_connected_to() {
    // Without `--fanout-ips` contenders resolve their URL host themselves; the report must still
    // say which IP each one raced from.
    let (tx, _) = broadcast::channel::<(Instant, String)>(16);
    let connected = Arc::new(AtomicUsize::new(0));
    let a = spawn_ws(tx.clone(), Duration::ZERO, connected.clone()).await;
    let b = spawn_ws(tx.clone(), Duration::ZERO, connected.clone()).await;
    let url = |addr: SocketAddr| ContenderEndpoint::Url {
        url: format!(
            "ws://127.0.0.1:{}/public/stream?streams=btcusdt@bookTicker",
            addr.port()
        ),
    };
    let specs = vec![
        ContenderSpec {
            label: "a".into(),
            endpoint: url(a),
            addr: None,
        },
        ContenderSpec {
            label: "b".into(),
            endpoint: url(b),
            addr: None,
        },
    ];
    let symbols = vec!["BTC-USDT".to_string()];
    let registry = Arc::new(SymbolRegistry::from_symbols(&symbols).unwrap());
    let report = run_race(
        Arc::new(BinanceFuturesAdapter::default()),
        registry,
        specs,
        RaceConfig::new(symbols, Duration::from_millis(500)),
        std::future::pending::<()>(),
    )
    .await
    .unwrap();
    assert_eq!(connected.load(Ordering::SeqCst), 2);
    assert_eq!(report.contenders[0].addr, Some(a));
    assert_eq!(report.contenders[1].addr, Some(b));
    assert_eq!(report.contenders[0].conn.peer_addrs, vec![a]);
    assert!(!report.contenders[0].conn.peer_addrs_truncated);
}

/// Adapter that, like KuCoin, waits for a server welcome frame before subscribing.
struct WelcomeFirst;

#[async_trait::async_trait]
impl VenueAdapter for WelcomeFirst {
    fn venue_id(&self) -> VenueId {
        VenueId::KucoinFutures
    }
    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec!["ws://welcome.mock/ws".to_string()]
    }
    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        vec!["{}".to_string()]
    }
    fn wait_for_welcome_before_subscribe(&self) -> bool {
        true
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_does_not_wait_for_a_silent_welcome() {
    // Server completes the WS handshake and then says nothing: the contender is stuck waiting
    // for a welcome (up to the 5 s handshake timeout). Ending the race must not wait for it.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(sock).await else {
                    return;
                };
                while ws.next().await.is_some() {}
            });
        }
    });
    let symbols = vec!["BTC-USDT".to_string()];
    let registry = Arc::new(SymbolRegistry::from_symbols(&symbols).unwrap());
    let cfg = RaceConfig::new(symbols, Duration::from_millis(300));
    assert_eq!(cfg.socket.handshake_timeout, Duration::from_secs(5));
    let started = std::time::Instant::now();
    let report = run_race(
        Arc::new(WelcomeFirst),
        registry,
        vec![ContenderSpec {
            label: "silent".into(),
            endpoint: ContenderEndpoint::Adapter {
                url_idx: 0,
                host: None,
            },
            addr: Some(addr),
        }],
        cfg,
        std::future::pending::<()>(),
    )
    .await
    .unwrap();
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(2), "race took {elapsed:?}");
    assert_eq!(report.contenders[0].conn.connects, 1);
    assert_eq!(report.contenders[0].addr, Some(addr));
}
