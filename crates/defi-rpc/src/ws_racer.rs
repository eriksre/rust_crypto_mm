use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes};
use futures_util::{SinkExt, StreamExt};
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{ChainId, DefiEvent, DefiPayload, RpcStatusKind, Wei};
use mm_ingest::ws::{SocketConfig, connect_ws, default_tls_config};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::dedup::{DefiDedupKey, DefiDedupOutcome, RaceSummary, RingDedupCache};
use crate::error::{RpcError, redact_url, scrub_url_secrets};

/// Fixed JSON-RPC request ID used for `eth_subscribe` frames; responses must echo this ID.
pub const SUBSCRIBE_RPC_ID: u64 = 1;

/// Callback notified on EVERY provider's `NewHead` arrival (winner AND runner-up duplicates)
/// so `DefiRiskGuard::record_provider_head_observation` never suffers false head-skew halts.
pub type HeadObserver = Arc<dyn Fn(ChainId, u8, u64, u64) + Send + Sync>;

#[derive(Debug, Clone)]
pub struct WsProviderConfig {
    pub id: u8,
    pub name: String,
    pub url: String,
}

/// Subscription payload pushed immediately after WebSocket handshake.
#[derive(Debug, Clone)]
pub enum WsSubscriptionKind {
    EvmNewHeads,
    EvmLogs {
        addresses: Vec<Address>,
        topics: Vec<B256>,
    },
    HyperliquidTrades {
        coins: Vec<String>,
    },
}

#[derive(Clone)]
pub struct WsRacerConfig {
    pub chain: ChainId,
    pub providers: Vec<WsProviderConfig>,
    pub subscription: WsSubscriptionKind,
    pub socket_config: SocketConfig,
    pub subscribe_timeout: Duration,
    pub read_idle_timeout: Duration,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
    pub channel_capacity: usize,
    /// Optional observer invoked for every provider's block head arrival (including duplicates).
    pub head_observer: Option<HeadObserver>,
}

impl fmt::Debug for WsRacerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsRacerConfig")
            .field("chain", &self.chain)
            .field("providers_len", &self.providers.len())
            .field("subscription", &self.subscription)
            .field("subscribe_timeout", &self.subscribe_timeout)
            .field("read_idle_timeout", &self.read_idle_timeout)
            .field("channel_capacity", &self.channel_capacity)
            .field("has_head_observer", &self.head_observer.is_some())
            .finish()
    }
}

impl WsRacerConfig {
    pub fn evm_new_heads(chain: ChainId, providers: Vec<WsProviderConfig>) -> Self {
        Self {
            chain,
            providers,
            subscription: WsSubscriptionKind::EvmNewHeads,
            socket_config: SocketConfig::default(),
            subscribe_timeout: Duration::from_secs(5),
            read_idle_timeout: Duration::from_secs(30),
            backoff_initial: Duration::from_millis(250),
            backoff_max: Duration::from_secs(30),
            channel_capacity: 1024,
            head_observer: None,
        }
    }

    pub fn with_head_observer(mut self, observer: HeadObserver) -> Self {
        self.head_observer = Some(observer);
        self
    }
}

/// Running handle to a [`DefiWsRacer`] returning deduplicated [`DefiEvent`]s and live race telemetry.
pub struct WsRacerHandle {
    pub events: mpsc::Receiver<DefiEvent>,
    dedup: Arc<Mutex<RingDedupCache>>,
    num_providers: usize,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl WsRacerHandle {
    pub fn race_summary(&self) -> RaceSummary {
        self.dedup.lock().summary(self.num_providers)
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            task.abort();
            let _ = task.await;
        }
    }
}

/// N-way WebSocket racer built directly on `mm_ingest::ws` (`socket2` + `tokio-rustls` `ring`).
///
/// Stamps `wire_recv_mono_ns` immediately upon socket read **before** JSON parsing and deduplicates
/// through a shared O(1) [`RingDedupCache`].
pub struct DefiWsRacer;

impl DefiWsRacer {
    pub fn spawn(
        cfg: WsRacerConfig,
        clock: MonotonicClock,
    ) -> Result<WsRacerHandle, RpcError> {
        if cfg.providers.is_empty() {
            return Err(RpcError::InvalidConfig(
                "WsRacerConfig requires at least one WS provider".into(),
            ));
        }

        let (tx, rx) = mpsc::channel(cfg.channel_capacity.max(1));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let dedup = Arc::new(Mutex::new(RingDedupCache::new()));
        let tls_cfg = default_tls_config();
        let num_providers = cfg.providers.len();
        let mut tasks = Vec::with_capacity(num_providers);

        for provider in cfg.providers.clone() {
            let tx_c = tx.clone();
            let dedup_c = Arc::clone(&dedup);
            let tls_c = Arc::clone(&tls_cfg);
            let sub_c = cfg.subscription.clone();
            let sock_c = cfg.socket_config.clone();
            let mut shut_rx = shutdown_rx.clone();
            let chain = cfg.chain;
            let subscribe_timeout = cfg.subscribe_timeout;
            let read_idle_timeout = cfg.read_idle_timeout;
            let backoff_initial = cfg.backoff_initial;
            let backoff_max = cfg.backoff_max;
            let head_observer_c = cfg.head_observer.clone();

            let handle = tokio::spawn(async move {
                let mut attempt: u32 = 0;
                loop {
                    if *shut_rx.borrow() {
                        break;
                    }

                    let conn_res = connect_ws(
                        &provider.url,
                        &sock_c,
                        Arc::clone(&tls_c),
                        provider.id as usize,
                    )
                    .await;

                    let mut ws = match conn_res {
                        Ok(s) => {
                            // Do NOT reset `attempt = 0` here: wait until the first valid
                            // subscription ack or data message arrives so a subscribe-failure
                            // loop always backs off exponentially!
                            info!(
                                chain = %chain,
                                provider_id = provider.id,
                                provider = %provider.name,
                                endpoint = %redact_url(&provider.url),
                                "DeFi WS provider connected"
                            );
                            send_health_event(
                                &tx_c,
                                chain,
                                provider.id,
                                &provider.name,
                                RpcStatusKind::Connected,
                                clock,
                            )
                            .await;
                            s
                        }
                        Err(err) => {
                            attempt = attempt.saturating_add(1);
                            dedup_c.lock().record_disconnect(provider.id);
                            let sleep_dur = compute_backoff(
                                backoff_initial,
                                backoff_max,
                                attempt,
                                provider.id,
                            );
                            let sanitized_err =
                                scrub_url_secrets(&err.to_string(), &provider.url);
                            warn!(
                                chain = %chain,
                                provider_id = provider.id,
                                provider = %provider.name,
                                endpoint = %redact_url(&provider.url),
                                attempt,
                                sleep_ms = sleep_dur.as_millis() as u64,
                                reason = %sanitized_err,
                                "DeFi WS connect failed; backing off"
                            );
                            tokio::select! {
                                _ = sleep(sleep_dur) => continue,
                                _ = shut_rx.changed() => break,
                            }
                        }
                    };

                    // Send subscription payloads with explicit timeout.
                    let sub_msgs = build_subscribe_messages(&sub_c);
                    let mut sub_ok = true;
                    for msg in sub_msgs {
                        match timeout(subscribe_timeout, ws.send(Message::Text(msg.into()))).await {
                            Ok(Ok(())) => {}
                            Ok(Err(err)) => {
                                let sanitized_err =
                                    scrub_url_secrets(&err.to_string(), &provider.url);
                                warn!(
                                    chain = %chain,
                                    provider_id = provider.id,
                                    provider = %provider.name,
                                    endpoint = %redact_url(&provider.url),
                                    reason = %sanitized_err,
                                    "DeFi WS subscribe send failed"
                                );
                                sub_ok = false;
                                break;
                            }
                            Err(_) => {
                                warn!(
                                    chain = %chain,
                                    provider_id = provider.id,
                                    provider = %provider.name,
                                    endpoint = %redact_url(&provider.url),
                                    timeout_ms = subscribe_timeout.as_millis() as u64,
                                    "DeFi WS subscribe timed out"
                                );
                                sub_ok = false;
                                break;
                            }
                        }
                    }

                    if !sub_ok {
                        dedup_c.lock().record_disconnect(provider.id);
                        send_health_event(
                            &tx_c,
                            chain,
                            provider.id,
                            &provider.name,
                            RpcStatusKind::Disconnected,
                            clock,
                        )
                        .await;
                        attempt = attempt.saturating_add(1);
                        let sleep_dur =
                            compute_backoff(backoff_initial, backoff_max, attempt, provider.id);
                        warn!(
                            chain = %chain,
                            provider_id = provider.id,
                            provider = %provider.name,
                            attempt,
                            sleep_ms = sleep_dur.as_millis() as u64,
                            "DeFi WS subscribe failed; backing off before reconnect"
                        );
                        tokio::select! {
                            _ = sleep(sleep_dur) => continue,
                            _ = shut_rx.changed() => break,
                        }
                    }

                    // Hot read loop: stamp wire_recv_mono_ns BEFORE JSON parsing!
                    let mut received_valid_sub_msg = false;
                    let disconnect_reason: String = loop {
                        let next_frame = tokio::select! {
                            biased;
                            _ = shut_rx.changed() => break "shutdown".to_string(),
                            res = timeout(read_idle_timeout, ws.next()) => res,
                        };

                        // Stamp monotonic clock IMMEDIATELY on socket read, BEFORE parsing.
                        let (wire_mono_ns, wire_wall_ns) = clock.now_pair();

                        let frame = match next_frame {
                            Ok(Some(Ok(msg))) => msg,
                            Ok(Some(Err(err))) => {
                                break format!(
                                    "ws read error: {}",
                                    scrub_url_secrets(&err.to_string(), &provider.url)
                                );
                            }
                            Ok(None) => break "ws stream closed".to_string(),
                            Err(_) => break format!(
                                "ws idle timeout after {}ms",
                                read_idle_timeout.as_millis()
                            ),
                        };

                        match frame {
                            Message::Text(text) => {
                                let raw: &str = text.as_ref();
                                let parsed = match &sub_c {
                                    WsSubscriptionKind::EvmNewHeads
                                    | WsSubscriptionKind::EvmLogs { .. } => {
                                        parse_evm_ws_frame(
                                            chain,
                                            provider.id,
                                            raw,
                                            wire_mono_ns,
                                            wire_wall_ns,
                                            clock,
                                        )
                                    }
                                    WsSubscriptionKind::HyperliquidTrades { .. } => {
                                        parse_hl_trade_frame(
                                            chain,
                                            provider.id,
                                            raw,
                                            wire_mono_ns,
                                            wire_wall_ns,
                                            clock,
                                        )
                                    }
                                };

                                match parsed {
                                    Ok(Some((dedup_key, mut event))) => {
                                        if !received_valid_sub_msg {
                                            received_valid_sub_msg = true;
                                            attempt = 0;
                                        }
                                        // Report EVERY provider's NewHead arrival (winner AND
                                        // duplicate) so head-skew tracking sees all healthy feeds!
                                        if matches!(event.payload, DefiPayload::NewHead { .. })
                                            && let Some(obs) = &head_observer_c
                                        {
                                            obs(
                                                chain,
                                                provider.id,
                                                event.block_number,
                                                wire_mono_ns,
                                            );
                                        }

                                        let already_dup = dedup_c.lock().is_duplicate(dedup_key);
                                        if already_dup {
                                            // Record duplicate lead telemetry & latest block.
                                            let _ = dedup_c.lock().check_and_record(
                                                dedup_key,
                                                provider.id,
                                                wire_mono_ns,
                                                event.block_number,
                                            );
                                        } else {
                                            // Reserve channel slot BEFORE marking seen in the
                                            // dedup ring so a full channel NEVER permanently
                                            // swallows a unique block!
                                            match tx_c.try_reserve() {
                                                Ok(permit) => {
                                                    let outcome = dedup_c.lock().check_and_record(
                                                        dedup_key,
                                                        provider.id,
                                                        wire_mono_ns,
                                                        event.block_number,
                                                    );
                                                    event.timings.deduped_mono_ns =
                                                        clock.now_mono_ns();
                                                    if matches!(outcome, DefiDedupOutcome::Accept) {
                                                        permit.send(event);
                                                    }
                                                }
                                                Err(mpsc::error::TrySendError::Full(_)) => {
                                                    dedup_c.lock().record_provider_block(
                                                        provider.id,
                                                        event.block_number,
                                                    );
                                                    warn!(
                                                        chain = %chain,
                                                        provider_id = provider.id,
                                                        block_number = event.block_number,
                                                        "DeFi WS event channel full; dropping event without marking seen in dedup ring"
                                                    );
                                                }
                                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                                    break "downstream event receiver closed"
                                                        .to_string();
                                                }
                                            }
                                        }
                                    }
                                    Ok(None) => {
                                        // Valid subscription ack / control message resets backoff.
                                        if !received_valid_sub_msg {
                                            received_valid_sub_msg = true;
                                            attempt = 0;
                                        }
                                    }
                                    Err(reason) => {
                                        dedup_c.lock().record_parse_error(provider.id);
                                        let snippet: String = raw.chars().take(160).collect();
                                        warn!(
                                            chain = %chain,
                                            provider_id = provider.id,
                                            provider = %provider.name,
                                            reason = %reason,
                                            snippet = %snippet,
                                            "DeFi WS frame parse error"
                                        );
                                    }
                                }
                            }
                            Message::Ping(payload) => {
                                let _ = ws.send(Message::Pong(payload)).await;
                            }
                            Message::Close(frame) => {
                                break format!("server close frame: {frame:?}");
                            }
                            Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                        }
                    };

                    if *shut_rx.borrow() {
                        break;
                    }

                    dedup_c.lock().record_disconnect(provider.id);
                    send_health_event(
                        &tx_c,
                        chain,
                        provider.id,
                        &provider.name,
                        RpcStatusKind::Disconnected,
                        clock,
                    )
                    .await;
                    attempt = attempt.saturating_add(1);
                    let sleep_dur =
                        compute_backoff(backoff_initial, backoff_max, attempt, provider.id);
                    debug!(
                        chain = %chain,
                        provider_id = provider.id,
                        provider = %provider.name,
                        attempt,
                        sleep_ms = sleep_dur.as_millis() as u64,
                        reason = %disconnect_reason,
                        "DeFi WS disconnected; reconnecting after backoff"
                    );
                    tokio::select! {
                        _ = sleep(sleep_dur) => {}
                        _ = shut_rx.changed() => break,
                    }
                }
            });
            tasks.push(handle);
        }

        Ok(WsRacerHandle {
            events: rx,
            dedup,
            num_providers,
            shutdown_tx,
            tasks,
        })
    }
}

async fn send_health_event(
    tx: &mpsc::Sender<DefiEvent>,
    chain: ChainId,
    provider_id: u8,
    provider_name: &str,
    status: RpcStatusKind,
    clock: MonotonicClock,
) {
    let ev = health_event(chain, provider_id, status, clock);
    if timeout(Duration::from_millis(50), tx.send(ev))
        .await
        .is_err()
    {
        warn!(
            chain = %chain,
            provider_id,
            provider = %provider_name,
            status = ?status,
            "DeFi WS health event dropped (channel congested or closed)"
        );
    }
}

fn health_event(
    chain: ChainId,
    provider_id: u8,
    status: RpcStatusKind,
    clock: MonotonicClock,
) -> DefiEvent {
    let (mono, wall) = clock.now_pair();
    let mut timings = EventTimings::from_wire(mono, wall, provider_id);
    timings.parsed_mono_ns = mono;
    timings.deduped_mono_ns = mono;
    DefiEvent {
        chain,
        block_number: 0,
        block_hash: B256::ZERO,
        block_timestamp_s: 0,
        base_fee_wei: Wei::ZERO,
        timings,
        payload: DefiPayload::RpcHealth {
            provider_id,
            status,
        },
    }
}

fn build_subscribe_messages(sub: &WsSubscriptionKind) -> Vec<String> {
    match sub {
        WsSubscriptionKind::EvmNewHeads => {
            vec![r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#.to_string()]
        }
        WsSubscriptionKind::EvmLogs { addresses, topics } => {
            let addrs: Vec<String> = addresses.iter().map(|a| format!("{a:#x}")).collect();
            let topic_strs: Vec<String> = topics.iter().map(|t| format!("{t:#x}")).collect();
            let filter = serde_json::json!({
                "address": addrs,
                "topics": if topic_strs.is_empty() { serde_json::Value::Null } else { serde_json::json!([topic_strs]) }
            });
            vec![
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": ["logs", filter]
                })
                .to_string(),
            ]
        }
        WsSubscriptionKind::HyperliquidTrades { coins } => coins
            .iter()
            .map(|coin| {
                serde_json::json!({
                    "method": "subscribe",
                    "subscription": { "type": "trades", "coin": coin }
                })
                .to_string()
            })
            .collect(),
    }
}

/// Deterministic exponential backoff with per-provider jitter (no `rand` crate needed).
fn compute_backoff(base: Duration, max: Duration, attempt: u32, provider_id: u8) -> Duration {
    let shift = attempt.saturating_sub(1).min(10);
    let exp_ms = (base.as_millis() as u64).saturating_mul(1u64 << shift);
    let capped_ms = exp_ms.min(max.as_millis() as u64);
    let jitter_pct = ((provider_id as u64).wrapping_mul(37) ^ (attempt as u64).wrapping_mul(13)) % 25;
    let total_ms = capped_ms.saturating_add(capped_ms.saturating_mul(jitter_pct) / 100);
    Duration::from_millis(total_ms.min(max.as_millis() as u64).max(50))
}

// --- Typed zero-Value hot-path JSON-RPC subscription parsers ---

#[derive(Deserialize)]
struct EthSubEnvelope<'a> {
    id: Option<u64>,
    #[serde(borrow)]
    method: Option<&'a str>,
    #[serde(borrow)]
    params: Option<EthSubParams<'a>>,
    #[serde(borrow)]
    result: Option<&'a serde_json::value::RawValue>,
    error: Option<RpcErrorObj<'a>>,
}

#[derive(Deserialize)]
struct RpcErrorObj<'a> {
    code: i64,
    #[serde(borrow)]
    message: &'a str,
}

#[derive(Deserialize)]
struct EthSubParams<'a> {
    #[serde(borrow)]
    result: &'a serde_json::value::RawValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawNewHead<'a> {
    #[serde(borrow)]
    number: &'a str,
    #[serde(borrow)]
    hash: Option<&'a str>,
    #[serde(borrow)]
    parent_hash: &'a str,
    #[serde(borrow)]
    timestamp: &'a str,
    #[serde(borrow)]
    gas_used: &'a str,
    #[serde(borrow)]
    gas_limit: &'a str,
    #[serde(borrow)]
    base_fee_per_gas: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawLogItem<'a> {
    #[serde(borrow)]
    address: &'a str,
    topics: Vec<&'a str>,
    #[serde(borrow)]
    data: &'a str,
    #[serde(borrow)]
    block_number: &'a str,
    #[serde(borrow)]
    block_hash: &'a str,
    #[serde(borrow)]
    transaction_hash: &'a str,
    #[serde(borrow)]
    log_index: &'a str,
}

/// Parses an EVM JSON-RPC WS frame (`eth_subscription` for `newHeads` or `logs`) without
/// `serde_json::Value`. Returns `Ok(None)` for subscription acks and `Err` on malformed frames.
pub fn parse_evm_ws_frame(
    chain: ChainId,
    provider_id: u8,
    raw: &str,
    wire_mono_ns: u64,
    wire_wall_ns: i64,
    clock: MonotonicClock,
) -> Result<Option<(DefiDedupKey, DefiEvent)>, String> {
    let env: EthSubEnvelope<'_> =
        serde_json::from_str(raw).map_err(|e| format!("invalid json-rpc envelope: {e}"))?;

    if let Some(err) = env.error {
        return Err(format!("json-rpc error {}: {}", err.code, err.message));
    }

    if env.method != Some("eth_subscription") {
        // Subscription ack (`{"jsonrpc":"2.0","id":1,"result":"0x..."}`)
        if env.result.is_some() {
            if env.id != Some(SUBSCRIBE_RPC_ID) {
                return Err(format!(
                    "unexpected subscription ack JSON-RPC id {:?} (expected Some({SUBSCRIBE_RPC_ID}))",
                    env.id
                ));
            }
            return Ok(None);
        }
        return Err("unexpected json-rpc frame without eth_subscription method or result".into());
    }

    let params = env
        .params
        .ok_or_else(|| "eth_subscription missing params".to_string())?;
    let payload_str = params.result.get();

    // Distinguish `newHeads` (contains `"parentHash"`) from `logs` (contains `"topics"`).
    if payload_str.contains("\"parentHash\"") {
        let head: RawNewHead<'_> = serde_json::from_str(payload_str)
            .map_err(|e| format!("invalid newHeads payload: {e}"))?;
        let block_number = parse_hex_u64(head.number)?;
        let hash_str = head
            .hash
            .ok_or_else(|| "newHeads missing block hash".to_string())?;
        let block_hash = parse_hex_b256(hash_str)?;
        let parent_hash = parse_hex_b256(head.parent_hash)?;
        let block_timestamp_s = parse_hex_u64(head.timestamp)?;
        let gas_used = parse_hex_u64(head.gas_used)?;
        let gas_limit = parse_hex_u64(head.gas_limit)?;
        let base_fee_wei = match head.base_fee_per_gas {
            Some(s) => Wei(parse_hex_u128(s)?),
            None => Wei::ZERO,
        };

        let mut timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, provider_id);
        timings.exchange_ts_ns = (block_timestamp_s as i64).saturating_mul(1_000_000_000);
        timings.parsed_mono_ns = clock.now_mono_ns();

        let key = DefiDedupKey::NewHead {
            chain,
            block_number,
            block_hash,
        };
        let event = DefiEvent {
            chain,
            block_number,
            block_hash,
            block_timestamp_s,
            base_fee_wei,
            timings,
            payload: DefiPayload::NewHead {
                parent_hash,
                gas_used,
                gas_limit,
            },
        };
        Ok(Some((key, event)))
    } else if payload_str.contains("\"topics\"") {
        let log: RawLogItem<'_> = serde_json::from_str(payload_str)
            .map_err(|e| format!("invalid log payload: {e}"))?;
        let address = parse_hex_address(log.address)?;
        let mut topics = Vec::with_capacity(log.topics.len());
        for t in log.topics {
            topics.push(parse_hex_b256(t)?);
        }
        let data = parse_hex_bytes(log.data)?;
        let block_number = parse_hex_u64(log.block_number)?;
        let block_hash = parse_hex_b256(log.block_hash)?;
        let tx_hash = parse_hex_b256(log.transaction_hash)?;
        let log_index = parse_hex_u64(log.log_index)?;

        let mut timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, provider_id);
        timings.parsed_mono_ns = clock.now_mono_ns();

        let tx_hi = u64::from_le_bytes(tx_hash.as_slice()[0..8].try_into().expect("8 bytes"));
        let key = DefiDedupKey::EventKey {
            chain,
            key_hi: tx_hi,
            key_lo: log_index ^ (block_number << 24),
        };
        let event = DefiEvent {
            chain,
            block_number,
            block_hash,
            block_timestamp_s: 0,
            base_fee_wei: Wei::ZERO,
            timings,
            payload: DefiPayload::LogEvent {
                address,
                topics,
                data,
                tx_hash,
                log_index,
            },
        };
        Ok(Some((key, event)))
    } else {
        Err("unrecognized eth_subscription payload (neither newHeads nor logs)".into())
    }
}

#[derive(Deserialize)]
struct HlEnvelope<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    data: Option<&'a serde_json::value::RawValue>,
}

#[derive(Deserialize)]
struct HlTradeItem<'a> {
    #[serde(borrow)]
    coin: &'a str,
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
    time: u64,
    tid: u64,
}

fn parse_hl_trade_frame(
    chain: ChainId,
    provider_id: u8,
    raw: &str,
    wire_mono_ns: u64,
    wire_wall_ns: i64,
    clock: MonotonicClock,
) -> Result<Option<(DefiDedupKey, DefiEvent)>, String> {
    let env: HlEnvelope<'_> =
        serde_json::from_str(raw).map_err(|e| format!("invalid HL envelope: {e}"))?;
    if env.channel == "subscriptionResponse" || env.channel == "pong" {
        return Ok(None);
    }
    if env.channel != "trades" {
        return Ok(None);
    }
    let data = env
        .data
        .ok_or_else(|| "HL trades frame missing data".to_string())?;
    let trades: Vec<HlTradeItem<'_>> =
        serde_json::from_str(data.get()).map_err(|e| format!("invalid HL trades array: {e}"))?;
    let Some(first) = trades.first() else {
        return Ok(None);
    };
    let px_e8 = mm_core::parse_fixed_e8(first.px.as_bytes())
        .ok_or_else(|| format!("invalid HL trade px '{}'", first.px))?;
    let sz_e8 = mm_core::parse_fixed_e8(first.sz.as_bytes())
        .ok_or_else(|| format!("invalid HL trade sz '{}'", first.sz))?;

    let mut timings = EventTimings::from_wire(wire_mono_ns, wire_wall_ns, provider_id);
    timings.exchange_ts_ns = (first.time as i64).saturating_mul(1_000_000);
    timings.parsed_mono_ns = clock.now_mono_ns();

    let key = DefiDedupKey::EventKey {
        chain,
        key_hi: first.tid,
        key_lo: first.time,
    };
    let event = DefiEvent {
        chain,
        block_number: first.tid,
        block_hash: B256::ZERO,
        block_timestamp_s: first.time / 1000,
        base_fee_wei: Wei::ZERO,
        timings,
        payload: DefiPayload::HyperliquidDexSnapshot {
            dex: "core".to_string(),
            coin: first.coin.to_string(),
            bid_e8: px_e8,
            ask_e8: px_e8,
            bid_sz_e8: sz_e8,
            ask_sz_e8: sz_e8,
            oracle_e8: px_e8,
            funding_hourly_e8: 0,
            growth_mode: false,
            only_isolated: false,
        },
    };
    Ok(Some((key, event)))
}

pub(crate) fn parse_hex_u64(s: &str) -> Result<u64, String> {
    let hex_str = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| format!("hex u64 missing 0x prefix: '{s}'"))?;
    u64::from_str_radix(hex_str, 16).map_err(|e| format!("invalid hex u64 '{s}': {e}"))
}

pub(crate) fn parse_hex_u128(s: &str) -> Result<u128, String> {
    let hex_str = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| format!("hex u128 missing 0x prefix: '{s}'"))?;
    u128::from_str_radix(hex_str, 16).map_err(|e| format!("invalid hex u128 '{s}': {e}"))
}

pub(crate) fn parse_hex_b256(s: &str) -> Result<B256, String> {
    s.parse::<B256>()
        .map_err(|e| format!("invalid hex B256 '{s}': {e}"))
}

pub(crate) fn parse_hex_address(s: &str) -> Result<Address, String> {
    s.parse::<Address>()
        .map_err(|e| format!("invalid hex Address '{s}': {e}"))
}

pub(crate) fn parse_hex_bytes(s: &str) -> Result<Bytes, String> {
    let hex_str = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| format!("hex bytes missing 0x prefix: '{s}'"))?;
    let raw = hex::decode(hex_str).map_err(|e| format!("invalid hex bytes: {e}"))?;
    Ok(Bytes::from(raw))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_new_head_frame_and_fails_loudly_on_missing_fields() {
        let clock = MonotonicClock::new();
        let raw = r#"{
            "jsonrpc": "2.0",
            "method": "eth_subscription",
            "params": {
                "subscription": "0x1",
                "result": {
                    "number": "0x10",
                    "hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                    "parentHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
                    "timestamp": "0x65000000",
                    "gasUsed": "0x5208",
                    "gasLimit": "0x1c9c380",
                    "baseFeePerGas": "0x3b9aca00"
                }
            }
        }"#;
        let (key, ev) = parse_evm_ws_frame(ChainId::Base, 0, raw, 500, 1500, clock)
            .unwrap()
            .expect("expected newHead event");
        assert_eq!(ev.block_number, 16);
        assert_eq!(ev.base_fee_wei, Wei(1_000_000_000));
        assert_eq!(ev.timings.wire_recv_mono_ns, 500);
        assert!(matches!(key, DefiDedupKey::NewHead { block_number: 16, .. }));

        // Malformed hex number fails loudly (never silently coerces to 0!)
        let bad = raw.replace("\"0x10\"", "\"not_hex\"");
        assert!(parse_evm_ws_frame(ChainId::Base, 0, &bad, 500, 1500, clock).is_err());

        // Subscription ack with matching id returns Ok(None); mismatched id fails loudly!
        let ack = r#"{"jsonrpc":"2.0","id":1,"result":"0xabc"}"#;
        assert!(parse_evm_ws_frame(ChainId::Base, 0, ack, 500, 1500, clock).unwrap().is_none());
        let bad_id_ack = r#"{"jsonrpc":"2.0","id":999,"result":"0xabc"}"#;
        assert!(parse_evm_ws_frame(ChainId::Base, 0, bad_id_ack, 500, 1500, clock).is_err());
    }

    #[tokio::test]
    async fn two_way_ws_racer_deduplicates_new_heads_and_measures_winner_lead() {
        let fast_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_addr = fast_listener.local_addr().unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();

        let head_frame = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0x64","hash":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parentHash":"0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","timestamp":"0x65000000","gasUsed":"0x5208","gasLimit":"0x1c9c380","baseFeePerGas":"0x3b9aca00"}}}"#.to_string();
        let fast_frame = head_frame.clone();
        let slow_frame = head_frame;

        let fast_srv = tokio::spawn(async move {
            let (sock, _) = fast_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let _sub = ws.next().await;
            ws.send(Message::Text(r#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#.into()))
                .await
                .unwrap();
            ws.send(Message::Text(fast_frame.into())).await.unwrap();
            sleep(Duration::from_millis(300)).await;
        });

        let slow_srv = tokio::spawn(async move {
            let (sock, _) = slow_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let _sub = ws.next().await;
            ws.send(Message::Text(r#"{"jsonrpc":"2.0","id":1,"result":"0x2"}"#.into()))
                .await
                .unwrap();
            sleep(Duration::from_millis(40)).await;
            ws.send(Message::Text(slow_frame.into())).await.unwrap();
            sleep(Duration::from_millis(300)).await;
        });

        let observed_heads = Arc::new(Mutex::new(Vec::<(u8, u64)>::new()));
        let obs_clone = Arc::clone(&observed_heads);
        let cfg = WsRacerConfig::evm_new_heads(
            ChainId::HyperEvm,
            vec![
                WsProviderConfig {
                    id: 0,
                    name: "fast".into(),
                    url: format!("ws://{fast_addr}"),
                },
                WsProviderConfig {
                    id: 1,
                    name: "slow".into(),
                    url: format!("ws://{slow_addr}"),
                },
            ],
        )
        .with_head_observer(Arc::new(move |_chain, pid, block, _mono| {
            obs_clone.lock().push((pid, block));
        }));
        let mut handle = DefiWsRacer::spawn(cfg, MonotonicClock::new()).unwrap();

        let mut head_events = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            match timeout(rem, handle.events.recv()).await {
                Ok(Some(ev)) if matches!(ev.payload, DefiPayload::NewHead { .. }) => {
                    assert!(ev.timings.wire_recv_mono_ns <= ev.timings.parsed_mono_ns);
                    assert!(ev.timings.parsed_mono_ns <= ev.timings.deduped_mono_ns);
                    head_events.push(ev);
                }
                Ok(Some(_)) => {}
                _ => break,
            }
        }

        // Exact block 0x64 emitted ONCE (duplicate from slow provider dropped)
        assert_eq!(head_events.len(), 1);
        assert_eq!(head_events[0].block_number, 100);
        assert_eq!(head_events[0].timings.winner_conn_id, 0);

        // BOTH fast (0) and slow (1) providers were reported to head_observer!
        let obs = observed_heads.lock().clone();
        assert!(obs.contains(&(0, 100)), "expected fast provider observation: {obs:?}");
        assert!(obs.contains(&(1, 100)), "expected slow runner-up provider observation: {obs:?}");

        let summary = handle.race_summary();
        assert_eq!(summary.unique_accepted, 1);
        assert_eq!(summary.duplicates_dropped, 1);
        assert_eq!(summary.providers[0].wins, 1);
        assert_eq!(summary.providers[1].wins, 0);
        assert!(summary.lead_p50_ms >= 15.0, "expected >=15ms lead, got {}", summary.lead_p50_ms);

        handle.shutdown().await;
        let _ = fast_srv.await;
        let _ = slow_srv.await;
    }

    #[tokio::test]
    async fn full_channel_does_not_permanently_mark_unique_block_seen_in_dedup_ring() {
        let fast_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_addr = fast_listener.local_addr().unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();

        let block_a = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0xc8","hash":"0x1111111111111111111111111111111111111111111111111111111111111111","parentHash":"0x0000000000000000000000000000000000000000000000000000000000000000","timestamp":"0x65000000","gasUsed":"0x5208","gasLimit":"0x1c9c380","baseFeePerGas":"0x3b9aca00"}}}"#.to_string();
        let block_b = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0xc9","hash":"0x2222222222222222222222222222222222222222222222222222222222222222","parentHash":"0x1111111111111111111111111111111111111111111111111111111111111111","timestamp":"0x65000001","gasUsed":"0x5208","gasLimit":"0x1c9c380","baseFeePerGas":"0x3b9aca00"}}}"#.to_string();
        let block_b_slow = block_b.clone();

        let fast_srv = tokio::spawn(async move {
            let (sock, _) = fast_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let _ = ws.next().await;
            ws.send(Message::Text(r#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#.into()))
                .await
                .unwrap();
            sleep(Duration::from_millis(20)).await;
            // Send block_a (fills capacity-1 channel) and immediately block_b (dropped due to full channel)
            ws.send(Message::Text(block_a.into())).await.unwrap();
            ws.send(Message::Text(block_b.into())).await.unwrap();
            sleep(Duration::from_millis(300)).await;
        });

        let slow_srv = tokio::spawn(async move {
            let (sock, _) = slow_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let _ = ws.next().await;
            ws.send(Message::Text(r#"{"jsonrpc":"2.0","id":1,"result":"0x2"}"#.into()))
                .await
                .unwrap();
            // Deliver block_b AFTER the receiver has drained the channel!
            sleep(Duration::from_millis(120)).await;
            ws.send(Message::Text(block_b_slow.into())).await.unwrap();
            sleep(Duration::from_millis(300)).await;
        });

        let mut cfg = WsRacerConfig::evm_new_heads(
            ChainId::HyperEvm,
            vec![
                WsProviderConfig {
                    id: 0,
                    name: "fast".into(),
                    url: format!("ws://{fast_addr}"),
                },
                WsProviderConfig {
                    id: 1,
                    name: "slow".into(),
                    url: format!("ws://{slow_addr}"),
                },
            ],
        );
        cfg.channel_capacity = 1;
        let mut handle = DefiWsRacer::spawn(cfg, MonotonicClock::new()).unwrap();

        // Wait briefly so fast sends both block_a (fills cap=1) and block_b (channel full!),
        // then drain the receiver so slow's delivery of block_b arrives into an open channel.
        sleep(Duration::from_millis(60)).await;

        let mut seen_blocks = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            match timeout(rem, handle.events.recv()).await {
                Ok(Some(ev)) if matches!(ev.payload, DefiPayload::NewHead { .. }) => {
                    seen_blocks.push(ev.block_number);
                }
                Ok(Some(_)) => {}
                _ => break,
            }
        }

        // Because block_b was NOT marked seen when dropped on full channel, slow's delivery succeeds!
        assert!(
            seen_blocks.contains(&201),
            "expected block 201 (0xc9) to be recovered by second provider, got {seen_blocks:?}"
        );

        handle.shutdown().await;
        let _ = fast_srv.await;
        let _ = slow_srv.await;
    }
}
