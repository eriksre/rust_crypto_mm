use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes};
use alloy_sol_types::SolCall;
use mm_core::MonotonicClock;
use mm_defi_core::{ChainId, MulticallReadSpec, Wei};
use mm_defi_evm::{IMulticall3, MULTICALL3_ADDRESS};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};
use tracing::warn;

use crate::error::{RpcError, format_reqwest_error, redact_url};
use crate::ws_racer::{parse_hex_bytes, parse_hex_u64};

/// Explicit block selector for block-pinned `eth_call` and Multicall3 reads.
///
/// Pinning state reads to `BlockTag::Number(quorum_head)` prevents reading inconsistent state
/// across lagging vs leading RPC nodes in a hedged pool (H12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlockTag {
    Latest,
    Safe,
    Finalized,
    Pending,
    Number(u64),
}

impl BlockTag {
    pub fn to_rpc_string(self) -> String {
        match self {
            Self::Latest => "latest".to_string(),
            Self::Safe => "safe".to_string(),
            Self::Finalized => "finalized".to_string(),
            Self::Pending => "pending".to_string(),
            Self::Number(n) => format!("0x{n:x}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HttpProviderConfig {
    pub id: u8,
    pub name: String,
    pub url: String,
}

#[derive(Debug, Clone, Copy)]
pub struct QuarantineConfig {
    /// Initial quarantine duration after the first 429/5xx error (default 5s).
    pub base_cooldown_ms: u64,
    /// Maximum exponential quarantine cap (default 60s).
    pub max_cooldown_ms: u64,
    /// Exponential multiplier per consecutive failure (default 3 -> 5s, 15s, 45s, 60s).
    pub backoff_factor: u64,
}

impl Default for QuarantineConfig {
    fn default() -> Self {
        Self {
            base_cooldown_ms: 5_000,
            max_cooldown_ms: 60_000,
            backoff_factor: 3,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct ProviderQuarantineState {
    consecutive_failures: u32,
    quarantined_until_mono_ns: u64,
    total_429s: u64,
    total_5xx: u64,
}

/// Deterministic per-provider exponential cooldown tracker for HTTP `429`, `5xx`, and `-32005`.
#[derive(Debug)]
pub struct QuarantineTracker {
    cfg: QuarantineConfig,
    states: Vec<ProviderQuarantineState>,
}

impl QuarantineTracker {
    pub fn new(num_providers: usize, cfg: QuarantineConfig) -> Self {
        Self {
            cfg,
            states: vec![ProviderQuarantineState::default(); num_providers],
        }
    }

    pub fn is_quarantined(&self, provider_idx: usize, now_mono_ns: u64) -> bool {
        self.states
            .get(provider_idx)
            .map(|s| now_mono_ns < s.quarantined_until_mono_ns)
            .unwrap_or(true)
    }

    pub fn remaining_cooldown_ms(&self, provider_idx: usize, now_mono_ns: u64) -> u64 {
        self.states
            .get(provider_idx)
            .map(|s| s.quarantined_until_mono_ns.saturating_sub(now_mono_ns) / 1_000_000)
            .unwrap_or(0)
    }

    pub fn record_success(&mut self, provider_idx: usize) {
        if let Some(s) = self.states.get_mut(provider_idx) {
            s.consecutive_failures = 0;
            s.quarantined_until_mono_ns = 0;
        }
    }

    /// Records a 429 or 5xx transient failure and returns the applied cooldown duration in ms.
    pub fn record_failure(
        &mut self,
        provider_idx: usize,
        now_mono_ns: u64,
        is_429: bool,
    ) -> u64 {
        let Some(s) = self.states.get_mut(provider_idx) else {
            return 0;
        };
        s.consecutive_failures = s.consecutive_failures.saturating_add(1);
        if is_429 {
            s.total_429s += 1;
        } else {
            s.total_5xx += 1;
        }
        let exp_pow = s.consecutive_failures.saturating_sub(1).min(8);
        let mult = self.cfg.backoff_factor.saturating_pow(exp_pow);
        let cooldown_ms = self
            .cfg
            .base_cooldown_ms
            .saturating_mul(mult)
            .min(self.cfg.max_cooldown_ms);
        s.quarantined_until_mono_ns =
            now_mono_ns.saturating_add(cooldown_ms.saturating_mul(1_000_000));
        cooldown_ms
    }

    pub fn total_429s(&self, provider_idx: usize) -> u64 {
        self.states.get(provider_idx).map(|s| s.total_429s).unwrap_or(0)
    }

    pub fn active_indices(&self, now_mono_ns: u64) -> Vec<usize> {
        (0..self.states.len())
            .filter(|&i| !self.is_quarantined(i, now_mono_ns))
            .collect()
    }

    pub fn earliest_retry_ms(&self, now_mono_ns: u64) -> u64 {
        self.states
            .iter()
            .map(|s| s.quarantined_until_mono_ns.saturating_sub(now_mono_ns) / 1_000_000)
            .min()
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone)]
pub struct HedgedRpcConfig {
    pub chain: ChainId,
    pub providers: Vec<HttpProviderConfig>,
    pub request_timeout: Duration,
    /// Delay before firing backup provider #2 during hedged `eth_call` / Multicall3 reads.
    pub eth_call_hedge_delay: Duration,
    pub max_in_flight: usize,
    pub quarantine: QuarantineConfig,
}

impl HedgedRpcConfig {
    pub fn new(chain: ChainId, providers: Vec<HttpProviderConfig>) -> Self {
        Self {
            chain,
            providers,
            request_timeout: Duration::from_secs(3),
            eth_call_hedge_delay: Duration::from_millis(180),
            max_in_flight: 32,
            quarantine: QuarantineConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxReceipt {
    pub tx_hash: B256,
    pub block_number: u64,
    pub status_success: bool,
    pub gas_used: u64,
    pub effective_gas_price_wei: u128,
}

/// Backward-compatible alias for [`TxReceipt`].
pub type TxReceiptSummary = TxReceipt;

/// Hedged HTTP JSON-RPC + Multicall3 `aggregate3` client built on `reqwest` (`rustls-tls`).
pub struct HedgedRpcClient {
    chain: ChainId,
    providers: Vec<HttpProviderConfig>,
    client: reqwest::Client,
    request_timeout: Duration,
    hedge_delay: Duration,
    semaphore: Arc<Semaphore>,
    quarantine: Arc<Mutex<QuarantineTracker>>,
    clock: MonotonicClock,
    next_id: AtomicU64,
}

impl HedgedRpcClient {
    pub fn new(cfg: HedgedRpcConfig, clock: MonotonicClock) -> Result<Self, RpcError> {
        if cfg.providers.is_empty() {
            return Err(RpcError::NoHealthyProviders(cfg.chain));
        }
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(cfg.max_in_flight.max(4))
            .tcp_nodelay(true)
            .connect_timeout(cfg.request_timeout)
            .timeout(cfg.request_timeout)
            .build()
            .map_err(|e| RpcError::InvalidConfig(format!("failed to build reqwest client: {e}")))?;
        let n = cfg.providers.len();
        Ok(Self {
            chain: cfg.chain,
            providers: cfg.providers,
            client,
            request_timeout: cfg.request_timeout,
            hedge_delay: cfg.eth_call_hedge_delay,
            semaphore: Arc::new(Semaphore::new(cfg.max_in_flight.max(1))),
            quarantine: Arc::new(Mutex::new(QuarantineTracker::new(n, cfg.quarantine))),
            clock,
            next_id: AtomicU64::new(1),
        })
    }

    pub fn chain(&self) -> ChainId {
        self.chain
    }

    pub fn providers(&self) -> &[HttpProviderConfig] {
        &self.providers
    }

    pub fn is_provider_quarantined(&self, idx: usize) -> bool {
        self.quarantine
            .lock()
            .is_quarantined(idx, self.clock.now_mono_ns())
    }

    /// Queries `eth_blockNumber` using hedged failover across healthy providers.
    /// Returns `(block_number, provider_id, rtt_ns)`.
    pub async fn eth_block_number(&self) -> Result<(u64, u8, u64), RpcError> {
        let (id, body) = self.build_rpc_body("eth_blockNumber", serde_json::json!([]));
        let (res_str, pid, rtt) = self.hedged_json_rpc_string(id, &body).await?;
        let bn = parse_hex_u64(&res_str).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })?;
        Ok((bn, pid, rtt))
    }

    /// Executes a single hedged `eth_call` pinned to `block` against top-2 non-quarantined providers.
    /// Returns `(raw_return_bytes, winning_provider_id, rtt_ns)`.
    pub async fn eth_call(
        &self,
        to: Address,
        calldata: &[u8],
        block: BlockTag,
    ) -> Result<(Bytes, u8, u64), RpcError> {
        self.eth_call_with_tx(None, to, Wei::ZERO, None, calldata, block)
            .await
    }

    /// Executes a hedged `eth_call` with explicit `from`, `value_wei`, `gas_limit`, and `block`.
    /// Used by pre-broadcast transaction simulation (`LiveEvmExecutor::simulate`).
    pub async fn eth_call_with_tx(
        &self,
        from: Option<Address>,
        to: Address,
        value_wei: Wei,
        gas_limit: Option<u64>,
        calldata: &[u8],
        block: BlockTag,
    ) -> Result<(Bytes, u8, u64), RpcError> {
        let data_hex = format!("0x{}", hex::encode(calldata));
        let mut call_obj = serde_json::Map::new();
        if let Some(sender) = from {
            call_obj.insert("from".to_string(), serde_json::json!(format!("{sender:#x}")));
        }
        call_obj.insert("to".to_string(), serde_json::json!(format!("{to:#x}")));
        call_obj.insert("data".to_string(), serde_json::json!(data_hex));
        if value_wei.0 > 0 {
            call_obj.insert(
                "value".to_string(),
                serde_json::json!(format!("0x{:x}", value_wei.0)),
            );
        }
        if let Some(gas) = gas_limit {
            call_obj.insert("gas".to_string(), serde_json::json!(format!("0x{gas:x}")));
        }

        let (id, body) = self.build_rpc_body(
            "eth_call",
            serde_json::json!([serde_json::Value::Object(call_obj), block.to_rpc_string()]),
        );
        let (res_str, pid, rtt) = self.hedged_json_rpc_string(id, &body).await?;
        let raw = parse_hex_bytes(&res_str).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })?;
        Ok((raw, pid, rtt))
    }

    /// Executes a single-RTT batched Multicall3 `aggregate3` call pinned to an exact [`BlockTag`].
    pub async fn multicall3_aggregate3_at_block(
        &self,
        calls: &[MulticallReadSpec],
        block: BlockTag,
    ) -> Result<Vec<(bool, Bytes)>, RpcError> {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        let encoded_calls: Vec<IMulticall3::Call3> = calls
            .iter()
            .map(|c| IMulticall3::Call3 {
                target: c.target,
                allowFailure: c.allow_failure,
                callData: c.calldata.clone(),
            })
            .collect();
        let calldata = IMulticall3::aggregate3Call {
            calls: encoded_calls,
        }
        .abi_encode();

        let (ret_bytes, pid, _rtt) = self
            .eth_call(MULTICALL3_ADDRESS, &calldata, block)
            .await?;

        let decoded = IMulticall3::aggregate3Call::abi_decode_returns(&ret_bytes).map_err(|e| {
            RpcError::Decode {
                provider: format!("provider-{pid}"),
                reason: format!("multicall3 aggregate3 decode failed: {e}"),
            }
        })?;
        Ok(decoded
            .into_iter()
            .map(|r| (r.success, r.returnData))
            .collect())
    }

    /// Executes a single-RTT batched Multicall3 `aggregate3` call at `block`.
    pub async fn multicall3_aggregate3(
        &self,
        calls: &[MulticallReadSpec],
        block: BlockTag,
    ) -> Result<Vec<(bool, Bytes)>, RpcError> {
        self.multicall3_aggregate3_at_block(calls, block).await
    }

    /// Queries `eth_getTransactionCount` for `addr` at `block` (`BlockTag::Pending` or `BlockTag::Latest`).
    pub async fn get_transaction_count(
        &self,
        addr: Address,
        block: BlockTag,
    ) -> Result<u64, RpcError> {
        let (id, body) = self.build_rpc_body(
            "eth_getTransactionCount",
            serde_json::json!([format!("{addr:#x}"), block.to_rpc_string()]),
        );
        let (res_str, pid, _) = self.hedged_json_rpc_string(id, &body).await?;
        parse_hex_u64(&res_str).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })
    }

    /// Queries `eth_getCode` for `addr` at `block`, returning raw deployed bytecode (`Bytes::new()` for EOAs).
    pub async fn get_code(&self, addr: Address, block: BlockTag) -> Result<Bytes, RpcError> {
        let (id, body) = self.build_rpc_body(
            "eth_getCode",
            serde_json::json!([format!("{addr:#x}"), block.to_rpc_string()]),
        );
        let (res_str, pid, _) = self.hedged_json_rpc_string(id, &body).await?;
        parse_hex_bytes(&res_str).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })
    }

    /// Queries `eth_getTransactionReceipt`, returning `Ok(None)` cleanly when `"result": null`
    /// (transaction still pending or not yet indexed).
    pub async fn get_transaction_receipt(
        &self,
        tx_hash: B256,
    ) -> Result<Option<TxReceipt>, RpcError> {
        let (id, body) = self.build_rpc_body(
            "eth_getTransactionReceipt",
            serde_json::json!([format!("{tx_hash:#x}")]),
        );
        let (raw_json, pid, _) = self.hedged_json_rpc_raw(id, &body).await?;
        if raw_json.trim() == "null" {
            return Ok(None);
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RawReceipt<'a> {
            #[serde(borrow)]
            block_number: &'a str,
            #[serde(borrow)]
            status: &'a str,
            #[serde(borrow)]
            gas_used: &'a str,
            #[serde(borrow)]
            effective_gas_price: Option<&'a str>,
        }
        let r: RawReceipt<'_> = serde_json::from_str(&raw_json).map_err(|e| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason: format!("invalid receipt json: {e}"),
        })?;
        let block_number = parse_hex_u64(r.block_number).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })?;
        let status_u64 = parse_hex_u64(r.status).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })?;
        let gas_used = parse_hex_u64(r.gas_used).map_err(|reason| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason,
        })?;
        let eff_wei = match r.effective_gas_price {
            Some(s) => crate::ws_racer::parse_hex_u128(s).map_err(|reason| RpcError::Decode {
                provider: format!("provider-{pid}"),
                reason,
            })?,
            None => 0,
        };
        Ok(Some(TxReceipt {
            tx_hash,
            block_number,
            status_success: status_u64 == 1,
            gas_used,
            effective_gas_price_wei: eff_wei,
        }))
    }

    fn build_rpc_body(&self, method: &str, params: serde_json::Value) -> (u64, String) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        })
        .to_string();
        (id, body)
    }

    async fn hedged_json_rpc_string(
        &self,
        expected_id: u64,
        body: &str,
    ) -> Result<(String, u8, u64), RpcError> {
        let (raw, pid, rtt) = self.hedged_json_rpc_raw(expected_id, body).await?;
        let s: String = serde_json::from_str(&raw).map_err(|e| RpcError::Decode {
            provider: format!("provider-{pid}"),
            reason: format!("expected JSON string result, got '{raw}': {e}"),
        })?;
        Ok((s, pid, rtt))
    }

    async fn hedged_json_rpc_raw(
        &self,
        expected_id: u64,
        body: &str,
    ) -> Result<(String, u8, u64), RpcError> {
        let active = {
            let q = self.quarantine.lock();
            let now = self.clock.now_mono_ns();
            let a = q.active_indices(now);
            if a.is_empty() {
                return Err(RpcError::AllProvidersQuarantined {
                    retry_after_ms: q.earliest_retry_ms(now),
                });
            }
            a
        };

        if active.len() == 1 {
            return self.call_single_provider(active[0], expected_id, body).await;
        }

        // Hedged top-2 call: launch primary immediately; if primary hasn't answered within
        // `hedge_delay` (or fails fast), launch backup concurrently and return first Ok!
        let p0 = active[0];
        let p1 = active[1];
        let f0 = self.call_single_provider(p0, expected_id, body);
        tokio::pin!(f0);

        tokio::select! {
            res0 = &mut f0 => {
                match res0 {
                    Ok(v) => Ok(v),
                    Err(err0) => {
                        // Primary failed fast -> immediately try remaining active providers
                        for &idx in &active[1..] {
                            if let Ok(v) = self.call_single_provider(idx, expected_id, body).await {
                                return Ok(v);
                            }
                        }
                        Err(err0)
                    }
                }
            }
            _ = sleep(self.hedge_delay) => {
                let f1 = self.call_single_provider(p1, expected_id, body);
                tokio::pin!(f1);
                tokio::select! {
                    res0 = &mut f0 => {
                        match res0 {
                            Ok(v) => Ok(v),
                            Err(_) => f1.await,
                        }
                    }
                    res1 = &mut f1 => {
                        match res1 {
                            Ok(v) => Ok(v),
                            Err(_) => f0.await,
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn call_single_provider(
        &self,
        provider_idx: usize,
        expected_id: u64,
        body: &str,
    ) -> Result<(String, u8, u64), RpcError> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| RpcError::InvalidConfig("semaphore closed".into()))?;
        let prov = &self.providers[provider_idx];
        let t0 = self.clock.now_mono_ns();

        let resp_res = timeout(
            self.request_timeout,
            self.client
                .post(&prov.url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string())
                .send(),
        )
        .await;

        let resp = match resp_res {
            Ok(Ok(r)) => r,
            Ok(Err(err)) => {
                let sanitized = format_reqwest_error(err);
                let cd = self
                    .quarantine
                    .lock()
                    .record_failure(provider_idx, self.clock.now_mono_ns(), false);
                warn!(
                    chain = %self.chain,
                    provider = %prov.name,
                    endpoint = %redact_url(&prov.url),
                    cooldown_ms = cd,
                    error = %sanitized,
                    "HTTP RPC transport error; provider quarantined"
                );
                return Err(RpcError::Http {
                    provider: prov.name.clone(),
                    reason: sanitized,
                });
            }
            Err(_) => {
                let cd = self
                    .quarantine
                    .lock()
                    .record_failure(provider_idx, self.clock.now_mono_ns(), false);
                warn!(
                    chain = %self.chain,
                    provider = %prov.name,
                    endpoint = %redact_url(&prov.url),
                    timeout_ms = self.request_timeout.as_millis() as u64,
                    cooldown_ms = cd,
                    "HTTP RPC timeout; provider quarantined"
                );
                return Err(RpcError::Timeout {
                    provider: prov.name.clone(),
                    timeout_ms: self.request_timeout.as_millis() as u64,
                });
            }
        };

        let status = resp.status();
        if status.as_u16() == 429 {
            let cd = self
                .quarantine
                .lock()
                .record_failure(provider_idx, self.clock.now_mono_ns(), true);
            warn!(
                chain = %self.chain,
                provider = %prov.name,
                status = 429,
                cooldown_ms = cd,
                "HTTP 429 rate-limited; provider quarantined"
            );
            return Err(RpcError::RateLimited {
                provider: prov.name.clone(),
            });
        }
        if status.is_server_error() {
            let cd = self
                .quarantine
                .lock()
                .record_failure(provider_idx, self.clock.now_mono_ns(), false);
            warn!(
                chain = %self.chain,
                provider = %prov.name,
                status = status.as_u16(),
                cooldown_ms = cd,
                "HTTP 5xx error; provider quarantined"
            );
            return Err(RpcError::Http {
                provider: prov.name.clone(),
                reason: format!("HTTP {}", status.as_u16()),
            });
        }
        if !status.is_success() {
            return Err(RpcError::Http {
                provider: prov.name.clone(),
                reason: format!("HTTP {}", status.as_u16()),
            });
        }

        let text = resp.text().await.map_err(|e| RpcError::Http {
            provider: prov.name.clone(),
            reason: format_reqwest_error(e),
        })?;
        let rtt_ns = self.clock.now_mono_ns().saturating_sub(t0);

        #[derive(Deserialize)]
        struct JsonRpcResp<'a> {
            id: Option<u64>,
            #[serde(default, borrow, deserialize_with = "deserialize_present_raw_value")]
            result: Option<&'a serde_json::value::RawValue>,
            error: Option<JsonRpcErr<'a>>,
        }
        #[derive(Deserialize)]
        struct JsonRpcErr<'a> {
            code: i64,
            #[serde(borrow)]
            message: &'a str,
        }

        let parsed: JsonRpcResp<'_> = serde_json::from_str(&text).map_err(|e| RpcError::Decode {
            provider: prov.name.clone(),
            reason: format!("invalid JSON-RPC response: {e}"),
        })?;

        if let Some(resp_id) = parsed.id
            && resp_id != expected_id
        {
            return Err(RpcError::Decode {
                provider: prov.name.clone(),
                reason: format!(
                    "JSON-RPC response id mismatch: got {resp_id}, expected {expected_id}"
                ),
            });
        }

        if let Some(err) = parsed.error {
            if err.code == -32005 {
                let cd = self
                    .quarantine
                    .lock()
                    .record_failure(provider_idx, self.clock.now_mono_ns(), true);
                warn!(
                    chain = %self.chain,
                    provider = %prov.name,
                    code = err.code,
                    cooldown_ms = cd,
                    "JSON-RPC -32005 rate limit; provider quarantined"
                );
                return Err(RpcError::RateLimited {
                    provider: prov.name.clone(),
                });
            }
            return Err(RpcError::JsonRpc {
                provider: prov.name.clone(),
                code: err.code,
                message: err.message.to_string(),
            });
        }

        let result_raw = parsed.result.ok_or_else(|| RpcError::Decode {
            provider: prov.name.clone(),
            reason: "JSON-RPC response missing both result and error".to_string(),
        })?;

        self.quarantine.lock().record_success(provider_idx);
        Ok((result_raw.get().to_string(), prov.id, rtt_ns))
    }
}

/// Deserializes a JSON-RPC `result` field while distinguishing `"result": null` (`Ok(Some("null"))`)
/// from an omitted `"result"` field (`None` via `#[serde(default)]`).
fn deserialize_present_raw_value<'de, D>(
    deserializer: D,
) -> Result<Option<&'de serde_json::value::RawValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = <&'de serde_json::value::RawValue as Deserialize>::deserialize(deserializer)?;
    Ok(Some(raw))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn quarantine_tracker_applies_exponential_429_backoff_and_recovers() {
        let mut q = QuarantineTracker::new(
            2,
            QuarantineConfig {
                base_cooldown_ms: 5_000,
                max_cooldown_ms: 60_000,
                backoff_factor: 3,
            },
        );
        let t0 = 1_000_000_000u64;
        assert!(!q.is_quarantined(0, t0));

        // 1st 429 => 5s
        assert_eq!(q.record_failure(0, t0, true), 5_000);
        assert!(q.is_quarantined(0, t0 + 4_999_000_000));
        assert!(!q.is_quarantined(0, t0 + 5_000_000_000));

        // 2nd consecutive 429 => 15s
        assert_eq!(q.record_failure(0, t0 + 5_000_000_000, true), 15_000);
        // 3rd consecutive 429 => 45s
        assert_eq!(q.record_failure(0, t0 + 20_000_000_000, true), 45_000);
        // 4th consecutive 429 => capped at 60s
        assert_eq!(q.record_failure(0, t0 + 65_000_000_000, true), 60_000);
        assert_eq!(q.total_429s(0), 4);

        // Success resets streak back to 5s on next failure
        q.record_success(0);
        assert!(!q.is_quarantined(0, t0 + 70_000_000_000));
        assert_eq!(q.record_failure(0, t0 + 70_000_000_000, true), 5_000);
    }

    #[tokio::test]
    async fn hedged_client_fails_over_on_429_and_quarantines_throttled_provider() {
        let throttled = MockServer::start().await;
        let healthy = MockServer::start().await;

        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&throttled)
            .await;

        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0x2a"
            })))
            .mount(&healthy)
            .await;

        let mut cfg = HedgedRpcConfig::new(
            ChainId::Base,
            vec![
                HttpProviderConfig {
                    id: 0,
                    name: "throttled".into(),
                    url: throttled.uri(),
                },
                HttpProviderConfig {
                    id: 1,
                    name: "healthy".into(),
                    url: healthy.uri(),
                },
            ],
        );
        cfg.eth_call_hedge_delay = Duration::from_millis(50);

        let client = HedgedRpcClient::new(cfg, MonotonicClock::new()).unwrap();
        let (bn, pid, _rtt) = client.eth_block_number().await.unwrap();
        assert_eq!(bn, 42);
        assert_eq!(pid, 1);
        assert!(client.is_provider_quarantined(0));
        assert!(!client.is_provider_quarantined(1));
    }

    #[tokio::test]
    async fn multicall3_aggregate3_encodes_and_decodes_single_rtt_batch() {
        let server = MockServer::start().await;
        let ret_tuple = vec![
            IMulticall3::Result {
                success: true,
                returnData: Bytes::from_static(&[0x00, 0x00, 0x00, 0x2a]),
            },
            IMulticall3::Result {
                success: false,
                returnData: Bytes::new(),
            },
        ];
        let encoded_ret = IMulticall3::aggregate3Call::abi_encode_returns(&ret_tuple);

        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{}", hex::encode(&encoded_ret)),
            })))
            .mount(&server)
            .await;

        let cfg = HedgedRpcConfig::new(
            ChainId::Ethereum,
            vec![HttpProviderConfig {
                id: 0,
                name: "local".into(),
                url: server.uri(),
            }],
        );
        let client = HedgedRpcClient::new(cfg, MonotonicClock::new()).unwrap();
        let calls = vec![
            MulticallReadSpec {
                tag: 1,
                target: Address::repeat_byte(0x11),
                allow_failure: true,
                calldata: Bytes::from_static(&[0x70, 0xa0, 0x82, 0x31]),
            },
            MulticallReadSpec {
                tag: 2,
                target: Address::repeat_byte(0x22),
                allow_failure: true,
                calldata: Bytes::from_static(&[0x31, 0x3c, 0xe5, 0x67]),
            },
        ];
        let results = client
            .multicall3_aggregate3_at_block(&calls, BlockTag::Number(19_500_000))
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
        assert!(results[0].0);
        assert_eq!(results[0].1, Bytes::from_static(&[0x00, 0x00, 0x00, 0x2a]));
        assert!(!results[1].0);
    }

    #[tokio::test]
    async fn h11_reqwest_transport_error_never_leaks_api_key_in_display_or_debug() {
        // Bind then immediately drop a localhost listener to guarantee ECONNREFUSED deterministically.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = listener.local_addr().unwrap();
        drop(listener);

        let secret_key = "ALCHEMY_SUPER_SECRET_KEY_7f9a8b6c";
        let cfg = HedgedRpcConfig::new(
            ChainId::Ethereum,
            vec![HttpProviderConfig {
                id: 0,
                name: "alchemy".into(),
                url: format!("http://{closed_addr}/v2/{secret_key}?token=INFURA_SECRET_999"),
            }],
        );
        let client = HedgedRpcClient::new(cfg, MonotonicClock::new()).unwrap();
        let err = client.eth_block_number().await.unwrap_err();
        let display_str = format!("{err}");
        let debug_str = format!("{err:?}");
        assert!(
            !display_str.contains(secret_key) && !display_str.contains("INFURA_SECRET_999"),
            "RpcError Display leaked secret key: {display_str}"
        );
        assert!(
            !debug_str.contains(secret_key) && !debug_str.contains("INFURA_SECRET_999"),
            "RpcError Debug leaked secret key: {debug_str}"
        );
    }

    #[tokio::test]
    async fn get_transaction_receipt_returns_ok_none_on_json_null_and_some_when_mined() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": null
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": {
                    "blockNumber": "0x64",
                    "status": "0x1",
                    "gasUsed": "0x5208",
                    "effectiveGasPrice": "0x3b9aca00"
                }
            })))
            .mount(&server)
            .await;

        let cfg = HedgedRpcConfig::new(
            ChainId::Base,
            vec![HttpProviderConfig {
                id: 0,
                name: "local".into(),
                url: server.uri(),
            }],
        );
        let client = HedgedRpcClient::new(cfg, MonotonicClock::new()).unwrap();
        let tx_hash = B256::repeat_byte(0xAB);

        // Pending tx (`"result": null`) MUST return Ok(None), NOT a decode error!
        assert_eq!(client.get_transaction_receipt(tx_hash).await.unwrap(), None);

        // Mined tx returns exact TxReceipt
        let receipt = client
            .get_transaction_receipt(tx_hash)
            .await
            .unwrap()
            .expect("expected mined receipt");
        assert_eq!(receipt.block_number, 100);
        assert!(receipt.status_success);
        assert_eq!(receipt.gas_used, 21_000);
        assert_eq!(receipt.effective_gas_price_wei, 1_000_000_000);
    }

    #[tokio::test]
    async fn h12_eth_call_sends_exact_hex_block_number_when_pinned() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wiremock::matchers::body_string_contains("\"0x1234\""))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0x0000000000000000000000000000000000000000000000000000000000000007"
            })))
            .mount(&server)
            .await;

        let cfg = HedgedRpcConfig::new(
            ChainId::Ethereum,
            vec![HttpProviderConfig {
                id: 0,
                name: "local".into(),
                url: server.uri(),
            }],
        );
        let client = HedgedRpcClient::new(cfg, MonotonicClock::new()).unwrap();
        let (bytes, _, _) = client
            .eth_call(
                Address::repeat_byte(0x11),
                &[0x01, 0x02, 0x03, 0x04],
                BlockTag::Number(0x1234),
            )
            .await
            .unwrap();
        assert_eq!(bytes.last().copied(), Some(7));
    }
}
