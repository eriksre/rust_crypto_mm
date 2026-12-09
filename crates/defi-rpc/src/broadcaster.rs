use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes};
use futures_util::future::join_all;
use mm_core::MonotonicClock;
use mm_defi_core::{BroadcastMode, ChainId};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tracing::{info, warn};

use crate::error::RpcError;
use crate::http_client::HttpProviderConfig;
use crate::ws_racer::parse_hex_b256;

/// Lease holding one in-flight nonce slot on `(chain, wallet)`.
/// Dropping the lease automatically releases the concurrency semaphore permit; callers MUST
/// call `confirm()` or `rollback()` on the [`NonceManager`] to update nonce state explicitly.
pub struct NonceLease {
    pub chain: ChainId,
    pub wallet: Address,
    pub nonce: u64,
    _permit: OwnedSemaphorePermit,
}

#[derive(Debug)]
struct WalletNonceState {
    next_nonce: u64,
    in_flight: BTreeSet<u64>,
    semaphore: Arc<Semaphore>,
}

/// Strict in-flight nonce manager enforcing `max_pending_nonces` per `(ChainId, Address)`.
///
/// Prevents cascading stuck nonces when an underpriced tx is pending in the mempool.
pub struct NonceManager {
    max_pending_nonces: u32,
    wallets: Mutex<HashMap<(ChainId, Address), WalletNonceState>>,
}

impl NonceManager {
    pub fn new(max_pending_nonces: u32) -> Self {
        Self {
            max_pending_nonces: max_pending_nonces.max(1),
            wallets: Mutex::new(HashMap::new()),
        }
    }

    /// Initializes or resynchronizes a wallet's next nonce from on-chain `eth_getTransactionCount`.
    pub fn seed_nonce(&self, chain: ChainId, wallet: Address, on_chain_nonce: u64) {
        let mut map = self.wallets.lock();
        let entry = map
            .entry((chain, wallet))
            .or_insert_with(|| WalletNonceState {
                next_nonce: on_chain_nonce,
                in_flight: BTreeSet::new(),
                semaphore: Arc::new(Semaphore::new(self.max_pending_nonces as usize)),
            });
        if on_chain_nonce > entry.next_nonce {
            entry.next_nonce = on_chain_nonce;
        }
        entry.in_flight.retain(|&n| n >= on_chain_nonce);
    }

    /// Non-blocking attempt to acquire the next nonce lease. Fails loudly if `max_pending_nonces`
    /// is already saturated (never queues unboundedly!).
    pub fn try_acquire(&self, chain: ChainId, wallet: Address) -> Result<NonceLease, RpcError> {
        let (sem, nonce) = {
            let mut map = self.wallets.lock();
            let entry = map.get_mut(&(chain, wallet)).ok_or_else(|| {
                RpcError::InvalidConfig(format!(
                    "nonce not seeded for wallet {wallet} on chain {chain}"
                ))
            })?;
            let permit = Arc::clone(&entry.semaphore).try_acquire_owned().map_err(|_| {
                RpcError::InvalidConfig(format!(
                    "pending nonce limit ({}) saturated for {wallet} on {chain}",
                    self.max_pending_nonces
                ))
            })?;
            let nonce = entry.next_nonce;
            entry.next_nonce = entry.next_nonce.saturating_add(1);
            entry.in_flight.insert(nonce);
            (permit, nonce)
        };
        Ok(NonceLease {
            chain,
            wallet,
            nonce,
            _permit: sem,
        })
    }

    /// Marks `nonce` confirmed on-chain.
    pub fn confirm(&self, chain: ChainId, wallet: Address, nonce: u64) {
        if let Some(entry) = self.wallets.lock().get_mut(&(chain, wallet)) {
            entry.in_flight.remove(&nonce);
        }
    }

    /// Rolls back a nonce that was never accepted by any RPC node.
    pub fn rollback_unsubmitted(&self, chain: ChainId, wallet: Address, nonce: u64) {
        if let Some(entry) = self.wallets.lock().get_mut(&(chain, wallet)) {
            entry.in_flight.remove(&nonce);
            if entry.next_nonce == nonce.saturating_add(1) && entry.in_flight.is_empty() {
                entry.next_nonce = nonce;
            }
        }
    }

    pub fn in_flight_count(&self, chain: ChainId, wallet: Address) -> usize {
        self.wallets
            .lock()
            .get(&(chain, wallet))
            .map(|e| e.in_flight.len())
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone)]
pub struct BroadcastConfig {
    pub chain: ChainId,
    pub public_rpcs: Vec<HttpProviderConfig>,
    pub mev_protect_rpcs: Vec<HttpProviderConfig>,
    pub flashbots_bundle_rpcs: Vec<HttpProviderConfig>,
    pub request_timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BroadcastReceipt {
    pub chain: ChainId,
    pub tx_hash: B256,
    pub accepted_by: Vec<String>,
    pub submitted_mono_ns: u64,
}

/// Multi-RPC raw transaction broadcaster with strict MEV-protect enforcement.
///
/// Invariant: `BroadcastMode::MevProtectOnly` NEVER falls back to `public_rpcs`.
pub struct TxBroadcaster {
    cfg: BroadcastConfig,
    client: reqwest::Client,
    clock: MonotonicClock,
}

impl TxBroadcaster {
    pub fn new(cfg: BroadcastConfig, clock: MonotonicClock) -> Result<Self, RpcError> {
        let client = reqwest::Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(cfg.request_timeout)
            .timeout(cfg.request_timeout)
            .build()
            .map_err(|e| RpcError::InvalidConfig(format!("failed to build broadcast client: {e}")))?;
        Ok(Self { cfg, client, clock })
    }

    pub async fn broadcast_raw_tx(
        &self,
        raw_tx: &Bytes,
        mode: BroadcastMode,
    ) -> Result<BroadcastReceipt, RpcError> {
        let targets: &[HttpProviderConfig] = match mode {
            BroadcastMode::MevProtectOnly => {
                if self.cfg.mev_protect_rpcs.is_empty() {
                    return Err(RpcError::MevProtectUnavailable(self.cfg.chain));
                }
                &self.cfg.mev_protect_rpcs
            }
            BroadcastMode::FlashbotsBundle => {
                if self.cfg.flashbots_bundle_rpcs.is_empty() {
                    return Err(RpcError::FlashbotsBundleUnavailable(self.cfg.chain));
                }
                &self.cfg.flashbots_bundle_rpcs
            }
            BroadcastMode::PublicFanout => {
                if self.cfg.public_rpcs.is_empty() {
                    return Err(RpcError::NoHealthyProviders(self.cfg.chain));
                }
                &self.cfg.public_rpcs
            }
        };

        let raw_hex = format!("0x{}", hex::encode(raw_tx));
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_sendRawTransaction",
            "params": [raw_hex]
        })
        .to_string();

        let submitted_mono_ns = self.clock.now_mono_ns();
        let futs = targets.iter().map(|prov| self.send_one(prov, &body));
        let outcomes = join_all(futs).await;

        let mut accepted_by = Vec::new();
        let mut tx_hash: Option<B256> = None;
        let mut errors = Vec::new();

        for (prov, outcome) in targets.iter().zip(outcomes) {
            match outcome {
                Ok(hash) => {
                    tx_hash.get_or_insert(hash);
                    accepted_by.push(prov.name.clone());
                }
                Err(err) => {
                    warn!(
                        chain = %self.cfg.chain,
                        provider = %prov.name,
                        mode = ?mode,
                        error = %err,
                        "raw tx broadcast failed on provider"
                    );
                    errors.push(format!("{}: {err}", prov.name));
                }
            }
        }

        if let Some(hash) = tx_hash {
            info!(
                chain = %self.cfg.chain,
                tx_hash = %hash,
                mode = ?mode,
                accepted_count = accepted_by.len(),
                "raw tx broadcast accepted"
            );
            Ok(BroadcastReceipt {
                chain: self.cfg.chain,
                tx_hash: hash,
                accepted_by,
                submitted_mono_ns,
            })
        } else {
            Err(RpcError::AllBroadcastsFailed {
                chain: self.cfg.chain,
                details: errors.join("; "),
            })
        }
    }

    async fn send_one(&self, prov: &HttpProviderConfig, body: &str) -> Result<B256, RpcError> {
        let resp = timeout(
            self.cfg.request_timeout,
            self.client
                .post(&prov.url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string())
                .send(),
        )
        .await
        .map_err(|_| RpcError::Timeout {
            provider: prov.name.clone(),
            timeout_ms: self.cfg.request_timeout.as_millis() as u64,
        })?
        .map_err(|e| RpcError::Http {
            provider: prov.name.clone(),
            reason: e.to_string(),
        })?;

        if resp.status().as_u16() == 429 {
            return Err(RpcError::RateLimited {
                provider: prov.name.clone(),
            });
        }
        if !resp.status().is_success() {
            return Err(RpcError::Http {
                provider: prov.name.clone(),
                reason: format!("HTTP {}", resp.status().as_u16()),
            });
        }

        let text = resp.text().await.map_err(|e| RpcError::Http {
            provider: prov.name.clone(),
            reason: e.to_string(),
        })?;

        #[derive(Deserialize)]
        struct SendResp<'a> {
            #[serde(borrow)]
            result: Option<&'a str>,
            error: Option<SendErr<'a>>,
        }
        #[derive(Deserialize)]
        struct SendErr<'a> {
            code: i64,
            #[serde(borrow)]
            message: &'a str,
        }

        let parsed: SendResp<'_> = serde_json::from_str(&text).map_err(|e| RpcError::Decode {
            provider: prov.name.clone(),
            reason: e.to_string(),
        })?;
        if let Some(err) = parsed.error {
            return Err(RpcError::JsonRpc {
                provider: prov.name.clone(),
                code: err.code,
                message: err.message.to_string(),
            });
        }
        let hash_str = parsed.result.ok_or_else(|| RpcError::Decode {
            provider: prov.name.clone(),
            reason: "missing result hash".into(),
        })?;
        parse_hex_b256(hash_str).map_err(|reason| RpcError::Decode {
            provider: prov.name.clone(),
            reason,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn mev_protect_only_strictly_refuses_without_mev_rpc_even_when_public_rpcs_exist() {
        let public = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            })))
            .mount(&public)
            .await;

        let broadcaster = TxBroadcaster::new(
            BroadcastConfig {
                chain: ChainId::Ethereum,
                public_rpcs: vec![HttpProviderConfig {
                    id: 0,
                    name: "public".into(),
                    url: public.uri(),
                }],
                mev_protect_rpcs: Vec::new(),
                flashbots_bundle_rpcs: Vec::new(),
                request_timeout: Duration::from_secs(2),
            },
            MonotonicClock::new(),
        )
        .unwrap();

        let err = broadcaster
            .broadcast_raw_tx(&Bytes::from_static(&[0x02, 0xc0]), BroadcastMode::MevProtectOnly)
            .await
            .unwrap_err();
        assert!(matches!(err, RpcError::MevProtectUnavailable(ChainId::Ethereum)));

        // PublicFanout succeeds against the public server
        let receipt = broadcaster
            .broadcast_raw_tx(&Bytes::from_static(&[0x02, 0xc0]), BroadcastMode::PublicFanout)
            .await
            .unwrap();
        assert_eq!(receipt.accepted_by, vec!["public"]);
    }

    #[test]
    fn nonce_manager_enforces_strict_max_pending_nonces_and_rolls_back_cleanly() {
        let mgr = NonceManager::new(1);
        let wallet = Address::repeat_byte(0x77);
        mgr.seed_nonce(ChainId::HyperEvm, wallet, 10);

        let lease1 = mgr.try_acquire(ChainId::HyperEvm, wallet).unwrap();
        assert_eq!(lease1.nonce, 10);
        // Second concurrent acquire MUST fail while lease1 is live
        assert!(mgr.try_acquire(ChainId::HyperEvm, wallet).is_err());

        // Rollback unsubmitted lease1 -> nonce 10 is reusable
        mgr.rollback_unsubmitted(ChainId::HyperEvm, wallet, lease1.nonce);
        drop(lease1);

        let lease2 = mgr.try_acquire(ChainId::HyperEvm, wallet).unwrap();
        assert_eq!(lease2.nonce, 10);
        mgr.confirm(ChainId::HyperEvm, wallet, lease2.nonce);
        drop(lease2);

        let lease3 = mgr.try_acquire(ChainId::HyperEvm, wallet).unwrap();
        assert_eq!(lease3.nonce, 11);
    }
}
