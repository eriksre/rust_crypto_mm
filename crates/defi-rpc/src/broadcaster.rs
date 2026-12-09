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

use crate::error::{RpcError, format_reqwest_error, redact_url};
use crate::http_client::HttpProviderConfig;
use crate::ws_racer::parse_hex_b256;

/// Lease holding one in-flight nonce slot on `(chain, wallet)`.
/// Dropping the lease automatically releases the concurrency semaphore permit; callers MUST
/// call `confirm()`, `rollback_nonce()`, or `resync_nonce()` on [`NonceManager`] explicitly.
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
    /// Released nonces from failed broadcasts below `next_nonce`, reused lowest-first so
    /// concurrent failures never leave permanent nonce gaps.
    reusable_nonces: BTreeSet<u64>,
    semaphore: Arc<Semaphore>,
}

/// Strict in-flight nonce manager enforcing `max_pending_nonces` per `(ChainId, Address)`.
///
/// Prevents cascading stuck nonces and recovers cleanly without gaps on broadcast failures or
/// `nonce too low` resynchronizations.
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

    /// Initializes or advances a wallet's next nonce from on-chain `eth_getTransactionCount`.
    pub fn seed_nonce(&self, chain: ChainId, wallet: Address, on_chain_nonce: u64) {
        let mut map = self.wallets.lock();
        let entry = map
            .entry((chain, wallet))
            .or_insert_with(|| WalletNonceState {
                next_nonce: on_chain_nonce,
                in_flight: BTreeSet::new(),
                reusable_nonces: BTreeSet::new(),
                semaphore: Arc::new(Semaphore::new(self.max_pending_nonces as usize)),
            });
        if on_chain_nonce > entry.next_nonce {
            entry.next_nonce = on_chain_nonce;
        }
        entry.in_flight.retain(|&n| n >= on_chain_nonce);
        entry.reusable_nonces.retain(|&n| n >= on_chain_nonce);
    }

    /// Unconditionally resynchronizes a wallet's nonce state to the on-chain pending nonce
    /// (recovering both forward on `nonce too low` and downward after dropped/failed sends).
    pub fn resync_nonce(&self, chain: ChainId, wallet: Address, on_chain_pending_nonce: u64) {
        let mut map = self.wallets.lock();
        let entry = map
            .entry((chain, wallet))
            .or_insert_with(|| WalletNonceState {
                next_nonce: on_chain_pending_nonce,
                in_flight: BTreeSet::new(),
                reusable_nonces: BTreeSet::new(),
                semaphore: Arc::new(Semaphore::new(self.max_pending_nonces as usize)),
            });
        entry.in_flight.retain(|&n| n >= on_chain_pending_nonce);
        entry
            .reusable_nonces
            .retain(|&n| n >= on_chain_pending_nonce);
        if entry.in_flight.is_empty() {
            entry.reusable_nonces.clear();
            entry.next_nonce = on_chain_pending_nonce;
        } else {
            let max_in_flight_next = entry
                .in_flight
                .iter()
                .next_back()
                .copied()
                .map(|n| n.saturating_add(1))
                .unwrap_or(on_chain_pending_nonce);
            entry.next_nonce = on_chain_pending_nonce.max(max_in_flight_next);
        }
    }

    pub fn is_seeded(&self, chain: ChainId, wallet: Address) -> bool {
        self.wallets.lock().contains_key(&(chain, wallet))
    }

    /// Non-blocking attempt to acquire the next nonce lease. Reuses any rolled-back nonce gaps
    /// lowest-first before advancing `next_nonce`. Fails loudly if `max_pending_nonces` is saturated.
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
            let nonce = if let Some(reused) = entry.reusable_nonces.pop_first() {
                reused
            } else {
                let n = entry.next_nonce;
                entry.next_nonce = entry.next_nonce.saturating_add(1);
                n
            };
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

    /// Releases a nonce after a broadcast failure without leaving gaps, even when other nonces
    /// are concurrently in flight.
    pub fn rollback_nonce(&self, chain: ChainId, wallet: Address, nonce: u64) {
        if let Some(entry) = self.wallets.lock().get_mut(&(chain, wallet)) {
            entry.in_flight.remove(&nonce);
            if nonce < entry.next_nonce {
                entry.reusable_nonces.insert(nonce);
            }
            // Collapse any contiguous suffix of reusable nonces directly below `next_nonce`.
            while entry.next_nonce > 0 {
                let prev = entry.next_nonce - 1;
                if entry.reusable_nonces.remove(&prev) {
                    entry.next_nonce = prev;
                } else {
                    break;
                }
            }
        }
    }

    /// Alias for [`Self::rollback_nonce`].
    pub fn rollback_unsubmitted(&self, chain: ChainId, wallet: Address, nonce: u64) {
        self.rollback_nonce(chain, wallet, nonce);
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
        let mut already_known: Option<(String, String)> = None;
        let mut nonce_too_low: Option<(String, String)> = None;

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
                        endpoint = %redact_url(&prov.url),
                        mode = ?mode,
                        error = %err,
                        "raw tx broadcast failed on provider"
                    );
                    match &err {
                        RpcError::AlreadyKnown { provider, message } => {
                            already_known.get_or_insert((provider.clone(), message.clone()));
                        }
                        RpcError::NonceTooLow { provider, message } => {
                            nonce_too_low.get_or_insert((provider.clone(), message.clone()));
                        }
                        _ => {}
                    }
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
        } else if let Some((provider, message)) = already_known {
            Err(RpcError::AlreadyKnown { provider, message })
        } else if let Some((provider, message)) = nonce_too_low {
            Err(RpcError::NonceTooLow { provider, message })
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
            reason: format_reqwest_error(e),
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
            reason: format_reqwest_error(e),
        })?;

        #[derive(Deserialize)]
        struct SendResp<'a> {
            id: Option<u64>,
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
        if let Some(resp_id) = parsed.id
            && resp_id != 1
        {
            return Err(RpcError::Decode {
                provider: prov.name.clone(),
                reason: format!("JSON-RPC response id mismatch: got {resp_id}, expected 1"),
            });
        }
        if let Some(err) = parsed.error {
            return Err(classify_send_rpc_error(&prov.name, err.code, err.message));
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

/// Explicitly classifies `eth_sendRawTransaction` JSON-RPC errors so executors can distinguish
/// `"already known"` (tx already in mempool) and `"nonce too low"` (needs nonce resync).
pub fn classify_send_rpc_error(provider: &str, code: i64, message: &str) -> RpcError {
    let lower = message.to_ascii_lowercase();
    if lower.contains("already known")
        || lower.contains("known transaction")
        || lower.contains("already in mempool")
        || lower.contains("tx already exists")
    {
        RpcError::AlreadyKnown {
            provider: provider.to_string(),
            message: message.to_string(),
        }
    } else if lower.contains("nonce too low")
        || lower.contains("nonce is too low")
        || lower.contains("old nonce")
        || lower.contains("invalid nonce")
    {
        RpcError::NonceTooLow {
            provider: provider.to_string(),
            message: message.to_string(),
        }
    } else {
        RpcError::JsonRpc {
            provider: provider.to_string(),
            code,
            message: message.to_string(),
        }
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

    #[test]
    fn nonce_manager_rollback_with_concurrent_in_flight_leaves_zero_gaps_and_resync_recovers() {
        let mgr = NonceManager::new(3);
        let wallet = Address::repeat_byte(0x88);
        mgr.seed_nonce(ChainId::Base, wallet, 20);

        let l20 = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        let l21 = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        let l22 = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        assert_eq!((l20.nonce, l21.nonce, l22.nonce), (20, 21, 22));

        // Middle nonce 21 fails to broadcast while 20 and 22 are still in-flight!
        mgr.rollback_nonce(ChainId::Base, wallet, l21.nonce);
        drop(l21);

        // Next acquire MUST reuse nonce 21 (NOT skip to 23 and create a stuck gap!)
        let l_reused = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        assert_eq!(l_reused.nonce, 21);

        // Drop all and resync downward to on-chain nonce 20
        mgr.rollback_nonce(ChainId::Base, wallet, l20.nonce);
        mgr.rollback_nonce(ChainId::Base, wallet, l_reused.nonce);
        mgr.rollback_nonce(ChainId::Base, wallet, l22.nonce);
        drop(l20);
        drop(l_reused);
        drop(l22);

        mgr.resync_nonce(ChainId::Base, wallet, 20);
        let l_after_down = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        assert_eq!(l_after_down.nonce, 20);
        mgr.confirm(ChainId::Base, wallet, l_after_down.nonce);
        drop(l_after_down);

        // Resync forward after external tx / nonce-too-low
        mgr.resync_nonce(ChainId::Base, wallet, 25);
        let l_after_up = mgr.try_acquire(ChainId::Base, wallet).unwrap();
        assert_eq!(l_after_up.nonce, 25);
    }

    #[tokio::test]
    async fn broadcaster_classifies_already_known_and_nonce_too_low_explicitly() {
        let srv_known = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": { "code": -32000, "message": "already known" }
            })))
            .mount(&srv_known)
            .await;

        let b_known = TxBroadcaster::new(
            BroadcastConfig {
                chain: ChainId::Arbitrum,
                public_rpcs: vec![HttpProviderConfig {
                    id: 0,
                    name: "arb".into(),
                    url: srv_known.uri(),
                }],
                mev_protect_rpcs: Vec::new(),
                request_timeout: Duration::from_secs(2),
            },
            MonotonicClock::new(),
        )
        .unwrap();
        let err = b_known
            .broadcast_raw_tx(&Bytes::from_static(&[0x02, 0xc0]), BroadcastMode::PublicFanout)
            .await
            .unwrap_err();
        assert!(matches!(err, RpcError::AlreadyKnown { .. }));

        let srv_nonce = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": { "code": -32000, "message": "nonce too low: next nonce 5, tx nonce 4" }
            })))
            .mount(&srv_nonce)
            .await;

        let b_nonce = TxBroadcaster::new(
            BroadcastConfig {
                chain: ChainId::Arbitrum,
                public_rpcs: vec![HttpProviderConfig {
                    id: 0,
                    name: "arb".into(),
                    url: srv_nonce.uri(),
                }],
                mev_protect_rpcs: Vec::new(),
                request_timeout: Duration::from_secs(2),
            },
            MonotonicClock::new(),
        )
        .unwrap();
        let err2 = b_nonce
            .broadcast_raw_tx(&Bytes::from_static(&[0x02, 0xc0]), BroadcastMode::PublicFanout)
            .await
            .unwrap_err();
        assert!(matches!(err2, RpcError::NonceTooLow { .. }));
    }
}
