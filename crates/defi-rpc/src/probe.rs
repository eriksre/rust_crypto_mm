use std::time::Duration;

use alloy_sol_types::SolCall;
use hdrhistogram::Histogram;
use mm_core::MonotonicClock;
use mm_defi_core::ChainId;
use mm_defi_evm::{IMulticall3, MULTICALL3_ADDRESS};
use tokio::time::Instant;

use crate::dedup::RaceSummary;
use crate::error::{RpcError, redact_url};
use crate::http_client::{
    BlockTag, HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig, QuarantineConfig,
};
use crate::ws_racer::{DefiWsRacer, WsProviderConfig, WsRacerConfig};

#[derive(Debug, Clone)]
pub struct RpcProbeConfig {
    pub chain: ChainId,
    pub http_urls: Vec<String>,
    pub ws_urls: Vec<String>,
    pub duration: Duration,
    pub http_samples: usize,
}

#[derive(Debug, Clone)]
pub struct HttpEndpointProbeReport {
    pub url: String,
    pub ok_block_num: usize,
    pub total_block_num: usize,
    pub ok_eth_call: usize,
    pub total_eth_call: usize,
    pub http_429_count: usize,
    pub block_num_p50_ms: f64,
    pub block_num_p95_ms: f64,
    pub eth_call_p50_ms: f64,
    pub eth_call_p95_ms: f64,
    pub latest_block: Option<u64>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WsProbeReport {
    pub urls: Vec<String>,
    pub summary: RaceSummary,
}

#[derive(Debug, Clone)]
pub struct RpcProbeReport {
    pub chain: ChainId,
    pub http_reports: Vec<HttpEndpointProbeReport>,
    pub ws_report: Option<WsProbeReport>,
}

/// Live RPC diagnostic helper scoring HTTP endpoints separately on `eth_blockNumber` and warm
/// Multicall3 `getBlockNumber()` `eth_call` (per Squad 6 findings) plus an optional N-way WS
/// `newHeads` arrival race over `cfg.duration`.
pub async fn probe_rpc(cfg: RpcProbeConfig) -> Result<RpcProbeReport, RpcError> {
    if cfg.http_urls.is_empty() && cfg.ws_urls.is_empty() {
        return Err(RpcError::InvalidConfig(
            "probe_rpc requires at least one HTTP or WS URL".into(),
        ));
    }

    let clock = MonotonicClock::new();
    let mut http_reports = Vec::with_capacity(cfg.http_urls.len());
    let mc3_get_block_calldata = IMulticall3::getBlockNumberCall {}.abi_encode();

    for (idx, url) in cfg.http_urls.iter().enumerate() {
        let mut h_cfg = HedgedRpcConfig::new(
            cfg.chain,
            vec![HttpProviderConfig {
                id: idx as u8,
                name: format!("http-{idx}"),
                url: url.clone(),
            }],
        );
        // Disable long quarantine during probing so we measure actual 429 rate across samples.
        h_cfg.quarantine = QuarantineConfig {
            base_cooldown_ms: 0,
            max_cooldown_ms: 0,
            backoff_factor: 1,
        };
        let client = HedgedRpcClient::new(h_cfg, clock)?;

        let mut bn_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
            .expect("valid hdrhistogram bounds");
        let mut ec_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
            .expect("valid hdrhistogram bounds");
        let mut ok_bn = 0usize;
        let mut ok_ec = 0usize;
        let mut count_429 = 0usize;
        let mut latest_block = None;
        let mut last_error = None;

        let n = cfg.http_samples.max(1);
        for _ in 0..n {
            match client.eth_block_number().await {
                Ok((bn, _, rtt_ns)) => {
                    ok_bn += 1;
                    latest_block = Some(bn);
                    let _ = bn_hist.record(rtt_ns.clamp(1, 60_000_000_000));
                }
                Err(RpcError::RateLimited { .. }) => {
                    count_429 += 1;
                    last_error = Some("rate-limited (429 / -32005)".into());
                }
                Err(err) => {
                    last_error = Some(err.to_string());
                }
            }
        }

        for _ in 0..n {
            match client
                .eth_call(MULTICALL3_ADDRESS, &mc3_get_block_calldata, BlockTag::Latest)
                .await
            {
                Ok((_, _, rtt_ns)) => {
                    ok_ec += 1;
                    let _ = ec_hist.record(rtt_ns.clamp(1, 60_000_000_000));
                }
                Err(RpcError::RateLimited { .. }) => {
                    count_429 += 1;
                    last_error = Some("rate-limited (429 / -32005)".into());
                }
                Err(err) => {
                    last_error = Some(err.to_string());
                }
            }
        }

        http_reports.push(HttpEndpointProbeReport {
            url: redact_url(url),
            ok_block_num: ok_bn,
            total_block_num: n,
            ok_eth_call: ok_ec,
            total_eth_call: n,
            http_429_count: count_429,
            block_num_p50_ms: hist_ms(&bn_hist, 0.50),
            block_num_p95_ms: hist_ms(&bn_hist, 0.95),
            eth_call_p50_ms: hist_ms(&ec_hist, 0.50),
            eth_call_p95_ms: hist_ms(&ec_hist, 0.95),
            latest_block,
            last_error,
        });
    }

    let ws_report = if !cfg.ws_urls.is_empty() {
        let providers: Vec<WsProviderConfig> = cfg
            .ws_urls
            .iter()
            .enumerate()
            .map(|(i, url)| WsProviderConfig {
                id: i as u8,
                name: format!("ws-{i}"),
                url: url.clone(),
            })
            .collect();
        let racer_cfg = WsRacerConfig::evm_new_heads(cfg.chain, providers);
        let mut handle = DefiWsRacer::spawn(racer_cfg, clock)?;
        let deadline = Instant::now() + cfg.duration;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, handle.events.recv()).await {
                Ok(Some(_ev)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        let summary = handle.race_summary();
        handle.shutdown().await;
        Some(WsProbeReport {
            urls: cfg.ws_urls.iter().map(|u| redact_url(u)).collect(),
            summary,
        })
    } else {
        None
    };

    Ok(RpcProbeReport {
        chain: cfg.chain,
        http_reports,
        ws_report,
    })
}

fn hist_ms(h: &Histogram<u64>, q: f64) -> f64 {
    if h.is_empty() {
        0.0
    } else {
        h.value_at_quantile(q) as f64 / 1_000_000.0
    }
}
