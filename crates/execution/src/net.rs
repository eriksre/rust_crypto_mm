//! Network helpers shared by the live gateways: the private-WS connector (production ingest's
//! tuned socket path) plus retry backoff and wall-clock stamps.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mm_core::GatewayError;
use mm_ingest::{SocketConfig, WsError, WsStream, connect_ws, default_tls_config};
use rustls::ClientConfig;

/// WebSocket stream of a private (order-entry / account) connection.
pub(crate) type ExecWsStream = WsStream;

/// One TLS client config (root store parsed once) for every private-WS (re)connect of the
/// process; its session cache also lets reconnects resume TLS sessions.
fn exec_tls_config() -> Arc<ClientConfig> {
    static TLS: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    Arc::clone(TLS.get_or_init(default_tls_config))
}

/// Connects a private WebSocket (`ws://` or `wss://`) through `mm-ingest`'s tuned connector
/// (`TCP_NODELAY`, socket buffers, keepalive, Linux `SO_BUSY_POLL`, IPv4-first fallback across
/// resolved addresses), all within `timeout` end to end.
pub(crate) async fn connect_ws_with_timeout(
    ws_url: &str,
    timeout: Duration,
) -> Result<ExecWsStream, GatewayError> {
    let socket = SocketConfig {
        connect_timeout: timeout,
        handshake_timeout: timeout,
        ..SocketConfig::default()
    };
    tokio::time::timeout(timeout, connect_ws(ws_url, &socket, exec_tls_config(), 0))
        .await
        .map_err(|_| {
            GatewayError::Timeout(format!(
                "WebSocket connect to {ws_url} timed out after {timeout:?}"
            ))
        })?
        .map_err(gateway_error)
}

fn gateway_error(err: WsError) -> GatewayError {
    match err {
        WsError::InvalidUrl { .. } => GatewayError::InvalidRequest(err.to_string()),
        WsError::ConnectTimeout(_) | WsError::HandshakeTimeout(_) => {
            GatewayError::Timeout(err.to_string())
        }
        WsError::Dns { .. }
        | WsError::NoAddresses { .. }
        | WsError::TcpConnect { .. }
        | WsError::Tls { .. }
        | WsError::WsHandshake { .. } => GatewayError::Connection(err.to_string()),
    }
}

/// Computes bounded exponential backoff with deterministic/time-seeded jitter (`[0.75x, 1.25x]`)
/// for idempotent retries.
pub(crate) fn jittered_backoff(base: Duration, attempt: u32, max_delay: Duration) -> Duration {
    let shift = attempt.min(6);
    let raw_ms = base
        .as_millis()
        .saturating_mul(1u128 << shift)
        .min(max_delay.as_millis());
    let jitter_seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| d.subsec_nanos() as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(attempt as u64);
    // Factor in [750, 1250] permille (+/- 25% jitter).
    let permille = 750 + (jitter_seed % 501) as u128;
    let jittered_ms = (raw_ms.saturating_mul(permille) / 1000)
        .max(1)
        .min(max_delay.as_millis());
    Duration::from_millis(jittered_ms as u64)
}

/// Returns current UTC Unix timestamp in seconds.
pub(crate) fn unix_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Returns current UTC Unix timestamp in nanoseconds.
pub(crate) fn unix_timestamp_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(i64::MAX as u128) as i64)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn a_peer_that_never_answers_the_upgrade_times_out_within_the_connect_budget() {
        // Accepts TCP and then stays silent: the WS upgrade never completes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });

        let budget = Duration::from_millis(300);
        let started = Instant::now();
        let res = connect_ws_with_timeout(&format!("ws://{addr}/v4/ws"), budget).await;

        assert!(
            matches!(res, Err(GatewayError::Timeout(_))),
            "{:?}",
            res.err()
        );
        assert!(
            started.elapsed() < budget * 2,
            "the whole connect must stay within its budget, took {:?}",
            started.elapsed()
        );
        server.abort();
    }

    #[tokio::test]
    async fn an_unsupported_scheme_is_an_invalid_request_not_a_connection_error() {
        let res =
            connect_ws_with_timeout("https://fx-ws.gateio.ws/v4/ws", Duration::from_secs(1)).await;
        assert!(
            matches!(res, Err(GatewayError::InvalidRequest(_))),
            "{:?}",
            res.err()
        );
    }
}
