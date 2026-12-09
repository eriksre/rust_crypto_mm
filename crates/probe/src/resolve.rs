//! Resolve every A/AAAA record behind a hostname, not just the first.
//!
//! Exchanges commonly publish several edge IPs behind one name (round-robin DNS). From one AZ
//! they can differ by a millisecond or more, and connectors that take the first answer never
//! see the fast one. We query the system resolver several times and keep the union in
//! first-seen order.

use std::collections::HashSet;
use std::net::IpAddr;
use std::time::Duration;

use serde::Serialize;
use tokio::net::lookup_host;
use tokio::time::timeout;

use crate::stage::{FailureKind, Stage, StageError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum AddrFamily {
    #[default]
    V4,
    V6,
    Any,
}

impl AddrFamily {
    pub fn accepts(self, ip: &IpAddr) -> bool {
        match self {
            Self::V4 => ip.is_ipv4(),
            Self::V6 => ip.is_ipv6(),
            Self::Any => true,
        }
    }
}

impl std::str::FromStr for AddrFamily {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "v4" | "ipv4" | "4" => Ok(Self::V4),
            "v6" | "ipv6" | "6" => Ok(Self::V6),
            "any" | "all" => Ok(Self::Any),
            other => Err(format!("unknown address family '{other}' (v4|v6|any)")),
        }
    }
}

/// Union of all addresses seen across `rounds` lookups.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Resolution {
    pub ips: Vec<IpAddr>,
    /// Addresses the resolver returned but `family` filtered out.
    pub filtered_out: Vec<IpAddr>,
    pub rounds_ok: u32,
    pub rounds_failed: u32,
}

/// Resolves `host` `rounds` times (each bounded by `per_round`) and returns the union.
///
/// IP literals resolve to themselves. Fails only when every round fails or nothing matches
/// `family`; partial round failures are counted in the result.
pub async fn resolve_all(
    host: &str,
    port: u16,
    rounds: u32,
    per_round: Duration,
    family: AddrFamily,
) -> Result<Resolution, StageError> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return if family.accepts(&ip) {
            Ok(Resolution {
                ips: vec![ip],
                filtered_out: Vec::new(),
                rounds_ok: 0,
                rounds_failed: 0,
            })
        } else {
            Err(StageError::new(
                Stage::Dns,
                FailureKind::NotFound,
                format!("literal {ip} does not match address family {family:?}"),
            ))
        };
    }

    let rounds = rounds.max(1);
    let mut seen = HashSet::new();
    let mut ips = Vec::new();
    let mut filtered_out = Vec::new();
    let mut rounds_ok = 0u32;
    let mut rounds_failed = 0u32;
    let mut last_err: Option<StageError> = None;

    for _ in 0..rounds {
        match timeout(per_round, lookup_host((host, port))).await {
            Ok(Ok(addrs)) => {
                rounds_ok += 1;
                for addr in addrs {
                    let ip = addr.ip();
                    if !seen.insert(ip) {
                        continue;
                    }
                    if family.accepts(&ip) {
                        ips.push(ip);
                    } else {
                        filtered_out.push(ip);
                    }
                }
            }
            Ok(Err(err)) => {
                rounds_failed += 1;
                last_err = Some(StageError::new(
                    Stage::Dns,
                    FailureKind::NotFound,
                    format!("lookup {host}: {err}"),
                ));
            }
            Err(_) => {
                rounds_failed += 1;
                last_err = Some(StageError::timeout(Stage::Dns, per_round.as_millis()));
            }
        }
    }

    if rounds_ok == 0 {
        return Err(last_err.expect("rounds >= 1 and none succeeded"));
    }
    if ips.is_empty() {
        return Err(StageError::new(
            Stage::Dns,
            FailureKind::NotFound,
            format!(
                "{host} resolved only to addresses outside family {family:?}: {filtered_out:?}"
            ),
        ));
    }
    Ok(Resolution {
        ips,
        filtered_out,
        rounds_ok,
        rounds_failed,
    })
}
