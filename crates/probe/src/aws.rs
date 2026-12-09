//! AWS `ip-ranges.json` matching: which region / border group / service an IP belongs to.
//!
//! An exchange IP inside `ap-northeast-1` EC2 space is a direct origin in our region; an IP in
//! `CLOUDFRONT` or `GLOBALACCELERATOR` space is an edge in front of an origin somewhere else.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

pub const AWS_RANGES_URL: &str = "https://ip-ranges.amazonaws.com/ip-ranges.json";

#[derive(Deserialize)]
struct RawRanges {
    #[serde(rename = "syncToken")]
    sync_token: String,
    prefixes: Vec<RawV4>,
    ipv6_prefixes: Vec<RawV6>,
}

#[derive(Deserialize)]
struct RawV4 {
    ip_prefix: String,
    region: String,
    service: String,
    network_border_group: String,
}

#[derive(Deserialize)]
struct RawV6 {
    ipv6_prefix: String,
    region: String,
    service: String,
    network_border_group: String,
}

struct Entry {
    net: u128,
    len: u8,
    is_v4: bool,
    prefix: String,
    region: String,
    service: String,
    border_group: String,
}

/// Parsed AWS prefix table.
pub struct AwsRanges {
    pub sync_token: String,
    entries: Vec<Entry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AwsMatch {
    /// Most specific matching prefix.
    pub prefix: String,
    pub region: String,
    pub network_border_group: String,
    /// All services AWS lists for that exact prefix (e.g. `["AMAZON", "EC2"]`).
    pub services: Vec<String>,
}

impl AwsRanges {
    pub fn parse(json: &[u8]) -> Result<Self> {
        let raw: RawRanges =
            serde_json::from_slice(json).context("ip-ranges.json does not match AWS schema")?;
        let mut entries = Vec::with_capacity(raw.prefixes.len() + raw.ipv6_prefixes.len());
        for p in raw.prefixes {
            let (net, len) = parse_cidr(&p.ip_prefix, true)?;
            entries.push(Entry {
                net,
                len,
                is_v4: true,
                prefix: p.ip_prefix,
                region: p.region,
                service: p.service,
                border_group: p.network_border_group,
            });
        }
        for p in raw.ipv6_prefixes {
            let (net, len) = parse_cidr(&p.ipv6_prefix, false)?;
            entries.push(Entry {
                net,
                len,
                is_v4: false,
                prefix: p.ipv6_prefix,
                region: p.region,
                service: p.service,
                border_group: p.network_border_group,
            });
        }
        if entries.is_empty() {
            bail!("ip-ranges.json contained no prefixes");
        }
        Ok(Self {
            sync_token: raw.sync_token,
            entries,
        })
    }

    /// Loads from a local file path, or downloads when `source` is `download` or an `https://` URL.
    pub async fn load(source: &str, timeout: Duration) -> Result<Self> {
        let bytes = if source == "download" || source.starts_with("https://") {
            let url = if source == "download" {
                AWS_RANGES_URL
            } else {
                source
            };
            let client = reqwest::Client::builder()
                .timeout(timeout)
                .build()
                .context("build HTTP client")?;
            let resp = client
                .get(url)
                .send()
                .await
                .with_context(|| format!("GET {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                bail!("GET {url} returned HTTP {status}");
            }
            resp.bytes()
                .await
                .with_context(|| format!("read body of {url}"))?
                .to_vec()
        } else {
            let path = Path::new(source).to_path_buf();
            tokio::task::spawn_blocking(move || std::fs::read(path))
                .await
                .context("file read task panicked")?
                .with_context(|| format!("read {source}"))?
        };
        Self::parse(&bytes)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Longest-prefix match; services are merged across duplicate entries for that prefix.
    pub fn lookup(&self, ip: IpAddr) -> Option<AwsMatch> {
        let (key, is_v4) = ip_key(ip);
        let mut best: Option<&Entry> = None;
        for e in &self.entries {
            if e.is_v4 != is_v4 || !contains(e.net, e.len, key, is_v4) {
                continue;
            }
            if best.is_none_or(|b| e.len > b.len) {
                best = Some(e);
            }
        }
        let best = best?;
        let mut services: Vec<String> = self
            .entries
            .iter()
            .filter(|e| e.is_v4 == best.is_v4 && e.net == best.net && e.len == best.len)
            .map(|e| e.service.clone())
            .collect();
        services.sort();
        services.dedup();
        Some(AwsMatch {
            prefix: best.prefix.clone(),
            region: best.region.clone(),
            network_border_group: best.border_group.clone(),
            services,
        })
    }
}

fn ip_key(ip: IpAddr) -> (u128, bool) {
    match ip {
        IpAddr::V4(v4) => (u32::from(v4) as u128, true),
        IpAddr::V6(v6) => (u128::from(v6), false),
    }
}

fn contains(net: u128, len: u8, key: u128, is_v4: bool) -> bool {
    let bits: u8 = if is_v4 { 32 } else { 128 };
    if len == 0 {
        return true;
    }
    let shift = bits - len;
    if is_v4 {
        let mask = (u32::MAX << shift) as u128;
        (key & mask) == net
    } else {
        let mask = if shift == 128 { 0 } else { u128::MAX << shift };
        (key & mask) == net
    }
}

fn parse_cidr(s: &str, v4: bool) -> Result<(u128, u8)> {
    let (addr, len) = s
        .split_once('/')
        .with_context(|| format!("CIDR '{s}' missing '/len'"))?;
    let len: u8 = len
        .parse()
        .with_context(|| format!("CIDR '{s}' has invalid prefix length"))?;
    if v4 {
        let a: Ipv4Addr = addr
            .parse()
            .with_context(|| format!("invalid IPv4 in '{s}'"))?;
        if len > 32 {
            bail!("CIDR '{s}' prefix length > 32");
        }
        let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
        Ok(((u32::from(a) & mask) as u128, len))
    } else {
        let a: Ipv6Addr = addr
            .parse()
            .with_context(|| format!("invalid IPv6 in '{s}'"))?;
        if len > 128 {
            bail!("CIDR '{s}' prefix length > 128");
        }
        let mask = if len == 0 {
            0
        } else {
            u128::MAX << (128 - len)
        };
        Ok((u128::from(a) & mask, len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"{
      "syncToken": "1796719625",
      "createDate": "2026-12-08-00-00-00",
      "prefixes": [
        {"ip_prefix": "52.192.0.0/11", "region": "ap-northeast-1", "service": "AMAZON", "network_border_group": "ap-northeast-1"},
        {"ip_prefix": "52.192.0.0/15", "region": "ap-northeast-1", "service": "AMAZON", "network_border_group": "ap-northeast-1"},
        {"ip_prefix": "52.192.0.0/15", "region": "ap-northeast-1", "service": "EC2", "network_border_group": "ap-northeast-1"},
        {"ip_prefix": "13.248.0.0/16", "region": "GLOBAL", "service": "GLOBALACCELERATOR", "network_border_group": "GLOBAL"}
      ],
      "ipv6_prefixes": [
        {"ipv6_prefix": "2406:da14::/32", "region": "ap-northeast-1", "service": "EC2", "network_border_group": "ap-northeast-1"}
      ]
    }"#;

    #[test]
    fn longest_prefix_wins_and_services_merge() {
        let r = AwsRanges::parse(SAMPLE.as_bytes()).unwrap();
        let m = r.lookup("52.192.151.151".parse().unwrap()).unwrap();
        assert_eq!(m.prefix, "52.192.0.0/15");
        assert_eq!(m.region, "ap-northeast-1");
        assert_eq!(m.services, vec!["AMAZON".to_string(), "EC2".to_string()]);

        // Inside the /11 but outside the /15: only the broad AMAZON prefix matches.
        let m = r.lookup("52.200.1.1".parse().unwrap()).unwrap();
        assert_eq!(m.prefix, "52.192.0.0/11");
        assert_eq!(m.services, vec!["AMAZON".to_string()]);
    }

    #[test]
    fn global_accelerator_ipv6_and_misses() {
        let r = AwsRanges::parse(SAMPLE.as_bytes()).unwrap();
        assert_eq!(
            r.lookup("13.248.249.50".parse().unwrap()).unwrap().services,
            vec!["GLOBALACCELERATOR".to_string()]
        );
        assert_eq!(
            r.lookup("2406:da14:abcd::1".parse().unwrap())
                .unwrap()
                .region,
            "ap-northeast-1"
        );
        assert!(r.lookup("104.16.0.1".parse().unwrap()).is_none());
        // Boundary: last address of the /15 matches, first address after does not.
        assert_eq!(
            r.lookup("52.193.255.255".parse().unwrap()).unwrap().prefix,
            "52.192.0.0/15"
        );
        assert_eq!(
            r.lookup("52.194.0.0".parse().unwrap()).unwrap().prefix,
            "52.192.0.0/11"
        );
    }

    #[test]
    fn rejects_malformed_cidr() {
        let bad = SAMPLE.replace("52.192.0.0/15", "52.192.0.0/40");
        assert!(AwsRanges::parse(bad.as_bytes()).is_err());
    }
}
