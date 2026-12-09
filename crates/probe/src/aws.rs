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

/// Upper bound on a downloaded `ip-ranges.json` (the real file is a few MiB).
const MAX_RANGES_BYTES: usize = 32 * 1024 * 1024;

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
    /// Parsing (several MiB of JSON) runs on the blocking pool, not an async worker.
    pub async fn load(source: &str, timeout: Duration) -> Result<Self> {
        let bytes = if source == "download" || source.starts_with("https://") {
            let url = if source == "download" {
                AWS_RANGES_URL
            } else {
                source
            };
            download(url, timeout, MAX_RANGES_BYTES).await?
        } else {
            let path = Path::new(source).to_path_buf();
            tokio::task::spawn_blocking(move || std::fs::read(path))
                .await
                .context("file read task panicked")?
                .with_context(|| format!("read {source}"))?
        };
        tokio::task::spawn_blocking(move || Self::parse(&bytes))
            .await
            .context("ip-ranges parse task panicked")?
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

/// GETs `url`, streaming the body and failing once it exceeds `max_bytes`.
async fn download(url: &str, timeout: Duration, max_bytes: usize) -> Result<Vec<u8>> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("build HTTP client")?;
    let mut resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    let status = resp.status();
    if !status.is_success() {
        bail!("GET {url} returned HTTP {status}");
    }
    if let Some(len) = resp.content_length()
        && len > max_bytes as u64
    {
        bail!("GET {url}: Content-Length {len} exceeds the {max_bytes}-byte limit");
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .with_context(|| format!("read body of {url}"))?
    {
        if chunk.len() > max_bytes - body.len() {
            bail!("GET {url}: body exceeds the {max_bytes}-byte limit");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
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
    // `len >= 1` here, so the shift is below the type width.
    let shift = bits - len;
    let mask = if is_v4 {
        (u32::MAX << shift) as u128
    } else {
        u128::MAX << shift
    };
    (key & mask) == net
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

    /// Serves one canned HTTP response per connection.
    async fn serve(response: Vec<u8>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let response = response.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(&response).await;
                });
            }
        });
        format!("http://{addr}/ip-ranges.json")
    }

    #[tokio::test]
    async fn download_stops_at_the_byte_cap() {
        let timeout = Duration::from_secs(5);
        // No Content-Length: the body is close-delimited and must be cut off while streaming.
        let mut streamed = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        streamed.extend(std::iter::repeat_n(b'x', 4096));
        let err = download(&serve(streamed).await, timeout, 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("exceeds"), "{err:#}");

        let declared = b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n".to_vec();
        let err = download(&serve(declared).await, timeout, 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Content-Length 4096"), "{err:#}");

        let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello".to_vec();
        assert_eq!(
            download(&serve(ok).await, timeout, 1024).await.unwrap(),
            b"hello"
        );
    }

    #[test]
    fn zero_length_prefix_matches_everything_in_its_family() {
        let json = SAMPLE.replace("2406:da14::/32", "::/0");
        let r = AwsRanges::parse(json.as_bytes()).unwrap();
        assert_eq!(
            r.lookup("2001:db8::1".parse().unwrap()).unwrap().prefix,
            "::/0"
        );
        assert!(r.lookup("8.8.8.8".parse().unwrap()).is_none());
    }

    #[test]
    fn rejects_malformed_cidr() {
        let bad = SAMPLE.replace("52.192.0.0/15", "52.192.0.0/40");
        assert!(AwsRanges::parse(bad.as_bytes()).is_err());
    }
}
