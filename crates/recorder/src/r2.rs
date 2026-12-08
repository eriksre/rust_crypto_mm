use std::collections::{HashMap, VecDeque};
use std::ffi::OsStr;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{Mutex, Semaphore, watch};
use url::Url;

use crate::format::{RecorderError, SEGMENT_EXTENSION, now_wall_ns};
use crate::reader::list_segment_paths;

/// Default local manifest filename tracking shipped segments inside a recording directory.
pub const DEFAULT_MANIFEST_FILENAME: &str = "uploaded.jsonl";

/// Maximum recent uploaded and failed entries retained in memory by [`R2Shipper::run_watch_loop`].
const MAX_WATCH_REPORT_ENTRIES: usize = 1_024;

/// Pure-Rust AWS Signature Version 4 (SigV4) signing helpers for S3 / Cloudflare R2.
pub mod sigv4 {
    use std::fmt;

    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    type HmacSha256 = Hmac<Sha256>;

    /// AWS/R2 SigV4 credentials. `Debug` redacts secret material.
    #[derive(Clone, PartialEq, Eq)]
    pub struct SigV4Credentials {
        pub access_key_id: String,
        pub secret_access_key: String,
    }

    impl fmt::Debug for SigV4Credentials {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SigV4Credentials")
                .field("access_key_id", &"[REDACTED]")
                .field("secret_access_key", &"[REDACTED]")
                .finish()
        }
    }

    /// Output of signing an HTTP request with AWS SigV4.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SignedRequest {
        pub authorization: String,
        pub amz_date: String,
        pub date_stamp: String,
        pub payload_sha256: String,
        pub signed_headers: String,
        pub signature: String,
        pub canonical_request: String,
        pub string_to_sign: String,
    }

    /// Computes lowercase hex SHA-256 digest.
    pub fn sha256_hex(data: &[u8]) -> String {
        hex::encode(Sha256::digest(data))
    }

    /// Computes raw 32-byte HMAC-SHA256.
    pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
        let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
        mac.update(data);
        let bytes = mac.finalize().into_bytes();
        let mut out = [0u8; 32];
        out.copy_from_slice(&bytes);
        out
    }

    /// Formats a Unix epoch UTC timestamp (seconds) into `(amz_date, date_stamp)`:
    /// `("YYYYMMDDTHHMMSSZ", "YYYYMMDD")`.
    pub fn format_amz_datetime(unix_secs: u64) -> (String, String) {
        let days = (unix_secs / 86_400) as i64;
        let secs_of_day = unix_secs % 86_400;
        let hour = secs_of_day / 3_600;
        let minute = (secs_of_day % 3_600) / 60;
        let second = secs_of_day % 60;

        // Howard Hinnant's exact civil-from-days conversion.
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if month <= 2 { y + 1 } else { y };

        let date_stamp = format!("{year:04}{month:02}{day:02}");
        let amz_date = format!("{date_stamp}T{hour:02}{minute:02}{second:02}Z");
        (amz_date, date_stamp)
    }

    /// RFC 3986 percent-encodes a single URI segment (encoding `/` as well).
    pub fn uri_encode_segment(input: &str) -> String {
        let mut out = String::with_capacity(input.len());
        for &b in input.as_bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                out.push(b as char);
            } else {
                out.push('%');
                out.push(hex_upper(b >> 4));
                out.push(hex_upper(b & 0x0f));
            }
        }
        out
    }

    #[inline]
    fn hex_upper(nibble: u8) -> char {
        match nibble {
            0..=9 => (b'0' + nibble) as char,
            10..=15 => (b'A' + (nibble - 10)) as char,
            _ => unreachable!(),
        }
    }

    /// Encodes a URI path segment-by-segment per AWS S3 SigV4 rules, preserving `/`.
    pub fn uri_encode_path(path: &str) -> String {
        if path.is_empty() || path == "/" {
            return "/".to_string();
        }
        let trimmed = path.strip_prefix('/').unwrap_or(path);
        let mut out = String::with_capacity(path.len() + 1);
        for seg in trimmed.split('/') {
            out.push('/');
            out.push_str(&uri_encode_segment(seg));
        }
        out
    }

    /// Builds the sorted AWS SigV4 canonical query string.
    pub fn canonical_query_string(params: &[(&str, &str)]) -> String {
        if params.is_empty() {
            return String::new();
        }
        let mut encoded: Vec<(String, String)> = params
            .iter()
            .map(|(k, v)| (uri_encode_segment(k), uri_encode_segment(v)))
            .collect();
        encoded.sort();
        encoded
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&")
    }

    fn normalize_header_value(raw: &str) -> String {
        let trimmed = raw.trim();
        let mut out = String::with_capacity(trimmed.len());
        let mut prev_ws = false;
        for ch in trimmed.chars() {
            if ch == ' ' || ch == '\t' {
                if !prev_ws {
                    out.push(' ');
                    prev_ws = true;
                }
            } else {
                out.push(ch);
                prev_ws = false;
            }
        }
        out
    }

    /// Produces `(canonical_headers, signed_headers)` from arbitrary `(name, value)` pairs.
    pub fn canonicalize_headers(headers: &[(&str, &str)]) -> (String, String) {
        let mut grouped: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for (name, value) in headers {
            grouped
                .entry(name.trim().to_ascii_lowercase())
                .or_default()
                .push(normalize_header_value(value));
        }

        let mut canonical = String::new();
        let mut signed = Vec::with_capacity(grouped.len());
        for (name, values) in grouped {
            canonical.push_str(&name);
            canonical.push(':');
            canonical.push_str(&values.join(","));
            canonical.push('\n');
            signed.push(name);
        }
        (canonical, signed.join(";"))
    }

    /// Constructs the AWS SigV4 canonical request string.
    pub fn build_canonical_request(
        method: &str,
        canonical_uri: &str,
        canonical_query: &str,
        canonical_headers: &str,
        signed_headers: &str,
        payload_sha256: &str,
    ) -> String {
        format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256}"
        )
    }

    /// Constructs the AWS SigV4 string-to-sign.
    pub fn build_string_to_sign(
        amz_date: &str,
        date_stamp: &str,
        region: &str,
        service: &str,
        canonical_request: &str,
    ) -> String {
        let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
        let hashed_req = sha256_hex(canonical_request.as_bytes());
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashed_req}")
    }

    /// Derives the 32-byte AWS SigV4 signing key (`kSigning`).
    pub fn derive_signing_key(
        secret_access_key: &str,
        date_stamp: &str,
        region: &str,
        service: &str,
    ) -> [u8; 32] {
        let mut k_secret = Vec::with_capacity(4 + secret_access_key.len());
        k_secret.extend_from_slice(b"AWS4");
        k_secret.extend_from_slice(secret_access_key.as_bytes());
        let k_date = hmac_sha256(&k_secret, date_stamp.as_bytes());
        let k_region = hmac_sha256(&k_date, region.as_bytes());
        let k_service = hmac_sha256(&k_region, service.as_bytes());
        hmac_sha256(&k_service, b"aws4_request")
    }

    /// Signs a request using AWS Signature Version 4.
    ///
    /// `extra_headers` should include `"host"` and any additional headers to sign.
    /// `x-amz-date` and `x-amz-content-sha256` are added automatically if not already present.
    #[allow(clippy::too_many_arguments)]
    pub fn sign_request(
        creds: &SigV4Credentials,
        method: &str,
        raw_path: &str,
        query_params: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        payload_sha256: &str,
        amz_date: &str,
        date_stamp: &str,
        region: &str,
        service: &str,
    ) -> SignedRequest {
        let canonical_uri = uri_encode_path(raw_path);
        let canonical_query = canonical_query_string(query_params);

        let mut all_headers: Vec<(&str, &str)> = Vec::with_capacity(extra_headers.len() + 2);
        let mut has_amz_date = false;
        let mut has_content_sha256 = false;
        for &(k, v) in extra_headers {
            if k.eq_ignore_ascii_case("x-amz-date") {
                has_amz_date = true;
            } else if k.eq_ignore_ascii_case("x-amz-content-sha256") {
                has_content_sha256 = true;
            }
            all_headers.push((k, v));
        }
        if !has_amz_date {
            all_headers.push(("x-amz-date", amz_date));
        }
        if !has_content_sha256 {
            all_headers.push(("x-amz-content-sha256", payload_sha256));
        }

        let (canonical_headers, signed_headers) = canonicalize_headers(&all_headers);
        let canonical_request = build_canonical_request(
            method,
            &canonical_uri,
            &canonical_query,
            &canonical_headers,
            &signed_headers,
            payload_sha256,
        );
        let string_to_sign =
            build_string_to_sign(amz_date, date_stamp, region, service, &canonical_request);
        let signing_key =
            derive_signing_key(&creds.secret_access_key, date_stamp, region, service);
        let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
        let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            creds.access_key_id
        );

        SignedRequest {
            authorization,
            amz_date: amz_date.to_string(),
            date_stamp: date_stamp.to_string(),
            payload_sha256: payload_sha256.to_string(),
            signed_headers,
            signature,
            canonical_request,
            string_to_sign,
        }
    }
}

#[derive(Debug, Error)]
pub enum R2Error {
    #[error("missing or empty required environment variable '{0}'")]
    MissingEnvVar(&'static str),
    #[error("invalid R2 configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid segment path '{0}'")]
    InvalidSegmentPath(String),
    #[error("segment '{path}' size {size_bytes} exceeds max upload size {max_bytes}")]
    SegmentTooLarge {
        path: String,
        size_bytes: u64,
        max_bytes: u64,
    },
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("recorder error: {0}")]
    Recorder(#[from] RecorderError),
    #[error("upload manifest corrupt at line {line}: {message}")]
    ManifestCorrupt { line: usize, message: String },
    #[error("upload manifest I/O error: {0}")]
    ManifestIo(String),
    #[error("HTTP transport error for '{object_key}': {message}")]
    Transport { object_key: String, message: String },
    #[error("R2 PUT '{object_key}' failed with HTTP {status} (request_id={request_id:?}): {body_snippet}")]
    HttpStatus {
        object_key: String,
        status: u16,
        request_id: Option<String>,
        body_snippet: String,
    },
}

/// Configuration for [`R2Shipper`].
///
/// Credentials MUST come from environment variables (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`,
/// `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`) — never hardcoded or logged.
#[derive(Clone)]
pub struct R2Config {
    pub account_id: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    /// Logical key prefix inside the bucket (e.g. `"ticks/prod"`). Empty means bucket root.
    pub prefix: String,
    /// SigV4 region (Cloudflare R2 uses `"auto"`).
    pub region: String,
    /// Optional custom S3-compatible endpoint (e.g. EU jurisdiction R2 endpoint or local S3 gateway).
    /// When `None`, defaults to `https://<account_id>.r2.cloudflarestorage.com`.
    pub endpoint_override: Option<String>,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    /// Maximum retry attempts for transient failures (network errors, 429, 5xx).
    pub max_retries: usize,
    pub retry_base_delay: Duration,
    pub max_concurrent_uploads: usize,
    pub max_upload_bytes: u64,
}

impl fmt::Debug for R2Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("R2Config")
            .field("account_id", &self.account_id)
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("endpoint_override", &self.endpoint_override)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_retries", &self.max_retries)
            .field("max_concurrent_uploads", &self.max_concurrent_uploads)
            .field("max_upload_bytes", &self.max_upload_bytes)
            .finish()
    }
}

impl R2Config {
    /// Loads Cloudflare R2 credentials strictly from environment variables:
    /// - `R2_ACCOUNT_ID`
    /// - `R2_ACCESS_KEY_ID`
    /// - `R2_SECRET_ACCESS_KEY`
    /// - `R2_BUCKET`
    /// - Optional `R2_ENDPOINT` (overrides default `https://<account_id>.r2.cloudflarestorage.com`)
    pub fn from_env(prefix: impl Into<String>) -> Result<Self, R2Error> {
        let account_id = read_required_env("R2_ACCOUNT_ID")?;
        let access_key_id = read_required_env("R2_ACCESS_KEY_ID")?;
        let secret_access_key = read_required_env("R2_SECRET_ACCESS_KEY")?;
        let bucket = read_required_env("R2_BUCKET")?;
        let endpoint_override = std::env::var("R2_ENDPOINT")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        let cfg = Self {
            account_id,
            access_key_id,
            secret_access_key,
            bucket,
            prefix: normalize_prefix(&prefix.into()),
            region: "auto".to_string(),
            endpoint_override,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(120),
            max_retries: 3,
            retry_base_delay: Duration::from_millis(250),
            max_concurrent_uploads: 4,
            max_upload_bytes: 512 * 1024 * 1024,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Computes the resolved base endpoint URL (`https://<account_id>.r2.cloudflarestorage.com`
    /// unless `endpoint_override` is configured).
    pub fn endpoint_url(&self) -> Result<Url, R2Error> {
        let raw = match &self.endpoint_override {
            Some(ep) => ep.trim_end_matches('/').to_string(),
            None => format!("https://{}.r2.cloudflarestorage.com", self.account_id),
        };
        Url::parse(&raw).map_err(|e| R2Error::InvalidConfig(format!("invalid endpoint URL: {e}")))
    }

    /// Builds the bucket-relative object key (`<prefix>/<filename>` or `<filename>`).
    pub fn object_key_for(&self, filename: &str) -> String {
        let clean_prefix = normalize_prefix(&self.prefix);
        if clean_prefix.is_empty() {
            filename.to_string()
        } else {
            format!("{clean_prefix}/{filename}")
        }
    }

    pub fn validate(&self) -> Result<(), R2Error> {
        if self.access_key_id.trim().is_empty() {
            return Err(R2Error::InvalidConfig(
                "access_key_id must not be empty".to_string(),
            ));
        }
        if self.secret_access_key.trim().is_empty() {
            return Err(R2Error::InvalidConfig(
                "secret_access_key must not be empty".to_string(),
            ));
        }
        if self.endpoint_override.is_none()
            && (self.account_id.is_empty()
                || !self
                    .account_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'))
        {
            return Err(R2Error::InvalidConfig(
                "account_id must be non-empty ASCII alphanumeric, '-', or '_'".to_string(),
            ));
        }
        if self.bucket.is_empty()
            || self.bucket.contains('/')
            || self.bucket.contains("..")
            || !self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(R2Error::InvalidConfig(format!(
                "invalid bucket name '{}'",
                self.bucket
            )));
        }
        if self.prefix.contains("..") || self.prefix.bytes().any(|b| b.is_ascii_control()) {
            return Err(R2Error::InvalidConfig(
                "prefix must not contain '..' or control characters".to_string(),
            ));
        }
        if self.region.trim().is_empty() {
            return Err(R2Error::InvalidConfig(
                "region must not be empty".to_string(),
            ));
        }
        if self.max_concurrent_uploads == 0 {
            return Err(R2Error::InvalidConfig(
                "max_concurrent_uploads must be > 0".to_string(),
            ));
        }
        if self.max_upload_bytes == 0 {
            return Err(R2Error::InvalidConfig(
                "max_upload_bytes must be > 0".to_string(),
            ));
        }
        let parsed = self.endpoint_url()?;
        if !matches!(parsed.scheme(), "https" | "http") || parsed.host_str().is_none() {
            return Err(R2Error::InvalidConfig(
                "endpoint URL must use http or https with a valid host".to_string(),
            ));
        }
        Ok(())
    }
}

fn read_required_env(name: &'static str) -> Result<String, R2Error> {
    match std::env::var(name) {
        Ok(val) if !val.trim().is_empty() => Ok(val.trim().to_string()),
        _ => Err(R2Error::MissingEnvVar(name)),
    }
}

fn normalize_prefix(raw: &str) -> String {
    raw.trim().trim_matches('/').to_string()
}

/// Durable entry appended to `uploaded.jsonl` after a segment PUT succeeds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadedSegmentRecord {
    pub filename: String,
    pub object_key: String,
    pub size_bytes: u64,
    pub sha256_hex: String,
    pub uploaded_wall_ns: i64,
    pub etag: Option<String>,
}

/// Durable JSONL manifest tracking which finalized `.mmtick.zst` segments have been shipped.
#[derive(Debug, Clone)]
pub struct UploadManifest {
    path: PathBuf,
    entries: HashMap<String, UploadedSegmentRecord>,
}

impl UploadManifest {
    /// Loads an existing JSONL manifest if present, or initializes an empty manifest at `path`.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, R2Error> {
        let path = path.as_ref().to_path_buf();
        let mut entries = HashMap::new();
        if path.exists() {
            let file = File::open(&path)?;
            let reader = BufReader::new(file);
            for (idx, line_res) in reader.lines().enumerate() {
                let line = line_res?;
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let rec: UploadedSegmentRecord =
                    serde_json::from_str(trimmed).map_err(|e| R2Error::ManifestCorrupt {
                        line: idx + 1,
                        message: e.to_string(),
                    })?;
                entries.insert(rec.filename.clone(), rec);
            }
        }
        Ok(Self { path, entries })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn is_uploaded(&self, filename: &str) -> bool {
        self.entries.contains_key(filename)
    }

    pub fn get(&self, filename: &str) -> Option<&UploadedSegmentRecord> {
        self.entries.get(filename)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn insert_in_memory(&mut self, record: UploadedSegmentRecord) {
        self.entries.insert(record.filename.clone(), record);
    }
}

fn append_manifest_line(path: &Path, line: &str) -> Result<(), R2Error> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(line.as_bytes())?;
    file.write_all(b"\n")?;
    file.flush()?;
    file.sync_all()?;
    Ok(())
}

/// Outcome of shipping a single segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadOutcome {
    Uploaded(UploadedSegmentRecord),
    SkippedAlreadyUploaded,
}

/// Summary of a directory shipping pass.
#[derive(Debug, Clone, Default)]
pub struct ShipReport {
    pub uploaded: Vec<UploadedSegmentRecord>,
    pub skipped: usize,
    pub failed: Vec<(PathBuf, String)>,
}

/// Async Cloudflare R2 S3-SigV4 segment shipper.
///
/// Uploads finalized `.mmtick.zst` segments idempotently, tracking shipped files in a durable
/// local JSONL manifest (`uploaded.jsonl`). **Never deletes local or remote data.**
pub struct R2Shipper {
    cfg: R2Config,
    endpoint_url: Url,
    host_header: String,
    creds: sigv4::SigV4Credentials,
    client: reqwest::Client,
    manifest: Arc<Mutex<UploadManifest>>,
    upload_sem: Arc<Semaphore>,
}

impl R2Shipper {
    /// Creates a shipper with its durable manifest stored at `manifest_path`.
    pub fn new(cfg: R2Config, manifest_path: impl AsRef<Path>) -> Result<Self, R2Error> {
        cfg.validate()?;
        let endpoint_url = cfg.endpoint_url()?;
        let host_header = format_host_header(&endpoint_url)?;
        let manifest = UploadManifest::load(manifest_path)?;

        let client = reqwest::Client::builder()
            .connect_timeout(cfg.connect_timeout)
            .timeout(cfg.request_timeout)
            .build()
            .map_err(|e| R2Error::InvalidConfig(format!("failed to build HTTP client: {e}")))?;

        let creds = sigv4::SigV4Credentials {
            access_key_id: cfg.access_key_id.clone(),
            secret_access_key: cfg.secret_access_key.clone(),
        };
        let max_concurrent = cfg.max_concurrent_uploads;

        Ok(Self {
            cfg,
            endpoint_url,
            host_header,
            creds,
            client,
            manifest: Arc::new(Mutex::new(manifest)),
            upload_sem: Arc::new(Semaphore::new(max_concurrent)),
        })
    }

    /// Creates a shipper using `<dir>/uploaded.jsonl` as its durable manifest.
    pub fn for_dir(cfg: R2Config, dir: impl AsRef<Path>) -> Result<Self, R2Error> {
        Self::new(cfg, dir.as_ref().join(DEFAULT_MANIFEST_FILENAME))
    }

    pub fn config(&self) -> &R2Config {
        &self.cfg
    }

    /// Returns whether `filename` is already recorded in the local manifest.
    pub async fn is_uploaded(&self, filename: &str) -> bool {
        self.manifest.lock().await.is_uploaded(filename)
    }

    /// Uploads a single finalized `.mmtick.zst` segment to R2 if not already recorded in the
    /// manifest. Never deletes the local segment file.
    pub async fn upload_segment(
        &self,
        segment_path: impl AsRef<Path>,
    ) -> Result<UploadOutcome, R2Error> {
        let segment_path = segment_path.as_ref();
        let filename = segment_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| R2Error::InvalidSegmentPath(segment_path.display().to_string()))?
            .to_string();

        if !filename.ends_with(SEGMENT_EXTENSION) {
            return Err(R2Error::InvalidSegmentPath(format!(
                "refusing to upload non-finalized file '{filename}' (expected '*{SEGMENT_EXTENSION}')"
            )));
        }

        if self.manifest.lock().await.is_uploaded(&filename) {
            return Ok(UploadOutcome::SkippedAlreadyUploaded);
        }

        let _permit = self
            .upload_sem
            .acquire()
            .await
            .map_err(|_| R2Error::ManifestIo("upload semaphore closed".to_string()))?;

        // Re-check after acquiring concurrency permit in case a sibling task just uploaded it.
        if self.manifest.lock().await.is_uploaded(&filename) {
            return Ok(UploadOutcome::SkippedAlreadyUploaded);
        }

        let path_owned = segment_path.to_path_buf();
        let max_bytes = self.cfg.max_upload_bytes;
        let (payload, sha256_hex) = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, String), R2Error> {
            let meta = std::fs::metadata(&path_owned)?;
            if meta.len() > max_bytes {
                return Err(R2Error::SegmentTooLarge {
                    path: path_owned.display().to_string(),
                    size_bytes: meta.len(),
                    max_bytes,
                });
            }
            let bytes = std::fs::read(&path_owned)?;
            let digest = hex::encode(Sha256::digest(&bytes));
            Ok((bytes, digest))
        })
        .await
        .map_err(|e| R2Error::ManifestIo(format!("read task failed: {e}")))??;

        let size_bytes = payload.len() as u64;
        let object_key = self.cfg.object_key_for(&filename);
        let raw_path = format!("/{}/{}", self.cfg.bucket, object_key);
        let encoded_path = sigv4::uri_encode_path(&raw_path);
        let request_url = format!(
            "{}{}",
            self.endpoint_url.as_str().trim_end_matches('/'),
            encoded_path
        );

        let etag = self
            .put_with_retries(
                segment_path,
                &request_url,
                &raw_path,
                &object_key,
                payload,
                size_bytes,
                &sha256_hex,
            )
            .await?;

        let record = UploadedSegmentRecord {
            filename,
            object_key,
            size_bytes,
            sha256_hex,
            uploaded_wall_ns: now_wall_ns(),
            etag,
        };
        self.record_uploaded(record.clone()).await?;
        Ok(UploadOutcome::Uploaded(record))
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_with_retries(
        &self,
        segment_path: &Path,
        request_url: &str,
        raw_path: &str,
        object_key: &str,
        initial_payload: Vec<u8>,
        expected_size: u64,
        sha256_hex: &str,
    ) -> Result<Option<String>, R2Error> {
        let total_attempts = self.cfg.max_retries.saturating_add(1);
        let jitter_seed = sha256_hex.as_bytes().first().copied().unwrap_or(0) as u64;
        // Move the initial buffer directly into attempt 0 (zero clone, 1x peak RAM); only re-read
        // from local disk if a transient failure triggers a retry, freeing RAM during backoff.
        let mut pending_payload = Some(initial_payload);

        for attempt in 0..total_attempts {
            let attempt_payload = match pending_payload.take() {
                Some(bytes) => bytes,
                None => {
                    let path_owned = segment_path.to_path_buf();
                    let expected_sha = sha256_hex.to_string();
                    tokio::task::spawn_blocking(move || -> Result<Vec<u8>, R2Error> {
                        let bytes = std::fs::read(&path_owned)?;
                        if bytes.len() as u64 != expected_size {
                            return Err(R2Error::ManifestIo(format!(
                                "segment '{}' size changed during retry (expected {} bytes, got {})",
                                path_owned.display(),
                                expected_size,
                                bytes.len()
                            )));
                        }
                        let digest = hex::encode(Sha256::digest(&bytes));
                        if digest != expected_sha {
                            return Err(R2Error::ManifestIo(format!(
                                "segment '{}' sha256 changed during retry",
                                path_owned.display()
                            )));
                        }
                        Ok(bytes)
                    })
                    .await
                    .map_err(|e| R2Error::ManifestIo(format!("retry read task failed: {e}")))??
                }
            };

            let unix_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let (amz_date, date_stamp) = sigv4::format_amz_datetime(unix_secs);

            let signed = sigv4::sign_request(
                &self.creds,
                "PUT",
                raw_path,
                &[],
                &[
                    ("host", &self.host_header),
                    ("content-type", "application/zstd"),
                ],
                sha256_hex,
                &amz_date,
                &date_stamp,
                &self.cfg.region,
                "s3",
            );

            let send_res = self
                .client
                .put(request_url)
                .header("host", &self.host_header)
                .header("content-type", "application/zstd")
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.payload_sha256)
                .header("authorization", &signed.authorization)
                .body(attempt_payload)
                .send()
                .await;

            match send_res {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        let etag = resp
                            .headers()
                            .get("etag")
                            .and_then(|v| v.to_str().ok())
                            .map(|s| s.trim_matches('"').to_string());
                        return Ok(etag);
                    }

                    let status_u16 = status.as_u16();
                    let request_id = resp
                        .headers()
                        .get("x-amz-request-id")
                        .or_else(|| resp.headers().get("cf-ray"))
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string);
                    let body_text = resp.text().await.unwrap_or_default();
                    let body_snippet: String = body_text.chars().take(256).collect();
                    let retryable = status_u16 == 429 || (500..=599).contains(&status_u16);

                    tracing::warn!(
                        operation = "r2_put_segment",
                        object_key,
                        status = status_u16,
                        request_id = ?request_id,
                        attempt = attempt + 1,
                        total_attempts,
                        retryable,
                        "R2 segment PUT returned non-success status"
                    );

                    if !retryable || attempt + 1 >= total_attempts {
                        return Err(R2Error::HttpStatus {
                            object_key: object_key.to_string(),
                            status: status_u16,
                            request_id,
                            body_snippet,
                        });
                    }
                }
                Err(err) => {
                    let retryable = err.is_timeout() || err.is_connect() || err.is_request();
                    tracing::warn!(
                        operation = "r2_put_segment",
                        object_key,
                        attempt = attempt + 1,
                        total_attempts,
                        retryable,
                        error = %err,
                        "R2 segment PUT transport error"
                    );
                    if !retryable || attempt + 1 >= total_attempts {
                        return Err(R2Error::Transport {
                            object_key: object_key.to_string(),
                            message: err.to_string(),
                        });
                    }
                }
            }

            let exp = 1u64.checked_shl(attempt.min(6) as u32).unwrap_or(64);
            let base_ms = self.cfg.retry_base_delay.as_millis() as u64;
            let jitter_ms = (jitter_seed.wrapping_mul(attempt as u64 + 1)) % 50;
            let delay = Duration::from_millis(base_ms.saturating_mul(exp).saturating_add(jitter_ms));
            tokio::time::sleep(delay).await;
        }

        unreachable!("retry loop always returns on final attempt")
    }

    async fn record_uploaded(&self, record: UploadedSegmentRecord) -> Result<(), R2Error> {
        let mut guard = self.manifest.lock().await;
        let manifest_path = guard.path().to_path_buf();
        let line = serde_json::to_string(&record)
            .map_err(|e| R2Error::ManifestIo(format!("failed to serialize manifest record: {e}")))?;
        tokio::task::spawn_blocking(move || append_manifest_line(&manifest_path, &line))
            .await
            .map_err(|e| R2Error::ManifestIo(format!("manifest write task failed: {e}")))??;
        guard.insert_in_memory(record);
        Ok(())
    }

    /// Scans `dir` for finalized `.mmtick.zst` segments not yet in `uploaded.jsonl` and ships
    /// them concurrently (bounded by `max_concurrent_uploads`). Local files are never deleted.
    pub async fn ship_dir_once(&self, dir: impl AsRef<Path>) -> Result<ShipReport, R2Error> {
        let dir_owned = dir.as_ref().to_path_buf();
        let paths = tokio::task::spawn_blocking(move || list_segment_paths(&dir_owned))
            .await
            .map_err(|e| R2Error::ManifestIo(format!("dir scan failed: {e}")))??;

        let mut report = ShipReport::default();
        let mut pending = Vec::new();
        {
            let manifest = self.manifest.lock().await;
            for path in paths {
                if let Some(name) = path.file_name().and_then(|n| n.to_str())
                    && manifest.is_uploaded(name)
                {
                    report.skipped += 1;
                    continue;
                }
                pending.push(path);
            }
        }

        let mut join_set = tokio::task::JoinSet::new();
        for path in pending {
            let shipper = self.clone_handle();
            join_set.spawn(async move {
                let res = shipper.upload_segment(&path).await;
                (path, res)
            });
        }

        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((_path, Ok(UploadOutcome::Uploaded(rec)))) => report.uploaded.push(rec),
                Ok((_path, Ok(UploadOutcome::SkippedAlreadyUploaded))) => report.skipped += 1,
                Ok((path, Err(err))) => report.failed.push((path, err.to_string())),
                Err(join_err) => {
                    report
                        .failed
                        .push((PathBuf::new(), format!("upload task join error: {join_err}")));
                }
            }
        }

        report
            .uploaded
            .sort_by(|a, b| a.filename.cmp(&b.filename));
        Ok(report)
    }

    /// Continuously polls `dir` every `poll_interval` and ships newly finalized `.mmtick.zst`
    /// segments until `shutdown_rx` transitions to `true` (or its sender drops), performing one
    /// final sweep before returning. Never deletes local or remote segments.
    pub async fn run_watch_loop(
        &self,
        dir: PathBuf,
        poll_interval: Duration,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<ShipReport, R2Error> {
        let mut aggregate = WatchAggregate::new(MAX_WATCH_REPORT_ENTRIES);

        loop {
            let batch = self.ship_dir_once(&dir).await?;
            aggregate.record_batch(batch);

            if *shutdown_rx.borrow() {
                break;
            }

            tokio::select! {
                _ = tokio::time::sleep(poll_interval) => {}
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        // One final sweep to capture segments finalized right at shutdown.
                        let final_batch = self.ship_dir_once(&dir).await?;
                        aggregate.record_batch(final_batch);
                        break;
                    }
                }
            }
        }

        Ok(aggregate.into_report())
    }

    fn clone_handle(&self) -> Self {
        Self {
            cfg: self.cfg.clone(),
            endpoint_url: self.endpoint_url.clone(),
            host_header: self.host_header.clone(),
            creds: self.creds.clone(),
            client: self.client.clone(),
            manifest: Arc::clone(&self.manifest),
            upload_sem: Arc::clone(&self.upload_sem),
        }
    }
}

fn format_host_header(url: &Url) -> Result<String, R2Error> {
    let host = url
        .host_str()
        .ok_or_else(|| R2Error::InvalidConfig("endpoint URL missing host".to_string()))?;
    match url.port() {
        Some(port) => Ok(format!("{host}:{port}")),
        None => Ok(host.to_string()),
    }
}

/// Bounded accumulator for [`R2Shipper::run_watch_loop`] so long-running daemons never accumulate
/// unbounded `uploaded` or duplicate `failed` history in RAM.
struct WatchAggregate {
    max_entries: usize,
    uploaded: VecDeque<UploadedSegmentRecord>,
    failed: VecDeque<(PathBuf, String)>,
    skipped: usize,
    total_uploaded: u64,
    total_uploaded_bytes: u64,
}

impl WatchAggregate {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            uploaded: VecDeque::new(),
            failed: VecDeque::new(),
            skipped: 0,
            total_uploaded: 0,
            total_uploaded_bytes: 0,
        }
    }

    fn record_batch(&mut self, batch: ShipReport) {
        self.skipped = self.skipped.saturating_add(batch.skipped);

        if !batch.uploaded.is_empty() || !batch.failed.is_empty() {
            let batch_bytes: u64 = batch.uploaded.iter().map(|r| r.size_bytes).sum();
            self.total_uploaded = self.total_uploaded.saturating_add(batch.uploaded.len() as u64);
            self.total_uploaded_bytes = self.total_uploaded_bytes.saturating_add(batch_bytes);
            tracing::info!(
                operation = "r2_watch_batch",
                batch_uploaded = batch.uploaded.len(),
                batch_bytes,
                batch_skipped = batch.skipped,
                batch_failed = batch.failed.len(),
                total_uploaded = self.total_uploaded,
                total_uploaded_bytes = self.total_uploaded_bytes,
                "R2 watch pass completed"
            );
        }

        for rec in batch.uploaded {
            // Clear any prior transient failure for a segment that has now uploaded cleanly.
            let target_name = OsStr::new(&rec.filename);
            self.failed
                .retain(|(path, _)| path.file_name() != Some(target_name));

            if self.uploaded.len() >= self.max_entries {
                self.uploaded.pop_front();
            }
            self.uploaded.push_back(rec);
        }

        for (path, err) in batch.failed {
            if let Some((_, existing_err)) = self.failed.iter_mut().find(|(p, _)| *p == path) {
                *existing_err = err;
            } else {
                if self.failed.len() >= self.max_entries {
                    self.failed.pop_front();
                }
                self.failed.push_back((path, err));
            }
        }
    }

    fn into_report(self) -> ShipReport {
        ShipReport {
            uploaded: self.uploaded.into_iter().collect(),
            skipped: self.skipped,
            failed: self.failed.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{ShipReport, UploadedSegmentRecord, WatchAggregate};

    fn fake_record(i: usize) -> UploadedSegmentRecord {
        UploadedSegmentRecord {
            filename: format!("seg_{i:06}.mmtick.zst"),
            object_key: format!("ticks/seg_{i:06}.mmtick.zst"),
            size_bytes: 1024,
            sha256_hex: "0".repeat(64),
            uploaded_wall_ns: i as i64,
            etag: Some(format!("etag-{i}")),
        }
    }

    #[test]
    fn watch_aggregate_bounds_uploaded_and_dedups_and_clears_recovered_failures() {
        let mut agg = WatchAggregate::new(4);

        // Simulate 10 watch passes uploading 10 segments plus repeated transient failure on seg_000005.
        for i in 0..10usize {
            let mut batch = ShipReport::default();
            if i < 5 {
                batch.failed.push((
                    PathBuf::from("/rec/seg_000005.mmtick.zst"),
                    format!("attempt {i}: 503"),
                ));
            }
            batch.uploaded.push(fake_record(i));
            batch.skipped = i;
            agg.record_batch(batch);
        }

        let report = agg.into_report();
        // Retained uploaded entries capped at 4 most recent (6, 7, 8, 9).
        assert_eq!(report.uploaded.len(), 4);
        assert_eq!(report.uploaded[0].filename, "seg_000006.mmtick.zst");
        assert_eq!(report.uploaded[3].filename, "seg_000009.mmtick.zst");
        // seg_000005 succeeded on pass 5 so its prior transient failure must be cleared!
        assert!(report.failed.is_empty());
        assert_eq!(report.skipped, (0..10).sum::<usize>());
    }

    #[test]
    fn watch_aggregate_bounds_distinct_permanent_failures() {
        let mut agg = WatchAggregate::new(3);
        for i in 0..8usize {
            let mut batch = ShipReport::default();
            batch.failed.push((
                PathBuf::from(format!("/rec/bad_{i}.mmtick.zst")),
                format!("err {i}"),
            ));
            // Also repeat an existing failing path — must update in-place without growing.
            batch.failed.push((
                PathBuf::from(format!("/rec/bad_{i}.mmtick.zst")),
                format!("err {i} latest"),
            ));
            agg.record_batch(batch);
        }

        let report = agg.into_report();
        assert_eq!(report.failed.len(), 3);
        assert_eq!(report.failed[0].0, PathBuf::from("/rec/bad_5.mmtick.zst"));
        assert_eq!(report.failed[2].0, PathBuf::from("/rec/bad_7.mmtick.zst"));
        assert_eq!(report.failed[2].1, "err 7 latest");
    }
}
