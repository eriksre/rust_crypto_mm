use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SymbolId, SymbolRegistry, TickSink, VenueId};
use mm_recorder::{
    ArchiveHeader, DEFAULT_MANIFEST_FILENAME, R2Config, R2Error, R2Shipper, TickWriter,
    UploadManifest, UploadOutcome, sigv4,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_r2_{}_{}_{}",
        label,
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

#[test]
fn aws_sigv4_matches_official_test_vectors() {
    // Timestamp formatting sanity including AWS reference dates and leap days.
    assert_eq!(
        sigv4::format_amz_datetime(1_369_353_600),
        ("20130524T000000Z".to_string(), "20130524".to_string())
    );
    assert_eq!(
        sigv4::format_amz_datetime(1_440_938_160),
        ("20150830T123600Z".to_string(), "20150830".to_string())
    );
    assert_eq!(
        sigv4::format_amz_datetime(1_709_251_199),
        ("20240229T235959Z".to_string(), "20240229".to_string())
    );

    // Vector 1: Official AWS Signature Version 4 signing key + IAM GET test vector
    // (AWS General Reference: "Examples of the complete Version 4 signing process").
    let iam_key = sigv4::derive_signing_key(
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        "20150830",
        "us-east-1",
        "iam",
    );
    assert_eq!(
        hex::encode(iam_key),
        "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
    );

    let iam_creds = sigv4::SigV4Credentials {
        access_key_id: "AKIDEXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
    };
    let empty_hash = sigv4::sha256_hex(b"");
    assert_eq!(
        empty_hash,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );

    let (canonical_headers, signed_headers) = sigv4::canonicalize_headers(&[
        ("content-type", "application/x-www-form-urlencoded; charset=utf-8"),
        ("host", "iam.amazonaws.com"),
        ("x-amz-date", "20150830T123600Z"),
    ]);
    let canonical_req = sigv4::build_canonical_request(
        "GET",
        "/",
        &sigv4::canonical_query_string(&[
            ("Version", "2010-05-08"),
            ("Action", "ListUsers"),
        ]),
        &canonical_headers,
        &signed_headers,
        &empty_hash,
    );
    let expected_iam_canonical = "GET\n/\nAction=ListUsers&Version=2010-05-08\ncontent-type:application/x-www-form-urlencoded; charset=utf-8\nhost:iam.amazonaws.com\nx-amz-date:20150830T123600Z\n\ncontent-type;host;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(canonical_req, expected_iam_canonical);

    let sts = sigv4::build_string_to_sign(
        "20150830T123600Z",
        "20150830",
        "us-east-1",
        "iam",
        &canonical_req,
    );
    let sig = hex::encode(sigv4::hmac_sha256(&iam_key, sts.as_bytes()));
    assert_eq!(
        sig,
        "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
    );

    // Vector 2: Official Amazon S3 SigV4 PUT Object test vector
    // (Amazon S3 API Docs: "Example: PUT Object").
    let s3_creds = sigv4::SigV4Credentials {
        access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
    };
    let payload_hash = sigv4::sha256_hex(b"Welcome to Amazon S3.");
    assert_eq!(
        payload_hash,
        "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
    );

    let signed_put = sigv4::sign_request(
        &s3_creds,
        "PUT",
        "/test$file.text",
        &[],
        &[
            ("host", "examplebucket.s3.amazonaws.com"),
            ("date", "Fri, 24 May 2013 00:00:00 GMT"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
        ],
        &payload_hash,
        "20130524T000000Z",
        "20130524",
        "us-east-1",
        "s3",
    );
    assert_eq!(
        signed_put.signed_headers,
        "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class"
    );
    assert_eq!(
        signed_put.signature,
        "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
    );

    // Vector 3: Official Amazon S3 SigV4 GET Object test vector
    // (Amazon S3 API Docs: "Example: GET Object").
    let signed_get = sigv4::sign_request(
        &s3_creds,
        "GET",
        "/test.txt",
        &[],
        &[
            ("host", "examplebucket.s3.amazonaws.com"),
            ("range", "bytes=0-9"),
        ],
        &empty_hash,
        "20130524T000000Z",
        "20130524",
        "us-east-1",
        "s3",
    );
    assert_eq!(
        signed_get.signature,
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );

    // Ensure Debug on credentials redacts secrets.
    let dbg_str = format!("{iam_creds:?}");
    assert!(!dbg_str.contains("AKIDEXAMPLE"));
    assert!(!dbg_str.contains("wJalrXUtnFEMI"));
    assert!(dbg_str.contains("[REDACTED]"));
}

#[test]
fn r2_config_redacts_secrets_and_builds_default_r2_endpoint() {
    let cfg = R2Config {
        account_id: "acct123456".to_string(),
        access_key_id: "MY_SECRET_ACCESS_KEY_ID".to_string(),
        secret_access_key: "SUPER_SECRET_R2_KEY_VALUE".to_string(),
        bucket: "tick-archives".to_string(),
        prefix: "/prod/binance/".to_string(),
        region: "auto".to_string(),
        endpoint_override: None,
        connect_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(60),
        max_retries: 3,
        retry_base_delay: Duration::from_millis(50),
        max_concurrent_uploads: 2,
        max_upload_bytes: 64 * 1024 * 1024,
    };
    cfg.validate().expect("valid R2 config");

    assert_eq!(
        cfg.endpoint_url().unwrap().as_str(),
        "https://acct123456.r2.cloudflarestorage.com/"
    );
    assert_eq!(
        cfg.object_key_for("ticks_001.mmtick.zst"),
        "prod/binance/ticks_001.mmtick.zst"
    );

    let debug_output = format!("{cfg:?}");
    assert!(!debug_output.contains("MY_SECRET_ACCESS_KEY_ID"));
    assert!(!debug_output.contains("SUPER_SECRET_R2_KEY_VALUE"));
    assert!(debug_output.contains("[REDACTED]"));
}

#[derive(Debug, Clone)]
struct CapturedPut {
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// Minimal HTTP/1.1 local server mimicking Cloudflare R2 PUT object semantics.
async fn spawn_mock_r2_server(
    fail_first_n: usize,
    permanent_status: Option<u16>,
) -> (
    String,
    Arc<Mutex<Vec<CapturedPut>>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = format!("http://{addr}");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));

    let captured_srv = Arc::clone(&captured);
    let attempts_srv = Arc::clone(&attempts);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let captured_conn = Arc::clone(&captured_srv);
            let attempts_conn = Arc::clone(&attempts_srv);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end;
                loop {
                    let n = match socket.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    raw.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }

                let header_text = String::from_utf8_lossy(&raw[..header_end - 4]).to_string();
                let mut lines = header_text.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let _method = parts.next().unwrap_or("");
                let path = parts.next().unwrap_or("").to_string();

                let mut headers = HashMap::new();
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
                let content_len: usize = headers
                    .get("content-length")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);

                while raw.len() < header_end + content_len {
                    let n = match socket.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    raw.extend_from_slice(&tmp[..n]);
                }
                let body = raw[header_end..header_end + content_len].to_vec();
                let attempt_idx = attempts_conn.fetch_add(1, Ordering::SeqCst);

                if let Some(code) = permanent_status {
                    let resp = format!(
                        "HTTP/1.1 {code} Forbidden\r\ncf-ray: test-ray-{code}\r\ncontent-length: 6\r\nconnection: close\r\n\r\ndenied"
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                if attempt_idx < fail_first_n {
                    let resp = "HTTP/1.1 503 Service Unavailable\r\nx-amz-request-id: req-503-retry\r\ncontent-length: 4\r\nconnection: close\r\n\r\nbusy";
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                captured_conn.lock().push(CapturedPut {
                    path,
                    headers,
                    body,
                });

                let resp = format!(
                    "HTTP/1.1 200 OK\r\netag: \"etag-{attempt_idx}\"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    (endpoint, captured, attempts, handle)
}

fn write_test_segment(path: &PathBuf, seq: u64) {
    let reg = SymbolRegistry::with_defaults();
    let header = ArchiveHeader::from_registry(1_733_673_600_000_000_000 + seq as i64, &reg);
    let mut writer = TickWriter::create(path, &header, 3).unwrap();
    writer
        .write_event(&NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(0),
            seq,
            timings: EventTimings::from_wire(1000 * seq, 1_733_673_600_000_000_000, 0),
            payload: MarketEvent::Bbo {
                bid_px: 100_000_000_000,
                bid_qty: 50_000_000,
                ask_px: 100_010_000_000,
                ask_qty: 60_000_000,
            },
        })
        .unwrap();
    writer.finish().unwrap();
}

#[tokio::test]
async fn r2_shipper_uploads_retries_503_is_idempotent_and_never_deletes_local_files() {
    let dir = unique_test_dir("e2e_ship");
    let seg1 = dir.join("ticks_000001.mmtick.zst");
    let seg2 = dir.join("ticks_000002.mmtick.zst");
    let tmp_file = dir.join("ticks_000003.mmtick.zst.tmp");
    write_test_segment(&seg1, 1);
    write_test_segment(&seg2, 2);
    fs::write(&tmp_file, b"in-progress-do-not-upload").unwrap();

    let seg1_bytes = fs::read(&seg1).unwrap();
    let seg2_bytes = fs::read(&seg2).unwrap();

    // First attempt returns transient 503; retries should succeed.
    let (endpoint, captured, attempts, server_handle) = spawn_mock_r2_server(1, None).await;

    let creds = sigv4::SigV4Credentials {
        access_key_id: "R2TESTACCESS".to_string(),
        secret_access_key: "R2TESTSECRETKEY123456".to_string(),
    };
    let cfg = R2Config {
        account_id: "testacct".to_string(),
        access_key_id: creds.access_key_id.clone(),
        secret_access_key: creds.secret_access_key.clone(),
        bucket: "mm-ticks".to_string(),
        prefix: "live/tokyo".to_string(),
        region: "auto".to_string(),
        endpoint_override: Some(endpoint.clone()),
        connect_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(10),
        max_retries: 3,
        retry_base_delay: Duration::from_millis(20),
        max_concurrent_uploads: 1,
        max_upload_bytes: 16 * 1024 * 1024,
    };

    let shipper = R2Shipper::for_dir(cfg.clone(), &dir).expect("create shipper");
    let report = shipper.ship_dir_once(&dir).await.expect("ship dir");
    assert_eq!(report.uploaded.len(), 2);
    assert_eq!(report.skipped, 0);
    assert!(report.failed.is_empty(), "failures: {:?}", report.failed);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        3,
        "expected 1 transient 503 + 2 successful PUTs"
    );

    // Verify captured PUT payloads and independently recompute SigV4 signatures!
    let puts = captured.lock().clone();
    assert_eq!(puts.len(), 2);
    for put in &puts {
        let expected_body = if put.path == "/mm-ticks/live/tokyo/ticks_000001.mmtick.zst" {
            &seg1_bytes
        } else if put.path == "/mm-ticks/live/tokyo/ticks_000002.mmtick.zst" {
            &seg2_bytes
        } else {
            panic!("unexpected PUT path: {}", put.path);
        };
        assert_eq!(&put.body, expected_body);

        let amz_date = put.headers.get("x-amz-date").expect("x-amz-date header");
        let date_stamp = &amz_date[..8];
        let payload_sha256 = sigv4::sha256_hex(&put.body);
        assert_eq!(
            put.headers.get("x-amz-content-sha256").map(String::as_str),
            Some(payload_sha256.as_str())
        );

        let host = put.headers.get("host").expect("host header");
        let recomputed = sigv4::sign_request(
            &creds,
            "PUT",
            &put.path,
            &[],
            &[("host", host), ("content-type", "application/zstd")],
            &payload_sha256,
            amz_date,
            date_stamp,
            "auto",
            "s3",
        );
        assert_eq!(
            put.headers.get("authorization").map(String::as_str),
            Some(recomputed.authorization.as_str()),
            "server-side SigV4 verification must match client Authorization header"
        );
    }

    // Strict no-auto-delete invariant: local .mmtick.zst files MUST remain untouched on disk!
    assert!(seg1.exists(), "shipper must NEVER delete local segment 1");
    assert!(seg2.exists(), "shipper must NEVER delete local segment 2");
    assert!(tmp_file.exists(), "shipper must NEVER touch .tmp file");

    // Durable manifest persisted on disk.
    let manifest_path = dir.join(DEFAULT_MANIFEST_FILENAME);
    let manifest = UploadManifest::load(&manifest_path).expect("reload manifest");
    assert_eq!(manifest.len(), 2);
    assert!(manifest.is_uploaded("ticks_000001.mmtick.zst"));
    assert!(manifest.is_uploaded("ticks_000002.mmtick.zst"));

    // Simulate process restart: new R2Shipper loads uploaded.jsonl and skips both segments
    // with ZERO extra HTTP requests.
    let restarted_shipper = R2Shipper::for_dir(cfg, &dir).expect("restarted shipper");
    let second_report = restarted_shipper.ship_dir_once(&dir).await.expect("second pass");
    assert_eq!(second_report.uploaded.len(), 0);
    assert_eq!(second_report.skipped, 2);
    assert!(second_report.failed.is_empty());
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        3,
        "idempotent restart must send zero duplicate PUTs"
    );

    // Refusing to upload .tmp file directly.
    assert!(matches!(
        restarted_shipper.upload_segment(&tmp_file).await,
        Err(R2Error::InvalidSegmentPath(_))
    ));
    assert_eq!(
        restarted_shipper.upload_segment(&seg1).await.unwrap(),
        UploadOutcome::SkippedAlreadyUploaded
    );

    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn r2_shipper_does_not_retry_permanent_403_and_preserves_local_file() {
    let dir = unique_test_dir("perm_403");
    let seg = dir.join("ticks_perm403.mmtick.zst");
    write_test_segment(&seg, 42);

    let (endpoint, _captured, attempts, server_handle) = spawn_mock_r2_server(0, Some(403)).await;

    let cfg = R2Config {
        account_id: "testacct".to_string(),
        access_key_id: "BADKEY".to_string(),
        secret_access_key: "BADSECRET".to_string(),
        bucket: "mm-ticks".to_string(),
        prefix: "live".to_string(),
        region: "auto".to_string(),
        endpoint_override: Some(endpoint),
        connect_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(10),
        max_retries: 3,
        retry_base_delay: Duration::from_millis(10),
        max_concurrent_uploads: 2,
        max_upload_bytes: 16 * 1024 * 1024,
    };

    let shipper = R2Shipper::for_dir(cfg, &dir).expect("create shipper");
    let err = shipper
        .upload_segment(&seg)
        .await
        .expect_err("403 must fail");

    match err {
        R2Error::HttpStatus {
            status,
            request_id,
            ..
        } => {
            assert_eq!(status, 403);
            assert_eq!(request_id.as_deref(), Some("test-ray-403"));
        }
        other => panic!("expected HttpStatus(403), got {other:?}"),
    }

    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "403 Forbidden is non-retryable and must only attempt once"
    );
    assert!(seg.exists(), "local segment must remain untouched on error");
    assert!(
        !dir.join(DEFAULT_MANIFEST_FILENAME).exists(),
        "failed upload must not be recorded in uploaded.jsonl"
    );

    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn r2_watch_loop_deduplicates_repeated_failures_and_clears_on_recovery() {
    let dir = unique_test_dir("watch_bounded");
    let seg = dir.join("ticks_watch_01.mmtick.zst");
    write_test_segment(&seg, 7);

    // Server returns permanent 403 across multiple watch polls so we verify failed entries
    // are deduplicated per path rather than growing unboundedly on every tick.
    let (endpoint, _captured, attempts, server_handle) = spawn_mock_r2_server(0, Some(403)).await;

    let cfg = R2Config {
        account_id: "testacct".to_string(),
        access_key_id: "KEY".to_string(),
        secret_access_key: "SECRET".to_string(),
        bucket: "mm-ticks".to_string(),
        prefix: "live".to_string(),
        region: "auto".to_string(),
        endpoint_override: Some(endpoint),
        connect_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(10),
        max_retries: 0,
        retry_base_delay: Duration::from_millis(5),
        max_concurrent_uploads: 1,
        max_upload_bytes: 16 * 1024 * 1024,
    };

    let shipper = R2Shipper::for_dir(cfg, &dir).expect("create shipper");
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let dir_for_loop = dir.clone();
    let loop_task = tokio::spawn(async move {
        shipper
            .run_watch_loop(dir_for_loop, Duration::from_millis(25), shutdown_rx)
            .await
    });

    // Wait until at least 4 poll sweeps have occurred.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while attempts.load(Ordering::SeqCst) < 4 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let _ = shutdown_tx.send(true);
    let report = loop_task.await.unwrap().expect("watch loop returns cleanly");

    assert!(
        attempts.load(Ordering::SeqCst) >= 4,
        "expected >=4 poll attempts, got {}",
        attempts.load(Ordering::SeqCst)
    );
    assert_eq!(
        report.failed.len(),
        1,
        "repeated failures for the same segment must be deduplicated, not appended unboundedly: {:?}",
        report.failed
    );
    assert_eq!(report.failed[0].0, seg);

    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);

    // Part 2: transient failures across watch polls are cleared once a subsequent poll succeeds.
    let dir2 = unique_test_dir("watch_recover");
    let seg2 = dir2.join("ticks_watch_02.mmtick.zst");
    write_test_segment(&seg2, 8);

    let (endpoint2, _captured2, attempts2, server_handle2) = spawn_mock_r2_server(2, None).await;
    let cfg2 = R2Config {
        account_id: "testacct".to_string(),
        access_key_id: "KEY".to_string(),
        secret_access_key: "SECRET".to_string(),
        bucket: "mm-ticks".to_string(),
        prefix: "live".to_string(),
        region: "auto".to_string(),
        endpoint_override: Some(endpoint2),
        connect_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(10),
        max_retries: 0,
        retry_base_delay: Duration::from_millis(5),
        max_concurrent_uploads: 1,
        max_upload_bytes: 16 * 1024 * 1024,
    };
    let shipper2 = R2Shipper::for_dir(cfg2, &dir2).expect("create shipper 2");
    let (shutdown_tx2, shutdown_rx2) = tokio::sync::watch::channel(false);
    let dir2_for_loop = dir2.clone();
    let loop_task2 = tokio::spawn(async move {
        shipper2
            .run_watch_loop(dir2_for_loop, Duration::from_millis(25), shutdown_rx2)
            .await
    });

    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(5);
    while attempts2.load(Ordering::SeqCst) < 3 && tokio::time::Instant::now() < deadline2 {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    // Give the 3rd attempt a moment to commit to the manifest before signaling shutdown.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let _ = shutdown_tx2.send(true);
    let report2 = loop_task2.await.unwrap().expect("watch loop 2 returns cleanly");

    assert_eq!(report2.uploaded.len(), 1);
    assert!(
        report2.failed.is_empty(),
        "transient failures must be cleared once segment succeeds, got {:?}",
        report2.failed
    );

    server_handle2.abort();
    let _ = fs::remove_dir_all(&dir2);
}
