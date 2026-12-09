use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use mm_core::{
    ClientOrderId, ExecutionGateway, GatewayError, MonotonicClock, OrderIntent, OrderStatus, Price,
    Qty, SCALE, Side, SymbolId, SymbolRegistry, TimeInForce, VenueId,
};
use mm_execution::{
    GateConfig, GateCredentials, GateExecutionGateway, GateOrderParam, GateWsIncomingFrame,
    LIGHTER_RATE_LIMIT_CODE, LIGHTER_TX_TYPE_CANCEL_ORDER, LIGHTER_TX_TYPE_CREATE_ORDER,
    LighterAccountTx, LighterCancelOrderSignReq, LighterConfig, LighterCreateOrderSignReq,
    LighterExecutionGateway, LighterMarketMeta, LighterSigner, LighterTxOutcome, NonceManager,
    SendTxRateLimiter, SignedLighterTx, base_qty_to_gate_contracts, build_gate_cancel_ids_payload,
    build_gate_login_payload, build_gate_order_batch_payload,
    build_gate_usertrades_subscribe_payload, build_sendtxbatch_msg,
    default_signer_library_filename, format_gate_client_order_id, hmac_sha512_hex,
    is_gate_post_only_reject, is_lighter_nonce_error, is_lighter_quota_error,
    parse_account_tx_outcome, resolve_signer_library_path, scale_price_from_e8, scale_size_from_e8,
    sha512_hex, sign_gate_rest, sign_gate_ws_login, sign_gate_ws_order, sign_gate_ws_subscribe,
    validate_gate_ws_response, validate_signer_binary_magic,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

// ============================================================================
// Gate.io HMAC-SHA512 Signing, Payload Schema, Redaction & Reconciliation Tests
// ============================================================================

#[test]
fn gate_hmac_sha512_signing_is_deterministic_and_matches_protocol_spec() {
    let secret = "test-gate-secret-key";
    let ts = 1_700_000_000u64;

    // 1. REST canonical: "{METHOD}\n{PATH}\n{QUERY}\n{sha512_hex(BODY)}\n{TIMESTAMP}"
    let body = "";
    let expected_rest = hmac_sha512_hex(
        secret,
        &format!(
            "GET\n/api/v4/futures/usdt/positions\ncontract=BTC_USDT\n{}\n{ts}",
            sha512_hex(body.as_bytes())
        ),
    );
    let actual_rest = sign_gate_rest(
        secret,
        "get",
        "/api/v4/futures/usdt/positions",
        "contract=BTC_USDT",
        body,
        ts,
    );
    assert_eq!(actual_rest, expected_rest);
    assert_eq!(actual_rest.len(), 128); // SHA-512 hex = 128 lowercase hex chars
    assert!(actual_rest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

    // 2. WS login canonical: "api\nfutures.login\n\n{ts}"
    let login_sig = sign_gate_ws_login(secret, ts);
    assert_eq!(login_sig, hmac_sha512_hex(secret, &format!("api\nfutures.login\n\n{ts}")));

    // 3. WS order batch canonical: "api\nfutures.order_batch_place\n{req_param_json}\n{ts}"
    let req_param = r#"[{"contract":"BTC_USDT","size":10,"price":"95000.5","tif":"poc","text":"t-42"}]"#;
    let order_sig = sign_gate_ws_order(secret, "futures.order_batch_place", req_param, ts);
    assert_eq!(
        order_sig,
        hmac_sha512_hex(
            secret,
            &format!("api\nfutures.order_batch_place\n{req_param}\n{ts}")
        )
    );

    // 4. WS private subscribe canonical: "channel=futures.usertrades&event=subscribe&time={ts}"
    let sub_sig = sign_gate_ws_subscribe(secret, "futures.usertrades", ts);
    assert_eq!(
        sub_sig,
        hmac_sha512_hex(secret, &format!("channel=futures.usertrades&event=subscribe&time={ts}"))
    );
}

#[test]
fn gate_typed_payload_schemas_and_credential_redaction() {
    let creds = GateCredentials::new(
        "MY_SECRET_KEY_123".to_string(),
        "SUPER_SECRET_456".to_string(),
        Some("999111".to_string()),
    )
    .unwrap();

    // Credentials Debug output must NEVER leak key or secret
    let dbg = format!("{creds:?}");
    assert!(!dbg.contains("MY_SECRET_KEY_123"));
    assert!(!dbg.contains("SUPER_SECRET_456"));
    assert!(dbg.contains("[REDACTED]"));

    let ts = 1_700_000_000u64;

    // Login payload omits `req_param`
    let login_json = build_gate_login_payload(&creds, "login-1".into(), ts).unwrap();
    assert!(!login_json.contains("req_param"));
    assert!(login_json.contains(r#""channel":"futures.login""#));
    assert!(login_json.contains(&sign_gate_ws_login("SUPER_SECRET_456", ts)));

    // Order batch payload embeds exact signed `req_param` array
    let param = GateOrderParam {
        contract: "BTC_USDT".to_string(),
        size: base_qty_to_gate_contracts(Qty::from_raw(SCALE / 100), Side::Bid, SCALE / 1000).unwrap(), // 0.01 / 0.001 = +10
        price: Price::from_raw(95_000 * SCALE + 50_000_000).to_string(),
        tif: "poc".to_string(),
        text: format_gate_client_order_id(ClientOrderId(42)).unwrap(),
        reduce_only: false,
    };
    assert_eq!(param.size, 10);
    assert_eq!(param.price, "95000.5");
    assert_eq!(param.text, "t-42");

    let order_json =
        build_gate_order_batch_payload(&creds, "submit-1".into(), &[param], ts).unwrap();
    assert!(order_json.contains(r#""channel":"futures.order_batch_place""#));
    assert!(order_json.contains(r#""req_param":[{"contract":"BTC_USDT","size":10,"price":"95000.5","tif":"poc","text":"t-42"}]"#));

    // Cancel IDs payload
    let cancel_json =
        build_gate_cancel_ids_payload(&creds, "cancel-1".into(), &["t-42".into()], ts).unwrap();
    assert!(cancel_json.contains(r#""channel":"futures.order_cancel_ids""#));
    assert!(cancel_json.contains(r#""req_param":["t-42"]"#));

    // Usertrades subscribe payload
    let sub_json = build_gate_usertrades_subscribe_payload(&creds, "999111", ts).unwrap();
    assert!(sub_json.contains(r#""channel":"futures.usertrades""#));
    assert!(sub_json.contains(r#""payload":["999111","!all"]"#));
    assert!(sub_json.contains(r#""method":"api_key""#));

    // Fail-closed WS response validation
    let ok_frame: GateWsIncomingFrame =
        serde_json::from_str(r#"{"header":{"status":"200"},"data":{"result":[]}}"#).unwrap();
    assert!(validate_gate_ws_response(&ok_frame).is_ok());

    let err_frame: GateWsIncomingFrame = serde_json::from_str(
        r#"{"header":{"status":"200"},"data":{"errs":{"label":"ORDER_POC_IMMEDIATE","message":"would cross"}}}"#,
    )
    .unwrap();
    assert!(validate_gate_ws_response(&err_frame).is_err());
    assert!(is_gate_post_only_reject(Some("ORDER_POC_IMMEDIATE")));
    assert!(is_gate_post_only_reject(Some("ORDER_POST_ONLY_FAILED")));
}

#[test]
fn gate_ws_envelopes_never_debug_print_api_key_or_signature() {
    use mm_execution::gate::{
        GateWsApiEnvelope, GateWsApiPayload, GateWsSubscribeAuth, GateWsSubscribeEnvelope,
    };

    let api = GateWsApiEnvelope {
        time: 1_700_000_000,
        channel: "futures.order_batch_place",
        event: "api",
        payload: GateWsApiPayload {
            req_id: "submit-7".to_string(),
            timestamp: "1700000000".to_string(),
            api_key: "LIVE_API_KEY_abc123",
            signature: "LIVE_SIGNATURE_def456".to_string(),
            req_param: None,
        },
    };
    let shown = format!("{api:?} {api:#?}");
    assert!(!shown.contains("LIVE_API_KEY_abc123"), "{shown}");
    assert!(!shown.contains("LIVE_SIGNATURE_def456"), "{shown}");
    // Non-secret fields stay visible so a logged envelope is still useful.
    assert!(shown.contains("submit-7") && shown.contains("futures.order_batch_place"), "{shown}");

    let sub = GateWsSubscribeEnvelope {
        time: 1_700_000_000,
        channel: "futures.usertrades",
        event: "subscribe",
        payload: ["999111".to_string(), "!all".to_string()],
        auth: GateWsSubscribeAuth {
            method: "api_key",
            key: "LIVE_API_KEY_abc123",
            sign: "LIVE_SIGN_ghi789".to_string(),
        },
    };
    let shown = format!("{sub:?} {sub:#?}");
    assert!(!shown.contains("LIVE_API_KEY_abc123"), "{shown}");
    assert!(!shown.contains("LIVE_SIGN_ghi789"), "{shown}");
    assert!(shown.contains("api_key") && shown.contains("999111"), "{shown}");
}

#[tokio::test]
async fn gate_rest_reconciliation_signs_headers_and_retries_transient_503() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let srv_attempts = Arc::clone(&attempts);

    let server = tokio::spawn(async move {
        // First request returns 503 (transient), second returns 200 positions, third returns 200 open orders.
        for _ in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
            let lower = req_text.to_ascii_lowercase();
            assert!(lower.contains("key: gate-key-1"));
            assert!(lower.contains("sign: "));
            assert!(lower.contains("timestamp: "));

            let cur = srv_attempts.fetch_add(1, Ordering::SeqCst);
            let resp = if cur == 0 {
                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\nbusy"
            } else if req_text.contains("/positions") {
                let body = r#"[{"contract":"BTC_USDT","size":15,"entry_price":"95000.5","mark_price":"95100.0","realised_pnl":"12.5","unrealised_pnl":"1.5"}]"#;
                let h = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(h.as_bytes()).await.unwrap();
                continue;
            } else {
                let body = r#"[{"id":777,"contract":"BTC_USDT","size":10,"left":10,"price":"94900","tif":"poc","text":"t-100","status":"open"}]"#;
                let h = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(h.as_bytes()).await.unwrap();
                continue;
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let cfg = GateConfig {
        rest_base_url: format!("http://{addr}"),
        retry_base_delay: Duration::from_millis(10),
        retry_max_delay: Duration::from_millis(25),
        ..GateConfig::default()
    };
    let creds = GateCredentials::new("gate-key-1".into(), "gate-sec-1".into(), None).unwrap();
    let gw = GateExecutionGateway::new(cfg, creds, SymbolRegistry::with_defaults(), MonotonicClock::new()).unwrap();

    let positions = gw.reconcile_positions(Some("BTC_USDT")).await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].contract, "BTC_USDT");
    assert_eq!(positions[0].size, 15);
    assert_eq!(attempts.load(Ordering::SeqCst), 2); // 1 transient 503 + 1 success

    let open_orders = gw.reconcile_open_orders(Some("BTC_USDT")).await.unwrap();
    assert_eq!(open_orders.len(), 1);
    assert_eq!(open_orders[0].id, 777);
    assert_eq!(open_orders[0].text, "t-100");

    server.await.unwrap();
}

// ============================================================================
// Lighter Nonce Manager, Token Bucket Quota Limiter, Signing & WS Tests
// ============================================================================

#[tokio::test]
async fn lighter_nonce_manager_enforces_serialization_commit_on_confirm_and_refresh() {
    let nm = NonceManager::new();

    // Uninitialized fails closed
    assert!(nm.acquire_batch(1).await.is_err());

    // Sync from remote REST nonce = 100
    nm.sync_from_remote(100);
    assert_eq!(nm.current(), Some(100));

    // Uncommitted drop MUST NOT burn nonces (no leaked gaps!)
    {
        let lease = nm.acquire_batch(3).await.unwrap();
        assert_eq!(lease.nonces(), &[100, 101, 102]);
        // dropped without commit
    }
    assert_eq!(nm.current(), Some(100));

    // Committed batch advances atomically
    {
        let lease = nm.acquire_batch(2).await.unwrap();
        assert_eq!(lease.nonces(), &[100, 101]);
        lease.commit();
    }
    assert_eq!(nm.current(), Some(102));

    // Marking dirty forces refresh before next acquisition
    nm.mark_needs_refresh();
    assert!(nm.needs_refresh());
    assert!(nm.acquire_batch(1).await.is_err());

    nm.sync_from_remote(105);
    assert!(!nm.needs_refresh());
    let lease = nm.acquire_batch(1).await.unwrap();
    assert_eq!(lease.nonces(), &[105]);
}

#[test]
fn lighter_sendtx_token_bucket_rate_limiter_enforces_burst_refill_and_quota_penalty() {
    let limiter = SendTxRateLimiter::new(4, 2).unwrap(); // burst 4, 2 tx/sec
    let t0 = 1_000_000_000u64;

    assert_eq!(limiter.available_tokens(t0), 4);
    assert!(limiter.try_acquire(2, t0).is_ok());
    assert!(limiter.try_acquire(2, t0).is_ok());

    // Bucket empty -> rejected with exact 500ms wait for 1 token at 2/s
    let wait_ns = limiter.try_acquire(1, t0).unwrap_err();
    assert_eq!(wait_ns, 500_000_000);

    // After 500ms, 1 token refilled -> succeeds
    assert!(limiter.try_acquire(1, t0 + 500_000_000).is_ok());
    assert!(limiter.try_acquire(1, t0 + 500_000_000).is_err());

    // Code 23000 penalty drains bucket and blocks for full cooldown
    limiter.penalize_quota(2_000_000_000, t0 + 1_000_000_000);
    assert_eq!(limiter.available_tokens(t0 + 2_000_000_000), 0);
    let rem_wait = limiter.try_acquire(1, t0 + 2_000_000_000).unwrap_err();
    assert_eq!(rem_wait, 1_000_000_000);

    // After cooldown + 500ms refill (at 2/s => 1 token), succeeds again
    assert!(limiter.try_acquire(1, t0 + 3_500_000_000).is_ok());
}

#[test]
fn lighter_scaling_sendtxbatch_schema_tx_outcome_and_native_binary_validation() {
    // Fixed-point scaling
    assert_eq!(
        scale_price_from_e8(Price::from_raw(95_000 * SCALE + 50_000_000), 2).unwrap(),
        9_500_050
    );
    assert_eq!(
        scale_size_from_e8(Qty::from_raw(SCALE / 100), 4).unwrap(),
        100
    );

    // jsonapi/sendtxbatch encodes tx_types & tx_infos as JSON strings inside `data`
    let txs = vec![
        SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CREATE_ORDER,
            tx_info: r#"{"sig":"aaa"}"#.into(),
            tx_hash: "0x111".into(),
        },
        SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CANCEL_ORDER,
            tx_info: r#"{"sig":"bbb"}"#.into(),
            tx_hash: "0x222".into(),
        },
    ];
    let batch = build_sendtxbatch_msg("txb-1".into(), &txs).unwrap();
    assert_eq!(batch.msg_type, "jsonapi/sendtxbatch");
    assert_eq!(batch.data.tx_types, "[14,15]");
    let parsed_infos: Vec<String> = serde_json::from_str(&batch.data.tx_infos).unwrap();
    assert_eq!(parsed_infos, vec![r#"{"sig":"aaa"}"#, r#"{"sig":"bbb"}"#]);

    // account_tx outcome parsing: confirmed vs app error
    let ok_tx = LighterAccountTx {
        hash: Some("0x111".into()),
        status: Some(2),
        executed_at: Some(1_700_000_001),
        event_info: Some(r#"{"mo":{"i":555,"u":42}}"#.into()),
    };
    assert_eq!(
        parse_account_tx_outcome(&ok_tx),
        LighterTxOutcome::Confirmed {
            tx_hash: "0x111".into(),
            exchange_order_index: Some(555),
            client_order_index: Some(42),
        }
    );

    let err_tx = LighterAccountTx {
        hash: Some("0x222".into()),
        status: Some(2),
        executed_at: Some(1_700_000_002),
        event_info: Some(r#"{"ae":"post only order rejected"}"#.into()),
    };
    assert!(matches!(
        parse_account_tx_outcome(&err_tx),
        LighterTxOutcome::AppError { .. }
    ));

    assert!(is_lighter_nonce_error("invalid nonce: expected 42"));
    assert!(is_lighter_nonce_error("nonce is not increasing"));
    assert!(is_lighter_quota_error(Some(LIGHTER_RATE_LIMIT_CODE), ""));
    assert!(is_lighter_quota_error(None, "Not enough volume quota"));

    // Auto-detected native library filename and magic validation against repo's libs/lighter/
    let filename = default_signer_library_filename().unwrap();
    assert!(filename.starts_with("signer-"));
    let libs_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("libs/lighter");
    let lib_path = resolve_signer_library_path(&libs_dir).unwrap();
    if lib_path.exists() {
        validate_signer_binary_magic(&lib_path).expect("shipped host signer binary must pass magic check");
    }
    // Missing library fails loudly
    assert!(validate_signer_binary_magic(Path::new("/nonexistent/signer.so")).is_err());
}

struct MockLighterSigner {
    calls: AtomicUsize,
}

#[async_trait]
impl LighterSigner for MockLighterSigner {
    async fn sign_create_order(
        &self,
        req: LighterCreateOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CREATE_ORDER,
            tx_info: format!("signed-order-nonce-{}", req.nonce),
            tx_hash: format!("0xhash{}", req.nonce),
        })
    }

    async fn sign_cancel_order(
        &self,
        req: LighterCancelOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CANCEL_ORDER,
            tx_info: format!("signed-cancel-nonce-{}", req.nonce),
            tx_hash: format!("0xcancel{}", req.nonce),
        })
    }

    async fn create_auth_token(&self, _deadline_unix_secs: i64) -> Result<String, GatewayError> {
        Ok("mock-auth-token".to_string())
    }
}

#[tokio::test]
async fn lighter_gateway_ws_submit_commits_nonces_and_enforces_sendtx_bucket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        // Send initial Lighter greeting frame
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();

        // Read 2 subscribe frames + 1 sendtxbatch frame
        let mut saw_batch = false;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("jsonapi/sendtxbatch") {
                saw_batch = true;
                assert!(txt.contains(r#""tx_types":"[14,14]""#));
                ws.send(Message::Text(r#"{"id":"txb-1","code":200}"#.into()))
                    .await
                    .unwrap();
                // Also send account_tx confirmation for first tx
                ws.send(Message::Text(
                    r#"{"type":"update/account_tx","txs":[{"hash":"0xhash10","status":2,"executed_at":1700000001,"event_info":"{\"mo\":{\"i\":888,\"u\":1}}"}]}"#.into(),
                ))
                .await
                .unwrap();
                break;
            }
        }
        assert!(saw_batch);
        tokio::time::sleep(Duration::from_millis(50)).await;
    });

    let cfg = LighterConfig {
        ws_url: format!("ws://{addr}"),
        account_index: 7,
        api_key_index: 1,
        sendtx_burst_capacity: 2,
        sendtx_refill_per_sec: 1,
        ..LighterConfig::default()
    };
    let signer = Arc::new(MockLighterSigner {
        calls: AtomicUsize::new(0),
    });
    let gw =
        LighterExecutionGateway::new(cfg, signer.clone(), None, MonotonicClock::new()).unwrap();
    let btc = SymbolId(0);
    gw.register_market(
        btc,
        LighterMarketMeta {
            market_index: 1,
            price_decimals: 2,
            size_decimals: 4,
        },
    );
    gw.nonce_manager().sync_from_remote(10);
    gw.connect().await.unwrap();

    let make_intent = |cid: u64| OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::Lighter,
        symbol: btc,
        side: Side::Bid,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(SCALE / 100),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 1,
    };

    // Batch of 2 consumes entire burst capacity (2) and advances nonce 10 -> 12
    let acks = gw.submit(&[make_intent(1), make_intent(2)]).await.unwrap();
    assert_eq!(acks.len(), 2);
    assert_eq!(gw.nonce_manager().current(), Some(12));
    assert_eq!(signer.calls.load(Ordering::SeqCst), 2);

    // Immediate next order MUST be blocked locally by sendtx token bucket BEFORE signing!
    let throttled = gw.submit(&[make_intent(3)]).await;
    assert!(matches!(throttled, Err(GatewayError::RateLimited(_))));
    assert_eq!(signer.calls.load(Ordering::SeqCst), 2);
    assert_eq!(gw.nonce_manager().current(), Some(12));

    // Wait briefly for account_tx confirmation report
    tokio::time::sleep(Duration::from_millis(30)).await;
    let reports = gw.poll_reports().await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].client_order_id, ClientOrderId(1));
    assert_eq!(reports[0].status, OrderStatus::New);
    assert_eq!(
        reports[0].exchange_order_id.as_ref().map(|e| e.0.as_str()),
        Some("888")
    );

    server.await.unwrap();
}

#[tokio::test]
async fn gate_gateway_ws_login_ignores_ack_and_deduplicates_client_order_ids() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let mut saw_subscribe = false;
        let mut submit_count = 0usize;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                // Extract req_id to echo back
                let req_id = extract_json_str_field(&txt, "req_id").unwrap();
                // Send intermediate ack frame first (must be ignored!)
                ws.send(Message::Text(
                    format!(r#"{{"request_id":"{req_id}","ack":true}}"#).into(),
                ))
                .await
                .unwrap();
                ws.send(Message::Text(
                    format!(
                        r#"{{"request_id":"{req_id}","header":{{"status":"200"}},"data":{{"result":{{"uid":"424242"}}}}}}"#
                    )
                    .into(),
                ))
                .await
                .unwrap();
            } else if txt.contains("futures.usertrades") {
                assert!(txt.contains("424242"));
                saw_subscribe = true;
            } else if txt.contains("futures.order_batch_place") {
                submit_count += 1;
                let req_id = extract_json_str_field(&txt, "req_id").unwrap();
                ws.send(Message::Text(
                    format!(
                        r#"{{"request_id":"{req_id}","header":{{"status":"200"}},"data":{{"result":[{{"id":9001,"text":"t-50","succeeded":true}}]}}}}"#
                    )
                    .into(),
                ))
                .await
                .unwrap();
                break;
            }
        }
        assert!(saw_subscribe);
        assert_eq!(submit_count, 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
    });

    let cfg = GateConfig {
        ws_url: format!("ws://{addr}"),
        ..GateConfig::default()
    };
    let creds = GateCredentials::new("k".into(), "s".into(), None).unwrap();
    let symbols = SymbolRegistry::with_defaults();
    let btc = symbols.get("BTC-USDT").unwrap();
    let gw = GateExecutionGateway::new(cfg, creds, symbols, MonotonicClock::new()).unwrap();
    gw.register_contract_meta(btc, SCALE / 1000); // 0.001 BTC per contract
    gw.connect().await.unwrap();

    let order = OrderIntent {
        client_order_id: ClientOrderId(50),
        venue: VenueId::GateFutures,
        symbol: btc,
        side: Side::Bid,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(SCALE / 100),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 1,
    };

    let acks = gw.submit(std::slice::from_ref(&order)).await.unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(
        acks[0].exchange_order_id.as_ref().map(|e| e.0.as_str()),
        Some("9001")
    );

    // Duplicate client_order_id must be rejected locally without resending to WS!
    let dup = gw.submit(&[order]).await;
    assert!(matches!(dup, Err(GatewayError::Rejected(_))));

    server.await.unwrap();
}

#[tokio::test]
async fn lighter_rest_nonce_and_position_reconciliation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let body = if req.contains("/api/v1/nextNonce") {
                r#"{"nonce":77}"#
            } else {
                assert!(req.to_ascii_lowercase().contains("authorization: mock-auth-token"));
                r#"{"accounts":[{"positions":[{"market_id":1,"symbol":"BTC","position":"0.25","sign":1,"avg_entry_price":"95000","unrealized_pnl":"10","realized_pnl":"5"}]}]}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let cfg = LighterConfig {
        rest_base_url: format!("http://{addr}"),
        account_index: 7,
        api_key_index: 1,
        ..LighterConfig::default()
    };
    let signer = Arc::new(MockLighterSigner {
        calls: AtomicUsize::new(0),
    });
    let gw = LighterExecutionGateway::new(cfg, signer, None, MonotonicClock::new()).unwrap();

    let nonce = gw.reconcile_nonce().await.unwrap();
    assert_eq!(nonce, 77);
    assert_eq!(gw.nonce_manager().current(), Some(77));

    let positions = gw.reconcile_positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].market_id, 1);
    assert_eq!(positions[0].position, "0.25");

    server.await.unwrap();
}

#[tokio::test]
async fn lighter_cancel_all_bypasses_depleted_rate_limiter_and_chunks_over_burst() {
    // REST server serves 25 active orders (exceeds burst_capacity=2 and chunk size=20) until the
    // cancels went out; afterwards the venue shows the market clear.
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let active_queries = Arc::new(AtomicUsize::new(0));
    let rest_server = tokio::spawn({
        let active_queries = Arc::clone(&active_queries);
        async move {
            loop {
                let Ok((mut sock, _)) = rest_listener.accept().await else {
                    return;
                };
                let active_queries = Arc::clone(&active_queries);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    loop {
                        let n = match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        assert!(req.contains("/api/v1/accountActiveOrders"));
                        let body = if active_queries.fetch_add(1, Ordering::SeqCst) == 0 {
                            let orders_json: Vec<String> = (1..=25)
                                .map(|i| {
                                    format!(
                                        r#"{{"order_index":{},"client_order_index":{},"market_index":1,"price":"95000","remaining_base_amount":"0.01","is_ask":false}}"#,
                                        1000 + i,
                                        i
                                    )
                                })
                                .collect();
                            format!(r#"{{"orders":[{}]}}"#, orders_json.join(","))
                        } else {
                            r#"{"orders":[]}"#.to_string()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });

    // WS server expects 2 chunked sendtxbatch frames: 20 cancels + 5 cancels = 25 total!
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();

        let mut chunk_sizes = Vec::new();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("jsonapi/sendtxbatch") {
                let batch_id = extract_json_str_field(&txt, "id").unwrap();
                let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                let tx_types_str = v["data"]["tx_types"].as_str().unwrap();
                let tx_types: Vec<u8> = serde_json::from_str(tx_types_str).unwrap();
                assert!(tx_types.iter().all(|&t| t == LIGHTER_TX_TYPE_CANCEL_ORDER));
                chunk_sizes.push(tx_types.len());
                ws.send(Message::Text(format!(r#"{{"id":"{batch_id}","code":200}}"#).into()))
                    .await
                    .unwrap();
                if chunk_sizes.len() == 2 {
                    break;
                }
            }
        }
        assert_eq!(chunk_sizes, vec![20, 5]);
        tokio::time::sleep(Duration::from_millis(20)).await;
    });

    let cfg = LighterConfig {
        rest_base_url: format!("http://{rest_addr}"),
        ws_url: format!("ws://{ws_addr}"),
        account_index: 7,
        api_key_index: 1,
        sendtx_burst_capacity: 2,
        sendtx_refill_per_sec: 1,
        ..LighterConfig::default()
    };
    let signer = Arc::new(MockLighterSigner {
        calls: AtomicUsize::new(0),
    });
    let clock = MonotonicClock::new();
    let gw = LighterExecutionGateway::new(cfg, signer.clone(), None, clock).unwrap();
    let btc = SymbolId(0);
    gw.register_market(
        btc,
        LighterMarketMeta {
            market_index: 1,
            price_decimals: 2,
            size_decimals: 4,
        },
    );
    gw.nonce_manager().sync_from_remote(50);
    gw.connect().await.unwrap();

    // Completely deplete AND penalize the rate limiter so normal submit/cancel would fail!
    let now = clock.now_mono_ns();
    assert!(gw.rate_limiter().try_acquire(2, now).is_ok());
    gw.rate_limiter().penalize_quota(5_000_000_000, now);
    assert!(gw.rate_limiter().try_acquire(1, now).is_err());

    // Emergency cancel_all MUST still succeed across all 25 active orders in 2 chunks (20 + 5)!
    gw.cancel_all(VenueId::Lighter, btc)
        .await
        .expect("emergency cancel_all must bypass SendTxRateLimiter");
    assert_eq!(signer.calls.load(Ordering::SeqCst), 25);
    assert_eq!(gw.nonce_manager().current(), Some(75));
    assert_eq!(
        active_queries.load(Ordering::SeqCst),
        2,
        "one listing before the cancels, one verification after"
    );

    rest_server.abort();
    ws_server.await.unwrap();
}

#[tokio::test]
async fn lighter_ws_timeout_marks_nonce_refresh_cleans_hashes_and_terminal_prunes_order_index() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Text(r#"{"type":"connected"}"#.into()))
            .await
            .unwrap();

        let mut batch_num = 0usize;
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("jsonapi/sendtxbatch") {
                batch_num += 1;
                let batch_id = extract_json_str_field(&txt, "id").unwrap();
                if batch_num == 1 {
                    // Confirm batch 1, send Confirmed (registers order_index), then AppError (terminal -> prunes!).
                    ws.send(Message::Text(format!(r#"{{"id":"{batch_id}","code":200}}"#).into()))
                        .await
                        .unwrap();
                    ws.send(Message::Text(
                        r#"{"type":"update/account_tx","txs":[{"hash":"0xhash10","status":2,"executed_at":1700000001,"event_info":"{\"mo\":{\"i\":999,\"u\":1}}"}]}"#.into(),
                    ))
                    .await
                    .unwrap();
                } else if batch_num == 2 {
                    // Confirm batch 2 and send AppError for cid=1 (reusing cid=1 to test pruning).
                    ws.send(Message::Text(format!(r#"{{"id":"{batch_id}","code":200}}"#).into()))
                        .await
                        .unwrap();
                    ws.send(Message::Text(
                        r#"{"type":"update/account_tx","txs":[{"hash":"0xhash11","status":2,"executed_at":1700000002,"event_info":"{\"ae\":\"post only rejected\"}"}]}"#.into(),
                    ))
                    .await
                    .unwrap();
                } else if batch_num == 3 {
                    // Intentionally NEVER reply to batch 3 so send_tx_batch_ws times out!
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    break;
                }
            }
        }
    });

    let cfg = LighterConfig {
        ws_url: format!("ws://{ws_addr}"),
        account_index: 7,
        api_key_index: 1,
        sendtx_burst_capacity: 10,
        sendtx_refill_per_sec: 10,
        ws_request_timeout: Duration::from_millis(80),
        ..LighterConfig::default()
    };
    let signer = Arc::new(MockLighterSigner {
        calls: AtomicUsize::new(0),
    });
    let gw = LighterExecutionGateway::new(cfg, signer, None, MonotonicClock::new()).unwrap();
    let btc = SymbolId(0);
    gw.register_market(
        btc,
        LighterMarketMeta {
            market_index: 1,
            price_decimals: 2,
            size_decimals: 4,
        },
    );
    gw.nonce_manager().sync_from_remote(10);
    gw.connect().await.unwrap();

    let make_intent = |cid: u64| OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::Lighter,
        symbol: btc,
        side: Side::Bid,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(SCALE / 100),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 1,
    };

    // Batch 1 confirmed -> order_index_by_cid tracks cid=1.
    gw.submit(&[make_intent(1)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(gw.tracked_order_index_count(), 1);
    assert_eq!(gw.pending_tx_hash_count(), 0);

    // Batch 2 gets terminal AppError -> push_report prunes cid=1 from order_index_by_cid!
    gw.submit(&[make_intent(1)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        gw.tracked_order_index_count(),
        0,
        "terminal execution report must prune order_index_by_cid"
    );

    // Re-sync nonce after batch 2's AppError so batch 3 genuinely reaches WS and times out.
    assert!(gw.nonce_manager().needs_refresh());
    gw.nonce_manager().sync_from_remote(12);
    assert!(!gw.nonce_manager().needs_refresh());

    // Batch 3 times out after enqueueing -> must mark nonce refresh AND clean pending_tx_hashes!
    let err = gw.submit(&[make_intent(2)]).await;
    assert!(
        matches!(err, Err(GatewayError::Timeout(_))),
        "expected Timeout on silent batch 3, got {err:?}"
    );
    assert!(
        gw.nonce_manager().needs_refresh(),
        "timeout after enqueueing to WS must mark nonce_manager needs_refresh"
    );
    assert_eq!(
        gw.pending_tx_hash_count(),
        0,
        "timeout must clean up pending_tx_hashes for the timed-out batch"
    );

    ws_server.await.unwrap();
}

#[tokio::test]
async fn gate_fail_closed_truncated_batch_intra_batch_dedup_and_missing_contract_meta() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            if txt.contains("futures.login") {
                let req_id = extract_json_str_field(&txt, "req_id").unwrap();
                ws.send(Message::Text(
                    format!(
                        r#"{{"request_id":"{req_id}","header":{{"status":"200"}},"data":{{"result":{{"uid":"424242"}}}}}}"#
                    )
                    .into(),
                ))
                .await
                .unwrap();
            } else if txt.contains("futures.usertrades") {
                // Push a usertrade for ETH_USDT which has NO registered contract_meta!
                ws.send(Message::Text(
                    r#"{"channel":"futures.usertrades","event":"update","result":[{"order_id":"555","text":"t-99","contract":"ETH_USDT","size":10,"price":"3000","fee":"0.1","create_time_ms":1700000000000}]}"#.into(),
                ))
                .await
                .unwrap();
            } else if txt.contains("futures.order_batch_place") {
                let req_id = extract_json_str_field(&txt, "req_id").unwrap();
                // Truncated response: 2 orders submitted, ONLY 1 result item returned!
                ws.send(Message::Text(
                    format!(
                        r#"{{"request_id":"{req_id}","header":{{"status":"200"}},"data":{{"result":[{{"id":9001,"text":"t-101","succeeded":true}}]}}}}"#
                    )
                    .into(),
                ))
                .await
                .unwrap();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    });

    let cfg = GateConfig {
        ws_url: format!("ws://{addr}"),
        ..GateConfig::default()
    };
    let creds = GateCredentials::new("k".into(), "s".into(), None).unwrap();
    let symbols = SymbolRegistry::with_defaults();
    let btc = symbols.get("BTC-USDT").unwrap();
    let gw = GateExecutionGateway::new(cfg, creds, symbols, MonotonicClock::new()).unwrap();
    // Register ONLY BTC-USDT (leave ETH-USDT missing!).
    gw.register_contract_meta(btc, SCALE / 1000);
    gw.connect().await.unwrap();

    // Wait briefly for the ETH_USDT usertrade frame to be processed.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        gw.missing_contract_meta_drops(),
        1,
        "missing contract_meta fill must increment drop counter instead of assuming 1.0"
    );
    assert!(
        gw.poll_reports().await.unwrap().is_empty(),
        "dropped fill with missing contract_meta must not emit a bogus ExecutionReport"
    );

    let make_order = |cid: u64| OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::GateFutures,
        symbol: btc,
        side: Side::Bid,
        price: Price::from_raw(95_000 * SCALE),
        qty: Qty::from_raw(SCALE / 100),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 1,
    };

    // 1. Intra-batch duplicate CIDs MUST be rejected atomically without poisoning submitted_cids!
    let dup_batch = gw.submit(&[make_order(101), make_order(101)]).await;
    assert!(matches!(dup_batch, Err(GatewayError::Rejected(_))));
    assert_eq!(gw.tracked_submitted_cid_count(), 0);

    // 2. Submit valid batch of 2 orders (101, 102) -> server returns truncated 1-item result.
    let acks = gw.submit(&[make_order(101), make_order(102)]).await.unwrap();
    assert_eq!(acks.len(), 2);
    assert_eq!(gw.tracked_submitted_cid_count(), 2);

    let reports = gw.poll_reports().await.unwrap();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].client_order_id, ClientOrderId(101));
    assert_eq!(reports[0].status, OrderStatus::New);
    assert_eq!(reports[1].client_order_id, ClientOrderId(102));
    assert_eq!(
        reports[1].status,
        OrderStatus::Rejected,
        "missing batch response element MUST fail closed as Rejected"
    );
    assert!(
        reports[1]
            .reject_reason
            .as_deref()
            .is_some_and(|r| r.contains("TRUNCATED_BATCH_RESPONSE"))
    );

    server.await.unwrap();
}

fn extract_json_str_field(json: &str, key: &str) -> Option<String> {
    let needle = format!(r#""{key}":""#);
    let start = json.find(&needle)? + needle.len();
    let end = json[start..].find('"')?;
    Some(json[start..start + end].to_string())
}
