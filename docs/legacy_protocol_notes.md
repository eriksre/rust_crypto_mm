# Legacy Execution Protocol Notes (Gate.io & Lighter)

> **Superseded.** The live gateways in `crates/execution/src/gate.rs` and `crates/execution/src/lighter.rs` (and their tests) are the source of truth for signing, endpoints and order lifecycle; current venue facts live in [`knowledge/venues.md`](../knowledge/venues.md) and wire formats in [`venue_ws_specs.md`](venue_ws_specs.md). Some details below are stale (for example Gate futures REST now goes to `fx-api.gateio.ws`, `M-021`). The file stays only because `crates/execution/src/lighter.rs` cites its Lighter `account_tx` section; do not add to it.

Extracted from the v1 monolith (`main` branch) before the v2 workspace overhaul so Wave 3 can cleanly rebuild private execution gateways against `crates/core::ExecutionGateway`.

---

## 1. Gate.io USDT Perpetual Futures (`GateFutures`)

### Endpoints
- **REST Base:** `https://api.gateio.ws`
  - Positions: `GET /api/v4/futures/{settle}/positions?contract={CONTRACT}` (e.g., `settle = "usdt"`, `contract = "BTC_USDT"`)
  - Contract metadata: `GET /api/v4/futures/{settle}/contracts/{contract}` (returns `quanto_multiplier` = contract size in base units)
- **WebSocket Base:** `wss://fx-ws.gateio.ws/v4/ws/{settle}` (e.g., `wss://fx-ws.gateio.ws/v4/ws/usdt`)

### Cryptographic Signing (`HMAC-SHA512`)
All signatures use lowercase hex digests:
- `sha512_hex(input)` = hex(SHA-512(input))
- `hmac_sha512_hex(secret, payload)` = hex(HMAC-SHA512(secret, payload))

#### REST Request Signing
Headers:
- `KEY`: API key
- `Timestamp`: Unix timestamp in seconds (string)
- `SIGN`: `hmac_sha512_hex(api_secret, "{METHOD}\n{PATH}\n{QUERY}\n{sha512_hex(BODY)}\n{TIMESTAMP}")`
- `Accept: application/json`, `Content-Type: application/json`

#### WS API Request Signing (`futures.login`, `futures.order_batch_place`, `futures.order_cancel_ids`)
- Canonical string: `"api\n{channel}\n{req_param_json_or_empty}\n{unix_ts_secs}"`
- Signature: `hmac_sha512_hex(api_secret, canonical)`
- Envelope:
```json
{
  "time": 1700000000,
  "channel": "futures.order_batch_place",
  "event": "api",
  "payload": {
    "req_id": "submit-1700000000000-1",
    "timestamp": "1700000000",
    "api_key": "<KEY>",
    "signature": "<HMAC_SHA512_HEX>",
    "req_param": [
      {
        "contract": "BTC_USDT",
        "size": 10,
        "price": "95000.5",
        "tif": "poc",
        "text": "t-client-order-id"
      }
    ]
  }
}
```
Notes:
- `futures.login`: omit `req_param` (`req_param_json = ""`). Response carries `uid` needed for private channel subscribe (or fallback env `GATE_UID`).
- `size`: signed integer number of contracts (`+N` for Bid, `-N` for Ask), converted from base qty via `round(qty / quanto_multiplier)`.
- `tif`: Gate strings (`"poc"` for post-only, `"gtc"`, `"ioc"`, `"fok"`).
- `text`: Gate requires custom client order IDs to start with `"t-"` (up to 28 bytes).
- `futures.order_cancel_ids`: `req_param` is a JSON array of client `text` strings (or exchange order IDs): `["t-cid-1", "t-cid-2"]`.
- Heartbeat: every ~25s send `{"time": <secs>, "channel": "futures.ping", "event": "ping"}`.
- Response checking: fail closed! Require `header.status == "200"` AND `data.errs == null`. Ignore intermediate frames with `"ack": true`. Post-only rejections arrive with `label` in `["ORDER_POC_IMMEDIATE", "ORDER_POST_ONLY_FAILED"]`.

#### WS Private Channel Subscribe (`futures.usertrades`)
- Canonical string: `"channel=futures.usertrades&event=subscribe&time={unix_ts_secs}"`
- Envelope:
```json
{
  "time": 1700000000,
  "channel": "futures.usertrades",
  "event": "subscribe",
  "payload": ["<UID>", "!all"],
  "auth": {
    "method": "api_key",
    "KEY": "<KEY>",
    "SIGN": "<HMAC_SHA512_HEX>"
  }
}
```

---

## 2. Lighter DEX (`Lighter`)

### Endpoints
- **REST Base:** `https://mainnet.zklighter.elliot.ai`
  - `GET /api/v1/orderBooks`, `GET /api/v1/orderBookDetails`
  - `GET /api/v1/nextNonce?account_index={acct}&api_key_index={ak}`
  - `GET /api/v1/accountActiveOrders?account_index={acct}&market_id={mid}` (header `authorization: <auth_token>`)
  - `GET /api/v1/accountInactiveOrders?account_index={acct}&market_id={mid}&limit={N}` (header `authorization: <auth_token>`)
  - `GET /api/v1/tx?by=hash&value={tx_hash}`
- **WebSocket:** `wss://mainnet.zklighter.elliot.ai/stream`
  - Wait for initial server greeting frame on connect (5s timeout) before subscribing.
  - Heartbeat: send `{"type":"ping"}` every ~20s; reply to server `{"type":"ping"}` with `{"type":"pong"}`.
  - Default `chain_id`: `304` (mainnet).

### Native Signer Shared Libraries (`libs/lighter/`)
Keep `libs/lighter/` intact:
- Linux x86_64: `libs/lighter/signer-amd64.so`
- Linux aarch64 (Graviton): `libs/lighter/signer-arm64.so`
- macOS arm64: `libs/lighter/signer-arm64.dylib`
(Built from `elliottech/lighter-go` releases.)

Run FFI calls on a **dedicated OS worker thread** behind an async command channel (`libloading::Library`) so cgo/FFI never blocks Tokio worker threads. Validate ELF/Mach-O magic bytes (`0xCFFAEDFE` / `0xFEEDFACF`) on non-macOS hosts to catch misconfigured `.dylib` paths early.

#### C FFI Return Structs
```rust
#[repr(C)]
struct SignerResp {
    str_ptr: *mut c_char,
    err: *mut c_char,
}

#[repr(C)]
struct SignedTxRespV1 {
    tx_type: u8,
    tx_info: *mut c_char,
    tx_hash: *mut c_char,
    message_to_sign: *mut c_char,
    err: *mut c_char,
}
```
All non-null `*mut c_char` returned by the shared library must be freed via `CString::from_raw` (or matching allocator note from `lighter-go`).

#### Exported Symbols (V1 ABI preferred; V0 legacy fallback)
- `CreateClient(base_url: *const c_char, api_key_hex: *const c_char, chain_id: c_int, api_key_idx: c_int, account_idx: c_longlong) -> *mut c_char` (null = OK)
- `CheckClient(api_key_idx: c_int, account_idx: c_longlong) -> *mut c_char` (null = OK; retry on 429 / code `23000` with exponential backoff)
- `SignCreateOrder` (V1):
  `(market_index: c_int, client_order_index: c_longlong, base_amount: c_longlong, price: c_int, is_ask: c_int, order_type: c_int, tif: c_int, reduce_only: c_int, trigger_price: c_int, order_expiry: c_longlong, nonce: c_longlong, api_key_idx: c_int, account_idx: c_longlong) -> SignedTxRespV1`
  - `order_type`: `0` = Limit
  - `tif`: `0` = IOC/FOK, `1` = GTC, `2` = PostOnly
  - `order_expiry`: `-1` (default 28d/no-expiry sentinel)
  - `price`: integer scaled by `10^price_decimals` (`u32`)
  - `base_amount`: integer scaled by `10^size_decimals` (`i64`)
  - `market_index`: `u8` (`market_id <= 255`)
- `SignCancelOrder` (V1):
  `(market_index: c_int, cancel_index: c_longlong, nonce: c_longlong, api_key_idx: c_int, account_idx: c_longlong) -> SignedTxRespV1`
- `CreateAuthToken` (V1):
  `(deadline_unix_secs: c_longlong, api_key_idx: c_int, account_idx: c_longlong) -> SignerResp` (use `now + 600s` deadline)
- Legacy V0 omits trailing `(api_key_idx, account_idx)` and requires `SwitchApiKey(api_key_idx)` beforehand.

### Lighter WS Private Subscriptions & Tx Batch Format
- **Tx Type Constants:**
  - `LIGHTER_TX_TYPE_CREATE_ORDER = 14`
  - `LIGHTER_TX_TYPE_CANCEL_ORDER = 15`
- **Private Subscribe:**
```json
{"type": "subscribe", "channel": "account_orders/{market_index}/{account_index}", "auth": "<token>"}
{"type": "subscribe", "channel": "account_tx/{account_index}", "auth": "<token>"}
```
- **Send Tx Batch (`jsonapi/sendtxbatch`):**
  Note that `tx_types` and `tx_infos` are **JSON-encoded strings** inside `data`!
```json
{
  "type": "jsonapi/sendtxbatch",
  "data": {
    "id": "txb-1",
    "tx_types": "[14,15]",
    "tx_infos": "[\"<signed_tx_info_1>\",\"<signed_tx_info_2>\"]"
  }
}
```
- **Confirmation & Nonce Discipline:**
  - Serialize nonce assignment with an async mutex; increment local nonce only on confirmed batch send, and refresh via `/api/v1/nextNonce` on `"invalid nonce"`, `"nonce is not increasing"`, or tx-level application failure (`event_info.ae` non-empty).
  - Track pending batches by both `req_id` and expected `tx_hash`. Confirm execution via `update/account_tx` (`status == 2 && executed_at > 0`) and extract confirmed exchange `order_index` (`i`) paired with `client_order_index` (`u`) from `event_info` (`to` / `mo` / root).
  - Rate limit / volume quota errors carry code `23000` (`"Not enough volume quota"` or `"Too Many Requests"`).
