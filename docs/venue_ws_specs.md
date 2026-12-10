# Public WebSocket Specifications & Live-Verified Schemas (20 Venues)

> **Verification metadata**
> - **Captured:** `2026-12-08T15:44Z–15:48Z` (`git HEAD`: `c86893e24ae07783c912bac0098810ac491fedf0`)
> - **Probe vantage:** Local macOS host in **Sydney, NSW, Australia** (egress `AS13335 Cloudflare`, NOT AWS).
> - **Reachability result:** **18 / 18 venues (19 endpoints) reachable live with real market-data frames** — **0 geo-blocks** from Australia on public WebSocket market data.
> - **Rule for Wave 2 Rust parsers:** Every sample frame below is a verbatim raw capture (truncated at ~300 chars where long). Never invent fields; fail loudly or count+warn on schema drift per `AGENTS.md`.

---

## 1. Summary Matrix (Quick Reference for Multi-Connection Racing & O(1) Dedup)

| # | Venue | Tier | Verified WS URL | Encoding | Keepalive | Symbol Format (BTC / ETH / SOL) | O(1) Dedup Key (Per Stream) | Timestamp Field & Unit | Local AU Status |
|---|---|---|---|---|---|---|---|---|---|
| 1 | **Binance Futures (USD-M)** | Leader | `wss://fstream.binance.com/public/stream` (BBO/Depth) & `/market/stream` (Trades/Mark) | Plain JSON | Server RFC6455 Ping (3m) -> Pong | `btcusdt` / `ethusdt` / `solusdt` (lowercase in URL) | BBO: `data.u` (u64); Depth: `data.u` (+`pu` chain); aggTrade: `data.a` (u64) | `T` (match), `E` (event) — **ms** | OK (split path!) |
| 2 | **Binance Spot** | Leader | `wss://stream.binance.com:9443/stream?streams=...` | Plain JSON | Server RFC6455 Ping (20s) -> Pong | `btcusdt` / `ethusdt` / `solusdt` | BBO: `data.u`; Depth5: `data.lastUpdateId`; Trade: `data.t` | Trade: `T`/`E` — **ms** (BBO/Depth5 have NO ts!) | OK |
| 3 | **Bybit Linear** | Leader | `wss://stream.bybit.com/v5/public/linear` | Plain JSON | Client `{"op":"ping"}` every 20s | `BTCUSDT` / `ETHUSDT` / `SOLUSDT` | OB: `(data.seq, data.u)`; Trade: `data[].seq` (or `i`); Ticker: `cs` | `cts` (engine), `ts` (push), Trade `T` — **ms** | OK |
| 4 | **OKX Swap** | Leader | `wss://ws.okx.com/ws/v5/public` (**port 443**; 8443 retiring!) | Plain JSON | Client text `"ping"` -> `"pong"` (<30s) | `BTC-USDT-SWAP` / `ETH-USDT-SWAP` / `SOL-USDT-SWAP` | BBO/Books: `data[0].seqId` (u64); Trade: `data[].seqId` / `tradeId` | `data[].ts` (string) — **ms** | OK |
| 5a | **Coinbase Exchange** | Leader | `wss://ws-feed.exchange.coinbase.com` | Plain JSON | RFC6455 Ping or `heartbeat` channel | `BTC-USD` / `ETH-USD` / `SOL-USD` | Ticker: `sequence` (u64); Match: `trade_id` (u64) + `sequence` | `time` — **ISO-8601 UTC (µs)** | OK |
| 5b | **Coinbase Advanced** | Leader | `wss://advanced-trade-ws.coinbase.com` | Plain JSON | Subscribe `heartbeats` channel | `BTC-USD` / `ETH-USD` / `SOL-USD` | Per-conn `sequence_num` (NOT cross-conn!); Trade: `trade_id` (str->u64) | `timestamp` (**ISO-8601 ns**); trade `time` (**ISO-8601 µs**) | OK |
| 6 | **Gate.io USDT Futures** | Tier-2 | `wss://fx-ws.gateio.ws/v4/ws/usdt` | Plain JSON | Client `futures.ping` JSON every 15s | `BTC_USDT` / `ETH_USDT` / `SOL_USDT` | BBO: `result.u`; Depth: `result.u` (`U`..`u`); Trade: `result[].id` | `result.t` / `time_ms` / `create_time_ms` — **ms** | OK |
| 7 | **MEXC Futures** | Tier-2 | `wss://contract.mexc.com/edge` | Plain JSON | Client `{"method":"ping"}` every 15–20s | `BTC_USDT` / `ETH_USDT` / `SOL_USDT` | Depth: `data.version` (`begin`..`end`); Deal: `data[].i` (str->u64); Ticker: `ts` | `data.cts` / `data[].t` / `ts` — **ms** | OK |
| 8 | **Bitget USDT Futures** | Tier-2 | `wss://ws.bitget.com/v2/ws/public` | Plain JSON | Client text `"ping"` -> `"pong"` (30s) | `BTCUSDT` / `ETHUSDT` / `SOLUSDT` (`USDT-FUTURES`) | Books1/5: `data[0].seq` (u64); Trade: `data[].tradeId` (str->u64) | `data[].ts` (str) / outer `ts` (u64) — **ms** | OK |
| 9 | **KuCoin Futures** | Tier-2 | Dynamic via `POST /api/v1/bullet-public` (`wss://ws-api-futures.kucoin.com/?token=...`) | Plain JSON | Client `{"id":"...","type":"ping"}` every `pingInterval` (18s) | `XBTUSDTM` / `ETHUSDTM` / `SOLUSDTM` | TickerV2: `data.sequence` (`sn`); Depth5: `data.sequence`; Exec: `data.sequence` / `tradeId` | `data.ts` — **ns** (19 digits!); Depth5 `timestamp` — **ms** | OK |
| 10 | **HTX Linear Swap** | Tier-2 | `wss://api.hbdm.com/linear-swap-ws` | **GZIP binary** | Server `{"ping":<ms>}` (gzipped) -> reply `{"pong":<ms>}` | `BTC-USDT` / `ETH-USDT` / `SOL-USDT` | BBO/Depth: `tick.mrid` (`version`, u64); Trade: `tick.data[].id` (u64) | `tick.ts` / outer `ts` — **ms** | OK |
| 11 | **Kraken Futures** | Tier-2 | `wss://futures.kraken.com/ws/v1` | Plain JSON | RFC6455 Ping / `{"event":"subscribe","feed":"heartbeat"}` | `PF_XBTUSD` / `PF_ETHUSD` / `PF_SOLUSD` | Book: `seq` (u64, contiguous per product); Trade: `seq` (u64) / `uid` | Book `timestamp`, Trade / `ticker` `time` — **ms** (`ticker_lite` has NO ts) | OK |
| 12 | **BingX Perp Swap** | Tier-2 | `wss://open-api-swap.bingx.com/swap-market` | **GZIP binary** | Server gzipped `"Ping"` (or `{"ping":...}`) -> reply `"Pong"` | `BTC-USDT` / `ETH-USDT` / `SOL-USDT` | BBO: `data.u` (u64); Trade: `data[].t` (str->u64); Depth5: `ts` (no seq!) | BBO `T`/`E`, Trade `T`, Depth5 `ts` — **ms** | OK |
| 13 | **Deribit** | Tier-2 | `wss://www.deribit.com/ws/api/v2` | Plain JSON | `public/set_heartbeat` + reply `public/test` on `test_request` | `BTC-PERPETUAL` / `ETH-PERPETUAL` / `SOL_USDC-PERPETUAL` | Book: `data.change_id` (u64); Trade: `data[].trade_seq` (u64); Quote: `data.timestamp` | `data.timestamp` — **ms** (RPC ack `usIn`/`usOut` — **µs**) | OK |
| 14 | **Hyperliquid** | DEX | `wss://api-ui.hyperliquid.xyz/ws` (+ `api.hyperliquid.xyz` raced) | Plain JSON | Client `{"method":"ping"}` -> `{"channel":"pong"}` (<60s) | `BTC` / `ETH` / `SOL` | Trade: `data[].tid` (u64); BBO/l2Book: `data.time` (u64, NO seq!) | `data.time` — **ms** | OK |
| 15 | **Lighter** | DEX | `wss://mainnet.zklighter.elliot.ai/stream` | Plain JSON | Server `{"type":"ping"}` -> `{"type":"pong"}` + RFC6455 Ping | Numeric `market_id` via REST (`ETH=0`, `BTC=1`, `SOL=2`) | OB: `offset` (u64); Trade: `trade_id` (u64); Stats: `market_id` + hash/ts | OB `last_updated_at` — **µs** (16 digits!) | OK |
| 16 | **dYdX v4** | DEX | `wss://indexer.dydx.trade/v4/ws` | Plain JSON | RFC6455 Ping/Pong (server ping ~30s) | `BTC-USD` / `ETH-USD` / `SOL-USD` | OB: NO cross-conn seq (`message_id` is per-conn!); Trade: `id` (hex str) | Trade `createdAt` — **ISO-8601 ms** (OB deltas have NO ts!) | OK |
| 17 | **Paradex** | DEX | `wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3` | **Hybrid: JSON-RPC ctrl + SBE binary data** | RFC6455 Ping/Pong | `BTC-USD-PERP` / `ETH-USD-PERP` / `SOL-USD-PERP` | SBE payload `seq_no` / `id` inside fixed binary block (8-byte SBE hdr) | SBE payload timestamp (**µs**); JSON-RPC `usIn`/`usOut` (**µs**) | OK (**SBE required!**) |
| 18 | **Backpack** | DEX/CEX | `wss://ws.backpack.exchange` | Plain JSON | Server RFC6455 Ping (60s) -> Pong | `BTC_USDC_PERP` / `ETH_USDC_PERP` / `SOL_USDC_PERP` | BBO/Depth: `data.u` (u64, Depth has `U`..`u`); Trade: `data.t` (u64) | `T` (engine), `E` (event) — **µs** (16 digits!) | OK |
| 19 | **Aevo** *(added 2026-12-09, §3.4)* | DEX | `wss://ws.aevo.xyz` | Plain JSON | Client `{"op":"ping"}`; idle sockets dropped after 15 min | `BTC-PERP` / `ETH-PERP` / `SOL-PERP` | BBO: none, `(timestamp, payload)` hash; Trade: base58 `trade_id` (no order) | `data.timestamp` / `created_timestamp` — **ns** (19-digit string) | OK |
| 20 | **Extended (x10)** *(added 2026-12-09, §3.4)* | DEX | `wss://api.starknet.extended.exchange/stream.extended.exchange/v1/<stream>/<market>` (stream in path, **User-Agent required**) | Plain JSON | Server RFC6455 Ping (15s) -> Pong (<10s) | `BTC-USD` / `ETH-USD` / `SOL-USD` | BBO: `seq` is **per-connection**, use `(ts, payload)` hash; Trade: `seq = 0`, `(T, payload)` hash with `trade_id = data[].i` (drop `seq 1` replay as Control) | `ts` / `T` — **ms** | OK |

---

## 2. Critical Live Discoveries (Read Before Coding Wave 2!)

1. **Binance USD-M Futures Split Stream Paths (`/public/stream` vs `/market/stream`):**
   - Live probe proved that `wss://fstream.binance.com/stream?streams=btcusdt@aggTrade` and `wss://fstream.binance.com/public/stream?streams=btcusdt@aggTrade` return `HTTP 101` and then **silently deliver zero frames**.
   - Orderbook & BBO (`@bookTicker`, `@depth5@100ms`, `@depth@100ms`) work on `wss://fstream.binance.com/public/stream?streams=...`.
   - Trade & MarkPrice (`@aggTrade`, `@markPrice@1s`) **MUST** connect to `wss://fstream.binance.com/market/stream?streams=...`.
   - **Action for Wave 2:** Split Binance Futures ingestion into two dedicated WS connections (or race pairs): one on `/public/stream` for book/BBO, one on `/market/stream` for aggTrade/markPrice.
2. **OKX Port 8443 Deprecation:**
   - Connecting to `wss://ws.okx.com:8443/ws/v5/public` returned:
     `{"event":"notice","msg":"WebSocket port 8443 will be retired soon. Please migrate to port 443.","code":"64010","connId":"b5945dda"}`
   - Verified `wss://ws.okx.com/ws/v5/public` (port 443) works cleanly with no notice and identical schemas. Migrate immediately.
3. **Paradex Mandates SBE Binary Encoding on `/v1`:**
   - Plain `wss://ws.api.prod.paradex.trade/v1` fails immediately with `HTTP 400 Bad Request`:
     `{"code":40301,"error":"this endpoint requires SBE binary encoding; append ?sbeSchemaId=1&sbeSchemaVersion=3 to the connection URL..."}`
   - Connecting with `?sbeSchemaId=1&sbeSchemaVersion=3` succeeds: subscription requests/acks are JSON-RPC 2.0 text frames, while market-data pushes are binary RFC6455 frames starting with an 8-byte little-endian SBE header `(blockLength=89, templateId=3, schemaId=1, version=3)`.
4. **Multi-Connection WS Racing & O(1) Deduplication Rules:**
   - **True exchange-wide monotonic sequence (safe for zero-allocation `last_seq: u64` cross-connection racing):** Binance Futures (`u`, `a`), Binance Spot (`u`, `lastUpdateId`, `t`), Bybit (`seq`, `cs`), OKX (`seqId`), Coinbase Exchange (`sequence`, `trade_id`), Gate.io (`u`, `id`), MEXC (`version`, `i`), Bitget (`seq`, `tradeId`), KuCoin (`sequence`, `sn`), HTX (`mrid`, `id`), Kraken Futures (`seq`), Deribit (`change_id`, `trade_seq`), Lighter (`offset`, `trade_id`), Backpack (`u`, `t`), BingX BBO/Trades (`u`, `t`).
   - **Per-connection sequence only or timestamp-only (DO NOT dedup across connections using `sequence_num`/`message_id`!):**
     - Coinbase Advanced `sequence_num` starts at `0` per connection -> dedup trades by `trade_id`, BBO/L2 by `(timestamp_ns, bbo_hash)` or prefer Coinbase Exchange `sequence`.
     - dYdX v4 `message_id` starts at `0` per connection -> dedup trades by `id`, OB cannot race cleanly without snapshot-hash/version reconciliation.
     - Hyperliquid `bbo` & `l2Book` have NO sequence number -> dedup across connections by `(time_ms, bid_px, bid_sz, ask_px, ask_sz)` (note: `trades` has global `tid`).
     - BingX `depth5@100ms` has NO sequence number -> dedup by `ts` (ms) + level fingerprint.

---

## 3. Per-Venue Verified Protocol Specs & Raw Captured Frames

### 3.1 Leaders

#### 1. Binance Futures (USD-M)
- **URLs (LIVE):**
  - BBO & Depth: `wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/btcusdt@depth5@100ms`
  - Trades & MarkPrice: `wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@markPrice@1s`
- **Subscription:** URL query string (or JSON `{"method":"SUBSCRIBE","params":[...],"id":1}`).
- **Keepalive:** Server sends RFC6455 Ping every ~3 min; must reply with RFC6455 Pong with identical payload within 10 min (24h max connection lifetime -> schedule graceful reconnect at 23h).
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** Lowercase concatenated (`btcusdt`, `ethusdt`, `solusdt`) in stream names; uppercase `BTCUSDT` in payload `s`.
- **Dedup & Timestamps:** `bookTicker` -> `data.u` (`u64`); `depth5@100ms` / `depth@100ms` -> `data.u` (`pu` links to previous `u`); `aggTrade` -> `data.a` (`u64`). `T` = matching engine ms, `E` = event push ms.
- **Captured Raw Frames:**
  ```json
  {"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":12381782280885,"s":"BTCUSDT","ps":"BTCUSDT","b":"46592.00","B":"0.008","a":"46592.40","A":"1.393","T":1796744680073,"E":1796744680074,"st":1}}
  ```
  ```json
  {"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1796744870227,"a":3611305061,"s":"BTCUSDT","p":"46688.70","q":"0.001","nq":"0.001","f":8481619961,"l":8481619961,"T":1796744870125,"m":true,"st":1}}
  ```
  ```json
  {"stream":"btcusdt@depth5@100ms","data":{"e":"depthUpdate","E":1796744761587,"T":1796744761586,"s":"BTCUSDT","ps":"BTCUSDT","U":12381796650352,"u":12381796674673,"pu":12381796650091,"b":[["46661.20","3.730"],["46661.10","0.004"],...],"a":[...]}}
  ```
  ```json
  {"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1796744871000,"s":"BTCUSDT","p":"46688.70000000","ap":"46688.70000000","P":"46694.01864809","i":"46695.82304348","r":"-0.00004575","T":1796745600000,"st":1}}
  ```

#### 2. Binance Spot
- **URL (LIVE):** `wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@trade/btcusdt@depth5@100ms` (port `443` also supported).
- **Subscription:** Combined URL query string or JSON `SUBSCRIBE`.
- **Keepalive:** Server RFC6455 Ping every 20s; Pong required within 60s. 24h max lifetime.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `btcusdt` / `ethusdt` / `solusdt`.
- **Dedup & Timestamps:** `bookTicker` -> `data.u` (**no exchange timestamp!** Stamp local monotonic clock on recv); `trade` -> `data.t` (`T`/`E` in **ms**); `depth5@100ms` -> `data.lastUpdateId` (**no timestamp!**).
- **Captured Raw Frames:**
  ```json
  {"stream":"btcusdt@bookTicker","data":{"u":104902797093,"s":"BTCUSDT","b":"46614.53000000","B":"0.73767000","a":"46614.54000000","A":"0.69926000"}}
  ```
  ```json
  {"stream":"btcusdt@trade","data":{"e":"trade","E":1796744761500,"s":"BTCUSDT","t":6998454291,"p":"46682.16000000","q":"0.00172000","T":1796744761499,"m":true,"M":true}}
  ```
  ```json
  {"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":104902934492,"bids":[["46682.16000000","0.66836000"],["46681.67000000","0.00024000"],...],"asks":[["46682.17000000","0.36175000"],...]}}
  ```

#### 3. Bybit Linear (USDT Perp)
- **URL (LIVE):** `wss://stream.bybit.com/v5/public/linear`; `wss://stream.bytick.com/v5/public/linear` carries the identical feed via a separate CloudFront distribution (raced on odd connections, `M-015`).
- **Subscription:** `{"op":"subscribe","args":["orderbook.1.BTCUSDT","publicTrade.BTCUSDT","tickers.BTCUSDT"]}`
- **Keepalive:** Client MUST send `{"op":"ping"}` every 20s; server responds `{"op":"pong",...}`.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTCUSDT` / `ETHUSDT` / `SOLUSDT`.
- **Dedup & Timestamps:** Orderbook -> `data.seq` (cross-sequence across books/trades) and `data.u` (resets to 1 on server restart -> handle `u == 1` as resnapshot). Trades -> `data[].seq` (u64). Tickers -> `cs` (cross sequence, u64). Timestamps: `cts` = matching engine ms, `ts` = system push ms, Trade `T` = ms.
- **Captured Raw Frames:**
  ```json
  {"topic":"orderbook.1.BTCUSDT","ts":1796744680246,"type":"snapshot","data":{"s":"BTCUSDT","b":[["46589.5","2.236"]],"a":[["46589.6","0.241"]],"u":61860861,"seq":866168356915},"cts":1796744680244}
  ```
  ```json
  {"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1796744761687,"data":[{"T":1796744761685,"s":"BTCUSDT","S":"Sell","v":"0.051","p":"46664.80","L":"PlusTick","i":"b0158953-c6fc-57ab-9ac7-9f0ee1e47c9a","BT":false,"RPI":false,"seq":866169765643}]}
  ```
  ```json
  {"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","bid1Price":"46589.30","bid1Size":"3.000","ask1Price":"46589.40","ask1Size":"0.089"},"cs":866168341276,"ts":1796744679559}
  ```

#### 4. OKX Swap
- **URL (LIVE):** `wss://ws.okx.com/ws/v5/public` (**use port 443**; port `8443` emits retirement notice `code: 64010`).
- **Subscription:** `{"op":"subscribe","args":[{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},{"channel":"trades","instId":"BTC-USDT-SWAP"},{"channel":"books5","instId":"BTC-USDT-SWAP"}]}`
- **Keepalive:** Client sends plain text `"ping"` if idle <30s; server replies plain text `"pong"`.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC-USDT-SWAP` / `ETH-USDT-SWAP` / `SOL-USDT-SWAP` (note: contract sizes are in contracts, e.g., BTC-USDT-SWAP = 0.01 BTC/contract — verify `ctVal` via REST `/api/v5/public/instruments?instType=SWAP`).
- **Dedup & Timestamps:** `bbo-tbt`, `books5`, `trades` all share monotonic `seqId` (`u64`); `trades` also provides string `tradeId`. `ts` is a string in **ms**.
- **Captured Raw Frames:**
  ```json
  {"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["46667.1","518.98","0","23"]],"bids":[["46667","340.96","0","12"]],"ts":"1796744761805","seqId":363475406089}]}
  ```
  ```json
  {"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","tradeId":"3251779172","px":"46599.9","sz":"25.53","side":"sell","ts":"1796744680117","count":"4","source":"0","seqId":363474715366}]}
  ```
  ```json
  {"arg":{"channel":"books5","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["46667.1","518.98","0","23"],["46667.2","0.02","0","2"],...],"bids":[["46667","340.96","0","12"],...],"ts":"1796744761805","seqId":363475406089}]}
  ```

#### 5a. Coinbase Exchange Spot (Recommended for Racing)
- **URL (LIVE):** `wss://ws-feed.exchange.coinbase.com`
- **Subscription:** `{"type":"subscribe","product_ids":["BTC-USD"],"channels":["ticker","matches"]}` (also supports `level2_batch` / `heartbeat`).
- **Keepalive:** RFC6455 Ping/Pong or subscribe to `"heartbeat"` channel.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC-USD` / `ETH-USD` / `SOL-USD`.
- **Dedup & Timestamps:** Exchange-wide `sequence` (`u64`) on both `ticker` and `match`/`last_match`, plus `trade_id` (`u64`) on matches. `time` is ISO-8601 UTC with microsecond precision (`2026-12-08T15:44:40.811900Z`). Note: `ticker` fires on every match (includes updated `best_bid`/`best_ask`).
- **Captured Raw Frames:**
  ```json
  {"type":"ticker","sequence":141463540194,"product_id":"BTC-USD","price":"46576.15","open_24h":"47605.8","volume_24h":"21472.97878123","low_24h":"46450","high_24h":"48279.12","volume_30d":"579321.59268215","best_bid":"46575.14","best_bid_size":"0.07274753","best_ask":"46576.15","best_ask_size":"0.00000001","side":"buy",...}
  ```
  ```json
  {"type":"match","trade_id":1176264117,"maker_order_id":"021600d9-6708-423c-88f8-326c633af0e5","taker_order_id":"a262beeb-a98e-493d-8eb2-f10cb44b1b2c","side":"buy","size":"0.00015995","price":"46576.08","product_id":"BTC-USD","sequence":141463540522,"time":"2026-12-08T15:44:40.811900Z"}
  ```

#### 5b. Coinbase Advanced Trade Spot
- **URL (LIVE):** `wss://advanced-trade-ws.coinbase.com`
- **Subscription:** Separate message per channel: `{"type":"subscribe","product_ids":["BTC-USD"],"channel":"ticker"}` (`market_trades`, `level2`, `heartbeats`).
- **Keepalive:** Subscribe to `"channel":"heartbeats"` to prevent idle disconnect (~60–90s).
- **Compression:** Plain UTF-8 JSON.
- **Dedup & Timestamps:** **Warning:** `sequence_num` is per-connection (starts at `0`), NOT global! Use `trade_id` (string->u64) for trade dedup; for BBO/L2 racing prefer `ws-feed.exchange.coinbase.com`. Outer `timestamp` is ISO-8601 **ns** (`2026-12-08T15:44:40.923485666Z`); trade `time` is ISO-8601 **µs**.
- **Captured Raw Frames:**
  ```json
  {"channel":"ticker","timestamp":"2026-12-08T15:44:40.716202572Z","sequence_num":0,"events":[{"type":"snapshot","tickers":[{"type":"ticker","product_id":"BTC-USD","price":"46575.15","volume_24_h":"22173.26307196",...}]}]}
  ```
  ```json
  {"channel":"market_trades","timestamp":"2026-12-08T15:44:40.923485666Z","sequence_num":4,"events":[{"type":"update","trades":[{"product_id":"BTC-USD","trade_id":"1176264121","price":"46575.54","size":"0.15998446","time":"2026-12-08T15:44:40.875044Z","side":"BUY"},...]}]}
  ```

---

### 3.2 Tier-2 / Long-Tail CEX Perpetuals

#### 6. Gate.io USDT Futures
- **URL (LIVE):** `wss://fx-ws.gateio.ws/v4/ws/usdt`
- **Subscription:**
  - `{"time":<epoch_s>,"channel":"futures.book_ticker","event":"subscribe","payload":["BTC_USDT"]}`
  - `{"time":<epoch_s>,"channel":"futures.trades","event":"subscribe","payload":["BTC_USDT"]}`
  - `{"time":<epoch_s>,"channel":"futures.order_book_update","event":"subscribe","payload":["BTC_USDT","100ms","20"]}`
- **Keepalive:** Client sends `{"time":<epoch_s>,"channel":"futures.ping"}` every 15s; server responds `channel: "futures.pong"`. Also expect occasional abrupt TCP resets without close handshake (known Gate quirk in `docs/next_prompt.md` — use dual-connection racing!).
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC_USDT` / `ETH_USDT` / `SOL_USDT`. Note: sizes (`B`, `A`, `size`, `s`) are integer **contracts** (can be negative on `futures.trades` for sell-aggressor trades!).
- **Dedup & Timestamps:** `book_ticker` -> `result.u` (`u64`); `order_book_update` -> `result.u` (`U`..`u` range); `trades` -> `result[].id` (`u64`). Timestamps: `result.t`, `time_ms`, `create_time_ms` — all **ms**.
- **Captured Raw Frames:**
  ```json
  {"time":1796744680,"time_ms":1796744680204,"channel":"futures.book_ticker","event":"update","result":{"t":1796744680197,"u":139110277629,"s":"BTC_USDT","b":"46587.4","B":4140,"a":"46587.5","A":630}}
  ```
  ```json
  {"time":1796744801,"time_ms":1796744801212,"channel":"futures.trades","event":"update","result":[{"id":929843811,"size":1,"create_time":1796744801,"create_time_ms":1796744801211,"price":"46606.3","contract":"BTC_USDT"}]}
  ```
  ```json
  {"time":1796744680,"time_ms":1796744680226,"channel":"futures.order_book_update","event":"update","result":{"t":1796744680224,"U":139110276927,"u":139110277864,"s":"BTC_USDT","a":[{"p":"46587.5","s":630},{"p":"46587.6","s":1},...],...}}
  ```

#### 7. MEXC Futures
- **URL (LIVE):** `wss://contract.mexc.com/edge`
- **Subscription:**
  - `{"method":"sub.ticker","param":{"symbol":"BTC_USDT"}}`
  - `{"method":"sub.deal","param":{"symbol":"BTC_USDT"}}`
  - `{"method":"sub.depth","param":{"symbol":"BTC_USDT"}}` (incremental; `sub.depth.full` with `limit` gives top-N snapshots)
- **Keepalive:** Client MUST send `{"method":"ping"}` every 15–20s (disconnects after 60s without ping); server replies `{"channel":"pong","data":<ts>}`.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC_USDT` / `ETH_USDT` / `SOL_USDT`. Note: prices/volumes are JSON **numbers** (not strings), and `asks`/`bids` tuples are `[price, contract_vol, order_count]`. In `push.deal`, `T: 1` = buy, `T: 2` = sell.
- **Dedup & Timestamps:** `push.depth` -> `data.version` (`begin`..`end` u64); `push.deal` -> `data[].i` (string->u64); `push.ticker` -> `ts` (no explicit seq). Timestamps: `cts`, `t`, `ts` — **ms**.
- **Captured Raw Frames:**
  ```json
  {"symbol":"BTC_USDT","data":{"cts":1796744680064,"asks":[[46686.2,5,1],[46689.4,0,0]],"bids":[[46503.2,1966799,2],[46270.6,0,0],[46594.2,49538,3]],"end":44691681071,"begin":44691681067,"version":44691681071},"channel":"push.depth","ts":1796744680073}
  ```
  ```json
  {"symbol":"BTC_USDT","data":[{"p":46596.4,"v":49,"T":1,"O":3,"M":2,"t":1796744680075,"i":"17332579246","cts":"1796744680075"}],"channel":"push.deal","ts":1796744680075}
  ```
  ```json
  {"symbol":"BTC_USDT","data":{"symbol":"BTC_USDT","lastPrice":46689.5,"riseFallRate":-0.0189,"fairPrice":46687.5,"indexPrice":46704.4,"volume24":827842640,"amount24":3926857665.89659,"maxBidPrice":51374.8,...},"channel":"push.ticker","ts":1796744870256}
  ```

#### 8. Bitget USDT Futures
- **URL (LIVE):** `wss://ws.bitget.com/v2/ws/public`
- **Subscription:** `{"op":"subscribe","args":[{"instType":"USDT-FUTURES","channel":"books1","instId":"BTCUSDT"},{"instType":"USDT-FUTURES","channel":"trade","instId":"BTCUSDT"},{"instType":"USDT-FUTURES","channel":"books5","instId":"BTCUSDT"}]}`
- **Keepalive:** Client sends plain text `"ping"` every 30s; server replies `"pong"` (drops after 2 min without ping).
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTCUSDT` / `ETHUSDT` / `SOLUSDT` with `"instType":"USDT-FUTURES"`.
- **Dedup & Timestamps:** `books1` / `books5` -> `data[0].seq` (`u64`); `trade` -> `data[].tradeId` (string->u64). `ts` (string inside `data[]`, integer at root) — **ms**. Note: `books1` pushes full `"action":"snapshot"` every tick (~15–30ms).
- **Captured Raw Frames:**
  ```json
  {"action":"snapshot","arg":{"instType":"USDT-FUTURES","channel":"books1","instId":"BTCUSDT"},"data":[{"asks":[["46593.1","0.2233"]],"bids":[["46593","1.3484"]],"ts":"1796744680404","seq":1378542648655,"pseq":0}],"ts":1796744680404}
  ```
  ```json
  {"action":"update","arg":{"instType":"USDT-FUTURES","channel":"trade","instId":"BTCUSDT"},"data":[{"ts":"1796744801274","price":"46607.5","size":"0.0002","side":"buy","tradeId":"1514222934966419456"}],"ts":1796744801274}
  ```

#### 9. KuCoin Futures
- **Bootstrap REST (LIVE):** `POST https://api-futures.kucoin.com/api/v1/bullet-public` (empty body) -> returns:
  `{"instanceServers":[{"endpoint":"wss://ws-api-futures.kucoin.com/","encrypt":true,"protocol":"websocket","pingInterval":18000,"pingTimeout":10000}],"token":"<dynamic>"}`
- **WS URL:** `<endpoint>?token=<token>&connectId=<unique_id>` (wait for `{"id":"...","type":"welcome"}` before subscribing).
- **Subscription:**
  - `{"id":"1","type":"subscribe","topic":"/contractMarket/tickerV2:XBTUSDTM","response":true}`
  - `{"id":"2","type":"subscribe","topic":"/contractMarket/execution:XBTUSDTM","response":true}`
  - `{"id":"3","type":"subscribe","topic":"/contractMarket/level2Depth5:XBTUSDTM","response":true}`
- **Keepalive:** Client MUST send `{"id":"<id>","type":"ping"}` every `pingInterval` (18s; server timeout 10s).
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `XBTUSDTM` (**NOT** `BTCUSDTM`!) / `ETHUSDTM` / `SOLUSDTM`.
- **Dedup & Timestamps:** Monotonic `data.sequence` (also top-level `sn` on tickerV2/execution) (`u64`). **CRITICAL UNIT MIX:** `data.ts` is **nanoseconds** (19 digits, e.g. `1796744680327000000`), whereas `level2Depth5` also has `data.timestamp` & `sn` in **ms**!
- **Captured Raw Frames:**
  ```json
  {"topic":"/contractMarket/tickerV2:XBTUSDTM","type":"message","subject":"tickerV2","sn":1751309938487,"data":{"symbol":"XBTUSDTM","sequence":1751309938487,"bestBidSize":92,"bestBidPrice":"46588.7","bestAskPrice":"46588.8","bestAskSize":159,"ts":1796744680327000000}}
  ```
  ```json
  {"topic":"/contractMarket/execution:XBTUSDTM","type":"message","subject":"match","sn":1960773733300,"data":{"symbol":"XBTUSDTM","sequence":1960773733300,"side":"buy","size":1,"price":"46607.6","takerOrderId":"519806803215695878","makerOrderId":"519806798316896256","tradeId":"1960773733300","ts":1796744801433000000}}
  ```
  ```json
  {"topic":"/contractMarket/level2Depth5:XBTUSDTM","type":"message","subject":"level2","sn":1796744680370,"data":{"sequence":1751309938509,"asks":[["46588.8",159],["46592",1],...],"bids":[["46588.7",92],["46583.2",20],...],"timestamp":1796744680370,"ts":1796744680370000000}}
  ```

#### 10. HTX Linear Swap (formerly Huobi)
- **URL (LIVE):** `wss://api.hbdm.com/linear-swap-ws`
- **Subscription:**
  - `{"sub":"market.BTC-USDT.bbo","id":"id1"}`
  - `{"sub":"market.BTC-USDT.trade.detail","id":"id2"}`
  - `{"sub":"market.BTC-USDT.depth.step0","id":"id3"}`
- **Keepalive:** Server pushes **GZIP-compressed** `{"ping":1796744685000}` every ~5s; client MUST reply plain JSON `{"pong":1796744685000}` immediately or connection drops.
- **Compression:** **ALL server frames (including acks and pings) are RFC6455 Binary frames (opcode 0x2) compressed with GZIP (`0x1f 0x8b`).** Client sends plain text JSON.
- **Symbols:** `BTC-USDT` / `ETH-USDT` / `SOL-USDT` (uppercase in topic). Prices/sizes are JSON numbers (`amount` = contracts, `quantity` = base coin).
- **Dedup & Timestamps:** `bbo` & `depth.step0` -> `tick.mrid` (`tick.version`, `u64`); `trade.detail` -> `tick.data[].id` (`u64`). Timestamps `tick.ts` & outer `ts` — **ms**.
- **Captured Raw Frames (post-gzip decompress):**
  ```json
  {"ch":"market.BTC-USDT.bbo","ts":1796744680244,"tick":{"mrid":100137180501023,"id":1796744680,"bid":[46589.7,1288],"ask":[46589.8,2630],"ts":1796744680241,"version":100137180501023,"ch":"market.BTC-USDT.bbo"}}
  ```
  ```json
  {"ch":"market.BTC-USDT.trade.detail","ts":1796744680092,"tick":{"id":100137180500609,"ts":1796744680090,"data":[{"amount":52,"quantity":0.052,"trade_turnover":2422.6696,"ts":1796744680090,"id":1001371805006090000,"price":46589.8,"direction":"sell","is_rpi_trade":false}]}}
  ```
  ```json
  {"ch":"market.BTC-USDT.depth.step0","ts":1796744680211,"tick":{"mrid":100137180500974,"id":1796744680,"bids":[[46589.7,239],[46588.3,113],...],"asks":[...]}}
  ```

#### 11. Kraken Futures
- **URL (LIVE):** `wss://futures.kraken.com/ws/v1`
- **Subscription (adapter):** sized BBO `ticker` + `trade` only. The full-depth `book` feed is not subscribed: from Tokyo it was 34–38% of all recorded ticks for a London venue whose BBO `ticker` already carries (`M-013`). `ticker_lite` has no sizes and is rejected as a parse error.
  - `{"event":"subscribe","feed":"trade","product_ids":["PF_XBTUSD"]}`
  - `{"event":"subscribe","feed":"ticker","product_ids":["PF_XBTUSD"]}`
- **Keepalive:** RFC6455 Ping/Pong + optional `{"event":"subscribe","feed":"heartbeat"}` (1s server heartbeats).
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `PF_XBTUSD` (**NOT** `PF_BTCUSD`!) / `PF_ETHUSD` / `PF_SOLUSD` (linear multi-collateral perps; `PI_XBTUSD` is inverse).
- **Dedup & Timestamps:** `book` & `book_snapshot` -> monotonic `seq` (`u64`, contiguous per product: 279,428 / 279,428 deltas in a Tokyo recording, so the racer announces skips as `SequenceGap`), `timestamp` (**ms**). `ticker` -> sized BBO with `time` (**ms**), no `seq`. `trade` & `trade_snapshot` -> `seq` (`u64`) + `uid` (UUID), `time` (**ms**). `ticker_lite` has **no** `seq` or `timestamp`. Note: initial `book_snapshot` is large (~88 KB for BTC); subsequent `book` deltas are tiny single-level frames (`~125 B`).
- **Captured Raw Frames:**
  ```json
  {"feed":"book","product_id":"PF_XBTUSD","side":"sell","seq":875562132,"price":46602.0,"qty":0.4912,"timestamp":1796744680785}
  ```
  ```json
  {"feed":"trade_snapshot","product_id":"PF_XBTUSD","trades":[{"product_id":"PF_XBTUSD","feed":"trade","uid":"c53b35f1-806b-4d95-b30f-bed4da059d3e","side":"buy","type":"fill","time":1796744679704,"qty":0.0322,"price":46585.0,"seq":2215713},...]}
  ```
  ```json
  {"premium":0.0,"product_id":"PF_XBTUSD","feed":"ticker_lite","bid":46584.0,"ask":46589.0,"change":-2.06,"volume":9183.7573,"tag":"perpetual","pair":"XBT:USD","dtm":0,"maturityTime":0,"volumeQuote":435954235.8892}
  ```

#### 12. BingX Perpetual Swap
- **URL (LIVE):** `wss://open-api-swap.bingx.com/swap-market`
- **Subscription:**
  - `{"id":"b1","reqType":"sub","dataType":"BTC-USDT@bookTicker"}`
  - `{"id":"t1","reqType":"sub","dataType":"BTC-USDT@trade"}`
  - `{"id":"d1","reqType":"sub","dataType":"BTC-USDT@depth5@100ms"}`
- **Keepalive:** Server sends **GZIP-compressed** `"Ping"` (or JSON `{"ping":"<id>","time":"..."}`) every ~5s; client MUST reply plain text `"Pong"` (or `{"pong":"<id>","time":"..."}`).
- **Compression:** **ALL server frames (acks, data, pings) are RFC6455 Binary frames compressed with GZIP (`0x1f 0x8b`).**
- **Symbols:** `BTC-USDT` / `ETH-USDT` / `SOL-USDT`.
- **Dedup & Timestamps:** `bookTicker` -> `data.u` (`u64`), `T` (match ms) / `E` (push ms); `trade` -> `data[].t` (string->u64), `T` (**ms**); `depth5@100ms` -> NO sequence field, use `ts` (**ms**).
- **Captured Raw Frames (post-gzip decompress):**
  ```json
  {"code":0,"dataType":"BTC-USDT@bookTicker","data":{"e":"bookTicker","u":308878206,"E":1796744801392,"T":1796744801317,"s":"BTC-USDT","b":"46605.1","B":"11.7762","a":"46605.2","A":"29.7401"}}
  ```
  ```json
  {"code":0,"dataType":"BTC-USDT@trade","data":[{"t":"776759968","q":"0.0002","p":"46593.4","T":1796744680343,"m":true,"s":"BTC-USDT"}]}
  ```
  ```json
  {"code":0,"dataType":"BTC-USDT@depth5@100ms","ts":1796744680344,"data":{"bids":[["46593.4","18.6461"],["46593.1","0.0505"],...],"asks":[["46593.5","6.9321"],["46594.0","0.7028"],...]}}
  ```

#### 13. Deribit
- **URL (LIVE):** `wss://www.deribit.com/ws/api/v2`
- **Subscription (JSON-RPC 2.0):**
  `{"jsonrpc":"2.0","id":1,"method":"public/subscribe","params":{"channels":["quote.BTC-PERPETUAL","trades.BTC-PERPETUAL.100ms","book.BTC-PERPETUAL.100ms"]}}` (use `.raw` instead of `.100ms` when authenticated for lowest latency).
- **Keepalive:** Call `{"jsonrpc":"2.0","id":99,"method":"public/set_heartbeat","params":{"interval":30}}`; respond to server `{"method":"heartbeat","params":{"type":"test_request"}}` with `{"jsonrpc":"2.0","id":100,"method":"public/test","params":{}}`.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC-PERPETUAL` / `ETH-PERPETUAL` (inverse USD) or `BTC_USDC-PERPETUAL` / `ETH_USDC-PERPETUAL` / `SOL_USDC-PERPETUAL` (linear USDC). Note: `amount` on `BTC-PERPETUAL` is USD notional (multiples of $10).
- **Dedup & Timestamps:** `book` -> `data.change_id` (`u64`, with `prev_change_id` on `change` deltas); `trades` -> `data[].trade_seq` (`u64`); `quote` -> `data.timestamp` (**ms**, no explicit seq). All market timestamps are **ms** (RPC ack `usIn`/`usOut` are **µs**).
- **Captured Raw Frames:**
  ```json
  {"jsonrpc":"2.0","method":"subscription","params":{"channel":"quote.BTC-PERPETUAL","data":{"timestamp":1796744680632,"instrument_name":"BTC-PERPETUAL","best_ask_price":46579.5,"best_bid_price":46575.5,"best_ask_amount":32080.0,"best_bid_amount":2370.0}}}
  ```
  ```json
  {"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744680576,"price":46572.5,"direction":"buy","index_price":46571.7,"instrument_name":"BTC-PERPETUAL","trade_seq":336578817,"amount":200.0,"mark_price":46566.79,"tick_direction":2,"starbase_match_id":256083568680251392,...}]}}
  ```
  ```json
  {"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.100ms","data":{"timestamp":1796744680814,"type":"change","change_id":186498643807,"instrument_name":"BTC-PERPETUAL","bids":[["new",46575.5,2370.0],["change",46572.0,12430.0],...],...}}}
  ```

---

### 3.3 DEX Perpetuals / Low-Fee Venues

#### 14. Hyperliquid
- **URL (LIVE):** `wss://api-ui.hyperliquid.xyz/ws`; `wss://api.hyperliquid.xyz/ws` serves the same streams on a separate CloudFront distribution (raced on odd connections). `api-ui` won 70.1% of contested Tokyo ticks against `api`; `api2.hyperliquid.xyz` is not raced (Tokyo WS pings spiked to 209 ms, `research/cex/wave2_adversarial_verify.md` §2C).
- **Subscription:**
  - `{"method":"subscribe","subscription":{"type":"bbo","coin":"BTC"}}`
  - `{"method":"subscribe","subscription":{"type":"trades","coin":"BTC"}}`
  - `{"method":"subscribe","subscription":{"type":"l2Book","coin":"BTC"}}`
- **Keepalive:** Client MUST send `{"method":"ping"}` every <50s (server drops idle connections at 60s); replies `{"channel":"pong"}`.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** Bare ticker `BTC` / `ETH` / `SOL` (all USDC-settled perps). Note: in `trades`, `side: "A"` = Ask/Sell aggressor, `"B"` = Bid/Buy aggressor.
- **Dedup & Timestamps:** `trades` -> `data[].tid` (`u64`); `bbo` & `l2Book` have **NO sequence number** — dedup across racing connections using `(data.time, bbo_levels_hash)`. `time` is **ms**. Note: `bbo` array is `[best_bid, best_ask]` (either element can be `null` if one-sided).
- **Captured Raw Frames:**
  ```json
  {"channel":"bbo","data":{"coin":"BTC","time":1796744761429,"bbo":[{"px":"46668.0","sz":"18.39156","n":81},{"px":"46669.0","sz":"0.73936","n":4}]}}
  ```
  ```json
  {"channel":"trades","data":[{"coin":"BTC","side":"A","px":"46588.0","sz":"0.01","time":1796744670502,"hash":"0x1bd6941f...","tid":527499684057770,"users":["0xf048...","0xc887..."]}]}
  ```
  ```json
  {"channel":"l2Book","data":{"coin":"BTC","time":1796744679639,"levels":[[{"px":"46598.0","sz":"7.90586","n":30},{"px":"46597.0","sz":"3.44284","n":6},...],[...]]}}
  ```

#### 15. Lighter (zkLighter)
- **URL (LIVE):** `wss://mainnet.zklighter.elliot.ai/stream`
- **Bootstrap REST (LIVE):** `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBooks` -> maps symbol to integer `market_id`. Live verified on `2026-12-08`: **`ETH = 0`, `BTC = 1`, `SOL = 2`**.
- **Subscription:**
  - `{"type":"subscribe","channel":"order_book/1"}`
  - `{"type":"subscribe","channel":"trade/1"}`
  - `{"type":"subscribe","channel":"market_stats/1"}`
  *(Note: request uses `/` slash `"order_book/1"`, server responses use `:` colon `"order_book:1"`!)*
- **Keepalive:** Server sends JSON `{"type":"ping"}` -> reply `{"type":"pong"}` (plus RFC6455 Pong).
- **Compression:** Plain UTF-8 JSON. Note: initial `order_book:1` (~148 KB) and `trade:1` (~105 KB) snapshots are large — size WS frame buffer >= 1 MB!
- **Dedup & Timestamps:** `order_book` -> `offset` (`u64`); `trade` -> `trade_id` (`u64`). **CRITICAL UNIT:** `order_book` `last_updated_at` is **microseconds** (16 digits, e.g. `1796744680202010`)!
- **Captured Raw Frames:**
  ```json
  {"channel":"order_book:1","last_updated_at":1796744680251478,"offset":4717288,"order_book":{"code":0,"asks":[{"price":"46600.6","size":"0.24148"},{"price":"46600.8","size":"0.00074"},...],"bids":[...]}}
  ```
  ```json
  {"channel":"market_stats:1","market_stats":{"symbol":"BTC","market_id":1,"index_price":"46604.2","mark_price":"46593.9","mid_price":"46600.6","best_ask_price":"46600.6","best_bid_price":"46600.5","open_interest":"96095483.476659",...}}
  ```
  ```json
  {"channel":"trade:1","liquidation_trades":[{"trade_id":43040021293,"trade_id_str":"43040021293","tx_hash":"00000026a9bd...","type":"liquidation","market_id":1,"market_symbol":"BTC","market_kind":"perps","size":"0.07195","price":"46507.4",...}]}
  ```

#### 16. dYdX v4 (Indexer)
- **URL (LIVE):** `wss://indexer.dydx.trade/v4/ws`
- **Subscription:**
  - `{"type":"subscribe","channel":"v4_orderbook","id":"BTC-USD"}`
  - `{"type":"subscribe","channel":"v4_trades","id":"BTC-USD"}`
  - `{"type":"subscribe","channel":"v4_markets"}`
- **Keepalive:** Server RFC6455 Ping (~30s) -> Pong.
- **Compression:** Plain UTF-8 JSON. Note: initial `v4_markets` (~166 KB) and `v4_trades` (~164 KB) snapshots are large. Cloudflare's Tokyo POP rejects upgrades that do not offer RFC 7692 `permessage-deflate` with `426 Upgrade Required` (Sydney does not); the adapter offers it and messages arrive deflate-compressed (`M-015`).
- **Symbols:** `BTC-USD` / `ETH-USD` / `SOL-USD`.
- **Dedup & Timestamps:** **Warning:** `message_id` is per-connection (starts at `0`) and `v4_orderbook` `channel_data` deltas carry **NO timestamp and NO global sequence**! Snapshot uses object arrays `{"price":"...","size":"..."}`, while deltas use 2-element string arrays `["46492","0"]`! `v4_trades` has global `id` (hex string) and `createdAt` (ISO-8601 **ms**) + `createdAtHeight` (block height).
- **Captured Raw Frames:**
  ```json
  {"type":"subscribed","connection_id":"2122cb81-...","message_id":1,"channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[{"price":"46550","size":"4.2028"},{"price":"46548","size":"4.2028"},...],"asks":[...]}}
  ```
  ```json
  {"type":"channel_data","connection_id":"2122cb81-...","message_id":4,"id":"BTC-USD","channel":"v4_orderbook","version":"1.0.0","contents":{"bids":[["46492","0"]]}}
  ```
  ```json
  {"type":"subscribed","connection_id":"2122cb81-...","message_id":2,"channel":"v4_trades","id":"BTC-USD","contents":{"trades":[{"id":"06fb09fd0000000200000002","side":"SELL","size":"0.0001","price":"46550","type":"LIMIT","createdAt":"2026-12-08T15:42:47.649Z","createdAtHeight":"117115389"},...]}}
  ```

#### 17. Paradex (SBE Binary Mandatory!)
- **URL (LIVE):** `wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3`
  - **Reject proof (without query params):** `HTTP 400 Bad Request`: `{"code":40301,"error":"this endpoint requires SBE binary encoding; append ?sbeSchemaId=1&sbeSchemaVersion=3 to the connection URL. See https://docs.paradex.trade/ws/general-information/binary-encoding"}`
- **Subscription (JSON-RPC 2.0 text frames):**
  - `{"jsonrpc":"2.0","method":"subscribe","params":{"channel":"bbo.BTC-USD-PERP"},"id":1}`
  - `{"jsonrpc":"2.0","method":"subscribe","params":{"channel":"trades.BTC-USD-PERP"},"id":2}`
  - `{"jsonrpc":"2.0","method":"subscribe","params":{"channel":"order_book.BTC-USD-PERP.interactive@15@100ms"},"id":3}`
- **Keepalive:** RFC6455 Ping/Pong.
- **Compression / Encoding:** **Hybrid.** Control/ack frames are UTF-8 JSON-RPC 2.0 text; market-data frames are **uncompressed SBE (Simple Binary Encoding) little-endian binary frames** (opcode `0x2`). Wave 2 must fetch/embed Paradex's official SBE schema XML (`schemaId=1, version=3`) from `docs.paradex.trade` to generate zero-copy fixed-offset Rust decoders (`blockLength=89, templateId=3` observed for `order_book`!).
- **Symbols:** `BTC-USD-PERP` / `ETH-USD-PERP` / `SOL-USD-PERP`.
- **Captured Raw Frames:**
  ```json
  {"jsonrpc":"2.0","id":1,"result":{"channel":"bbo.BTC-USD-PERP"},"usIn":1796744761543123,"usDiff":90,"usOut":1796744761543213}
  ```
  ```text
  [RFC6455 BINARY SBE len=1126] hdr(blockLength=89, templateId=3, schemaId=1, version=3)
  hex[0..40]: 5900030001000300c829423d216206007a0538cf0100000000000000000000008000000000000000
  ```

#### 18. Backpack Exchange
- **URL (LIVE):** `wss://ws.backpack.exchange`
- **Subscription:** `{"method":"SUBSCRIBE","params":["bookTicker.BTC_USDC_PERP","trade.BTC_USDC_PERP","depth.BTC_USDC_PERP"]}` (no subscribe ack frame emitted — market data begins immediately!).
- **Keepalive:** Server RFC6455 Ping every 60s -> Pong within 120s.
- **Compression:** Plain UTF-8 JSON.
- **Symbols:** `BTC_USDC_PERP` / `ETH_USDC_PERP` / `SOL_USDC_PERP` (Spot is `BTC_USDC`).
- **Dedup & Timestamps:** `bookTicker` -> `data.u` (`u64`); `depth` -> `data.u` (`U`..`u` contiguous chain); `trade` -> `data.t` (`u64`). **CRITICAL UNIT:** `T` (engine) and `E` (event) are **microseconds** (16 digits, e.g., `1796744761692431`)!
- **Captured Raw Frames:**
  ```json
  {"data":{"A":"0.00002","B":"2.23842","E":1796744761692431,"T":1796744761692023,"a":"46623.5","b":"46623.4","e":"bookTicker","s":"BTC_USDC_PERP","u":8760604131},"stream":"bookTicker.BTC_USDC_PERP"}
  ```
  ```json
  {"data":{"E":1796744831850797,"T":1796744831843000,"a":"86275091348","b":"86275091197","e":"trade","m":true,"p":"1413.51","q":"0.0991","s":"ETH_USDC_PERP","t":60420864},"stream":"trade.ETH_USDC_PERP"}
  ```
  ```json
  {"data":{"E":1796744680233173,"T":1796744680233011,"U":8760559696,"a":[["46562.2","0.00000"]],"b":[],"e":"depth","s":"BTC_USDC_PERP","u":8760559696},"stream":"depth.BTC_USDC_PERP"}
  ```

### 3.4 Tokyo Same-AZ Perp DEXs (captured 2026-12-09 UTC)

Captured `2026-12-09T14:26Z–14:45Z` UTC (2026-12-10 AEDT) from the Sydney macOS host with a read-only
Node 26 WebSocket probe (`~/Documents/rust_crypto_mm_probes/ws_schema_2026-12-10/`). Frames below are verbatim; the
test fixtures in `crates/ingest/tests/fixtures/{aevo,extended}/` are the same raw frames. All three hosts resolve to AWS
`ap-northeast-1` (`M-012`, `M-014`).

#### 19. Aevo
- **URL (LIVE):** `wss://ws.aevo.xyz` (EKS ELB `k8s-reflecto-...ap-northeast-1.elb.amazonaws.com`).
- **Subscription:** `{"op":"subscribe","data":["book-ticker:BTC-PERP","trades:BTC-PERP"]}`. **Send one message per symbol:**
  if any channel in a batch is unknown the whole batch is rejected with
  `{"error":"CHANNEL_NOT_FOUND","data":[...]}` and none of it streams.
- **Channels that exist:** `book-ticker:<INST>` (top of book on every change, ~6/s on BTC), `trades:<INST>`,
  `orderbook-100ms:<INST>` (snapshot then level updates), `ticker-500ms:<INST>`. **Unthrottled `orderbook:` and `ticker:`
  return `CHANNEL_NOT_FOUND`.** `book-ticker:BTC:PERPETUAL` (asset form) also works.
- **Symbols:** `<BASE>-PERP`, USDC-quoted (`GET https://api.aevo.xyz/markets?instrument_type=PERPETUAL`, 102 perps incl.
  RWA/FX names like `NVDA-PERP`, `USDJPY-PERP`).
- **Keepalive:** none from the server. Docs: connections time out after **15 min without a client operation**; send
  `{"op":"ping"}` (adapter: every 30 s). Reply: `{"data":{"name":"...","success":true,"timestamp":"<ns>"}}` (echoes `"id"`
  if one was sent).
- **Timestamps:** **nanoseconds as 19-digit decimal strings** (`timestamp`, `created_timestamp`, `last_updated`,
  `write_ts`).
- **Dedup:** no sequence numbers. Two live sockets delivered the same `book-ticker` update with an identical `timestamp`
  and payload (193/193 shared updates) → hash dedup on `(timestamp, payload)` is exact. Each socket's first frame is a
  snapshot stamped at its own subscribe time.
- **Trade side:** `side` is the **taker** side: 15/15 live prints executed at the prior touch on that side
  (`buy` at the ask, `sell` at the bid). `trade_id` is an opaque base58 string (the docs' `0x…` hash is outdated).
- **Captured Raw Frames:**
  ```json
  {"data":["book-ticker:BTC-PERP","trades:BTC-PERP"]}
  ```
  ```json
  {"channel":"book-ticker:BTC-PERP","data":{"timestamp":"1796826646147052249","tickers":[{"instrument_id":"3396","instrument_name":"BTC-PERP","instrument_type":"PERPETUAL","bid":{"price":"49718.7","amount":"0.15"},"ask":{"price":"50401","amount":"0.005"}}]}}
  ```
  ```json
  {"channel":"book-ticker:ETH-PERP","data":{"timestamp":"1796826473208371000","tickers":[{"instrument_id":"1","instrument_name":"ETH-PERP","instrument_type":"PERPETUAL","bid":{"price":"1476.77","amount":"1.67"},"ask":{"price":"1477.28","amount":"1.61"}}]},"write_ts":"1796826473208661360"}
  ```
  ```json
  {"channel":"trades:BTC-PERP","data":{"trade_id":"FTzxCUj8QHsz8fBTuPn9UzrAshepSzkUoYgzt2dqJu9h","instrument_id":"3396","instrument_name":"BTC-PERP","instrument_type":"PERPETUAL","side":"buy","price":"49563.7","amount":"0.027","created_timestamp":"1796826475151685489"}}
  ```
  ```json
  {"channel":"orderbook-100ms:BTC-PERP","data":{"type":"update","instrument_id":"3396","instrument_name":"BTC-PERP","instrument_type":"PERPETUAL","bids":[["49560.4","0"]],"asks":[],"last_updated":"1796826473292494873"}}
  ```
  ```json
  {"error":"CHANNEL_NOT_FOUND","data":["book-ticker:NOPE-PERP","trades:NOPE-PERP"]}
  ```

#### 20. Extended (ex-x10, Starknet)
- **URL (LIVE):** `wss://api.starknet.extended.exchange/stream.extended.exchange/v1/` + stream path. **No subscribe
  message**: the path selects the stream (`orderbooks/{market}[?depth=1]`, `publicTrades/{market}`,
  `prices/mark/{market}`, `funding/{market}`; omitting `{market}` streams all markets).
- **User-Agent required:** the AWS ALB answers `HTTP 403 Forbidden` (`Server: awselb/2.0`) to an upgrade without a
  `User-Agent` and `101 Switching Protocols` with one. `crates/ingest/src/ws.rs` sends `mm-ingest/<version>` on every
  handshake; with the header removed the live suite got 0 Extended events.
- **Unknown market:** upgrade succeeds, then **no frames and no error** (5 s probe on `NOPE-USD`).
- **Symbols:** `<BASE>-USD` (422 markets on `GET /api/v1/info/markets`, needs a `User-Agent` too).
- **Keepalive:** server RFC6455 Ping every 15 s, Pong expected within 10 s (docs; handled by `racer.rs`).
- **`?depth=1`:** a full one-level `SNAPSHOT` (`"d":"1"`) every change, ~10 ms cadence (2,402 frames in 90 s on BTC).
  Top-level `ts` is **epoch ms**.
- **`seq` is per connection:** two concurrent sockets carried the same `ts` and payload as `seq` 35 and `seq` 1. It
  cannot dedup racing sockets; `(ts, payload)` can (30/30 shared frames identical, no `ts` repeated within a socket).
- **Full book (no `depth`):** `SNAPSHOT` (`"d":"f"`, ~100+ levels) then `DELTA` frames where `q` is the **size change**
  (negative = removal) and `c` the absolute size. Not used by the adapter.
- **Trades:** `S` is the **taker** side (401/410 live prints hit that side's prevailing touch; the other 9 swept several
  levels). `T` is match time in **ms**; `i` is a snowflake id that increases per market but jumps by ~2^22 per ms, so the
  adapter keeps it as `trade_id` (part of the dedup hash) and emits `seq = 0`; as a sequence it would count every print
  as a gap. **Every (re)connect first replays the last 50 trades** as one frame with per-connection `seq` 1 (`ts` up to
  minutes after the newest `T`); the adapter returns it as a control frame and emits nothing from it.
  `tT` ∈ `TRADE` | `LIQUIDATION` | `DELEVERAGE` (ADL, off-book; skipped by the adapter).
- **Captured Raw Frames:**
  ```json
  {"type":"SNAPSHOT","data":{"t":"SNAPSHOT","m":"BTC-USD","b":[{"q":"1.34868","p":"49578"}],"a":[{"q":"0.05321","p":"49579"}],"d":"1"},"ts":1796826496641,"seq":35}
  ```
  ```json
  {"type":"SNAPSHOT","data":{"t":"SNAPSHOT","m":"BTC-USD","b":[{"q":"1.34868","p":"49578"}],"a":[{"q":"0.05321","p":"49579"}],"d":"1"},"ts":1796826496641,"seq":1}
  ```
  ```json
  {"data":[{"i":2130671054501187585,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49533","q":"0.00010"},{"i":2130671054501187586,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49532","q":"0.00010"},{"i":2130671054501187587,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49528","q":"0.00014"}],"ts":1796826540011,"seq":2}
  ```
  ```json
  {"type":"DELTA","data":{"t":"DELTA","m":"SOL-USD","b":[{"q":"93.0","p":"61.837","c":"93.0"},{"q":"-0.1","p":"61.826","c":"404.05"},{"q":"-93.0","p":"61.817","c":"4040.17"}],"a":[{"q":"3.60","p":"61.856","c":"7.20"},{"q":"3.60","p":"61.857","c":"505.42"},{"q":"-93.0","p":"61.872","c":"0.10"},{"q":"93.0","p":"61.875","c":"93.0"}],"d":"f"},"ts":1796826474940,"seq":2}
  ```

#### Ethereal → Meridian (NOT wired)
- **Ethereal is gone (`R-008`):** `ws.ethereal.trade`, `ws2.ethereal.trade` and `api.ethereal.trade` return
  `HTTP 503 Service Temporarily Unavailable` (`awselb/2.0`) on every path tried, including `/v1/stream` and Socket.IO
  `/socket.io/?EIO=4`; `docs.ethereal.trade` fails TLS. The `ethereal.trade` site's links point to Meridian.
- **Successor, schema verified live but no adapter:** `wss://ws.meridian.xyz/v1/stream` (AWS `ap-northeast-1`), native
  JSON, symbols `BTCUSD`/`ETHUSD`/`SOLUSD` (13 products on `GET https://api.meridian.xyz/v1/product`, 0 / 0.5 bps
  maker/taker). Subscribe `{"event":"subscribe","data":{"type":"L2Book"|"Ticker"|"TradeFill","symbol":"BTCUSD"}}` → `{"ok":true}`
  (`{"ok":false,"code":"UNKNOWN_PRODUCT"}` for bad symbols). Timestamps **ms**. No BBO stream: `L2Book` sends a 100-level
  snapshot then absolute-size level updates every ~200–300 ms linked by `pt` (previous `t`); `Ticker` (bid/ask/mark/OI)
  arrives ~1/s. `TradeFill.sd` is the taker side (0 = buy). Docs: connections close after 239 min.
  ```json
  {"e":"L2Book","t":1796826830575,"data":{"s":"BTCUSD","t":1796826830528,"pt":1796826830088,"a":[["49748","0"]],"b":[["49737","0.17946"],["49735","0"]]}}
  ```
  ```json
  {"e":"Ticker","t":1796826831142,"data":{"s":"BTCUSD","t":1796826830990,"bidPx":"49702","askPx":"49762","bidAmt":"0.45215","askAmt":"0.04522","markPx":"49756.86015151","markPx24h":"47524.11004701","vol24h":"10.8353","oi":"3.81558","fr1h":"0.000011415"}}
  ```
  ```json
  {"e":"TradeFill","t":1796826876110,"data":{"s":"ETHUSD","t":1796826876091,"d":[{"id":"01a25b3a-48c0-72bb-b5fd-2fb73538c9ae","px":"1491.1","sz":"0.898","sd":0,"sids":["01a108d8-3af3-777e-bcb7-87dbd07bcaf2","01a06b74-185a-765c-8593-c1e044cf79e0"]}]}}
  ```

### 3.5 Opt-in derivatives reference streams (`--funding`, `--liquidations`)

Off by default so BBO/trade recordings keep their size; `mm ingest` / `mm record` turn them on per
run (`ExtraStreams` in `crates/ingest/src/adapter.rs`). Wire schemas and live rates: Squad 4
(`research/cex/squad4_external_feeds_signal_stacking.md`, `research/cex/raw/squad4/`).

| Venue | `--funding` -> `MarkFunding` (+ `OpenInterest`) | `--liquidations` -> `Liquidation` (price kind) |
|---|---|---|
| Binance Futures | `<sym>@markPrice@1s` on `/market/stream` (never `/public/stream`, `M-002`); no OI on WS | `!forceOrder@arr` on `/market/stream`, all symbols filtered to the registry; average fill `ap`, filled `z` (fill); throttled to 1/s/symbol |
| Bybit Linear | `tickers.<SYM>` snapshot + changed-field deltas merged per connection; `openInterest` (base) | `allLiquidation.<SYM>`; `S` is the **position** side (`Buy` = long liquidated = forced sell); `p` bankruptcy |
| OKX Swap | `mark-price` + `index-tickers` + `funding-rate` merged per connection; `open-interest` (`oi`, contracts) | `liquidation-orders` (`instType: SWAP`), filtered to the registry; `bkPx` (bankruptcy), `sz` contracts |
| Gate Futures | `futures.tickers`: mark, index, funding, `funding_next_apply` (s); `total_size` (contracts) | not wired (`futures.public_liquidates` schema not captured yet) |
| Hyperliquid | `activeAssetCtx`: `markPx`, `oraclePx` as index, hourly `funding`; `openInterest`. No timestamp or next funding time (both 0 = unknown); emitted on change only | none public |
| Lighter | `market_stats/{id}`: rates read as **percent** (divided by 100; inferred from magnitude, `A-010`); next = `funding_timestamp` + 1 h; OI not emitted (`open_interest` = half of `open_interest_usd`, unit unverified) | live `liquidation_trades` also emit `Liquidation` (fill, `trade_id`); the fill stays a `Trade`; the subscribe snapshot's history does not |
| Deribit | `ticker.<perp>.100ms`: mark, index, `funding_8h` (continuous funding: next = 0); `open_interest` (USD on inverse perps). Plus `deribit_volatility_index.{btc,eth}_usd` -> `VolatilityIndex` | on-book liquidation prints already arrive as trades |
| Extended | not wired | `tT = LIQUIDATION` prints also emit `Liquidation` (fill, snowflake id) |

### 3.6 SIGNAL_ONLY external reference feeds (never execution venues)

Not in any `--venues` preset: name them (`upbit-spot`, `bithumb-spot`, `swissquote-ecn`) with
their own symbols (`BTC-KRW`, `XAU-USD`).

#### 21. Upbit (KRW/USDT spot) and 22. Bithumb (KRW spot, v1 socket)
- **URLs:** `wss://api.upbit.com/websocket/v1`, `wss://ws-api.bithumb.com/websocket/v1` (Upbit wire format;
  40.4 Hz live vs 17.7 Hz on the legacy `pubwss.bithumb.com/pub/ws`).
- **Subscribe:** one frame `[{"ticket":..},{"type":"trade","codes":["KRW-BTC"]},{"type":"orderbook","codes":["KRW-BTC.5"]}]`
  (Bithumb without `.5`). Codes are `QUOTE-BASE`; canonical `BTC-KRW` <-> `KRW-BTC`, `BTC-USDT` <-> Upbit `USDT-BTC`.
- **Frames:** binary JSON. `orderbook` is a full top-N snapshot per push -> `Bbo` from the first unit. Upbit timestamps
  are ms; Bithumb orderbook `timestamp` is **µs** on the same socket as ms trades (normalised by digit count).
  `trade.ask_bid` is the aggressor; `sequential_id` is the trade id (sparse: `seq = 0`). The `SNAPSHOT` trade after
  subscribing is the last print before connecting (history -> `Control`). `PING` -> `{"status":"UP"}`.
- **Verified live 2026-12-10** from Sydney through `mm ingest` (45 s, 2 conns): 0 parse errors, Upbit 1,454 / Bithumb 1,954 accepted.

#### 23. Swissquote bank FX/metals ECN quotes (REST poll)
- **URL:** `https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{BASE}/{QUOTE}` (no WebSocket).
  Polled by the racer's HTTP transport (`VenueAdapter::http_poll_interval`): 1 s per connection, staggered.
- **Body:** array of platforms, each `ts` (ms) + `spreadProfilePrices` (profiles differ by platform; same mid). The adapter
  takes the newest platform and its tightest profile -> `Bbo` with sizes `0` (unknown). Unknown instrument -> HTTP 200 with `[]` (counted as a parse error, `M-024`).
- **Captured raw body:** `crates/ingest/tests/fixtures/swissquote/xau_usd.json`. Live 20 s run: 140 quotes, 0 errors.

---

## 4. Implementation Checklist for Wave 2 Parser Crate

- Normalize **all timestamps to `i64` nanoseconds (UTC epoch)** at the parser boundary (`ms * 1_000_000`, `µs * 1_000`, `ns * 1`, ISO-8601 parsed to ns) alongside local `Instant` recv timestamp.
- Never silently default missing timestamps (Binance Spot `bookTicker`, Kraken `ticker_lite`, dYdX OB deltas): emit `exchange_ts_ns: Option<i64> = None`.
- Pre-allocate reusable gzip decompression buffer (`flate2`) for HTX and BingX so binary decompression does zero heap allocation per frame.
- Support 2+ parallel WS connections per high-priority venue racing into a single SPSC/ring deduplicator keyed by `(VenueId, SymbolId, StreamKind) -> last_seq: u64` (drop if `seq <= last_seq`). For streams without global sequence (`Hyperliquid bbo/l2Book`, `BingX depth5`, `dYdX OB`), disable multi-conn racing or dedup on `(exchange_ts_ns, payload_hash)`.
