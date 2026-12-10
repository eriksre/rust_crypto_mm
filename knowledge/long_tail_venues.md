# Long-Tail Crypto Venue Research & Endpoint Discovery Briefing

> **Epistemic standard (see [`knowledge/README.md`](README.md)):**
> - **`[MEASURED]` (Sydney AU vantage only, `N = 3`, no CI)** = Directly observed via live read-only DNS (`dig`), AWS official `ip-ranges.json` IPv4 prefix matching (or Azure regional CNAME), 3-sample TCP/TLS RTT, and unauthenticated HTTP `HEAD /` header inspection from Sydney, AU (`2026-12-09 UTC`, zero auth, 4s timeout).
>   - **`[MEASURED: direct IP]`** = Resolved IP matches an AWS region prefix or Azure regional CNAME; confirms origin region, **not** Tokyo RTT or WS/API health.
>   - **`[MEASURED: CDN edge]`** = TCP/TLS + `HEAD /` reached a Cloudflare/CloudFront/GCP/CDN edge POP (e.g., SYD/BNE50); proves **only** edge reachability from Sydney — **not** origin region, **not** a WebSocket upgrade handshake, and **not** a healthy authenticated API.
>   - **`[MEASURED: degraded]` / `[MEASURED: partial]`** = Edge answered with `5xx` (`bluefin` 403/503, `coinex` 502/503) or partial DNS failure (`bitmart` REST `NXDOMAIN`) — **do NOT treat as verified healthy APIs**.
> - **`[ASSUMPTION]`** = Everything not directly observed by the Sydney `HEAD /` probe: **all fee schedules, endpoint URL paths (no WS handshake was run), auth types, batch-order capabilities, CDN-masked origin regions, inferred Tokyo/Seoul RTTs (`~1–3 ms`, `~32 ms`), competition-density/flow claims, and uncited venue shutdown dates/volumes**.
> - **`[DEAD: DNS]`** = Measured `NXDOMAIN` across probed hosts on `2026-12-09 UTC`.
> - Machine-readable catalog: [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) (**50 venues**, strictly disjoint from the 18 venues in [`crates/core/src/venue.rs`](../crates/core/src/venue.rs)).

---

## Executive Summary & Probe Provenance

- **Date (UTC):** `2026-12-09`
- **Base Git SHA:** `bc68535`
- **Probe Method (`[MEASURED]` from Sydney AU only):** Concurrent read-only DNS (`dig +noall +answer <host> A`), prefix match against official `https://ip-ranges.amazonaws.com/ip-ranges.json` (`10,831` IPv4 prefixes, `syncToken=1796780825`), `N = 3` samples of TCP/443 + TLS handshake RTT (`4s` timeout, no confidence interval computed, raw stdout logs not committed), and unauthenticated HTTP `HEAD /` header inspection (`Server`, `CF-Ray`, `X-Amz-Cf-Pop`). No WebSocket upgrade handshakes or authenticated API requests were run.
- **Promotion Requirement (per `knowledge/README.md`):** Re-run `mm probe endpoints` from AWS `ap-northeast-1` (Tokyo) with `N >= 30`, confidence intervals, and live WS handshakes before promoting RTTs, origin regions, or API health to `knowledge/measured.md`.
- **Scope & Counts (`[MEASURED]` Sydney reachability vs `[ASSUMPTION]`):**
  - **50 long-tail candidate venues** cataloged in [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) (`17` `perp_dex`, `3` `spot_dex`, `20` `long_tail_cex`, `10` `regional_cex`):
    - **8 `[MEASURED: direct IP]`** (direct AWS/Azure regional IP or CNAME confirmed from Sydney)
    - **37 `[MEASURED: CDN edge]`** (TCP/TLS + `HEAD /` reached CDN/cloud edge from Sydney; origin & API health remain `[ASSUMPTION]`)
    - **3 `[MEASURED: degraded/partial]`** (`bluefin` 403/503 on root HEAD; `coinex` 502/503 on root HEAD; `bitmart` Cloudflare WS edge only + REST `NXDOMAIN` from Sydney — **not verified healthy APIs**)
    - **1 `[DEAD: DNS]`** (`rabbitx`: `NXDOMAIN` across all 4 probed hosts)
    - **1 `[ASSUMPTION: sunset]`** (`arkham-exchange`: `arkm.com` returned HTTP `200` and `api.arkm.com` returned `405` on Cloudflare SYD; exchange shutdown is `[ASSUMPTION]` pending primary-source / live exchange API verification)
  - **15 alternate endpoints** probed (`14` Sydney-reachable `[MEASURED]`, `1` `[DEAD: DNS]` `wsaws.okx.com`).
  - **10 bonus secondary venues** probed outside the 50-venue catalog (Section 4B) + **6 sunset/migrated/dead entries** cataloged in Section 4A (separating `[MEASURED]` DNS/HTTP failures from `[ASSUMPTION]` shutdown dates).
- **Highest-Signal Infrastructure Discovery:**
  - **Tokyo (`ap-northeast-1`) Perp-DEX + JPY Cluster:** `[MEASURED]` from Sydney: three emerging perp DEXs — **Aevo** (`ws.aevo.xyz`), **Extended / x10** (`api.starknet.extended.exchange`), and **Ethereal** (`ws.ethereal.trade`) — resolve to **direct AWS `ap-northeast-1` (Tokyo) EC2/ELB IPs** (`110.8–117.3 ms` TCP p50 from Sydney, `N = 3`). **bitFlyer** (`ws.lightstream.bitflyer.com`, Azure `japaneast` CNAME, `112.8 ms` SYD TCP p50) and **Coincheck** (`ws-api.coincheck.com`, AWS `ap-northeast-1`, `112.9 ms` SYD TCP p50) also resolve to Tokyo cloud regions. **`[ASSUMPTION]`:** inferred **~1–3 ms RTT from our Tokyo `c7a.xlarge` node** (unmeasured from Tokyo EC2; verify with `mm probe endpoints`).
  - **Seoul (`ap-northeast-2`) KRW Cluster:** `[MEASURED]` from Sydney: **Bithumb** (`api.bithumb.com`, `150.1 ms` SYD TCP p50) and **Coinone** (`stream.coinone.co.kr`, `148.4 ms` SYD TCP p50) expose **direct AWS `ap-northeast-2` (Seoul) EC2/ELB IPs**. **`[ASSUMPTION]`:** inferred **~32 ms RTT from Tokyo** (unmeasured from Tokyo EC2).
  - **Split-CDN & Alternate-Domain Findings (`[MEASURED]` DNS/CNAME from Sydney):** Bybit's alternate domain `stream.bytick.com` resolves to a **distinct CloudFront distribution** (`d236vlf47hw507.cloudfront.net`) versus `stream.bybit.com` (`d2mo22rbksh9yz.cloudfront.net`). **edgeX** splits CloudFront quotes (`edgex-quote-prod-v2`) vs non-AWS/EdgeOne REST (`edgex-prod-v2`). **Zoomex** splits CloudFront WS vs Akamai REST. **LBank** splits Cloudflare perp WS vs non-CF/Alibaba WAF REST. **Upbit Indonesia** (`id-api.upbit.com`) hits direct AWS `ap-southeast-3` (Jakarta). *(Whether cross-domain racing yields net latency gains from Tokyo remains `[ASSUMPTION]` until measured via `mm probe ws-race`.)*

---

## 1. Full Long-Tail Venue Comparison Matrix (50 Cataloged Venues)

> **Fee convention:** `bps` = basis points (`0.01%`); negative maker = rebate. All fees below are **`[ASSUMPTION]`** (public docs) until verified on a live authenticated fill.
> **Region tag:** `M` = `[MEASURED]` direct AWS/Azure region IP/ELB; `A` = `[ASSUMPTION]` (origin masked behind CDN).
> **Column epistemic tags:** Only the **Sydney Probe Status** and **Live DNS / Cloud Match & SYD TCP p50 (`N=3`)** columns are `[MEASURED]` (from Sydney only; no WS handshake). The **Fees**, **Batch / WS Order Entry**, **Competition Density & Why Big HFTs Skip It**, and **Adapter Build** columns are entirely **`[ASSUMPTION]`**.

### 1A. Emerging & Long-Tail Perp CLOB DEXs (`perp_dex` — 17 venues)

| Venue (`id`) | Sydney Probe Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED, N=3]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry (`[ASSUMPTION]`) | Competition Density & Why Big HFTs Skip It (`[ASSUMPTION]`) | Adapter Build (`[ASSUMPTION]`) |
|---|---|---|---|---:|---|---|---|
| **Aevo** (`aevo`) | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` EKS ELB (`116.3 ms`) | `ap-northeast-1` (`M`) | `3.0 / 5.0` | WS create/edit/cancel-all | Pre-launch perps & niche alts too small for Jump/Wintermute; 3 bps base maker deters naive MMs | Med (`eip712`) |
| **Extended / x10** (`extended`) | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` ALB (`115.0 ms`) | `ap-northeast-1` (`M`) | `0.0 / 2.5` | Mass-cancel & multi-order REST | Starknet SNIP-12 signing friction + sub-$500M OI keeps Tier-1 HFT desks on sidelines | High (`starknet`) |
| **Ethereal** (`ethereal`) | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` ALB (`117.3 ms`) | `ap-northeast-1` (`M`) | `0.0 / 3.0` | Gasless CLOB EIP-712 | Brand-new Ethena USDe-margined perp DEX; fresh farming/retail flow, sparse MM depth | Med (`eip712`) |
| **Nado** (`nado`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`13.0 ms`, `403` root) | `eu-west-1` (`A`) | `0.0 / 2.0` | `cancel_and_place` + batch WS/REST | Vertex Ink L2 successor (`[ASSUMPTION]`); post-migration liquidity rebuilding | Med (`eip712`) |
| **Orderly / WOOFi Pro** (`orderly`) | `[MEASURED: CDN edge]` | GCP (`15.2 ms`, `ws-evm.orderly.org`) | `ap-northeast-1` (`A`) | `0.0 / 3.0` | `POST /v1/batch-order` (10) | Shared omnichain retail flow across 20+ DEX frontends; Ed25519 + broker-key onboarding friction | Med (`ed25519`) |
| **GRVT** (`grvt`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`11.5 ms`) | `ap-southeast-1` (`A`) | **`-0.5 / 4.5`** | `/ws/lite` + `trades.grvt.io` WS | ZKsync Validium hybrid KYC/key-login friction; negative maker promos attract retail-vs-MM spread | Med (`eip712`) |
| **edgeX** (`edgex`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`34.2 ms`) + EdgeOne REST | `ap-southeast-1` (`A`) | `1.5 / 3.8` | StarkEx v2 batch/WS | Heavy Asian retail flow; StarkEx signing + split CDN deters western HFTs | High (`starknet`) |
| **Hibachi** (`hibachi`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`12.0 ms`) | `us-east-1` (`A`) | `0.0 / 3.5` | `HibachiWSTradeClient` + batch REST | Early-stage provable CLOB; low OI means top HFT desks don't allocate engineers | Low–Med (`hmac`) |
| **Bluefin** (`bluefin`) | **`[MEASURED: degraded 503]`** | Cloudflare `SYD` (`15.2 ms` `dapi` `403`; **`notifications` WS returned `503`** — API/WS health NOT verified) | `us-east-1` (`A`) | `1.0 / 3.5` | Pro API batch cancel/place | Sui ecosystem wallet/signing friction; retail Sui-native alt flow (verify API health before building!) | High (`ed25519`) |
| **Vest Exchange** (`vest`) | `[MEASURED: direct IP]` | `AWS:EC2:us-east-1` (`244.4 ms`) | `us-east-1` (`M`) | `0.0 / 1.0` | Batch cancel/order REST+WS | Unique crypto + equity/FX zkRisk perps; `us-east-1` origin skipped by APAC-only bots | Med (`eip712`) |
| **Pacifica** (`pacifica`) | `[MEASURED: CDN edge]` | AWS Global Accelerator (`17.2 ms` TCP, `230.6 ms` TLS) | `us-east-1` (`A`) | `1.0 / 3.5` | `?compress=deflate` WS + batch | Emerging Solana perp CLOB; Solana signing + newer API = low HFT density | High (`solana`) |
| **Aster (ex-APX)** (`aster`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`32.4 ms`, `403` root) | `ap-northeast-1` (`A`) | `1.0 / 3.5` | Binance-clone `/fapi/v1/batchOrders` | Massive BNB/retail campaign flow; western desks overlook BNB-chain retail perps | **Low** (`hmac`) |
| **StandX** (`standx`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`39.9 ms`) | `ap-southeast-1` (`A`) | `1.0 / 4.0` | WS stream + REST batch | Brand-new DUSD yield-margin perp DEX; early liquidity & points flow | Med (`ed25519`) |
| **ApeX Omni** (`apex-omni`) | `[MEASURED: CDN edge]` | CDN20 / WheCloud (`38.1 ms`) | `ap-southeast-1` (`A`) | `0.0 / 2.5` | Bybit-style WS + batch | Multi-chain StarkEx/zkLink signing deters generic CEX bots; 0 bps maker | High (`starknet`) |
| **Drift (Velocity DLOB)** (`drift`) | `[MEASURED: CDN edge]` | CloudFront `SFO53` (`171.2 ms`, `dlob.velocity.exchange`) | `us-west-1` (`A`) | **`-0.2 / 3.5`** | Solana multi-order tx + Swift | Solana RPC/slot mechanics + JIT auctions keep traditional CEX-only HFTs out | High (`solana`) |
| **Reya Network** (`reya`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`15.8 ms`) | `eu-west-1` (`A`) | `0.0 / 4.0` | Single-order (pool/L2 model) | Shared liquidity pool architecture (non-standard CLOB) | High (`eip712`) |
| **RabbitX** (`rabbitx`) | **`[DEAD: DNS]`** | `NXDOMAIN` on all 4 probed hosts (`api.prod.rabbitx.io`, etc.) | `eu-west-1` (`A`) | `0.0 / 5.0` | N/A | **`[MEASURED]` DEAD_DNS on 2026-12-09 — skip** | N/A |

### 1B. Spot & Hybrid CLOB DEXs (`spot_dex` — 3 venues)

| Venue (`id`) | Sydney Probe Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED, N=3]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry (`[ASSUMPTION]`) | Competition Density & Why Big HFTs Skip It (`[ASSUMPTION]`) | Adapter Build (`[ASSUMPTION]`) |
|---|---|---|---|---:|---|---|---|
| **Helix (Injective)** (`helix`) | `[MEASURED: CDN edge]` | Cloudflare (`17.8 ms`) + secondary host (`246.9 ms`) | `us-east-1` (`A`) | **`-0.5 / 5.0`** | Native atomic `MsgBatchUpdateOrders` | Frequent Batch Auctions (~0.65s) neutralize sub-100ms latency races; Cosmos tx signing deters CEX bots | High (`other`) |
| **Cube Exchange** (`cube-exchange`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`13.1 ms`, `api.cube.exchange`) | `eu-west-1` (`A`) | `2.0 / 5.0` | Binary Protobuf WS (`/os`) mass-cancel | Custom Protobuf wire protocol + MPC custody onboarding keep lazy bots out | High (`ed25519`) |
| **Kuru (Monad)** (`kuru`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`12.6 ms`) | `us-east-1` (`A`) | `0.0 / 3.0` | On-chain `batchUpdate` via relay WS | Early Monad on-chain CLOB; very thin institutional MM coverage on Monad-native pairs | High (`eip712`) |

### 1C. Tier-2/3 Global CEXs (`long_tail_cex` — 20 venues)

| Venue (`id`) | Sydney Probe Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED, N=3]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry (`[ASSUMPTION]`) | Competition Density & Why Big HFTs Skip It (`[ASSUMPTION]`) | Adapter Build (`[ASSUMPTION]`) |
|---|---|---|---|---:|---|---|---|
| **WOO X** (`woox`) | `[MEASURED: CDN edge]` | GCP (`17.9 ms`, `wss.woox.io` + `api-pub.woox.io`) | `ap-northeast-1` (`A`) | `2.0 / 5.0` | Batch cancel/place | Kronos internal MM presence creates distinct micro-reversion; smaller cap than Tier-1 | Low (`hmac`) |
| **BloFin** (`blofin`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`44.1 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | OKX-clone `batch-orders` | Heavy retail copy-trading/influencer taker flow; big HFTs ignore due to counterparty risk limits | **Low** (`hmac`) |
| **Phemex** (`phemex`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`40.6 ms` `vapi`, `26.8 ms` `ws`, `403` root) | `ap-southeast-1` (`A`) | **`1.0 / 6.0`** | Dedicated VIP **`vapi.phemex.com`** + batch | 1 bps maker + hidden `vapi` cluster; scaled-int wire quirks deter casual scripts | Med (`hmac`) |
| **CoinEx** (`coinex`) | **`[MEASURED: degraded 502/503]`** | CloudFront `BNE50` (`24.2 ms` WS **`502`**, REST **`503`** on root HEAD — API/WS health NOT verified) | `ap-southeast-1` (`A`) | `3.0 / 5.0` | V2 `batch-order` + GZIP WS | Hundreds of obscure micro-cap perps too illiquid for large funds (verify `/v2` health first) | Low (`hmac`) |
| **Flipster** (`flipster`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`15.5 ms`) | `ap-northeast-1` (`A`) | `0.0 / 0.0` *(verify API!)* | Authenticated WS stream (no batch) | Presto-incubated mobile retail perp app; Korean/APAC retail flow + fast alt listings | Med (`hmac`) |
| **Bitfinex** (`bitfinex`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`25.2 ms`) | `eu-west-1` (`A`) | `10.0 / 20.0` *(perps ~2/6.5)* | Native WS `ox_multi` atomic array | Legacy array WS protocol + banking/fiat friction; strong whale/funding-rate signal | Med (`hmac`) |
| **Crypto.com** (`cryptocom`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`23.8 ms`) | `ap-southeast-1` (`A`) | `2.0 / 4.0` | `create-order-list` (10) + WS trade | Huge retail app spillover routed into CLOB; competitive 2/4 bps perp fees | Low (`hmac`) |
| **WhiteBIT** (`whitebit`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`13.1 ms`) | `eu-central-1` (`A`) | **`1.0 / 3.5`** | JSON-RPC WS + `/v4/order/bulk` | Eastern/Central EU retail flow (EUR/UAH/PLN) largely ignored by APAC HFTs | Low (`hmac`) |
| **LBank** (`lbank`) | `[MEASURED: CDN edge]` | Cloudflare perp WS (`19.2 ms`) + non-CF/Alibaba WAF REST (`167.0 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Batch REST (split CDN latency trap!) | Huge memecoin retail taker flow & wide spreads; institutional compliance desks avoid it | Low–Med (`hmac`) |
| **BitMart** (`bitmart`) | **`[MEASURED: partial / REST NXDOMAIN]`** | Cloudflare `SYD` WS edge only (`20.8 ms`, no WS handshake); **BOTH REST hosts (`api-cloud-v2`, `api-cloud`) returned `NXDOMAIN` from Sydney!** | `ap-northeast-1` (`A`) | `2.0 / 6.0` | Deflate WS + batch REST | Retail altcoin/memecoin listings; **REST API unreachable from AU — NOT a healthy verified API; test from Tokyo EC2 before coding** | Low–Med (`hmac`) |
| **XT.com** (`xt`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`27.9 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Binance-style `/order/create-batch` | Tier-3 retail perp venue; low institutional HFT coverage on mid-caps | **Low** (`hmac`) |
| **Poloniex** (`poloniex`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`28.0 ms`, unified v3) | `ap-southeast-1` (`A`) | **`1.0 / 4.0`** | V3 batch orders | Legacy Tron-ecosystem alt flow; legacy `futures-api.poloniex.com` returned `NXDOMAIN` (`[MEASURED]`) | Low (`hmac`) |
| **AscendEX** (`ascendex`) | `[MEASURED: CDN edge]` | CloudFront `SYD62` (`15.8 ms`) | `ap-southeast-1` (`A`) | `2.0 / 4.0` | Group-sharded `/order/batch` + WS | Account-group sharding quirk + smaller scale keep major HFTs away | Low–Med (`hmac`) |
| **Pionex** (`pionex`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`13.3 ms`) | `ap-southeast-1` (`A`) | `2.0 / 5.0` | `POST /api/v1/trade/massOrder` (10) | Grid-bot & DCA-bot dominated retail flow creates predictable range-bound/autocorrelated fills | Low (`hmac`) |
| **Deepcoin** (`deepcoin`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`26.3 ms`) | `ap-northeast-1` (`A`) | `2.0 / 6.0` | OKX-style headers + batch cancel | High-leverage Japan/APAC retail perp flow with sparse professional MMs | Low (`hmac`) |
| **Toobit** (`toobit`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`22.4 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | BHEX/Binance-style `batchOrders` | Copy-trading retail flow; low institutional allocation | **Low** (`hmac`) |
| **Zoomex** (`zoomex`) | `[MEASURED: CDN edge]` | CloudFront WS (`29.0 ms`) + Akamai REST (`50.2 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Bybit V5-style batch | Japanese/Korean retail perp venue; split CloudFront/Akamai infra | **Low** (`hmac`) |
| **HashKey Global** (`hashkey-global`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`36.7 ms`) | `ap-southeast-1` (`A`) | `2.0 / 5.0` | BHEX-style `batchOrders` | Regulated APAC/Bermuda exchange; KYC/compliance friction limits casual arbers | **Low** (`hmac`) |
| **Bullish** (`bullish`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`12.0 ms`) | `eu-west-1` (`A`) | **`0.0 / 2.0`** | JSON-RPC WS order entry + batch | Regulated institutional hybrid AMM+CLOB; deterministic AMM curve liquidity inside book | Med (`ed25519`) |
| **Arkham Exchange** (`arkham-exchange`) | **`[ASSUMPTION: sunset]`** | `arkm.com` HTTP `200`, `api.arkm.com` HTTP `405` on Cloudflare `SYD` (`[MEASURED]` from Sydney) | `us-east-1` (`A`) | `2.0 / 5.0` | N/A | `[ASSUMPTION]` Exchange reportedly shut down Feb 2026 (`<$1M/day` vol; unverified by `HEAD /` probe, no primary source committed — verify exchange API before excluding) | N/A |

### 1D. Regional & Local-Fiat CEXs (`regional_cex` — 10 venues)

| Venue (`id`) | Sydney Probe Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED, N=3]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry (`[ASSUMPTION]`) | Competition Density & Why Big HFTs Skip It (`[ASSUMPTION]`) | Adapter Build (`[ASSUMPTION]`) |
|---|---|---|---|---:|---|---|---|
| **Upbit (KRW)** (`upbit`) | `[MEASURED: CDN edge]` | CloudFront `CGK61` (`200.8 ms`); `id-api` direct `AWS:EC2:ap-southeast-3` (`169.7 ms`) | `ap-northeast-2` (`A`) | `5.0 / 5.0` | JWT single place; `uuids[]` batch cancel | Foreign KYC/KRW capital controls bar global HFTs; altcoin pump & Kimchi Premium leading indicator | Low (`other`/JWT) |
| **Bithumb (KRW)** (`bithumb`) | `[MEASURED: direct IP]` | **`AWS:EC2:ap-northeast-2` (`150.1 ms` REST)** + non-AWS/Akamai WS (`42.3 ms`) | `ap-northeast-2` (`M`) | `4.0 / 4.0` | Upbit-v2 JWT API | Same KRW capital controls; frequent Upbit-vs-Bithumb listing & Kimchi basis spikes | Low (`other`/JWT) |
| **Coinone (KRW)** (`coinone`) | `[MEASURED: direct IP]` | **`AWS:EC2:ap-northeast-2` EKS ELB (`148.4 ms` `stream`)** | `ap-northeast-2` (`M`) | `2.0 / 20.0` | Single HMAC REST | Extreme maker/taker spread (2 vs 20 bps) + Seoul ELB; KRW-gated | Low (`hmac`) |
| **bitFlyer (JPY)** (`bitflyer`) | `[MEASURED: direct IP]` | **Azure `japaneast` Tokyo CNAME (`112.8 ms` `LightStream`)** | `ap-northeast-1` (`M`) | `1.0 / 15.0` *(FX 0 bps)* | JSON-RPC WS + parent/child orders | Japan FSA residency gating; `FX_BTC_JPY` basis vs USDT*USDJPY is a classic Tokyo signal | Low (`hmac`) |
| **GMO Coin (JPY)** (`gmocoin`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`26.4 ms`) | `ap-northeast-1` (`A`) | **`-1.0 / 5.0`** | `cancelBulkOrder` + WS | Negative maker rebate (-1 bps) + strict 1–6 req/s rate limit deters fast spam MMs | Low (`hmac`) |
| **bitbank (JPY)** (`bitbank`) | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`61.2 ms`) | `ap-northeast-1` (`A`) | **`-2.0 / 12.0`** | `cancel_orders` batch; Socket.IO WS | -2.0 bps maker rebate + 12 bps taker wall keeps cross-venue takers away; deep JPY alt books | Med (`hmac`+SIO) |
| **Bitso (MXN/BRL)** (`bitso`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`11.0 ms`) | `us-east-1` (`A`) | `10.0 / 25.0` | Single REST v3 | US–Mexico remittance flow creates structural MXN/USD/XRP basis; MM fee deal required | Low (`hmac`) |
| **Mercado Bitcoin (BRL)** (`mercado-bitcoin`) | `[MEASURED: CDN edge]` | Cloudflare `SYD` (`13.1 ms`, `403` root) | `sa-east-1` (`A`) | `30.0 / 70.0` | Single JWT REST | BRL capital/tax friction; signal-only unless institutional MM fee agreement | Low (`other`/JWT) |
| **CoinDCX (INR/USDT)** (`coindcx`) | `[MEASURED: direct IP]` | **`AWS:EC2:ap-south-1` Mumbai ELB (`245.1 ms` `stream`)** | `ap-south-1` (`M`) | `2.0 / 5.0` | `create_multiple` + Socket.IO WS | India 30% VDA tax + 1% TDS creates persistent 3–8% INR basis dislocations (`[ASSUMPTION]`); global desks skip | Med (`hmac`+SIO) |
| **Indodax (IDR)** (`indodax`) | `[MEASURED: CDN edge]` | GCP (`15.6 ms`, `ws3.indodax.com`) + Cloudflare REST | `ap-southeast-1` (`A`) | **`0.0 / 30.0`** | Single REST; Centrifugo WS | 0 bps maker + 30 bps taker wall + local IDR rails isolate book from global HFTs | Med (`hmac`) |

---

## 2. Ranked Top-10 Next-Adapter Shortlist (Tokyo `ap-northeast-1` + Secondary Regions)

Ranked by **(expected net edge / competition sparsity) × (colocation proximity to our Tokyo `c7a.xlarge` box) / (adapter & onboarding friction)**:

| Rank | Venue (`id`) | Primary Region | Role (Maker / Taker / Signal) | Concrete Edge Hypothesis (`[HYPOTHESIS]`) & Assumptions (`[ASSUMPTION]`) | Build Cost (`[ASSUMPTION]`) |
|---:|---|---|---|---|---|
| **1** | **Extended / x10** (`extended`) | **`ap-northeast-1` `[MEASURED: direct IP]`** | **Maker + Taker Fade** | Direct Tokyo EC2/ALB (`111–115 ms` SYD TCP `[MEASURED]`; inferred `~1–3 ms` from Tokyo node `[ASSUMPTION]`) + `0.0 / 3.5 bps` Tier-0 fees (official page, `venues.md`) `[ASSUMPTION]`. Starknet SNIP-12 signing and <$500M OI keep Tier-1 HFT desks away, leaving 200 ms–2 s lag vs Binance Futures (`H-001`, `H-008`). | High (Starknet signer) |
| **2** | **Ethereal** (`ethereal`) | **`ap-northeast-1` `[MEASURED: direct IP]`** | **Maker + Basis Stat-Arb** | Direct Tokyo EC2/ALB (`110.8 ms` SYD TCP `[MEASURED]`; inferred low Tokyo RTT `[ASSUMPTION]`) + Ethena USDe-margined perp CLOB (`0.0 / 3.0 bps` est `[ASSUMPTION]`). New venue with high USDe/points retail flow and wide spreads vs Binance/Hyperliquid (`H-002`, `H-003`). | Med (EIP-712) |
| **3** | **Upbit + Bithumb** (`upbit`, `bithumb`) | `bithumb`: **`ap-northeast-2` `[MEASURED: direct IP]`**; `upbit`: `ap-northeast-2` `[ASSUMPTION]` *(inferred `~32 ms` from Tokyo `[ASSUMPTION]`)* | **Public Signal Feed FIRST** *(Execution if KRW access)* | Zero-auth public WS feeds from Seoul may give a strong Asian altcoin retail-pump & Kimchi Premium leading signal (`[HYPOTHESIS]`: Upbit KRW volume bursts lead Binance/Gate/MEXC/DEX alt perps by `200 ms – 10 s`). Build read-only WS ingesters first; evaluate Seoul micro-relay only if measured Tokyo RTT shows decay. | **Low** (JSON WS) |
| **4** | **Aster (ex-APX)** (`aster`) | `ap-northeast-1` `[ASSUMPTION]` | **Maker + Impulse Fade** | Binance USD-M Futures API clone (`fstream.asterdex.com` / `fapi.asterdex.com`, `[ASSUMPTION]`) = minimal Rust adapter effort reusing `binance_futures.rs` patterns. Retail campaign/BNB-chain flow with `1.0 / 3.5 bps` est fees `[ASSUMPTION]` and thin institutional MM depth on mid-cap alts. | **Low** (`hmac`) |
| **5** | **Aevo** (`aevo`) | **`ap-northeast-1` `[MEASURED: direct IP]`** | **Pre-Launch / Alt Maker + Basis** | Direct Tokyo EKS ELB (`114–116 ms` SYD TCP `[MEASURED]`; inferred low Tokyo RTT `[ASSUMPTION]`) + WS order entry `[ASSUMPTION]`. Pre-launch perps and newly listed alt perps trade with basis dislocations vs Hyperliquid/Binance pre-market. | Med (EIP-712) |
| **6** | **GRVT** (`grvt`) | `ap-southeast-1` `[ASSUMPTION]` | **Passive Maker + Pairs Basis** | `-0.5 bps` est maker rebate (`[ASSUMPTION]`, verify on live fill) + compact `/ws/lite` feed + dedicated `trades.grvt.io` WS execution (`[ASSUMPTION]`). ZKsync Validium key/login flow deters generic CEX bots; negative maker fee expands viable quoting spread (`H-003`, `H-008`). | Med (EIP-712) |
| **7** | **Phemex** (`phemex` via `vapi.phemex.com`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Cross-Venue Basis** | `1.0 bps` retail maker (`[ASSUMPTION]`) AND IP-whitelisted `vapi.phemex.com` endpoint (`[MEASURED: CDN edge]`, `403` without whitelist). Scaled-int encoding + retail perp flow may create 500 ms–30 s overshoot fade opportunities (`H-002`). | Med (`hmac`) |
| **8** | **BloFin** (`blofin`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Retail Overshoot Fade** | OKX V5 API clone (`openapi.blofin.com`, `[ASSUMPTION]`) with influencer/copy-trading retail taker flow on mid/small-cap perps (`[ASSUMPTION]`). Institutional desks cap counterparty balance here, leaving wider spreads than OKX/Bybit. | **Low** (`hmac`) |
| **9** | **edgeX** (`edgex`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Split-CDN Racing** | Amber-incubated StarkEx perp CLOB (`[ASSUMPTION]`) with split CloudFront (`edgex-quote-prod-v2`) vs non-AWS/EdgeOne (`edgex-prod-v2`) routing (`[MEASURED]` from Sydney) rewarding multi-connection racing & direct origin probing (`H-001`, `A-004`). | High (StarkEx) |
| **10** | **bitFlyer + bitbank / GMO Coin** (`bitflyer`, `bitbank`, `gmocoin`) | `bitflyer`: **Azure `japaneast` `[MEASURED: direct IP]`**; `bitbank`/`gmocoin`: `ap-northeast-1` `[ASSUMPTION]` | **Tokyo JPY Signal -> Maker (if JPY entity)** | `bitflyer` resolves to Azure `japaneast` (`[MEASURED]`; inferred `~1–3 ms` from AWS Tokyo `[ASSUMPTION]`), while `bitbank` (`-2.0 bps` `[ASSUMPTION]`) and `gmocoin` (`-1.0 bps` `[ASSUMPTION]`) sit behind Japan FSA residency walls. Candidate Tokyo-local JPY flow & `FX_BTC_JPY` basis signal. | Low–Med (`hmac`) |

### Secondary-Region Expansion Tracks (`[ASSUMPTION]` fees & CDN origins unless marked `[MEASURED: direct IP]`)
- **US East (`us-east-1` / `us-east-2`):** **Vest Exchange** (`AWS:EC2:us-east-1` `[MEASURED: direct IP]`, `0/1 bps` `[ASSUMPTION]` crypto + equity/FX perps), **Helix/Injective** (Frequent Batch Auctions; `-0.5 bps` maker rebate `[ASSUMPTION]`), **Pacifica** (`AWS Global Accelerator` `[MEASURED: CDN edge]`, `230.6 ms` TLS from SYD -> US/EU origin `[ASSUMPTION]`), **Ostium** (`AWS:EC2:us-east-2` `[MEASURED: direct IP]`, RWA/FX/crypto perps `[ASSUMPTION]`).
- **Europe (`eu-west-1` / `eu-central-1`):** **Nado** (Vertex Ink L2 successor, `0/2 bps` `[ASSUMPTION]`), **Bullish** (`0/2 bps` hybrid AMM+CLOB `[ASSUMPTION]`), **WhiteBIT** (`1.0/3.5 bps` EU retail `[ASSUMPTION]`), **Bitstamp** (`AWS:EC2:eu-central-1` `[MEASURED: direct IP]`).
- **Singapore (`ap-southeast-1`):** **Orderly / WOOFi Pro** (shared omnichain CLOB `[ASSUMPTION]`), **Pionex** (grid-bot microstructure `[ASSUMPTION]`), **Crypto.com** (`2/4 bps` `[ASSUMPTION]`), **Bitrue** (`AWS:EC2:ap-southeast-1` `[MEASURED: direct IP]`), **Indodax** (`0 bps` maker IDR `[ASSUMPTION]`).

---

## 3. Hidden / Alternate Endpoints, Binary Feeds & Batch-vs-Single Order Mechanics

### 3A. Live-Probed Alternate Endpoints (`[MEASURED]` DNS/CNAME/SYD-TCP on `2026-12-09`, `N = 3`)

> *Note: Rows for existing core venues (`binance-*`, `okx-swap`, `bybit-linear`, `htx-linear`) were collected in the same Sydney sweep for cross-reference and should be consolidated into [`knowledge/venues.md`](venues.md). Only DNS/CNAME/SYD TCP/TLS values are `[MEASURED]`; operational implications in "Why It Matters" are `[ASSUMPTION]` until verified from Tokyo EC2.*

| Venue | Alternate / Hidden Host | Sydney Probe Status | Resolved Provider & CNAME `[MEASURED]` | SYD TCP / TLS p50 (`N=3`) | Why It Matters (`[ASSUMPTION]`) |
|---|---|---|---|---:|---|
| `binance-futures` | `fstream-mm.binance.com` | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` (`awselb/2.0`, `403` root) | `114.5 / 121.3 ms` | Dedicated MM/VIP market-data pool (IP-whitelisted via VIP portal; bypasses public gateway contention) |
| `binance-futures` | `fapi-mm.binance.com` | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` (`awselb/2.0`, `403` root) | `120.1 / 126.9 ms` | Dedicated MM/VIP order-entry pool (IP whitelist) |
| `binance-futures` | `ws-fapi.binance.com` | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` | `111.5 / 121.2 ms` | Persistent WS order entry (`ws-fapi/v1`) — avoids per-order HTTP header & TLS/connection reuse jitter |
| `binance-spot` | `stream-sbe.binance.com` | `[MEASURED: direct IP]` | `AWS:EC2:ap-northeast-1` | `120.7 / 123.1 ms` | Simple Binary Encoding (SBE) spot stream — eliminates JSON parse latency on leader feed |
| `okx-swap` | `wsaws.okx.com` | **`[DEAD: DNS]`** | `NXDOMAIN` | N/A | Legacy AWS-direct OKX hostname returned `NXDOMAIN` (`[MEASURED]`) — do not configure |
| `okx-swap` | `wspap.okx.com` | `[MEASURED: CDN edge]` | Cloudflare `SYD` | `14.8 / 22.1 ms` | OKX paper/demo WS endpoint for zero-risk execution & batch testing |
| `bybit-linear` | `stream.bytick.com` | `[MEASURED: CDN edge]` | CloudFront `d236vlf47hw507` (`awselb/2.0`) | `32.2 / 54.8 ms` | Distinct CloudFront distribution vs `stream.bybit.com` (`d2mo22rbksh9yz`) — candidate to race in `MultiConnRacer` |
| `bybit-linear` | `api.bytick.com` | `[MEASURED: CDN edge]` | CloudFront `d34uoiptq3w6bs` (`Openresty`) | `24.3 / 35.5 ms` | Distinct CloudFront distribution vs `api.bybit.com` (`d3d4ij29qlbhtu`) — A/B test order RTT from Tokyo |
| `htx-linear` | `api-aws.huobi.pro` | `[MEASURED: CDN edge]` | CloudFront `d62rd3fhu9cvf` | `38.7 / 35.4 ms` | AWS-optimized HTX REST host |
| `htx-linear` | `api.hbdm.vn` | `[MEASURED: CDN edge]` | Tencent EdgeOne (`api.hbdm.vn.eo.dnse3.com`) | `113.0 / 132.0 ms` | Alternate HTX derivatives domain on different CDN (EdgeOne vs CloudFront) — test failover/racing |
| `phemex` | `vapi.phemex.com` | `[MEASURED: CDN edge]` | CloudFront `BNE50` (`403` without whitelist) | `40.6 / 34.2 ms` | High-rate VIP/MM cluster (IP-whitelisted via user center; higher msg rate & lower tail jitter than `ws.phemex.com`) |
| `woox` | `api-pub.woox.io` | `[MEASURED: CDN edge]` | Non-CF/non-AWS host (`200`) | `35.5 / 15.5 ms` | Dedicated public market-data REST host separated from authenticated `api.woox.io` |
| `upbit` | `id-api.upbit.com` | `[MEASURED: direct IP]` | **`AWS:EC2:ap-southeast-3` (Jakarta)** | `169.7 / 177.2 ms` | Direct AWS Jakarta EC2 (whereas `sg-api` & `th-api` sit on Cloudflare and `api.upbit.com` on CloudFront) |

### 3B. Systematic Hidden-Endpoint Patterns to Probe From Tokyo EC2 (`mm-probe`)
When evaluating any new venue from `ap-northeast-1`, systematically test these 5 patterns (read-only DNS + TLS + WS handshake):
1. **VIP / MM Segregated Subdomains:** `*-mm.*`, `vapi.*`, `vip.*`, `pro.*`, `inst.*`, `colo.*`, `direct.*` — exchanges isolate MM traffic onto separate ALB target groups with looser WAF/rate-limit rules and lower p99 queueing.
2. **Alternate Corporate / Regional Domains:** `bytick.com` (Bybit), `hbdm.vn` (HTX), `woox.io` vs `woo.org` (WOO X), `api.starknet.extended.exchange` vs `api.extended.exchange`, `sg-api`/`id-api`/`th-api.upbit.com`. Even when backed by the same matching engine, **different CloudFront/Cloudflare distributions often route to different origin ALBs or edge POPs**, making cross-domain WS racing strictly better than same-domain racing!
3. **Split-CDN Asymmetry Detection:** Whenever market data and order entry use different CDNs (`edgex`: CloudFront vs EdgeOne; `zoomex`: CloudFront vs Akamai; `lbank`: Cloudflare vs Alibaba WAF; `bithumb`: Akamai WS vs direct AWS Seoul REST), measure *both* legs from Tokyo — often one leg is 30–120 ms slower than the other, invalidating naive latency assumptions.
4. **Compact / Binary Wire Formats:** Always prefer binary or compact streams where available: Binance Spot SBE (`stream-sbe.binance.com`), Paradex SBE (`?sbeSchemaId=1&sbeSchemaVersion=3`), GRVT Lite (`/ws/lite`), Cube Protobuf (`/os`), Pacifica raw DEFLATE (`?compress=deflate`).
5. **Private WS Order-Entry vs REST Order-Entry:** Many venues (`ws-fapi.binance.com`, OKX `ws/v5/private`, Bybit `v5/trade`, Gate `futures.order_place`, Crypto.com `/exchange/v1/user`, Bitfinex `ws/2`, Aevo, GRVT, Hibachi, Nado, Cube) accept order create/amend/cancel over an already-authenticated WebSocket, saving HTTP parsing, WAF inspection, and TCP slow-start penalties.

### 3C. Batch Order Submit vs Single Order Submit: Behavioral Asymmetries (`[ASSUMPTION]` — Test on Tokyo EC2!)

Eriks flagged that **batch order submit vs single order submit can behave very differently**. Four concrete microstructural mechanisms to test empirically on every execution venue before committing a strategy:

1. **Separate Gateway / Matching-Engine Queues (Latency Divergence):**
   - On some CEXs, `/batch-orders` fans out internally inside an API gateway microservice (adding `2–15 ms` p95 serialization/loop overhead compared to single-order WS or REST).
   - Conversely, on venues with **native atomic batch primitives** — **Bitfinex** (`ox_multi`), **Nado** (`cancel_and_place`), **Injective/Helix** (`MsgBatchUpdateOrders`), **Kuru** (`batchUpdate`), **OKX** WS `batch-orders`, **Gate.io** `futures.order_batch_place` — bundling `[cancel_old, place_new]` or `[bid_level, ask_level]` lands in **consecutive matching-engine ticks** without an inter-packet race gap (eliminating double-fill risk during volatile bursts!).
2. **Rate-Limit Bucket Asymmetries:**
   - Institutional engines (OKX, Binance) debit `N` order-quota units for a batch of `N` orders (`[ASSUMPTION]` per docs).
   - Several Tier-2/3 CEXs & newer DEXs (e.g., Pionex `massOrder`, Toobit/XT/CoinEx/Orderly `batch-order`, Solana multi-instruction tx on Drift) charge **1 HTTP/IP request weight (or 1 tx slot) for 5–10 orders**, effectively multiplying safe quoting frequency by `5–10×`!
3. **Partial-Execution & Ordering Failure Modes:**
   - Almost no CEX batch endpoint is all-or-nothing atomic: if order #1 (`cancel`) fails or lags while order #2 (`place`) succeeds, inventory doubles; if leg #1 succeeds and leg #2 fails margin check, you are unhedged. Never assume atomicity without testing a deliberately invalid second leg on testnet/min-notional!
4. **Falsification Experiment (Run on Tokyo EC2 per Execution Venue):**
   - Send `N = 100` paired far-from-mid (`-5%` bid) orders across four modes: **(a) Single REST**, **(b) Single WS**, **(c) Batch REST (`k = 1, 2, 5`)**, **(d) Batch WS (`k = 1, 2, 5`)**.
   - Record `p50/p95/p99 (ack_mono_ns - send_mono_ns)`, inter-order matching-engine timestamp spread `max(T_i) - min(T_i)` inside each batch, and exact `X-RateLimit-Remaining` header decrements. Promote verified winners to `knowledge/measured.md`.

---

## 4. Verified Sunset/Dead Venues & Bonus Probed Expansion Pool

### 4A. Dead DNS & Reportedly Sunset / Migrated Venues

> *Epistemic note: DNS `NXDOMAIN` results recorded in `config/long_tail_candidates.yaml` are `[MEASURED]` (Sydney, `2026-12-09 UTC`). Shutdown dates, volume figures, governance votes, and bonus-host timeouts without committed raw logs or primary-source URLs are explicitly tagged `[ASSUMPTION]` until verified.*

| Venue | Status | Probe Observation vs Uncited Context (`2026-12-09`) | Replacement (If Any) |
|---|---|---|---|
| **RabbitX** | **`[DEAD: DNS]`** | **`[MEASURED]`** `NXDOMAIN` across `api.prod.rabbitx.io`, `api.rabbitx.io`, `app.rabbitx.io`, `ws.rabbitx.io` (recorded in YAML catalog) | None |
| **Legacy Dead Subdomains (Active Venues)** | **`[DEAD: DNS]`** | **`[MEASURED]`** `wsaws.okx.com`, `ws.orderly.org`, `quote.edgex.exchange`, `ws.cube.exchange`, `dlob.drift.trade`, `futures-api.poloniex.com`, `futures-apiws.poloniex.com`, `ws.indodax.com` returned `NXDOMAIN` (recorded in YAML); `ws.bitmex.com` & `data.api.drift.trade` `[ASSUMPTION — raw probe not committed in YAML]` | Active replacement URLs cataloged in [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) |
| **Vertex Protocol (Legacy EVM)** | `[ASSUMPTION: sunset]` | `[ASSUMPTION]` `gateway.prod.vertexprotocol.com` TCP-443 timeout (not recorded in YAML) & reported multi-chain shutdown July 2025 (no primary-source URL committed) | **Nado** (`gateway.prod.nado.xyz` — `[MEASURED: CDN edge]` from Sydney) |
| **Arkham Exchange** | `[ASSUMPTION: sunset]` | **`[MEASURED]`** `arkm.com` returned HTTP `200` and `api.arkm.com` returned `405` on Cloudflare SYD. **`[ASSUMPTION]`** Exchange shutdown Feb 2026 / `<$1M/day` volume / Intel-only claim (unverified by `HEAD /` probe, no primary-source URL committed) | None |
| **Vega Protocol** | `[ASSUMPTION: sunset]` | `[ASSUMPTION]` Reported L1 chain & trading retirement Oct 2024 by governance vote (no probe record or primary-source URL committed) | None |
| **DeGate (ZK Orderbook DEX)** | `[ASSUMPTION: sunset]` | `[ASSUMPTION]` Reported orderbook DEX sunset & wallet pivot; `v1-mainnet-backend.degate.com` 404 not recorded in YAML | None |
| **Loopring Exchange** | `[ASSUMPTION: sunset]` | `[ASSUMPTION]` Reported L2 DEX & relayer shutdown June 2026; `api3.loopring.io` & `ws.api3.loopring.io` `NXDOMAIN` not recorded in YAML (no primary-source URL committed) | None |

### 4B. Bonus Secondary Venues Live-Probed Outside the 50-Venue Catalog (Sydney `N = 3`, Raw Logs Not Committed)

Probed in the same `2026-12-09` Sydney sweep (re-verify via `mm probe endpoints` before committing adapter work):

| Venue | Category | Sydney Probe Host & Cloud Match (`[MEASURED]` from Sydney, `N=3`) | SYD TCP p50 | Notes (`[ASSUMPTION]`) |
|---|---|---|---:|---|
| **Bitrue** | `long_tail_cex` | `[MEASURED: direct IP]` `ws.bitrue.com` & `openapi.bitrue.com` -> **`AWS:EC2:ap-southeast-1` ALB** | `168.8 ms` | Direct AWS Singapore ALB; XRP/altcoin retail perp + spot flow |
| **Coincheck (JPY)** | `regional_cex` | `[MEASURED: direct IP]` `ws-api.coincheck.com` -> **`AWS:EC2:ap-northeast-1` EC2** | `112.9 ms` | Direct AWS Tokyo EC2; Japanese retail JPY spot flow |
| **BitMEX** | `long_tail_cex` | `[MEASURED: CDN edge]` `www.bitmex.com` -> CloudFront (`www-standalone.shared.prod.bitmex.network`) | `24.8 ms` | Classic perp venue (`wss://www.bitmex.com/realtime`) |
| **Ostium** | `perp_dex` | `[MEASURED: direct IP]` `builder.prod.bedrock.ostium.io` -> **`AWS:EC2:us-east-2` ALB** | `226.7 ms` | Direct AWS Ohio ALB; RWA/FX/commodities/crypto perps on Arbitrum |
| **Variational Omni** | `perp_dex` | `[MEASURED: CDN edge]` `api.omni.variational.io` -> Cloudflare `SYD` (`403` root) | `21.2 ms` | RFQ/perp DEX (`403` on root HEAD without path; API health unverified) |
| **DeepBook V3 (Sui)** | `spot_dex` | `[MEASURED: CDN edge]` `deepbook-indexer.mainnet.mystenlabs.com` -> GCP (`200`) | `17.6 ms` | Native Sui on-chain spot CLOB |
| **Korbit (KRW)** | `regional_cex` | `[MEASURED: CDN edge]` `ws-api.korbit.co.kr` -> Cloudflare `SYD` | `9.5 ms` | #4 Korean KRW exchange |
| **BTC Markets (AUD)** | `regional_cex` | `[MEASURED: CDN edge]` `socket.btcmarkets.net` -> Cloudflare `SYD` (`200`) | `29.4 ms` | Australian AUD spot CLOB |
| **Bitstamp** | `long_tail_cex` | `[MEASURED: direct IP]` `ws.bitstamp.net` -> **`AWS:EC2:eu-central-1` ELB** (`426`) | `301.6 ms` | Direct AWS Frankfurt ELB; EUR/USD institutional spot |
| **Gemini** | `long_tail_cex` | `[MEASURED: direct IP]` `api.gemini.com` -> **`AWS:EC2:us-east-1` ALB** | `239.6 ms` | Direct AWS Virginia ALB; US institutional USD spot |
