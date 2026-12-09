# Long-Tail Crypto Venue Research & Endpoint Discovery Briefing

> **Epistemic standard (see [`knowledge/README.md`](README.md)):**
> - **`[MEASURED]`** = Directly observed via live read-only DNS (`dig`), AWS official `ip-ranges.json` IPv4 prefix matching, 3-sample TCP/TLS RTT, and HTTP `HEAD` header inspection from Sydney, AU (`2026-12-09 UTC`, zero auth, 4s timeout).
> - **`[ASSUMPTION]`** = Public vendor documentation, SDK configs, or community fee tiers — **all fee schedules and CDN-masked origin regions remain `[ASSUMPTION]` until verified on an authenticated live account fill or Tokyo EC2 probe**.
> - **`[DEAD]`** = Verified `NXDOMAIN` / TCP-timeout / officially shut down; preserved permanently so future agents do not waste adapter effort.
> - Machine-readable catalog: [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) (**50 venues**, strictly disjoint from the 18 venues in [`crates/core/src/venue.rs`](../crates/core/src/venue.rs)).

---

## Executive Summary & Probe Provenance (`MEASURED`)

- **Date (UTC):** `2026-12-09`
- **Base Git SHA:** `bc68535`
- **Probe Method:** Concurrent read-only DNS (`dig +noall +answer <host> A`), prefix match against official `https://ip-ranges.amazonaws.com/ip-ranges.json` (`10,831` IPv4 prefixes, `syncToken=1796780825`), 3-sample TCP/443 + TLS handshake RTT (`4s` timeout), and unauthenticated HTTP `HEAD /` header inspection (`Server`, `CF-Ray`, `X-Amz-Cf-Pop`).
- **Scope & Counts:**
  - **50 long-tail candidate venues** cataloged in [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) (`17` `perp_dex`, `3` `spot_dex`, `20` `long_tail_cex`, `10` `regional_cex`): **48 `[MEASURED]` live-reachable**, **2 `[DEAD]`** (`rabbitx`, `arkham-exchange`), **0 unprobed** on reachability.
  - **15 hidden/alternate endpoints** probed (`14` `[MEASURED]` live, `1` `[DEAD]` `wsaws.okx.com`).
  - **10 bonus secondary venues** probed outside the 50-venue catalog (Section 4) + **4 additional sunset/migrated venues** verified dead (`vertex-legacy`, `vega`, `degate`, `loopring`).
- **Highest-Signal Infrastructure Discovery (`[MEASURED]`):**
  - **Tokyo (`ap-northeast-1`) Perp-DEX + JPY Cluster:** Three emerging perp DEXs — **Aevo** (`ws.aevo.xyz`), **Extended / x10** (`api.starknet.extended.exchange`), and **Ethereal** (`ws.ethereal.trade`) — expose **direct AWS `ap-northeast-1` (Tokyo) EC2/ELB IPs** (`110.8–117.3 ms` TCP from Sydney = Tokyo subsea floor, meaning **~1–3 ms from our Tokyo `c7a.xlarge` node**), joining Binance, Gate.io, and Backpack (`M-005`). **bitFlyer** (`ws.lightstream.bitflyer.com`, Azure `japaneast`, `112.8 ms` TCP) and **Coincheck** (`ws-api.coincheck.com`, AWS `ap-northeast-1`, `112.9 ms` TCP) sit in the same metro!
  - **Seoul (`ap-northeast-2`) KRW Cluster (~32 ms from Tokyo):** **Bithumb** (`api.bithumb.com`) and **Coinone** (`stream.coinone.co.kr`) expose **direct AWS `ap-northeast-2` (Seoul) EC2/ELB IPs**.
  - **Split-CDN & Hidden-Domain Opportunities (`[MEASURED]`):** Bybit's alternate domain `stream.bytick.com` resolves to a **distinct CloudFront distribution** (`d236vlf47hw507.cloudfront.net`) versus `stream.bybit.com` (`d2mo22rbksh9yz.cloudfront.net`). **edgeX** splits CloudFront quotes (`edgex-quote-prod-v2`) vs Tencent EdgeOne REST (`edgex-prod-v2`). **Zoomex** splits CloudFront WS vs Akamai REST. **LBank** splits Cloudflare perp WS vs Alibaba Cloud WAF REST. **Upbit Indonesia** (`id-api.upbit.com`) hits direct AWS `ap-southeast-3` (Jakarta).

---

## 1. Full Long-Tail Venue Comparison Matrix (50 Cataloged Venues)

> **Fee convention:** `bps` = basis points (`0.01%`); negative maker = rebate. All fees below are **`[ASSUMPTION]`** (public docs) until verified on a live authenticated fill.
> **Region tag:** `M` = `[MEASURED]` direct AWS/Azure region IP/ELB; `A` = `[ASSUMPTION]` (origin masked behind CDN).

### 1A. Emerging & Long-Tail Perp CLOB DEXs (`perp_dex` — 17 venues)

| Venue (`id`) | Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry | Competition Density & Why Big HFTs Skip It | Adapter Build |
|---|---|---|---|---:|---|---|---|
| **Aevo** (`aevo`) | `[MEASURED]` | `AWS:EC2:ap-northeast-1` EKS ELB (`116.3 ms`) | `ap-northeast-1` (`M`) | `3.0 / 5.0` | WS create/edit/cancel-all | Pre-launch perps & niche alts too small for Jump/Wintermute; 3 bps base maker deters naive MMs | Med (`eip712`) |
| **Extended / x10** (`extended`) | `[MEASURED]` | `AWS:EC2:ap-northeast-1` ALB (`115.0 ms`) | `ap-northeast-1` (`M`) | `0.0 / 2.5` | Mass-cancel & multi-order REST | Starknet SNIP-12 signing friction + sub-$500M OI keeps Tier-1 HFT desks on sidelines | High (`starknet`) |
| **Ethereal** (`ethereal`) | `[MEASURED]` | `AWS:EC2:ap-northeast-1` ALB (`117.3 ms`) | `ap-northeast-1` (`M`) | `0.0 / 3.0` | Gasless CLOB EIP-712 | Brand-new Ethena USDe-margined perp DEX; fresh farming/retail flow, sparse MM depth | Med (`eip712`) |
| **Nado** (`nado`) | `[MEASURED]` | Cloudflare `SYD` (`13.0 ms`) *(Vertex Ink L2 successor)* | `eu-west-1` (`A`) | `0.0 / 2.0` | `cancel_and_place` + batch WS/REST | Post-migration liquidity rebuilding on Kraken's Ink L2; many bots still point at dead Vertex URLs | Med (`eip712`) |
| **Orderly / WOOFi Pro** (`orderly`) | `[MEASURED]` | GCP (`15.2 ms`, `ws-evm.orderly.org`) | `ap-northeast-1` (`A`) | `0.0 / 3.0` | `POST /v1/batch-order` (10) | Shared omnichain retail flow across 20+ DEX frontends; Ed25519 + broker-key onboarding friction | Med (`ed25519`) |
| **GRVT** (`grvt`) | `[MEASURED]` | Cloudflare `SYD` (`11.5 ms`) | `ap-southeast-1` (`A`) | **`-0.5 / 4.5`** | `/ws/lite` + `trades.grvt.io` WS | ZKsync Validium hybrid KYC/key-login friction; negative maker promos attract retail-vs-MM spread | Med (`eip712`) |
| **edgeX** (`edgex`) | `[MEASURED]` | CloudFront `BNE50` (`34.2 ms`) + EdgeOne REST | `ap-southeast-1` (`A`) | `1.5 / 3.8` | StarkEx v2 batch/WS | Heavy Asian retail flow; StarkEx signing + split CDN deters western HFTs | High (`starknet`) |
| **Hibachi** (`hibachi`) | `[MEASURED]` | Cloudflare `SYD` (`12.0 ms`) | `us-east-1` (`A`) | `0.0 / 3.5` | `HibachiWSTradeClient` + batch REST | Early-stage provable CLOB; low OI means top HFT desks don't allocate engineers | Low–Med (`hmac`) |
| **Bluefin** (`bluefin`) | `[MEASURED]` | Cloudflare `SYD` (`15.2 ms`, `403`/`503` on root HEAD) | `us-east-1` (`A`) | `1.0 / 3.5` | Pro API batch cancel/place | Sui ecosystem wallet/signing friction; retail Sui-native alt flow | High (`ed25519`) |
| **Vest Exchange** (`vest`) | `[MEASURED]` | `AWS:EC2:us-east-1` (`244.4 ms`) | `us-east-1` (`M`) | `0.0 / 1.0` | Batch cancel/order REST+WS | Unique crypto + equity/FX zkRisk perps; `us-east-1` origin skipped by APAC-only bots | Med (`eip712`) |
| **Pacifica** (`pacifica`) | `[MEASURED]` | AWS Global Accelerator (`17.2 ms` TCP, `230.6 ms` TLS) | `us-east-1` (`A`) | `1.0 / 3.5` | `?compress=deflate` WS + batch | Emerging Solana perp CLOB; Solana signing + newer API = low HFT density | High (`solana`) |
| **Aster (ex-APX)** (`aster`) | `[MEASURED]` | CloudFront `BNE50` (`32.4 ms`) | `ap-northeast-1` (`A`) | `1.0 / 3.5` | Binance-clone `/fapi/v1/batchOrders` | Massive BNB/retail campaign flow; western desks overlook BNB-chain retail perps | **Low** (`hmac`) |
| **StandX** (`standx`) | `[MEASURED]` | Cloudflare `SYD` (`39.9 ms`) | `ap-southeast-1` (`A`) | `1.0 / 4.0` | WS stream + REST batch | Brand-new DUSD yield-margin perp DEX; early liquidity & points flow | Med (`ed25519`) |
| **ApeX Omni** (`apex-omni`) | `[MEASURED]` | CDN20 / WheCloud (`38.1 ms`) | `ap-southeast-1` (`A`) | `0.0 / 2.5` | Bybit-style WS + batch | Multi-chain StarkEx/zkLink signing deters generic CEX bots; 0 bps maker | High (`starknet`) |
| **Drift (Velocity DLOB)** (`drift`) | `[MEASURED]` | CloudFront `SFO53` (`171.2 ms`, `dlob.velocity.exchange`) | `us-west-1` (`A`) | **`-0.2 / 3.5`** | Solana multi-order tx + Swift | Solana RPC/slot mechanics + JIT auctions keep traditional CEX-only HFTs out | High (`solana`) |
| **Reya Network** (`reya`) | `[MEASURED]` | Cloudflare `SYD` (`15.8 ms`) | `eu-west-1` (`A`) | `0.0 / 4.0` | Single-order (pool/L2 model) | Shared liquidity pool architecture (non-standard CLOB) | High (`eip712`) |
| **RabbitX** (`rabbitx`) | **`[DEAD]`** | `NXDOMAIN` on all 4 probed hosts (`api.prod.rabbitx.io`, etc.) | `eu-west-1` (`A`) | `0.0 / 5.0` | N/A | **DEAD_DNS verified 2026-12-09 — skip** | N/A |

### 1B. Spot & Hybrid CLOB DEXs (`spot_dex` — 3 venues)

| Venue (`id`) | Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry | Competition Density & Why Big HFTs Skip It | Adapter Build |
|---|---|---|---|---:|---|---|---|
| **Helix (Injective)** (`helix`) | `[MEASURED]` | Cloudflare (`17.8 ms`) + Envoy (`246.9 ms`) | `us-east-1` (`A`) | **`-0.5 / 5.0`** | Native atomic `MsgBatchUpdateOrders` | **Frequent Batch Auctions (~0.65s)** completely kill sub-100ms latency races! Cosmos tx signing deters CEX bots | High (`other`) |
| **Cube Exchange** (`cube-exchange`) | `[MEASURED]` | Cloudflare `SYD` (`13.1 ms`, `api.cube.exchange`) | `eu-west-1` (`A`) | `2.0 / 5.0` | Binary Protobuf WS (`/os`) mass-cancel | Custom Protobuf wire protocol + MPC custody onboarding keep lazy bots out | High (`ed25519`) |
| **Kuru (Monad)** (`kuru`) | `[MEASURED]` | Cloudflare `SYD` (`12.6 ms`) | `us-east-1` (`A`) | `0.0 / 3.0` | On-chain `batchUpdate` via relay WS | Early Monad on-chain CLOB; very thin institutional MM coverage on Monad-native pairs | High (`eip712`) |

### 1C. Tier-2/3 Global CEXs (`long_tail_cex` — 20 venues)

| Venue (`id`) | Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry | Competition Density & Why Big HFTs Skip It | Adapter Build |
|---|---|---|---|---:|---|---|---|
| **WOO X** (`woox`) | `[MEASURED]` | GCP (`17.9 ms`, `wss.woox.io` + `api-pub.woox.io`) | `ap-northeast-1` (`A`) | `2.0 / 5.0` | Batch cancel/place | Kronos internal MM presence creates distinct micro-reversion; smaller cap than Tier-1 | Low (`hmac`) |
| **BloFin** (`blofin`) | `[MEASURED]` | Cloudflare `SYD` (`44.1 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | OKX-clone `batch-orders` | Heavy retail copy-trading/influencer taker flow; big HFTs ignore due to counterparty risk limits | **Low** (`hmac`) |
| **Phemex** (`phemex`) | `[MEASURED]` | CloudFront `BNE50` (`40.6 ms` `vapi`, `26.8 ms` `ws`) | `ap-southeast-1` (`A`) | **`1.0 / 6.0`** | Dedicated VIP **`vapi.phemex.com`** + batch | 1 bps maker + hidden `vapi` cluster; scaled-int wire quirks deter casual scripts | Med (`hmac`) |
| **CoinEx** (`coinex`) | `[MEASURED]` | CloudFront -> `awselb/2.0` (`24.2 ms`) | `ap-southeast-1` (`A`) | `3.0 / 5.0` | V2 `batch-order` + GZIP WS | Hundreds of obscure micro-cap perps too illiquid for large funds | Low (`hmac`) |
| **Flipster** (`flipster`) | `[MEASURED]` | Cloudflare `SYD` (`15.5 ms`) | `ap-northeast-1` (`A`) | `0.0 / 0.0` *(verify API!)* | Authenticated WS stream (no batch) | Presto-incubated mobile retail perp app; Korean/APAC retail flow + fast alt listings | Med (`hmac`) |
| **Bitfinex** (`bitfinex`) | `[MEASURED]` | Cloudflare `SYD` (`25.2 ms`) | `eu-west-1` (`A`) | `10.0 / 20.0` *(perps ~2/6.5)* | Native WS `ox_multi` atomic array | Legacy array WS protocol + banking/fiat friction; strong whale/funding-rate signal | Med (`hmac`) |
| **Crypto.com** (`cryptocom`) | `[MEASURED]` | Cloudflare `SYD` (`23.8 ms`) | `ap-southeast-1` (`A`) | `2.0 / 4.0` | `create-order-list` (10) + WS trade | Huge retail app spillover routed into CLOB; competitive 2/4 bps perp fees | Low (`hmac`) |
| **WhiteBIT** (`whitebit`) | `[MEASURED]` | Cloudflare `SYD` (`13.1 ms`) | `eu-central-1` (`A`) | **`1.0 / 3.5`** | JSON-RPC WS + `/v4/order/bulk` | Eastern/Central EU retail flow (EUR/UAH/PLN) largely ignored by APAC HFTs | Low (`hmac`) |
| **LBank** (`lbank`) | `[MEASURED]` | Cloudflare perp WS (`19.2 ms`) + Alibaba WAF REST (`167.0 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Batch REST (split CDN latency trap!) | Huge memecoin retail taker flow & wide spreads; institutional compliance desks avoid it | Low–Med (`hmac`) |
| **BitMart** (`bitmart`) | `[MEASURED]` | Cloudflare WS (`20.8 ms`); **REST DNS failed from AU!** | `ap-northeast-1` (`A`) | `2.0 / 6.0` | Deflate WS + batch REST | Retail altcoin/memecoin listings; verify REST DNS from Tokyo EC2 before coding | Low–Med (`hmac`) |
| **XT.com** (`xt`) | `[MEASURED]` | CloudFront -> `awselb/2.0` (`27.9 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Binance-style `/order/create-batch` | Tier-3 retail perp venue; low institutional HFT coverage on mid-caps | **Low** (`hmac`) |
| **Poloniex** (`poloniex`) | `[MEASURED]` | CloudFront `BNE50` (`28.0 ms`, unified v3) | `ap-southeast-1` (`A`) | **`1.0 / 4.0`** | V3 batch orders | Legacy Tron-ecosystem alt flow; stale bots broke when `futures-api.poloniex.com` died | Low (`hmac`) |
| **AscendEX** (`ascendex`) | `[MEASURED]` | CloudFront `SYD62` (`15.8 ms`) | `ap-southeast-1` (`A`) | `2.0 / 4.0` | Group-sharded `/order/batch` + WS | Account-group sharding quirk + smaller scale keep major HFTs away | Low–Med (`hmac`) |
| **Pionex** (`pionex`) | `[MEASURED]` | Cloudflare `SYD` (`13.3 ms`) | `ap-southeast-1` (`A`) | `2.0 / 5.0` | `POST /api/v1/trade/massOrder` (10) | **Grid-bot & DCA-bot dominated retail flow** creates predictable range-bound/autocorrelated fills | Low (`hmac`) |
| **Deepcoin** (`deepcoin`) | `[MEASURED]` | CloudFront -> `awselb/2.0` (`26.3 ms`) | `ap-northeast-1` (`A`) | `2.0 / 6.0` | OKX-style headers + batch cancel | High-leverage Japan/APAC retail perp flow with sparse professional MMs | Low (`hmac`) |
| **Toobit** (`toobit`) | `[MEASURED]` | Cloudflare `SYD` (`22.4 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | BHEX/Binance-style `batchOrders` | Copy-trading retail flow; low institutional allocation | **Low** (`hmac`) |
| **Zoomex** (`zoomex`) | `[MEASURED]` | CloudFront WS (`29.0 ms`) + Akamai REST (`50.2 ms`) | `ap-southeast-1` (`A`) | `2.0 / 6.0` | Bybit V5-style batch | Japanese/Korean retail perp venue; split CloudFront/Akamai infra | **Low** (`hmac`) |
| **HashKey Global** (`hashkey-global`) | `[MEASURED]` | CloudFront `BNE50` (`36.7 ms`) | `ap-southeast-1` (`A`) | `2.0 / 5.0` | BHEX-style `batchOrders` | Regulated APAC/Bermuda exchange; KYC/compliance friction limits casual arbers | **Low** (`hmac`) |
| **Bullish** (`bullish`) | `[MEASURED]` | Cloudflare `SYD` (`12.0 ms`) | `eu-west-1` (`A`) | **`0.0 / 2.0`** | JSON-RPC WS order entry + batch | Regulated institutional hybrid AMM+CLOB; deterministic AMM curve liquidity inside book | Med (`ed25519`) |
| **Arkham Exchange** (`arkham-exchange`) | **`[DEAD]`** | `arkm.com` HTTP 200 (Intel only); **exchange shut down Feb 2026** | `us-east-1` (`A`) | `2.0 / 5.0` | N/A | **EXCHANGE SHUT DOWN Feb 2026 (<$1M/day vol) — skip** | N/A |

### 1D. Regional & Local-Fiat CEXs (`regional_cex` — 10 venues)

| Venue (`id`) | Status | Live DNS / Cloud Match & SYD TCP p50 `[MEASURED]` | Region (`M`/`A`) | Retail Maker/Taker (`bps`, `[ASSUMPTION]`) | Batch / WS Order Entry | Competition Density & Why Big HFTs Skip It | Adapter Build |
|---|---|---|---|---:|---|---|---|
| **Upbit (KRW)** (`upbit`) | `[MEASURED]` | CloudFront `CGK61` (`200.8 ms`); `id-api` direct `ap-southeast-3` | `ap-northeast-2` (`A`) | `5.0 / 5.0` | JWT single place; `uuids[]` batch cancel | **Foreign KYC/KRW capital controls** bar global HFTs; **#1 altcoin pump & Kimchi Premium leading indicator** | Low (`other`/JWT) |
| **Bithumb (KRW)** (`bithumb`) | `[MEASURED]` | **`AWS:EC2:ap-northeast-2` (`150.1 ms` REST)** + Akamai WS | `ap-northeast-2` (`M`) | `4.0 / 4.0` | Upbit-v2 JWT API | Same KRW capital controls; frequent Upbit-vs-Bithumb listing & Kimchi basis spikes | Low (`other`/JWT) |
| **Coinone (KRW)** (`coinone`) | `[MEASURED]` | **`AWS:EC2:ap-northeast-2` EKS ELB (`148.4 ms` `stream`)** | `ap-northeast-2` (`M`) | `2.0 / 20.0` | Single HMAC REST | Extreme maker/taker spread (2 vs 20 bps) + Seoul ELB; KRW-gated | Low (`hmac`) |
| **bitFlyer (JPY)** (`bitflyer`) | `[MEASURED]` | **Azure `japaneast` Tokyo (`112.8 ms` `LightStream`)** | `ap-northeast-1` (`M`) | `1.0 / 15.0` *(FX 0 bps)* | JSON-RPC WS + parent/child orders | Japan FSA residency gating; `FX_BTC_JPY` basis vs USDT*USDJPY is a classic Tokyo signal | Low (`hmac`) |
| **GMO Coin (JPY)** (`gmocoin`) | `[MEASURED]` | CloudFront `BNE50` (`26.4 ms`) | `ap-northeast-1` (`A`) | **`-1.0 / 5.0`** | `cancelBulkOrder` + WS | Negative maker rebate (-1 bps) + strict 1–6 req/s rate limit deters fast spam MMs | Low (`hmac`) |
| **bitbank (JPY)** (`bitbank`) | `[MEASURED]` | CloudFront `BNE50` (`61.2 ms`) | `ap-northeast-1` (`A`) | **`-2.0 / 12.0`** | `cancel_orders` batch; Socket.IO WS | **-2.0 bps maker rebate** + 12 bps taker wall keeps cross-venue takers away; deep JPY alt books | Med (`hmac`+SIO) |
| **Bitso (MXN/BRL)** (`bitso`) | `[MEASURED]` | Cloudflare `SYD` (`11.0 ms`) | `us-east-1` (`A`) | `10.0 / 25.0` | Single REST v3 | US–Mexico remittance flow creates structural MXN/USD/XRP basis; MM fee deal required | Low (`hmac`) |
| **Mercado Bitcoin (BRL)** (`mercado-bitcoin`) | `[MEASURED]` | Cloudflare `SYD` (`13.1 ms`, `403` root) | `sa-east-1` (`A`) | `30.0 / 70.0` | Single JWT REST | BRL capital/tax friction; signal-only unless institutional MM fee agreement | Low (`other`/JWT) |
| **CoinDCX (INR/USDT)** (`coindcx`) | `[MEASURED]` | **`AWS:EC2:ap-south-1` Mumbai ELB (`245.1 ms` `stream`)** | `ap-south-1` (`M`) | `2.0 / 5.0` | `create_multiple` + Socket.IO WS | India 30% VDA tax + 1% TDS creates persistent 3–8% INR basis dislocations; global desks skip | Med (`hmac`+SIO) |
| **Indodax (IDR)** (`indodax`) | `[MEASURED]` | GCP (`15.6 ms`, `ws3.indodax.com`) + Cloudflare REST | `ap-southeast-1` (`A`) | **`0.0 / 30.0`** | Single REST; Centrifugo WS | 0 bps maker + 30 bps taker wall + local IDR rails isolate book from global HFTs | Med (`hmac`) |

---

## 2. Ranked Top-10 Next-Adapter Shortlist (Tokyo `ap-northeast-1` + Secondary Regions)

Ranked by **(expected net edge / competition sparsity) × (colocation proximity to our Tokyo `c7a.xlarge` box) / (adapter & onboarding friction)**:

| Rank | Venue (`id`) | Primary Region | Role (Maker / Taker / Signal) | Concrete Edge Hypothesis (`[HYPOTHESIS]`) & Why Big HFTs Skip It | Build Cost |
|---:|---|---|---|---|---|
| **1** | **Extended / x10** (`extended`) | **`ap-northeast-1` `[MEASURED]`** | **Maker + Taker Fade** | Direct Tokyo EC2/ALB (`111–115 ms` SYD TCP = ~1–3 ms from our Tokyo node!) + `0.0 / 2.5 bps` est fees. Starknet SNIP-12 signing and <$500M OI keep Tier-1 HFT desks away, leaving 200 ms–2 s lag vs Binance Futures (`H-001`, `H-008`). | High (Starknet signer) |
| **2** | **Ethereal** (`ethereal`) | **`ap-northeast-1` `[MEASURED]`** | **Maker + Basis Stat-Arb** | Direct Tokyo EC2/ALB (`110.8 ms` SYD TCP) + Ethena USDe-margined perp CLOB (`0.0 / 3.0 bps` est). New venue with high USDe/points retail flow and wide spreads vs Binance/Hyperliquid (`H-002`, `H-003`). | Med (EIP-712) |
| **3** | **Upbit + Bithumb** (`upbit`, `bithumb`) | **`ap-northeast-2` `[MEASURED]`** *(~32 ms from Tokyo)* | **Public Signal Feed FIRST** *(Execution if KRW access)* | **Zero-auth public WS feeds** from Seoul give the strongest Asian altcoin retail-pump & Kimchi Premium leading signal in crypto! Upbit KRW volume bursts routinely lead Binance/Gate/MEXC/DEX alt perps by `200 ms – 10 s`. Build read-only WS ingesters immediately; evaluate Seoul micro-relay only if 32 ms Tokyo RTT shows measurable decay. | **Low** (JSON WS) |
| **4** | **Aster (ex-APX)** (`aster`) | `ap-northeast-1` `[ASSUMPTION]` | **Maker + Impulse Fade** | **Binance USD-M Futures API clone** (`fstream.asterdex.com` / `fapi.asterdex.com`) = minimal Rust adapter effort (~1 day reusing `binance_futures.rs` patterns). Heavy retail campaign/BNB-chain flow with `1.0 / 3.5 bps` est fees and thin institutional MM depth on mid-cap alts. | **Low** (`hmac`) |
| **5** | **Aevo** (`aevo`) | **`ap-northeast-1` `[MEASURED]`** | **Pre-Launch / Alt Maker + Basis** | Direct Tokyo EKS ELB (`114–116 ms` SYD TCP) + WS order entry. Pre-launch perps and newly listed alt perps trade with huge basis dislocations vs Hyperliquid/Binance pre-market where big HFTs refuse inventory risk. | Med (EIP-712) |
| **6** | **GRVT** (`grvt`) | `ap-southeast-1` `[ASSUMPTION]` | **Passive Maker + Pairs Basis** | **`-0.5 bps` est maker rebate** (`[ASSUMPTION]`, verify on live fill) + compact `/ws/lite` feed + dedicated `trades.grvt.io` WS execution. ZKsync Validium key/login flow deters generic CEX bots; negative maker fee expands viable quoting spread by `2–4 bps` vs CEXs (`H-003`, `H-008`). | Med (EIP-712) |
| **7** | **Phemex** (`phemex` via `vapi.phemex.com`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Cross-Venue Basis** | **`1.0 bps` retail maker** (half of Binance/Bybit) AND IP-whitelisted low-latency **`vapi.phemex.com`** endpoint that retail scripts ignore. Scaled-int encoding + retail perp flow create clean 500 ms–30 s overshoot fade opportunities (`H-002`). | Med (`hmac`) |
| **8** | **BloFin** (`blofin`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Retail Overshoot Fade** | **OKX V5 API clone** (`openapi.blofin.com`, low build cost) with heavy influencer/copy-trading retail taker flow on mid/small-cap perps. Institutional desks cap counterparty balance here, leaving wider spreads than OKX/Bybit. | **Low** (`hmac`) |
| **9** | **edgeX** (`edgex`) | `ap-southeast-1` `[ASSUMPTION]` | **Maker + Split-CDN Racing** | Fast-growing Amber-incubated StarkEx perp CLOB with high Asian retail flow. Split CloudFront (`edgex-quote-prod-v2`) vs Tencent EdgeOne (`edgex-prod-v2`) architecture rewards multi-connection racing & direct origin probing (`H-001`, `A-004`). | High (StarkEx) |
| **10** | **bitFlyer + bitbank / GMO Coin** (`bitflyer`, `bitbank`, `gmocoin`) | **`ap-northeast-1` / Azure `japaneast` `[MEASURED]`** | **Tokyo JPY Signal -> Maker (if JPY entity)** | `bitflyer` sits ~1–3 ms from AWS Tokyo (`Azure japaneast`), while `bitbank` (`-2.0 bps` maker rebate) and `gmocoin` (`-1.0 bps` maker rebate) sit behind Japan FSA walls that block global USDT HFTs. Immediate value as a **Tokyo-local JPY flow & `FX_BTC_JPY` basis signal**; high-EV maker venue if Japanese entity/account is unlocked. | Low–Med (`hmac`) |

### Secondary-Region Expansion Tracks (Only After Tokyo Proves Positive OOS EV)
- **US East (`us-east-1` / `us-east-2`):** **Vest Exchange** (`AWS:EC2:us-east-1` `[MEASURED]`, `0/1 bps` crypto + equity/FX perps), **Helix/Injective** (Frequent Batch Auctions kill sub-100ms races; `-0.5 bps` maker rebate), **Pacifica** (`AWS Global Accelerator` `[MEASURED]`, ~230 ms TLS from SYD -> US/EU origin), **Ostium** (`AWS:EC2:us-east-2` `[MEASURED]`, RWA/FX/crypto perps).
- **Europe (`eu-west-1` / `eu-central-1`):** **Nado** (Vertex Ink L2 successor, `0/2 bps`), **Bullish** (`0/2 bps` hybrid AMM+CLOB), **WhiteBIT** (`1.0/3.5 bps` EU retail), **Bitstamp** (`AWS:EC2:eu-central-1` `[MEASURED]`).
- **Singapore (`ap-southeast-1`):** **Orderly / WOOFi Pro** (shared omnichain CLOB), **Pionex** (grid-bot microstructure!), **Crypto.com** (`2/4 bps`), **Bitrue** (`AWS:EC2:ap-southeast-1` `[MEASURED]`), **Indodax** (`0 bps` maker IDR).

---

## 3. Hidden / Alternate Endpoints, Binary Feeds & Batch-vs-Single Order Mechanics

### 3A. Live-Probed Hidden & Alternate Endpoints (`[MEASURED]` 2026-12-09)

| Venue | Alternate / Hidden Host | Status | Resolved Provider & CNAME `[MEASURED]` | SYD TCP / TLS p50 | Why It Matters |
|---|---|---|---|---:|---|
| `binance-futures` | `fstream-mm.binance.com` | `[MEASURED]` | `AWS:EC2:ap-northeast-1` (`awselb/2.0`) | `114.5 / 121.3 ms` | Dedicated MM/VIP market-data pool (IP-whitelisted via VIP portal; bypasses public gateway contention) |
| `binance-futures` | `fapi-mm.binance.com` | `[MEASURED]` | `AWS:EC2:ap-northeast-1` (`awselb/2.0`) | `120.1 / 126.9 ms` | Dedicated MM/VIP order-entry pool (IP whitelist) |
| `binance-futures` | `ws-fapi.binance.com` | `[MEASURED]` | `AWS:EC2:ap-northeast-1` | `111.5 / 121.2 ms` | Persistent WS order entry (`ws-fapi/v1`) — avoids per-order HTTP header & TLS/connection reuse jitter |
| `binance-spot` | `stream-sbe.binance.com` | `[MEASURED]` | `AWS:EC2:ap-northeast-1` | `120.7 / 123.1 ms` | **Simple Binary Encoding (SBE)** spot stream — eliminates JSON parse latency on leader feed |
| `okx-swap` | `wsaws.okx.com` | **`[DEAD]`** | `NXDOMAIN` | N/A | **Legacy 2023–2024 AWS-direct OKX hostname is DEAD** — do not waste time configuring it! |
| `okx-swap` | `wspap.okx.com` | `[MEASURED]` | Cloudflare `SYD` | `14.8 / 22.1 ms` | OKX paper/demo WS endpoint for zero-risk execution & batch testing |
| `bybit-linear` | `stream.bytick.com` | `[MEASURED]` | CloudFront `d236vlf47hw507` (`awselb/2.0`) | `32.2 / 54.8 ms` | **Distinct CloudFront distribution** vs `stream.bybit.com` (`d2mo22rbksh9yz`) — race BOTH in `MultiConnRacer`! |
| `bybit-linear` | `api.bytick.com` | `[MEASURED]` | CloudFront `d34uoiptq3w6bs` (`Openresty`) | `24.3 / 35.5 ms` | Distinct CloudFront distribution vs `api.bybit.com` (`d3d4ij29qlbhtu`) — A/B test order RTT from Tokyo! |
| `htx-linear` | `api-aws.huobi.pro` | `[MEASURED]` | CloudFront `d62rd3fhu9cvf` | `38.7 / 35.4 ms` | AWS-optimized HTX REST host |
| `htx-linear` | `api.hbdm.vn` | `[MEASURED]` | Tencent EdgeOne (`api.hbdm.vn.eo.dnse3.com`) | `113.0 / 132.0 ms` | Alternate HTX derivatives domain on different CDN (EdgeOne vs CloudFront) — test failover/racing |
| `phemex` | `vapi.phemex.com` | `[MEASURED]` | CloudFront `BNE50` (`403` without whitelist) | `40.6 / 34.2 ms` | High-rate VIP/MM cluster (IP-whitelisted via user center; higher msg rate & lower tail jitter than `ws.phemex.com`) |
| `woox` | `api-pub.woox.io` | `[MEASURED]` | Dedicated non-CF/non-AWS host (`200`) | `35.5 / 15.5 ms` | Dedicated public market-data REST host separated from authenticated `api.woox.io` |
| `upbit` | `id-api.upbit.com` | `[MEASURED]` | **`AWS:EC2:ap-southeast-3` (Jakarta)** | `169.7 / 177.2 ms` | Direct AWS Jakarta EC2 (whereas `sg-api` & `th-api` sit on Cloudflare and `api.upbit.com` on CloudFront) |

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

### 4A. Confirmed Dead / Sunset / Migrated Venues (`[DEAD]` — Do Not Build!)

| Venue | Status | Verified Evidence (`2026-12-09`) | Replacement (If Any) |
|---|---|---|---|
| **Vertex Protocol (Legacy EVM)** | `[DEAD]` | `gateway.prod.vertexprotocol.com` TCP-443 timeout (`0/3` samples); multi-chain deployment shut down July 2025 | **Nado** (`gateway.prod.nado.xyz` on Ink L2 — `[MEASURED]` live!) |
| **Arkham Exchange** | `[DEAD]` | Exchange shut down Feb 2026 (<$1M/day vol); `arkm.com` serves Intel analytics only | None |
| **RabbitX** | `[DEAD]` | `NXDOMAIN` across `api.prod.rabbitx.io`, `api.rabbitx.io`, `app.rabbitx.io`, `ws.rabbitx.io` | None |
| **Vega Protocol** | `[DEAD]` | L1 chain & trading permanently retired Oct 2024 by governance vote | None |
| **DeGate (ZK Orderbook DEX)** | `[DEAD]` | Orderbook DEX sunset; pivoted to self-custodial wallet (`v1-mainnet-backend.degate.com` returns 404) | None |
| **Loopring Exchange** | `[DEAD]` | L2 DEX & relayer permanently shut down June 2026; `api3.loopring.io` & `ws.api3.loopring.io` returned `NXDOMAIN` | None |
| **Legacy Dead Subdomains (Active Venues)** | `[DEAD]` | `wsaws.okx.com`, `ws.bitmex.com`, `ws.orderly.org`, `quote.edgex.exchange`, `ws.cube.exchange`, `dlob.drift.trade`, `data.api.drift.trade`, `futures-api.poloniex.com`, `ws.indodax.com` all returned `NXDOMAIN` | Active replacement URLs cataloged in [`config/long_tail_candidates.yaml`](../config/long_tail_candidates.yaml) |

### 4B. Bonus Secondary Venues Live-Probed Outside the 50-Venue Catalog (`[MEASURED]`)

Probed in the same 2026-12-09 sweep and verified live-reachable for potential Wave 2+ expansion:

| Venue | Category | Live Probed Host & Cloud Match `[MEASURED]` | SYD TCP p50 | Notes |
|---|---|---|---:|---|
| **Bitrue** | `long_tail_cex` | `ws.bitrue.com` & `openapi.bitrue.com` -> **`AWS:EC2:ap-southeast-1` ALB** | `168.8 ms` | Direct AWS Singapore ALB; XRP/altcoin retail perp + spot flow |
| **Coincheck (JPY)** | `regional_cex` | `ws-api.coincheck.com` -> **`AWS:EC2:ap-northeast-1` EC2** | `112.9 ms` | Direct AWS Tokyo EC2; Japanese retail JPY spot flow |
| **BitMEX** | `long_tail_cex` | `www.bitmex.com` -> CloudFront (`www-standalone.shared.prod.bitmex.network`) | `24.8 ms` | Classic perp venue (`ws.bitmex.com` is `DEAD_DNS`; use `wss://www.bitmex.com/realtime`) |
| **Ostium** | `perp_dex` | `builder.prod.bedrock.ostium.io` -> **`AWS:EC2:us-east-2` ALB** | `226.7 ms` | Direct AWS Ohio ALB; RWA/FX/commodities/crypto perps on Arbitrum |
| **Variational Omni** | `perp_dex` | `api.omni.variational.io` -> Cloudflare `SYD` | `21.2 ms` | RFQ/perp DEX (`403` on root HEAD without path) |
| **DeepBook V3 (Sui)** | `spot_dex` | `deepbook-indexer.mainnet.mystenlabs.com` -> GCP (`200`) | `17.6 ms` | Native Sui on-chain spot CLOB |
| **Korbit (KRW)** | `regional_cex` | `ws-api.korbit.co.kr` -> Cloudflare `SYD` | `9.5 ms` | #4 Korean KRW exchange |
| **BTC Markets (AUD)** | `regional_cex` | `socket.btcmarkets.net` -> Cloudflare `SYD` (`200`) | `29.4 ms` | Australian AUD spot CLOB (local Sydney vantage advantage!) |
| **Bitstamp** | `long_tail_cex` | `ws.bitstamp.net` -> **`AWS:EC2:eu-central-1` ELB** (`426`) | `301.6 ms` | Direct AWS Frankfurt ELB; EUR/USD institutional spot |
| **Gemini** | `long_tail_cex` | `api.gemini.com` -> **`AWS:EC2:us-east-1` ALB** | `239.6 ms` | Direct AWS Virginia ALB; US institutional USD spot |
