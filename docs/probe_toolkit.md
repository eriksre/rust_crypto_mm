# `mm probe`: endpoint, race, market, and execution-surface probes

`crates/probe` (`mm-probe`) answers four questions directly from the exchanges, with no
aggregators in between. Every command prints tables, `--json` prints the full report, and
`--out <dir>/` writes `<command>-<UTC>.json` so repeated runs from the Tokyo box build a history
(`--vantage tokyo-apne1a-c7a` labels the file).

| Command | Question it answers |
|---|---|
| `mm probe endpoints` | Which host, which **IP** behind it, and which port is fastest from here? Which hidden / MM / regional hosts exist and what do they answer? |
| `mm probe ws-race` | Live: which endpoint or IP delivers each market-data event first, and by how many µs? |
| `mm probe markets` | Which long-tail perp markets have spread, volume, and a leader reference worth making or taking? |
| `mm probe exec-model` | How does each venue's order entry behave: REST vs WS-API round trip, single vs batch paths, rate-limit headers, server clock? With `--auth-probe`: real far-from-mid post-only orders on keyed venues, timed end to end. |

## Tokyo runbook

```bash
# 1. Every catalog host, every IP, AWS region labels (~1-2 min).
mm probe endpoints --venues all --aws-ranges download --vantage tokyo-apne1a-c7a --out ~/probe-runs/

# 2. Look for undocumented hosts too (DNS search over <word>.<venue domain>).
mm probe endpoints --venues leaders,gate,lighter --search --out ~/probe-runs/

# 3. Race all IPs of the primary stream host plus the MM host for 5 minutes.
mm probe ws-race --venue binance-futures --symbols BTC-USDT --fanout-ips \
  --alt-hosts fstream-mm.binance.com --seconds 300 --out ~/probe-runs/

# 4. Long-tail opportunity scan (leaders are scanned as an unranked reference set).
mm probe markets --venues long-tail --book-limit 200 --out ~/probe-runs/

# 5. Execution surfaces, read-only. Add --reject-probes to also hit order paths unsigned.
mm probe exec-model --venues gate,binance-futures,bybit,okx,hyperliquid,lighter --out ~/probe-runs/

# 6. Authenticated order entry (REAL post-only orders >= 15% from the touch, all cancelled).
#    Keys come from the environment; pin Gate's same-AZ gateway.
mm probe exec-model --venues gate-futures,bybit-linear,hyperliquid --auth-probe --confirm-far-from-mid \
  --auth-symbol DOGE-USDT --resolve fx-api.gateio.ws=52.69.217.12 --out experiments/probes/
```

## `endpoints`

For every candidate (built-in catalog, `--candidates` files, `--search` hits) the host is
resolved several times and **every** A record is probed, not just the first: round-robin DNS
often puts a same-AZ IP next to a cross-AZ one. Per IP, sequentially:

| Column | Meaning |
|---|---|
| `TCP p50` | Connect RTT with production socket options (`TCP_NODELAY`, busy-poll). |
| `TLS p50` | TLS handshake after connect (SNI = hostname even when the IP is pinned). |
| `1ST p50` | First request on a fresh connection (servers often do lazy work here). |
| `WARM p50` | Keep-alive request TTFB: the number to rank IPs by. |
| `BEHIND-EDGE` | `WARM - TCP`: time spent behind whatever terminated TCP. Near zero = you are talking to the origin; large = a CDN edge forwarding to a distant origin. |
| `WS101` | RFC 6455 upgrade to `101` (WS candidates). |
| `AWS REGION/SERVICE` | From `ip-ranges.json` (`--aws-ranges download` or a file). |
| `EDGE` | Cloudflare colo / CloudFront PoP / Akamai / Fastly / AWS ELB from response headers. |
| `CLOCK ms±` | Server clock minus ours from the min-RTT time-endpoint sample, `± rtt/2 + resolution/2`. |
| `FAILS` | Count and first failure, always with its stage (`dns`, `tcp_connect`, `tls_handshake`, `http_request`, `ws_upgrade`, `server_time`). |

IPs are ranked by warm TTFB; IPs that only connect rank below, dead IPs last. A phase stops
after two consecutive failures so a blackholed IP costs two timeouts, not one per sample.

Useful flags: `--roles primary,market_maker,ws_api`, `--resolve host=ip[:port][;ip...]` to probe
IPs found elsewhere, `--family any` to include IPv6, `--max-ips`, `--samples`, `--timeout-ms`.

Candidate files (`--candidates`, see [`config/probe_candidates.example.yaml`](../config/probe_candidates.example.yaml)):
text with `URL` or `VENUE URL` per line, or YAML entries with optional `role`, `note`,
`time_pointer` (JSON pointer to the server timestamp) and `time_unit` (`s|ms|us|ns|iso`).

A `403` from an MM host (`fapi-mm`, `fstream-mm`) means the host exists and is access-listed:
re-run from an allow-listed IP. `NXDOMAIN` on a speculative host is a finding, not an error.

## `ws-race`

Contenders are the adapter's primary URL (`--url-index`), `--alt-hosts` (same path and
subscriptions on another host), and `--urls`; `--fanout-ips` turns each into one contender per
resolved IP. Frames are stamped on socket read, parsed by the production venue adapter, and keyed
exactly like `PacketDeduplicator` (sequence id, else exchange timestamp + payload hash).

| Field | Meaning |
|---|---|
| `contested` | Events delivered by at least two contenders. Only these count toward wins. |
| `WIN%` | Share of contested events this contender delivered first. |
| `LEAD` | When it won: margin over the runner-up (µs). |
| `LAG` | When it lost: delay behind the winner (µs). |
| `DROPPED` | Arrivals lost to a full tracker channel; non-zero means attribution is incomplete. |

Attribution waits until every contender delivered the event or `--settle-ms` passes, so it is
correct even if a later-stamped arrival is processed first. Ctrl-C stops early and still reports.

## `markets`

16 venue scanners call each venue's own public REST API. A venue that fails is reported with the
URL and reason; partial data (throttled tickers, skipped rows, book-fetch limits) is a warning on
that venue, never a silent drop.

- **Maker capacity ($/day)** = `max(0, spread/2 - maker_fee) x volume_24h x participation`.
- **Taker cost (bps)** = `spread/2 + taker_fee`: the leader move needed before taking here breaks even.
- **Leader basis (bps)**: this market's price per base unit vs the median of other leader venues
  (`1000PEPE`, `kPEPE` multipliers handled).

Ranking gates (all flags, no hidden weights): `--min-leader-overlap` (default 1), `--min-volume-usd`
(250k), `--max-spread-bps` (200; a 40%-wide book has volume but nothing capturable),
`--max-leader-basis-bps` (500; dislocated market or a different token with the same ticker).

Limitations: fees are `VenueId` retail defaults; adverse selection is not modeled; markets whose
tick is below `1e-8` are skipped and counted; Lighter and Kraken funding are not reported
(different units), MEXC/HTX/BingX/Backpack funding is per their own interval (shown in `FUND`
without 8h normalization); venues without a bulk BBO endpoint (Hyperliquid, Lighter, dYdX,
Backpack) get books only for the top `--book-limit` markets by volume.

## `exec-model`

Read-only by default: GET time endpoints on every IP (warm RTT, clock offset, timestamp
resolution, rate-limit headers) and an unauthenticated WS-API request (ping / time / test) to
compare REST vs WS-API round trips.

`--reject-probes` additionally sends **unsigned requests with no API key** (`{}` body) to every
documented order path. They cannot place orders. The status tells whether the path exists
(`404` vs an auth error), the rejection RTT shows which gateway answers, and rate-limit headers
show whether single and batch placement share a budget. A venue stops at the first `429`/`418`.
`--paths file` adds `VENUE METHOD URL` lines to test undocumented paths.

The surface catalog (single / batch / cancel / amend / dead-man, documented batch maxima) comes
from public docs and is tagged `evidence: docs` until a probe or an authenticated run observes it.

The read-only model also times every alternate REST host that has a server-time endpoint next to
the primary (`rest_time_alternates`), e.g. `fx-api.gateio.ws` (pin its same-AZ gateway with
`--resolve fx-api.gateio.ws=52.69.217.12`, which `exec-model` now accepts) and `api.bytick.com`.
Hyperliquid's default host is `api-ui.hyperliquid.xyz` (`api.hyperliquid.xyz` and `api2` stay
in the catalog as alternates); Aevo, Extended and dYdX v4 surfaces are catalogued from their
2026-12 docs.

### `--auth-probe`: authenticated execution asymmetries

Places and cancels **real** orders on a keyed account to measure what the docs and reject
probes cannot: authenticated ack latency, single vs batch, REST vs WS order API, native amend vs
cancel + replace, rate-limit cost per order, and the account's actual fee tier (`A-003`).
Drivers: `gate-futures` (REST v4 + `fx-ws` WS API), `bybit-linear` (v5 REST + `/v5/trade`),
`hyperliquid` (`/exchange` + WS `post`). Lighter is refused for now (sendTx acks are tx hashes;
order ids need nonce leasing and account-index lookups through the signer FFI).

| Env vars (never flags) | Venue |
|---|---|
| `GATE_API_KEY`, `GATE_API_SECRET` | gate-futures |
| `BYBIT_API_KEY`, `BYBIT_API_SECRET` | bybit-linear |
| `HL_API_WALLET_PRIVATE_KEY` (API wallet key), `HL_ACCOUNT_ADDRESS` (trading account) | hyperliquid |

These are the names `scripts/secrets/mmkeys.py write-env` puts in `.env.local` and
`sync_trading_secrets.sh` renders into `/etc/mm/trading.env`, so sourcing either is enough.

Safety, all enforced in code (`crates/probe/src/auth/`):
- Needs `--auth-probe --confirm-far-from-mid --auth-symbol BASE-QUOTE`; venues without a driver,
  missing keys, or a bad flag fail before any network call.
- Before every placement (each batch of a rate-limit sample included) a fresh BBO is read.
  One-sided, crossed/locked, non-positive, or older than `--max-bbo-age-ms` (venue stamp vs
  local clock, and local fetch age) refuses the step and ends the run. Prices sit `--distance-pct` (default 20, hard floor 15) beyond the
  same-side touch, rounded away from the market and re-verified after rounding. Every order is
  post-only (`poc` / `PostOnly` / `Alo`), minimum size (raised to clear venue min notional) and
  at most `--max-order-notional` quote units (default 25, max 100); a price amend is re-checked
  against that cap before it is sent (a sell amended further out grows in notional).
- The probe symbol must have no open orders at start; cleanup cancels everything on it.
- Every client id is recorded before its request is sent. Cleanup runs on completion, refusal,
  error and Ctrl-C/SIGTERM: per-order cancels, venue cancel-all (Hyperliquid: list + cancel), then
  an open-orders read that must be empty; orders it still shows are cancelled one by one and read
  again (up to 3 attempts, the last one ending on a read). Bybit's open-orders read fails closed
  when its 50-order page is full. Anything still open is listed under
  `cleanup.unconfirmed_client_ids` / `still_open`, logged as an error, and the command exits
  non-zero. A fill, or an order that vanished before its own cancel (possible fill), also fails
  the exit code.
- Every venue reply is scrubbed of the key/secret before it is parsed, so neither reaches the
  report or the logs.
- A throttle stops the run at once: HTTP 429/418, venue rate-limit codes, and Hyperliquid's
  address quota (`Too many cumulative requests sent`), which arrives inside a 200 reply.

Report (`venues[].auth_probe` in the `exec-model` JSON): `single_vs_batch[]` (place/cancel RTT
p50/p95/p99, gateway in->out time from Gate's `X-In-Time`/`X-Out-Time`, ingress/egress vs the
matching-engine order stamp, intra-batch stamp spread with its unit), `amend[]` (RTT, order id
and creation time kept or changed), `cancel_replace[]`, `rate_limit_cost[]` (quota consumed per
request and per order; Gate/Bybit from response headers, Hyperliquid from `userRateLimit`),
`account` (observed vs catalog maker/taker bps), `cleanup`, `status`. The `exec-model` artifact
has no `/api/probes` mapping (`scripts/lib/probe_to_api.jq` maps `endpoints` and `ws_race`); keep
it under `experiments/probes/` with `--out`.

Limits: queue priority after an amend is not directly observable without a fill, so the report
gives the venue's own markers (id, creation time). Hyperliquid native `modify` is not measured
(the shared signing codec has no modify action). A SIGKILL or power loss skips cleanup: the next
run refuses to start while orders rest on the symbol.

