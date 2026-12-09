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
| `mm probe exec-model` | How does each venue's order entry behave: REST vs WS-API round trip, single vs batch paths, rate-limit headers, server clock? |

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
