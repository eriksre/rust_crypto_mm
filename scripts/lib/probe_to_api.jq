# Maps an `mm probe endpoints --json` or `mm probe ws-race --json` artifact to the row list
# accepted by the control plane's POST /api/probes (`probes` array).
#
# This file is the single owner of that translation. It searches the artifact for report objects
# by shape (EndpointReport: has `url` + `per_ip`; RaceReport: has `contenders` + `contested_keys`),
# so the top-level wrapper of the CLI output may change without touching this file.
#
# Inputs: --arg kind endpoints|ws_race
# Output: {"rows": [...], "skipped": [{"reason": ..., "endpoint": ...}]}
#   `skipped` lists reports that cannot become a row (no IP was ever resolved) so the caller can
#   report them instead of silently dropping them.

# serde's default VenueId form ("BinanceFutures", "DydxV4") -> VenueId::as_str() ("binance-futures",
# "dydx-v4"), so probe rows join with telemetry rows. Already-kebab names pass through unchanged.
def venue_id($v):
  if $v == null then "custom"
  elif ($v | test("^[A-Z]")) then ($v | gsub("(?<a>[a-z0-9])(?<b>[A-Z])"; "\(.a)-\(.b)") | ascii_downcase)
  else $v end;

def ip_of($addr):
  if $addr == null then null
  elif ($addr | startswith("[")) then ($addr | ltrimstr("[") | split("]")[0])
  elif ($addr | test("^[0-9.]+:[0-9]+$")) then ($addr | split(":")[0])
  else $addr end;

def ms($summary): if $summary == null then null else ($summary.p50_ns / 1000000) end;

def edge_pop($fp):
  if $fp == null or $fp.edge == null then null
  else ($fp.edge) as $e
    | if ($e.colo // $e.pop) != null then ($e.colo // $e.pop)
      elif ($e.provider // "unknown") == "unknown" then null
      else $e.provider end
  end;

def failure_text($failures):
  if ($failures | length) == 0 then "no successful samples"
  else [$failures[] | "\(.stage) \(.kind): \(.detail)"] | unique | join("; ") | .[0:500] end;

def endpoint_rows:
  [.. | objects | select(has("url") and has("per_ip"))] as $reports
  | {
      rows: [
        $reports[] as $r
        | $r.per_ip[]
        | {
            venue: venue_id($r.venue),
            endpoint: $r.url,
            ip: ip_of(.addr),
            tcp_p50_ms: ms(.tcp_connect),
            tls_p50_ms: ms(.tls_handshake),
            origin_p50_ms: ms(.http_warm),
            status_code: (.http_status // .ws_upgrade_status),
            edge_pop: edge_pop(.fingerprint),
            ws_win_pct: null,
            ws_lead_p50_us: null,
            error: (if .tcp_connect == null then failure_text(.failures // []) else null end)
          }
      ],
      skipped: [
        $reports[] | select((.per_ip | length) == 0)
        | {endpoint: .url, reason: (if .dns_error != null then "dns \(.dns_error.kind): \(.dns_error.detail)" else "no IPs resolved" end)}
      ]
    };

def contender_endpoint($c):
  if $c.endpoint == null then $c.label
  elif $c.endpoint.kind == "url" then $c.endpoint.url
  elif ($c.endpoint.host // null) != null then $c.endpoint.host
  else $c.label end;

def race_rows:
  [.. | objects | select(has("contenders") and has("contested_keys"))] as $races
  | {
      rows: [
        $races[] as $race
        | $race.contenders[]
        | select(.addr != null)
        | {
            venue: venue_id($race.venue),
            endpoint: contender_endpoint(.),
            ip: ip_of(.addr),
            tcp_p50_ms: null,
            tls_p50_ms: null,
            origin_p50_ms: null,
            status_code: null,
            edge_pop: null,
            ws_win_pct: (if .race.win_rate == null then null else .race.win_rate * 100 end),
            ws_lead_p50_us: (.race.lead.p50_us // null),
            error: (if .race.win_rate == null then (.conn.last_error // "no contested keys delivered") else null end)
          }
      ],
      skipped: [
        $races[] as $race | $race.contenders[] | select(.addr == null)
        | {endpoint: contender_endpoint(.), reason: (.conn.last_error // "contender never connected")}
      ]
    };

if $kind == "endpoints" then endpoint_rows
elif $kind == "ws_race" then race_rows
else error("probe_to_api.jq: kind must be endpoints or ws_race, got \($kind)") end
