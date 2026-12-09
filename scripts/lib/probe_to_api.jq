# Maps an `mm probe endpoints --json` or `mm probe ws-race --json` artifact to the row list
# accepted by the control plane's POST /api/probes (`probes` array).
#
# This file is the single owner of that translation. It reads the report at its known path: the
# `mm-probe` envelope keeps it under `.report` (`.report.endpoints` for endpoints, `.report` itself
# for ws-race); a bare report (no envelope) is read from the top level. Any other shape is an error.
#
# Inputs: --arg kind endpoints|ws_race
# Output: {"rows": [...], "skipped": [{"reason": ..., "endpoint": ...}]}
#   `skipped` lists what cannot become a row (no IP was ever resolved, or a repeated
#   (venue, endpoint, ip) key) so the caller can report it instead of silently dropping it.

# Values the Worker stores as identifier tokens (TOKEN_RE in infra/cloudflare/src/index.ts).
def token_re: "^[A-Za-z0-9][A-Za-z0-9._:@/+=-]*$";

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

# Edge POPs come from venue/CDN response headers, so they are untrusted text: a chained proxy can
# send `NRT57-P3, IAD89-C1`. Keep the leading token (the POP nearest the prober), cut to the
# Worker's 64-char limit; if no token remains, fall back to the edge provider name, else null.
def edge_pop($fp):
  def leading_token:
    if type != "string" then null
    else (capture("^\\s*(?<t>[A-Za-z0-9][A-Za-z0-9._:@/+=-]*)") // null) | if . == null then null else .t[0:64] end
    end;
  if $fp == null or $fp.edge == null then null
  else ($fp.edge) as $e
    | (($e.colo // $e.pop) | leading_token) as $pop
    | if $pop != null then $pop
      elif ($e.provider // "unknown") == "unknown" then null
      elif ($e.provider | test(token_re)) then $e.provider[0:64]
      else null end
  end;

def failure_text($failures):
  if ($failures | length) == 0 then "no successful samples"
  else [$failures[] | "\(.stage) \(.kind): \(.detail)"] | unique | join("; ") | .[0:500] end;

# The control plane keys a run's rows by (venue, endpoint, ip) and rejects a request that repeats
# one. Keep the first row per key and report the rest as skipped.
def unique_rows:
  reduce .rows[] as $row ({rows: [], skipped: .skipped, seen: {}};
    ([$row.venue, $row.endpoint, $row.ip] | tojson) as $key
    | if .seen[$key] then
        .skipped += [{endpoint: $row.endpoint,
                      reason: "duplicate (venue, endpoint, ip) = (\($row.venue), \($row.endpoint), \($row.ip)) in one run; first row kept"}]
      else .rows += [$row] | .seen[$key] = true end)
  | {rows, skipped};

def endpoint_reports:
  (if type == "object" then (.report.endpoints? // .endpoints) else null end) as $reports
  | if ($reports | type) == "array" then $reports
    else error("probe_to_api.jq: no endpoints list at .report.endpoints or .endpoints; is this an `mm probe endpoints --json` artifact?") end;

def endpoint_rows:
  endpoint_reports as $reports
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
    }
  | unique_rows;

def race_report:
  (if type == "object" then (.report // .) else null end) as $race
  | if ($race | type) == "object" and ($race | has("contenders") and has("contested_keys")) then $race
    else error("probe_to_api.jq: no race report at .report or the top level; is this an `mm probe ws-race --json` artifact?") end;

def base_endpoint($c):
  if $c.endpoint == null then $c.label
  elif $c.endpoint.kind == "url" then $c.endpoint.url
  elif ($c.endpoint.host // null) != null then $c.endpoint.host
  else $c.label end;

def race_rows:
  race_report as $race
  # With --conns-per-endpoint > 1, several contenders share one endpoint and IP; only the `#<k>`
  # of their labels (`<host>[@ip]#<k>`) tells them apart. Adapter contenders are keyed by label.
  # A `--urls` label omits the URL path, so two URLs on one host would share labels; those keep
  # the full URL and add `#<k>`.
  | ([$race.contenders[] | select(.addr != null) | [base_endpoint(.), ip_of(.addr)] | tojson]
     | group_by(.) | map(select(length > 1) | .[0]) | INDEX(.)) as $shared
  | def contender_endpoint($c):
      if $shared[[base_endpoint($c), ip_of($c.addr)] | tojson] | not then base_endpoint($c)
      elif $c.endpoint.kind == "url" then "\(base_endpoint($c))#\($c.label | split("#") | last)"
      else $c.label end;
    {
      rows: [
        $race.contenders[]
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
            error: (if .race.win_rate == null then ((.conn.last_error // "no contested keys delivered") | .[0:500]) else null end)
          }
      ],
      skipped: [
        $race.contenders[] | select(.addr == null)
        | {endpoint: base_endpoint(.), reason: (.conn.last_error // "contender never connected")}
      ]
    }
  | unique_rows;

if $kind == "endpoints" then endpoint_rows
elif $kind == "ws_race" then race_rows
else error("probe_to_api.jq: kind must be endpoints or ws_race, got \($kind)") end
