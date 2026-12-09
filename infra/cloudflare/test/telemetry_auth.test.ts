import { env, exports } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import worker from "../src/index";
import { packStatementGroups } from "../src/d1_batch";

// Must match MM_API_TOKEN in vitest.config.ts.
const TOKEN = "test-token-0123456789abcdef";

type Json = Record<string, any>;

async function api(path: string, init: { method?: string; body?: unknown } = {}) {
  const res = await exports.default.fetch(
    new Request(`https://control-plane.test${path}`, {
      method: init.method ?? "GET",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${TOKEN}` },
      body: init.body === undefined ? undefined : JSON.stringify(init.body),
    })
  );
  return { status: res.status, body: (await res.json()) as Json };
}

function snapshot(host: string, venue: string, tsMs: number, accepted: number): Json {
  return {
    ts_ms: tsMs,
    host,
    venue,
    accepted,
    dups: 0,
    dedup_pct: 0,
    parse_errors: 0,
    parse_p50_us: 1,
    saved_p95_us: 1,
    exchange_lag_p50_ms: 1,
  };
}

function risk(host: string, tsMs: number, pnl: number): Json {
  return {
    ts_ms: tsMs,
    host,
    halted: false,
    halt_reason: null,
    gross_notional_usd: 0,
    net_notional_usd: 0,
    daily_pnl_usd: pnl,
  };
}

function markout(tsMs: number): Json {
  return {
    ts_ms: tsMs,
    venue: "gate-futures",
    symbol: "TS-USDT",
    side: "BUY",
    fills: 1,
    gross_edge_bps: 0,
    net_1s_bps: 0,
    net_10s_bps: 0,
    net_60s_bps: 0,
    realized_pnl_usd: 0,
  };
}

describe("telemetry timestamps", () => {
  it("rejects non-millisecond timestamps so they can never freeze the latest-state tables", async () => {
    const host = "ts-unit-host";
    const nowMs = Date.now() - 1000;
    const wrongUnits = [nowMs * 1000, Math.floor(nowMs / 1000)]; // microseconds, seconds
    for (const ts of wrongUnits) {
      for (const body of [
        { snapshots: [snapshot(host, "binance-futures", ts, 1)] },
        { risk: [risk(host, ts, 1)] },
        { markouts: [markout(ts)] },
      ]) {
        const res = await api("/api/telemetry", { method: "POST", body });
        expect(res.status, JSON.stringify(res.body)).toBe(400);
      }
    }

    // A correct producer is not shadowed by the rejected far-future rows.
    const ok = await api("/api/telemetry", {
      method: "POST",
      body: { snapshots: [snapshot(host, "binance-futures", nowMs, 42)], risk: [risk(host, nowMs, 7.5)] },
    });
    expect(ok.status, JSON.stringify(ok.body)).toBe(200);
    const overview = await api("/api/overview");
    const venueRow = overview.body.venues.find((v: Json) => v.host === host);
    expect(venueRow).toMatchObject({ ts_ms: nowMs, accepted: 42 });
    expect(overview.body.risk.find((r: Json) => r.host === host)).toMatchObject({ ts_ms: nowMs, daily_pnl_usd: 7.5 });
  });

  it("lands a batch that spans several D1 batches with every latest-state row in place", async () => {
    // 49 snapshot pairs + 1 markout + 1 risk pair = 101 statements: the risk pair straddles the
    // 100-statement D1 batch boundary.
    const host = "chunk-host";
    const tsMs = Date.now() - 5000;
    const snapshots = Array.from({ length: 49 }, (_, i) => snapshot(host, `chunk-venue-${i}`, tsMs, i));
    const res = await api("/api/telemetry", {
      method: "POST",
      body: { snapshots, markouts: [markout(tsMs)], risk: [risk(host, tsMs, -3.25)] },
    });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const overview = await api("/api/overview");
    expect(overview.body.venues.filter((v: Json) => v.host === host)).toHaveLength(49);
    expect(overview.body.risk.find((r: Json) => r.host === host)).toMatchObject({ ts_ms: tsMs, daily_pnl_usd: -3.25 });
  });
});

describe("D1 statement packing", () => {
  it("never splits a group across batches and keeps every batch within the limit", () => {
    const groups = [["s0a", "s0b"], ["m1"], ["s2a", "s2b"], ["m3"], ["r4a", "r4b"]];
    const batches = packStatementGroups(groups, 4);
    expect(batches.flat()).toEqual(groups.flat());
    for (const batch of batches) {
      expect(batch.length).toBeLessThanOrEqual(4);
    }
    for (const group of groups) {
      const holding = batches.filter((b) => group.some((s) => b.includes(s)));
      expect(holding, `group ${group.join(",")} split across batches`).toHaveLength(1);
    }
  });

  it("refuses a group larger than one batch instead of splitting it", () => {
    expect(() => packStatementGroups([["a", "b", "c"]], 2)).toThrow(RangeError);
  });
});

describe("MM_API_TOKEN configuration", () => {
  async function call(path: string, token: string, bearer: string): Promise<{ status: number; body: Json }> {
    const res = await worker.fetch(
      new Request(`https://control-plane.test${path}`, { headers: { Authorization: `Bearer ${bearer}` } }),
      { ...env, MM_API_TOKEN: token }
    );
    return { status: res.status, body: (await res.json()) as Json };
  }

  it("treats a token longer than any client may send as misconfigured", async () => {
    const tooLong = "x".repeat(513);
    expect((await call("/healthz", tooLong, tooLong)).body).toEqual({ ok: true, auth_configured: false });
    const res = await call("/api/overview", tooLong, tooLong);
    expect(res.status).toBe(503);
    expect(res.body.error).toBe("auth_not_configured");
  });

  it("accepts a 512-character token end to end", async () => {
    const maxLen = "y".repeat(512);
    expect((await call("/healthz", maxLen, maxLen)).body).toEqual({ ok: true, auth_configured: true });
    expect((await call("/api/knowledge", maxLen, maxLen)).status).toBe(200);
  });
});

describe("MM_INGEST_TOKEN (host producer token)", () => {
  const OPERATOR = "operator-token-0123456789abcdef";
  const INGEST = "ingest-token-0123456789abcdef";

  async function call(
    method: string,
    path: string,
    bearer: string,
    secrets: { MM_API_TOKEN?: string; MM_INGEST_TOKEN?: string } = { MM_API_TOKEN: OPERATOR, MM_INGEST_TOKEN: INGEST },
    body?: unknown
  ): Promise<{ status: number; body: Json }> {
    const res = await worker.fetch(
      new Request(`https://control-plane.test${path}`, {
        method,
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${bearer}` },
        body: body === undefined ? undefined : JSON.stringify(body),
      }),
      { ...env, MM_API_TOKEN: undefined, MM_INGEST_TOKEN: undefined, ...secrets }
    );
    return { status: res.status, body: (await res.json()) as Json };
  }

  const nowMs = Date.now() - 2000;
  const telemetryBody = { snapshots: [snapshot("ingest-host", "binance-futures", nowMs, 3)] };
  const probesBody = {
    run_id: "ingest-probe-run",
    kind: "endpoints",
    probed_at_ms: nowMs,
    host: "mm-tokyo-1",
    aws_region: "ap-northeast-1",
    probes: [{ venue: "binance-futures", endpoint: "fstream.binance.com", ip: "13.112.0.10", tcp_p50_ms: 0.4 }],
  };

  it("lets the ingest token POST telemetry and probe rows", async () => {
    const telemetry = await call("POST", "/api/telemetry", INGEST, undefined, telemetryBody);
    expect(telemetry.status, JSON.stringify(telemetry.body)).toBe(200);
    const probes = await call("POST", "/api/probes", INGEST, undefined, probesBody);
    expect(probes.status, JSON.stringify(probes.body)).toBe(200);
  });

  it("refuses the ingest token on every read and every other write", async () => {
    const refused: Array<[string, string, unknown?]> = [
      ["GET", "/api/overview"],
      ["GET", "/api/knowledge"],
      ["GET", "/api/probes"],
      ["GET", "/api/experiments"],
      ["GET", "/api/experiments/rc-test-1"],
      ["GET", "/api/telemetry"],
      ["POST", "/api/knowledge/sync", { entries: [] }],
      ["POST", "/api/experiments", { experiments: [] }],
      ["POST", "/api/no-such-route", {}],
    ];
    for (const [method, path, body] of refused) {
      const res = await call(method, path, INGEST, undefined, body);
      expect(res.status, `${method} ${path}: ${JSON.stringify(res.body)}`).toBe(403);
      expect(res.body.error).toBe("forbidden");
    }
  });

  it("keeps the operator token working on ingest and operator routes", async () => {
    expect((await call("POST", "/api/telemetry", OPERATOR, undefined, telemetryBody)).status).toBe(200);
    expect((await call("GET", "/api/overview", OPERATOR)).status).toBe(200);
    expect((await call("GET", "/api/probes", OPERATOR)).status).toBe(200);
    // Without MM_INGEST_TOKEN configured, existing setups behave exactly as before.
    const operatorOnly = { MM_API_TOKEN: OPERATOR };
    expect((await call("GET", "/api/knowledge", OPERATOR, operatorOnly)).status).toBe(200);
    expect((await call("POST", "/api/telemetry", INGEST, operatorOnly, telemetryBody)).status).toBe(401);
  });

  it("rejects an unknown bearer with 401 on ingest routes", async () => {
    const res = await call("POST", "/api/telemetry", "wrong-token-0123456789abcdef", undefined, telemetryBody);
    expect(res.status).toBe(401);
  });

  it("fails closed when MM_INGEST_TOKEN is set but unusable", async () => {
    for (const ingest of ["too-short", "z".repeat(513), OPERATOR]) {
      const secrets = { MM_API_TOKEN: OPERATOR, MM_INGEST_TOKEN: ingest };
      for (const [method, path, bearer] of [
        ["GET", "/api/overview", OPERATOR],
        ["POST", "/api/telemetry", ingest],
      ] as const) {
        const res = await call(method, path, bearer, secrets, method === "POST" ? telemetryBody : undefined);
        expect(res.status, `${ingest.slice(0, 12)} ${method} ${path}`).toBe(503);
        expect(res.body.error).toBe("auth_not_configured");
      }
      expect((await call("GET", "/healthz", OPERATOR, secrets)).body).toEqual({ ok: true, auth_configured: false });
    }
  });
});
