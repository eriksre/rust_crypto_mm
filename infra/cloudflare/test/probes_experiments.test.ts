import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vitest";

// Must match MM_API_TOKEN in vitest.config.ts.
const TOKEN = "test-token-0123456789abcdef";
const BASE_MS = Date.now() - 60 * 60 * 1000;
const GIT_SHA = "bc68535f0e1d2c3b4a5968778695a4b3c2d1e0f9";

type Json = Record<string, any>;

async function api(path: string, init: { method?: string; body?: unknown; token?: string | null } = {}) {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  const token = init.token === undefined ? TOKEN : init.token;
  if (token !== null) {
    headers.Authorization = `Bearer ${token}`;
  }
  const res = await exports.default.fetch(
    new Request(`https://control-plane.test${path}`, {
      method: init.method ?? "GET",
      headers,
      body: init.body === undefined ? undefined : JSON.stringify(init.body),
    })
  );
  return { status: res.status, body: (await res.json()) as Json };
}

function probeRun(overrides: Json = {}): Json {
  return {
    run_id: "probe-run-a",
    kind: "endpoints",
    probed_at_ms: BASE_MS,
    host: "mm-tokyo-1",
    aws_region: "ap-northeast-1",
    probes: [
      {
        venue: "binance-futures",
        endpoint: "fstream.binance.com",
        ip: "13.112.0.10",
        tcp_p50_ms: 0.42,
        tls_p50_ms: 1.3,
        origin_p50_ms: 0.9,
        status_code: 200,
        edge_pop: null,
      },
      {
        venue: "okx",
        endpoint: "wsaws.okx.com",
        ip: "52.68.0.1",
        error: "connect timeout after 2000ms",
      },
    ],
    ...overrides,
  };
}

function singleProbe(runId: string, probedAtMs: number, venue: string, tcpMs: number): Json {
  return probeRun({
    run_id: runId,
    probed_at_ms: probedAtMs,
    probes: [{ venue, endpoint: `${venue}.example.com`, ip: "10.0.0.7", tcp_p50_ms: tcpMs }],
  });
}

function experiment(overrides: Json = {}): Json {
  return {
    run_id: "rc-test-1",
    ts_ms: BASE_MS,
    git_sha: GIT_SHA,
    kind: "research_cycle",
    venue: "gate-futures",
    symbol: "BTC-USDT",
    dataset: "recordings/r2/ticks/mm-tokyo-1@sha256:abcd",
    oos_ic: 0.031,
    net_bps: -0.8,
    verdict: "REJECT",
    verdict_reasons: ["stressed net pnl <= 0"],
    summary: { steps: { inspect: "ok" } },
    ...overrides,
  };
}

describe("probe ingestion and listing", () => {
  it("refuses requests without a valid bearer token", async () => {
    expect((await api("/api/probes", { method: "POST", body: probeRun(), token: null })).status).toBe(401);
    expect((await api("/api/probes?view=latest", { token: "wrong-token-0123456789" })).status).toBe(401);
  });

  it("stores measurements and explicit failures, and re-posting a run is a no-op", async () => {
    const first = await api("/api/probes", { method: "POST", body: probeRun() });
    expect(first.status).toBe(200);
    expect(first.body).toMatchObject({ received: 2, inserted: 2, duplicates: 0 });

    const again = await api("/api/probes", { method: "POST", body: probeRun() });
    expect(again.body).toMatchObject({ received: 2, inserted: 0, duplicates: 2 });

    const history = await api("/api/probes?view=history&limit=500");
    const runRows = history.body.rows.filter((r: Json) => r.run_id === "probe-run-a");
    expect(runRows).toHaveLength(2);

    const latest = await api("/api/probes?view=latest&venue=okx");
    expect(latest.body.rows).toHaveLength(1);
    // A failed probe keeps NULL latency (not 0) and carries its error.
    expect(latest.body.rows[0]).toMatchObject({
      ip: "52.68.0.1",
      tcp_p50_ms: null,
      error: "connect timeout after 2000ms",
    });
  });

  it("keeps the latest view at the newest probe even when an older run arrives late", async () => {
    const venue = "bybit-latest-test";
    await api("/api/probes", { method: "POST", body: singleProbe("lt-a", BASE_MS, venue, 0.42) });
    await api("/api/probes", { method: "POST", body: singleProbe("lt-b", BASE_MS + 60_000, venue, 0.3) });
    await api("/api/probes", { method: "POST", body: singleProbe("lt-c", BASE_MS - 60_000, venue, 9.9) });

    const latest = await api(`/api/probes?view=latest&venue=${venue}`);
    expect(latest.body.rows).toHaveLength(1);
    expect(latest.body.rows[0]).toMatchObject({ run_id: "lt-b", tcp_p50_ms: 0.3 });

    const history = await api(`/api/probes?venue=${venue}`);
    expect(history.body.rows.map((r: Json) => r.run_id)).toEqual(["lt-b", "lt-a", "lt-c"]);
  });

  it("pages history newest-first without gaps or repeats", async () => {
    const venue = "paging-test";
    for (const [i, runId] of ["pg-1", "pg-2", "pg-3", "pg-4", "pg-5"].entries()) {
      await api("/api/probes", { method: "POST", body: singleProbe(runId, BASE_MS + i * 1000, venue, 1 + i) });
    }

    const seen: string[] = [];
    let query = `/api/probes?venue=${venue}&limit=2`;
    for (let page = 0; page < 10; page++) {
      const res = await api(query);
      expect(res.status).toBe(200);
      seen.push(...res.body.rows.map((r: Json) => r.run_id));
      const cursor = res.body.next_cursor;
      if (cursor === null) break;
      query = `/api/probes?venue=${venue}&limit=2&before_ts_ms=${cursor.before_ts_ms}&before_id=${cursor.before_id}`;
    }
    expect(seen).toEqual(["pg-5", "pg-4", "pg-3", "pg-2", "pg-1"]);
  });

  it("rejects malformed probe runs before writing anything", async () => {
    const venue = "invalid-test";
    const valid = singleProbe("bad-run", BASE_MS, venue, 1.0);
    const cases: Json[] = [
      { ...valid, probes: [{ venue, endpoint: "x.example.com", ip: "10.0.0.1" }] }, // no measurement, no error
      { ...valid, probed_at_ms: Math.floor(BASE_MS / 1000) }, // seconds, not ms
      { ...valid, probes: [{ venue, endpoint: "x.example.com", ip: "not-an-ip", tcp_p50_ms: 1 }] },
      { ...valid, probes: [{ venue, endpoint: "x.example.com", ip: "10.0.0.1", tcp_p50_ms: -1 }] },
      { ...valid, kind: "markets" },
      { ...valid, probes: [] },
      { ...valid, probes: Array.from({ length: 501 }, () => valid.probes[0]) },
    ];
    for (const body of cases) {
      const res = await api("/api/probes", { method: "POST", body });
      expect(res.status, JSON.stringify(res.body)).toBe(400);
    }
    const latest = await api(`/api/probes?view=latest&venue=${venue}`);
    expect(latest.body.rows).toHaveLength(0);
  });

  it("rejects a run that repeats a (venue, endpoint, ip) key instead of storing two versions of it", async () => {
    const venue = "dup-key-test";
    const row = { venue, endpoint: "dup.example.com", ip: "10.0.0.9", tcp_p50_ms: 1.0 };
    const res = await api("/api/probes", {
      method: "POST",
      body: probeRun({ run_id: "dup-run", probes: [row, { ...row, tcp_p50_ms: 2.0 }] }),
    });
    expect(res.status, JSON.stringify(res.body)).toBe(400);
    expect(res.body.message).toContain("probes[1]");
    expect((await api(`/api/probes?view=latest&venue=${venue}`)).body.rows).toHaveLength(0);
    expect((await api(`/api/probes?venue=${venue}`)).body.rows).toHaveLength(0);
  });

  it("lists measured IPs fastest-first and failed IPs last, so a capped list keeps the healthy ones", async () => {
    // Sorts before every other test venue, so the overview shows it first too.
    const venue = "a-null-order";
    const failed = [1, 2, 3].map((i) => ({
      venue,
      endpoint: "nulls.example.com",
      ip: `10.9.0.${i}`,
      error: "connect timeout after 2000ms",
    }));
    const healthy = [
      { venue, endpoint: "nulls.example.com", ip: "10.8.0.2", tcp_p50_ms: 2.5 },
      { venue, endpoint: "nulls.example.com", ip: "10.8.0.1", tcp_p50_ms: 0.7 },
    ];
    const posted = await api("/api/probes", {
      method: "POST",
      body: probeRun({ run_id: "null-order-run", probes: [...failed, ...healthy] }),
    });
    expect(posted.status, JSON.stringify(posted.body)).toBe(200);

    const top = await api(`/api/probes?view=latest&venue=${venue}&limit=3`);
    expect(top.body.truncated).toBe(true);
    expect(top.body.rows.map((r: Json) => r.tcp_p50_ms)).toEqual([0.7, 2.5, null]);

    const overview = await api("/api/overview");
    const shown = overview.body.probes.latest.filter((r: Json) => r.venue === venue);
    expect(shown.map((r: Json) => r.tcp_p50_ms)).toEqual([0.7, 2.5, null, null, null]);
  });

  it("reports every region with its row count, even when the rows themselves are capped or filtered", async () => {
    await api("/api/probes", {
      method: "POST",
      body: probeRun({
        run_id: "region-count-run",
        host: "mm-seoul-1",
        aws_region: "zz-region-9",
        probes: [
          { venue: "zz-venue", endpoint: "zz.example.com", ip: "10.7.0.1", tcp_p50_ms: 30 },
          { venue: "zz-venue", endpoint: "zz.example.com", ip: "10.7.0.2", error: "dns timeout" },
        ],
      }),
    });
    // limit=1 in another region: the capped list cannot contain zz-region-9, the region list must.
    const res = await api("/api/probes?view=latest&aws_region=ap-northeast-1&limit=1");
    expect(res.body.rows.every((r: Json) => r.aws_region === "ap-northeast-1")).toBe(true);
    expect(res.body.regions).toContainEqual({ aws_region: "zz-region-9", rows: 2 });
    expect(res.body.regions.map((r: Json) => r.aws_region)).toContain("ap-northeast-1");
  });

  it("rejects cursors on the latest view and half-specified cursors", async () => {
    expect((await api("/api/probes?view=latest&before_ts_ms=1&before_id=1")).status).toBe(400);
    expect((await api("/api/probes?before_ts_ms=1")).status).toBe(400);
  });
});

describe("experiment ledger", () => {
  it("records runs once and never overwrites an existing run_id", async () => {
    const posted = await api("/api/experiments", {
      method: "POST",
      body: { runs: [experiment({ run_id: "imm-1" }), experiment({ run_id: "imm-2", verdict: "UNGATED", verdict_reasons: [] })] },
    });
    expect(posted.body).toMatchObject({ received: 2, inserted: 2, duplicates: 0 });

    const rewrite = await api("/api/experiments", {
      method: "POST",
      body: { runs: [experiment({ run_id: "imm-1", verdict: "PASS", verdict_reasons: [] })] },
    });
    expect(rewrite.body).toMatchObject({ inserted: 0, duplicates: 1 });

    const detail = await api("/api/experiments/imm-1");
    expect(detail.status).toBe(200);
    expect(detail.body.run).toMatchObject({
      verdict: "REJECT",
      verdict_reasons: ["stressed net pnl <= 0"],
      summary: { steps: { inspect: "ok" } },
    });
  });

  it("requires reasons for REJECT and ERROR and forbids them for PASS and UNGATED", async () => {
    const cases: Json[] = [
      experiment({ run_id: "vr-1", verdict: "REJECT", verdict_reasons: [] }),
      experiment({ run_id: "vr-2", verdict: "ERROR", verdict_reasons: undefined }),
      experiment({ run_id: "vr-3", verdict: "PASS", verdict_reasons: ["looks good"] }),
      experiment({ run_id: "vr-4", verdict: "MAYBE" }),
      experiment({ run_id: "vr-5", oos_ic: 1.5 }),
      experiment({ run_id: "vr-6", git_sha: "not-a-sha" }),
      experiment({ run_id: "vr-7", kind: "astrology" }),
      experiment({ run_id: "vr-8", summary: "not an object" }),
    ];
    for (const run of cases) {
      const res = await api("/api/experiments", { method: "POST", body: { runs: [run] } });
      expect(res.status, JSON.stringify(res.body)).toBe(400);
    }
    const dupInBatch = await api("/api/experiments", {
      method: "POST",
      body: { runs: [experiment({ run_id: "vr-dup" }), experiment({ run_id: "vr-dup" })] },
    });
    expect(dupInBatch.status).toBe(400);
    expect((await api("/api/experiments/vr-1")).status).toBe(404);
  });

  it("stores a batch of near-limit summaries intact, however much they escape", async () => {
    // Quotes and backslashes double in size each time they are JSON-encoded: 15 summaries of ~57 KiB
    // stay under the body cap but would exceed D1's 1 MB bound-value limit if encoded twice.
    const filler = '"quoted" \\path\\ '.repeat(2900);
    const runs = Array.from({ length: 15 }, (_, i) =>
      experiment({ run_id: `big-${i}`, verdict: "UNGATED", verdict_reasons: [], summary: { i, notes: filler } })
    );
    const posted = await api("/api/experiments", { method: "POST", body: { runs } });
    expect(posted.status, JSON.stringify(posted.body)).toBe(200);
    expect(posted.body).toMatchObject({ received: 15, inserted: 15, duplicates: 0 });

    const detail = await api("/api/experiments/big-14");
    expect(detail.body.run.summary).toEqual({ i: 14, notes: filler });
  });

  it("rejects a batch body above the experiments cap with 413 and stores nothing", async () => {
    const notes = "n".repeat(60 * 1024);
    const runs = Array.from({ length: 16 }, (_, i) =>
      experiment({ run_id: `too-big-${i}`, verdict: "UNGATED", verdict_reasons: [], summary: { notes } })
    );
    const res = await api("/api/experiments", { method: "POST", body: { runs } });
    expect(res.status, JSON.stringify(res.body)).toBe(413);
    expect((await api("/api/experiments/too-big-0")).status).toBe(404);
  });

  it("filters by verdict and symbol and pages newest-first", async () => {
    const symbol = "FILTER-USDT";
    await api("/api/experiments", {
      method: "POST",
      body: {
        runs: [
          experiment({ run_id: "f-1", symbol, ts_ms: BASE_MS + 1, verdict: "PASS", verdict_reasons: [] }),
          experiment({ run_id: "f-2", symbol, ts_ms: BASE_MS + 2 }),
          experiment({ run_id: "f-3", symbol, ts_ms: BASE_MS + 3, kind: "signal_mine", verdict: "UNGATED", verdict_reasons: [] }),
        ],
      },
    });

    const passes = await api(`/api/experiments?symbol=${symbol}&verdict=pass`);
    expect(passes.body.rows.map((r: Json) => r.run_id)).toEqual(["f-1"]);

    const first = await api(`/api/experiments?symbol=${symbol}&limit=2`);
    expect(first.body.rows.map((r: Json) => r.run_id)).toEqual(["f-3", "f-2"]);
    const c = first.body.next_cursor;
    const second = await api(`/api/experiments?symbol=${symbol}&limit=2&before_ts_ms=${c.before_ts_ms}&before_id=${c.before_id}`);
    expect(second.body.rows.map((r: Json) => r.run_id)).toEqual(["f-1"]);
    expect(second.body.next_cursor).toBeNull();
    // List rows stay light; the full summary is only on the detail route.
    expect(second.body.rows[0].summary).toBeUndefined();
  });
});

describe("overview and dashboard", () => {
  it("includes latest probes and recent experiments in /api/overview", async () => {
    await api("/api/probes", { method: "POST", body: probeRun({ run_id: "ov-probe" }) });
    await api("/api/experiments", {
      method: "POST",
      body: { runs: [experiment({ run_id: "ov-exp", ts_ms: Date.now() })] },
    });

    const overview = await api("/api/overview");
    expect(overview.status).toBe(200);
    const venues = overview.body.probes.latest.map((r: Json) => r.venue);
    expect(venues).toEqual(expect.arrayContaining(["binance-futures", "okx"]));
    expect(overview.body.experiments.recent[0]).toMatchObject({
      run_id: "ov-exp",
      verdict: "REJECT",
      verdict_reasons: ["stressed net pnl <= 0"],
    });
  });

  it("serves the operator UI with a strict CSP and both research tabs", async () => {
    const res = await exports.default.fetch(new Request("https://control-plane.test/"));
    expect(res.status).toBe(200);
    expect(res.headers.get("Content-Security-Policy")).toContain("default-src 'none'");
    const html = await res.text();
    expect(html).toContain('id="tab-endpoints"');
    expect(html).toContain('id="tab-experiments"');
    expect(html).not.toContain("innerHTML");
    // origin_p50_ms is the keep-alive HTTP time to first byte (TCP RTT included), not an origin leg.
    expect(html).toContain("Warm TTFB p50 (ms)");
    expect(html).not.toContain("Origin p50");
  });
});
