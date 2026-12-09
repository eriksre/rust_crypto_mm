/**
 * rust_crypto_mm Cloudflare Control Plane Worker
 *
 * Offloads all telemetry ingestion, R2 recording visibility, epistemic knowledge base browsing,
 * endpoint probe history, the research experiment ledger, and operator dashboards off the
 * latency-sensitive EC2 trading host.
 *
 * Security invariants:
 * - Fail-closed authentication: all /api/* routes return 503 unless MM_API_TOKEN is 16..512 chars
 *   (and MM_INGEST_TOKEN, when set, is 16..512 chars and differs from MM_API_TOKEN).
 * - Two bearer scopes: MM_API_TOKEN reaches every route; the optional MM_INGEST_TOKEN (for trading
 *   hosts) reaches only INGEST_ROUTES and gets 403 everywhere else.
 * - Constant-time bearer token check via SHA-256 + crypto.subtle.timingSafeEqual.
 * - Strict body size, array length, string length, and numeric bounds validation at every boundary.
 * - Parameterized D1 queries only; HTML dashboard renders all untrusted strings via textContent.
 */

import { packStatementGroups } from "./d1_batch";

export interface Env {
  DB: D1Database;
  TICKS_BUCKET: R2Bucket;
  /** Operator token: every /api route. Required; without it the API fails closed. */
  MM_API_TOKEN?: string;
  /** Optional host-producer token: only INGEST_ROUTES. A host holding it cannot read anything. */
  MM_INGEST_TOKEN?: string;
}

/** The only `METHOD /path` pairs MM_INGEST_TOKEN may call: what a trading host publishes. */
const INGEST_ROUTES: ReadonlySet<string> = new Set(["POST /api/telemetry", "POST /api/probes"]);

type KnowledgeStatus = "MEASURED" | "ASSUMPTION" | "HYPOTHESIS" | "REFUTED";
type MarkoutSide = "BUY" | "SELL" | "BOTH";

interface TelemetrySnapshotInput {
  ts_ms: number;
  host: string;
  venue: string;
  accepted: number;
  dups: number;
  dedup_pct: number;
  parse_errors: number;
  parse_p50_us: number;
  saved_p95_us: number;
  exchange_lag_p50_ms: number;
}

interface MarkoutSummaryInput {
  ts_ms: number;
  venue: string;
  symbol: string;
  side: MarkoutSide;
  fills: number;
  gross_edge_bps: number;
  net_1s_bps: number;
  net_10s_bps: number;
  net_60s_bps: number;
  realized_pnl_usd: number;
}

interface RiskStateInput {
  ts_ms: number;
  host: string;
  halted: boolean;
  halt_reason: string | null;
  gross_notional_usd: number;
  net_notional_usd: number;
  daily_pnl_usd: number;
}

interface TelemetryBatchPayload {
  snapshots: TelemetrySnapshotInput[];
  markouts: MarkoutSummaryInput[];
  risk: RiskStateInput[];
}

interface KnowledgeEntryInput {
  id: string;
  status: KnowledgeStatus;
  title: string;
  body: string;
  evidence_ref: string;
  updated_at: number;
}

const VALID_KNOWLEDGE_STATUSES: ReadonlySet<string> = new Set<KnowledgeStatus>([
  "MEASURED",
  "ASSUMPTION",
  "HYPOTHESIS",
  "REFUTED",
]);

const VALID_MARKOUT_SIDES: ReadonlySet<string> = new Set<MarkoutSide>([
  "BUY",
  "SELL",
  "BOTH",
]);

type ProbeKind = "endpoints" | "ws_race";
type ExperimentVerdict = "PASS" | "REJECT" | "UNGATED" | "ERROR";

const VALID_PROBE_KINDS: ReadonlySet<string> = new Set<ProbeKind>(["endpoints", "ws_race"]);

/** PASS / REJECT mirror `mm_metrics::PromotionVerdict`; UNGATED = no gate evaluated; ERROR = run failed. */
const VALID_EXPERIMENT_VERDICTS: ReadonlySet<string> = new Set<ExperimentVerdict>([
  "PASS",
  "REJECT",
  "UNGATED",
  "ERROR",
]);

/**
 * Producers of experiment rows. `research_cycle` rows reuse the `mm ledger` run_id (UUIDv7) of the
 * cycle that produced them; `signal_mine` / `replay_stress` rows are that cycle's per-step results.
 */
const VALID_EXPERIMENT_KINDS: ReadonlySet<string> = new Set([
  "research_cycle",
  "signal_mine",
  "replay_stress",
]);

const LIMITS = {
  MIN_TOKEN_LEN: 16,
  // Clients may send at most this many token characters, so a longer secret could never match.
  MAX_TOKEN_LEN: 512,
  TELEMETRY_MAX_BYTES: 256 * 1024,
  KNOWLEDGE_MAX_BYTES: 512 * 1024,
  PROBES_MAX_BYTES: 512 * 1024,
  // Kept under D1_MAX_BOUND_JSON_BYTES: the rows are bound as one JSON parameter.
  EXPERIMENTS_MAX_BYTES: 900 * 1024,
  // D1 documents a 2,000,000-byte string limit; one bound JSON parameter stays under half of it.
  D1_MAX_BOUND_JSON_BYTES: 1_000_000,
  MAX_PROBES_PER_BATCH: 500,
  MAX_EXPERIMENTS_PER_BATCH: 50,
  MAX_VERDICT_REASONS: 32,
  MAX_SUMMARY_JSON_BYTES: 64 * 1024,
  DEFAULT_PROBE_HISTORY_LIMIT: 100,
  MAX_PROBE_HISTORY_LIMIT: 500,
  DEFAULT_PROBE_LATEST_LIMIT: 500,
  MAX_PROBE_LATEST_LIMIT: 1000,
  DEFAULT_EXPERIMENT_LIMIT: 50,
  MAX_EXPERIMENT_LIMIT: 200,
  OVERVIEW_PROBE_LIMIT: 300,
  OVERVIEW_EXPERIMENT_LIMIT: 50,
  // Rejects second-resolution timestamps (a common producer bug) and far-future clocks.
  MIN_EPOCH_MS: 1_500_000_000_000,
  MAX_FUTURE_SKEW_MS: 24 * 60 * 60 * 1000,
  MAX_SNAPSHOTS_PER_BATCH: 200,
  MAX_MARKOUTS_PER_BATCH: 200,
  MAX_RISK_PER_BATCH: 50,
  MAX_KNOWLEDGE_PER_SYNC: 250,
  MAX_D1_STATEMENTS_PER_BATCH: 100,
  DEFAULT_KNOWLEDGE_LIMIT: 100,
  MAX_KNOWLEDGE_LIMIT: 200,
  OVERVIEW_MARKOUT_LIMIT: 50,
  OVERVIEW_R2_LIMIT: 50,
  R2_LIST_PAGE_SIZE: 1000,
  OVERVIEW_R2_MAX_PAGES: 20,
} as const;

const BASE_SECURITY_HEADERS: Record<string, string> = {
  "X-Content-Type-Options": "nosniff",
  "X-Frame-Options": "DENY",
  "Referrer-Policy": "no-referrer",
};

class ValidationError extends Error {
  readonly status: number;

  constructor(message: string, status = 400) {
    super(message);
    this.name = "ValidationError";
    this.status = status;
  }
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      ...BASE_SECURITY_HEADERS,
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

function htmlResponse(html: string, status = 200): Response {
  return new Response(html, {
    status,
    headers: {
      ...BASE_SECURITY_HEADERS,
      "Content-Type": "text/html; charset=utf-8",
      "Cache-Control": "no-store",
      "Content-Security-Policy":
        "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    },
  });
}

async function sha256Bytes(value: string): Promise<Uint8Array> {
  const encoded = new TextEncoder().encode(value);
  const digest = await crypto.subtle.digest("SHA-256", encoded);
  return new Uint8Array(digest);
}

/** A trimmed secret, or null when it is outside 16..512 characters (clients may send at most 512). */
function usableSecret(value: string | undefined): string | null {
  const token = value?.trim() ?? "";
  return token.length >= LIMITS.MIN_TOKEN_LEN && token.length <= LIMITS.MAX_TOKEN_LEN ? token : null;
}

type AuthConfig =
  | { ok: true; operator: string; ingest: string | null }
  | { ok: false; secret: "MM_API_TOKEN" | "MM_INGEST_TOKEN"; reason: string };

/** Reads both bearer secrets. Anything set but unusable is a misconfiguration, never ignored. */
function authConfig(env: Env): AuthConfig {
  const bounds = `${LIMITS.MIN_TOKEN_LEN}..${LIMITS.MAX_TOKEN_LEN} chars`;
  const operator = usableSecret(env.MM_API_TOKEN);
  if (operator === null) {
    return { ok: false, secret: "MM_API_TOKEN", reason: `MM_API_TOKEN is missing or not ${bounds}` };
  }
  if ((env.MM_INGEST_TOKEN?.trim() ?? "") === "") {
    return { ok: true, operator, ingest: null };
  }
  const ingest = usableSecret(env.MM_INGEST_TOKEN);
  if (ingest === null) {
    return { ok: false, secret: "MM_INGEST_TOKEN", reason: `MM_INGEST_TOKEN is set but not ${bounds}` };
  }
  if (ingest === operator) {
    // Equal tokens would give every trading host operator access, defeating the ingest scope.
    return { ok: false, secret: "MM_INGEST_TOKEN", reason: "MM_INGEST_TOKEN must differ from MM_API_TOKEN" };
  }
  return { ok: true, operator, ingest };
}

/**
 * Constant-time bearer token authentication for `route` ("METHOD /path").
 * 503 when the secrets are misconfigured, 401 for an unknown token, 403 when MM_INGEST_TOKEN is
 * used outside INGEST_ROUTES.
 */
async function authenticateRequest(request: Request, env: Env, route: string): Promise<Response | null> {
  const config = authConfig(env);
  if (!config.ok) {
    console.error(`auth_not_configured: ${config.reason}`);
    return jsonResponse(
      { error: "auth_not_configured", message: `Worker secret ${config.secret} is not configured correctly` },
      503
    );
  }

  const authHeader = request.headers.get("Authorization") ?? "";
  const prefix = "Bearer ";
  if (!authHeader.startsWith(prefix)) {
    return jsonResponse({ error: "unauthorized", message: "Missing Bearer token" }, 401);
  }

  const suppliedToken = authHeader.slice(prefix.length).trim();
  if (suppliedToken.length === 0 || suppliedToken.length > LIMITS.MAX_TOKEN_LEN) {
    return jsonResponse({ error: "unauthorized", message: "Invalid Bearer token" }, 401);
  }

  // Hashing every input produces fixed 32-byte buffers so timingSafeEqual never leaks token length.
  const [operatorHash, ingestHash, suppliedHash] = await Promise.all([
    sha256Bytes(config.operator),
    config.ingest === null ? Promise.resolve(null) : sha256Bytes(config.ingest),
    sha256Bytes(suppliedToken),
  ]);

  const subtle = crypto.subtle as SubtleCrypto & {
    timingSafeEqual(a: ArrayBufferView | ArrayBuffer, b: ArrayBufferView | ArrayBuffer): boolean;
  };

  if (subtle.timingSafeEqual(operatorHash, suppliedHash)) {
    return null;
  }
  if (ingestHash !== null && subtle.timingSafeEqual(ingestHash, suppliedHash)) {
    if (INGEST_ROUTES.has(route)) {
      return null;
    }
    return jsonResponse(
      { error: "forbidden", message: "This token may only POST /api/telemetry and /api/probes" },
      403
    );
  }
  return jsonResponse({ error: "unauthorized", message: "Invalid Bearer token" }, 401);
}

async function readBoundedJson(request: Request, maxBytes: number): Promise<unknown> {
  const contentLengthHeader = request.headers.get("Content-Length");
  if (contentLengthHeader !== null) {
    const trimmedLength = contentLengthHeader.trim();
    if (!/^\d+$/.test(trimmedLength)) {
      throw new ValidationError("Invalid Content-Length header", 400);
    }
    const parsedLength = Number(trimmedLength);
    if (!Number.isSafeInteger(parsedLength) || parsedLength < 0) {
      throw new ValidationError("Invalid Content-Length header", 400);
    }
    if (parsedLength > maxBytes) {
      throw new ValidationError(`Request body exceeds ${maxBytes} bytes limit`, 413);
    }
  }

  if (request.body === null) {
    throw new ValidationError("Request body must not be empty", 400);
  }

  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      if (value === undefined || value.byteLength === 0) {
        continue;
      }
      totalBytes += value.byteLength;
      if (totalBytes > maxBytes) {
        await reader.cancel("Request body exceeds maximum allowed size").catch(() => {});
        throw new ValidationError(`Request body exceeds ${maxBytes} bytes limit`, 413);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  if (totalBytes === 0) {
    throw new ValidationError("Request body must not be empty", 400);
  }

  const firstChunk = chunks.length === 1 ? chunks[0] : undefined;
  let combined: Uint8Array;
  if (firstChunk !== undefined) {
    combined = firstChunk;
  } else {
    combined = new Uint8Array(totalBytes);
    let offset = 0;
    for (const chunk of chunks) {
      combined.set(chunk, offset);
      offset += chunk.byteLength;
    }
  }

  let rawText: string;
  try {
    rawText = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(combined);
  } catch {
    throw new ValidationError("Request body must be valid UTF-8", 400);
  }

  try {
    return JSON.parse(rawText);
  } catch {
    throw new ValidationError("Malformed JSON payload", 400);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function requireString(obj: Record<string, unknown>, field: string, minLen: number, maxLen: number): string {
  const val = obj[field];
  if (typeof val !== "string") {
    throw new ValidationError(`Field '${field}' must be a string`);
  }
  const trimmed = val.trim();
  if (trimmed.length < minLen || trimmed.length > maxLen) {
    throw new ValidationError(`Field '${field}' length must be in ${minLen}..${maxLen}`);
  }
  return trimmed;
}

function optionalNullableString(obj: Record<string, unknown>, field: string, maxLen: number): string | null {
  const val = obj[field];
  if (val === undefined || val === null) {
    return null;
  }
  if (typeof val !== "string") {
    throw new ValidationError(`Field '${field}' must be a string or null`);
  }
  const trimmed = val.trim();
  if (trimmed.length > maxLen) {
    throw new ValidationError(`Field '${field}' length must be <= ${maxLen}`);
  }
  return trimmed.length === 0 ? null : trimmed;
}

function requireInt(obj: Record<string, unknown>, field: string, min: number, max = Number.MAX_SAFE_INTEGER): number {
  const val = obj[field];
  if (typeof val !== "number" || !Number.isInteger(val) || val < min || val > max) {
    throw new ValidationError(`Field '${field}' must be an integer in ${min}..${max}`);
  }
  return val;
}

function requireFiniteNumber(obj: Record<string, unknown>, field: string, min = -1e15, max = 1e15): number {
  const val = obj[field];
  if (typeof val !== "number" || !Number.isFinite(val) || val < min || val > max) {
    throw new ValidationError(`Field '${field}' must be a finite number in ${min}..${max}`);
  }
  return val;
}

/**
 * Every `ts_ms` must be epoch milliseconds (see requireEpochMs): a microsecond timestamp would sit
 * in the far future and, because the latest-state upserts only move forward, freeze
 * `latest_venue_telemetry` / `latest_host_risk` for that key until the end of time.
 */
function parseTelemetryBatch(raw: unknown, nowMs: number): TelemetryBatchPayload {
  if (!isRecord(raw)) {
    throw new ValidationError("Telemetry payload must be a JSON object");
  }

  const rawSnapshots = raw.snapshots ?? [];
  const rawMarkouts = raw.markouts ?? [];
  const rawRisk = raw.risk ?? [];

  if (!Array.isArray(rawSnapshots)) {
    throw new ValidationError("'snapshots' must be an array");
  }
  if (!Array.isArray(rawMarkouts)) {
    throw new ValidationError("'markouts' must be an array");
  }
  if (!Array.isArray(rawRisk)) {
    throw new ValidationError("'risk' must be an array");
  }

  if (rawSnapshots.length > LIMITS.MAX_SNAPSHOTS_PER_BATCH) {
    throw new ValidationError(`'snapshots' exceeds max batch size ${LIMITS.MAX_SNAPSHOTS_PER_BATCH}`);
  }
  if (rawMarkouts.length > LIMITS.MAX_MARKOUTS_PER_BATCH) {
    throw new ValidationError(`'markouts' exceeds max batch size ${LIMITS.MAX_MARKOUTS_PER_BATCH}`);
  }
  if (rawRisk.length > LIMITS.MAX_RISK_PER_BATCH) {
    throw new ValidationError(`'risk' exceeds max batch size ${LIMITS.MAX_RISK_PER_BATCH}`);
  }
  if (rawSnapshots.length === 0 && rawMarkouts.length === 0 && rawRisk.length === 0) {
    throw new ValidationError("At least one of 'snapshots', 'markouts', or 'risk' must be non-empty");
  }

  const snapshots: TelemetrySnapshotInput[] = rawSnapshots.map((item, idx) => {
    if (!isRecord(item)) {
      throw new ValidationError(`snapshots[${idx}] must be an object`);
    }
    return {
      ts_ms: requireEpochMs(item, "ts_ms", nowMs),
      host: requireString(item, "host", 1, 128),
      venue: requireString(item, "venue", 1, 64),
      accepted: requireInt(item, "accepted", 0),
      dups: requireInt(item, "dups", 0),
      dedup_pct: requireFiniteNumber(item, "dedup_pct", 0, 100),
      parse_errors: requireInt(item, "parse_errors", 0),
      parse_p50_us: requireFiniteNumber(item, "parse_p50_us", 0, 1e9),
      saved_p95_us: requireFiniteNumber(item, "saved_p95_us", 0, 1e9),
      exchange_lag_p50_ms: requireFiniteNumber(item, "exchange_lag_p50_ms", -600_000, 600_000),
    };
  });

  const markouts: MarkoutSummaryInput[] = rawMarkouts.map((item, idx) => {
    if (!isRecord(item)) {
      throw new ValidationError(`markouts[${idx}] must be an object`);
    }
    const rawSide = requireString(item, "side", 3, 4).toUpperCase();
    if (!VALID_MARKOUT_SIDES.has(rawSide)) {
      throw new ValidationError(`markouts[${idx}].side must be BUY, SELL, or BOTH`);
    }
    return {
      ts_ms: requireEpochMs(item, "ts_ms", nowMs),
      venue: requireString(item, "venue", 1, 64),
      symbol: requireString(item, "symbol", 1, 64),
      side: rawSide as MarkoutSide,
      fills: requireInt(item, "fills", 0),
      gross_edge_bps: requireFiniteNumber(item, "gross_edge_bps", -100_000, 100_000),
      net_1s_bps: requireFiniteNumber(item, "net_1s_bps", -100_000, 100_000),
      net_10s_bps: requireFiniteNumber(item, "net_10s_bps", -100_000, 100_000),
      net_60s_bps: requireFiniteNumber(item, "net_60s_bps", -100_000, 100_000),
      realized_pnl_usd: requireFiniteNumber(item, "realized_pnl_usd", -1e12, 1e12),
    };
  });

  const risk: RiskStateInput[] = rawRisk.map((item, idx) => {
    if (!isRecord(item)) {
      throw new ValidationError(`risk[${idx}] must be an object`);
    }
    const haltedVal = item.halted;
    if (typeof haltedVal !== "boolean") {
      throw new ValidationError(`risk[${idx}].halted must be a boolean`);
    }
    return {
      ts_ms: requireEpochMs(item, "ts_ms", nowMs),
      host: requireString(item, "host", 1, 128),
      halted: haltedVal,
      halt_reason: optionalNullableString(item, "halt_reason", 512),
      gross_notional_usd: requireFiniteNumber(item, "gross_notional_usd", 0, 1e12),
      net_notional_usd: requireFiniteNumber(item, "net_notional_usd", -1e12, 1e12),
      daily_pnl_usd: requireFiniteNumber(item, "daily_pnl_usd", -1e12, 1e12),
    };
  });

  return { snapshots, markouts, risk };
}

function parseKnowledgeSync(raw: unknown): KnowledgeEntryInput[] {
  if (!isRecord(raw) || !Array.isArray(raw.entries)) {
    throw new ValidationError("Knowledge sync payload must be an object with an 'entries' array");
  }
  if (raw.entries.length === 0) {
    throw new ValidationError("'entries' must not be empty");
  }
  if (raw.entries.length > LIMITS.MAX_KNOWLEDGE_PER_SYNC) {
    throw new ValidationError(`'entries' exceeds max sync size ${LIMITS.MAX_KNOWLEDGE_PER_SYNC}`);
  }

  const nowMs = Date.now();
  return raw.entries.map((item, idx) => {
    if (!isRecord(item)) {
      throw new ValidationError(`entries[${idx}] must be an object`);
    }
    const status = requireString(item, "status", 1, 32).toUpperCase();
    if (!VALID_KNOWLEDGE_STATUSES.has(status)) {
      throw new ValidationError(
        `entries[${idx}].status must be MEASURED, ASSUMPTION, HYPOTHESIS, or REFUTED`
      );
    }
    const evidenceRef =
      item.evidence_ref === undefined || item.evidence_ref === null
        ? ""
        : requireString(item, "evidence_ref", 0, 512);
    const updatedAt =
      item.updated_at === undefined || item.updated_at === null
        ? nowMs
        : requireInt(item, "updated_at", 1);

    return {
      id: requireString(item, "id", 1, 64),
      status: status as KnowledgeStatus,
      title: requireString(item, "title", 1, 256),
      body: requireString(item, "body", 1, 32768),
      evidence_ref: evidenceRef,
      updated_at: updatedAt,
    };
  });
}

/**
 * Runs statement groups in as few D1 batches as the per-batch limit allows. Each batch is one
 * transaction and a group is never split, so a history insert and its latest-state upsert land
 * together; a request that needs several batches is not atomic as a whole, which is safe because
 * every statement is an idempotent upsert and the producer retries the whole request.
 */
async function executeChunkedBatch(db: D1Database, groups: D1PreparedStatement[][]): Promise<void> {
  for (const batch of packStatementGroups(groups, LIMITS.MAX_D1_STATEMENTS_PER_BATCH)) {
    await db.batch(batch);
  }
}

/**
 * Serializes validated rows for one `json_each(?)` parameter, refusing (413) anything D1 would
 * reject as too big. Re-serialized rows are normally no larger than the request body.
 */
function boundRowsJson(rows: unknown[], what: string): string {
  const rowsJson = JSON.stringify(rows);
  const bytes = new TextEncoder().encode(rowsJson).byteLength;
  if (bytes > LIMITS.D1_MAX_BOUND_JSON_BYTES) {
    throw new ValidationError(
      `${what} serialize to ${bytes} bytes, over the ${LIMITS.D1_MAX_BOUND_JSON_BYTES}-byte D1 parameter limit; send fewer per request`,
      413
    );
  }
  return rowsJson;
}

async function handlePostTelemetry(request: Request, env: Env): Promise<Response> {
  const raw = await readBoundedJson(request, LIMITS.TELEMETRY_MAX_BYTES);
  const payload = parseTelemetryBatch(raw, Date.now());

  const insertSnapshot = env.DB.prepare(
    `INSERT INTO telemetry_snapshots (
      ts_ms, host, venue, accepted, dups, dedup_pct, parse_errors,
      parse_p50_us, saved_p95_us, exchange_lag_p50_ms
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(host, venue, ts_ms) DO UPDATE SET
      accepted = excluded.accepted,
      dups = excluded.dups,
      dedup_pct = excluded.dedup_pct,
      parse_errors = excluded.parse_errors,
      parse_p50_us = excluded.parse_p50_us,
      saved_p95_us = excluded.saved_p95_us,
      exchange_lag_p50_ms = excluded.exchange_lag_p50_ms`
  );

  const upsertLatestVenue = env.DB.prepare(
    `INSERT INTO latest_venue_telemetry (
      host, venue, ts_ms, accepted, dups, dedup_pct, parse_errors,
      parse_p50_us, saved_p95_us, exchange_lag_p50_ms
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(host, venue) DO UPDATE SET
      ts_ms = excluded.ts_ms,
      accepted = excluded.accepted,
      dups = excluded.dups,
      dedup_pct = excluded.dedup_pct,
      parse_errors = excluded.parse_errors,
      parse_p50_us = excluded.parse_p50_us,
      saved_p95_us = excluded.saved_p95_us,
      exchange_lag_p50_ms = excluded.exchange_lag_p50_ms
    WHERE excluded.ts_ms >= latest_venue_telemetry.ts_ms`
  );

  const insertMarkout = env.DB.prepare(
    `INSERT INTO markout_summaries (
      ts_ms, venue, symbol, side, fills, gross_edge_bps,
      net_1s_bps, net_10s_bps, net_60s_bps, realized_pnl_usd
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(venue, symbol, side, ts_ms) DO UPDATE SET
      fills = excluded.fills,
      gross_edge_bps = excluded.gross_edge_bps,
      net_1s_bps = excluded.net_1s_bps,
      net_10s_bps = excluded.net_10s_bps,
      net_60s_bps = excluded.net_60s_bps,
      realized_pnl_usd = excluded.realized_pnl_usd`
  );

  const insertRisk = env.DB.prepare(
    `INSERT INTO risk_state (
      ts_ms, host, halted, halt_reason, gross_notional_usd, net_notional_usd, daily_pnl_usd
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(host, ts_ms) DO UPDATE SET
      halted = excluded.halted,
      halt_reason = excluded.halt_reason,
      gross_notional_usd = excluded.gross_notional_usd,
      net_notional_usd = excluded.net_notional_usd,
      daily_pnl_usd = excluded.daily_pnl_usd`
  );

  const upsertLatestRisk = env.DB.prepare(
    `INSERT INTO latest_host_risk (
      host, ts_ms, halted, halt_reason, gross_notional_usd, net_notional_usd, daily_pnl_usd
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(host) DO UPDATE SET
      ts_ms = excluded.ts_ms,
      halted = excluded.halted,
      halt_reason = excluded.halt_reason,
      gross_notional_usd = excluded.gross_notional_usd,
      net_notional_usd = excluded.net_notional_usd,
      daily_pnl_usd = excluded.daily_pnl_usd
    WHERE excluded.ts_ms >= latest_host_risk.ts_ms`
  );

  // Each history insert is grouped with its latest-state upsert so they commit together.
  const groups: D1PreparedStatement[][] = [];

  for (const s of payload.snapshots) {
    groups.push([
      insertSnapshot.bind(
        s.ts_ms,
        s.host,
        s.venue,
        s.accepted,
        s.dups,
        s.dedup_pct,
        s.parse_errors,
        s.parse_p50_us,
        s.saved_p95_us,
        s.exchange_lag_p50_ms
      ),
      upsertLatestVenue.bind(
        s.host,
        s.venue,
        s.ts_ms,
        s.accepted,
        s.dups,
        s.dedup_pct,
        s.parse_errors,
        s.parse_p50_us,
        s.saved_p95_us,
        s.exchange_lag_p50_ms
      ),
    ]);
  }

  for (const m of payload.markouts) {
    groups.push([
      insertMarkout.bind(
        m.ts_ms,
        m.venue,
        m.symbol,
        m.side,
        m.fills,
        m.gross_edge_bps,
        m.net_1s_bps,
        m.net_10s_bps,
        m.net_60s_bps,
        m.realized_pnl_usd
      ),
    ]);
  }

  for (const r of payload.risk) {
    const haltedInt = r.halted ? 1 : 0;
    groups.push([
      insertRisk.bind(
        r.ts_ms,
        r.host,
        haltedInt,
        r.halt_reason,
        r.gross_notional_usd,
        r.net_notional_usd,
        r.daily_pnl_usd
      ),
      upsertLatestRisk.bind(
        r.host,
        r.ts_ms,
        haltedInt,
        r.halt_reason,
        r.gross_notional_usd,
        r.net_notional_usd,
        r.daily_pnl_usd
      ),
    ]);
  }

  await executeChunkedBatch(env.DB, groups);

  return jsonResponse({
    ok: true,
    ingested: {
      snapshots: payload.snapshots.length,
      markouts: payload.markouts.length,
      risk: payload.risk.length,
    },
  });
}

async function handlePostKnowledgeSync(request: Request, env: Env): Promise<Response> {
  const raw = await readBoundedJson(request, LIMITS.KNOWLEDGE_MAX_BYTES);
  const entries = parseKnowledgeSync(raw);

  // Upsert-only by design: REFUTED and historical entries are never deleted on sync.
  const upsertEntry = env.DB.prepare(
    `INSERT INTO knowledge_entries (id, status, title, body, evidence_ref, updated_at)
     VALUES (?, ?, ?, ?, ?, ?)
     ON CONFLICT(id) DO UPDATE SET
       status = excluded.status,
       title = excluded.title,
       body = excluded.body,
       evidence_ref = excluded.evidence_ref,
       updated_at = excluded.updated_at`
  );

  const groups = entries.map((entry) => [
    upsertEntry.bind(
      entry.id,
      entry.status,
      entry.title,
      entry.body,
      entry.evidence_ref,
      entry.updated_at
    ),
  ]);

  await executeChunkedBatch(env.DB, groups);

  return jsonResponse({
    ok: true,
    synced: entries.length,
  });
}

interface RecordingSummary {
  key: string;
  size_bytes: number;
  uploaded_at: string;
  etag: string;
}

/**
 * Paginates R2 keys under `prefix` up to `maxPages` pages (1000 keys/page) while keeping
 * only the newest `topN` objects by `uploaded` timestamp (tie-broken by key descending).
 * Avoids R2's default ascending lexicographical listing returning only the oldest 50 segments.
 * `scanned` is the number of objects listed: the exact total when `truncated` is false, a lower
 * bound when the page cap stopped the listing (then `items` may miss the newest objects).
 */
async function listNewestRecordings(
  bucket: R2Bucket,
  prefix: string,
  topN: number,
  maxPages: number
): Promise<{ truncated: boolean; scanned: number; items: RecordingSummary[] }> {
  let cursor: string | undefined;
  let truncated = false;
  let scanned = 0;
  let newest: Array<RecordingSummary & { uploadedMs: number }> = [];

  for (let pageIdx = 0; pageIdx < maxPages; pageIdx++) {
    const listOptions: R2ListOptions =
      cursor !== undefined
        ? { prefix, limit: LIMITS.R2_LIST_PAGE_SIZE, cursor }
        : { prefix, limit: LIMITS.R2_LIST_PAGE_SIZE };
    const page = await bucket.list(listOptions);
    scanned += page.objects.length;

    if (page.objects.length > 0) {
      const merged = newest.concat(
        page.objects.map((obj) => ({
          key: obj.key,
          size_bytes: obj.size,
          uploaded_at: obj.uploaded.toISOString(),
          etag: obj.etag,
          uploadedMs: obj.uploaded.getTime(),
        }))
      );
      merged.sort(
        (a, b) =>
          b.uploadedMs - a.uploadedMs || (b.key > a.key ? 1 : b.key < a.key ? -1 : 0)
      );
      newest = merged.slice(0, topN);
    }

    if (!page.truncated) {
      truncated = false;
      break;
    }

    truncated = true;
    cursor = page.cursor;
  }

  return {
    truncated,
    scanned,
    items: newest.map(({ key, size_bytes, uploaded_at, etag }) => ({
      key,
      size_bytes,
      uploaded_at,
      etag,
    })),
  };
}

async function handleGetOverview(env: Env): Promise<Response> {
  // Run all independent D1 and R2 reads concurrently.
  const [
    venuesResult,
    markoutsResult,
    riskResult,
    knowledgeCountsResult,
    r2Recordings,
    probesResult,
    experimentsResult,
  ] = await Promise.all([
      env.DB.prepare(
        `SELECT host, venue, ts_ms, accepted, dups, dedup_pct, parse_errors,
                parse_p50_us, saved_p95_us, exchange_lag_p50_ms
         FROM latest_venue_telemetry
         ORDER BY venue ASC, host ASC
         LIMIT 200`
      ).all(),
      env.DB.prepare(
        `SELECT ts_ms, venue, symbol, side, fills, gross_edge_bps,
                net_1s_bps, net_10s_bps, net_60s_bps, realized_pnl_usd
         FROM markout_summaries
         ORDER BY ts_ms DESC, id DESC
         LIMIT ?`
      )
        .bind(LIMITS.OVERVIEW_MARKOUT_LIMIT)
        .all(),
      env.DB.prepare(
        `SELECT host, ts_ms, halted, halt_reason,
                gross_notional_usd, net_notional_usd, daily_pnl_usd
         FROM latest_host_risk
         ORDER BY halted DESC, ts_ms DESC
         LIMIT 50`
      ).all(),
      env.DB.prepare(
        `SELECT status, COUNT(*) AS count
         FROM knowledge_entries
         GROUP BY status`
      ).all(),
      listNewestRecordings(
        env.TICKS_BUCKET,
        "ticks/",
        LIMITS.OVERVIEW_R2_LIMIT,
        LIMITS.OVERVIEW_R2_MAX_PAGES
      ),
      // Latest table is bounded by distinct (host, kind, venue, endpoint, ip), not by history.
      env.DB.prepare(
        `SELECT ${PROBE_COLUMNS}
         FROM latest_endpoint_probes
         ORDER BY ${LATEST_PROBE_ORDER}
         LIMIT ?`
      )
        .bind(LIMITS.OVERVIEW_PROBE_LIMIT + 1)
        .all(),
      env.DB.prepare(
        `SELECT ${EXPERIMENT_LIST_COLUMNS}
         FROM experiment_runs
         ORDER BY ts_ms DESC, id DESC
         LIMIT ?`
      )
        .bind(LIMITS.OVERVIEW_EXPERIMENT_LIMIT + 1)
        .all<ExperimentDbRow>(),
    ]);

  const knowledgeCounts: Record<KnowledgeStatus, number> = {
    MEASURED: 0,
    ASSUMPTION: 0,
    HYPOTHESIS: 0,
    REFUTED: 0,
  };
  for (const row of knowledgeCountsResult.results as Array<{ status: string; count: number }>) {
    if (VALID_KNOWLEDGE_STATUSES.has(row.status)) {
      knowledgeCounts[row.status as KnowledgeStatus] = Number(row.count) || 0;
    }
  }

  const riskRows = (
    riskResult.results as Array<{
      host: string;
      ts_ms: number;
      halted: number;
      halt_reason: string | null;
      gross_notional_usd: number;
      net_notional_usd: number;
      daily_pnl_usd: number;
    }>
  ).map((r) => ({
    host: r.host,
    ts_ms: r.ts_ms,
    halted: r.halted === 1,
    halt_reason: r.halt_reason,
    gross_notional_usd: r.gross_notional_usd,
    net_notional_usd: r.net_notional_usd,
    daily_pnl_usd: r.daily_pnl_usd,
  }));

  const recentExperiments = nextCursor(
    experimentsResult.results,
    LIMITS.OVERVIEW_EXPERIMENT_LIMIT,
    (r) => r.ts_ms
  );

  return jsonResponse({
    generated_at_ms: Date.now(),
    venues: venuesResult.results,
    markouts: markoutsResult.results,
    risk: riskRows,
    knowledge_counts: knowledgeCounts,
    recordings: {
      truncated: r2Recordings.truncated,
      scanned: r2Recordings.scanned,
      items: r2Recordings.items,
    },
    probes: {
      truncated: probesResult.results.length > LIMITS.OVERVIEW_PROBE_LIMIT,
      latest: probesResult.results.slice(0, LIMITS.OVERVIEW_PROBE_LIMIT),
    },
    experiments: {
      recent: recentExperiments.page.map(toExperimentRow),
      next_cursor: recentExperiments.next_cursor,
    },
  });
}

async function handleGetKnowledge(url: URL, env: Env): Promise<Response> {
  const statusParam = url.searchParams.get("status")?.trim().toUpperCase() ?? "";
  if (statusParam !== "" && !VALID_KNOWLEDGE_STATUSES.has(statusParam)) {
    throw new ValidationError(
      "Query parameter 'status' must be one of MEASURED, ASSUMPTION, HYPOTHESIS, REFUTED"
    );
  }

  const limitRaw = url.searchParams.get("limit");
  const offsetRaw = url.searchParams.get("offset");
  const limit = limitRaw === null ? LIMITS.DEFAULT_KNOWLEDGE_LIMIT : Number(limitRaw);
  const offset = offsetRaw === null ? 0 : Number(offsetRaw);

  if (!Number.isInteger(limit) || limit < 1 || limit > LIMITS.MAX_KNOWLEDGE_LIMIT) {
    throw new ValidationError(`Query parameter 'limit' must be an integer in 1..${LIMITS.MAX_KNOWLEDGE_LIMIT}`);
  }
  if (!Number.isInteger(offset) || offset < 0 || offset > 100_000) {
    throw new ValidationError("Query parameter 'offset' must be an integer in 0..100000");
  }

  const stmt =
    statusParam !== ""
      ? env.DB.prepare(
          `SELECT id, status, title, body, evidence_ref, updated_at
           FROM knowledge_entries
           WHERE status = ?
           ORDER BY updated_at DESC, id ASC
           LIMIT ? OFFSET ?`
        ).bind(statusParam, limit, offset)
      : env.DB.prepare(
          `SELECT id, status, title, body, evidence_ref, updated_at
           FROM knowledge_entries
           ORDER BY updated_at DESC, id ASC
           LIMIT ? OFFSET ?`
        ).bind(limit, offset);

  const result = await stmt.all();

  return jsonResponse({
    status_filter: statusParam || null,
    limit,
    offset,
    entries: result.results,
  });
}

// ---------------------------------------------------------------------------
// Endpoint probes & experiment ledger
// ---------------------------------------------------------------------------

/** Identifier-like values (venue, host, region, run_id, git sha, edge POP): no spaces or quotes. */
const TOKEN_RE = /^[A-Za-z0-9][A-Za-z0-9._:@\/+=-]*$/;
/** Endpoint hostnames or URLs: printable ASCII without whitespace. */
const ENDPOINT_RE = /^[\x21-\x7e]+$/;
const IPV4_RE = /^(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}$/;
const IPV6_RE = /^[0-9A-Fa-f:.]+$/;
const GIT_SHA_RE = /^[0-9a-f]{7,64}$/;

function requireToken(obj: Record<string, unknown>, field: string, maxLen: number): string {
  const value = requireString(obj, field, 1, maxLen);
  if (!TOKEN_RE.test(value)) {
    throw new ValidationError(`Field '${field}' contains unsupported characters`);
  }
  return value;
}

function optionalToken(obj: Record<string, unknown>, field: string, maxLen: number): string | null {
  const value = optionalNullableString(obj, field, maxLen);
  if (value !== null && !TOKEN_RE.test(value)) {
    throw new ValidationError(`Field '${field}' contains unsupported characters`);
  }
  return value;
}

/** Absent or null means "not measured" and is stored as NULL — never coerced to 0. */
function optionalFiniteNumber(obj: Record<string, unknown>, field: string, min: number, max: number): number | null {
  const val = obj[field];
  if (val === undefined || val === null) {
    return null;
  }
  return requireFiniteNumber(obj, field, min, max);
}

function optionalInt(obj: Record<string, unknown>, field: string, min: number, max: number): number | null {
  const val = obj[field];
  if (val === undefined || val === null) {
    return null;
  }
  return requireInt(obj, field, min, max);
}

function requireEpochMs(obj: Record<string, unknown>, field: string, nowMs: number): number {
  return requireInt(obj, field, LIMITS.MIN_EPOCH_MS, nowMs + LIMITS.MAX_FUTURE_SKEW_MS);
}

function requireIp(obj: Record<string, unknown>, field: string): string {
  const value = requireString(obj, field, 2, 45);
  const isV4 = IPV4_RE.test(value);
  const isV6 = value.includes(":") && IPV6_RE.test(value);
  if (!isV4 && !isV6) {
    throw new ValidationError(`Field '${field}' must be an IPv4 or IPv6 address`);
  }
  return value;
}

interface ProbeRowInput {
  venue: string;
  endpoint: string;
  ip: string;
  tcp_p50_ms: number | null;
  tls_p50_ms: number | null;
  origin_p50_ms: number | null;
  status_code: number | null;
  edge_pop: string | null;
  ws_win_pct: number | null;
  ws_lead_p50_us: number | null;
  error: string | null;
}

interface ProbeBatchPayload {
  run_id: string;
  kind: ProbeKind;
  probed_at_ms: number;
  host: string;
  aws_region: string;
  probes: ProbeRowInput[];
}

/**
 * Validates a `POST /api/probes` payload: one probe run (shared run_id/kind/host/region/time)
 * with up to MAX_PROBES_PER_BATCH per-IP rows. Every row must carry either a measurement or an
 * explicit `error`, so a failed IP is recorded rather than silently dropped. A (venue, endpoint, ip)
 * key may appear once: history keeps the first copy and the latest table the last, so a repeat
 * would leave the two views disagreeing about the same run.
 */
function parseProbeBatch(raw: unknown, nowMs: number): ProbeBatchPayload {
  if (!isRecord(raw)) {
    throw new ValidationError("Probe payload must be a JSON object");
  }
  const kind = requireString(raw, "kind", 1, 16);
  if (!VALID_PROBE_KINDS.has(kind)) {
    throw new ValidationError("Field 'kind' must be 'endpoints' or 'ws_race'");
  }
  const rawProbes = raw.probes;
  if (!Array.isArray(rawProbes) || rawProbes.length === 0) {
    throw new ValidationError("'probes' must be a non-empty array");
  }
  if (rawProbes.length > LIMITS.MAX_PROBES_PER_BATCH) {
    throw new ValidationError(`'probes' exceeds max batch size ${LIMITS.MAX_PROBES_PER_BATCH}`);
  }

  const seenKeys = new Set<string>();
  const probes = rawProbes.map((item, idx): ProbeRowInput => {
    if (!isRecord(item)) {
      throw new ValidationError(`probes[${idx}] must be an object`);
    }
    const endpoint = requireString(item, "endpoint", 1, 256);
    if (!ENDPOINT_RE.test(endpoint)) {
      throw new ValidationError(`probes[${idx}].endpoint must be printable ASCII without whitespace`);
    }
    const row: ProbeRowInput = {
      venue: requireToken(item, "venue", 64),
      endpoint,
      ip: requireIp(item, "ip"),
      tcp_p50_ms: optionalFiniteNumber(item, "tcp_p50_ms", 0, 600_000),
      tls_p50_ms: optionalFiniteNumber(item, "tls_p50_ms", 0, 600_000),
      origin_p50_ms: optionalFiniteNumber(item, "origin_p50_ms", 0, 600_000),
      status_code: optionalInt(item, "status_code", 100, 599),
      edge_pop: optionalToken(item, "edge_pop", 64),
      ws_win_pct: optionalFiniteNumber(item, "ws_win_pct", 0, 100),
      ws_lead_p50_us: optionalFiniteNumber(item, "ws_lead_p50_us", -60_000_000, 60_000_000),
      error: optionalNullableString(item, "error", 512),
    };
    if (row.error === null && row.tcp_p50_ms === null && row.ws_win_pct === null) {
      throw new ValidationError(
        `probes[${idx}] must include a measurement (tcp_p50_ms or ws_win_pct) or an explicit 'error'`
      );
    }
    const key = JSON.stringify([row.venue, row.endpoint, row.ip]);
    if (seenKeys.has(key)) {
      throw new ValidationError(
        `probes[${idx}] repeats (venue, endpoint, ip) = (${row.venue}, ${row.endpoint}, ${row.ip}) within the run`
      );
    }
    seenKeys.add(key);
    return row;
  });

  return {
    run_id: requireToken(raw, "run_id", 128),
    kind: kind as ProbeKind,
    probed_at_ms: requireEpochMs(raw, "probed_at_ms", nowMs),
    host: requireToken(raw, "host", 128),
    aws_region: requireToken(raw, "aws_region", 32),
    probes,
  };
}

interface ExperimentRunInput {
  run_id: string;
  ts_ms: number;
  git_sha: string;
  kind: string;
  venue: string | null;
  symbol: string | null;
  dataset: string;
  oos_ic: number | null;
  net_bps: number | null;
  verdict: ExperimentVerdict;
  verdict_reasons: string[];
  /** Validated JSON object; bound once inside the rows JSON and stored via json(), never re-encoded. */
  summary: Record<string, unknown>;
}

/**
 * Validates a `POST /api/experiments` payload (`{ runs: [...] }`). REJECT and ERROR runs must say
 * why (non-empty `verdict_reasons`); PASS and UNGATED runs must not carry reasons.
 */
function parseExperimentBatch(raw: unknown, nowMs: number): ExperimentRunInput[] {
  if (!isRecord(raw) || !Array.isArray(raw.runs)) {
    throw new ValidationError("Experiment payload must be an object with a 'runs' array");
  }
  if (raw.runs.length === 0) {
    throw new ValidationError("'runs' must not be empty");
  }
  if (raw.runs.length > LIMITS.MAX_EXPERIMENTS_PER_BATCH) {
    throw new ValidationError(`'runs' exceeds max batch size ${LIMITS.MAX_EXPERIMENTS_PER_BATCH}`);
  }

  const encoder = new TextEncoder();
  const seenRunIds = new Set<string>();

  return raw.runs.map((item, idx): ExperimentRunInput => {
    if (!isRecord(item)) {
      throw new ValidationError(`runs[${idx}] must be an object`);
    }
    const runId = requireToken(item, "run_id", 128);
    if (seenRunIds.has(runId)) {
      throw new ValidationError(`runs[${idx}].run_id '${runId}' is duplicated within the batch`);
    }
    seenRunIds.add(runId);

    const kind = requireString(item, "kind", 1, 32);
    if (!VALID_EXPERIMENT_KINDS.has(kind)) {
      throw new ValidationError(
        `runs[${idx}].kind must be one of ${Array.from(VALID_EXPERIMENT_KINDS).join(", ")}`
      );
    }
    const verdict = requireString(item, "verdict", 1, 16).toUpperCase();
    if (!VALID_EXPERIMENT_VERDICTS.has(verdict)) {
      throw new ValidationError(`runs[${idx}].verdict must be PASS, REJECT, UNGATED, or ERROR`);
    }
    const gitSha = requireString(item, "git_sha", 7, 64).toLowerCase();
    if (!GIT_SHA_RE.test(gitSha)) {
      throw new ValidationError(`runs[${idx}].git_sha must be a hex git commit sha`);
    }

    const rawReasons = item.verdict_reasons ?? [];
    if (!Array.isArray(rawReasons) || rawReasons.length > LIMITS.MAX_VERDICT_REASONS) {
      throw new ValidationError(
        `runs[${idx}].verdict_reasons must be an array of at most ${LIMITS.MAX_VERDICT_REASONS} strings`
      );
    }
    const reasons = rawReasons.map((reason, rIdx) => {
      if (typeof reason !== "string" || reason.trim().length === 0 || reason.length > 512) {
        throw new ValidationError(`runs[${idx}].verdict_reasons[${rIdx}] must be a 1..512 char string`);
      }
      return reason.trim();
    });
    const needsReasons = verdict === "REJECT" || verdict === "ERROR";
    if (needsReasons && reasons.length === 0) {
      throw new ValidationError(`runs[${idx}] with verdict ${verdict} must include verdict_reasons`);
    }
    if (!needsReasons && reasons.length > 0) {
      throw new ValidationError(`runs[${idx}] with verdict ${verdict} must not include verdict_reasons`);
    }

    if (!isRecord(item.summary)) {
      throw new ValidationError(`runs[${idx}].summary must be a JSON object`);
    }
    if (encoder.encode(JSON.stringify(item.summary)).byteLength > LIMITS.MAX_SUMMARY_JSON_BYTES) {
      throw new ValidationError(`runs[${idx}].summary exceeds ${LIMITS.MAX_SUMMARY_JSON_BYTES} bytes`);
    }

    return {
      run_id: runId,
      ts_ms: requireEpochMs(item, "ts_ms", nowMs),
      git_sha: gitSha,
      kind,
      venue: optionalToken(item, "venue", 64),
      symbol: optionalToken(item, "symbol", 64),
      dataset: requireString(item, "dataset", 1, 512),
      oos_ic: optionalFiniteNumber(item, "oos_ic", -1, 1),
      net_bps: optionalFiniteNumber(item, "net_bps", -100_000, 100_000),
      verdict: verdict as ExperimentVerdict,
      verdict_reasons: reasons,
      summary: item.summary,
    };
  });
}

/**
 * Writes one probe run atomically: a single D1 batch holding exactly two statements that expand
 * the validated rows with `json_each`, so a 500-row run is still one transaction.
 * History is insert-once per (run_id, kind, venue, endpoint, ip); the latest table only moves forward.
 */
async function handlePostProbes(request: Request, env: Env): Promise<Response> {
  const raw = await readBoundedJson(request, LIMITS.PROBES_MAX_BYTES);
  const payload = parseProbeBatch(raw, Date.now());
  const rowsJson = boundRowsJson(payload.probes, "probe rows");

  const rowColumns = `
      json_extract(value, '$.venue'),
      json_extract(value, '$.endpoint'),
      json_extract(value, '$.ip'),
      json_extract(value, '$.tcp_p50_ms'),
      json_extract(value, '$.tls_p50_ms'),
      json_extract(value, '$.origin_p50_ms'),
      json_extract(value, '$.status_code'),
      json_extract(value, '$.edge_pop'),
      json_extract(value, '$.ws_win_pct'),
      json_extract(value, '$.ws_lead_p50_us'),
      json_extract(value, '$.error')`;

  // `WHERE true` disambiguates INSERT ... SELECT ... ON CONFLICT in SQLite's grammar.
  const insertHistory = env.DB.prepare(
    `INSERT INTO endpoint_probes (
       run_id, kind, probed_at_ms, host, aws_region,
       venue, endpoint, ip, tcp_p50_ms, tls_p50_ms, origin_p50_ms,
       status_code, edge_pop, ws_win_pct, ws_lead_p50_us, error
     )
     SELECT ?1, ?2, ?3, ?4, ?5, ${rowColumns}
     FROM json_each(?6)
     WHERE true
     ON CONFLICT (run_id, kind, venue, endpoint, ip) DO NOTHING`
  ).bind(payload.run_id, payload.kind, payload.probed_at_ms, payload.host, payload.aws_region, rowsJson);

  const upsertLatest = env.DB.prepare(
    `INSERT INTO latest_endpoint_probes (
       run_id, kind, probed_at_ms, host, aws_region,
       venue, endpoint, ip, tcp_p50_ms, tls_p50_ms, origin_p50_ms,
       status_code, edge_pop, ws_win_pct, ws_lead_p50_us, error
     )
     SELECT ?1, ?2, ?3, ?4, ?5, ${rowColumns}
     FROM json_each(?6)
     WHERE true
     ON CONFLICT (host, kind, venue, endpoint, ip) DO UPDATE SET
       run_id = excluded.run_id,
       probed_at_ms = excluded.probed_at_ms,
       aws_region = excluded.aws_region,
       tcp_p50_ms = excluded.tcp_p50_ms,
       tls_p50_ms = excluded.tls_p50_ms,
       origin_p50_ms = excluded.origin_p50_ms,
       status_code = excluded.status_code,
       edge_pop = excluded.edge_pop,
       ws_win_pct = excluded.ws_win_pct,
       ws_lead_p50_us = excluded.ws_lead_p50_us,
       error = excluded.error
     WHERE excluded.probed_at_ms >= latest_endpoint_probes.probed_at_ms`
  ).bind(payload.run_id, payload.kind, payload.probed_at_ms, payload.host, payload.aws_region, rowsJson);

  const [historyResult] = await env.DB.batch([insertHistory, upsertLatest]);
  const inserted = Number(historyResult?.meta.changes ?? 0);

  return jsonResponse({
    ok: true,
    run_id: payload.run_id,
    kind: payload.kind,
    received: payload.probes.length,
    inserted,
    duplicates: payload.probes.length - inserted,
  });
}

/** Insert-once experiment rows; a re-posted run_id is reported as a duplicate, never overwritten. */
async function handlePostExperiments(request: Request, env: Env): Promise<Response> {
  const raw = await readBoundedJson(request, LIMITS.EXPERIMENTS_MAX_BYTES);
  const runs = parseExperimentBatch(raw, Date.now());
  const rowsJson = boundRowsJson(runs, "experiment runs");

  const insertRuns = env.DB.prepare(
    `INSERT INTO experiment_runs (
       run_id, ts_ms, git_sha, kind, venue, symbol, dataset,
       oos_ic, net_bps, verdict, verdict_reasons, summary_json
     )
     SELECT
       json_extract(value, '$.run_id'),
       json_extract(value, '$.ts_ms'),
       json_extract(value, '$.git_sha'),
       json_extract(value, '$.kind'),
       json_extract(value, '$.venue'),
       json_extract(value, '$.symbol'),
       json_extract(value, '$.dataset'),
       json_extract(value, '$.oos_ic'),
       json_extract(value, '$.net_bps'),
       json_extract(value, '$.verdict'),
       json(json_extract(value, '$.verdict_reasons')),
       json(json_extract(value, '$.summary'))
     FROM json_each(?1)
     WHERE true
     ON CONFLICT (run_id) DO NOTHING`
  ).bind(rowsJson);

  const [result] = await env.DB.batch([insertRuns]);
  const inserted = Number(result?.meta.changes ?? 0);

  return jsonResponse({
    ok: true,
    received: runs.length,
    inserted,
    duplicates: runs.length - inserted,
  });
}

function parseLimitParam(url: URL, defaultLimit: number, maxLimit: number): number {
  const raw = url.searchParams.get("limit");
  const limit = raw === null ? defaultLimit : Number(raw);
  if (!Number.isInteger(limit) || limit < 1 || limit > maxLimit) {
    throw new ValidationError(`Query parameter 'limit' must be an integer in 1..${maxLimit}`);
  }
  return limit;
}

interface KeysetCursor {
  before_ts_ms: number;
  before_id: number;
}

/** Keyset cursor for newest-first history: both `before_ts_ms` and `before_id` or neither. */
function parseCursorParams(url: URL): KeysetCursor | null {
  const tsRaw = url.searchParams.get("before_ts_ms");
  const idRaw = url.searchParams.get("before_id");
  if (tsRaw === null && idRaw === null) {
    return null;
  }
  const ts = Number(tsRaw);
  const id = Number(idRaw);
  if (tsRaw === null || idRaw === null || !Number.isSafeInteger(ts) || !Number.isSafeInteger(id) || ts < 1 || id < 1) {
    throw new ValidationError("Cursor requires both 'before_ts_ms' and 'before_id' as positive integers");
  }
  return { before_ts_ms: ts, before_id: id };
}

function optionalTokenParam(url: URL, name: string, maxLen: number): string | null {
  const value = url.searchParams.get(name)?.trim() ?? "";
  if (value === "") {
    return null;
  }
  if (value.length > maxLen || !TOKEN_RE.test(value)) {
    throw new ValidationError(`Query parameter '${name}' is invalid`);
  }
  return value;
}

/**
 * Builds `WHERE` from fixed SQL fragments (never user text) and binds the values in order.
 * Fragments must reference columns covered by an index in migrations/ (0002 and 0003).
 */
function buildWhere(
  filters: Array<[fragment: string, value: string | null]>,
  cursor: KeysetCursor | null,
  tsColumn: string
): { clause: string; binds: Array<string | number> } {
  const parts: string[] = [];
  const binds: Array<string | number> = [];
  for (const [fragment, value] of filters) {
    if (value !== null) {
      parts.push(fragment);
      binds.push(value);
    }
  }
  if (cursor !== null) {
    parts.push(`(${tsColumn}, id) < (?, ?)`);
    binds.push(cursor.before_ts_ms, cursor.before_id);
  }
  return { clause: parts.length > 0 ? `WHERE ${parts.join(" AND ")}` : "", binds };
}

function nextCursor<T extends { id: number }>(
  rows: T[],
  limit: number,
  tsOf: (row: T) => number
): { page: T[]; next_cursor: KeysetCursor | null } {
  if (rows.length <= limit) {
    return { page: rows, next_cursor: null };
  }
  const page = rows.slice(0, limit);
  const last = page[page.length - 1];
  return {
    page,
    next_cursor: last === undefined ? null : { before_ts_ms: tsOf(last), before_id: last.id },
  };
}

const PROBE_COLUMNS = `host, kind, venue, endpoint, ip, run_id, probed_at_ms, aws_region,
  tcp_p50_ms, tls_p50_ms, origin_p50_ms, status_code, edge_pop, ws_win_pct, ws_lead_p50_us, error`;

/**
 * Latest-probe order: per venue and kind, measured IPs fastest first and failed (NULL) IPs last.
 * SQLite sorts NULL first in ASC, so without `IS NULL` dead IPs would fill a capped list before
 * healthy ones. Matches the expression indexes in 0003_probes_kind_index.sql.
 */
const LATEST_PROBE_ORDER = "venue ASC, kind ASC, tcp_p50_ms IS NULL ASC, tcp_p50_ms ASC";

interface ProbeHistoryRow {
  id: number;
  probed_at_ms: number;
}

async function handleGetProbes(url: URL, env: Env): Promise<Response> {
  const view = url.searchParams.get("view")?.trim() ?? "history";
  if (view !== "history" && view !== "latest") {
    throw new ValidationError("Query parameter 'view' must be 'history' or 'latest'");
  }
  const kind = optionalTokenParam(url, "kind", 16);
  if (kind !== null && !VALID_PROBE_KINDS.has(kind)) {
    throw new ValidationError("Query parameter 'kind' must be 'endpoints' or 'ws_race'");
  }
  const venue = optionalTokenParam(url, "venue", 64);
  const awsRegion = optionalTokenParam(url, "aws_region", 32);
  const filters: Array<[string, string | null]> = [
    ["aws_region = ?", awsRegion],
    ["venue = ?", venue],
    ["kind = ?", kind],
  ];

  if (view === "latest") {
    if (url.searchParams.has("before_ts_ms") || url.searchParams.has("before_id")) {
      throw new ValidationError("view=latest is not paginated; use 'limit' and the 'truncated' flag");
    }
    const limit = parseLimitParam(url, LIMITS.DEFAULT_PROBE_LATEST_LIMIT, LIMITS.MAX_PROBE_LATEST_LIMIT);
    const { clause, binds } = buildWhere(filters, null, "probed_at_ms");
    // `regions` covers the whole latest table (not the filters or the limit), so a client can
    // always offer every region even when a capped unfiltered list ends before some of them.
    const [result, regionsResult] = await Promise.all([
      env.DB.prepare(
        `SELECT ${PROBE_COLUMNS}
         FROM latest_endpoint_probes
         ${clause}
         ORDER BY ${LATEST_PROBE_ORDER}
         LIMIT ?`
      )
        .bind(...binds, limit + 1)
        .all(),
      env.DB.prepare(
        `SELECT aws_region, COUNT(*) AS rows
         FROM latest_endpoint_probes
         GROUP BY aws_region
         ORDER BY aws_region ASC`
      ).all<{ aws_region: string; rows: number }>(),
    ]);
    const rows = result.results;
    return jsonResponse({
      view,
      filters: { aws_region: awsRegion, venue, kind },
      limit,
      truncated: rows.length > limit,
      rows: rows.slice(0, limit),
      regions: regionsResult.results,
    });
  }

  const limit = parseLimitParam(url, LIMITS.DEFAULT_PROBE_HISTORY_LIMIT, LIMITS.MAX_PROBE_HISTORY_LIMIT);
  const cursor = parseCursorParams(url);
  const { clause, binds } = buildWhere(filters, cursor, "probed_at_ms");
  const result = await env.DB.prepare(
    `SELECT id, ${PROBE_COLUMNS}
     FROM endpoint_probes
     ${clause}
     ORDER BY probed_at_ms DESC, id DESC
     LIMIT ?`
  )
    .bind(...binds, limit + 1)
    .all<ProbeHistoryRow>();
  const { page, next_cursor } = nextCursor(result.results, limit, (r) => r.probed_at_ms);

  return jsonResponse({
    view,
    filters: { aws_region: awsRegion, venue, kind },
    limit,
    rows: page,
    next_cursor,
  });
}

interface ExperimentDbRow {
  id: number;
  run_id: string;
  ts_ms: number;
  git_sha: string;
  kind: string;
  venue: string | null;
  symbol: string | null;
  dataset: string;
  oos_ic: number | null;
  net_bps: number | null;
  verdict: string;
  verdict_reasons: string;
  summary_json?: string;
}

const EXPERIMENT_LIST_COLUMNS = `id, run_id, ts_ms, git_sha, kind, venue, symbol, dataset,
  oos_ic, net_bps, verdict, verdict_reasons`;

/** verdict_reasons is constrained to a JSON array by the schema, so a parse failure is a real bug. */
function toExperimentRow(row: ExperimentDbRow): Record<string, unknown> {
  const { verdict_reasons, summary_json, ...rest } = row;
  const out: Record<string, unknown> = { ...rest, verdict_reasons: JSON.parse(verdict_reasons) as unknown };
  if (summary_json !== undefined) {
    out.summary = JSON.parse(summary_json) as unknown;
  }
  return out;
}

async function handleGetExperiments(url: URL, env: Env): Promise<Response> {
  const verdictRaw = url.searchParams.get("verdict")?.trim().toUpperCase() ?? "";
  if (verdictRaw !== "" && !VALID_EXPERIMENT_VERDICTS.has(verdictRaw)) {
    throw new ValidationError("Query parameter 'verdict' must be PASS, REJECT, UNGATED, or ERROR");
  }
  const kind = optionalTokenParam(url, "kind", 32);
  if (kind !== null && !VALID_EXPERIMENT_KINDS.has(kind)) {
    throw new ValidationError(`Query parameter 'kind' must be one of ${Array.from(VALID_EXPERIMENT_KINDS).join(", ")}`);
  }
  const venue = optionalTokenParam(url, "venue", 64);
  const symbol = optionalTokenParam(url, "symbol", 64);
  const limit = parseLimitParam(url, LIMITS.DEFAULT_EXPERIMENT_LIMIT, LIMITS.MAX_EXPERIMENT_LIMIT);
  const cursor = parseCursorParams(url);

  const { clause, binds } = buildWhere(
    [
      ["verdict = ?", verdictRaw === "" ? null : verdictRaw],
      ["kind = ?", kind],
      ["venue = ?", venue],
      ["symbol = ?", symbol],
    ],
    cursor,
    "ts_ms"
  );
  const result = await env.DB.prepare(
    `SELECT ${EXPERIMENT_LIST_COLUMNS}
     FROM experiment_runs
     ${clause}
     ORDER BY ts_ms DESC, id DESC
     LIMIT ?`
  )
    .bind(...binds, limit + 1)
    .all<ExperimentDbRow>();
  const { page, next_cursor } = nextCursor(result.results, limit, (r) => r.ts_ms);

  return jsonResponse({
    filters: { verdict: verdictRaw || null, kind, venue, symbol },
    limit,
    rows: page.map(toExperimentRow),
    next_cursor,
  });
}

async function handleGetExperimentDetail(runIdRaw: string, env: Env): Promise<Response> {
  let runId: string;
  try {
    runId = decodeURIComponent(runIdRaw);
  } catch {
    throw new ValidationError("run_id path segment is not valid percent-encoding");
  }
  if (runId.length === 0 || runId.length > 128 || !TOKEN_RE.test(runId)) {
    throw new ValidationError("run_id path segment is invalid");
  }
  const row = await env.DB.prepare(
    `SELECT ${EXPERIMENT_LIST_COLUMNS}, summary_json
     FROM experiment_runs
     WHERE run_id = ?`
  )
    .bind(runId)
    .first<ExperimentDbRow>();
  if (row === null) {
    return jsonResponse({ error: "not_found", message: `No experiment run '${runId}'` }, 404);
  }
  return jsonResponse({ run: toExperimentRow(row) });
}

const DASHBOARD_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>rust_crypto_mm · Control Plane</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b0e14;
      --panel: #121722;
      --panel-2: #171e2c;
      --border: #242f45;
      --text: #e6edf7;
      --muted: #8b9bb4;
      --accent: #60a5fa;
      --ok: #22c55e;
      --warn: #f59e0b;
      --danger: #ef4444;
      --refuted: #f43f5e;
      --hypo: #a78bfa;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
    * { box-sizing: border-box; }
    html { scrollbar-gutter: stable; }
    body {
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--text);
      font-size: 13px;
      line-height: 1.45;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 12px 20px;
      border-bottom: 1px solid var(--border);
      background: var(--panel);
      gap: 12px;
      flex-wrap: wrap;
    }
    .brand { display: flex; align-items: center; gap: 10px; font-weight: 600; letter-spacing: 0.02em; }
    .brand code { color: var(--accent); font-family: var(--mono); font-size: 13px; }
    .controls { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    button {
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-size: 12px;
      cursor: pointer;
    }
    button:hover { border-color: var(--accent); }
    button.primary { background: #1d4ed8; border-color: #2563eb; color: #fff; }
    button.active { background: #1e293b; border-color: var(--accent); color: var(--accent); }
    input[type="password"] {
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 7px 10px;
      font-family: var(--mono);
      font-size: 12px;
      width: 300px;
    }
    main { max-width: 1440px; margin: 0 auto; padding: 16px 20px 40px; display: grid; gap: 16px; }
    .auth-gate {
      max-width: 460px;
      margin: 72px auto;
      padding: 24px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      display: grid;
      gap: 12px;
    }
    .auth-gate h1 { margin: 0; font-size: 16px; }
    .auth-gate p { margin: 0; color: var(--muted); }
    .auth-row { display: flex; gap: 8px; }
    .auth-row input { flex: 1; width: auto; }
    .error-msg { color: var(--danger); font-family: var(--mono); font-size: 12px; min-height: 16px; }
    .banner {
      padding: 12px 16px;
      border-radius: 8px;
      border: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
    }
    .banner.ok { background: rgba(34, 197, 94, 0.1); border-color: rgba(34, 197, 94, 0.45); }
    .banner.halted { background: rgba(239, 68, 68, 0.16); border-color: rgba(239, 68, 68, 0.8); }
    .banner.empty { background: var(--panel); border-color: var(--border); color: var(--muted); }
    .banner-title { font-weight: 700; letter-spacing: 0.03em; }
    .banner.halted .banner-title { color: #fca5a5; }
    .banner.ok .banner-title { color: #86efac; }
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 12px;
    }
    .kpi {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px 14px;
    }
    .kpi-label { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi-val { font-family: var(--mono); font-size: 20px; font-weight: 600; margin-top: 4px; }
    section.card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }
    .card-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 10px 14px;
      border-bottom: 1px solid var(--border);
      background: var(--panel-2);
      gap: 10px;
      flex-wrap: wrap;
    }
    .card-head h2 { margin: 0; font-size: 13px; font-weight: 600; letter-spacing: 0.02em; }
    .table-wrap { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 12px; }
    th, td { padding: 8px 12px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
    th { color: var(--muted); font-weight: 500; font-size: 11px; text-transform: uppercase; }
    td.num, th.num { text-align: right; }
    tr:last-child td { border-bottom: none; }
    .pos { color: var(--ok); }
    .neg { color: var(--danger); }
    .warn { color: var(--warn); }
    .muted { color: var(--muted); }
    .pill {
      display: inline-block;
      padding: 2px 7px;
      border-radius: 999px;
      font-size: 10px;
      font-weight: 700;
      font-family: var(--mono);
      letter-spacing: 0.04em;
    }
    .pill-MEASURED { background: rgba(34, 197, 94, 0.16); color: #86efac; border: 1px solid rgba(34, 197, 94, 0.4); }
    .pill-ASSUMPTION { background: rgba(245, 158, 11, 0.16); color: #fcd34d; border: 1px solid rgba(245, 158, 11, 0.4); }
    .pill-HYPOTHESIS { background: rgba(167, 139, 250, 0.16); color: #ddd6fe; border: 1px solid rgba(167, 139, 250, 0.4); }
    .pill-REFUTED { background: rgba(244, 63, 94, 0.18); color: #fda4af; border: 1px solid rgba(244, 63, 94, 0.45); }
    .kb-list { display: grid; gap: 10px; padding: 14px; }
    .kb-item {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px 14px;
      display: grid;
      gap: 6px;
    }
    .kb-meta { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .kb-id { font-family: var(--mono); font-weight: 700; color: var(--accent); }
    .kb-title { font-weight: 600; }
    .kb-body {
      margin: 0;
      color: #cbd5e1;
      white-space: pre-wrap;
      font-family: var(--sans);
      font-size: 12.5px;
    }
    .kb-ref { font-family: var(--mono); font-size: 11px; color: var(--muted); }
    .tabs { display: flex; gap: 6px; flex-wrap: wrap; }
    .hidden { display: none !important; }
    .main-tabs { border-bottom: 1px solid var(--border); padding-bottom: 10px; }
    .main-tabs button { font-size: 13px; padding: 7px 14px; }
    .tab-panel { display: grid; gap: 16px; }
    .card-foot {
      display: flex;
      align-items: center;
      gap: 12px;
      padding: 10px 14px;
      border-top: 1px solid var(--border);
      flex-wrap: wrap;
    }
    .pill-PASS { background: rgba(34, 197, 94, 0.16); color: #86efac; border: 1px solid rgba(34, 197, 94, 0.45); }
    .pill-REJECT { background: rgba(244, 63, 94, 0.18); color: #fda4af; border: 1px solid rgba(244, 63, 94, 0.45); }
    .pill-UNGATED { background: rgba(139, 155, 180, 0.14); color: #cbd5e1; border: 1px solid rgba(139, 155, 180, 0.4); }
    .pill-ERROR { background: rgba(245, 158, 11, 0.16); color: #fcd34d; border: 1px solid rgba(245, 158, 11, 0.45); }
    tr.clickable { cursor: pointer; }
    tr.clickable:hover td { background: var(--panel-2); }
    tr.selected td { background: #1e293b; }
    tr.stale td { opacity: 0.55; }
    .note-warn {
      padding: 8px 12px;
      border: 1px solid rgba(245, 158, 11, 0.5);
      border-radius: 6px;
      background: rgba(245, 158, 11, 0.12);
      color: #fcd34d;
      font-family: var(--mono);
      font-size: 12px;
    }
    td.best { color: var(--ok); font-weight: 700; }
    .detail-pre {
      margin: 0;
      padding: 14px;
      max-height: 520px;
      overflow: auto;
      font-family: var(--mono);
      font-size: 12px;
      color: #cbd5e1;
      white-space: pre;
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <code>rust_crypto_mm</code>
      <span class="muted">Cloudflare Telemetry &amp; Epistemic Control Plane</span>
    </div>
    <div id="hdr-controls" class="controls hidden">
      <span id="last-updated" class="muted"></span>
      <button id="btn-refresh" type="button">Refresh</button>
      <button id="btn-logout" type="button">Lock</button>
    </div>
  </header>

  <div id="auth-gate" class="auth-gate">
    <h1>Operator Authentication</h1>
    <p>Enter the Worker <code>MM_API_TOKEN</code> bearer secret. Stored only in this tab's <code>sessionStorage</code>.</p>
    <div class="auth-row">
      <input id="token-input" type="password" placeholder="Bearer token..." autocomplete="off" />
      <button id="btn-login" class="primary" type="button">Unlock</button>
    </div>
    <div id="auth-error" class="error-msg"></div>
  </div>

  <main id="dashboard" class="hidden">
    <nav id="main-tabs" class="tabs main-tabs">
      <button type="button" data-tab="overview" class="active">Overview</button>
      <button type="button" data-tab="endpoints">Endpoints &amp; Latency</button>
      <button type="button" data-tab="experiments">Experiments &amp; Signals</button>
    </nav>

    <div id="tab-overview" class="tab-panel">
    <div id="risk-banner" class="banner empty"></div>

    <div class="kpi-grid">
      <div class="kpi"><div class="kpi-label">Active Venues</div><div id="kpi-venues" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Avg Dedup Ratio</div><div id="kpi-dedup" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Total Parse Errors</div><div id="kpi-perr" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Daily PnL (USD)</div><div id="kpi-pnl" class="kpi-val">-</div></div>
      <div class="kpi"><div id="kpi-r2-label" class="kpi-label">R2 Tick Segments</div><div id="kpi-r2" class="kpi-val">-</div></div>
    </div>

    <section class="card">
      <div class="card-head">
        <h2>Live Venue Health &amp; N-Way Race Dedup Savings</h2>
        <span class="muted">Latest snapshot per host &amp; venue</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Venue</th>
              <th>Host</th>
              <th class="num">Accepted</th>
              <th class="num">Dups</th>
              <th class="num">Dedup %</th>
              <th class="num">Parse Err</th>
              <th class="num">Parse p50 (us)</th>
              <th class="num">Saved p95 (us)</th>
              <th class="num">Exch Lag p50 (ms)</th>
              <th class="num">Age</th>
            </tr>
          </thead>
          <tbody id="venues-tbody"></tbody>
        </table>
      </div>
    </section>

    <section class="card">
      <div class="card-head">
        <h2>Markout Attribution</h2>
        <span class="muted">Recent fill windows (gross vs net 1s / 10s / 60s bps)</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Timestamp (UTC)</th>
              <th>Venue</th>
              <th>Symbol</th>
              <th>Side</th>
              <th class="num">Fills</th>
              <th class="num">Gross (bps)</th>
              <th class="num">Net 1s</th>
              <th class="num">Net 10s</th>
              <th class="num">Net 60s</th>
              <th class="num">Realized PnL ($)</th>
            </tr>
          </thead>
          <tbody id="markouts-tbody"></tbody>
        </table>
      </div>
    </section>

    <section class="card">
      <div class="card-head">
        <h2>Recent Cloudflare R2 Tick Recordings (Zero TTL)</h2>
        <span class="muted">Bucket: mm-ticks / prefix ticks/</span>
      </div>
      <div id="r2-note" class="note-warn hidden"></div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Object Key</th>
              <th class="num">Size (MB)</th>
              <th>Uploaded (UTC)</th>
            </tr>
          </thead>
          <tbody id="r2-tbody"></tbody>
        </table>
      </div>
    </section>

    <section class="card">
      <div class="card-head">
        <h2>Epistemic Knowledge Base</h2>
        <div id="kb-tabs" class="tabs">
          <button type="button" data-status="" class="active">ALL</button>
          <button type="button" data-status="MEASURED">MEASURED</button>
          <button type="button" data-status="ASSUMPTION">ASSUMPTION</button>
          <button type="button" data-status="HYPOTHESIS">HYPOTHESIS</button>
          <button type="button" data-status="REFUTED">REFUTED</button>
        </div>
      </div>
      <div id="kb-list" class="kb-list"></div>
    </section>
    </div>

    <div id="tab-endpoints" class="tab-panel hidden">
      <div id="probes-note" class="note-warn hidden"></div>
      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-label">Probed IPs</div><div id="kpi-probe-ips" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">Venues Probed</div><div id="kpi-probe-venues" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">Failing IPs</div><div id="kpi-probe-failed" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">Fastest TCP p50 (ms)</div><div id="kpi-probe-best" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">Newest Probe</div><div id="kpi-probe-age" class="kpi-val">-</div></div>
      </div>
      <section class="card">
        <div class="card-head">
          <h2>Endpoint RTT (latest per host / venue / endpoint / IP)</h2>
          <div id="probe-region-tabs" class="tabs"></div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Venue</th>
                <th>Endpoint</th>
                <th>IP</th>
                <th>Host</th>
                <th class="num">TCP p50 (ms)</th>
                <th class="num">TLS p50 (ms)</th>
                <th class="num" title="Keep-alive HTTP time to first byte; includes the TCP round trip">Warm TTFB p50 (ms)</th>
                <th class="num">HTTP</th>
                <th>Edge POP</th>
                <th class="num">Age</th>
              </tr>
            </thead>
            <tbody id="probes-tbody"></tbody>
          </table>
        </div>
        <div class="card-foot muted">
          <span>Green = fastest measured IP per venue. Dimmed rows are older than 24h.</span>
        </div>
      </section>
      <section class="card">
        <div class="card-head">
          <h2>WS Race (which IP delivers the same frame first)</h2>
          <span class="muted">mm probe ws-race</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Venue</th>
                <th>Stream</th>
                <th>IP</th>
                <th>Host</th>
                <th class="num">Win %</th>
                <th class="num">Lead p50 (us)</th>
                <th class="num">TCP p50 (ms)</th>
                <th class="num">Age</th>
              </tr>
            </thead>
            <tbody id="race-tbody"></tbody>
          </table>
        </div>
      </section>
    </div>

    <div id="tab-experiments" class="tab-panel hidden">
      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-label">Runs In View</div><div id="kpi-exp-count" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">PASS</div><div id="kpi-exp-pass" class="kpi-val pos">-</div></div>
        <div class="kpi"><div class="kpi-label">REJECT</div><div id="kpi-exp-reject" class="kpi-val neg">-</div></div>
        <div class="kpi"><div class="kpi-label">Best OOS IC</div><div id="kpi-exp-ic" class="kpi-val">-</div></div>
        <div class="kpi"><div class="kpi-label">Newest Run</div><div id="kpi-exp-age" class="kpi-val">-</div></div>
      </div>
      <section class="card">
        <div class="card-head">
          <h2>Experiment Ledger</h2>
          <div id="exp-verdict-tabs" class="tabs">
            <button type="button" data-verdict="" class="active">ALL</button>
            <button type="button" data-verdict="PASS">PASS</button>
            <button type="button" data-verdict="REJECT">REJECT</button>
            <button type="button" data-verdict="UNGATED">UNGATED</button>
            <button type="button" data-verdict="ERROR">ERROR</button>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Time (UTC)</th>
                <th>Kind</th>
                <th>Venue</th>
                <th>Symbol</th>
                <th>Dataset</th>
                <th class="num">OOS IC</th>
                <th class="num">Net (bps)</th>
                <th>Verdict</th>
                <th>Git</th>
                <th>Reasons</th>
              </tr>
            </thead>
            <tbody id="exp-tbody"></tbody>
          </table>
        </div>
        <div class="card-foot">
          <button id="btn-exp-more" type="button">Load older</button>
          <span id="exp-note" class="muted">Click a run to inspect its full summary. Live capital requires PASS.</span>
        </div>
      </section>
      <section id="exp-detail-card" class="card hidden">
        <div class="card-head">
          <h2 id="exp-detail-title">Run detail</h2>
          <button id="btn-exp-detail-close" type="button">Close</button>
        </div>
        <pre id="exp-detail-body" class="detail-pre"></pre>
      </section>
    </div>
  </main>

  <script>
    (() => {
      const TOKEN_KEY = "mm_control_plane_token";
      let activeKbStatus = "";
      let pollHandle = null;
      const DAY_MS = 24 * 60 * 60 * 1000;
      const PROBE_LIMIT = 1000;
      let activeTab = "overview";
      // Latest probes for the selected region ("" = all), fetched from /api/probes, not the overview.
      let probeRows = [];
      let probeRegion = "";
      let probeTruncated = false;
      // [{aws_region, rows}] for the whole latest table, from the server (not from the capped rows).
      let probeRegions = [];
      let probeFetchSeq = 0;
      // "paged" = the operator loaded older pages or picked a verdict filter, so polling must not
      // replace the list with the overview's first page.
      const expState = { verdict: "", rows: [], cursor: null, paged: false, selectedRunId: "" };

      const el = (id) => document.getElementById(id);
      const getToken = () => sessionStorage.getItem(TOKEN_KEY) || "";

      function fmtNum(n, digits = 1) {
        return typeof n === "number" && Number.isFinite(n) ? n.toFixed(digits) : "-";
      }

      function fmtSigned(n, digits = 2) {
        if (typeof n !== "number" || !Number.isFinite(n)) return "-";
        return (n >= 0 ? "+" : "") + n.toFixed(digits);
      }

      function fmtAge(tsMs) {
        const diffSec = Math.max(0, Math.floor((Date.now() - tsMs) / 1000));
        if (diffSec < 60) return diffSec + "s";
        if (diffSec < 3600) return Math.floor(diffSec / 60) + "m";
        return Math.floor(diffSec / 3600) + "h";
      }

      function clearChildren(node) {
        while (node.firstChild) node.removeChild(node.firstChild);
      }

      function td(text, cls = "") {
        const cell = document.createElement("td");
        if (cls) cell.className = cls;
        cell.textContent = String(text);
        return cell;
      }

      async function apiFetch(path) {
        const token = getToken();
        const res = await fetch(path, {
          headers: { Authorization: "Bearer " + token },
          cache: "no-store",
        });
        if (res.status === 401 || res.status === 503) {
          const data = await res.json().catch(() => ({}));
          throw new Error(data.message || ("Auth error " + res.status));
        }
        if (!res.ok) {
          throw new Error("HTTP " + res.status);
        }
        return res.json();
      }

      function renderRiskBanner(riskRows) {
        const banner = el("risk-banner");
        clearChildren(banner);
        if (!riskRows || riskRows.length === 0) {
          banner.className = "banner empty";
          banner.textContent = "No risk telemetry received yet.";
          return;
        }
        const haltedHosts = riskRows.filter((r) => r.halted);
        const title = document.createElement("div");
        title.className = "banner-title";
        const detail = document.createElement("div");
        detail.style.fontFamily = "var(--mono)";

        if (haltedHosts.length > 0) {
          banner.className = "banner halted";
          title.textContent = "KILL SWITCH HALTED (" + haltedHosts.length + " host)";
          detail.textContent = haltedHosts
            .map((h) => h.host + ": " + (h.halt_reason || "unspecified") + " | gross=$" + fmtNum(h.gross_notional_usd, 0) + " net=$" + fmtNum(h.net_notional_usd, 0) + " pnl=$" + fmtSigned(h.daily_pnl_usd, 2))
            .join(" ; ");
        } else {
          banner.className = "banner ok";
          title.textContent = "RISK GUARD NORMAL (" + riskRows.length + " host active)";
          detail.textContent = riskRows
            .map((h) => h.host + " gross=$" + fmtNum(h.gross_notional_usd, 0) + " net=$" + fmtNum(h.net_notional_usd, 0) + " daily_pnl=$" + fmtSigned(h.daily_pnl_usd, 2) + " (" + fmtAge(h.ts_ms) + " ago)")
            .join(" | ");
        }
        banner.appendChild(title);
        banner.appendChild(detail);
      }

      function renderVenues(venues) {
        const tbody = el("venues-tbody");
        clearChildren(tbody);
        if (!venues || venues.length === 0) {
          const tr = document.createElement("tr");
          const cell = td("No venue telemetry snapshots ingested yet.", "muted");
          cell.colSpan = 10;
          tr.appendChild(cell);
          tbody.appendChild(tr);
          return;
        }
        for (const v of venues) {
          const tr = document.createElement("tr");
          tr.appendChild(td(v.venue));
          tr.appendChild(td(v.host, "muted"));
          tr.appendChild(td(v.accepted.toLocaleString(), "num"));
          tr.appendChild(td(v.dups.toLocaleString(), "num"));
          tr.appendChild(td(fmtNum(v.dedup_pct, 1) + "%", "num"));
          tr.appendChild(td(v.parse_errors.toLocaleString(), "num" + (v.parse_errors > 0 ? " neg" : "")));
          tr.appendChild(td(fmtNum(v.parse_p50_us, 1), "num"));
          tr.appendChild(td(fmtNum(v.saved_p95_us, 1), "num pos"));
          tr.appendChild(td(fmtNum(v.exchange_lag_p50_ms, 1), "num"));
          tr.appendChild(td(fmtAge(v.ts_ms), "num muted"));
          tbody.appendChild(tr);
        }
      }

      function renderMarkouts(markouts) {
        const tbody = el("markouts-tbody");
        clearChildren(tbody);
        if (!markouts || markouts.length === 0) {
          const tr = document.createElement("tr");
          const cell = td("No markout summaries ingested yet.", "muted");
          cell.colSpan = 10;
          tr.appendChild(cell);
          tbody.appendChild(tr);
          return;
        }
        for (const m of markouts) {
          const tr = document.createElement("tr");
          tr.appendChild(td(new Date(m.ts_ms).toISOString().slice(0, 19) + "Z", "muted"));
          tr.appendChild(td(m.venue));
          tr.appendChild(td(m.symbol));
          tr.appendChild(td(m.side));
          tr.appendChild(td(m.fills.toLocaleString(), "num"));
          tr.appendChild(td(fmtSigned(m.gross_edge_bps, 2), "num " + (m.gross_edge_bps >= 0 ? "pos" : "neg")));
          tr.appendChild(td(fmtSigned(m.net_1s_bps, 2), "num " + (m.net_1s_bps >= 0 ? "pos" : "neg")));
          tr.appendChild(td(fmtSigned(m.net_10s_bps, 2), "num " + (m.net_10s_bps >= 0 ? "pos" : "neg")));
          tr.appendChild(td(fmtSigned(m.net_60s_bps, 2), "num " + (m.net_60s_bps >= 0 ? "pos" : "neg")));
          tr.appendChild(td(fmtSigned(m.realized_pnl_usd, 2), "num " + (m.realized_pnl_usd >= 0 ? "pos" : "neg")));
          tbody.appendChild(tr);
        }
      }

      function renderRecordings(rec) {
        const tbody = el("r2-tbody");
        clearChildren(tbody);
        const items = (rec && rec.items) || [];
        const scanned = (rec && typeof rec.scanned === "number") ? rec.scanned : items.length;
        const capped = Boolean(rec && rec.truncated);
        // The KPI counts every object listed; when the listing hit its page cap that is a lower bound.
        el("kpi-r2-label").textContent = capped ? "R2 Tick Segments (listing capped)" : "R2 Tick Segments";
        el("kpi-r2").textContent = (capped ? "\u2265 " : "") + scanned.toLocaleString();
        el("kpi-r2").className = "kpi-val" + (capped ? " warn" : "");
        const note = el("r2-note");
        note.classList.toggle("hidden", !capped);
        note.textContent = capped
          ? "R2 listing stopped after " + scanned.toLocaleString() + " objects (R2 lists keys oldest first), so the newest segments may be missing below."
          : "";
        if (items.length === 0) {
          const tr = document.createElement("tr");
          const cell = td("No R2 recordings found under ticks/.", "muted");
          cell.colSpan = 3;
          tr.appendChild(cell);
          tbody.appendChild(tr);
          return;
        }
        for (const obj of items) {
          const tr = document.createElement("tr");
          tr.appendChild(td(obj.key));
          tr.appendChild(td((obj.size_bytes / (1024 * 1024)).toFixed(2), "num"));
          tr.appendChild(td(obj.uploaded_at, "muted"));
          tbody.appendChild(tr);
        }
      }

      function renderKnowledgeEntries(entries) {
        const list = el("kb-list");
        clearChildren(list);
        if (!entries || entries.length === 0) {
          const empty = document.createElement("div");
          empty.className = "muted";
          empty.textContent = "No knowledge entries found for this filter.";
          list.appendChild(empty);
          return;
        }
        for (const entry of entries) {
          const card = document.createElement("article");
          card.className = "kb-item";

          const meta = document.createElement("div");
          meta.className = "kb-meta";

          const pill = document.createElement("span");
          pill.className = "pill pill-" + entry.status;
          pill.textContent = entry.status;

          const idSpan = document.createElement("span");
          idSpan.className = "kb-id";
          idSpan.textContent = entry.id;

          const titleSpan = document.createElement("span");
          titleSpan.className = "kb-title";
          titleSpan.textContent = entry.title;

          meta.appendChild(pill);
          meta.appendChild(idSpan);
          meta.appendChild(titleSpan);
          card.appendChild(meta);

          const body = document.createElement("p");
          body.className = "kb-body";
          body.textContent = entry.body;
          card.appendChild(body);

          const ref = document.createElement("div");
          ref.className = "kb-ref";
          ref.textContent =
            (entry.evidence_ref ? "Evidence: " + entry.evidence_ref + " · " : "") +
            "Updated: " + new Date(entry.updated_at).toISOString();
          card.appendChild(ref);

          list.appendChild(card);
        }
      }

      function updateTabBadges(counts) {
        if (!counts) return;
        const total =
          (counts.MEASURED || 0) +
          (counts.ASSUMPTION || 0) +
          (counts.HYPOTHESIS || 0) +
          (counts.REFUTED || 0);
        for (const btn of el("kb-tabs").querySelectorAll("button")) {
          const st = btn.getAttribute("data-status") || "";
          const label = st || "ALL";
          const c = st ? (counts[st] || 0) : total;
          btn.textContent = label + " (" + c + ")";
        }
      }

      function emptyRow(tbody, colSpan, message) {
        const tr = document.createElement("tr");
        const cell = td(message, "muted");
        cell.colSpan = colSpan;
        tr.appendChild(cell);
        tbody.appendChild(tr);
      }

      function fmtUtc(tsMs) {
        return new Date(tsMs).toISOString().slice(0, 19).replace("T", " ");
      }

      function truncate(text, max) {
        const s = String(text);
        return s.length > max ? s.slice(0, max - 1) + "\u2026" : s;
      }

      function renderProbeRegionTabs() {
        const tabs = el("probe-region-tabs");
        clearChildren(tabs);
        const total = probeRegions.reduce((acc, r) => acc + r.rows, 0);
        const choices = [{ aws_region: "", rows: total }].concat(probeRegions);
        for (const { aws_region: region, rows } of choices) {
          const btn = document.createElement("button");
          btn.type = "button";
          btn.textContent = (region || "ALL REGIONS") + " (" + rows + ")";
          btn.setAttribute("data-region", region);
          if (region === probeRegion) btn.className = "active";
          tabs.appendChild(btn);
        }
      }

      function probeCells(tr, r) {
        tr.appendChild(td(r.venue));
        const endpointCell = td(truncate(r.endpoint, 40));
        endpointCell.title = r.endpoint;
        tr.appendChild(endpointCell);
        tr.appendChild(td(r.ip));
        tr.appendChild(td(r.host, "muted"));
      }

      function fastestByVenue(rows, metric, pickMax) {
        const best = new Map();
        for (const r of rows) {
          const v = r[metric];
          if (typeof v !== "number") continue;
          const cur = best.get(r.venue);
          if (cur === undefined || (pickMax ? v > cur : v < cur)) best.set(r.venue, v);
        }
        return best;
      }

      function renderProbes() {
        renderProbeRegionTabs();
        const note = el("probes-note");
        note.classList.toggle("hidden", !probeTruncated);
        const selected = probeRegion
          ? probeRegions.find((r) => r.aws_region === probeRegion)
          : { rows: probeRegions.reduce((acc, r) => acc + r.rows, 0) };
        note.textContent = probeTruncated
          ? "Showing the first " + probeRows.length + " of " + (selected ? selected.rows : "?") +
            " rows in venue order" + (probeRegion ? " for " + probeRegion : "") +
            ": later venues are not shown." + (probeRegion ? "" : " Pick a region to narrow the view.")
          : "";
        const inRegion = probeRows.slice();
        // Measured rows fastest-first within each venue; failures last.
        inRegion.sort((a, b) =>
          a.venue.localeCompare(b.venue) || ((a.tcp_p50_ms ?? Infinity) - (b.tcp_p50_ms ?? Infinity))
        );
        const rttRows = inRegion.filter((r) => r.kind === "endpoints");
        const raceRows = inRegion.filter((r) => r.kind === "ws_race");

        const failed = rttRows.filter((r) => r.error);
        const measured = rttRows.filter((r) => typeof r.tcp_p50_ms === "number");
        el("kpi-probe-ips").textContent = String(new Set(inRegion.map((r) => r.ip)).size);
        el("kpi-probe-venues").textContent = String(new Set(inRegion.map((r) => r.venue)).size);
        el("kpi-probe-failed").textContent = String(failed.length);
        el("kpi-probe-failed").className = "kpi-val" + (failed.length > 0 ? " neg" : "");
        el("kpi-probe-best").textContent = measured.length > 0
          ? fmtNum(Math.min(...measured.map((r) => r.tcp_p50_ms)), 3)
          : "-";
        el("kpi-probe-age").textContent = inRegion.length > 0
          ? fmtAge(Math.max(...inRegion.map((r) => r.probed_at_ms))) + " ago"
          : "-";

        const now = Date.now();
        const rttBody = el("probes-tbody");
        clearChildren(rttBody);
        if (rttRows.length === 0) {
          emptyRow(rttBody, 10, "No endpoint probes ingested yet. Run scripts/run_tokyo_probe.sh endpoints --post.");
        }
        const bestRtt = fastestByVenue(rttRows, "tcp_p50_ms", false);
        for (const r of rttRows) {
          const tr = document.createElement("tr");
          if (now - r.probed_at_ms > DAY_MS) tr.className = "stale";
          probeCells(tr, r);
          if (r.error && typeof r.tcp_p50_ms !== "number") {
            // A dead IP has no latency: show why across the latency, HTTP and POP columns.
            const errCell = td("FAILED: " + truncate(r.error, 90), "neg");
            errCell.colSpan = 5;
            errCell.title = r.error;
            tr.appendChild(errCell);
          } else {
            const isBest = bestRtt.get(r.venue) === r.tcp_p50_ms;
            tr.appendChild(td(fmtNum(r.tcp_p50_ms, 3), "num" + (isBest ? " best" : "")));
            tr.appendChild(td(fmtNum(r.tls_p50_ms, 3), "num"));
            tr.appendChild(td(fmtNum(r.origin_p50_ms, 3), "num"));
            tr.appendChild(td(r.status_code ?? "-", "num" + (r.status_code >= 400 ? " neg" : "")));
            tr.appendChild(td(r.edge_pop ?? "-", "muted"));
          }
          tr.appendChild(td(fmtAge(r.probed_at_ms), "num muted"));
          rttBody.appendChild(tr);
        }

        const raceBody = el("race-tbody");
        clearChildren(raceBody);
        if (raceRows.length === 0) {
          emptyRow(raceBody, 8, "No WS race results yet. Run scripts/run_tokyo_probe.sh ws-race --post.");
        }
        const bestWin = fastestByVenue(raceRows, "ws_win_pct", true);
        raceRows.sort((a, b) => a.venue.localeCompare(b.venue) || ((b.ws_win_pct ?? -1) - (a.ws_win_pct ?? -1)));
        for (const r of raceRows) {
          const tr = document.createElement("tr");
          if (now - r.probed_at_ms > DAY_MS) tr.className = "stale";
          probeCells(tr, r);
          if (r.error && typeof r.ws_win_pct !== "number") {
            const errCell = td("FAILED: " + truncate(r.error, 90), "neg");
            errCell.colSpan = 3;
            errCell.title = r.error;
            tr.appendChild(errCell);
          } else {
            const isBest = bestWin.get(r.venue) === r.ws_win_pct;
            tr.appendChild(td(fmtNum(r.ws_win_pct, 1), "num" + (isBest ? " best" : "")));
            tr.appendChild(td(fmtNum(r.ws_lead_p50_us, 1), "num"));
            tr.appendChild(td(fmtNum(r.tcp_p50_ms, 3), "num"));
          }
          tr.appendChild(td(fmtAge(r.probed_at_ms), "num muted"));
          raceBody.appendChild(tr);
        }
      }

      function renderExperiments() {
        const tbody = el("exp-tbody");
        clearChildren(tbody);
        const rows = expState.rows;
        el("kpi-exp-count").textContent = String(rows.length);
        el("kpi-exp-pass").textContent = String(rows.filter((r) => r.verdict === "PASS").length);
        el("kpi-exp-reject").textContent = String(rows.filter((r) => r.verdict === "REJECT").length);
        const ics = rows.map((r) => r.oos_ic).filter((v) => typeof v === "number");
        el("kpi-exp-ic").textContent = ics.length > 0 ? fmtSigned(Math.max(...ics), 4) : "-";
        el("kpi-exp-age").textContent = rows.length > 0 ? fmtAge(rows[0].ts_ms) + " ago" : "-";
        el("btn-exp-more").disabled = expState.cursor === null;

        if (rows.length === 0) {
          emptyRow(tbody, 10, "No experiment runs for this filter. Run scripts/run_research_cycle.sh --post.");
          return;
        }
        for (const r of rows) {
          const tr = document.createElement("tr");
          tr.className = "clickable" + (r.run_id === expState.selectedRunId ? " selected" : "");
          tr.setAttribute("data-run-id", r.run_id);
          tr.title = r.run_id;
          tr.appendChild(td(fmtUtc(r.ts_ms).slice(0, 16), "muted"));
          tr.appendChild(td(r.kind));
          tr.appendChild(td(r.venue ?? "-"));
          tr.appendChild(td(r.symbol ?? "-"));
          const ds = td(truncate(r.dataset, 26), "muted");
          ds.title = r.dataset;
          tr.appendChild(ds);
          tr.appendChild(td(fmtSigned(r.oos_ic, 4), "num" + (typeof r.oos_ic === "number" ? (r.oos_ic > 0 ? " pos" : " neg") : "")));
          tr.appendChild(td(fmtSigned(r.net_bps, 2), "num" + (typeof r.net_bps === "number" ? (r.net_bps > 0 ? " pos" : " neg") : "")));
          const verdictCell = document.createElement("td");
          const pill = document.createElement("span");
          pill.className = "pill pill-" + r.verdict;
          pill.textContent = r.verdict;
          verdictCell.appendChild(pill);
          tr.appendChild(verdictCell);
          tr.appendChild(td(r.git_sha.slice(0, 7), "muted"));
          const reasons = (r.verdict_reasons || []).join("; ");
          const reasonCell = td(truncate(reasons, 30), "muted");
          reasonCell.title = reasons;
          tr.appendChild(reasonCell);
          tbody.appendChild(tr);
        }
      }

      function experimentsQuery(withCursor) {
        const params = new URLSearchParams({ limit: "50" });
        if (expState.verdict) params.set("verdict", expState.verdict);
        if (withCursor && expState.cursor) {
          params.set("before_ts_ms", String(expState.cursor.before_ts_ms));
          params.set("before_id", String(expState.cursor.before_id));
        }
        return "/api/experiments?" + params.toString();
      }

      async function loadExperiments(append) {
        const data = await apiFetch(experimentsQuery(append));
        expState.rows = append ? expState.rows.concat(data.rows) : data.rows;
        expState.cursor = data.next_cursor;
        expState.paged = append || expState.verdict !== "";
        renderExperiments();
      }

      async function showExperimentDetail(runId) {
        expState.selectedRunId = runId;
        renderExperiments();
        const data = await apiFetch("/api/experiments/" + encodeURIComponent(runId));
        el("exp-detail-title").textContent = "Run detail \u00b7 " + data.run.run_id;
        el("exp-detail-body").textContent = JSON.stringify(data.run, null, 2);
        el("exp-detail-card").classList.remove("hidden");
      }

      async function loadProbes() {
        const params = new URLSearchParams({ view: "latest", limit: String(PROBE_LIMIT) });
        if (probeRegion) params.set("aws_region", probeRegion);
        const seq = ++probeFetchSeq;
        const data = await apiFetch("/api/probes?" + params.toString());
        // A region switch or poll may have started a newer request; never render a stale answer.
        if (seq !== probeFetchSeq) return;
        probeRows = data.rows || [];
        probeTruncated = Boolean(data.truncated);
        probeRegions = data.regions || [];
        renderProbes();
      }

      function showTab(name) {
        activeTab = name;
        for (const btn of el("main-tabs").querySelectorAll("button")) {
          btn.classList.toggle("active", btn.getAttribute("data-tab") === name);
        }
        for (const tab of ["overview", "endpoints", "experiments"]) {
          el("tab-" + tab).classList.toggle("hidden", tab !== name);
        }
        if (name === "endpoints") {
          loadProbes().catch((err) => showLocked(err.message));
        }
      }

      async function loadKnowledge() {
        const qs = activeKbStatus ? ("?status=" + encodeURIComponent(activeKbStatus)) : "";
        const data = await apiFetch("/api/knowledge" + qs);
        renderKnowledgeEntries(data.entries);
      }

      async function refreshAll() {
        const [overview, kb] = await Promise.all([
          apiFetch("/api/overview"),
          apiFetch("/api/knowledge" + (activeKbStatus ? ("?status=" + encodeURIComponent(activeKbStatus)) : "")),
        ]);

        renderRiskBanner(overview.risk);
        renderVenues(overview.venues);
        renderMarkouts(overview.markouts);
        renderRecordings(overview.recordings);
        updateTabBadges(overview.knowledge_counts);
        renderKnowledgeEntries(kb.entries);

        const venues = overview.venues || [];
        el("kpi-venues").textContent = String(venues.length);
        const avgDedup = venues.length > 0
          ? venues.reduce((acc, v) => acc + (v.dedup_pct || 0), 0) / venues.length
          : 0;
        el("kpi-dedup").textContent = venues.length > 0 ? avgDedup.toFixed(1) + "%" : "-";
        const totalPerr = venues.reduce((acc, v) => acc + (v.parse_errors || 0), 0);
        el("kpi-perr").textContent = String(totalPerr);
        el("kpi-perr").className = "kpi-val" + (totalPerr > 0 ? " neg" : "");

        const totalPnl = (overview.risk || []).reduce((acc, r) => acc + (r.daily_pnl_usd || 0), 0);
        el("kpi-pnl").textContent = (overview.risk && overview.risk.length > 0) ? ("$" + fmtSigned(totalPnl, 2)) : "-";
        el("kpi-pnl").className = "kpi-val " + (totalPnl >= 0 ? "pos" : "neg");

        if (activeTab === "endpoints") {
          await loadProbes();
        }
        if (!expState.paged) {
          expState.rows = (overview.experiments && overview.experiments.recent) || [];
          expState.cursor = (overview.experiments && overview.experiments.next_cursor) || null;
          renderExperiments();
        }
        el("last-updated").textContent = "Updated " + new Date(overview.generated_at_ms).toISOString().slice(11, 19) + " UTC";
      }

      function showLocked(msg = "") {
        if (pollHandle) { clearInterval(pollHandle); pollHandle = null; }
        el("dashboard").classList.add("hidden");
        el("hdr-controls").classList.add("hidden");
        el("auth-gate").classList.remove("hidden");
        el("auth-error").textContent = msg;
      }

      async function unlock() {
        el("auth-error").textContent = "";
        try {
          await refreshAll();
          el("auth-gate").classList.add("hidden");
          el("dashboard").classList.remove("hidden");
          el("hdr-controls").classList.remove("hidden");
          if (pollHandle) clearInterval(pollHandle);
          pollHandle = setInterval(() => {
            refreshAll().catch((err) => showLocked(err.message));
          }, 15000);
        } catch (err) {
          sessionStorage.removeItem(TOKEN_KEY);
          showLocked(err instanceof Error ? err.message : "Authentication failed");
        }
      }

      el("btn-login").addEventListener("click", () => {
        const val = el("token-input").value.trim();
        if (!val) {
          el("auth-error").textContent = "Enter a bearer token.";
          return;
        }
        sessionStorage.setItem(TOKEN_KEY, val);
        el("token-input").value = "";
        unlock();
      });

      el("token-input").addEventListener("keydown", (ev) => {
        if (ev.key === "Enter") el("btn-login").click();
      });

      el("btn-refresh").addEventListener("click", () => {
        refreshAll().catch((err) => showLocked(err.message));
      });

      el("btn-logout").addEventListener("click", () => {
        sessionStorage.removeItem(TOKEN_KEY);
        showLocked("");
      });

      el("kb-tabs").addEventListener("click", (ev) => {
        const target = ev.target;
        if (!(target instanceof HTMLButtonElement)) return;
        activeKbStatus = target.getAttribute("data-status") || "";
        for (const btn of el("kb-tabs").querySelectorAll("button")) {
          btn.classList.toggle("active", btn === target);
        }
        loadKnowledge().catch((err) => showLocked(err.message));
      });

      el("main-tabs").addEventListener("click", (ev) => {
        const target = ev.target;
        if (!(target instanceof HTMLButtonElement)) return;
        showTab(target.getAttribute("data-tab") || "overview");
      });

      el("probe-region-tabs").addEventListener("click", (ev) => {
        const target = ev.target;
        if (!(target instanceof HTMLButtonElement)) return;
        probeRegion = target.getAttribute("data-region") || "";
        renderProbeRegionTabs();
        loadProbes().catch((err) => showLocked(err.message));
      });

      el("exp-verdict-tabs").addEventListener("click", (ev) => {
        const target = ev.target;
        if (!(target instanceof HTMLButtonElement)) return;
        expState.verdict = target.getAttribute("data-verdict") || "";
        for (const btn of el("exp-verdict-tabs").querySelectorAll("button")) {
          btn.classList.toggle("active", btn === target);
        }
        loadExperiments(false).catch((err) => showLocked(err.message));
      });

      el("btn-exp-more").addEventListener("click", () => {
        loadExperiments(true).catch((err) => showLocked(err.message));
      });

      el("exp-tbody").addEventListener("click", (ev) => {
        const target = ev.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-run-id]");
        if (!row) return;
        showExperimentDetail(row.getAttribute("data-run-id") || "").catch((err) => showLocked(err.message));
      });

      el("btn-exp-detail-close").addEventListener("click", () => {
        expState.selectedRunId = "";
        el("exp-detail-card").classList.add("hidden");
        renderExperiments();
      });

      if (getToken()) {
        unlock();
      }
    })();
  </script>
</body>
</html>`;

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const { pathname } = url;
    const method = request.method.toUpperCase();

    try {
      // Public lightweight liveness endpoint (leaks zero operational data)
      if (method === "GET" && pathname === "/healthz") {
        return jsonResponse({ ok: true, auth_configured: authConfig(env).ok }, 200);
      }

      // Operator dashboard shell (contains zero telemetry; API calls require valid Bearer token)
      if (method === "GET" && pathname === "/") {
        return htmlResponse(DASHBOARD_HTML, 200);
      }

      // All /api/* endpoints fail closed unless authenticated with constant-time Bearer token
      if (pathname.startsWith("/api/")) {
        const authFailure = await authenticateRequest(request, env, `${method} ${pathname}`);
        if (authFailure !== null) {
          return authFailure;
        }

        if (method === "POST" && pathname === "/api/telemetry") {
          return await handlePostTelemetry(request, env);
        }
        if (method === "POST" && pathname === "/api/knowledge/sync") {
          return await handlePostKnowledgeSync(request, env);
        }
        if (method === "GET" && pathname === "/api/overview") {
          return await handleGetOverview(env);
        }
        if (method === "GET" && pathname === "/api/knowledge") {
          return await handleGetKnowledge(url, env);
        }
        if (method === "POST" && pathname === "/api/probes") {
          return await handlePostProbes(request, env);
        }
        if (method === "GET" && pathname === "/api/probes") {
          return await handleGetProbes(url, env);
        }
        if (method === "POST" && pathname === "/api/experiments") {
          return await handlePostExperiments(request, env);
        }
        if (method === "GET" && pathname === "/api/experiments") {
          return await handleGetExperiments(url, env);
        }
        if (method === "GET" && pathname.startsWith("/api/experiments/")) {
          return await handleGetExperimentDetail(pathname.slice("/api/experiments/".length), env);
        }

        return jsonResponse({ error: "not_found", message: `No route for ${method} ${pathname}` }, 404);
      }

      return jsonResponse({ error: "not_found", message: `No route for ${method} ${pathname}` }, 404);
    } catch (err) {
      if (err instanceof ValidationError) {
        return jsonResponse({ error: "validation_error", message: err.message }, err.status);
      }
      const message = err instanceof Error ? err.message : String(err);
      console.error(`worker_error method=${method} path=${pathname} error=${message}`);
      return jsonResponse({ error: "internal_error", message: "Internal control plane error" }, 500);
    }
  },
} satisfies ExportedHandler<Env>;
