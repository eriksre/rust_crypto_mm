/**
 * rust_crypto_mm Cloudflare Control Plane Worker
 *
 * Offloads all telemetry ingestion, R2 recording visibility, epistemic knowledge base browsing,
 * and operator dashboards off the latency-sensitive EC2 trading host.
 *
 * Security invariants:
 * - Fail-closed authentication: all /api/* routes return 503 if MM_API_TOKEN is unset or < 16 chars.
 * - Constant-time bearer token check via SHA-256 + crypto.subtle.timingSafeEqual.
 * - Strict body size, array length, string length, and numeric bounds validation at every boundary.
 * - Parameterized D1 queries only; HTML dashboard renders all untrusted strings via textContent.
 */

export interface Env {
  DB: D1Database;
  TICKS_BUCKET: R2Bucket;
  MM_API_TOKEN?: string;
}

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

const LIMITS = {
  MIN_TOKEN_LEN: 16,
  TELEMETRY_MAX_BYTES: 256 * 1024,
  KNOWLEDGE_MAX_BYTES: 512 * 1024,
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

/**
 * Constant-time bearer token authentication.
 * Fails closed with 503 if MM_API_TOKEN is missing or shorter than 16 characters.
 */
async function authenticateRequest(request: Request, env: Env): Promise<Response | null> {
  const configuredToken = env.MM_API_TOKEN?.trim() ?? "";
  if (configuredToken.length < LIMITS.MIN_TOKEN_LEN) {
    console.error("auth_not_configured: MM_API_TOKEN secret is missing or shorter than 16 chars");
    return jsonResponse(
      { error: "auth_not_configured", message: "Worker secret MM_API_TOKEN is not configured" },
      503
    );
  }

  const authHeader = request.headers.get("Authorization") ?? "";
  const prefix = "Bearer ";
  if (!authHeader.startsWith(prefix)) {
    return jsonResponse({ error: "unauthorized", message: "Missing Bearer token" }, 401);
  }

  const suppliedToken = authHeader.slice(prefix.length).trim();
  if (suppliedToken.length === 0 || suppliedToken.length > 512) {
    return jsonResponse({ error: "unauthorized", message: "Invalid Bearer token" }, 401);
  }

  // Hashing both inputs produces fixed 32-byte buffers so timingSafeEqual never leaks token length.
  const [expectedHash, suppliedHash] = await Promise.all([
    sha256Bytes(configuredToken),
    sha256Bytes(suppliedToken),
  ]);

  const subtle = crypto.subtle as SubtleCrypto & {
    timingSafeEqual(a: ArrayBufferView | ArrayBuffer, b: ArrayBufferView | ArrayBuffer): boolean;
  };

  if (!subtle.timingSafeEqual(expectedHash, suppliedHash)) {
    return jsonResponse({ error: "unauthorized", message: "Invalid Bearer token" }, 401);
  }

  return null;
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

function parseTelemetryBatch(raw: unknown): TelemetryBatchPayload {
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
      ts_ms: requireInt(item, "ts_ms", 1),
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
      ts_ms: requireInt(item, "ts_ms", 1),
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
      ts_ms: requireInt(item, "ts_ms", 1),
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

async function executeChunkedBatch(db: D1Database, statements: D1PreparedStatement[]): Promise<void> {
  for (let i = 0; i < statements.length; i += LIMITS.MAX_D1_STATEMENTS_PER_BATCH) {
    const chunk = statements.slice(i, i + LIMITS.MAX_D1_STATEMENTS_PER_BATCH);
    await db.batch(chunk);
  }
}

async function handlePostTelemetry(request: Request, env: Env): Promise<Response> {
  const raw = await readBoundedJson(request, LIMITS.TELEMETRY_MAX_BYTES);
  const payload = parseTelemetryBatch(raw);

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

  const statements: D1PreparedStatement[] = [];

  for (const s of payload.snapshots) {
    statements.push(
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
      )
    );
    statements.push(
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
      )
    );
  }

  for (const m of payload.markouts) {
    statements.push(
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
      )
    );
  }

  for (const r of payload.risk) {
    const haltedInt = r.halted ? 1 : 0;
    statements.push(
      insertRisk.bind(
        r.ts_ms,
        r.host,
        haltedInt,
        r.halt_reason,
        r.gross_notional_usd,
        r.net_notional_usd,
        r.daily_pnl_usd
      )
    );
    statements.push(
      upsertLatestRisk.bind(
        r.host,
        r.ts_ms,
        haltedInt,
        r.halt_reason,
        r.gross_notional_usd,
        r.net_notional_usd,
        r.daily_pnl_usd
      )
    );
  }

  await executeChunkedBatch(env.DB, statements);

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

  const statements = entries.map((entry) =>
    upsertEntry.bind(
      entry.id,
      entry.status,
      entry.title,
      entry.body,
      entry.evidence_ref,
      entry.updated_at
    )
  );

  await executeChunkedBatch(env.DB, statements);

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
 */
async function listNewestRecordings(
  bucket: R2Bucket,
  prefix: string,
  topN: number,
  maxPages: number
): Promise<{ truncated: boolean; items: RecordingSummary[] }> {
  let cursor: string | undefined;
  let truncated = false;
  let newest: Array<RecordingSummary & { uploadedMs: number }> = [];

  for (let pageIdx = 0; pageIdx < maxPages; pageIdx++) {
    const listOptions: R2ListOptions =
      cursor !== undefined
        ? { prefix, limit: LIMITS.R2_LIST_PAGE_SIZE, cursor }
        : { prefix, limit: LIMITS.R2_LIST_PAGE_SIZE };
    const page = await bucket.list(listOptions);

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
  const [venuesResult, markoutsResult, riskResult, knowledgeCountsResult, r2Recordings] =
    await Promise.all([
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

  return jsonResponse({
    generated_at_ms: Date.now(),
    venues: venuesResult.results,
    markouts: markoutsResult.results,
    risk: riskRows,
    knowledge_counts: knowledgeCounts,
    recordings: {
      truncated: r2Recordings.truncated,
      items: r2Recordings.items,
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
    <div id="risk-banner" class="banner empty"></div>

    <div class="kpi-grid">
      <div class="kpi"><div class="kpi-label">Active Venues</div><div id="kpi-venues" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Avg Dedup Ratio</div><div id="kpi-dedup" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Total Parse Errors</div><div id="kpi-perr" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">Daily PnL (USD)</div><div id="kpi-pnl" class="kpi-val">-</div></div>
      <div class="kpi"><div class="kpi-label">R2 Tick Segments</div><div id="kpi-r2" class="kpi-val">-</div></div>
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
  </main>

  <script>
    (() => {
      const TOKEN_KEY = "mm_control_plane_token";
      let activeKbStatus = "";
      let pollHandle = null;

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

        el("kpi-r2").textContent = String((overview.recordings && overview.recordings.items.length) || 0);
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
        const authConfigured = (env.MM_API_TOKEN?.trim().length ?? 0) >= LIMITS.MIN_TOKEN_LEN;
        return jsonResponse({ ok: true, auth_configured: authConfigured }, 200);
      }

      // Operator dashboard shell (contains zero telemetry; API calls require valid Bearer token)
      if (method === "GET" && pathname === "/") {
        return htmlResponse(DASHBOARD_HTML, 200);
      }

      // All /api/* endpoints fail closed unless authenticated with constant-time Bearer token
      if (pathname.startsWith("/api/")) {
        const authFailure = await authenticateRequest(request, env);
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
