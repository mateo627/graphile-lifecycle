// Production guards for a Postgres job-queue deployment:
//   1. Schema-install refusal: only the migrate step may run DDL. API and
//      worker processes that try to auto-install or auto-migrate the queue
//      schema are refused before the statement reaches the database.
//   2. /readyz with a ledger version check and a per-check timeout budget.
//   3. Atomic batch fan-out: every job in a batch is inserted, or none is.
//   4. Keyed delayed job replacement (jobKeyMode 'replace', plus
//      'preserve_run_at' and 'unsafe_dedupe').

import { toPublicError } from "./interrupted.mjs";

// ---------------------------------------------------------------------------
// 1. Schema-install refusal
// ---------------------------------------------------------------------------

export const ROLES = Object.freeze(["api", "worker", "migrate"]);
const DDL_KEYWORDS = new Set([
  "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE", "COMMENT", "DO", "REINDEX", "CLUSTER", "SECURITY"
]);

export class SchemaInstallRefusedError extends Error {
  constructor(role) {
    super("Schema changes are only allowed in the migrate step.");
    this.name = "SchemaInstallRefusedError";
    this.code = "SCHEMA_INSTALL_REFUSED";
    this.role = role;
  }
}

export function resolveRole(env = process.env) {
  const role = env && typeof env.APP_ROLE === "string" ? env.APP_ROLE : "";
  if (!ROLES.includes(role)) {
    throw new TypeError("APP_ROLE must be one of api, worker, migrate");
  }
  return role;
}

function isDollarTagChar(c, first) {
  if (c === undefined) return false;
  const alpha = (c >= "A" && c <= "Z") || (c >= "a" && c <= "z") || c === "_";
  if (first) return alpha;
  return alpha || (c >= "0" && c <= "9");
}

// Removes comments and every kind of literal so keywords inside them cannot
// trigger (or hide) a match. Returns null when the text cannot be read
// (unterminated comment or literal): callers treat that as DDL (fail closed).
export function stripSqlNoise(sql) {
  let out = "";
  let i = 0;
  const n = sql.length;
  while (i < n) {
    const c = sql[i];
    if (c === "-" && sql[i + 1] === "-") {
      while (i < n && sql[i] !== "\n") i += 1;
      out += " ";
      continue;
    }
    if (c === "/" && sql[i + 1] === "*") {
      let depth = 1;
      i += 2;
      while (i < n && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") { depth += 1; i += 2; continue; }
        if (sql[i] === "*" && sql[i + 1] === "/") { depth -= 1; i += 2; continue; }
        i += 1;
      }
      if (depth > 0) return null;
      out += " ";
      continue;
    }
    if (c === "'" || ((c === "E" || c === "e") && sql[i + 1] === "'")) {
      const backslashEscapes = c !== "'";
      i += c === "'" ? 1 : 2;
      let closed = false;
      while (i < n) {
        if (backslashEscapes && sql[i] === "\\") { i += 2; continue; }
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") { i += 2; continue; }
          i += 1;
          closed = true;
          break;
        }
        i += 1;
      }
      if (!closed) return null;
      out += " '' ";
      continue;
    }
    if (c === '"') {
      i += 1;
      let closed = false;
      while (i < n) {
        if (sql[i] === '"') {
          if (sql[i + 1] === '"') { i += 2; continue; }
          i += 1;
          closed = true;
          break;
        }
        i += 1;
      }
      if (!closed) return null;
      out += ' "q" ';
      continue;
    }
    if (c === "$" && (sql[i + 1] === "$" || isDollarTagChar(sql[i + 1], true))) {
      let j = i + 1;
      while (isDollarTagChar(sql[j], j === i + 1)) j += 1;
      if (sql[j] === "$") {
        const tag = sql.slice(i, j + 1);
        const close = sql.indexOf(tag, j + 1);
        if (close === -1) return null;
        i = close + tag.length;
        out += " $body$ ";
        continue;
      }
    }
    out += c;
    i += 1;
  }
  return out;
}

export function isSchemaChange(sql) {
  if (typeof sql !== "string") return true;
  const clean = stripSqlNoise(sql);
  if (clean === null) return true;
  for (const statement of clean.split(";")) {
    const m = /^\s*([A-Za-z_]+)/.exec(statement);
    if (m && DDL_KEYWORDS.has(m[1].toUpperCase())) return true;
  }
  return false;
}

export function assertSchemaInstallAllowed(role) {
  if (role !== "migrate") throw new SchemaInstallRefusedError(role);
}

// Wraps a pg-style client so DDL from api/worker roles never reaches it.
export function guardDb(db, { role }) {
  function check(sql) {
    if (role !== "migrate" && isSchemaChange(sql)) throw new SchemaInstallRefusedError(role);
  }
  const guarded = {
    async query(sql, params) {
      check(sql);
      return db.query(sql, params);
    }
  };
  if (typeof db.transaction === "function") {
    guarded.transaction = (fn) =>
      db.transaction((tx) =>
        fn({
          async query(sql, params) {
            check(sql);
            return tx.query(sql, params);
          }
        })
      );
  }
  return guarded;
}

// ---------------------------------------------------------------------------
// 2. /readyz with a ledger version check and per-check timeout budgets
// ---------------------------------------------------------------------------

export const LEDGER_VERSION_SQL = "SELECT version FROM schema_ledger ORDER BY version DESC LIMIT 1";

const SAFE_REASONS = new Set(["ok", "timeout", "error", "failed", "ledger_behind", "ledger_ahead", "ledger_missing"]);

const defaultTimers = {
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (id) => clearTimeout(id),
  now: () => Date.now()
};

export function ledgerVersionCheck(db, { expectedVersion, mode = "at_least", timeoutMs = 1000 } = {}) {
  if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0) {
    throw new TypeError("expectedVersion must be a non-negative integer");
  }
  if (mode !== "at_least" && mode !== "exact") throw new TypeError("mode must be at_least or exact");
  return {
    name: "ledger_version",
    timeoutMs,
    async run() {
      const res = await db.query(LEDGER_VERSION_SQL, []);
      const row = res.rows[0];
      if (!row || !Number.isSafeInteger(row.version)) return { ok: false, reason: "ledger_missing" };
      if (row.version < expectedVersion) return { ok: false, reason: "ledger_behind" };
      if (mode === "exact" && row.version > expectedVersion) return { ok: false, reason: "ledger_ahead" };
      return { ok: true };
    }
  };
}

async function runCheck(check, timers) {
  const started = timers.now();
  const controller = new AbortController();
  let timer = null;
  const timeout = new Promise((resolve) => {
    timer = timers.setTimeout(() => {
      controller.abort();
      resolve({ ok: false, reason: "timeout" });
    }, check.timeoutMs);
  });
  const work = (async () => {
    try {
      const r = await check.run(controller.signal);
      if (r && r.ok === true) return { ok: true, reason: "ok" };
      const reason = r && SAFE_REASONS.has(r.reason) && r.reason !== "ok" ? r.reason : "failed";
      return { ok: false, reason };
    } catch {
      return { ok: false, reason: "error" };
    }
  })();
  const outcome = await Promise.race([work, timeout]);
  timers.clearTimeout(timer);
  return { name: check.name, ok: outcome.ok, reason: outcome.reason, ms: timers.now() - started };
}

export function createReadyz({ checks, timers = defaultTimers } = {}) {
  if (!Array.isArray(checks) || checks.length === 0) throw new TypeError("checks must be a non-empty array");
  const names = new Set();
  for (const c of checks) {
    if (!c || typeof c.name !== "string" || typeof c.run !== "function") throw new TypeError("each check needs name and run");
    if (names.has(c.name)) throw new TypeError("check names must be unique");
    names.add(c.name);
    if (typeof c.timeoutMs !== "number" || !Number.isFinite(c.timeoutMs) || c.timeoutMs <= 0) {
      throw new TypeError("each check needs a positive timeoutMs");
    }
  }
  return async function readyz() {
    const results = await Promise.all(checks.map((c) => runCheck(c, timers)));
    const ok = results.every((r) => r.ok);
    return { status: ok ? 200 : 503, body: { ok, checks: results } };
  };
}

export function readyzHandler(readyz) {
  return (req, res) => {
    readyz().then(
      (r) => {
        res.writeHead(r.status, { "content-type": "application/json", "cache-control": "no-store" });
        res.end(JSON.stringify(r.body));
      },
      () => {
        res.writeHead(503, { "content-type": "application/json", "cache-control": "no-store" });
        res.end(JSON.stringify({ ok: false, checks: [] }));
      }
    );
  };
}

// ---------------------------------------------------------------------------
// 3 and 4. Job insertion: atomic batch fan-out and keyed replacement
// ---------------------------------------------------------------------------

export const INSERT_JOB_SQL =
  "INSERT INTO jobs (task, payload, run_at, attempts, max_attempts, key) VALUES ($1, $2, $3, 0, $4, $5) RETURNING id";
export const FIND_KEYED_JOB_SQL = "SELECT id, locked_by, run_at FROM jobs WHERE key = $1 FOR UPDATE";
export const REPLACE_JOB_SQL =
  "UPDATE jobs SET task = $2, payload = $3, run_at = $4, attempts = 0, max_attempts = $5, last_error = NULL WHERE id = $1 AND locked_by IS NULL RETURNING id";
export const REPLACE_JOB_KEEP_RUN_AT_SQL =
  "UPDATE jobs SET task = $2, payload = $3, attempts = 0, max_attempts = $4, last_error = NULL WHERE id = $1 AND locked_by IS NULL RETURNING id";
export const DETACH_KEY_SQL = "UPDATE jobs SET key = NULL WHERE id = $1";

export const JOB_KEY_MODES = Object.freeze(["replace", "preserve_run_at", "unsafe_dedupe"]);
const TASK_RE = /^[A-Za-z0-9_:.-]{1,128}$/;

export function normalizeJobSpec(spec, now = Date.now()) {
  if (!spec || typeof spec !== "object") throw new TypeError("job spec must be an object");
  if (typeof spec.task !== "string" || !TASK_RE.test(spec.task)) throw new TypeError("task must match [A-Za-z0-9_:.-]{1,128}");
  const payload = spec.payload === undefined ? {} : spec.payload;
  let payloadText;
  try {
    payloadText = JSON.stringify(payload);
  } catch {
    throw new TypeError("payload must be JSON serializable");
  }
  if (typeof payloadText !== "string") throw new TypeError("payload must be JSON serializable");
  let runAt = now;
  if (spec.runAt !== undefined) {
    runAt = spec.runAt instanceof Date ? spec.runAt.getTime() : spec.runAt;
    if (typeof runAt !== "number" || !Number.isFinite(runAt)) throw new TypeError("runAt must be a Date or epoch milliseconds");
  }
  const maxAttempts = spec.maxAttempts === undefined ? 25 : spec.maxAttempts;
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 1000) throw new TypeError("maxAttempts must be 1..1000");
  const jobKey = spec.jobKey === undefined ? null : spec.jobKey;
  if (jobKey !== null && (typeof jobKey !== "string" || jobKey.length === 0 || jobKey.length > 512)) {
    throw new TypeError("jobKey must be a non-empty string up to 512 characters");
  }
  const jobKeyMode = spec.jobKeyMode === undefined ? "replace" : spec.jobKeyMode;
  if (!JOB_KEY_MODES.includes(jobKeyMode)) throw new TypeError("jobKeyMode must be replace, preserve_run_at or unsafe_dedupe");
  return { task: spec.task, payloadText, runAt, maxAttempts, jobKey, jobKeyMode };
}

async function insertKeyed(tx, s) {
  if (s.jobKey === null) {
    const r = await tx.query(INSERT_JOB_SQL, [s.task, s.payloadText, s.runAt, s.maxAttempts, null]);
    return { id: r.rows[0].id, action: "inserted" };
  }
  const found = await tx.query(FIND_KEYED_JOB_SQL, [s.jobKey]);
  const existing = found.rows[0];
  if (!existing) {
    const r = await tx.query(INSERT_JOB_SQL, [s.task, s.payloadText, s.runAt, s.maxAttempts, s.jobKey]);
    return { id: r.rows[0].id, action: "inserted" };
  }
  if (s.jobKeyMode === "unsafe_dedupe") return { id: existing.id, action: "deduped" };
  if (existing.locked_by === null) {
    const r = s.jobKeyMode === "replace"
      ? await tx.query(REPLACE_JOB_SQL, [existing.id, s.task, s.payloadText, s.runAt, s.maxAttempts])
      : await tx.query(REPLACE_JOB_KEEP_RUN_AT_SQL, [existing.id, s.task, s.payloadText, s.maxAttempts]);
    if (r.rowCount === 1) return { id: existing.id, action: "replaced" };
  }
  // The keyed job is running: it keeps running without its key, and the new
  // values become a fresh job that owns the key.
  await tx.query(DETACH_KEY_SQL, [existing.id]);
  const r = await tx.query(INSERT_JOB_SQL, [s.task, s.payloadText, s.runAt, s.maxAttempts, s.jobKey]);
  return { id: r.rows[0].id, action: "inserted_after_detach" };
}

export async function addJob(db, spec, { now = Date.now(), onInternalError } = {}) {
  const s = normalizeJobSpec(spec, now);
  try {
    const out = await db.transaction((tx) => insertKeyed(tx, s));
    return { ok: true, ...out };
  } catch (err) {
    if (typeof onInternalError === "function") {
      try { onInternalError(err); } catch { /* logging must not change the outcome */ }
    }
    return { ok: false, error: toPublicError(err) };
  }
}

// Every spec is validated before the transaction starts, and every insert runs
// in one transaction: a failure on any job rolls back the whole batch.
export async function addJobsAtomic(db, specs, { now = Date.now(), onInternalError } = {}) {
  if (!Array.isArray(specs) || specs.length === 0) throw new TypeError("specs must be a non-empty array");
  const normalized = specs.map((spec) => normalizeJobSpec(spec, now));
  const keys = normalized.filter((s) => s.jobKey !== null).map((s) => s.jobKey);
  if (new Set(keys).size !== keys.length) throw new TypeError("a batch cannot repeat a jobKey");
  try {
    const results = await db.transaction(async (tx) => {
      const out = [];
      for (const s of normalized) out.push(await insertKeyed(tx, s));
      return out;
    });
    return { ok: true, ids: results.map((r) => r.id), results };
  } catch (err) {
    if (typeof onInternalError === "function") {
      try { onInternalError(err); } catch { /* logging must not change the outcome */ }
    }
    return { ok: false, error: toPublicError(err) };
  }
}
