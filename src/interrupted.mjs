// Guarded compare-and-set settlement for run records.
//
// Every terminal write is conditional on the run still being 'running'
// (WHERE id = $1 AND status = 'running'), so when a worker commit, a forced
// shutdown release and a reaper sweep race on the same run, exactly one of
// them settles it and the others observe rowCount 0.
//
// Raw driver errors never reach the caller. They are mapped to a fixed set of
// user-facing messages that contain no host names, ports, connection strings,
// user names, passwords or stack traces. The raw error is handed only to an
// optional operator hook (onInternalError) for private logging.

export const RUN_STATUS = Object.freeze({
  RUNNING: "running",
  COMPLETED: "completed",
  FAILED: "failed",
  INTERRUPTED: "interrupted"
});

export const INTERRUPT_REASONS = Object.freeze({
  worker_shutdown: "The run was interrupted because its worker shut down. It will be retried if attempts remain.",
  lease_lost: "The run was interrupted because its worker stopped holding the job.",
  permanently_failed: "The run was interrupted because its job used all of its retry attempts.",
  job_missing: "The run was interrupted because its job no longer exists."
});

export const PUBLIC_ERROR_MESSAGES = Object.freeze({
  DB_UNAVAILABLE: "The job store is temporarily unavailable. Please retry shortly.",
  DB_TIMEOUT: "The job store did not respond in time. Please retry shortly.",
  DB_CONFLICT: "The run changed while it was being updated. Please refresh and retry.",
  INTERNAL: "An internal error occurred while updating the run."
});

export const SETTLE_INTERRUPTED_SQL =
  "UPDATE runs SET status = 'interrupted', error_message = $2, finished_at = now() WHERE id = $1 AND status = 'running' RETURNING id";

export const COMPLETE_RUN_SQL =
  "UPDATE runs SET status = 'completed', finished_at = now() WHERE id = $1 AND status = 'running' RETURNING id";

const UNAVAILABLE_CODES = new Set([
  "ECONNREFUSED", "ECONNRESET", "ENOTFOUND", "EHOSTUNREACH", "ENETUNREACH", "EAI_AGAIN", "EPIPE",
  "08000", "08001", "08003", "08004", "08006", "57P01", "57P02", "57P03", "53300"
]);
const TIMEOUT_CODES = new Set(["ETIMEDOUT", "57014"]);
const CONFLICT_CODES = new Set(["40001", "40P01", "55P03"]);
const TIMEOUT_NAMES = new Set(["TimeoutError", "AbortError"]);

function readOwnString(obj, key) {
  // Property access on hostile error objects can throw (getters, proxies).
  try {
    if (obj === null || (typeof obj !== "object" && typeof obj !== "function")) return null;
    const v = obj[key];
    return typeof v === "string" ? v : null;
  } catch {
    return null;
  }
}

export function classifyDbError(err) {
  const code = readOwnString(err, "code");
  const name = readOwnString(err, "name");
  if (code !== null && UNAVAILABLE_CODES.has(code)) return "DB_UNAVAILABLE";
  if ((code !== null && TIMEOUT_CODES.has(code)) || (name !== null && TIMEOUT_NAMES.has(name))) return "DB_TIMEOUT";
  if (code !== null && CONFLICT_CODES.has(code)) return "DB_CONFLICT";
  return "INTERNAL";
}

export function toPublicError(err) {
  const code = classifyDbError(err);
  return Object.freeze({ code, message: PUBLIC_ERROR_MESSAGES[code] });
}

function assertRunId(runId) {
  const ok = (typeof runId === "number" && Number.isSafeInteger(runId) && runId > 0) ||
    (typeof runId === "string" && runId.length > 0 && runId.length <= 128);
  if (!ok) throw new TypeError("runId must be a positive safe integer or a non-empty string");
}

function notifyOperator(hook, err) {
  if (typeof hook !== "function") return;
  try {
    hook(err);
  } catch {
    // An operator logging hook must never change the settlement outcome.
  }
}

async function guardedSettle(db, sql, params, runId, onInternalError) {
  try {
    const res = await db.query(sql, params);
    const settled = Boolean(res) && res.rowCount === 1;
    return { ok: true, settled, runId, outcome: settled ? "settled" : "already_settled" };
  } catch (err) {
    notifyOperator(onInternalError, err);
    return { ok: false, settled: false, runId, outcome: "error", error: toPublicError(err) };
  }
}

export async function settleInterrupted(db, runId, reason, { onInternalError } = {}) {
  assertRunId(runId);
  if (!Object.prototype.hasOwnProperty.call(INTERRUPT_REASONS, reason)) {
    throw new TypeError("reason must be one of the INTERRUPT_REASONS keys");
  }
  return guardedSettle(db, SETTLE_INTERRUPTED_SQL, [runId, INTERRUPT_REASONS[reason]], runId, onInternalError);
}

export async function completeRun(db, runId, { onInternalError } = {}) {
  assertRunId(runId);
  return guardedSettle(db, COMPLETE_RUN_SQL, [runId], runId, onInternalError);
}
