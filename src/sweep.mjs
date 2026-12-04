// Interrupted-run reaper.
//
// A run record is orphaned when it still says 'running' but no worker holds
// its job any more: the job is unlocked and has used all its attempts
// (permanently failed), the job is unlocked and waiting for a retry (the
// worker lost it), or the job row is gone. The reaper settles such runs with
// the guarded compare-and-set from interrupted.mjs, so any number of reapers
// can sweep at the same time and every orphan is settled exactly once.

import { settleInterrupted } from "./interrupted.mjs";

export const SWEEP_PAGE_SQL =
  "SELECT id, job_id FROM runs WHERE status = 'running' AND id > $1 ORDER BY id LIMIT $2";

export const JOB_STATE_SQL =
  "SELECT id, locked_by, attempts, max_attempts FROM jobs WHERE id = $1";

// Returns null when the run is healthy (its job is locked by a worker).
export function classifyOrphan(job) {
  if (!job) return "job_missing";
  if (job.locked_by !== null && job.locked_by !== undefined) return null;
  if (Number.isInteger(job.attempts) && Number.isInteger(job.max_attempts) && job.attempts >= job.max_attempts) {
    return "permanently_failed";
  }
  return "lease_lost";
}

export async function sweepOnce(db, { pageSize = 100, onInternalError, shouldStop = () => false } = {}) {
  if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > 10000) {
    throw new TypeError("pageSize must be an integer between 1 and 10000");
  }
  const summary = {
    scanned: 0,
    candidates: 0,
    settled: 0,
    lostRace: 0,
    errors: 0,
    settledIds: [],
    byReason: { permanently_failed: 0, lease_lost: 0, job_missing: 0 }
  };
  let cursor = 0;
  for (;;) {
    if (shouldStop()) break;
    let page;
    try {
      page = await db.query(SWEEP_PAGE_SQL, [cursor, pageSize]);
    } catch (err) {
      summary.errors += 1;
      if (typeof onInternalError === "function") {
        try { onInternalError(err); } catch { /* logging must not change the outcome */ }
      }
      break;
    }
    if (page.rows.length === 0) break;
    for (const run of page.rows) {
      summary.scanned += 1;
      cursor = run.id;
      let job;
      try {
        const res = await db.query(JOB_STATE_SQL, [run.job_id]);
        job = res.rows[0] ?? null;
      } catch (err) {
        summary.errors += 1;
        if (typeof onInternalError === "function") {
          try { onInternalError(err); } catch { /* logging must not change the outcome */ }
        }
        continue;
      }
      const reason = classifyOrphan(job);
      if (reason === null) continue;
      summary.candidates += 1;
      const r = await settleInterrupted(db, run.id, reason, { onInternalError });
      if (!r.ok) {
        summary.errors += 1;
      } else if (r.settled) {
        summary.settled += 1;
        summary.byReason[reason] += 1;
        summary.settledIds.push(run.id);
      } else {
        summary.lostRace += 1;
      }
    }
    if (page.rows.length < pageSize) break;
  }
  return summary;
}
