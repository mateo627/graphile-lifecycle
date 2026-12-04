// Bounded shutdown coordinator for a Postgres job-queue runner.
//
// Timeline after the first shutdown request (a signal or a manual call):
//   t = 0        runner.stop() starts a graceful drain.
//   t = graceMs  if the drain has not finished, forcefulShutdown(): the active
//                jobs are snapshotted, runner.kill() is called best-effort, and
//                the snapshot is released in the database by `release` (job
//                lock cleared, run settled with a guarded compare-and-set).
//   t = hardMs   if anything is still pending, exit(HARD_BUDGET) no matter what.
// A second shutdown request while draining skips straight to the forced step.
//
// The release step never relies on runner.kill(): some runners make kill() a
// no-op once stop() has been called, which would otherwise leave jobs locked
// and runs stuck in 'running' until a lock timeout expires. exit() is called
// exactly once.

import { settleInterrupted } from "./interrupted.mjs";

export const EXIT_CODES = Object.freeze({ GRACEFUL: 0, FORCED: 1, HARD_BUDGET: 2 });

export const RELEASE_JOB_SQL =
  "UPDATE jobs SET locked_by = NULL, locked_at = NULL, last_error = $3 WHERE id = $1 AND locked_by = $2";

export const RELEASE_MESSAGE = "Released for retry because the worker shut down.";

const defaultTimers = {
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (id) => clearTimeout(id),
  now: () => Date.now()
};

const silentLogger = { info() {}, warn() {}, error() {} };

function positiveFinite(value, name) {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new TypeError(`${name} must be a positive finite number of milliseconds`);
  }
}

function safeLog(logger, level, message, fields) {
  try {
    logger[level](message, fields);
  } catch {
    // Logging must never break shutdown.
  }
}

export function createLifecycle({
  runner,
  release,
  graceMs = 25000,
  hardMs = 28000,
  exit,
  timers = defaultTimers,
  logger = silentLogger
} = {}) {
  if (!runner || typeof runner.stop !== "function") throw new TypeError("runner.stop() is required");
  if (typeof runner.activeJobs !== "function") throw new TypeError("runner.activeJobs() is required");
  if (typeof release !== "function") throw new TypeError("release(jobs) is required");
  if (typeof exit !== "function") throw new TypeError("exit(code) is required");
  positiveFinite(graceMs, "graceMs");
  positiveFinite(hardMs, "hardMs");
  if (hardMs <= graceMs) throw new TypeError("hardMs must be greater than graceMs");

  let state = "running";
  let signal = null;
  let startedAt = null;
  let graceTimer = null;
  let hardTimer = null;
  let result = null;
  let releaseResult = null;
  let resolveDone;
  const done = new Promise((resolve) => {
    resolveDone = resolve;
  });

  function exitOnce(code, outcome) {
    if (state === "exited") return false;
    state = "exited";
    if (graceTimer !== null) timers.clearTimeout(graceTimer);
    if (hardTimer !== null) timers.clearTimeout(hardTimer);
    graceTimer = null;
    hardTimer = null;
    result = Object.freeze({
      code,
      outcome,
      signal,
      elapsedMs: timers.now() - startedAt,
      release: releaseResult
    });
    safeLog(logger, code === EXIT_CODES.GRACEFUL ? "info" : "warn", "shutdown finished", { code, outcome });
    try {
      exit(code);
    } catch (err) {
      safeLog(logger, "error", "exit handler threw", { name: err && err.name });
    }
    resolveDone(result);
    return true;
  }

  async function forcefulShutdown(trigger) {
    if (state !== "draining") return;
    state = "forcing";
    if (graceTimer !== null) timers.clearTimeout(graceTimer);
    graceTimer = null;
    safeLog(logger, "warn", "forcing shutdown", { trigger });

    let jobs = [];
    try {
      const listed = runner.activeJobs();
      jobs = Array.isArray(listed) ? listed.slice() : [];
    } catch (err) {
      safeLog(logger, "error", "activeJobs() threw", { name: err && err.name });
    }

    if (typeof runner.kill === "function") {
      // Fire and forget: kill() may be a no-op, may reject, or may never settle.
      try {
        Promise.resolve(runner.kill()).catch(() => {});
      } catch {
        // A synchronous throw from kill() is ignored for the same reason.
      }
    }

    try {
      releaseResult = await release(jobs);
    } catch (err) {
      safeLog(logger, "error", "release failed", { name: err && err.name });
    }
    exitOnce(EXIT_CODES.FORCED, "forced");
  }

  function shutdown(sig = "manual") {
    if (state === "running") {
      state = "draining";
      signal = sig;
      startedAt = timers.now();
      graceTimer = timers.setTimeout(() => {
        graceTimer = null;
        forcefulShutdown("grace_elapsed");
      }, graceMs);
      hardTimer = timers.setTimeout(() => {
        hardTimer = null;
        exitOnce(EXIT_CODES.HARD_BUDGET, "hard_budget_exceeded");
      }, hardMs);
      Promise.resolve()
        .then(() => runner.stop())
        .then(
          () => {
            if (state === "draining") exitOnce(EXIT_CODES.GRACEFUL, "graceful");
          },
          (err) => {
            safeLog(logger, "error", "runner.stop() rejected", { name: err && err.name });
            forcefulShutdown("stop_failed");
          }
        );
    } else if (state === "draining") {
      forcefulShutdown("second_request");
    }
    return done;
  }

  return {
    shutdown,
    forcefulShutdown: () => forcefulShutdown("manual"),
    get state() {
      return state;
    },
    done
  };
}

// Release a snapshot of active jobs. For each job the run is settled first
// with the guarded CAS; only when this release wins that race is the job lock
// cleared (guarded on the lock owner). A worker commit uses the same CAS and
// deletes the job only when it wins, so exactly one of "completed and job
// deleted" or "interrupted and job unlocked for retry" can happen.
export async function releaseRunningJobs(db, { workerId, jobs, onInternalError } = {}) {
  if (typeof workerId !== "string" || workerId.length === 0) throw new TypeError("workerId is required");
  const list = Array.isArray(jobs) ? jobs : [];
  const summary = { jobs: list.length, unlocked: 0, settled: 0, alreadySettled: 0, errors: 0 };
  await Promise.all(
    list.map(async ({ jobId, runId }) => {
      if (runId !== undefined && runId !== null) {
        const s = await settleInterrupted(db, runId, "worker_shutdown", { onInternalError });
        if (!s.ok) {
          summary.errors += 1;
        } else if (s.settled) {
          summary.settled += 1;
        } else {
          // A commit or a reaper settled the run first; the job belongs to it.
          summary.alreadySettled += 1;
          return;
        }
      }
      try {
        const r = await db.query(RELEASE_JOB_SQL, [jobId, workerId, RELEASE_MESSAGE]);
        summary.unlocked += r.rowCount;
      } catch (err) {
        summary.errors += 1;
        if (typeof onInternalError === "function") {
          try { onInternalError(err); } catch { /* logging must not change the outcome */ }
        }
      }
    })
  );
  return summary;
}

// Wires process signals to a lifecycle. The first signal starts the drain, a
// second one forces the release. Returns a function that removes the handlers.
export function installSignalHandlers(lifecycle, { proc = process, signals = ["SIGTERM", "SIGINT"] } = {}) {
  const handlers = signals.map((sig) => {
    const handler = () => {
      lifecycle.shutdown(sig);
    };
    proc.on(sig, handler);
    return [sig, handler];
  });
  return function uninstall() {
    for (const [sig, handler] of handlers) proc.removeListener(sig, handler);
  };
}
