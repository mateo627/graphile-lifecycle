// End-to-end behaviour suite. Every test drives the public functions against
// the in-memory adapter (or a real child process and a real HTTP server) and
// asserts on what a caller or an operator would observe: exit codes, rows in
// the job store, response bodies. GL_SRC_DIR points it at a mutated src/ copy
// during mutation testing, where it must fail.

import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { spawn } from "node:child_process";
import http from "node:http";
import path from "node:path";
import { srcModule, createManualClock, flush, RUN_COLUMNS, JOB_COLUMNS } from "./helpers.mjs";

const { createMemoryDb, mulberry32 } = await srcModule("memory-db.mjs");
const { createLifecycle, releaseRunningJobs, installSignalHandlers, EXIT_CODES, RELEASE_MESSAGE } =
  await srcModule("lifecycle.mjs");
const { settleInterrupted, completeRun, classifyDbError, toPublicError, PUBLIC_ERROR_MESSAGES, INTERRUPT_REASONS } =
  await srcModule("interrupted.mjs");
const { sweepOnce } = await srcModule("sweep.mjs");
const guards = await srcModule("guards.mjs");

// ---------------------------------------------------------------------------
// Lifecycle world: one worker 'w1', a job store, a runner whose kill() is a
// no-op after stop() unless told otherwise.
// ---------------------------------------------------------------------------

function lifecycleWorld({ seed = 1, maxYieldTicks = 0, graceMs = 1000, hardMs = 3000, killBehavior = "noop", release } = {}) {
  const clock = createManualClock();
  const db = createMemoryDb({ seed, maxYieldTicks, clock: clock.now });
  db.createTable("jobs", JOB_COLUMNS, [
    { id: 1, task: "send_digest", payload: "{}", run_at: 0, attempts: 0, max_attempts: 5 }
  ]);
  db.createTable("runs", RUN_COLUMNS, []);
  const active = new Map();
  const calls = { stop: 0, kill: 0, release: 0, exits: [] };
  let stopping = false;
  let drained = null;
  let pickupsInFlight = 0;

  // A runner owns a job from the moment it starts the lock query, so a
  // pickup in flight keeps the drain open just like an active job.
  async function pickUp(jobId, runId) {
    pickupsInFlight += 1;
    const lock = await db.query(
      "UPDATE jobs SET locked_by = 'w1', locked_at = now(), attempts = attempts + 1 WHERE id = $1 AND locked_by IS NULL RETURNING id",
      [jobId]
    );
    assert.equal(lock.rowCount, 1);
    await db.query("INSERT INTO runs (id, job_id, status, worker_id) VALUES ($1, $2, 'running', 'w1')", [runId, jobId]);
    active.set(jobId, { jobId, runId });
    pickupsInFlight -= 1;
  }

  async function commit(jobId, runId) {
    const r = await completeRun(db, runId);
    if (r.settled) await db.query("DELETE FROM jobs WHERE id = $1 AND locked_by = $2", [jobId, "w1"]);
    active.delete(jobId);
    if (stopping && active.size === 0 && pickupsInFlight === 0 && drained) drained();
    return r;
  }

  const runner = {
    stop() {
      calls.stop += 1;
      stopping = true;
      return new Promise((resolve) => {
        drained = resolve;
        if (active.size === 0 && pickupsInFlight === 0) resolve();
      });
    },
    kill() {
      calls.kill += 1;
      if (killBehavior === "throw") throw new Error("kill exploded");
      if (killBehavior === "reject") return Promise.reject(new Error("kill rejected"));
      if (killBehavior === "hang") return new Promise(() => {});
      return undefined;
    },
    activeJobs() {
      return [...active.values()];
    }
  };

  const doRelease = release ?? (async (jobs) => {
    calls.release += 1;
    return releaseRunningJobs(db, { workerId: "w1", jobs });
  });

  const lc = createLifecycle({
    runner,
    release: doRelease,
    graceMs,
    hardMs,
    exit: (code) => calls.exits.push({ code, at: clock.now() }),
    timers: clock
  });
  const proc = new EventEmitter();
  installSignalHandlers(lc, { proc });
  return { clock, db, lc, proc, calls, pickUp, commit, runner, active };
}

function terminalWrites(db, runId) {
  return db.writes.filter((w) => w.table === "runs" && w.op === "update" && w.id === runId && w.values.status !== undefined);
}

describe("lifecycle: signal and timing matrix", () => {
  for (const sig of ["SIGTERM", "SIGINT"]) {
    test(`${sig} at job start: the in-flight pickup is released at graceMs`, async () => {
      const w = lifecycleWorld({ maxYieldTicks: 3, seed: 7 });
      const pickup = w.pickUp(1, 101);
      w.proc.emit(sig);
      await pickup;
      await w.clock.advance(999);
      assert.equal(w.calls.exits.length, 0, "no exit before graceMs");
      await w.clock.advance(1);
      const res = await w.lc.done;
      assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.FORCED, at: 1000 }]);
      assert.equal(res.signal, sig);
      assert.equal(res.outcome, "forced");
      const [job] = w.db.rows("jobs");
      assert.equal(job.locked_by, null, "job lock released even though kill() did nothing");
      assert.equal(job.last_error, RELEASE_MESSAGE);
      const [run] = w.db.rows("runs");
      assert.equal(run.status, "interrupted");
      assert.equal(run.error_message, INTERRUPT_REASONS.worker_shutdown);
      assert.equal(terminalWrites(w.db, 101).length, 1);
      assert.equal(w.calls.kill, 1);
    });

    test(`${sig} mid job: forced release exactly at graceMs after the signal`, async () => {
      const w = lifecycleWorld();
      await w.pickUp(1, 101);
      await w.clock.advance(500);
      w.proc.emit(sig);
      await w.clock.advance(1000);
      const res = await w.lc.done;
      assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.FORCED, at: 1500 }]);
      assert.equal(res.elapsedMs, 1000);
      assert.equal(res.release.settled, 1);
      assert.equal(res.release.unlocked, 1);
      assert.equal(w.db.rows("runs")[0].status, "interrupted");
      assert.equal(w.db.rows("jobs")[0].locked_by, null);
    });

    test(`${sig} at commit: commit and forced release race, exactly one settles (40 seeds, both orders seen)`, async () => {
      const seen = new Set();
      for (let seed = 1; seed <= 40; seed += 1) {
        const w = lifecycleWorld({ seed, maxYieldTicks: 4 });
        await w.pickUp(1, 101);
        w.proc.emit(sig);
        // The commit starts in the same instant the grace timer fires.
        w.clock.setTimeout(() => {
          w.commit(1, 101);
        }, 1000);
        await w.clock.advance(1000);
        await flush(200);
        await w.lc.done;
        assert.equal(w.calls.exits.length, 1, `seed ${seed}: exit called once`);
        assert.equal(w.calls.exits[0].code, EXIT_CODES.FORCED);
        assert.equal(terminalWrites(w.db, 101).length, 1, `seed ${seed}: exactly one terminal write`);
        const run = w.db.rows("runs")[0];
        const jobs = w.db.rows("jobs");
        if (run.status === "completed") {
          assert.equal(jobs.length, 0, `seed ${seed}: completed run must delete its job`);
        } else {
          assert.equal(run.status, "interrupted");
          assert.equal(jobs.length, 1);
          assert.equal(jobs[0].locked_by, null, `seed ${seed}: interrupted run must unlock its job`);
        }
        seen.add(run.status);
      }
      assert.deepEqual([...seen].sort(), ["completed", "interrupted"], "both race orders were exercised");
    });
  }

  test("graceful drain before graceMs exits 0 without any release", async () => {
    const w = lifecycleWorld();
    await w.pickUp(1, 101);
    w.proc.emit("SIGTERM");
    w.clock.setTimeout(() => {
      w.commit(1, 101);
    }, 300);
    await w.clock.advance(300);
    const res = await w.lc.done;
    assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.GRACEFUL, at: 300 }]);
    assert.equal(res.outcome, "graceful");
    assert.equal(w.calls.release, 0);
    assert.equal(w.calls.kill, 0);
    assert.equal(w.db.rows("runs")[0].status, "completed");
    assert.equal(w.clock.pending(), 0, "grace and hard timers are cleared");
    await w.clock.advance(10000);
    assert.equal(w.calls.exits.length, 1);
  });

  test("second signal while draining forces the release immediately", async () => {
    const w = lifecycleWorld();
    await w.pickUp(1, 101);
    w.proc.emit("SIGTERM");
    await w.clock.advance(100);
    w.proc.emit("SIGINT");
    await w.clock.advance(0);
    const res = await w.lc.done;
    assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.FORCED, at: 100 }]);
    assert.equal(res.signal, "SIGTERM");
    assert.equal(w.db.rows("runs")[0].status, "interrupted");
  });

  test("hard budget: a stalled release still exits at hardMs, exactly once", async () => {
    let finishRelease;
    const w = lifecycleWorld({
      graceMs: 1000,
      hardMs: 3000,
      release: () => new Promise((resolve) => {
        finishRelease = resolve;
      })
    });
    await w.pickUp(1, 101);
    w.proc.emit("SIGTERM");
    await w.clock.advance(2999);
    assert.equal(w.calls.exits.length, 0);
    await w.clock.advance(1);
    const res = await w.lc.done;
    assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.HARD_BUDGET, at: 3000 }]);
    assert.equal(res.outcome, "hard_budget_exceeded");
    finishRelease({ late: true });
    await w.clock.advance(5000);
    assert.equal(w.calls.exits.length, 1, "a late release does not exit twice");
  });

  test("hard budget: a stalled database during release exits at hardMs", async () => {
    const w = lifecycleWorld();
    await w.pickUp(1, 101);
    w.db.inject({ match: (sql) => sql.includes("'interrupted'"), kind: "stall" });
    w.proc.emit("SIGTERM");
    await w.clock.advance(3000);
    assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.HARD_BUDGET, at: 3000 }]);
  });

  for (const killBehavior of ["noop", "throw", "reject", "hang"]) {
    test(`kill() that does "${killBehavior}" after stop() never blocks the release`, async () => {
      const w = lifecycleWorld({ killBehavior });
      await w.pickUp(1, 101);
      w.proc.emit("SIGTERM");
      await w.clock.advance(1000);
      await w.lc.done;
      assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.FORCED, at: 1000 }]);
      assert.equal(w.db.rows("jobs")[0].locked_by, null);
      assert.equal(w.db.rows("runs")[0].status, "interrupted");
    });
  }

  test("stop() rejecting goes straight to the forced release", async () => {
    const w = lifecycleWorld();
    await w.pickUp(1, 101);
    w.runner.stop = () => Promise.reject(new Error("stop failed"));
    w.proc.emit("SIGTERM");
    await w.clock.advance(0);
    await w.lc.done;
    assert.deepEqual(w.calls.exits, [{ code: EXIT_CODES.FORCED, at: 0 }]);
    assert.equal(w.db.rows("runs")[0].status, "interrupted");
  });

  test("a stop() that resolves after the forced exit does not exit again", async () => {
    let resolveStop;
    const w = lifecycleWorld();
    await w.pickUp(1, 101);
    w.runner.stop = () => new Promise((resolve) => {
      resolveStop = resolve;
    });
    w.proc.emit("SIGTERM");
    await w.clock.advance(1000);
    resolveStop();
    await w.clock.advance(5000);
    assert.equal(w.calls.exits.length, 1);
    assert.equal(w.calls.exits[0].code, EXIT_CODES.FORCED);
  });

  test("activeJobs() throwing still exits FORCED within budget", async () => {
    const w = lifecycleWorld();
    w.runner.activeJobs = () => {
      throw new Error("runner state unavailable");
    };
    w.proc.emit("SIGTERM");
    // Keep the drain from finishing on its own.
    w.runner.stop = () => new Promise(() => {});
    await w.clock.advance(3000);
    assert.equal(w.calls.exits.length, 1);
  });

  test("release only unlocks jobs this worker still holds", async () => {
    const db = createMemoryDb();
    db.createTable("jobs", JOB_COLUMNS, [{ id: 1, task: "t", attempts: 1, max_attempts: 5, locked_by: "w2" }]);
    db.createTable("runs", RUN_COLUMNS, [{ id: 101, job_id: 1, status: "running", worker_id: "w1" }]);
    const summary = await releaseRunningJobs(db, { workerId: "w1", jobs: [{ jobId: 1, runId: 101 }] });
    assert.equal(summary.unlocked, 0);
    assert.equal(db.rows("jobs")[0].locked_by, "w2", "another worker's lock is untouched");
  });

  test("exit() throwing is contained and still reported once", async () => {
    const clock = createManualClock();
    let exits = 0;
    const lc = createLifecycle({
      runner: { stop: () => Promise.resolve(), activeJobs: () => [] },
      release: async () => ({}),
      graceMs: 10,
      hardMs: 20,
      exit: () => {
        exits += 1;
        throw new Error("exit failed");
      },
      timers: clock
    });
    lc.shutdown("SIGTERM");
    await clock.advance(100);
    const res = await lc.done;
    assert.equal(res.code, EXIT_CODES.GRACEFUL);
    assert.equal(exits, 1);
  });

  test("configuration is validated", () => {
    const base = { runner: { stop() {}, activeJobs() { return []; } }, release: async () => ({}), exit() {} };
    assert.throws(() => createLifecycle({ ...base, graceMs: 1000, hardMs: 1000 }), TypeError);
    assert.throws(() => createLifecycle({ ...base, graceMs: -1, hardMs: 10 }), TypeError);
    assert.throws(() => createLifecycle({ ...base, graceMs: 10, hardMs: Infinity }), TypeError);
    assert.throws(() => createLifecycle({ ...base, release: undefined }), TypeError);
  });
});

// ---------------------------------------------------------------------------
// Real OS signals against a child process (POSIX only: Windows cannot deliver
// SIGTERM or SIGINT to a child as a catchable signal).
// ---------------------------------------------------------------------------

function runChild(signals, gapMs = 0) {
  return new Promise((resolve, reject) => {
    const fixture = path.join(import.meta.dirname, "fixtures", "child-worker.mjs");
    const child = spawn(process.execPath, [fixture], { stdio: ["ignore", "pipe", "pipe"], env: process.env });
    let out = "";
    let err = "";
    let sentAt = 0;
    child.stdout.on("data", (d) => {
      out += d;
      if (sentAt === 0 && out.includes("ready\n")) {
        sentAt = Date.now();
        child.kill(signals[0]);
        if (signals[1]) setTimeout(() => child.kill(signals[1]), gapMs);
      }
    });
    child.stderr.on("data", (d) => {
      err += d;
    });
    child.on("error", reject);
    child.on("exit", (code, signal) => {
      const line = out.split("\n").find((l) => l.startsWith("{"));
      resolve({ code, signal, elapsed: Date.now() - sentAt, result: line ? JSON.parse(line) : null, stderr: err });
    });
  });
}

describe("lifecycle: real process signals", { skip: process.platform === "win32" && "POSIX signals cannot be delivered to a Windows child" }, () => {
  for (const sig of ["SIGTERM", "SIGINT"]) {
    test(`real ${sig}: child releases its stuck job and exits FORCED inside the hard budget`, async () => {
      const r = await runChild([sig]);
      assert.equal(r.code, EXIT_CODES.FORCED, r.stderr);
      assert.ok(r.elapsed >= 250, `waited for grace (${r.elapsed}ms)`);
      assert.ok(r.elapsed < 2500, `exited inside hard budget (${r.elapsed}ms)`);
      assert.equal(r.result.runs[0].status, "interrupted");
      assert.equal(r.result.jobs[0].locked_by, null);
    });
  }

  test("real SIGTERM then SIGINT: second signal forces the release early", async () => {
    const r = await runChild(["SIGTERM", "SIGINT"], 20);
    assert.equal(r.code, EXIT_CODES.FORCED, r.stderr);
    assert.ok(r.elapsed < 250, `forced before the 300ms grace (${r.elapsed}ms)`);
    assert.equal(r.result.runs[0].status, "interrupted");
  });
});

// ---------------------------------------------------------------------------
// Concurrent reaper: exactly-once settlement
// ---------------------------------------------------------------------------

function seedSweepWorld(seed, n) {
  const rand = mulberry32(seed * 7919);
  const db = createMemoryDb({ seed, maxYieldTicks: 3 });
  const jobs = [];
  const runs = [];
  const kinds = ["healthy", "permanently_failed", "lease_lost", "job_missing", "completed", "racing"];
  const kindOf = new Map();
  for (let i = 1; i <= n; i += 1) {
    const kind = kinds[Math.floor(rand() * kinds.length)];
    kindOf.set(i, kind);
    const runId = i;
    const jobId = 1000 + i;
    if (kind === "healthy") jobs.push({ id: jobId, task: "t", attempts: 1, max_attempts: 5, locked_by: `w${i % 3}` });
    if (kind === "permanently_failed") jobs.push({ id: jobId, task: "t", attempts: 5, max_attempts: 5, last_error: "boom" });
    if (kind === "lease_lost" || kind === "racing") jobs.push({ id: jobId, task: "t", attempts: 2, max_attempts: 5 });
    runs.push({ id: runId, job_id: jobId, status: kind === "completed" ? "completed" : "running", worker_id: "w9" });
  }
  db.createTable("jobs", JOB_COLUMNS, jobs);
  db.createTable("runs", RUN_COLUMNS, runs);
  return { db, kindOf };
}

async function sweepProof(workers, seeds, n) {
  for (let seed = 1; seed <= seeds; seed += 1) {
    const { db, kindOf } = seedSweepWorld(seed, n);
    const racing = [...kindOf].filter(([, k]) => k === "racing").map(([id]) => id);
    // A slow worker that lost its lease still tries to commit while the reapers sweep.
    const committer = (async () => {
      let wins = 0;
      for (const id of racing) {
        const r = await completeRun(db, id);
        if (r.settled) wins += 1;
      }
      return wins;
    })();
    const sweeps = await Promise.all(Array.from({ length: workers }, () => sweepOnce(db, { pageSize: 7 })));
    const commitWins = await committer;

    const settledTotal = sweeps.reduce((s, r) => s + r.settled, 0);
    const errors = sweeps.reduce((s, r) => s + r.errors, 0);
    assert.equal(errors, 0);
    for (const r of sweeps) assert.equal(r.candidates, r.settled + r.lostRace, "every candidate is settled or lost a race");

    const settledBy = new Map();
    for (const r of sweeps) for (const id of r.settledIds) settledBy.set(id, (settledBy.get(id) ?? 0) + 1);

    let orphans = 0;
    for (const [id, kind] of kindOf) {
      const writes = terminalWrites(db, id);
      const row = db.rows("runs").find((r) => r.id === id);
      if (kind === "healthy") {
        assert.equal(writes.length, 0, `seed ${seed}: healthy run ${id} untouched`);
        assert.equal(row.status, "running");
      } else if (kind === "completed") {
        assert.equal(writes.length, 0, `seed ${seed}: completed run ${id} untouched`);
      } else if (kind === "racing") {
        orphans += 1;
        assert.equal(writes.length, 1, `seed ${seed}: racing run ${id} settled exactly once`);
      } else {
        orphans += 1;
        assert.equal(writes.length, 1, `seed ${seed}: orphan ${id} settled exactly once`);
        assert.equal(settledBy.get(id), 1, `seed ${seed}: exactly one reaper reports settling ${id}`);
        assert.equal(row.status, "interrupted");
        assert.equal(row.error_message, INTERRUPT_REASONS[kind]);
      }
    }
    assert.equal(settledTotal + commitWins, orphans, `seed ${seed}: settlements add up to orphans`);
  }
}

describe("sweep: concurrent multi-worker reaper", () => {
  test("4 workers sweeping at once settle every orphan exactly once (25 seeds x 200 runs)", async () => {
    await sweepProof(4, 25, 200);
  });

  test("16 workers sweeping at once settle every orphan exactly once (8 seeds x 200 runs)", async () => {
    await sweepProof(16, 8, 200);
  });

  test("a second sweep after convergence settles nothing", async () => {
    const { db } = seedSweepWorld(3, 100);
    await Promise.all([sweepOnce(db), sweepOnce(db)]);
    const again = await sweepOnce(db);
    assert.equal(again.settled, 0);
    assert.equal(again.candidates, 0);
  });

  test("a failing page query is reported without a raw error", async () => {
    const { db } = seedSweepWorld(4, 20);
    const seen = [];
    db.inject({ match: (sql) => sql.startsWith("SELECT id, job_id"), error: Object.assign(new Error("connect ECONNREFUSED 10.9.8.7:6543"), { code: "ECONNREFUSED" }) });
    const r = await sweepOnce(db, { onInternalError: (e) => seen.push(e) });
    assert.equal(r.errors, 1);
    assert.equal(seen.length, 1);
    assert.ok(!JSON.stringify(r).includes("10.9.8.7"));
  });
});

// ---------------------------------------------------------------------------
// Sanitized user-facing errors: property fuzz
// ---------------------------------------------------------------------------

function hex(rand, len) {
  let s = "";
  for (let i = 0; i < len; i += 1) s += Math.floor(rand() * 16).toString(16);
  return s;
}

function makeSecrets(rand) {
  const hosts = [
    () => `db-${hex(rand, 8)}.internal.example`,
    () => `${10 + Math.floor(rand() * 200)}.${Math.floor(rand() * 250)}.${Math.floor(rand() * 250)}.${1 + Math.floor(rand() * 250)}`,
    () => `pg-${hex(rand, 6)}.cluster-${hex(rand, 10)}.region-1.rds.example.net`,
    () => `fd00:${hex(rand, 4)}:${hex(rand, 4)}::${hex(rand, 3)}`
  ];
  const host = hosts[Math.floor(rand() * hosts.length)]();
  const port = 10000 + Math.floor(rand() * 55000);
  const user = `svc_${hex(rand, 6)}`;
  const password = `pw${hex(rand, 18)}Q`;
  const dbname = `queue_${hex(rand, 5)}`;
  const conn = `postgres://${user}:${password}@${host}:${port}/${dbname}?sslmode=require`;
  return { host, port, user, password, dbname, conn };
}

const ALL_CODES = ["ECONNREFUSED", "ECONNRESET", "ETIMEDOUT", "ENOTFOUND", "57P01", "57014", "40001", "40P01", "28P01", "3D000", "XX000", "53300", undefined];

function makeHostileError(rand, s, kind) {
  const code = ALL_CODES[Math.floor(rand() * ALL_CODES.length)];
  const stack = `Error: ${s.conn}\n    at connect (/srv/app/node_modules/pg/lib/client.js:${s.port}:13)\n    at ${s.host}:${s.port}`;
  switch (kind) {
    case 0: return Object.assign(new Error(`connect ${code ?? "ECONNREFUSED"} ${s.host}:${s.port}`), { code, address: s.host, port: s.port, stack });
    case 1: return Object.assign(new Error(`password authentication failed for user "${s.user}"`), { code: "28P01", detail: s.conn, hint: s.password, where: s.host, stack });
    case 2: return Object.assign(new Error(s.conn), { stack, code });
    case 3: return new AggregateError([new Error(s.conn), Object.assign(new Error(s.host), { code })], `all attempts to ${s.host}:${s.port} failed`);
    case 4: return new Error(`query failed on ${s.dbname}`, { cause: new Error(s.conn, { cause: { password: s.password } }) });
    case 5: return { code, message: s.conn, stack, password: s.password };
    case 6: return s.conn;
    case 7: return {
      get code() { throw new Error(s.conn); },
      get name() { throw new Error(s.password); },
      get message() { throw new Error(s.host); }
    };
    case 8: return new Proxy({}, { get() { throw new Error(s.conn); }, has() { throw new Error(s.conn); } });
    case 9: return Object.assign(new Error("x"), { code, toJSON: () => s.conn, toString: () => s.conn, name: s.host });
    case 10: return [null, undefined, s.port, Symbol(s.conn)][Math.floor(rand() * 4)];
    case 11: return Object.assign(new Error(s.user), { code: s.conn });
    default: return Object.assign(new Error(s.password), { name: "TimeoutError", code });
  }
}

const STACK_FRAME = /\bat [^\n]*:\d+:\d+/;

function assertNoLeak(text, s, context) {
  for (const token of [s.host, String(s.port), s.user, s.password, s.dbname, s.conn, "postgres://", "node_modules"]) {
    assert.ok(!text.includes(token), `${context}: leaked ${token}`);
  }
  assert.ok(!STACK_FRAME.test(text), `${context}: leaked a stack frame`);
}

describe("interrupted: sanitized errors (property fuzz)", () => {
  const PUBLIC = new Set(Object.values(PUBLIC_ERROR_MESSAGES));

  test("2,000 hostile driver errors never leak hosts, ports, credentials or stacks", async () => {
    const rand = mulberry32(20261204);
    let hookCalls = 0;
    for (let i = 0; i < 2000; i += 1) {
      const s = makeSecrets(rand);
      const err = makeHostileError(rand, s, i % 13);
      const throwSync = rand() < 0.5;
      const db = { query: () => { if (throwSync) throw err; return Promise.reject(err); } };
      const which = i % 3;
      let r;
      if (which === 0) r = await settleInterrupted(db, 7, "lease_lost", { onInternalError: (e) => { hookCalls += 1; assert.equal(e, err); } });
      else if (which === 1) r = await completeRun(db, 7, { onInternalError: () => { hookCalls += 1; } });
      else r = await guards.addJob({ transaction: () => Promise.reject(err) }, { task: "t" }, { onInternalError: () => { hookCalls += 1; } });
      assert.equal(r.ok, false);
      assert.ok(PUBLIC.has(r.error.message), `case ${i}: message comes from the fixed table`);
      assert.deepEqual(Object.keys(r.error).sort(), ["code", "message"]);
      const text = `${JSON.stringify(r)} ${String(r.error.message)} ${r.error.code}`;
      assertNoLeak(text, s, `case ${i}`);
    }
    assert.equal(hookCalls, 2000, "operators still receive every raw error privately");
  });

  test("classification is total: no input makes it throw", () => {
    const rand = mulberry32(99);
    for (let i = 0; i < 300; i += 1) {
      const s = makeSecrets(rand);
      const code = classifyDbError(makeHostileError(rand, s, i % 13));
      assert.ok(Object.hasOwn(PUBLIC_ERROR_MESSAGES, code));
    }
  });

  test("driver codes map to the right public category", () => {
    assert.equal(toPublicError({ code: "ECONNREFUSED" }).code, "DB_UNAVAILABLE");
    assert.equal(toPublicError({ code: "57P01" }).code, "DB_UNAVAILABLE");
    assert.equal(toPublicError({ code: "57014" }).code, "DB_TIMEOUT");
    assert.equal(toPublicError({ name: "AbortError" }).code, "DB_TIMEOUT");
    assert.equal(toPublicError({ code: "40001" }).code, "DB_CONFLICT");
    assert.equal(toPublicError({ code: "28P01" }).code, "INTERNAL");
    assert.equal(toPublicError(null).code, "INTERNAL");
  });

  test("settlement is guarded: a settled run is never overwritten", async () => {
    const db = createMemoryDb();
    db.createTable("runs", RUN_COLUMNS, [{ id: 5, job_id: 1, status: "completed" }]);
    const r = await settleInterrupted(db, 5, "lease_lost");
    assert.deepEqual([r.ok, r.settled, r.outcome], [true, false, "already_settled"]);
    assert.equal(db.rows("runs")[0].status, "completed");
    assert.equal(db.writes.length, 0);
  });

  test("only fixed interrupt reasons are accepted", async () => {
    const db = createMemoryDb();
    db.createTable("runs", RUN_COLUMNS, [{ id: 5, job_id: 1, status: "running" }]);
    await assert.rejects(settleInterrupted(db, 5, "free text from a caller"), TypeError);
    await assert.rejects(settleInterrupted(db, 0, "lease_lost"), TypeError);
  });
});

// ---------------------------------------------------------------------------
// Guards
// ---------------------------------------------------------------------------

describe("guards: schema-install refusal", () => {
  const DDL = [
    "CREATE TABLE jobs_copy (id int)",
    "create schema queue_internal",
    "  /* setup */ ALTER TABLE jobs ADD COLUMN x int",
    "SELECT id FROM jobs; DROP TABLE jobs",
    "DO $$ BEGIN PERFORM 1; END $$",
    "GRANT ALL ON jobs TO public",
    "TRUNCATE jobs",
    "-- comment line\nDrop Index jobs_run_at_idx",
    "SELECT id FROM jobs WHERE task = 'unterminated",
    "SELECT id FROM jobs /* unterminated comment",
    "SELECT $tag$ body without close"
  ];
  const BENIGN = [
    "SELECT id FROM jobs WHERE task = 'DROP TABLE jobs'",
    "-- CREATE TABLE x\nSELECT id FROM jobs",
    "/* ALTER TABLE jobs */ SELECT id FROM jobs WHERE id = $1",
    "SELECT id FROM jobs WHERE task = E'it\\'s; DROP TABLE x'",
    "SELECT \"create\" FROM jobs",
    "SELECT id FROM jobs WHERE payload = $body$; DROP TABLE x;$body$",
    "UPDATE jobs SET last_error = 'see ; CREATE' WHERE id = $1"
  ];

  for (const role of ["api", "worker"]) {
    test(`${role} role: every DDL form is refused before reaching the database`, async () => {
      const db = createMemoryDb();
      db.createTable("jobs", JOB_COLUMNS, []);
      const g = guards.guardDb(db, { role });
      for (const sql of DDL) {
        await assert.rejects(g.query(sql, []), (e) => e.code === "SCHEMA_INSTALL_REFUSED", sql);
        await assert.rejects(g.transaction((tx) => tx.query(sql, [])), (e) => e.code === "SCHEMA_INSTALL_REFUSED", sql);
      }
      assert.equal(db.ddlLog.length, 0);
      assert.throws(() => guards.assertSchemaInstallAllowed(role), guards.SchemaInstallRefusedError);
    });
  }

  test("benign statements that mention DDL words inside literals or comments pass", async () => {
    for (const sql of BENIGN) assert.equal(guards.isSchemaChange(sql), false, sql);
    const db = createMemoryDb();
    db.createTable("jobs", JOB_COLUMNS, [{ id: 1, task: "t" }]);
    const g = guards.guardDb(db, { role: "worker" });
    const r = await g.query("SELECT id FROM jobs WHERE task = 'DROP TABLE jobs'", []);
    assert.equal(r.rowCount, 0);
  });

  test("migrate role may install the schema", async () => {
    const db = createMemoryDb();
    const g = guards.guardDb(db, { role: "migrate" });
    await g.query("CREATE TABLE jobs_copy (id int)", []);
    assert.equal(db.ddlLog.length, 1);
    guards.assertSchemaInstallAllowed("migrate");
  });

  test("role resolution fails closed", () => {
    assert.throws(() => guards.resolveRole({}), TypeError);
    assert.throws(() => guards.resolveRole({ APP_ROLE: "API" }), TypeError);
    assert.throws(() => guards.resolveRole({ APP_ROLE: "migrate " }), TypeError);
    assert.equal(guards.resolveRole({ APP_ROLE: "worker" }), "worker");
  });
});

function ledgerDb(version) {
  const db = createMemoryDb();
  db.createTable("schema_ledger", ["id", "version"], version === null ? [] : [{ id: 1, version: version - 1 }, { id: 2, version }]);
  return db;
}

describe("guards: /readyz", () => {
  test("ledger at or above the expected version is ready", async () => {
    const clock = createManualClock();
    const readyz = guards.createReadyz({ checks: [guards.ledgerVersionCheck(ledgerDb(42), { expectedVersion: 42 })], timers: clock });
    const r = await readyz();
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.checks.map((c) => c.reason), ["ok"]);
  });

  test("ledger one version behind is not ready", async () => {
    const readyz = guards.createReadyz({ checks: [guards.ledgerVersionCheck(ledgerDb(41), { expectedVersion: 42 })], timers: createManualClock() });
    const r = await readyz();
    assert.equal(r.status, 503);
    assert.equal(r.body.checks[0].reason, "ledger_behind");
  });

  test("exact mode rejects a newer ledger; empty ledger is missing", async () => {
    const t = createManualClock();
    const ahead = await guards.createReadyz({ checks: [guards.ledgerVersionCheck(ledgerDb(43), { expectedVersion: 42, mode: "exact" })], timers: t })();
    assert.equal(ahead.body.checks[0].reason, "ledger_ahead");
    const missing = await guards.createReadyz({ checks: [guards.ledgerVersionCheck(ledgerDb(null), { expectedVersion: 1 })], timers: t })();
    assert.equal(missing.body.checks[0].reason, "ledger_missing");
  });

  test("per-check timeout budgets run concurrently: three hung checks finish at the largest budget", async () => {
    const clock = createManualClock();
    const aborted = [];
    const hung = (name, timeoutMs) => ({
      name,
      timeoutMs,
      run: (signal) => new Promise(() => {
        signal.addEventListener("abort", () => aborted.push(name));
      })
    });
    const readyz = guards.createReadyz({
      checks: [hung("cache", 100), hung("queue", 200), hung("ledger", 300), { name: "fast", timeoutMs: 50, run: async () => ({ ok: true }) }],
      timers: clock
    });
    let result = null;
    readyz().then((r) => {
      result = r;
    });
    await clock.advance(299);
    assert.equal(result, null, "still waiting for the 300ms budget");
    await clock.advance(1);
    assert.equal(result.status, 503);
    assert.deepEqual(result.body.checks.map((c) => [c.name, c.reason, c.ms]), [
      ["cache", "timeout", 100],
      ["queue", "timeout", 200],
      ["ledger", "timeout", 300],
      ["fast", "ok", 0]
    ]);
    assert.deepEqual(aborted.sort(), ["cache", "ledger", "queue"]);
  });

  test("check errors and odd results never leak into the response body", async () => {
    const secret = "postgres://svc:hunter2pw@db-7.internal.example:6543/q";
    const db = ledgerDb(5);
    db.inject({ match: () => true, error: new Error(secret) });
    const readyz = guards.createReadyz({
      checks: [
        guards.ledgerVersionCheck(db, { expectedVersion: 5 }),
        { name: "custom", timeoutMs: 100, run: async () => ({ ok: false, reason: secret }) },
        { name: "thrower", timeoutMs: 100, run: async () => { throw new Error(secret); } }
      ],
      timers: createManualClock()
    });
    const r = await readyz();
    assert.equal(r.status, 503);
    assert.deepEqual(r.body.checks.map((c) => c.reason), ["error", "failed", "error"]);
    assert.ok(!JSON.stringify(r).includes("hunter2pw"));
  });

  test("HTTP handler serves 200 and 503 with no-store over a real socket", async () => {
    let behind = false;
    const readyz = guards.createReadyz({
      checks: [{ name: "ledger_version", timeoutMs: 500, run: async () => (behind ? { ok: false, reason: "ledger_behind" } : { ok: true }) }]
    });
    const server = http.createServer(guards.readyzHandler(readyz));
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const url = `http://127.0.0.1:${server.address().port}/readyz`;
    try {
      const ok = await fetch(url);
      assert.equal(ok.status, 200);
      assert.equal(ok.headers.get("cache-control"), "no-store");
      assert.equal((await ok.json()).ok, true);
      behind = true;
      const bad = await fetch(url);
      assert.equal(bad.status, 503);
      assert.equal((await bad.json()).checks[0].reason, "ledger_behind");
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});

describe("guards: atomic batch fan-out", () => {
  function jobsDb(seed = 1) {
    const db = createMemoryDb({ seed, maxYieldTicks: 2 });
    db.createTable("jobs", JOB_COLUMNS, []);
    return db;
  }
  const specs = Array.from({ length: 5 }, (_, i) => ({ task: "notify_member", payload: { member: i } }));

  test("all jobs land together", async () => {
    const db = jobsDb();
    const r = await guards.addJobsAtomic(db, specs, { now: 1000 });
    assert.equal(r.ok, true);
    assert.equal(r.ids.length, 5);
    assert.equal(db.rows("jobs").length, 5);
  });

  test("a failure on the third insert leaves zero jobs behind", async () => {
    const db = jobsDb();
    let inserts = 0;
    db.inject({
      match: (sql) => sql.startsWith("INSERT") && ++inserts === 3,
      error: Object.assign(new Error("could not extend file"), { code: "53100" })
    });
    const r = await guards.addJobsAtomic(db, specs, { now: 1000 });
    assert.equal(r.ok, false);
    assert.equal(r.error.code, "INTERNAL");
    assert.equal(db.rows("jobs").length, 0, "no partial batch");
    assert.equal(db.writes.length, 0);
  });

  test("an invalid spec anywhere in the batch is rejected before any write", async () => {
    const db = jobsDb();
    const bad = [...specs, { task: "bad task name!" }];
    await assert.rejects(guards.addJobsAtomic(db, bad), TypeError);
    await assert.rejects(guards.addJobsAtomic(db, [{ task: "a", jobKey: "k" }, { task: "b", jobKey: "k" }]), TypeError);
    assert.equal(db.rows("jobs").length, 0);
  });
});

describe("guards: keyed delayed job replacement", () => {
  function keyedDb(seed = 1) {
    const db = createMemoryDb({ seed, maxYieldTicks: 3 });
    db.createTable("jobs", JOB_COLUMNS, []);
    return db;
  }

  test("replace: a pending keyed job takes the new payload and the new run_at", async () => {
    const db = keyedDb();
    const a = await guards.addJob(db, { task: "send_digest", payload: { v: 1 }, runAt: 60000, jobKey: "digest:42" });
    await db.query("UPDATE jobs SET attempts = 3, last_error = 'boom' WHERE id = $1", [a.id]);
    const b = await guards.addJob(db, { task: "send_digest", payload: { v: 2 }, runAt: 120000, jobKey: "digest:42", jobKeyMode: "replace" });
    assert.equal(b.action, "replaced");
    assert.equal(b.id, a.id);
    const rows = db.rows("jobs");
    assert.equal(rows.length, 1);
    assert.equal(rows[0].payload, JSON.stringify({ v: 2 }));
    assert.equal(rows[0].run_at, 120000);
    assert.equal(rows[0].attempts, 0);
    assert.equal(rows[0].last_error, null);
  });

  test("preserve_run_at keeps the original schedule; unsafe_dedupe changes nothing", async () => {
    const db = keyedDb();
    await guards.addJob(db, { task: "t", payload: { v: 1 }, runAt: 60000, jobKey: "k" });
    const p = await guards.addJob(db, { task: "t", payload: { v: 2 }, runAt: 999999, jobKey: "k", jobKeyMode: "preserve_run_at" });
    assert.equal(p.action, "replaced");
    assert.equal(db.rows("jobs")[0].run_at, 60000);
    assert.equal(db.rows("jobs")[0].payload, JSON.stringify({ v: 2 }));
    const d = await guards.addJob(db, { task: "t", payload: { v: 3 }, runAt: 1, jobKey: "k", jobKeyMode: "unsafe_dedupe" });
    assert.equal(d.action, "deduped");
    assert.equal(db.rows("jobs")[0].payload, JSON.stringify({ v: 2 }));
  });

  test("a running keyed job keeps running; the replacement becomes a new keyed job", async () => {
    const db = keyedDb();
    const a = await guards.addJob(db, { task: "t", payload: { v: 1 }, runAt: 0, jobKey: "k" });
    await db.query("UPDATE jobs SET locked_by = 'w1' WHERE id = $1", [a.id]);
    const b = await guards.addJob(db, { task: "t", payload: { v: 2 }, runAt: 5000, jobKey: "k" });
    assert.equal(b.action, "inserted_after_detach");
    const rows = db.rows("jobs");
    assert.equal(rows.length, 2);
    const old = rows.find((r) => r.id === a.id);
    const fresh = rows.find((r) => r.id === b.id);
    assert.equal(old.key, null);
    assert.equal(old.locked_by, "w1");
    assert.equal(fresh.key, "k");
    assert.equal(fresh.run_at, 5000);
  });

  test("12 concurrent replacements on one key leave exactly one keyed job (20 seeds)", async () => {
    for (let seed = 1; seed <= 20; seed += 1) {
      const db = keyedDb(seed);
      const results = await Promise.all(
        Array.from({ length: 12 }, (_, i) => guards.addJob(db, { task: "t", payload: { i }, runAt: i * 1000, jobKey: "hot" }))
      );
      assert.ok(results.every((r) => r.ok));
      const rows = db.rows("jobs");
      assert.equal(rows.length, 1, `seed ${seed}`);
      const winner = JSON.parse(rows[0].payload).i;
      assert.equal(rows[0].run_at, winner * 1000, "payload and run_at come from the same write");
    }
  });
});
