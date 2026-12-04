// A worker process with one stuck job and a runner whose kill() does nothing
// after stop(). The parent test sends real OS signals to it.

import { srcModule, RUN_COLUMNS, JOB_COLUMNS } from "../helpers.mjs";

const { createMemoryDb } = await srcModule("memory-db.mjs");
const { createLifecycle, releaseRunningJobs, installSignalHandlers } = await srcModule("lifecycle.mjs");

const db = createMemoryDb();
db.createTable("jobs", JOB_COLUMNS, [{ id: 1, task: "stuck", attempts: 1, max_attempts: 5, locked_by: "w1", locked_at: 0 }]);
db.createTable("runs", RUN_COLUMNS, [{ id: 101, job_id: 1, status: "running", worker_id: "w1" }]);

const runner = {
  stop: () => new Promise(() => {}),
  kill: () => undefined,
  activeJobs: () => [{ jobId: 1, runId: 101 }]
};

const lifecycle = createLifecycle({
  runner,
  release: (jobs) => releaseRunningJobs(db, { workerId: "w1", jobs }),
  graceMs: 300,
  hardMs: 2000,
  exit: (code) => {
    const line = JSON.stringify({ code, jobs: db.rows("jobs"), runs: db.rows("runs") });
    process.stdout.write(`${line}\n`, () => process.exit(code));
  }
});

installSignalHandlers(lifecycle);
setInterval(() => {}, 1000);
process.stdout.write("ready\n");
