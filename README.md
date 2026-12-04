# graphile-lifecycle

Production lifecycle toolkit for Postgres job-queue runners (the kind of runner Graphile Worker is): bounded graceful shutdown, guarded run settlement, a concurrent-safe reaper for interrupted runs, and deployment guards.

Clean-room, written from scratch. Not affiliated with or endorsed by the Graphile Worker project. Node.js 22+, ESM, zero runtime dependencies.

## What it solves

| Problem in production | Module | Guarantee |
| --- | --- | --- |
| `SIGTERM` arrives, a job never finishes, the pod is killed and the job stays locked for hours | `src/lifecycle.mjs` | Drain until `graceMs`, then release every running job in the database even when `kill()` is a no-op after `stop()`; exit no later than `hardMs`, exactly once. |
| A worker commit, a shutdown release and a reaper all try to settle the same run | `src/interrupted.mjs` | Every terminal write is `WHERE id = $1 AND status = 'running'`: exactly one writer wins. |
| Driver errors such as `connect ECONNREFUSED db-7.internal:6543` reach end users | `src/interrupted.mjs` | Users see one of four fixed messages. The raw error goes only to an operator hook. |
| Runs stay `running` forever after a crash | `src/sweep.mjs` | Any number of reapers can sweep at once; every orphan is settled exactly once. |
| An API or worker pod auto-migrates the queue schema during a rolling deploy | `src/guards.mjs` | DDL is refused unless the process role is `migrate`. |
| `/readyz` hangs on a slow dependency, or reports ready against an old schema | `src/guards.mjs` | Checks run concurrently, each with its own timeout; the ledger version must be at least the one the code expects. |
| A fan-out of N jobs half-commits | `src/guards.mjs` | One transaction: all N or none. |
| Rescheduling a delayed keyed job | `src/guards.mjs` | `jobKeyMode: 'replace'` moves payload and `run_at`; a running keyed job is left alone and the new values become a new keyed job. |

## Quick start

```js
import { createLifecycle, releaseRunningJobs, installSignalHandlers } from "graphile-lifecycle/lifecycle";

const lifecycle = createLifecycle({
  runner,                       // { stop(): Promise, kill?(): any, activeJobs(): [{ jobId, runId }] }
  release: (jobs) => releaseRunningJobs(pool, { workerId, jobs }),
  graceMs: 25_000,              // drain budget
  hardMs: 28_000,               // absolute exit budget (keep it under the platform's kill timeout)
  exit: (code) => process.exit(code)
});
installSignalHandlers(lifecycle); // SIGTERM/SIGINT: first drains, second forces
```

Exit codes: `0` graceful drain, `1` forced release, `2` hard budget exceeded.

`release` settles each run first with the guarded compare-and-set and clears the job lock only when it wins, guarded on the lock owner. A worker commit uses the same compare-and-set and deletes the job only when it wins. So exactly one of "completed, job deleted" or "interrupted, job unlocked for retry" happens, never both.

```js
import { sweepOnce } from "graphile-lifecycle/sweep";
const summary = await sweepOnce(pool, { pageSize: 100 });
// { scanned, candidates, settled, lostRace, errors, byReason: { permanently_failed, lease_lost, job_missing } }
```

```js
import { resolveRole, guardDb, createReadyz, ledgerVersionCheck, readyzHandler, addJob, addJobsAtomic } from "graphile-lifecycle/guards";

const db = guardDb(pool, { role: resolveRole(process.env) }); // APP_ROLE must be api, worker or migrate
const readyz = createReadyz({ checks: [ledgerVersionCheck(pool, { expectedVersion: 42, timeoutMs: 800 })] });
http.createServer(readyzHandler(readyz));

await addJob(db, { task: "send_digest", payload: { user: 7 }, runAt: Date.now() + 60_000, jobKey: "digest:7", jobKeyMode: "replace" });
await addJobsAtomic(db, members.map((m) => ({ task: "notify_member", payload: { m } })));
```

`db` is any pg-style client with `query(sql, params)` returning `{ rows, rowCount }`. `addJob` and `addJobsAtomic` also need `transaction(fn)`. The SQL in the modules targets a small `runs` and `jobs` model (see the exported `*_SQL` constants); adapt the table names to your schema.

## Verify it yourself

```sh
npm test               # behaviour suite
npm run mutation-test  # source-level mutation testing, writes artifacts/mutation-report.json
```

The suite runs against `src/memory-db.mjs`, a strict in-memory adapter for a tiny SQL subset. It inserts seeded random yields between statements to create adversarial interleavings, and can inject errors and stalls. What it proves:

- **Signal and timing matrix.** `SIGTERM` and `SIGINT` at job start, mid job, and at commit. At commit, the commit and the forced release start in the same instant on 40 seeds; both orders are observed and each run gets exactly one terminal write. Also covered: graceful drain, second-signal escalation, a stalled release and a stalled database hitting the hard budget, `kill()` doing nothing, throwing, rejecting or hanging, and `stop()` rejecting.
- **Real OS signals** (Linux and macOS). A child process with a stuck job receives a real `SIGTERM` or `SIGINT` and exits `1` after releasing the job inside the hard budget. Windows cannot deliver these signals to a child as catchable signals, so that block is skipped there.
- **Exactly-once sweep.** 4 workers on 25 seeds and 16 workers on 8 seeds, 200 runs each: healthy, permanently failed, lease lost, job missing, completed, and runs whose slow worker commits while the reapers sweep. Every orphan has exactly one terminal write, and settlements add up.
- **Leak fuzz.** 2,000 hostile driver errors (connection strings, IPv4 and IPv6 hosts, ports, user names, passwords, stack traces, cause chains, AggregateErrors, throwing getters, Proxies, `toJSON` tricks) through three entry points. No host, port, user, password, database name or stack frame appears in any user-facing result.
- **Guards.** 11 DDL forms refused for `api` and `worker` (including after a comment, after a semicolon, in a `DO` block, and unterminated input). 7 benign statements with DDL words inside literals or comments pass. `/readyz` budgets run concurrently. A failure on the third insert of a batch leaves zero rows. Keyed replacement holds under 12 concurrent writers on 20 seeds.

Mutation testing copies `src/`, applies one of 24 realistic defects (removed CAS guards, a raw message returned to users, `await kill()`, no hard budget, a sweep of locked jobs, DDL allowed for workers, a non-atomic batch, and more), and runs the real suite against the copy. Each mutant must make the suite fail. The current kill rate is 24/24.

## Limits

- The in-memory adapter models statement-level atomicity and transaction rollback, not Postgres isolation levels or row locks. The guarantees here rest on single-statement compare-and-set, which Postgres provides at every isolation level.
- The schema guard reads SQL text. It cannot see DDL run by stored functions that a non-DDL statement calls.
- See [FAILURE_MODES.md](FAILURE_MODES.md) for every failure mode with its trigger and behaviour.

## License

MIT, see [LICENSE](LICENSE).
