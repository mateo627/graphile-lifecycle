# Failure modes

Every row names a trigger, what this toolkit does, and the test that proves it. Core rule: when in doubt, release the work for retry and fail closed on anything user-facing.

## Shutdown coordinator (`src/lifecycle.mjs`)

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Job never finishes after `SIGTERM` | Stuck handler, slow external call | At `graceMs` the active jobs are released in the database and the process exits `1`. | `SIGTERM mid job` |
| `kill()` is a no-op after `stop()` | Runner ignores kill once draining | The release never depends on `kill()`: the job snapshot is released through SQL. | `kill() that does "noop"`, real-signal child |
| `kill()` throws, rejects or hangs | Buggy runner | `kill()` is fire-and-forget, so the release still runs. | `kill() ... "throw" / "reject" / "hang"`; mutant `await-kill` |
| Release itself stalls | Database unreachable during shutdown | Exit `2` at `hardMs`, regardless of pending work. | `hard budget: a stalled release`, `a stalled database` |
| Exit called twice | Late `stop()` or late release after an exit | `exit()` runs exactly once; later completions are ignored. | `a late release does not exit twice`; mutant `exit-not-once` |
| Operator presses Ctrl+C twice | Second signal while draining | Escalates to the forced release immediately. | `second signal while draining` |
| `stop()` rejects | Runner error | Goes straight to the forced release. | `stop() rejecting` |
| `activeJobs()` throws | Runner state unavailable | Release runs with an empty list; still exits inside the budget. Orphans are left to the reaper. | `activeJobs() throwing` |
| Job picked up while the signal arrives | Lock query in flight | The runner owns the job from the lock query on, so the drain waits for it and the forced release includes it. | `at job start` |
| Commit races the forced release | Job finishes exactly at `graceMs` | Both use the run compare-and-set; only the winner touches the job (commit deletes it, release unlocks it). | `at commit` (40 seeds, both orders) |
| Release clears another worker's lock | Job was re-locked elsewhere | Unlock is guarded on `locked_by = workerId`. | `release only unlocks jobs this worker still holds` |

## Settlement (`src/interrupted.mjs`)

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Double settlement | Commit, release and reaper race | `WHERE id = $1 AND status = 'running'`; the loser gets `already_settled`. | sweep proofs; mutants `settle-interrupted-unguarded`, `complete-run-unguarded` |
| Lost race reported as success | Ignoring `rowCount` | `settled` is true only when `rowCount === 1`. | mutant `ignore-row-count` |
| Credentials or topology in user-facing errors | Driver error text, `detail`, `hint`, stacks, causes | Users get one of four fixed messages; the raw error goes only to `onInternalError`. | 2,000-case fuzz; mutant `leak-raw-message` |
| Hostile error objects | Throwing getters, Proxies, Symbols, `null` | Classification reads properties inside `try`; it never throws. | `classification is total`; mutant `classify-unsafe-property-read` |
| Free-text reasons stored in the run | Caller passes user input as a reason | Only the fixed `INTERRUPT_REASONS` keys are accepted. | `only fixed interrupt reasons are accepted` |

## Reaper (`src/sweep.mjs`)

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Reaping a healthy run | Job is locked by a live worker | Locked jobs are skipped. | sweep proofs; mutant `sweep-locked-jobs` |
| Several reapers at once | Every replica runs the sweep | Compare-and-set makes each settlement exactly-once; losers count `lostRace`. | 4-worker and 16-worker proofs |
| Missed orphans past the first page | Large backlog | Keyset pagination (`id > $1 ORDER BY id LIMIT $2`) until a short page. | mutant `sweep-first-page-only` |
| Database error mid sweep | Connection drop | Counted in `errors`, raw error only to the hook, no raw text in the summary. | `a failing page query` |
| Worker deletes the job before committing the run | Wrong commit order in the caller | The reaper may interrupt a run that succeeded. Commit the run first, then delete the job (what the tests model). | documented ordering |

## Guards (`src/guards.mjs`)

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| API or worker auto-migrates the schema | Library auto-install at boot | DDL refused unless `APP_ROLE=migrate`; nothing reaches the database. | 11 DDL forms for both roles; mutant `guard-worker-may-migrate` |
| Missing or misspelt role | `APP_ROLE` unset, `API`, trailing space | `resolveRole` throws: the process refuses to start. | `role resolution fails closed` |
| DDL hidden behind comments, semicolons or `DO` | Multi-statement text | Comments and literals are stripped, every statement is checked. | mutants `guard-first-statement-only`, `guard-literals-not-stripped` |
| Unreadable SQL | Unterminated literal, comment or dollar quote | Treated as DDL (refused). | mutant `guard-fail-open-unparseable` |
| `/readyz` hangs | Dependency hangs | Each check has its own timeout and an abort signal; checks run concurrently. | `three hung checks finish at the largest budget`; mutant `readyz-no-timeout` |
| Ready against an old schema | Code deployed before its migration | `ledger_behind` gives 503. `mode: 'exact'` also rejects a newer ledger. | mutant `ledger-off-by-one` |
| Error text in readiness output | Check throws with a connection string | Only fixed reasons (`ok`, `timeout`, `error`, `failed`, `ledger_*`) are returned. | `check errors and odd results never leak` |
| Partial fan-out | Insert N of M fails | One transaction, rolled back on any failure; every spec is validated before it starts. | mutant `batch-not-atomic` |
| Rescheduled delayed job keeps the old time | Replace that skips `run_at` | `replace` writes payload and `run_at` in one statement; `preserve_run_at` is explicit. | mutant `replace-keeps-old-run-at` |
| Replacing a job that is running | Keyed job locked by a worker | The running job keeps running without its key; the new values become a new keyed job. | mutant `replace-running-job-in-place` |
| Concurrent replacements on one key | Hot key | Exactly one keyed job remains; payload and `run_at` come from the same writer. | 12 writers on 20 seeds |

## What is not covered

- Postgres isolation anomalies beyond single-statement compare-and-set: the in-memory adapter serializes statements.
- DDL executed indirectly by stored functions that a DML statement calls.
- Platform kill timeouts: keep `hardMs` below the orchestrator's grace period (for Kubernetes, `terminationGracePeriodSeconds`).
