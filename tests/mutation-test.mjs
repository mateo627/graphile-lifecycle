#!/usr/bin/env node
// Source-level mutation testing.
//
// For each mutant: copy src/ to a temporary directory, apply one realistic
// defect (each search string must occur exactly once, so a refactor cannot
// silently turn a mutant into a no-op), then run the real test suite against
// the copy through GL_SRC_DIR. The suite must fail for every mutant. The
// unmutated baseline must pass first. A JSON report is written to
// artifacts/mutation-report.json.

import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const root = path.resolve(import.meta.dirname, "..");
const srcDir = path.join(root, "src");
const suite = path.join(root, "tests", "lifecycle.test.mjs");

const MUTANTS = [
  {
    id: "settle-interrupted-unguarded",
    file: "interrupted.mjs",
    find: "finished_at = now() WHERE id = $1 AND status = 'running' RETURNING id\";\n\nexport const COMPLETE_RUN_SQL",
    replace: "finished_at = now() WHERE id = $1 RETURNING id\";\n\nexport const COMPLETE_RUN_SQL",
    why: "settlement CAS guard removed: completed runs get overwritten and racing reapers double-settle"
  },
  {
    id: "complete-run-unguarded",
    file: "interrupted.mjs",
    find: "\"UPDATE runs SET status = 'completed', finished_at = now() WHERE id = $1 AND status = 'running' RETURNING id\"",
    replace: "\"UPDATE runs SET status = 'completed', finished_at = now() WHERE id = $1 RETURNING id\"",
    why: "commit CAS guard removed: a commit overwrites a run the shutdown already interrupted"
  },
  {
    id: "leak-raw-message",
    file: "interrupted.mjs",
    find: "return Object.freeze({ code, message: PUBLIC_ERROR_MESSAGES[code] });",
    replace: "return Object.freeze({ code, message: code === \"INTERNAL\" ? String(readOwnString(err, \"message\")) : PUBLIC_ERROR_MESSAGES[code] });",
    why: "raw driver message returned to users for unknown errors"
  },
  {
    id: "ignore-row-count",
    file: "interrupted.mjs",
    find: "const settled = Boolean(res) && res.rowCount === 1;",
    replace: "const settled = Boolean(res);",
    why: "a lost CAS race is reported as a settlement"
  },
  {
    id: "classify-unsafe-property-read",
    file: "interrupted.mjs",
    find: "    const v = obj[key];\n    return typeof v === \"string\" ? v : null;\n  } catch {\n    return null;\n  }",
    replace: "    const v = obj[key];\n    return typeof v === \"string\" ? v : null;\n  } finally {\n    // no catch\n  }",
    why: "hostile error objects (throwing getters, proxies) crash classification"
  },
  {
    id: "skip-release",
    file: "lifecycle.mjs",
    find: "releaseResult = await release(jobs);",
    replace: "releaseResult = null;",
    why: "forced shutdown trusts kill() and never releases jobs in the database"
  },
  {
    id: "await-kill",
    file: "lifecycle.mjs",
    find: "Promise.resolve(runner.kill()).catch(() => {});",
    replace: "await runner.kill();",
    why: "a kill() that hangs or throws blocks the release"
  },
  {
    id: "no-hard-budget",
    file: "lifecycle.mjs",
    find: "exitOnce(EXIT_CODES.HARD_BUDGET, \"hard_budget_exceeded\");",
    replace: "/* hard budget removed */",
    why: "a stalled release keeps the process alive forever"
  },
  {
    id: "exit-not-once",
    file: "lifecycle.mjs",
    find: "    if (state === \"exited\") return false;\n",
    replace: "",
    why: "exit() can be called twice"
  },
  {
    id: "second-signal-ignored",
    file: "lifecycle.mjs",
    find: "forcefulShutdown(\"second_request\");",
    replace: "/* ignored */",
    why: "a second signal does not escalate"
  },
  {
    id: "release-ignores-lock-owner",
    file: "lifecycle.mjs",
    find: "WHERE id = $1 AND locked_by = $2\";",
    replace: "WHERE id = $1 AND locked_by IS NOT NULL\";",
    why: "release clears a lock that another worker now holds"
  },
  {
    id: "release-unlocks-after-lost-race",
    file: "lifecycle.mjs",
    find: "          summary.alreadySettled += 1;\n          return;",
    replace: "          summary.alreadySettled += 1;",
    why: "after a commit wins, the release still unlocks the job, so a completed job runs again"
  },
  {
    id: "sweep-locked-jobs",
    file: "sweep.mjs",
    find: "  if (job.locked_by !== null && job.locked_by !== undefined) return null;\n",
    replace: "",
    why: "healthy runs whose job is locked get reaped"
  },
  {
    id: "sweep-counts-lost-races",
    file: "sweep.mjs",
    find: "} else if (r.settled) {",
    replace: "} else if (r.ok) {",
    why: "lost races are counted as settlements"
  },
  {
    id: "sweep-first-page-only",
    file: "sweep.mjs",
    find: "if (page.rows.length < pageSize) break;",
    replace: "break;",
    why: "only the first page of runs is swept"
  },
  {
    id: "guard-worker-may-migrate",
    file: "guards.mjs",
    find: "if (role !== \"migrate\" && isSchemaChange(sql))",
    replace: "if (role === \"api\" && isSchemaChange(sql))",
    why: "worker processes may run DDL"
  },
  {
    id: "guard-fail-open-unparseable",
    file: "guards.mjs",
    find: "if (clean === null) return true;",
    replace: "if (clean === null) return false;",
    why: "unterminated literals or comments hide DDL"
  },
  {
    id: "guard-first-statement-only",
    file: "guards.mjs",
    find: "for (const statement of clean.split(\";\"))",
    replace: "for (const statement of [clean])",
    why: "DDL after a semicolon slips through"
  },
  {
    id: "guard-literals-not-stripped",
    file: "guards.mjs",
    find: "      if (!closed) return null;\n      out += \" '' \";",
    replace: "      if (!closed) return null;\n      out += sql.slice(start, i);",
    prelude: { find: "    if (c === \"'\" || ((c === \"E\" || c === \"e\") && sql[i + 1] === \"'\")) {\n", replace: "    if (c === \"'\" || ((c === \"E\" || c === \"e\") && sql[i + 1] === \"'\")) {\n      const start = i;\n" },
    why: "keywords inside string literals are treated as statements"
  },
  {
    id: "readyz-no-timeout",
    file: "guards.mjs",
    find: "const outcome = await Promise.race([work, timeout]);",
    replace: "const outcome = await work;",
    why: "a hung dependency hangs /readyz"
  },
  {
    id: "ledger-off-by-one",
    file: "guards.mjs",
    find: "if (row.version < expectedVersion) return",
    replace: "if (row.version < expectedVersion - 1) return",
    why: "a ledger one migration behind reports ready"
  },
  {
    id: "batch-not-atomic",
    file: "guards.mjs",
    find: "    const results = await db.transaction(async (tx) => {\n      const out = [];\n      for (const s of normalized) out.push(await insertKeyed(tx, s));\n      return out;\n    });",
    replace: "    const results = await (async (tx) => {\n      const out = [];\n      for (const s of normalized) out.push(await insertKeyed(tx, s));\n      return out;\n    })(db);",
    why: "a failure mid-batch leaves a partial fan-out"
  },
  {
    id: "replace-keeps-old-run-at",
    file: "guards.mjs",
    find: "\"UPDATE jobs SET task = $2, payload = $3, run_at = $4, attempts = 0,",
    replace: "\"UPDATE jobs SET task = $2, payload = $3, attempts = 0,",
    why: "jobKeyMode replace does not move the delayed run_at"
  },
  {
    id: "replace-running-job-in-place",
    file: "guards.mjs",
    find: "  if (existing.locked_by === null) {\n    const r = s.jobKeyMode",
    replace: "  if (true) {\n    const r = s.jobKeyMode",
    prelude: { find: "WHERE id = $1 AND locked_by IS NULL RETURNING id\";\nexport const REPLACE_JOB_KEEP", replace: "WHERE id = $1 RETURNING id\";\nexport const REPLACE_JOB_KEEP" },
    why: "a running keyed job is rewritten underneath its worker"
  }
];

function applyOnce(text, find, replace, label) {
  const first = text.indexOf(find);
  if (first === -1) throw new Error(`${label}: search text not found`);
  if (text.indexOf(find, first + 1) !== -1) throw new Error(`${label}: search text occurs more than once`);
  return text.slice(0, first) + replace + text.slice(first + find.length);
}

function copySrc(target) {
  fs.mkdirSync(target, { recursive: true });
  for (const name of fs.readdirSync(srcDir)) {
    const text = fs.readFileSync(path.join(srcDir, name), "utf8").replace(/\r\n/g, "\n");
    fs.writeFileSync(path.join(target, name), text);
  }
}

function runSuite(dir) {
  return new Promise((resolve) => {
    const env = { ...process.env };
    if (dir) env.GL_SRC_DIR = dir;
    else delete env.GL_SRC_DIR;
    const child = spawn(process.execPath, ["--test", "--test-reporter=dot", "--test-timeout=20000", "--test-force-exit", suite], { env, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    child.stdout.on("data", (d) => { out += d; });
    child.stderr.on("data", (d) => { out += d; });
    const timer = setTimeout(() => child.kill("SIGKILL"), 180000);
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal, out });
    });
  });
}

async function pool(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: limit }, async () => {
    while (next < items.length) {
      const i = next;
      next += 1;
      results[i] = await fn(items[i]);
    }
  }));
  return results;
}

const started = Date.now();
const baseline = await runSuite(null);
if (baseline.code !== 0) {
  console.error(baseline.out);
  console.error("Baseline suite failed: mutation testing needs a passing baseline.");
  process.exit(1);
}

const workRoot = fs.mkdtempSync(path.join(os.tmpdir(), "gl-mutants-"));
let results;
try {
  results = await pool(MUTANTS, Math.max(1, Math.min(4, os.cpus().length)), async (m) => {
    const dir = path.join(workRoot, m.id);
    copySrc(dir);
    const file = path.join(dir, m.file);
    let text = fs.readFileSync(file, "utf8");
    if (m.prelude) text = applyOnce(text, m.prelude.find, m.prelude.replace, `${m.id} prelude`);
    text = applyOnce(text, m.find, m.replace, m.id);
    fs.writeFileSync(file, text);
    const t0 = Date.now();
    const r = await runSuite(dir);
    const ms = Date.now() - t0;
    const killed = r.code !== 0;
    console.log(`${killed ? "KILLED  " : "SURVIVED"} ${m.id} (${ms}ms): ${m.why}`);
    return { id: m.id, file: m.file, why: m.why, killed, exitCode: r.code, signal: r.signal, ms };
  });
} finally {
  fs.rmSync(workRoot, { recursive: true, force: true });
}

const killed = results.filter((r) => r.killed).length;
const report = {
  tool: "graphile-lifecycle mutation-test",
  node: process.version,
  platform: process.platform,
  baselinePassed: true,
  mutants: results.length,
  killed,
  survived: results.length - killed,
  killRate: killed / results.length,
  durationMs: Date.now() - started,
  results
};
fs.mkdirSync(path.join(root, "artifacts"), { recursive: true });
fs.writeFileSync(path.join(root, "artifacts", "mutation-report.json"), `${JSON.stringify(report, null, 2)}\n`);
console.log(`\nmutants: ${results.length}  killed: ${killed}  survived: ${results.length - killed}  kill rate: ${(100 * killed / results.length).toFixed(1)}%`);
process.exit(killed === results.length ? 0 : 1);
