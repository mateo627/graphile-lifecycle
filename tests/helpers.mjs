// Shared test helpers. GL_SRC_DIR lets the mutation runner point the real
// test suite at a mutated copy of src/.

import path from "node:path";
import { pathToFileURL } from "node:url";

const srcDir = process.env.GL_SRC_DIR
  ? path.resolve(process.env.GL_SRC_DIR)
  : path.resolve(import.meta.dirname, "..", "src");

export function srcModule(file) {
  return import(pathToFileURL(path.join(srcDir, file)).href);
}

export const RUN_COLUMNS = ["id", "job_id", "status", "error_message", "finished_at", "worker_id"];
export const JOB_COLUMNS = ["id", "task", "payload", "run_at", "attempts", "max_attempts", "locked_by", "locked_at", "last_error", "key"];

export async function flush(rounds = 60) {
  for (let i = 0; i < rounds; i += 1) await new Promise((resolve) => setImmediate(resolve));
}

// Deterministic virtual clock. advance() fires due timers in order and lets
// promise chains settle between them.
export function createManualClock() {
  let now = 0;
  let seq = 0;
  const timers = new Map();
  return {
    now: () => now,
    setTimeout(fn, ms) {
      seq += 1;
      timers.set(seq, { at: now + ms, fn, seq });
      return seq;
    },
    clearTimeout(id) {
      timers.delete(id);
    },
    pending() {
      return timers.size;
    },
    // Timers due at the same instant fire together (in creation order) before
    // any promise continuation runs, as they would in one timers phase. That
    // lets tests start two actors in the same tick and race them.
    async advance(ms) {
      const target = now + ms;
      for (;;) {
        await flush();
        let at = null;
        for (const t of timers.values()) {
          if (t.at <= target && (at === null || t.at < at)) at = t.at;
        }
        if (at === null) break;
        const due = [...timers.values()].filter((t) => t.at === at).sort((a, b) => a.seq - b.seq);
        now = at;
        for (const t of due) {
          timers.delete(t.seq);
          t.fn();
        }
      }
      now = target;
      await flush();
    }
  };
}
