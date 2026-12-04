// Reference in-memory adapter that speaks a deliberately tiny SQL subset.
//
// It exists so the lifecycle, settlement and sweep logic can be exercised
// end to end without a Postgres server, including adversarial interleavings
// (seeded random yields between statements) and injected faults (errors and
// stalls). It is strict on purpose: unknown tables, unknown columns and any
// syntax outside the subset throw, so a typo can never silently match rows.
//
// Supported statements:
//   SELECT cols|* FROM t [WHERE conds] [ORDER BY col [ASC|DESC]] [LIMIT v] [FOR UPDATE [SKIP LOCKED]]
//   UPDATE t SET col = expr [, ...] [WHERE conds] [RETURNING cols|*]
//   INSERT INTO t (cols) VALUES (exprs) [RETURNING cols|*]
//   DELETE FROM t [WHERE conds]
//   Any statement starting with a DDL keyword is recorded in ddlLog and not executed.
// conds: cond [AND cond]*, cond: col IS [NOT] NULL | col op value | col op col
// expr: $n | 'text' | number | NULL | TRUE | FALSE | now() | col | col + value

export class SqlSubsetError extends Error {
  constructor(message) {
    super(message);
    this.name = "SqlSubsetError";
  }
}

const DDL_WORDS = new Set(["CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE", "COMMENT", "DO"]);
const RESERVED = new Set([
  "SELECT", "FROM", "WHERE", "AND", "ORDER", "BY", "LIMIT", "FOR", "UPDATE", "SKIP", "LOCKED",
  "SET", "RETURNING", "INSERT", "INTO", "VALUES", "DELETE", "IS", "NOT", "NULL", "TRUE", "FALSE",
  "ASC", "DESC"
]);

export function mulberry32(seed) {
  let a = seed >>> 0;
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function isDigit(c) {
  return c !== undefined && c >= "0" && c <= "9";
}

function isWordStart(c) {
  return c !== undefined && ((c >= "A" && c <= "Z") || (c >= "a" && c <= "z") || c === "_");
}

function isWordPart(c) {
  return isWordStart(c) || isDigit(c) || c === ".";
}

function tokenize(sql) {
  const tokens = [];
  let i = 0;
  while (i < sql.length) {
    const c = sql[i];
    if (c === " " || c === "\n" || c === "\t" || c === "\r") {
      i += 1;
      continue;
    }
    if (c === "-" && sql[i + 1] === "-") {
      while (i < sql.length && sql[i] !== "\n") i += 1;
      continue;
    }
    if (c === "'") {
      let j = i + 1;
      let text = "";
      for (;;) {
        if (j >= sql.length) throw new SqlSubsetError("unterminated string literal");
        if (sql[j] === "'") {
          if (sql[j + 1] === "'") {
            text += "'";
            j += 2;
            continue;
          }
          break;
        }
        text += sql[j];
        j += 1;
      }
      tokens.push({ t: "str", v: text });
      i = j + 1;
      continue;
    }
    if (c === "$" && isDigit(sql[i + 1])) {
      let j = i + 1;
      while (isDigit(sql[j])) j += 1;
      tokens.push({ t: "param", v: Number(sql.slice(i + 1, j)) });
      i = j;
      continue;
    }
    if (isDigit(c)) {
      let j = i;
      while (isDigit(sql[j])) j += 1;
      tokens.push({ t: "num", v: Number(sql.slice(i, j)) });
      i = j;
      continue;
    }
    if (isWordStart(c)) {
      let j = i;
      while (isWordPart(sql[j])) j += 1;
      const v = sql.slice(i, j);
      tokens.push({ t: "word", v, u: v.toUpperCase() });
      i = j;
      continue;
    }
    const two = sql.slice(i, i + 2);
    if (two === "<=" || two === ">=" || two === "<>" || two === "!=") {
      tokens.push({ t: "op", v: two === "!=" ? "<>" : two });
      i += 2;
      continue;
    }
    if ("(),=<>*+;".includes(c)) {
      tokens.push({ t: "op", v: c });
      i += 1;
      continue;
    }
    throw new SqlSubsetError(`unsupported character at offset ${i}`);
  }
  return tokens;
}

class Parser {
  constructor(tokens) {
    this.tokens = tokens;
    this.i = 0;
  }
  peek() {
    return this.tokens[this.i];
  }
  isWord(u) {
    const k = this.peek();
    return Boolean(k && k.t === "word" && k.u === u);
  }
  accept(u) {
    if (this.isWord(u)) {
      this.i += 1;
      return true;
    }
    return false;
  }
  expect(u) {
    if (!this.accept(u)) throw new SqlSubsetError(`expected ${u}`);
  }
  isOp(o) {
    const k = this.peek();
    return Boolean(k && k.t === "op" && k.v === o);
  }
  acceptOp(o) {
    if (this.isOp(o)) {
      this.i += 1;
      return true;
    }
    return false;
  }
  expectOp(o) {
    if (!this.acceptOp(o)) throw new SqlSubsetError(`expected '${o}'`);
  }
  ident() {
    const k = this.tokens[this.i];
    if (!k || k.t !== "word" || RESERVED.has(k.u)) throw new SqlSubsetError("expected identifier");
    this.i += 1;
    const parts = k.v.toLowerCase().split(".");
    return parts[parts.length - 1];
  }
  end() {
    this.acceptOp(";");
    if (this.i !== this.tokens.length) throw new SqlSubsetError("unexpected trailing tokens");
  }
  value() {
    const k = this.tokens[this.i];
    if (!k) throw new SqlSubsetError("expected value");
    if (k.t === "param") {
      this.i += 1;
      return { k: "param", n: k.v };
    }
    if (k.t === "str" || k.t === "num") {
      this.i += 1;
      return { k: "lit", v: k.v };
    }
    if (k.t === "word") {
      if (k.u === "NULL") {
        this.i += 1;
        return { k: "lit", v: null };
      }
      if (k.u === "TRUE" || k.u === "FALSE") {
        this.i += 1;
        return { k: "lit", v: k.u === "TRUE" };
      }
      if (k.u === "NOW") {
        this.i += 1;
        this.expectOp("(");
        this.expectOp(")");
        return { k: "now" };
      }
      const name = this.ident();
      if (this.acceptOp("+")) return { k: "add", left: { k: "col", name }, right: this.value() };
      return { k: "col", name };
    }
    throw new SqlSubsetError("expected value");
  }
  columns() {
    if (this.acceptOp("*")) return "*";
    const cols = [this.ident()];
    while (this.acceptOp(",")) cols.push(this.ident());
    return cols;
  }
  conditions() {
    const conds = [];
    do {
      const col = this.ident();
      if (this.accept("IS")) {
        const not = this.accept("NOT");
        this.expect("NULL");
        conds.push({ k: "isnull", col, not });
        continue;
      }
      const k = this.tokens[this.i];
      if (!k || k.t !== "op" || !["=", "<>", "<", "<=", ">", ">="].includes(k.v)) {
        throw new SqlSubsetError("expected comparison operator");
      }
      this.i += 1;
      conds.push({ k: "cmp", col, op: k.v, rhs: this.value() });
    } while (this.accept("AND"));
    return conds;
  }
}

function parse(sql) {
  const p = new Parser(tokenize(sql));
  if (p.accept("SELECT")) {
    const cols = p.columns();
    p.expect("FROM");
    const table = p.ident();
    const where = p.accept("WHERE") ? p.conditions() : [];
    let order = null;
    if (p.accept("ORDER")) {
      p.expect("BY");
      const col = p.ident();
      const desc = p.accept("DESC");
      if (!desc) p.accept("ASC");
      order = { col, desc };
    }
    const limit = p.accept("LIMIT") ? p.value() : null;
    if (p.accept("FOR")) {
      p.expect("UPDATE");
      if (p.accept("SKIP")) p.expect("LOCKED");
    }
    p.end();
    return { kind: "select", cols, table, where, order, limit };
  }
  if (p.accept("UPDATE")) {
    const table = p.ident();
    p.expect("SET");
    const sets = [];
    do {
      const col = p.ident();
      p.expectOp("=");
      sets.push({ col, expr: p.value() });
    } while (p.acceptOp(","));
    const where = p.accept("WHERE") ? p.conditions() : [];
    const returning = p.accept("RETURNING") ? p.columns() : null;
    p.end();
    return { kind: "update", table, sets, where, returning };
  }
  if (p.accept("INSERT")) {
    p.expect("INTO");
    const table = p.ident();
    p.expectOp("(");
    const cols = [p.ident()];
    while (p.acceptOp(",")) cols.push(p.ident());
    p.expectOp(")");
    p.expect("VALUES");
    p.expectOp("(");
    const values = [p.value()];
    while (p.acceptOp(",")) values.push(p.value());
    p.expectOp(")");
    if (values.length !== cols.length) throw new SqlSubsetError("column and value counts differ");
    const returning = p.accept("RETURNING") ? p.columns() : null;
    p.end();
    return { kind: "insert", table, cols, values, returning };
  }
  if (p.accept("DELETE")) {
    p.expect("FROM");
    const table = p.ident();
    const where = p.accept("WHERE") ? p.conditions() : [];
    p.end();
    return { kind: "delete", table, where };
  }
  throw new SqlSubsetError("unsupported statement");
}

function firstWord(sql) {
  let s = sql;
  for (;;) {
    s = s.replace(/^\s+/, "");
    if (s.startsWith("--")) {
      const nl = s.indexOf("\n");
      s = nl === -1 ? "" : s.slice(nl + 1);
      continue;
    }
    if (s.startsWith("/*")) {
      const close = s.indexOf("*/");
      s = close === -1 ? "" : s.slice(close + 2);
      continue;
    }
    break;
  }
  const m = /^[A-Za-z_]+/.exec(s);
  return m ? m[0].toUpperCase() : "";
}

function createMutex() {
  let tail = Promise.resolve();
  return {
    run(fn) {
      const result = tail.then(fn);
      tail = result.then(
        () => undefined,
        () => undefined
      );
      return result;
    }
  };
}

export function createMemoryDb({ seed = 1, maxYieldTicks = 0, clock = () => Date.now() } = {}) {
  let tables = new Map();
  const rand = mulberry32(seed);
  const mutex = createMutex();
  const faults = [];
  const writes = [];
  const ddlLog = [];
  let statementCount = 0;

  async function randomYield() {
    if (maxYieldTicks <= 0) return;
    const ticks = Math.floor(rand() * (maxYieldTicks + 1));
    for (let k = 0; k < ticks; k += 1) await new Promise((resolve) => setImmediate(resolve));
  }

  function table(store, name) {
    const t = store.get(name);
    if (!t) throw new SqlSubsetError(`unknown table ${name}`);
    return t;
  }

  function checkCol(t, name) {
    if (!t.columns.includes(name)) throw new SqlSubsetError(`unknown column ${name}`);
  }

  function evalExpr(e, t, row, params) {
    switch (e.k) {
      case "param":
        if (e.n < 1 || e.n > params.length) throw new SqlSubsetError(`missing parameter $${e.n}`);
        return params[e.n - 1];
      case "lit":
        return e.v;
      case "now":
        return clock();
      case "col":
        checkCol(t, e.name);
        if (!row) throw new SqlSubsetError("column reference without a row");
        return row[e.name] ?? null;
      case "add": {
        const a = evalExpr(e.left, t, row, params);
        const b = evalExpr(e.right, t, row, params);
        if (a === null || b === null) return null;
        return a + b;
      }
      default:
        throw new SqlSubsetError("bad expression");
    }
  }

  function matches(conds, t, row, params) {
    for (const c of conds) {
      checkCol(t, c.col);
      const left = row[c.col] ?? null;
      if (c.k === "isnull") {
        const isNull = left === null;
        if (isNull === c.not) return false;
        continue;
      }
      const right = evalExpr(c.rhs, t, row, params);
      if (left === null || right === null) return false;
      let ok;
      switch (c.op) {
        case "=": ok = left === right; break;
        case "<>": ok = left !== right; break;
        case "<": ok = left < right; break;
        case "<=": ok = left <= right; break;
        case ">": ok = left > right; break;
        case ">=": ok = left >= right; break;
        default: ok = false;
      }
      if (!ok) return false;
    }
    return true;
  }

  function project(t, row, cols) {
    if (cols === "*") return { ...row };
    const out = {};
    for (const c of cols) {
      checkCol(t, c);
      out[c] = row[c] ?? null;
    }
    return out;
  }

  function execute(store, sql, params, writeSink) {
    const word = firstWord(sql);
    if (DDL_WORDS.has(word)) {
      ddlLog.push(sql);
      return { rows: [], rowCount: 0, command: word };
    }
    const ast = parse(sql);
    const t = table(store, ast.table);
    if (ast.kind === "select") {
      let rows = t.rows.filter((r) => matches(ast.where, t, r, params));
      if (ast.order) {
        checkCol(t, ast.order.col);
        const col = ast.order.col;
        const dir = ast.order.desc ? -1 : 1;
        rows = rows.slice().sort((a, b) => (a[col] < b[col] ? -dir : a[col] > b[col] ? dir : 0));
      }
      if (ast.limit) {
        const n = evalExpr(ast.limit, t, null, params);
        if (!Number.isInteger(n) || n < 0) throw new SqlSubsetError("LIMIT must be a non-negative integer");
        rows = rows.slice(0, n);
      }
      const out = rows.map((r) => project(t, r, ast.cols));
      return { rows: out, rowCount: out.length, command: "SELECT" };
    }
    if (ast.kind === "update") {
      for (const s of ast.sets) checkCol(t, s.col);
      const hit = t.rows.filter((r) => matches(ast.where, t, r, params));
      const returned = [];
      for (const row of hit) {
        const next = {};
        for (const s of ast.sets) next[s.col] = evalExpr(s.expr, t, row, params);
        Object.assign(row, next);
        writeSink.push({ table: ast.table, op: "update", id: row.id, values: next });
        if (ast.returning) returned.push(project(t, row, ast.returning));
      }
      return { rows: returned, rowCount: hit.length, command: "UPDATE" };
    }
    if (ast.kind === "insert") {
      const row = {};
      for (const c of t.columns) row[c] = null;
      ast.cols.forEach((c, idx) => {
        checkCol(t, c);
        row[c] = evalExpr(ast.values[idx], t, null, params);
      });
      if (row.id === null) {
        t.nextId += 1;
        row.id = t.nextId;
      } else if (t.rows.some((r) => r.id === row.id)) {
        const err = new Error("duplicate key value violates unique constraint");
        err.code = "23505";
        throw err;
      }
      t.rows.push(row);
      writeSink.push({ table: ast.table, op: "insert", id: row.id, values: { ...row } });
      return { rows: ast.returning ? [project(t, row, ast.returning)] : [], rowCount: 1, command: "INSERT" };
    }
    // delete
    const keep = [];
    let removed = 0;
    for (const r of t.rows) {
      if (matches(ast.where, t, r, params)) {
        removed += 1;
        writeSink.push({ table: ast.table, op: "delete", id: r.id, values: {} });
      } else {
        keep.push(r);
      }
    }
    t.rows = keep;
    return { rows: [], rowCount: removed, command: "DELETE" };
  }

  async function applyFaults(sql, params) {
    statementCount += 1;
    const n = statementCount;
    for (const rule of faults) {
      if (rule.remaining <= 0) continue;
      if (!rule.match(sql, params, n)) continue;
      rule.remaining -= 1;
      rule.fired += 1;
      if (rule.kind === "stall") return new Promise(() => {});
      if (rule.kind === "error") {
        await randomYield();
        throw rule.error;
      }
    }
    return null;
  }

  const db = {
    writes,
    ddlLog,
    createTable(name, columns, rows = []) {
      if (!columns.includes("id")) throw new SqlSubsetError("tables need an id column");
      const normalized = rows.map((r) => {
        const row = {};
        for (const c of columns) row[c] = r[c] ?? null;
        return row;
      });
      const maxId = normalized.reduce((m, r) => (typeof r.id === "number" && r.id > m ? r.id : m), 0);
      tables.set(name, { columns: [...columns], rows: normalized, nextId: maxId });
    },
    rows(name) {
      return table(tables, name).rows.map((r) => ({ ...r }));
    },
    inject({ match = () => true, kind = "error", error = new Error("injected fault"), times = 1 } = {}) {
      const rule = { match, kind, error, remaining: times, fired: 0 };
      faults.push(rule);
      return rule;
    },
    clearFaults() {
      faults.length = 0;
    },
    async query(sql, params = []) {
      const stalled = await applyFaults(sql, params);
      if (stalled) return stalled;
      await randomYield();
      return mutex.run(() => {
        const sink = [];
        const result = execute(tables, sql, params, sink);
        writes.push(...sink);
        return result;
      });
    },
    async transaction(fn) {
      await randomYield();
      return mutex.run(async () => {
        const working = structuredClone(tables);
        const sink = [];
        const tx = {
          async query(sql, params = []) {
            const stalled = await applyFaults(sql, params);
            if (stalled) return stalled;
            await randomYield();
            return execute(working, sql, params, sink);
          }
        };
        const result = await fn(tx);
        tables = working;
        writes.push(...sink);
        return result;
      });
    }
  };
  return db;
}
