#!/usr/bin/env node
// The JavaScript side of tools/js_frames_check.py.
//
//   node js_frames_pipelines.mjs pipelines <url>   every pipeline of frames_check.py, as js/frame.js builds it:
//                                                  its SQL, its rows and its columns, as JSON on stdout
//   node js_frames_pipelines.mjs misc <dir>        the checks that read files and write tables, on a node this
//                                                  process starts in <dir> (its local files need that node: invariant 61)
//   node js_frames_pipelines.mjs client <url> <tls-url> <dir>
//                                                  the client's calls (transactions, routines, views, watch, lookup, fetch,
//                                                  ca) on the node Python started at <url>, and on a TLS node at <tls-url>;
//                                                  <dir> has ca.pem (that node's certificate, self-signed) and cases.json
//                                                  ({ key }: the lookup's key, which Python wrote). JSON on stdout
//   node js_frames_pipelines.mjs starting <dir>    local()'s own refusals and its node's log, in <dir>; JSON on stdout
//   node js_frames_pipelines.mjs another <dir> <port>  local() on a port another node holds: refused, or not; JSON on stdout
//   node js_frames_pipelines.mjs start <url> <name> <n>  db.start(name, n) on a node: the run's id; JSON on stdout
//
// The pipelines are built in the order of frames_check.py's pipelines(), with the same base frames, so
// the CTE names (`_1`, `_2`, … from one counter per process) come out as Python's do.
import { readFileSync } from "node:fs";
import { binary, col, concat, connect, len, lit, local, Pondra, when } from "../js/index.js";
import { trailingOrder } from "../js/frame.js";

// A node a Python check started belongs to that program: its key (PONDRA_OWNER, from the check) goes with each
// request, as the node asks (`x-pondra-owner`; without it a request gets a 401).
const owned = (db) => {
  db.owner = process.env.PONDRA_OWNER || undefined;
  return db;
};
const link = (url) => owned(connect(url, { onNotice: null }));

// [name, build(orders, users, quotes, times), ordered]: frames_check.py's pipelines, in its order.
const PIPELINES = [
  ["filter + select", (o) => o.filter(col("qty").gt(3)).select("id", "user", "qty")],
  ["with_columns: new and replaced", (o) => o.withColumns(col("qty").mul(col("price")).alias("total"), col("price").mul(2).alias("price"))],
  ["group_by: sum mean min max count n_unique len", (o) => o.groupBy("user").agg(
    col("qty").sum().alias("s"), col("price").mean().alias("m"), col("price").min().alias("lo"), col("price").max().alias("hi"),
    col("qty").count().alias("c"), col("item").nUnique().alias("items"), len())],
  ["select: count n_unique len, of no rows", (o) => o.filter(col("qty").gt(1000)).select(col("qty").count().alias("c"), col("item").nUnique().alias("items"), len())],
  ["group_by two keys, std and var", (o) => o.groupBy("user", "item").agg(col("price").std().alias("sd"), col("price").var().alias("v"))],
  ["sort desc (nulls first) + limit", (o) => o.sort("price", "id", { descending: [true, false] }).limit(15), true],
  ["sort nulls_last, then filter and select (the sort kept)", (o) => o.sort("qty", "id", { nullsLast: true }).filter(col("price").gt(20)).select("id", "qty").head(20), true],
  ["sort, then first and last of each group", (o) => o.sort("price", "id").groupBy("user").agg(col("id").first().alias("a"), col("id").last().alias("b"))],
  ["sort, then select(first, last), of a name with a bracket in it", (o) => o.rename({ id: "a) (b" }).sort("price", col("a) (b"), { descending: true }).select(col("a) (b").first().alias("a"), col("a) (b").last().alias("b"))],
  ["sort + tail", (o) => o.sort("price", "id").select("id", "price").tail(7), true],
  ["pivot, one value and two", (o) => o.pivot("item", { index: "user", values: ["qty", "price"], aggregateFunction: "max" })],
  ["pivot: the index is every other column", (o) => o.select("user", "item", "price").pivot("item", { values: "price", aggregateFunction: "mean", onColumns: ["tea", "cake"] })],
  ["unpivot", (o) => o.select("id", "qty", "price").withColumns(col("qty").cast("Float64").alias("qty")).unpivot(null, { index: "id", variableName: "what" })],
  ["explode: a null list kept, an empty one gone", (o) => o._con.sql("SELECT * FROM (VALUES (1, [1, 2]), (2, []), (3, NULL), (4, [3])) AS v(id, l)").explode("l")],
  ["rollup", (o) => o.rollup("user").agg(len())],
  ["join inner", (o, u) => o.join(u, { on: "user" })],
  ["join left", (o, u) => o.join(u, { on: "user", how: "left" })],
  ["join full", (o, u) => u.join(o.select("user", "id"), { on: "user", how: "full" })],
  ["join outer", (o, u) => u.join(o.select("user", "id"), { on: "user", how: "outer" })],
  ["join semi / anti", (o, u) => concat([u.join(o.filter(col("qty").eq(9)), { on: "user", how: "semi" }), u.join(o, { on: "user", how: "anti" })])],
  ["join left_on/right_on, a clashing name", (o, u) => o.select("id", "user", "item").join(u.withColumns(col("tier").alias("item")), { leftOn: "user", rightOn: "user" })],
  ["join cross (small)", (o, u) => u.filter(col("tier").eq("gold")).select("user").join(u.filter(col("tier").eq("new")).select("user"), { how: "cross" })],
  ["join_asof backward by", (o, u, q) => o.filter(col("item").isIn(["tea", "cake"])).sort("ts").joinAsof(q.sort("at"), { leftOn: "ts", rightOn: "at", by: "item" }).select("id", "px")],
  ["unique", (o) => o.select("user", "item").unique()],
  ["unique(keep='none') on a subset: the values that occur once", (o) => o.filter(col("id").lt(300)).select("id", "user", "item").unique(["user", "item"], { keep: "none" })],
  ["unique(keep='none') of every column", (o) => o.filter(col("id").lt(300)).select("user", "item", "qty").unique(null, { keep: "none" })],
  ["sort, then unique(keep='first') on a subset, the sort kept", (o) => o.sort(["user", "id"]).select("id", "user", "item").unique("user", { keep: "first", maintainOrder: true }), true],
  ["sort, then unique(keep='last'), descending with nulls last", (o) => o.sort(["user", "qty", "id"], { descending: [false, true, false], nullsLast: [false, true, false] })
    .select("id", "user", "qty").unique("user", { keep: "last", maintainOrder: true }), true],
  ["sort, then unique(keep='last') of every column", (o) => o.sort(["user", "item"]).select("user", "item").unique(null, { keep: "last", maintainOrder: true }), true],
  ["drop, rename, cast", (o) => o.drop("ts", "region").rename({ qty: "n" }).cast({ n: "Float64" })],
  ["casts to integers cut a fraction toward zero, as Polars does (2.5 is 2, -2.5 is -2)", (o) => o.filter(col("qty").isNotNull()).select("id", col("qty").sub(5).div(2).alias("h"), col("price").sub(20).alias("p"))
    .select("id", col("h").cast("Int64").alias("h64"), col("h").cast("Int32").alias("h32"), col("p").cast("Int64").alias("p64"), col("p").cast("Int32").alias("p32"))],
  ["when / then / otherwise", (o) => o.select("id", when(col("qty").gt(6)).then(lit("big")).when(col("qty").gt(2)).then(lit("mid")).otherwise(lit("small")).alias("size"))],
  ["is_in, is_between, is_null, fill_null", (o) => o.select("id", col("item").isIn(["tea", "bun"]).alias("a"), col("price").isBetween(5, 10).alias("b"),
    col("qty").isNull().alias("c"), col("qty").fillNull(-1).alias("d"))],
  ["is_in a frame: IN (its query)", (o, u) => o.filter(col("user").isIn(u.filter(col("tier").eq("gold")).select("user"))).select("id", "user")],
  ["negated is_in over a list with a NULL: the rows not found are kept", (o) => o.filter(col("qty").isIn([1, null]).not()).select("id", "qty")],
  ["negated is_in over a frame whose column holds a NULL: the rows not found are kept", (o) => o.filter(col("qty").isIn(o.filter(col("id").lt(300))
    .select(when(col("qty").gt(4)).then(col("qty")).otherwise(lit(null)).alias("qty"))).not()).select("id", "qty")],
  ["fill_null over the frame, drop_nulls", (o) => o.fillNull(0).dropNulls("region")],
  ["str: case, contains, starts_with, len, slice, replace_all", (o) => o.select("id", col("item").str.toUpperCase().alias("up"), col("item").str.contains("ea").alias("ea"),
    col("item").str.startsWith("co").alias("co"), col("item").str.lenChars().alias("n"), col("item").str.slice(1, 2).alias("s"),
    col("item").str.replaceAll("e", "E").alias("r"))],
  ["str: a replacement's groups, a dollar sign, and one that is text", (o) => o.select("id", col("item").str.replace("(\\w)(\\w+)", "$2${1}x$$").alias("a"),
    col("item").str.replaceAll("[ea]", "<$0\\1>").alias("b"), col("item").str.replaceAll("e", "$1\\&", { literal: true }).alias("c"))],
  ["dt: year month day weekday hour, truncate, date", (o) => o.select("id", col("ts").dt.year().alias("y"), col("ts").dt.month().alias("m"), col("ts").dt.day().alias("d"),
    col("ts").dt.weekday().alias("wd"), col("ts").dt.hour().alias("h"), col("ts").dt.truncate("1d").alias("day"), col("ts").dt.truncate("6h").alias("q"),
    col("ts").dt.date().alias("date"))],
  ["over: sum, rank dense, shift, cum_sum", (o) => o.filter(col("qty").isNotNull()).select("id", col("qty").sum().over("user").alias("s"),
    col("qty").rank("dense").over("user").alias("r"), col("qty").shift(1).over("user", { orderBy: "id" }).alias("prev"),
    col("qty").cumSum().over("user", { orderBy: "id" }).alias("run"))],
  ["rank average", (o) => o.filter(col("user").eq("u3")).select("id", col("qty").rank().alias("r"))],
  ["concat vertical and diagonal", (o, u) => concat([o.select("id", "user").limit(0),
    concat([u.select("user"), o.select("user", "id").filter(col("id").lt(5))], { how: "diagonal" })], { how: "diagonal" })],
  ["division, floor division, modulo", (o) => o.filter(col("qty").gt(0)).select("id", col("id").div(col("qty")).alias("d"),
    col("id").mod(col("qty")).alias("m"), col("price").floorDiv(3).alias("f"))],
  ["floor division, negatives too (rounded down; integers stay integers)", (o) => o.filter(col("qty").gt(0)).select("id",
    col("id").floorDiv(col("qty")).alias("a"), col("id").neg().floorDiv(col("qty")).alias("b"), col("price").floorDiv(-3).alias("c"),
    lit(100).floorDiv(col("qty")).alias("d"))],
  ["round, abs, sqrt, clip", (o) => o.select("id", col("price").round(1).alias("r"), col("price").neg().abs().alias("a"),
    col("price").sqrt().alias("s"), col("price").clip(5, 30).alias("c"))],
  ["SQL snippets inside frame methods", (o) => o.filter("qty > 2 AND item LIKE 't%'").withColumns("qty * price AS total")
    .groupBy("item").agg("sum(total) AS revenue", "count(*) AS n")],
  ["dt.epoch in s, ms and us: fractions, and before 1970 (floored)", (o, u, q, t) => t.select("id", col("ts").dt.epoch("s").alias("s"),
    col("ts").dt.epoch("ms").alias("ms"), col("ts").dt.epoch("us").alias("us"))],
];

const oneLine = (e) => `${e.name}: ${String(e.message).slice(0, 400)}`;

/** Every pipeline: its SQL text, its rows (the node's JSON: a null is left out) and its column names. */
async function pipelines(url) {
  const db = link(url);
  const [o, u, q, t] = [db.table("orders"), db.table("users"), db.table("quotes"), db.table("times")];
  const out = [];
  for (const [name, build, ordered = false] of PIPELINES) {
    const row = { name, ordered };
    try {
      const frame = build(o, u, q, t);
      row.sql = await frame.sql();
      if ((await build(o, u, q, t).sql()) !== row.sql) throw new Error("made again, its SQL is another text");
      row.rows = await frame.rows();
      row.columns = await frame.columns();
    } catch (e) {
      row.error = oneLine(e);
    }
    out.push(row);
  }
  console.log(JSON.stringify({ pipelines: out }));
}

// The rows the write checks send (the Python check expects them back: a Date is the naive UTC time).
const ROWS = [
  { id: 1, name: "ann", score: 2.5, ok: true, at: new Date("2026-09-01T12:00:00Z") },
  { id: 2, name: null, score: 3, ok: false, at: null },
];
const ROWS_AGAIN = [{ id: 7, name: "bo", score: 0.25, ok: false, at: new Date("2026-09-02T00:00:00Z") }];
const THIRD = [{ id: 9, name: "cy", score: 1, ok: true, at: null }];

/** The checks that read files and write tables, each reported as its value (or its error). */
async function misc(dir) {
  const db = await local(`${dir}/lake`, { python: false, onNotice: null });
  const out = {};
  const check = async (name, fn) => {
    try {
      out[name] = await fn();
    } catch (e) {
      out[name] = { error: oneLine(e) };
    }
  };
  await check("select1", () => db.sql("SELECT 1 AS x"));
  await check("create_t2", async () => {
    await db.sql("CREATE TABLE t2 (a INT)");
    return db.sql("SELECT count(*) AS n FROM t2").item();
  });
  await check("read_parquet", () => db.readParquet(`${dir}/readable.parquet`).rows());
  await check("write_rows", async () => {
    await db.writeTable("wrows", ROWS);
    return db.table("wrows").rows();
  });
  await check("write_overwrite", async () => {
    await db.writeTable("wrows", ROWS_AGAIN, { mode: "overwrite" });
    return db.table("wrows").rows();
  });
  await check("write_append", async () => {
    await db.writeTable("wrows", THIRD, { mode: "append" });
    return db.table("wrows").rows();
  });
  await check("write_frame", async () => {
    await db.readParquet(`${dir}/readable.parquet`).filter(col("v").gt(2)).writeTable("wframe");
    return db.table("wframe").rows();
  });
  await check("write_by_name", async () => { // (each column into the table's of its name, though the frame has them the other way round)
    await db.sql("CREATE TABLE wnamed (id INT, qty INT, note VARCHAR DEFAULT 'none')");
    await db.sql("SELECT $q AS qty, 1 AS id", { q: 100 }).writeTable("wnamed", { mode: "append" });
    return db.table("wnamed").rows();
  });
  await check("write_overwrite_fails", async () => { // (one commit: the old table is there as it was)
    const why = await db.sql("SELECT CAST(name AS INT) AS n FROM wrows").writeTable("wframe", { mode: "overwrite" }).then(() => "written", () => "refused");
    return [{ why, kept: (await db.table("wframe").rows()).length }];
  });
  // Polars' keep and maintain_order, and groupBy's maintainOrder: refused by name where a frame has no
  // row order, before anything runs (each refusal's message, or null if it was taken)
  const refusal = (fn) => {
    try {
      fn();
      return null;
    } catch (e) {
      return oneLine(e);
    }
  };
  out.refusals = {
    keepFirst: refusal(() => db.table("orders").unique("user", { keep: "first" })),
    keepLast: refusal(() => db.table("orders").unique("user", { keep: "last" })),
    keepUnknown: refusal(() => db.table("orders").unique("user", { keep: "x" })),
    maintainOrder: refusal(() => db.table("orders").unique("user", { maintainOrder: true })),
    groupMaintainOrder: refusal(() => db.table("orders").groupBy("user", { maintainOrder: true })),
    // (isIn's frame: its SQL goes into the expression's text now, so one with parameters or a step still asking the node
    // for its columns is refused by name)
    isInParams: refusal(() => col("v").isIn(db.sql("SELECT $n AS v", { n: 2 }))),
    isInPending: refusal(() => col("id").isIn(db.table("wrows").withColumns(lit(1).alias("one")).select("id"))),
  };
  console.log(JSON.stringify(out));
  await db.close();
}

/** The client's own calls, on the node Python started at `url` and on a TLS node at `tlsUrl` whose
 * certificate is dir/ca.pem. Each result is its value, or { error, code, cause, sqlstate } for the call that
 * threw. The order matters: a CA is trusted by this whole process from the call that first uses it on, so
 * the call that must fail without it comes before any that adds it. */
async function client(url, tlsUrl, dir) {
  const { key } = JSON.parse(readFileSync(`${dir}/cases.json`, "utf8"));
  const out = {};
  const check = async (name, fn) => {
    try {
      out[name] = await fn();
    } catch (e) {
      out[name] = { error: e?.message ?? String(e), code: e?.code ?? null, cause: e?.cause?.code ?? null, sqlstate: e?.sqlstate ?? null };
    }
  };
  const db = link(url);
  const count = async (table) => Number((await db.sql(`SELECT count(*) AS n FROM ${table}`))[0].n);

  await check("lookup", () => db.lookup("kt", key));

  await check("late", () => db.sql("SELECT 10 / (990000 - i) AS q FROM generate_series(1, 1000000) g(i)")); // (it fails after its first rows were sent)

  await check("querySorts", async () => { // (as frames_check.py's query_sorts: what isn't right, by its query)
    const { table, forms, measures } = JSON.parse(readFileSync(new URL("order_forms.json", import.meta.url), "utf8"));
    await db.sql(table);
    const steps = { limit: (f) => f.limit(3), "limit, filter": (f) => f.limit(3).filter("1 = 1"), "filter, limit": (f) => f.filter("1 = 1").limit(3), "limit, limit": (f) => f.limit(3).limit(2) };
    const shown = (rows) => JSON.stringify([...rows], (_, v) => (typeof v === "bigint" ? String(v) : v));
    const wrong = [];
    for (const [query, carried] of forms) {
      const order = trailingOrder(query)?.map(([, name]) => name) ?? null;
      if (JSON.stringify(order) !== JSON.stringify(carried)) wrong.push(`${query}: carries ${order}`);
      try {
        const full = [...await db.sql(query)];
        for (const [name, step] of Object.entries(steps)) {
          const got = shown(await step(db.sql(query)));
          if (got !== shown(full.slice(0, name === "limit, limit" ? 2 : 3))) wrong.push(`${name}: ${query}: ${got}`);
        }
      } catch (e) { wrong.push(`${query}: ${e.message.slice(0, 200)}`); }
    }
    for (const [query, n] of measures) {
      try {
        const got = shown(await db.sql(query)._first(3));
        if (got !== shown([...await db.sql(query)].slice(0, n))) wrong.push(`${query}: ${got}`);
      } catch (e) { wrong.push(`${query}: ${e.message.slice(0, 200)}`); }
    }
    return wrong;
  });

  await check("transactionCommit", async () => {
    await db.sql("CREATE TABLE js_tx (a INT)");
    const inside = await db.transaction(async (tx) => {
      await tx.sql("INSERT INTO js_tx VALUES (1), (2)");
      return Number((await tx.sql("SELECT count(*) AS n FROM js_tx"))[0].n); // (its own writes, read back)
    });
    return { inside, after: await count("js_tx") };
  });

  await check("transactionRollback", async () => {
    let thrown = null;
    try {
      await db.transaction(async (tx) => {
        await tx.sql("INSERT INTO js_tx VALUES (3)");
        throw new Error("stop here");
      });
    } catch (e) {
      thrown = e.message; // (the block's own error, as it was thrown)
    }
    return { thrown, count: await count("js_tx") };
  });

  await check("routines", async () => {
    await db.createFunction("twice", { params: { x: "INT" }, returns: "INT", language: "sql", body: "SELECT x * 2" });
    const value = Number((await db.sql("SELECT twice(21) AS v"))[0].v);
    return { value, listed: Object.keys(await db.routines()).includes("twice") };
  });

  await check("procedure", async () => {
    await db.sql("CREATE TABLE js_procs (a INT)");
    await db.createProcedure("add_row", { params: { n: "INT" }, language: "sql", body: "INSERT INTO js_procs VALUES ($n)" });
    await db.call("add_row", 5);
    await db.call("add_row", { n: 6 }); // (by name, as Python's call(n=6))
    return (await db.sql("SELECT a FROM js_procs ORDER BY a")).map((r) => Number(r.a));
  });

  await check("bigIntegers", async () => {
    await db.sql("CREATE TABLE js_big (id BIGINT, v DOUBLE, PRIMARY KEY (id))");
    await db.sql("INSERT INTO js_big VALUES (9007199254740993, 1), (9007199254740992, 2), (3, 0.5)");
    const ids = (await db.sql("SELECT id FROM js_big ORDER BY v")).map((r) => r.id); // (past 2^53 as text, not a Number)
    const inner = (await db.sql("SELECT [9007199254740993] AS l, 'a \",9007199254740993,' AS s, 1 AS n"))[0];
    const byText = await db.sql("SELECT v FROM js_big WHERE id = $id", { id: ids[1] });
    const byBigInt = await db.sql("SELECT v FROM js_big WHERE id = $id", { id: 9007199254740993n });
    const lookup = (await db.lookup("js_big", "9007199254740993")).id;
    const live = db.live("SELECT id FROM js_big WHERE v = $v", { params: { v: 1 } });
    const liveFirst = (await live.next()).value;
    await live.return();
    const watch = db.watch("js_big", { after: 0 });
    const watched = [(await watch.next()).value, (await watch.next()).value, (await watch.next()).value].map((r) => String(r.id)).sort();
    await watch.return();
    const sent = (await db.sql("SELECT CAST($n AS VARCHAR) AS n, CAST($i AS VARCHAR) AS i, $b = X'00ff' AS b", { n: NaN, i: -Infinity, b: new Uint8Array([0, 255]) }))[0];
    await db.append("js_big", [{ id: 9007199254740995n, v: 4 }]);
    const appended = await db.sql("SELECT CAST(id AS VARCHAR) AS id FROM js_big WHERE v = 4");
    await db.writeTable("js_bare", [{ id: 1, v: NaN, b: new Uint8Array([0, 255]) }, { id: 2, v: -Infinity, b: Buffer.from("a") }, { id: 3, v: 0.5, b: null }]);
    const bare = (await db.sql("SELECT CAST(v AS VARCHAR) AS v, encode(b, 'hex') AS b FROM js_bare ORDER BY id")).map((r) => [r.v, r.b ?? null]);
    // (mixed ids, some past 2^53 as text: BIGINT when they fit 64 bits, DECIMAL(38, 0) when they don't; read back by their type and exact text)
    await db.writeTable("js_mix_big", [{ id: 3 }, { id: "9007199254740993" }, { id: "9007199254740992" }]);
    await db.writeTable("js_mix_dec", [{ id: 7 }, { id: "9007199254740993" }, { id: 2n ** 70n }]);
    const mixed = {};
    for (const t of ["js_mix_big", "js_mix_dec"]) {
      const type = (await db.sql(`SELECT arrow_typeof(id) AS t FROM ${t} LIMIT 1`))[0].t;
      const mixIds = (await db.sql(`SELECT CAST(id AS VARCHAR) AS text FROM ${t} ORDER BY id`)).map((r) => r.text);
      mixed[t] = { type, ids: mixIds };
    }
    mixed.fraction = await db.writeTable("js_mix_no", [{ id: 1 }, { id: 1.5 }, { id: "9007199254740993" }]).then(() => "written", (e) => e.message);
    return { ids, inner, byText, byBigInt, lookup, liveFirst, watched, sent, appended, bare, mixed };
  });

  await check("viewTemporary", async () => {
    const answer = await db.view("js_tv", "SELECT 7 AS x", { temporary: true }); // (the node's answer for the CREATE)
    const mine = await db.table("js_tv").rows(); // (the view, read as a table)
    const otherError = await link(url).sql("SELECT x FROM js_tv").then(() => null, (e) => e.message);
    return { answer, mine, otherError };
  });

  // A refusal rejects where the view is made: this names the table the query reads, which isn't there.
  await check("viewRefused", () => db.view("bad", "SELECT * FROM no_such_table"));

  await check("watchMarks", async () => {
    await db.sql("CREATE TABLE js_wt (a INT)");
    await db.sql("INSERT INTO js_wt VALUES (1), (2)");
    const it = db.watch("js_wt", { after: 0 });
    const got = [(await it.next()).value, (await it.next()).value];
    await db.sql("INSERT INTO js_wt VALUES (3)");
    got.push((await it.next()).value); // (the mark after 1 and 2 is read on the way, so position is set now)
    const position = db.position ?? null;
    await it.return();
    const later = db.watch("js_wt", { after: position });
    const first = (await later.next()).value;
    await later.return();
    // after: null is no `after` at all: only the rows committed from now on (the watch is on the node before row 4 comes)
    const fresh = db.watch("js_wt", { after: null });
    // (a refusal is this check's result, not an unhandled rejection that would end the run)
    const pending = fresh.next().then((r) => r.value, (e) => ({ error: e.message }));
    await new Promise((r) => setTimeout(r, 500));
    await db.sql("INSERT INTO js_wt VALUES (4)");
    const first4 = await pending;
    await fresh.return();
    return { rows: got.map((r) => r.a), markYielded: got.some((r) => "_after" in r), position, laterFirst: first.a,
      nullFirst: first4?.a ?? null, nullError: first4?.error ?? null };
  });

  await check("closeArgument", () => db.close(1).then(() => "closed", (e) => e.message));

  await check("caMissingFile", () => new Pondra(url, { ca: `${dir}/absent.pem`, onNotice: null }).sql("SELECT 1 AS x"));
  await check("tlsWithoutCa", () => new Pondra(tlsUrl, { onNotice: null }).sql("SELECT 1 AS x"));
  await check("tlsWithCa", () => new Pondra(tlsUrl, { ca: `${dir}/ca.pem`, onNotice: null }).sql("SELECT 1 AS x"));
  await check("caOnPlainNode", () => owned(new Pondra(url, { ca: `${dir}/ca.pem`, onNotice: null })).sql("SELECT 1 AS x"));

  await check("fetchOption", async () => {
    const asked = [];
    const rows = await owned(new Pondra(url, { onNotice: null, fetch: (u, o) => (asked.push(u), fetch(u, o)) })).sql("SELECT 1 AS x");
    return { rows, asked: asked.length };
  });

  // The SQL text of the CREATEs, as they are sent: Python's must be the same for the same arguments.
  const sent = [];
  const recorder = link(url);
  const sendSql = recorder.sql.bind(recorder);
  recorder.sql = (query, params) => (sent.push(query), sendSql(query, params));
  // timeout: 0 is sent (the text keeps it); the node refuses it, by name, and each side reports that refusal.
  await check("sqlText", async () => {
    const refused = [];
    const attempt = async (make) => {
      try {
        await make();
      } catch (e) {
        refused.push(e.message);
      }
    };
    await attempt(() => recorder.createFunction("text_twice", { params: { x: ["INT", 1] }, returns: "INT", language: "sql", body: "SELECT x * 2", strict: true, volatility: "immutable", timeout: 0 }));
    await attempt(() => recorder.createProcedure("text_proc", { params: { n: "INT" }, language: "sql", body: "SELECT $n", timeout: 0 }));
    await attempt(() => recorder.view("text_view", "SELECT 1 AS x"));
    return { texts: sent.filter((t) => t.startsWith("CREATE")), refused };
  });

  console.log(JSON.stringify(out));
}

/** local()'s own refusals, and a node that doesn't start: its error names its log (the file is in the temp
 * folder; Python reads it). */
async function starting(dir) {
  const out = {};
  const check = async (name, fn) => {
    try {
      await fn();
      out[name] = "no error";
    } catch (e) {
      out[name] = e.message;
    }
  };
  await check("timeoutMs", () => local(`${dir}/timeout-ms`, { timeoutMs: 1 }));
  await check("badFlag", () => local(`${dir}/bad-flag`, { python: false, flags: ["--no-such-flag"] }));
  console.log(JSON.stringify(out));
}

// db.start(name, n): a procedure started without waiting; its run's id comes back.
async function start(url, name, n) {
  const db = link(url);
  const id = await db.start(name, { n: Number(n) });
  console.log(JSON.stringify({ id: id ?? null }));
  await db.close();
}

// local() on a port another node already holds: it refuses, and gives no connection to that node.
async function another(dir, port) {
  const out = {};
  try {
    const db = await local(dir, { port: Number(port), python: false });
    out.connected = true; // (not expected: the connection would be the other node's)
    await db.close();
  } catch (e) {
    out.error = e.message;
  }
  console.log(JSON.stringify(out));
}

const [mode, ...args] = process.argv.slice(2);
if (mode === "pipelines") await pipelines(args[0]);
else if (mode === "misc") await misc(args[0]);
else if (mode === "client") await client(...args);
else if (mode === "starting") await starting(args[0]);
else if (mode === "another") await another(...args);
else if (mode === "start") await start(...args);
else {
  console.error("usage: js_frames_pipelines.mjs pipelines <url> | misc <dir> | client <url> <tls-url> <dir> | starting <dir> | another <dir> <port> | start <url> <name> <n>");
  process.exit(2);
}
