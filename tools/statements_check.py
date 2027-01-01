#!/usr/bin/env python3
"""The methods for SQL's statements (`db.create_table(…)`, `db.grant(…)`): each writes the statement meant, JavaScript the
same text as Python, a node takes it, and each statement a node knows has a method or a written reason.

CASES is one story, a method after another on one new lake; every method is in it. A `Refused` is an argument the client
itself turns away, so nothing reaches the node. WRITES are a table's UPDATE, DELETE and MERGE with all their options, the
same way: in Python, in JavaScript, and what the table `w` holds after each.

  python3 tools/statements_check.py [--bin target/release/pondra] [--port 8860]
"""
import argparse, json, os, shutil, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "python"))

import statement_verbs
from frame_verbs import camel


class Refused:
    """The client refuses the call, with these words in what it says."""
    def __init__(self, words):
        self.words = words


def call(name, *args, sql, live=True, **options):
    """One call and the statement it writes. `live=False`: a node needs more than this lake to take it (said beside each)."""
    return name, list(args), options, sql, live


CASES = [
    call("create_schema", "sales", if_not_exists=True, sql='CREATE SCHEMA IF NOT EXISTS "sales"'),
    call("alter_schema", "sales", set={"instructions": "It's in euros"}, sql="""ALTER SCHEMA "sales" SET (instructions = 'It''s in euros')"""),
    call("create_table", "sales.Orders", {"id": "BIGINT", "Region [x]": "TEXT NOT NULL", "n": "INT"}, primary_key="id", retention="7 days",
         sql="""CREATE TABLE "sales"."orders" ("id" BIGINT, "Region [x]" TEXT NOT NULL, "n" INT, PRIMARY KEY ("id")) WITH (retention = '7 days')"""),
    call("create_table", "order", {"a": "BIGINT", "b": "TEXT"}, partition_by=["b"], if_not_exists=True,
         sql="""CREATE TABLE IF NOT EXISTS "order" ("a" BIGINT, "b" TEXT) WITH (partition_by = 'b')"""),
    call("create_table", "order", {"a": "BIGINT", "b": "TEXT"}, replace=True, sql='CREATE OR REPLACE TABLE "order" ("a" BIGINT, "b" TEXT)'),
    call("alter_table", "order", add_column={"c": "INT", "d": "TEXT"}, drop_column="b", rename_column={"a": "id"}, set={"retention": "3 days"},
         sql="""ALTER TABLE "order" ADD COLUMN "c" INT, ADD COLUMN "d" TEXT, DROP COLUMN "b", RENAME COLUMN "a" TO "id", SET (retention = '3 days')"""),
    call("alter_table", "order", alter_type={"c": "BIGINT"}, sql='ALTER TABLE "order" ALTER COLUMN "c" TYPE BIGINT'),
    call("alter_table", "order", set_default={"d": "'it''s'", "c": "1 + 2"}, set_not_null="id", add_constraint={"c_up": "CHECK (c >= 0)"},
         sql="""ALTER TABLE "order" ALTER COLUMN "d" SET DEFAULT 'it''s', ALTER COLUMN "c" SET DEFAULT 1 + 2, ALTER COLUMN "id" SET NOT NULL, ADD CONSTRAINT "c_up" CHECK (c >= 0)"""),
    call("alter_table", "order", rename_constraint={"c_up": "c_ok"}, sql='ALTER TABLE "order" RENAME CONSTRAINT "c_up" TO "c_ok"'),
    call("alter_table", "order", validate_constraint="c_ok", sql='ALTER TABLE "order" VALIDATE CONSTRAINT "c_ok"'),
    call("alter_table", "order", drop_default=["c", "d"], drop_not_null="id", drop_constraint="c_ok",
         sql='ALTER TABLE "order" ALTER COLUMN "c" DROP DEFAULT, ALTER COLUMN "d" DROP DEFAULT, ALTER COLUMN "id" DROP NOT NULL, DROP CONSTRAINT "c_ok"'),
    call("alter_table", "order", move_column={"d": "first"}, sql='ALTER TABLE "order" ALTER COLUMN "d" FIRST'),
    call("alter_table", "order", move_column={"d": "after c"}, sql='ALTER TABLE "order" ALTER COLUMN "d" AFTER "c"'),
    call("alter_table", "order", move_column={"d": "last"}, sql=Refused("`first`")),
    call("alter_table", "order", move_column={"d": "first", "c": "first"}, sql=Refused("one column a call")),
    call("alter_table", "order", set_tags={"pii": None, "team": "x"}, sql="""ALTER TABLE "order" SET TAGS ('pii', 'team' = 'x')"""),
    call("alter_table", "order", unset_tag=["pii", "team"], sql='ALTER TABLE "order" UNSET TAG "pii", "team"'),
    call("alter_table", "order", reset="retention", sql='ALTER TABLE "order" RESET (retention)'),
    call("alter_table", "order", set={"synonyms": ["buys", "sales"]}, sql="""ALTER TABLE "order" SET (synonyms = ['buys', 'sales'])"""),
    call("alter_table", "order", rename_to="orders", if_exists=True, sql='ALTER TABLE IF EXISTS "order" RENAME TO "orders"'),
    call("alter_table", "orders", sql=Refused("at least one of")),
    call("alter_table", "orders", set_schema="sales", sql='ALTER TABLE "orders" SET SCHEMA "sales"', live=False),  # (sales has an orders)
    call("alter_table", "orders", rename_to="x", set_tags={"a": "b"}, sql=Refused("give one of")),
    call("comment_on", "table", "orders", "it's [here] {id}", sql="""COMMENT ON table "orders" IS 'it''s [here] {id}'"""),
    call("comment_on", "column", "orders.c", None, sql='COMMENT ON column "orders"."c" IS NULL'),
    call("comment_on", "column", "sales.Orders.Region [x]", "Where it went", sql="""COMMENT ON column "sales"."orders"."Region [x]" IS 'Where it went'"""),
    call("comment_on", "table; DROP TABLE orders", "x", "y", sql=Refused("a word of SQL's")),
    call("clone_table", "copy", "orders", shallow=True, sql='CREATE TABLE "copy" SHALLOW CLONE "orders"'),
    call("truncate_table", "copy", sql='TRUNCATE TABLE "copy"'),
    call("restore_table", "orders", version=3, live=False, sql='RESTORE TABLE "orders" TO VERSION AS OF 3'),  # (a version the story doesn't know)
    call("restore_table", "orders", timestamp="2026-01-02", live=False, sql="""RESTORE TABLE "orders" TO TIMESTAMP AS OF '2026-01-02'"""),
    call("restore_table", "orders", version=3.9, sql=Refused("whole number")),
    call("truncate_table", "orders", where="n = 1", sql=Refused("where")),  # (a DELETE's word: dropped, it would empty the table)
    call("restore_table", "orders", sql=Refused("at least one of")),
    call("drop_table", "copy", if_exists=True, cascade=True, sql='DROP TABLE IF EXISTS "copy" CASCADE'),
    call("undrop_table", "copy", sql='UNDROP TABLE "copy"'),
    call("copy_into", "copy", "FOLDER/in.csv", format="csv", header=True, sql="""COPY INTO "copy" FROM 'FOLDER/in.csv' (format 'csv', header TRUE)"""),
    call("create_table", "bare", {"id": "BIGINT", "c": "INT", "d": "TEXT"}, publish=["delta", "iceberg"],
         sql="""CREATE TABLE "bare" ("id" BIGINT, "c" INT, "d" TEXT) WITH (publish = 'delta, iceberg')"""),
    call("copy_into", "bare", "FOLDER/bare.csv", header=False, sql="""COPY INTO "bare" FROM 'FOLDER/bare.csv' (header FALSE)"""),
    call("create_table", "gone", {"id": "BIGINT"}, sql='CREATE TABLE "gone" ("id" BIGINT)'),
    call("create_table", "gone2", {"id": "BIGINT"}, sql='CREATE TABLE "gone2" ("id" BIGINT)'),
    call("drop_table", ["gone", "gone2"], purge=True, sql='DROP TABLE "gone", "gone2" PURGE'),
    call("analyze", "copy", sql='ANALYZE "copy"'),
    call("analyze", sql="ANALYZE"),
    call("checkpoint", sql="CHECKPOINT"),
    call("describe_table", "copy", sql='DESCRIBE "copy"'),
    call("show_create_table", "copy", sql='SHOW CREATE TABLE "copy"'),
    # (the story's own view, materialized view and task are made in SQL first: MADE)
    call("alter_view", "v", set={"label": "V"}, sql="""ALTER VIEW "v" SET (label = 'V')"""),
    call("drop_view", "v", if_exists=True, sql='DROP VIEW IF EXISTS "v"'),
    call("refresh_materialized_view", "m", sql='REFRESH MATERIALIZED VIEW "m"'),
    call("alter_materialized_view", "m", suspend=True, sql='ALTER MATERIALIZED VIEW "m" SUSPEND'),
    call("alter_materialized_view", "m", resume=True, sql='ALTER MATERIALIZED VIEW "m" RESUME'),
    call("drop_materialized_view", "m", cascade=True, sql='DROP MATERIALIZED VIEW "m" CASCADE'),
    call("alter_task", "nightly", suspend=True, sql='ALTER TASK "nightly" SUSPEND'),
    call("alter_task", "nightly", set={"label": "Nightly"}, sql="""ALTER TASK "nightly" SET (label = 'Nightly')"""),
    call("drop_task", "nightly", sql='DROP TASK "nightly"'),
    call("drop_function", "f", sql='DROP FUNCTION "f"'),
    call("drop_procedure", "p", if_exists=True, sql='DROP PROCEDURE IF EXISTS "p"'),
    call("create_user", "ana@acme.com", password="it's long", sql="""CREATE USER "ana@acme.com" PASSWORD 'it''s long'"""),
    call("alter_user", "ana@acme.com", superuser=True, sql='ALTER USER "ana@acme.com" SUPERUSER'),
    call("alter_user", "ana@acme.com", superuser=False, password="another one", sql="""ALTER USER "ana@acme.com" PASSWORD 'another one' NOSUPERUSER"""),
    call("create_role", "analyst", if_not_exists=True, sql='CREATE ROLE IF NOT EXISTS "analyst"'),
    call("alter_role", "analyst", max_queries=3, statement_timeout="5 minutes", max_rows=10, max_memory="2 GB", measure_checks="notice", read_only=True, writes_to_branch="1 day",
         sql="""ALTER ROLE "analyst" MAX_QUERIES 3 STATEMENT_TIMEOUT '5 minutes' MAX_ROWS 10 MAX_MEMORY '2 GB' MEASURE_CHECKS notice READ ONLY WRITES TO BRANCH EXPIRING '1 day'"""),
    call("alter_role", "analyst", max_rows=0, read_only=False, writes_to_branch=False, sql='ALTER ROLE "analyst" MAX_ROWS 0 READ WRITE NO WRITES TO BRANCH'),
    call("create_role", "guest", max_rows=100, sql='CREATE ROLE "guest" MAX_ROWS 100'),
    call("alter_user", "ana@acme.com", max_rows=1000, sql='ALTER USER "ana@acme.com" MAX_ROWS 1000'),
    call("grant_role", "analyst", to="ana@acme.com", sql='GRANT "analyst" TO "ana@acme.com"'),
    call("grant", "select", on="orders", to=["analyst", "public"], sql='GRANT select ON "orders" TO "analyst", PUBLIC'),
    call("grant", ["select", "insert"], on="schema sales", to="analyst", sql='GRANT select, insert ON SCHEMA "sales" TO "analyst"'),
    call("grant", "select", on="sales.orders", to="ana@acme.com", columns=["id", "n"], where="n > 1",
         sql='GRANT select ("id", "n") ON "sales"."orders" TO "ana@acme.com" WHERE n > 1'),
    call("revoke", "select", on="orders", from_="analyst", sql='REVOKE select ON "orders" FROM "analyst"'),
    call("revoke_role", "analyst", from_="ana@acme.com", sql='REVOKE "analyst" FROM "ana@acme.com"'),
    call("create_token", "laptop", "ana@acme.com", expires_in="90 days", sql="""CREATE TOKEN "laptop" FOR "ana@acme.com" EXPIRES IN '90 days'"""),
    call("drop_token", "laptop", "ana@acme.com", sql='DROP TOKEN "laptop" FOR "ana@acme.com"'),
    call("drop_user", "ana@acme.com", sql='DROP USER "ana@acme.com"'),
    call("create_secret", "shop", "s3", key_id="k", secret="it's", region="eu-west-1", scope="s3://shop",
         sql="""CREATE SECRET "shop" (TYPE s3, key_id 'k', secret 'it''s', region 'eu-west-1', scope 's3://shop')"""),
    call("create_secret", "shop", "s3", replace=True, key_id="k", secret="s", sql="""CREATE OR REPLACE SECRET "shop" (TYPE s3, key_id 'k', secret 's')"""),
    call("drop_secret", "shop", sql='DROP SECRET "shop"'),
    call("undrop_secret", "shop", sql='UNDROP SECRET "shop"'),
    call("grant", "usage", on="secret shop", to="analyst", sql='GRANT usage ON SECRET "shop" TO "analyst"'),
    call("create_connection", "incoming", "s3", url="s3://shop/in", sql="""CREATE CONNECTION "incoming" TYPE s3 WITH (url = 's3://shop/in')"""),
    call("create_connection", "incoming", "s3", if_not_exists=True, url="s3://shop/in", sql="""CREATE CONNECTION IF NOT EXISTS "incoming" TYPE s3 WITH (url = 's3://shop/in')"""),
    call("alter_connection", "incoming", set={"url": "s3://shop/2"}, sql="""ALTER CONNECTION "incoming" SET (url = 's3://shop/2')"""),
    call("grant", "read", on="connection incoming", to="analyst", sql='GRANT read ON CONNECTION "incoming" TO "analyst"'),
    call("drop_connection", "incoming", sql='DROP CONNECTION "incoming"'),
    call("create_share", "acme", comment="for Acme", sql="""CREATE SHARE "acme" COMMENT 'for Acme'"""),
    call("alter_share", "acme", add_table="orders", sql='ALTER SHARE "acme" ADD TABLE "orders"'),
    call("alter_share", "acme", add_table="orders", partition={"region": "EU"}, shared_as="sales.eu", with_history=True, live=False,  # (a table with partition_by)
         sql="""ALTER SHARE "acme" ADD TABLE "orders" PARTITION ("region" = 'EU') AS "sales"."eu" WITH HISTORY"""),
    call("create_recipient", "them", expires_in="90 days", sql="""CREATE RECIPIENT "them" EXPIRES IN '90 days'"""),
    call("alter_recipient", "them", rotate_token=True, expires_in="3 days", sql="""ALTER RECIPIENT "them" ROTATE TOKEN EXPIRES IN '3 days'"""),
    call("grant", "select", on="share acme", to="recipient them", sql='GRANT select ON SHARE "acme" TO RECIPIENT "them"'),
    call("alter_share", "acme", remove_table="orders", sql='ALTER SHARE "acme" REMOVE TABLE "orders"'),
    call("drop_recipient", "them", sql='DROP RECIPIENT "them"'),
    call("drop_share", "acme", sql='DROP SHARE "acme"'),
    call("drop_role", "analyst", sql='DROP ROLE "analyst"'),
    call("attach", "FOLDER/other", "other", type="delta", sql="""ATTACH 'FOLDER/other' AS "other" (type 'delta')"""),
    call("detach", "other", if_exists=True, sql='DETACH IF EXISTS "other"'),
    call("backup_database", "FOLDER/backup", retention_days=7, sql="BACKUP DATABASE TO 'FOLDER/backup' WITH (retention_days = 7)"),
    call("create_database", "dev", clone="lake", sql='CREATE DATABASE "dev" CLONE "lake"'),
    call("drop_database", "dev", purge=True, sql='DROP DATABASE "dev" PURGE'),
    call("undrop_database", "dev", live=False, sql='UNDROP DATABASE "dev"'),  # (it was purged)
    call("drop_schema", "sales", cascade=True, sql='DROP SCHEMA "sales" CASCADE'),
    call("undrop_schema", "sales", sql='UNDROP SCHEMA "sales"'),
    *[call(f"show_{what}", sql=f"SHOW {what.upper().replace('_', ' ')}")
      for what in ("tables", "views", "materialized_views", "schemas", "databases", "functions", "procedures", "tasks", "users", "roles", "grants", "secrets", "connections", "shares")],
]

MADE = ["INSERT INTO orders (id, c) VALUES (1, 2)", "CREATE VIEW v AS SELECT id FROM orders", "CREATE MATERIALIZED VIEW m AS SELECT count(*) AS n FROM orders",
        "CREATE TASK nightly SCHEDULE '1 day' AS SELECT 1", "CREATE FUNCTION f(x) AS x + 1"]

MERGE = 'MERGE INTO w AS t USING (SELECT * FROM news) AS s ON t."id" = s."id" '
# (Python, JavaScript, the SQL both write, what w holds after it: id, n, s)
WRITES = [
    ('w.update({"n": "DEFAULT", "s": lit("it\'s")}, col("id") == 1)', 'w.update({ n: "DEFAULT", s: lit("it\'s") }, col("id").eq(1))',
     """UPDATE w SET "n" = DEFAULT, "s" = 'it''s' WHERE ("id" = 1)""", [(1, 7, "it's"), (2, 2, "b"), (3, 3, "c")]),
    ('w.update({"n": "n + 1"}, "id = 2", returning=["id", (col("n") * 10).alias("tens")])', 'w.update({ n: "n + 1" }, "id = 2", { returning: ["id", col("n").mul(10).alias("tens")] })',
     'UPDATE w SET "n" = (n + 1) WHERE (id = 2) RETURNING "id", ("n" * 10) AS "tens"', [(1, 7, "it's"), (2, 3, "b"), (3, 3, "c")]),
    ('w.delete("id = 3", returning="*")', 'w.delete("id = 3", { returning: "*" })', "DELETE FROM w WHERE (id = 3) RETURNING *", [(1, 7, "it's"), (2, 3, "b")]),
    ('w.merge(news, on="id").when_matched_do_nothing("s.n > 100").when_matched_update({"n": "DEFAULT"}).when_not_matched_do_nothing("s.id = 9")'
     '.when_not_matched_insert({"id": "s.id", "n": "DEFAULT"}).when_not_matched_by_source_do_nothing("t.id > 50").when_not_matched_by_source_update({"s": lit("gone")}).run()',
     'w.merge(news, "id").whenMatchedDoNothing({ predicate: "s.n > 100" }).whenMatchedUpdate({ n: "DEFAULT" }).whenNotMatchedDoNothing({ predicate: "s.id = 9" })'
     '.whenNotMatchedInsert({ id: "s.id", n: "DEFAULT" }).whenNotMatchedBySourceDoNothing({ predicate: "t.id > 50" }).whenNotMatchedBySourceUpdate({ s: lit("gone") }).run()',
     MERGE + "WHEN MATCHED AND (s.n > 100) THEN DO NOTHING WHEN MATCHED THEN UPDATE SET \"n\" = DEFAULT WHEN NOT MATCHED AND (s.id = 9) THEN DO NOTHING "
     "WHEN NOT MATCHED THEN INSERT (\"id\", \"n\") VALUES ((s.id), DEFAULT) WHEN NOT MATCHED BY SOURCE AND (t.id > 50) THEN DO NOTHING "
     "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET \"s\" = 'gone'", [(1, 7, "gone"), (2, 7, "b"), (4, 7, None)]),
]

JS = """
import { readFileSync } from "node:fs";
const { Pondra } = await import(process.argv[1]);
const db = new Pondra("http://127.0.0.1:1");
let said;
db.sql = (text) => { said = text; return []; };
const out = [];
for (const [name, args] of JSON.parse(readFileSync(0, "utf8"))) {
  try { await db[name](...args); out.push([said, null]); } catch (e) { out.push([null, e.message]); }
}
const { col, lit } = await import(new URL("./frame.js", process.argv[1]));
for (const given of [{ ifNotExists: true }, { if_not_exists: true }]) {
  await db.view("v", db.table("w"), given);
  if (!said.startsWith("CREATE VIEW IF NOT EXISTS v AS ")) throw new Error(`view(${JSON.stringify(given)}): ${said}`);
}
const w = db.table("w"), news = db.table("news");
for (const write of JSON.parse(process.argv[2])) {
  try { await new Function("w", "news", "col", "lit", `return ${write}`)(w, news, col, lit); out.push([said, null]); } catch (e) { out.push([null, e.message]); }
}
console.log(JSON.stringify(out));
"""


def wrong(meant, sql, error):
    """What is wrong with what a client wrote, or None."""
    if isinstance(meant, Refused):
        return None if error and meant.words in error else f"meant to be refused ({meant.words}), it is {error or sql!r}"
    return None if sql == meant else f"{error or sql}\n     meant: {meant}"


def in_python(name, args, options):
    import pondra
    db, said = object.__new__(pondra.Pondra), []
    db._temp = {}
    db.sql = db._run = said.append
    try:
        getattr(db, name)(*args, **options)
        return said[0], None
    except (TypeError, ValueError) as e:
        return None, str(e)


def in_javascript():
    calls = [[camel(n), [*args, *([{k.rstrip("_"): v for k, v in options.items()}] if options else [])]] for n, args, options, _, _ in CASES]
    module = "file://" + os.path.abspath(os.path.join(HERE, "..", "js", "index.js"))
    done = subprocess.run(["node", "--input-type=module", "-e", JS, module, json.dumps([js for _, js, _, _ in WRITES])], input=json.dumps(calls), capture_output=True, text=True, timeout=60)
    if done.returncode:
        raise SystemExit(f"FAIL node: {done.stderr[-2000:]}")
    return json.loads(done.stdout)


def writes_in_python(db, write):
    """A write of WRITES run: what it answers."""
    from pondra import col, lit
    return eval(write, {"w": db.table("w"), "news": db.table("news"), "col": col, "lit": lit})


def writes_on_a_node(db, report):
    db.create_table("w", {"id": "BIGINT", "n": "INT DEFAULT 7", "s": "TEXT"}, primary_key="id")
    db.sql("INSERT INTO w VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')")
    db.sql("CREATE TABLE news AS SELECT * FROM (VALUES (2, 5), (4, 4), (9, 9)) AS v(id, n)")
    held = lambda: [tuple(r.values()) for r in db.sql("SELECT id, n, s FROM w ORDER BY id").rows()]
    for python, _, sql, after in WRITES:
        writes_in_python(db, python)
        report(f"after {sql}", None if held() == after else f"w holds {held()}, meant {after}")
    db.table("w").write_table("w2")
    db.write_table("w", [{"n": 50, "id": 1}, {"n": 60, "id": 5}], mode="upsert")
    report("an upsert changes the columns it has, and adds the rest", None if held() == [(1, 50, "gone"), (2, 7, "b"), (4, 7, None), (5, 60, None)] else held())


def on_a_node(program, port, report):
    """The story, run: every statement is taken, and none a node lists is without a method or a reason."""
    os.environ["PONDRA_BIN"] = os.path.abspath(program)
    import pondra
    tmp = tempfile.mkdtemp(prefix="pondra-statements-")
    with open(os.path.join(tmp, "in.csv"), "w", encoding="utf-8") as f:
        f.write("id,c,d\n7,8,x\n")
    with open(os.path.join(tmp, "bare.csv"), "w", encoding="utf-8") as f:
        f.write("7,8,x\n9,10,y\n")
    db = pondra.local(os.path.join(tmp, "lake"), port=port)
    try:
        meant = lambda v: v.replace("FOLDER", tmp) if isinstance(v, str) else v
        for name, args, options, sql, live in CASES:
            if name == "alter_view":
                for made in MADE:
                    db.sql(made)
            if not live or isinstance(sql, Refused):
                continue
            try:
                out = getattr(db, name)(*map(meant, args), **{k: meant(v) for k, v in options.items()})
                out.rows() if name.startswith(("show_", "describe_")) else None
                report(f"a node takes {sql}", None)
            except Exception as e:  # noqa: BLE001 (said, and the story goes on)
                report(f"a node takes {sql}", f"{type(e).__name__}: {str(e)[:300]}")
        report("the file's row is loaded, by copy_into", None if db.sql("SELECT id, c, d FROM copy").rows() == [{"id": 7, "c": 8, "d": "x"}] else "it isn't")
        report("both rows of a file with no header, by copy_into(header=False)", None if len(db.sql("SELECT * FROM bare").rows()) == 2 else "they aren't")
        for _ in range(2):
            db.view("once", "SELECT 1 AS a", if_not_exists=True)
        db.view("sums", "SELECT id, sum(c) AS n FROM bare GROUP BY id", materialized=True)
        db.view("sums", "SELECT id, sum(c) + 1 AS n FROM bare GROUP BY id", materialized=True, replace=True)
        db.view("sums", "SELECT 1 AS id", materialized=True, if_not_exists=True)
        report("view(replace=) and view(if_not_exists=)", None if len(db.sql("SELECT id FROM sums").rows()) == 2 else "they aren't as asked")
        writes_on_a_node(db, report)
        found = statement_verbs.check([r["statement"] for r in db.sql("SELECT statement FROM pondra.statements WHERE refused IS NULL").rows()])
        report("every statement has a method, or a reason", "\n     ".join(found) or None)
    finally:
        db.close()
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=os.path.join(HERE, "..", "target", "release", "pondra"))
    ap.add_argument("--port", type=int, default=8860)
    A = ap.parse_args()
    counted = {"ok": 0, "failed": 0}

    def report(what, problem):
        counted["failed" if problem else "ok"] += 1
        if problem:
            print(f"FAIL {what}: {problem}", flush=True)

    report("the files are the spec's", "\n     ".join(statement_verbs.check()) or None)
    untried = {v["py"] for v in statement_verbs.spec()["verbs"]} - {c[0] for c in CASES}
    report("each method is tried here", ", ".join(sorted(untried)) or None)
    in_js = in_javascript()
    for (python, _, sql, _), js in zip(WRITES, in_js[len(CASES):]):
        import pondra
        db, said = object.__new__(pondra.Pondra), []
        db._temp = {}
        db._run = lambda text, *_: said.append(text)
        writes_in_python(db, python)
        report("Python's write", wrong(sql, said[0], None))
        report("JavaScript's write", wrong(sql, *js))
    for (name, args, options, sql, _), js in zip(CASES, in_js):
        report(f"Python's {name}", wrong(sql, *in_python(name, args, options)))
        report(f"JavaScript's {camel(name)}", wrong(sql, *js))
    on_a_node(A.bin, A.port, report)
    print(f"{counted['ok']} of {sum(counted.values())} checks ok", flush=True)
    sys.exit(1 if counted["failed"] else 0)


if __name__ == "__main__":
    main()
