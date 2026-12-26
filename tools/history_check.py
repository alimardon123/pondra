#!/usr/bin/env python3
"""A table's past (ADR-043): UNDROP TABLE, each table's `retention`, `t AT (VERSION => n |
TIMESTAMP => t | OFFSET => -seconds)` against a model of every state the table went through,
RESTORE TABLE and zero-copy CLONE; ALTER TABLE … SWAP WITH (write-audit-publish: two tables alike but
for their rows exchange names in one commit) and the identity sequence a clone shares with its source.
Tables renamed, swapped, dropped and undropped while two nodes append to them: every acked row once.

  history_check.py [--new target/release/pondra] [--work DIR] [--port 9760]

A node whose tiering runs only when asked (`POST /tier`), so rows can be left in the log when a table
is dropped; `--retain-secs 1`, so the log's segments go soon after; `PONDRA_PURGE_ROWS=1`, so
changed rows leave the table's files every round and only `t$deleted` has their old versions. Prints the checks as JSON and
exits 1 if one fails (the lake and the node's log are then kept in --work).
"""
import argparse, datetime, json, os, random, shutil, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from upgrade_check import Node, Failed, cli, stop_all  # (a node started and stopped as a scheduler would)


def history_check(bin, work, port):
    lake = os.path.join(work, "lake")
    n = Node(bin, lake, port, work, "--retain-secs", "1", env={"PONDRA_PURGE_ROWS": "1"}).start()
    q = n.q

    def rows(sql):
        return [tuple(r.values()) for r in q(sql)]

    def refused(sql):
        try:
            q(sql)
            return ""
        except Failed as e:
            return str(e)

    def tier():
        n.post("/tier")

    checks = {}
    # A table of every kind of row: tiered, in the log, changed (old versions in `t$deleted`).
    q("CREATE TABLE t (id BIGINT, v VARCHAR)")
    q("INSERT INTO t SELECT x, 'bulk' FROM generate_series(1, 1000) AS s(x)")
    q("INSERT INTO t VALUES (2001, 'a'), (2002, 'b')")
    tier()
    q("UPDATE t SET v = 'changed' WHERE id <= 10")
    q("DELETE FROM t WHERE id BETWEEN 11 AND 20")
    q("INSERT INTO t VALUES (3001, 'in the log'), (3002, 'in the log')")  # (not tiered when dropped)
    every = "SELECT _row_id, _version, id, v FROM t ORDER BY id"
    before = rows(every)
    q("DROP TABLE t")
    gone = refused("SELECT count(*) FROM t")
    listed = rows("SELECT name, rows_in_files FROM pondra.dropped")
    # The log moves on and its segments go: the dropped table's rows must not have stayed there.
    q("CREATE TABLE other (a BIGINT)")
    for i in range(3):
        q(f"INSERT INTO other VALUES ({i})")
        tier()
        time.sleep(11)  # (retention runs at most every 10 s)
    tier()
    q("UNDROP TABLE t")
    after = rows(every)
    checks["DROP TABLE, then UNDROP TABLE: every row as it was (ids, versions, changes), those in the log when dropped too, after the log moved on"] = \
        "not found" in gone and [r[0] for r in listed] == ["t"] and listed[0][1] >= 994 and after == before and len(before) == 994 and rows("SELECT name FROM pondra.dropped") == []
    q("INSERT INTO t VALUES (4001, 'after')")
    q("UPDATE t SET v = 'again' WHERE id = 1")
    checks["an undropped table takes writes and changes"] = rows("SELECT count(*), max(id), min(v) FROM t WHERE id IN (1, 4001)") == [(2, 4001, "after")] \
        and rows("SELECT v FROM t WHERE id = 1") == [("again",)]

    # Made again under its name while the first is kept: a table of its own, in a folder of its own.
    q("DROP TABLE t")
    q("CREATE TABLE t (id BIGINT, v VARCHAR)")
    q("INSERT INTO t VALUES (1, 'second')")
    tier()
    empty_then = rows("SELECT count(*) FROM t")
    taken = refused("UNDROP TABLE t")
    q("DROP TABLE t")
    q("UNDROP TABLE t")  # (the newest: the second)
    second = rows("SELECT id, v FROM t")
    q("ALTER TABLE t RENAME TO t_second")
    q("UNDROP TABLE t")
    first = rows("SELECT count(*), max(id) FROM t")
    folders = sorted(os.listdir(os.path.join(lake, "data")))
    checks["a table made under a kept one's name is its own (its own folder); UNDROP takes the newest, refused while the name is taken"] = \
        empty_then == [(1,)] and second == [(1, "second")] and first == [(995, 4001)] and "exists: rename it" in taken \
        and "t" in folders and "t__2" in folders

    # PURGE, retention.
    q("CREATE TABLE p (a BIGINT)")
    q("INSERT INTO p VALUES (1)")
    q("DROP TABLE p PURGE")
    purged = refused("UNDROP TABLE p")
    q("CREATE TABLE z (a BIGINT) WITH (retention = '0 seconds')")
    q("DROP TABLE z")
    q("CREATE TABLE d (a BIGINT)")
    q("DROP TABLE d")
    q("CREATE TABLE r (a BIGINT) WITH (retention = '7 days')")
    q("ALTER TABLE r SET (retention = '2 seconds')")
    q("INSERT INTO r VALUES (1)")
    q("DROP TABLE r")
    kept = rows("SELECT name, date_part('epoch', kept_until) - date_part('epoch', dropped_at) FROM pondra.dropped ORDER BY name")
    time.sleep(11)
    tier()
    let_go = refused("UNDROP TABLE r")
    bad = refused("CREATE TABLE b (a BIGINT) WITH (retention = 'soon')")
    checks["DROP … PURGE and retention = '0 seconds' keep nothing; a table's retention is how long it's kept (7 days unless set; ALTER TABLE … SET too), then it goes; a bad one refused"] = \
        "no dropped table p" in purged and kept == [("d", 7 * 86400.0), ("r", 2.0)] and "no dropped table r" in let_go and "retention" in bad

    # A deleted file: listed in pondra.dropped with the statement that brings it back, and back with it (its newest version).
    v = n.call("PUT", "/files/notes/it's.txt", b"one")["version"]
    n.call("PUT", "/files/notes/it's.txt", b"second", headers={"If-Match": v})
    files_listed = "SELECT name, undrop FROM pondra.dropped WHERE kind = 'file'"
    none_yet = rows(files_listed)  # (asked again below: a file's deletion commits nothing, so no answer may be kept for it)
    n.call("DELETE", "/files/notes/it's.txt")
    listed_file = rows("SELECT name, kind, dropped_by IS NOT NULL, dropped_at <= now(), coalesce(rows_in_files, -1), bytes_in_files, undrop FROM pondra.dropped WHERE kind = 'file'")
    listed_again = rows(files_listed)
    listed_table = rows("SELECT name, kind, undrop FROM pondra.dropped WHERE kind = 'table' AND name = 'd'")
    q(listed_file[0][6] if listed_file else "SELECT 1")  # (the statement as listed)
    gone_again = rows(files_listed)
    back = n.get("/files/notes/it's.txt")
    file_there, file_none = refused("UNDROP FILE 'notes/it''s.txt'"), refused("UNDROP FILE 'never.txt'")
    foreign = [refused(s) for s in ["SHOW TABLES DROPPED", "UNDROP TABLE WITH ID '6f1e2c'", "UNDROP VOLUME main.raw.landing", "UNDROP SEQUENCE ids"]]
    checks["a deleted file: in pondra.dropped (kind file, who, when, its newest version's bytes, its UNDROP), back with UNDROP FILE, each answer as of its asking; refused by name: it is there, none kept, other databases' forms, a kind not kept yet"] = \
        listed_file == [("notes/it's.txt", "file", True, True, -1, 6, "UNDROP FILE 'notes/it''s.txt'")] and listed_table == [("d", "table", "UNDROP TABLE d")] \
        and none_yet == [] and listed_again == [("notes/it's.txt", "UNDROP FILE 'notes/it''s.txt'")] and gone_again == [] \
        and back == b"second" and "is there" in file_there and "no deleted file never.txt" in file_none and "pondra.dropped" in foreign[0] \
        and "Databricks'" in foreign[1] and "UNDROP FILE" in foreign[2] and "not supported yet" in foreign[3]

    # A keyed table, and one published for other engines.
    q("CREATE TABLE k (id BIGINT PRIMARY KEY, v VARCHAR) WITH (publish = 'delta')")
    q("INSERT INTO k VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    tier()
    q("INSERT OR REPLACE INTO k VALUES (2, 'B')")  # (an upsert: a plain INSERT of key 2 is refused, 23505)
    q("DELETE FROM k WHERE id = 3")
    keyed = rows("SELECT id, v FROM k ORDER BY id")
    q("DROP TABLE k")
    log_gone = not os.path.exists(os.path.join(lake, "data", "k", "_delta_log", "00000000000000000000.json"))
    q("UNDROP TABLE k")
    delta = None
    try:
        import deltalake, pyarrow as pa
        t = deltalake.DeltaTable(os.path.join(lake, "data", "k"))  # (its QueryBuilder applies deletion vectors)
        delta = pa.table(deltalake.QueryBuilder().register("k", t).execute("SELECT id, v FROM k ORDER BY id").read_all()).to_pylist()
    except ImportError:
        delta = "skipped: no deltalake"
    checks["a keyed table published as Delta: dropped (its Delta log too) and undropped (other engines read it again)"] = \
        keyed == [(1, "a"), (2, "B")] and rows("SELECT id, v FROM k ORDER BY id") == keyed and log_gone \
        and delta in ([{"id": 1, "v": "a"}, {"id": 2, "v": "B"}], "skipped: no deltalake")

    # Every definition is kept when dropped, and the statement pondra.dropped gives brings it back as it was (undrop.rs):
    # each kind dropped and undropped 20 times, its comment with it; the newest first; refused while the name is taken.
    q("CREATE TABLE base (a BIGINT)")
    made = [
        ("view", "dv", "CREATE VIEW dv AS SELECT a FROM base"),
        ("external table", "dx", "CREATE EXTERNAL TABLE dx STORED AS CSV LOCATION '" + os.path.join(work, "dx.csv") + "'"),
        ("function", "df", "CREATE FUNCTION df(x BIGINT) RETURNS BIGINT AS 'x + 1'"),
        ("macro", "dm", "CREATE MACRO dm(x) AS x * 2"),
        ("type", "dty", "CREATE TYPE dty AS ENUM ('a', 'b')"),
        ("task", "dtask", "CREATE TASK dtask SCHEDULE '1 day' AS SELECT 1"),
        ("secret", "dsec", "CREATE SECRET dsec (TYPE s3, KEY_ID 'k', SECRET 's')"),
        ("connection", "dconn", "CREATE CONNECTION dconn TYPE s3 WITH (url = 's3://bucket/incoming')"),
    ]
    with open(os.path.join(work, "dx.csv"), "w") as f:
        f.write("a\n1\n")
    drops = {"view": "DROP VIEW", "external table": "DROP TABLE", "function": "DROP FUNCTION", "macro": "DROP MACRO", "type": "DROP TYPE",
             "task": "DROP TASK", "secret": "DROP SECRET", "connection": "DROP CONNECTION"}
    shown = lambda name: rows(f"SELECT kind, name, comment, definition FROM pondra.objects WHERE name = '{name}'")
    me = rows("SELECT current_user")[0][0]
    came_back = {}
    for kind, name, sql in made:
        q(sql)
        if kind == "view":
            q("COMMENT ON VIEW dv IS 'kept with it'")
        was = shown(name)
        ok = bool(was)
        for _ in range(20):
            q(f"{drops[kind]} {name}")
            listed = rows(f"SELECT kind, undrop, dropped_by FROM pondra.dropped WHERE name = '{name}'")
            ok = ok and shown(name) == [] and listed == [(kind, f"UNDROP {kind.upper()} {name}", me)]
            q(listed[0][1] if listed else f"UNDROP {kind.upper()} {name}")
            ok = ok and shown(name) == was
        came_back[kind] = ok
    q("DROP VIEW dv")
    q("CREATE VIEW dv AS SELECT 2 AS two")
    taken = refused("UNDROP VIEW dv")
    q("DROP VIEW dv")
    q("UNDROP VIEW dv")
    newest = rows("SELECT * FROM dv")
    q("ALTER VIEW dv RENAME TO dv_newer")
    q("UNDROP VIEW dv")
    older = shown("dv")
    q("DROP TABLE dx")
    q("UNDROP TABLE dx")  # (DROP TABLE drops an external table too, and UNDROP TABLE brings it back)
    checks["each kind of definition (view, external table, function, macro, type, task, secret, connection) is kept when dropped and comes back as it was, 20 times; pondra.dropped says how"] = \
        all(came_back.values()) and len(came_back) == 8 and rows("SELECT count(*) FROM pondra.dropped WHERE kind <> 'table'") == [(0,)]
    checks["UNDROP of a definition takes the newest, refused while the name is taken; renamed away, the older comes back with its comment"] = \
        "dv exists" in taken and newest == [(2,)] and older and older[0][2] == "kept with it" and shown("dx") != []
    print(f"(definitions kept and undropped: {came_back})", file=sys.stderr)

    # A schema dropped with CASCADE is kept with its tables, views and macros in one record; UNDROP SCHEMA brings them all back.
    q("CREATE SCHEMA sales")
    q("CREATE TABLE sales.orders (id BIGINT, v VARCHAR)")
    q("INSERT INTO sales.orders SELECT x, 'o' FROM generate_series(1, 100) AS s(x)")
    tier()
    q("INSERT INTO sales.orders VALUES (101, 'log'), (102, 'log')")  # (left in the log)
    q("CREATE VIEW sales.big AS SELECT * FROM sales.orders WHERE id > 50")
    q("CREATE MACRO sales.twice(x) AS x * 2")
    q("CREATE MATERIALIZED VIEW sales.per_v AS SELECT v, count(*) AS n FROM sales.orders GROUP BY v")
    before = rows("SELECT count(*), max(id) FROM sales.orders")
    big = rows("SELECT count(*) FROM sales.big")
    per_v = rows("SELECT v, n FROM sales.per_v ORDER BY v")
    q("DROP SCHEMA sales CASCADE")
    gone = refused("SELECT count(*) FROM sales.orders")
    early = refused("UNDROP TABLE sales.orders")
    listed = rows("SELECT kind, undrop FROM pondra.dropped WHERE name = 'sales'")
    q(listed[0][1] if listed else "UNDROP SCHEMA sales")
    after = rows("SELECT count(*), max(id) FROM sales.orders")
    big_after = rows("SELECT count(*) FROM sales.big")
    twice = rows("SELECT sales.twice(21)")
    per_v_after = rows("SELECT v, n FROM sales.per_v ORDER BY v")  # (made again from its query once its table is back)
    checks["DROP SCHEMA … CASCADE keeps the schema with its tables, views, materialized views and macros; UNDROP SCHEMA brings "
           "them all back (rows in the log too), and UNDROP TABLE waits for its schema"] = \
        bool(gone) and bool(early) and listed == [("schema", "UNDROP SCHEMA sales")] and after == before == [(102, 102)] \
        and big_after == big == [(52,)] and twice == [(42,)] and per_v_after == per_v == [("log", 2), ("o", 100)]
    q("DROP SCHEMA sales CASCADE")
    q("CREATE SCHEMA sales")
    taken = refused("UNDROP SCHEMA sales")  # (the schema is there: refused)
    q("DROP SCHEMA sales")
    q("UNDROP SCHEMA sales")  # (the newest record: the empty schema)
    newest = rows("SELECT count(*) FROM pondra.dropped WHERE name = 'sales'")  # (the older one, with the tables, is still kept)
    checks["UNDROP SCHEMA is refused while the schema is there, and brings back the newest"] = "exists" in taken and newest == [(1,)]

    # A materialized view dropped is kept as the statement that makes it again: UNDROP runs it, so its rows are worked out
    # from clicks as they are then (rows written while it was dropped count), with its comment.
    q("CREATE TABLE clicks (page VARCHAR, n BIGINT)")
    q("INSERT INTO clicks VALUES ('a', 1), ('a', 2), ('b', 5)")
    q("CREATE MATERIALIZED VIEW per_page AS SELECT page, sum(n) AS total, count(*) AS hits FROM clicks GROUP BY page")
    q("COMMENT ON MATERIALIZED VIEW per_page IS 'by page'")
    before = rows("SELECT page, total, hits FROM per_page ORDER BY page")
    q("DROP MATERIALIZED VIEW per_page")
    gone = refused("SELECT * FROM per_page")
    listed = rows("SELECT kind, undrop FROM pondra.dropped WHERE name = 'per_page'")
    q("INSERT INTO clicks VALUES ('b', 10), ('c', 1)")
    tier()
    q(listed[0][1] if listed else "UNDROP MATERIALIZED VIEW per_page")
    after = rows("SELECT page, total, hits FROM per_page ORDER BY page")
    q("INSERT INTO clicks VALUES ('a', 100)")
    kept_current = rows("SELECT total FROM per_page WHERE page = 'a'")
    comment = rows("SELECT comment FROM pondra.objects WHERE name = 'per_page'")
    checks["DROP MATERIALIZED VIEW keeps it; UNDROP makes it again from its query (rows written while it was dropped counted), "
           "with its comment, and it follows new writes"] = \
        before == [("a", 3, 2), ("b", 5, 1)] and bool(gone) and listed == [("materialized view", "UNDROP MATERIALIZED VIEW per_page")] \
        and after == [("a", 3, 2), ("b", 15, 2), ("c", 1, 1)] and kept_current == [(103,)] and comment == [("by page",)]
    print(f"(materialized view undropped: before {before}, after {after}, then {kept_current})", file=sys.stderr)

    # AT: every state the table was in, by its commit and by its time, against what it was then.
    q("CREATE TABLE h (id BIGINT, v VARCHAR)")
    states = []

    def snap():
        time.sleep(0.05)
        states.append((n.get("/stats")["hwm"], datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")[:23], rows("SELECT id, v FROM h ORDER BY id")))
        time.sleep(0.05)

    snap()
    for step in ["INSERT INTO h SELECT x, 'v0' FROM generate_series(1, 300) AS s(x)",
                 "INSERT INTO h VALUES (1001, 'log'), (1002, 'log')", "UPDATE h SET v = 'u1' WHERE id % 10 = 0", "tier",
                 "DELETE FROM h WHERE id % 7 = 0", "UPDATE h SET v = 'u2' WHERE id % 10 = 0", "INSERT INTO h VALUES (1003, 'log')", "tier",
                 "MERGE INTO h USING (SELECT 5 AS id, 'm' AS v UNION ALL SELECT 2000, 'new') s ON h.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)",
                 "tier", "TRUNCATE h", "INSERT INTO h VALUES (1, 'after')"]:
        tier() if step == "tier" else q(step)
        snap()
    tier()
    by_version = [rows(f"SELECT id, v FROM h AT (VERSION => {v}) ORDER BY id") == r for v, _, r in states]
    by_time = [rows(f"SELECT id, v FROM h AT (TIMESTAMP => '{t}') ORDER BY id") == r for _, t, r in states]
    checks["AT (VERSION => n) and AT (TIMESTAMP => t): the table as it was after each write (bulk INSERT, VALUES, UPDATE twice, DELETE, MERGE, TRUNCATE), tiered and purged"] = \
        all(by_version) and all(by_time) and len(states) == 13
    v3, t3, r3 = states[3]
    sys_rows = q(f"SELECT *, _row_id, _version FROM h AT (VERSION => {v3}) WHERE id IN (10, 11) ORDER BY id")
    now_ids = {r["_row_id"] for r in q("SELECT _row_id FROM h")}
    joined = rows(f"SELECT count(*) FROM h AT (VERSION => {v3}) AS o JOIN h AT (VERSION => {states[1][0]}) AS b USING (id) WHERE o.v <> b.v")
    copied = [q(f"CREATE TABLE h3 AS SELECT * FROM h AT (VERSION => {v3})"), rows("SELECT id, v FROM h3 ORDER BY id")][1]
    q(f"CREATE VIEW h_then AS SELECT id, v FROM h AT (VERSION => {v3})")
    bound = n.call("POST", "/sql", {"sql": "SELECT count(*) FROM h AT (VERSION => $v)", "params": {"v": v3}}, headers={"content-type": "application/json"})
    recent = rows("SELECT count(*) FROM h AT (OFFSET => -0.001)")
    checks["AT with system columns, joined with itself, in CREATE TABLE … AS, a view and a parameter; OFFSET seconds back"] = \
        [list(r) for r in (tuple(x.values()) for x in sys_rows)][0][:3] == [10, "u1", sys_rows[0]["_row_id"]] and list(sys_rows[0]) == ["id", "v", "_row_id", "_version"] \
        and sys_rows[0]["_row_id"] not in now_ids and joined == [(30,)] and copied == r3 and rows("SELECT * FROM h_then ORDER BY id") == r3 \
        and bound == [{"count(*)": len(r3)}] and recent == [(1,)]
    keyed = refused("SELECT * FROM k AT (VERSION => 1)")
    q("CREATE TABLE short (a BIGINT) WITH (retention = '1 seconds')")
    q("INSERT INTO short VALUES (1)")
    first = n.get("/stats")["hwm"]
    q("UPDATE short SET a = 2")
    tier()
    time.sleep(2.5)
    q("INSERT INTO short VALUES (3)")
    tier()
    time.sleep(1.5)
    q("INSERT INTO short VALUES (4)")
    tier()
    gone = refused(f"SELECT * FROM short AT (VERSION => {first})")
    checks["AT refused by name: a keyed table, a time before the table's retention kept"] = "keyed table" in keyed and "its past is kept from version" in gone

    # AT (OFFSET => -n) is n seconds before now, so it moves: the same text asked again gives the new answer.
    q("CREATE TABLE off (a BIGINT)")
    q("INSERT INTO off VALUES (1)")
    time.sleep(1.5)
    q("UPDATE off SET a = 2")
    time.sleep(1.2)
    moved_first = rows("SELECT a FROM off AT (OFFSET => -1)")
    q("UPDATE off SET a = 3")
    time.sleep(1.2)
    moved_second = rows("SELECT a FROM off AT (OFFSET => -1)")
    checks["AT (OFFSET => -n) asked twice with a change between: the second answer shows the change (never a remembered answer)"] = moved_first == [(2,)] and moved_second == [(3,)]
    # Asked again with no commit in between, a second later: a remembered answer from the first ask would
    # still say 1, the value a second before the change, so this is the case that catches one.
    q("CREATE TABLE off2 (a BIGINT)")
    q("INSERT INTO off2 VALUES (1)")
    time.sleep(1.5)
    q("UPDATE off2 SET a = 2")
    early = rows("SELECT a FROM off2 AT (OFFSET => -1)")
    time.sleep(1.2)
    late = rows("SELECT a FROM off2 AT (OFFSET => -1)")
    checks["AT (OFFSET => -n) asked again with no change in between, a second later: the answer moves with the time"] = early == [(1,)] and late == [(2,)]

    # AT before a table was made: refused by name, by its time (OFFSET) and by its version, as before its kept past.
    q("CREATE TABLE young (a BIGINT)")
    q("INSERT INTO young VALUES (1)")
    then_time = refused("SELECT * FROM young AT (OFFSET => -3600)")
    then_version = refused("SELECT * FROM young AT (VERSION => 1)")
    checks["AT before the table was made: refused by name (OFFSET, VERSION)"] = "was made at version" in then_time and "was made at version" in then_version

    # RESTORE: the table as it was, by one change (ids of rows changed since kept, unchanged rows untouched).
    q("CREATE TABLE rs (id BIGINT, v VARCHAR)")
    q("INSERT INTO rs SELECT x, 'v' FROM generate_series(1, 5) AS s(x)")
    v1, every = n.get("/stats")["hwm"], "SELECT _row_id, _version, id, v FROM rs ORDER BY id"
    was = rows(every)
    q("UPDATE rs SET v = 'u' WHERE id = 1")
    q("DELETE FROM rs WHERE id = 2")
    q("INSERT INTO rs VALUES (6, 'new')")
    tier()
    time.sleep(0.05)
    then = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")[:23]
    before_restore = rows("SELECT id, v FROM rs ORDER BY id")
    time.sleep(0.05)
    q(f"RESTORE TABLE rs TO VERSION AS OF {v1}")
    back = rows(every)
    q(f"RESTORE TABLE rs TO TIMESTAMP AS OF '{then}'")
    undone = rows("SELECT id, v FROM rs ORDER BY id")
    checks["RESTORE TABLE … TO VERSION AS OF and TIMESTAMP AS OF: the rows as they were; a changed row keeps its _row_id, unchanged ones aren't rewritten; a RESTORE undone by another"] = \
        [r[2:] for r in back] == [r[2:] for r in was] and back[0][0] == was[0][0] and back[0][1] > was[0][1] and back[2:] == was[2:] \
        and undone == before_restore == [(1, "u"), (3, "v"), (4, "v"), (5, "v"), (6, "new")]

    # CLONE: the source's files listed where they are, none copied; each table's writes its own.
    q("CREATE TABLE src (id BIGINT, v VARCHAR)")
    for i in range(9):  # (nine small files, each of more rows than go through the log: the next round merges them)
        q(f"INSERT INTO src SELECT x + CASE WHEN x <= 100 THEN {i * 100} ELSE {i * 10_000 + 10_000} END, 'f{i}' FROM generate_series(1, 9000) AS s(x)")
    q("UPDATE src SET v = 'changed' WHERE id % 50 = 0")
    q("INSERT INTO src VALUES (5001, 'in the log')")
    before_clone = n.get("/stats")["hwm"]
    every = "SELECT _row_id, id, v FROM {} ORDER BY id"
    source = rows(every.format("src"))
    q("CREATE TABLE cl CLONE src")
    cloned = rows(every.format("cl"))
    copied = os.path.exists(os.path.join(lake, "data", "cl"))
    files = lambda t: sorted(f for f in os.listdir(os.path.join(lake, "data", t)) if f.endswith(".parquet"))
    src_files = files("src")
    checks["CREATE TABLE c CLONE t: t's rows (ids, changes, those in the log), no file copied"] = \
        cloned == source and len(source) == 81_001 and not copied and len(src_files) >= 9
    q("INSERT INTO cl VALUES (7001, 'clone')")
    q("UPDATE cl SET v = 'clone changed' WHERE id = 1")
    q("DELETE FROM src WHERE id = 2")
    apart = rows("SELECT (SELECT count(*) FROM src) AS a, (SELECT count(*) FROM cl) AS b, (SELECT v FROM src WHERE id = 1) AS c, (SELECT v FROM cl WHERE id = 1) AS d")
    published = refused("ALTER TABLE cl SET (publish = 'delta')")
    past = refused(f"SELECT count(*) FROM cl AT (VERSION => {before_clone - 1})")
    # Both merge their small files, and the replaced ones pass their retention: none the other reads goes.
    for _ in range(2):
        tier()
        time.sleep(11)
    tier()
    still, merged = all(f in files("src") for f in src_files), len(files("src")) > len(src_files)
    q("DROP TABLE src PURGE")
    after = rows("SELECT count(*), count(DISTINCT _row_id), sum(id) FROM cl")
    checks["a clone and its source change apart; their merges and expiry, and the source dropped, take none of the other's files; refused: publishing a clone, its past before the clone"] = \
        apart == [(81_000, 81_002, "f0", "clone changed")] and "is a clone" in published and "its past is kept from version" in past \
        and still and merged and after == [(81_002, 81_002, sum(r[1] for r in source) + 7001)]

    # ALTER TABLE … SWAP WITH (write-audit-publish): two tables alike but for their rows exchange names.
    q("CREATE TABLE ow (id BIGINT, v VARCHAR)")
    q("INSERT INTO ow VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    q("CREATE VIEW ow_count AS SELECT count(*) AS n FROM ow")
    q("COMMENT ON TABLE ow IS 'the orders'")
    q("CREATE TABLE ow_wap CLONE ow")
    q("INSERT INTO ow_wap VALUES (4, 'd')")
    q("UPDATE ow_wap SET v = 'B' WHERE id = 2")
    wap_ids = rows("SELECT id, _row_id FROM ow_wap ORDER BY id")
    q("INSERT INTO ow VALUES (5, 'e')")  # (still in the log when they swap)
    f = Node(bin, lake, port + 1, work, "--retain-secs", "1", env={"PONDRA_PURGE_ROWS": "1"}).start()  # (a follower)

    def on_follower(sql, want):  # (what the follower reads once it has the leader's commits, or after 15 s)
        deadline = time.time() + 15
        while True:
            got = [tuple(r.values()) for r in f.q(sql)]
            if got == want or time.time() > deadline:
                return got
            time.sleep(0.2)

    both = "SELECT 'ow' AS t, id, v, _row_id FROM ow UNION ALL SELECT 'ow_wap', id, v, _row_id FROM ow_wap ORDER BY 1, 2"
    warm = on_follower(both, rows(both)) == rows(both)  # (the follower's log tails kept from before the swap)
    q("ALTER TABLE ow SWAP WITH ow_wap")
    followed_swap = warm and on_follower(both, rows(both)) == rows(both)
    checks["ALTER TABLE … SWAP WITH: each table's rows (ids, changes, those in the log) under the other's name; the view and the comment stay with the name"] = \
        rows("SELECT id, v FROM ow ORDER BY id") == [(1, "a"), (2, "B"), (3, "c"), (4, "d")] \
        and rows("SELECT id FROM ow_wap ORDER BY id") == [(1,), (2,), (3,), (5,)] \
        and rows("SELECT id, _row_id FROM ow ORDER BY id") == wap_ids and rows("SELECT n FROM ow_count") == [(4,)] \
        and "COMMENT ON TABLE ow IS 'the orders'" in q("SHOW CREATE TABLE ow")[0]["definition"]
    checks["…a follower reads each table's rows under its new name, its log tails kept from before"] = followed_swap
    before = (rows("SELECT id, v FROM ow ORDER BY id"), rows("SELECT id, v FROM ow_wap ORDER BY id"))
    q("CHECKPOINT")
    tiered = (rows("SELECT id, v FROM ow ORDER BY id"), rows("SELECT id, v FROM ow_wap ORDER BY id"))
    q("INSERT INTO ow VALUES (6, 'f')")
    q("UPDATE ow SET v = 'x' WHERE id = 1")
    q("DELETE FROM ow_wap WHERE id = 5")
    checks["…the same after tiering, and both take writes and changes"] = \
        tiered == before and rows("SELECT id, v FROM ow ORDER BY id") == [(1, "x"), (2, "B"), (3, "c"), (4, "d"), (6, "f")] \
        and rows("SELECT id, v FROM ow_wap ORDER BY id") == [(1, "a"), (2, "b"), (3, "c")]
    q("CREATE TABLE mk (id BIGINT)")
    q("INSERT INTO mk VALUES (1)")
    q("CHECKPOINT")  # (mk's rows in files, its mark there)
    q("CREATE TABLE mk2 CLONE mk")
    q("INSERT INTO mk2 VALUES (2)")  # (in the log, past mk's mark)
    q("ALTER TABLE mk SWAP WITH mk2")
    checks["…one with every row in files and one with rows in the log: neither reads the other's log rows"] = \
        rows("SELECT id FROM mk ORDER BY id") == [(1,), (2,)] and rows("SELECT id FROM mk2 ORDER BY id") == [(1,)]
    ow_rows, wap_rows = rows("SELECT id, v FROM ow ORDER BY id"), rows("SELECT id, v FROM ow_wap ORDER BY id")
    q("DROP TABLE ow_wap")
    q("UNDROP TABLE ow_wap")
    q("ALTER TABLE ow SWAP WITH ow_wap")
    checks["a swap undone: DROP, UNDROP and SWAP again give each its rows back"] = \
        rows("SELECT id, v FROM ow ORDER BY id") == wap_rows == [(1, "a"), (2, "b"), (3, "c")] and rows("SELECT id, v FROM ow_wap ORDER BY id") == ow_rows
    itself = refused("ALTER TABLE ow SWAP WITH ow")
    as_view = refused("ALTER TABLE ow SWAP WITH ow_count")
    q("CREATE TABLE ow_other (id BIGINT, v VARCHAR, w INT)")
    unlike = refused("ALTER TABLE ow SWAP WITH ow_other")
    q("CREATE MATERIALIZED VIEW ow_mv AS SELECT count(*) AS n FROM ow_other")
    q("CREATE TABLE ow_other2 CLONE ow_other")
    followed = refused("ALTER TABLE ow_other SWAP WITH ow_other2")
    q("CREATE TABLE ow_pub (id BIGINT, v VARCHAR, w INT) WITH (publish = 'delta')")  # (a clone can't be published: its own table is)
    q("CREATE TABLE ow_pub2 CLONE ow_pub")
    published = refused("ALTER TABLE ow_pub SWAP WITH ow_pub2")
    published_b = refused("ALTER TABLE ow_pub2 SWAP WITH ow_pub")
    q("CREATE TABLE ow_sh (id BIGINT, v VARCHAR, w INT)")
    q("CREATE TABLE ow_sh2 CLONE ow_sh")
    q("CREATE SHARE ow_share")
    q("ALTER SHARE ow_share ADD TABLE ow_sh")
    shared = refused("ALTER TABLE ow_sh2 SWAP WITH ow_sh")
    checks["SWAP refused by name: itself, a view, tables not alike, one a materialized view follows, a published one (either side), a shared one"] = \
        "itself" in itself and "is a view" in as_view and "differ in more than their rows" in unlike and "followed by" in followed \
        and "published" in published and "published" in published_b and "is in share ow_share" in shared
    # A writer inserting into one of two tables while they swap again and again. A swap holds both tables'
    # appends while it moves them, so a row never lands between its last look at the log and its commit.
    q("CREATE TABLE wr (id BIGINT, v VARCHAR)")
    q("INSERT INTO wr VALUES (0, 'first')")
    q("CREATE TABLE wr2 CLONE wr")
    acked, stop = [], threading.Event()

    def writer():
        i = 0
        while not stop.is_set():
            i += 1
            q(f"INSERT INTO wr VALUES ({i}, 'written')")
            acked.append(i)
            time.sleep(random.random() * 0.005)

    w = threading.Thread(target=writer)
    w.start()
    swapped, tries, deadline = 0, 0, time.time() + 60
    try:
        while swapped < 300 and time.time() < deadline:  # (the unchecked swap lost a row in 3 of 4 runs)
            tries += 1
            q(f"INSERT INTO wr2 VALUES ({100000 + tries}, 'staged')")  # (rows of the other table's to put in files too)
            q("ALTER TABLE wr SWAP WITH wr2")
            swapped += 1
    finally:
        stop.set()
        w.join()
    written = [i for (i,) in rows("SELECT id FROM wr UNION ALL SELECT id FROM wr2") if 0 < i < 100000]
    checks["…a writer inserting into one of them while they swap again and again: every swap goes through at once, every row in one of them, once"] = \
        swapped == 300 and tries == 300 and sorted(written) == sorted(set(written)) and set(written) == set(acked)
    print(f"(swapped {swapped} times in {tries} tries, beside {len(acked)} inserts)", file=sys.stderr)

    def appenders(table, run):
        """Two writers, one on the leader and one on the follower, appending to `table` while `run()`
        works; what each acked, and every error that wasn't "no table {table}"."""
        acked, other, stop = [], [], threading.Event()

        def writer(node, base):
            i = base
            while not stop.is_set():
                i += 1
                try:
                    node.append(table, "", 0, [{"id": i, "v": "w"}])
                    acked.append(i)
                except Failed as e:
                    if f"no table {table}" not in str(e):
                        other.append(str(e)[:300])
                time.sleep(random.random() * 0.002)

        ws = [threading.Thread(target=writer, args=(node, base)) for node, base in ((n, 0), (f, 10_000_000))]
        for w in ws:
            w.start()
        try:
            run()
        finally:
            stop.set()
            for w in ws:
                w.join()
        return acked, other

    # A table renamed back and forth while two nodes append to it: every acked row is in it once.
    q("CREATE TABLE rr (id BIGINT, v VARCHAR)")
    names = ["rr"]

    def renames():
        for _ in range(200):
            to = "rr2" if names[-1] == "rr" else "rr"
            q(f"ALTER TABLE {names[-1]} RENAME TO {to}")
            names.append(to)
            time.sleep(0.01)

    acked, other = appenders("rr", renames)
    found = [i for (i,) in rows(f"SELECT id FROM {names[-1]}")]
    checks["a table renamed back and forth 200 times while two nodes append to it: every rename goes through at once, every acked row in it once, and an append to the name it doesn't have refused by name"] = \
        len(names) == 201 and not other and sorted(found) == sorted(set(found)) and set(found) == set(acked)
    print(f"(renamed {len(names) - 1} times beside {len(acked)} appends; other errors: {other[:3]})", file=sys.stderr)

    # A table dropped and undropped while two nodes append to it: every acked row is in it once.
    q("CREATE TABLE dd (id BIGINT, v VARCHAR)")

    def drops():
        for _ in range(20):
            time.sleep(0.1)
            q("DROP TABLE dd")
            time.sleep(0.05)
            q("UNDROP TABLE dd")

    acked, other = appenders("dd", drops)
    found = [i for (i,) in rows("SELECT id FROM dd")]
    checks["a table dropped and undropped 20 times while two nodes append to it: every acked row in it once, and an append while it is dropped refused by name"] = \
        not other and sorted(found) == sorted(set(found)) and set(found) == set(acked)
    print(f"(dropped 20 times beside {len(acked)} appends; other errors: {other[:3]})", file=sys.stderr)
    # An INSERT into a name no table has is refused (42P01, as Postgres and DuckDB refuse it). Once
    # a table is made under that name again, it starts at the log's end like any new table: the
    # renamed table's rows still in the log under the name aren't its.
    q("CREATE TABLE nn (id BIGINT, v VARCHAR)")
    q("INSERT INTO nn VALUES (1, 'old')")
    q("ALTER TABLE nn RENAME TO nn2")
    gone = refused("INSERT INTO nn VALUES (2, 'new')")
    q("CREATE TABLE nn (id BIGINT, v VARCHAR)")
    q("INSERT INTO nn VALUES (2, 'new')")
    checks["an INSERT under a renamed table's old name is refused (no table); one made again under it holds its own rows only, not the renamed table's still in the log"] = \
        "no table nn" in gone and rows("SELECT count(*) FROM nn") == [(1,)] and rows("SELECT id FROM nn2") == [(1,)]
    q("CREATE TABLE sq (id BIGINT GENERATED ALWAYS AS IDENTITY, v VARCHAR)")
    q("INSERT INTO sq (v) VALUES ('a')")
    q("CREATE TABLE sq2 CLONE sq")
    q("DROP TABLE sq2 PURGE")
    try:
        q("INSERT INTO sq (v) VALUES ('b')")  # (the source's sequence outlived its clone)
        q("CREATE TABLE sq3 CLONE sq")
        q("DROP TABLE sq PURGE")
        q("INSERT INTO sq3 (v) VALUES ('c')")  # (and the clone's, its source)
        distinct = rows("SELECT count(DISTINCT id), count(*) FROM sq3")
    except Failed as e:
        distinct = [(str(e), None)]
    checks["a clone's identity sequence outlives the clone, and its source: DROP … PURGE of either leaves the other numbering rows"] = \
        distinct[0][0] == distinct[0][1] == 3

    # CREATE OR REPLACE TABLE puts the new table in t's place in one commit, so a follower reading t while the
    # leader replaces it 20 times never finds no table t, and every count is src's (both tables have 3 rows).
    q("CREATE TABLE rsrc (id BIGINT)")
    q("INSERT INTO rsrc VALUES (1), (2), (3)")
    q("CREATE TABLE rt (id BIGINT)")
    q("INSERT INTO rt VALUES (9)")
    q("CREATE OR REPLACE TABLE rt AS SELECT * FROM rsrc")  # (from here on, every count is 3)
    counts, misses, stop_read = [], [], threading.Event()

    def reader():
        while not stop_read.is_set():
            try:
                counts.append(f.q("SELECT count(*) AS n FROM rt")[0]["n"])
            except Failed as e:
                misses.append(str(e)[:200])
            time.sleep(0.002)

    rd = threading.Thread(target=reader)
    rd.start()
    try:
        for _ in range(20):
            q("CREATE OR REPLACE TABLE rt AS SELECT * FROM rsrc")
    finally:
        stop_read.set()
        rd.join()
    checks["a follower reading t while the leader replaces it 20 times (CREATE OR REPLACE TABLE t AS SELECT * FROM src): never 'no table t', every count src's"] = \
        not misses and len(counts) > 0 and set(counts) == {3}
    print(f"(replaced 20 times beside {len(counts)} follower reads; misses: {misses[:3]})", file=sys.stderr)

    # Writes paused by backpressure (`--backlog`) wait for tiering, which takes the lake's lock. A
    # statement holding that lock while it goes through the sequencer (an UPDATE, a rename's hold)
    # must not wait for them: tiering would wait for it, and neither would ever go.
    p = Node(bin, os.path.join(work, "paced"), port + 2, work, "--backlog", "200", tier_secs=30).start()
    p.q("CREATE TABLE pa (id BIGINT, v VARCHAR)")
    p.q("INSERT INTO pa VALUES (0, 'a')")
    p.q("CREATE TABLE flood (id BIGINT)")
    p.append("flood", "", 0, [{"id": i} for i in range(1000)])  # (past --backlog: writes wait for the next round, 30 s on)
    waited = {}

    def paused():
        t0 = time.time()
        p.append("flood", "", 0, [{"id": -1}])
        waited["append"] = time.time() - t0

    w = threading.Thread(target=paused)
    w.start()
    time.sleep(1)
    answered = {}
    for sql in ["UPDATE pa SET v = 'b'", "ALTER TABLE pa RENAME TO pa2"]:
        t0 = time.time()
        try:
            p.call("POST", "/sql", sql, timeout=15)
            answered[sql] = round(time.time() - t0, 1)
        except Exception as e:  # (a timeout too)
            answered[sql] = str(e)[:120]
    w.join(90)
    still_paused = w.is_alive()
    p.stop()
    checks["while writes wait for tiering (backpressure), an UPDATE and a rename answer at once, and the writes go in"] = \
        all(isinstance(v, float) and v < 5 for v in answered.values()) and not still_paused and waited.get("append", 99) < 60
    print(f"(under backpressure: {answered}; the paused append waited {waited.get('append')} s)", file=sys.stderr)

    # From `pondra sql`, with no node running.
    f.stop()
    n.stop()
    cli(bin, lake, "DROP TABLE t_second")
    cli(bin, lake, "UNDROP TABLE t_second")
    out = cli(bin, lake, "SELECT v FROM t_second")
    checks["pondra sql drops and undrops with no node running"] = "second" in out
    return checks


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--new", default=os.path.join(HERE, "..", "target", "release", "pondra"), help="this build's binary")
    ap.add_argument("--work", default="", help="where the lake and logs go (default: a new temporary folder, removed if every check passes)")
    ap.add_argument("--port", type=int, default=9760)
    a = ap.parse_args()
    work = a.work or tempfile.mkdtemp(prefix="pondra-history-")
    os.makedirs(work, exist_ok=True)
    try:
        checks = history_check(os.path.abspath(a.new), work, a.port)
    except Failed as e:
        checks = {"ran to the end": False, "error": str(e)}
    finally:
        stop_all()
    ok = all(v is True for k, v in checks.items() if k != "error")
    print(json.dumps({**checks, "ok": ok}, indent=1))
    if ok and not a.work:
        shutil.rmtree(work, ignore_errors=True)
    elif not ok:
        print(f"(the lake and node log kept in {work})", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
