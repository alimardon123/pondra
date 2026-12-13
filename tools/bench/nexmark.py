#!/usr/bin/env python3
"""Nexmark, the streaming benchmark Flink, RisingWave and Arroyo publish: an auction site's people,
auctions and bids, and the queries Flink's own suite runs over them.

The three streams have one definition (`STREAMS`), rendered as Flink SQL over a datagen sequence
and as the DuckDB SQL that makes the rows Pondra and Feldera are sent, so every engine sees the same events. In
each block of 50 events come a person, three auctions, then 46 bids (Nexmark's proportions). A bid
goes to one of the last 100 auctions, by one of the last 50 people. Flink makes the events in its
own process (datagen: no ingest cost). Pondra takes them over HTTP as Arrow batches, as a real
stream arrives; Feldera (`--engines feldera`, a running pipeline-manager at --feldera-api) over its HTTP
input as Parquet, the same rows in the same order, its views in Feldera's SQL (`feldera` in QUERIES). The time is from the first event until every query's answer is out, with windows
and sessions closed by the stream's end: `secs` with every query at once (Flink: one job of all of
them over one set of sources; Pondra and Feldera: every view in one node or pipeline), `alone_s` each
by itself (with `--alone`; Flink's job start included, its JVM's not; Feldera's compile not), and
`done_s`, when each answer was right while all of them ran. Pondra's and Feldera's answers are
checked against DuckDB's over the same events, and Flink's streams against DuckDB's rows (`--check`).
Feldera keeps a window's answer current as rows come instead of emitting it once closed, so its
answers are DuckDB's over every row, the closing ones too. Each engine's own processes are metered:
`cpu_s` (CPU-seconds) and `peak_rss_mb` (Pondra's node, Flink's JVM and driver, Feldera's pipeline by
its own stats), the loading client never; with `--alone`, `alone_peak_pool_mb` is each Pondra query's views' most
held at once by their runs' operators, from `pondra.runs` (`peak_memory`). Events are made before any clock into a temporary folder
and read from there (100M events are about 15 GB).

Three of Flink's queries are left out, each for a reason other than SQL: q6 (Flink doesn't run
it), q10 (it writes files), q12 (processing-time windows: answers depend on the machine's clock).

  nexmark.py [--events 10000000] [--engines pondra,flink,feldera,feldera-own] [--only q3,q9] [--alone] [--check] [--flink-state rocksdb|heap]
             [--flink-remote HOST:PORT --flink-parallelism P] [--pondra-nodes HOST:PORT,...]
             [--feldera-api http://127.0.0.1:8080] [--feldera-workers N] [--feldera-storage] [--feldera-own DIR] [--chunk 500000]
  (Flink: PyFlink 2.3 in $FLINK_PYTHON, or /home/claude/venv-flink; its state in RocksDB as Flink's own Nexmark
  setup keeps it, or on the heap, faster alone, which at 10M events on 15 GB failed with all twenty at once)
  On a cluster (tools/cloud/flink.sh's, cluster.sh's): --flink-remote is the JobManager's REST address, P its slots;
  --pondra-nodes the nodes' HTTP addresses, sent PONDRA_ADMIN_TOKEN. The lake is shared, so a cluster run drops
  its tables and views at the end.
"""
import argparse, atexit, http.client, io, json, os, re, shutil, subprocess, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import procstat

BASE_MS = 1_790_000_000_000  # (the stream's first event time)
PER_MS = 10                  # (events per millisecond of event time: 10,000 a second)


class Dialect:
    """What the two engines spell differently. Times: Flink's are milliseconds; DuckDB's (Pondra's
    rows) microseconds, each event its own, so a newest or first row is never a tie."""
    def __init__(self, flink):
        self.flink = flink

    def div(self, a, b):
        return f"(({a}) / {b})" if self.flink else f"(({a}) // {b})"

    def time(self, e):
        return f"TO_TIMESTAMP_LTZ({BASE_MS} + {self.div(e, PER_MS)}, 3)" if self.flink else f"make_timestamp({BASE_MS * 1000} + ({e}) * {1000 // PER_MS})"

    def text(self, x):
        return f"CAST({x} AS {'STRING' if self.flink else 'VARCHAR'})"


def pick(x, values):
    """`x`-th of `values` (x from 0)."""
    show = lambda v: f"'{v}'" if isinstance(v, str) else str(v)
    return "(CASE " + " ".join(f"WHEN {x} = {i} THEN {show(v)}" for i, v in enumerate(values[:-1])) + f" ELSE {show(values[-1])} END)"


FIRST = ["Peter", "Paul", "Luke", "John", "Saul", "Vicky", "Kate", "Julie"]
LAST = ["Shultz", "Abrams", "Spencer", "White", "Bartels", "Walton", "Smith", "Jones"]
CITIES = ["Phoenix", "Los Angeles", "San Francisco", "Boise", "Portland", "Bend", "Redmond", "Seattle", "Kent", "Cheyenne"]
STATES = ["AZ", "CA", "ID", "OR", "WA", "WY", "UT"]

# Each stream: its share of a block of 50, the event number of its k-th row, and its columns (type,
# SQL over k).
STREAMS = {
    "person": (1, lambda d: "k * 50", {
        "id": ("BIGINT", lambda d: "1000 + k"),
        "name": ("VARCHAR", lambda d: f"{pick('k % 8', FIRST)} || ' ' || {pick(d.div('k', 8) + ' % 8', LAST)}"),
        "email_address": ("VARCHAR", lambda d: f"'user' || {d.text('k')} || '@nexmark.com'"),
        "credit_card": ("VARCHAR", lambda d: d.text("4000000000000000 + k * 7919")),
        "city": ("VARCHAR", lambda d: pick("k % 10", CITIES)),
        "state": ("VARCHAR", lambda d: pick("(k * 3) % 7", STATES)),
        "extra": ("VARCHAR", lambda d: pick("k % 3", ["", "xx", "note"])),
    }),
    "auction": (3, lambda d: f"{d.div('k', 3)} * 50 + 1 + k % 3", {
        "id": ("BIGINT", lambda d: "1000 + k"),
        "item_name": ("VARCHAR", lambda d: f"'item-' || {d.text('k')}"),
        "description": ("VARCHAR", lambda d: f"'description of item ' || {d.text('k % 1000')}"),
        "initial_bid": ("BIGINT", lambda d: "100 + (k * 31) % 900"),
        "reserve": ("BIGINT", lambda d: "100 + (k * 31) % 900 + (k * 17) % 1000"),
        "expires": ("TIMESTAMP", lambda d: d.time(f"{d.div('k', 3)} * 50 + 1 + k % 3 + (1 + k % 10) * {1000 * PER_MS}")),  # (1 to 10 s on)
        "seller": ("BIGINT", lambda d: f"1000 + GREATEST(0, {d.div('k', 3)} - (k * 13) % 100)"),
        "category": ("BIGINT", lambda d: "10 + k % 5"),
        "extra": ("VARCHAR", lambda d: "''"),
    }),
    "bid": (46, lambda d: f"{d.div('k', 46)} * 50 + 4 + k % 46", {
        "auction": ("BIGINT", lambda d: f"1000 + GREATEST(0, 3 * {d.div('k', 46)} + 2 - (k * 7) % 100)"),
        "bidder": ("BIGINT", lambda d: f"1000 + GREATEST(0, {d.div('k', 46)} - (k * 11) % 50)"),
        "price": ("BIGINT", lambda d: f"(k * 48271) % {pick('k % 3', [10000, 1000000, 100000000])}"),
        "channel": ("VARCHAR", lambda d: pick("k % 6", ["apple", "google", "facebook", "baidu", "partner", "Google"])),
        "url": ("VARCHAR", lambda d: f"'https://www.nexmark.com/' || {pick('k % 7', ['a', 'bb', 'ccc', 'dd', 'e', 'ff', 'g'])} || '/' || "
                                     f"{pick('k % 5', ['x', 'yy', 'z', 'ww', 'v'])} || '/' || {pick('k % 3', ['item', 'lot', 'deal'])} || "
                                     f"'/item.htm?query=1' || (CASE WHEN k % 4 = 0 THEN '' ELSE '&channel_id=' || {d.text('k % 100')} END)"),
        "extra": ("VARCHAR", lambda d: pick("k % 4", ["", "cc", "abcabc", "ccccc"])),
    }),
}


def columns(stream, d):
    """`(name, type, sql)` of a stream's columns, its event time (`date_time`) among them."""
    per, event, cols = STREAMS[stream]
    out = [(c, t, f"CAST({f(d)} AS BIGINT)" if t == "BIGINT" else f(d)) for c, (t, f) in cols.items()]  # (Flink's MOD has its divisor's type)
    return out + [("date_time", "TIMESTAMP", d.time(event(d)))]


def counts(events):
    """Rows of each stream in `events` (whole blocks of 50)."""
    return {s: (events // 50) * per for s, (per, _, _) in STREAMS.items()}


def duck_rows(stream, start, end):
    """Rows `start` to `end` of a stream, by DuckDB, as Arrow."""
    import duckdb
    cols = ", ".join(f"{sql} AS {c}" for c, _, sql in columns(stream, Dialect(False)))
    return duckdb.connect().sql(f"SELECT {cols} FROM range({start}, {end}) r(k)").to_arrow_table()


CLOSE_MS = 10**8  # (the closing events come this much event time after the stream: a day and more)


def closing():
    """One event of each stream long after the rest: it moves every watermark past the last
    window and session. It meets nothing in a join (its person sells nothing, its bid is on no
    auction), and its own window and session stay open."""
    import pyarrow as pa
    ts = pa.array([(BASE_MS + CLOSE_MS) * 1000] * 1, pa.timestamp("us"))
    s, i = pa.array(["close"]), lambda v: pa.array([v], pa.int64())
    return {
        "person": pa.table({"id": i(1), "name": s, "email_address": s, "credit_card": s, "city": s, "state": s, "extra": s, "date_time": ts}),
        "auction": pa.table({"id": i(2), "item_name": s, "description": s, "initial_bid": i(1), "reserve": i(1), "expires": ts, "seller": i(999999),
                             "category": i(0), "extra": s, "date_time": ts}),
        "bid": pa.table({"auction": i(999998), "bidder": i(1), "price": i(1), "channel": pa.array(["apple"]), "url": s, "extra": s, "date_time": ts}),
    }


# The queries, after Flink's suite (github.com/nexmark/nexmark), as each engine takes them:
# `flink` (a SELECT into a blackhole sink), `pondra` (the views that keep it; `read` the one to read),
# `feldera` (its views in Feldera's SQL; written by a Haiku worker, each checked against DuckDB at 1M events),
# `duck` (the same answer from all the rows; `regular`: over the stream without its closing events,
# as windows and sessions are emitted only once closed), and `fp`, what is compared (every engine
# runs it over its answer).
CHANNEL_ID = "(&|^)channel_id=([^&]*)"
QUERIES = {
    "q0": dict(  # pass through
        flink="SELECT auction, bidder, price, date_time, extra FROM bid",
        pondra=["CREATE MATERIALIZED VIEW q0 AS SELECT auction, bidder, price, date_time, extra FROM bid"],
        feldera=["CREATE MATERIALIZED VIEW q0 AS SELECT auction, bidder, price, date_time, extra FROM bid"],
        duck="SELECT auction, bidder, price, date_time, extra FROM bid",
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p, sum(length(extra)) AS x"),
    "q1": dict(  # currency conversion
        flink="SELECT auction, bidder, 0.908 * price AS price, date_time, extra FROM bid",
        pondra=["CREATE MATERIALIZED VIEW q1 AS SELECT auction, bidder, 0.908 * price AS price, date_time, extra FROM bid"],
        feldera=["CREATE MATERIALIZED VIEW q1 AS SELECT auction, bidder, 0.908 * price AS price, date_time, extra FROM bid"],
        duck="SELECT auction, bidder, 0.908 * price AS price, date_time, extra FROM bid",
        fp="count(*) AS n, sum(CAST(price * 1000 AS BIGINT)) AS p"),
    "q2": dict(  # selection
        flink="SELECT auction, price FROM bid WHERE MOD(auction, 123) = 0",
        pondra=["CREATE MATERIALIZED VIEW q2 AS SELECT auction, price FROM bid WHERE auction % 123 = 0"],
        feldera=["CREATE MATERIALIZED VIEW q2 AS SELECT auction, price FROM bid WHERE MOD(auction, 123) = 0"],
        duck="SELECT auction, price FROM bid WHERE auction % 123 = 0",
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p"),
    "q3": dict(  # local item suggestion: a join of two streams
        flink="SELECT P.name, P.city, P.state, A.id FROM auction AS A INNER JOIN person AS P ON A.seller = P.id "
              "WHERE A.category = 10 AND (P.state = 'OR' OR P.state = 'ID' OR P.state = 'CA')",
        pondra=["CREATE MATERIALIZED VIEW q3 WITH (join = 'streams') AS SELECT p.name, p.city, p.state, a.id FROM auction a JOIN person p ON a.seller = p.id "
                "WHERE a.category = 10 AND p.state IN ('OR', 'ID', 'CA')"],
        feldera=["CREATE MATERIALIZED VIEW q3 AS SELECT p.name, p.city, p.state, a.id FROM auction a JOIN person p ON a.seller = p.id "
                 "WHERE a.category = 10 AND p.state IN ('OR', 'ID', 'CA')"],
        duck="SELECT p.name, p.city, p.state, a.id FROM auction a JOIN person p ON a.seller = p.id WHERE a.category = 10 AND p.state IN ('OR', 'ID', 'CA')",
        fp="count(*) AS n, sum(id) AS i, sum(length(name)) AS l"),
    "q4": dict(  # average price for a category: an aggregate of an aggregate of a join
        flink="SELECT Q.category, AVG(Q.final) AS avg_final FROM (SELECT MAX(B.price) AS final, A.category FROM auction A, bid B "
              "WHERE A.id = B.auction AND B.date_time BETWEEN A.date_time AND A.expires GROUP BY A.id, A.category) Q GROUP BY Q.category",
        pondra=["CREATE MATERIALIZED VIEW q4 AS SELECT q.category, avg(q.final) AS avg_final FROM (SELECT max(b.price) AS final, a.category "
                "FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires GROUP BY a.id, a.category) q GROUP BY q.category"],
        feldera=["CREATE MATERIALIZED VIEW q4 AS SELECT q.category, AVG(CAST(q.final AS DOUBLE)) AS avg_final FROM (SELECT max(b.price) AS final, a.category "
                 "FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires GROUP BY a.id, a.category) q GROUP BY q.category"],
        duck="SELECT q.category, avg(q.final) AS avg_final FROM (SELECT max(b.price) AS final, a.category "
             "FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires GROUP BY a.id, a.category) q GROUP BY q.category",
        fp="count(*) AS n, sum(category) AS c, round(sum(avg_final), 3) AS f"),
    "q5": dict(  # hot items: the most bid-on auctions of each sliding window
        flink="SELECT AuctionBids.auction, AuctionBids.num FROM (SELECT auction, count(*) AS num, window_start AS starttime, window_end AS endtime "
              "FROM TABLE(HOP(TABLE bid, DESCRIPTOR(date_time), INTERVAL '2' SECOND, INTERVAL '10' SECOND)) GROUP BY auction, window_start, window_end) AS AuctionBids "
              "JOIN (SELECT max(CountBids.num) AS maxn, CountBids.starttime, CountBids.endtime FROM (SELECT count(*) AS num, window_start AS starttime, window_end AS endtime "
              "FROM TABLE(HOP(TABLE bid, DESCRIPTOR(date_time), INTERVAL '2' SECOND, INTERVAL '10' SECOND)) GROUP BY auction, window_start, window_end) AS CountBids "
              "GROUP BY CountBids.starttime, CountBids.endtime) AS MaxBids "
              "ON AuctionBids.starttime = MaxBids.starttime AND AuctionBids.endtime = MaxBids.endtime AND AuctionBids.num >= MaxBids.maxn",
        pondra=["CREATE MATERIALIZED VIEW q5_counts AS SELECT window_start AS w, auction, count(*) AS num FROM bid "
                "GROUP BY auction, HOP(date_time, INTERVAL '2 seconds', INTERVAL '10 seconds') EMIT FINAL",
                "CREATE MATERIALIZED VIEW q5 AS SELECT c.w, c.auction, c.num FROM q5_counts c "
                "JOIN (SELECT w, max(num) AS maxn FROM q5_counts GROUP BY w) m ON c.w = m.w AND c.num >= m.maxn"],
        feldera=["CREATE MATERIALIZED VIEW q5 AS SELECT AuctionBids.auction, AuctionBids.num FROM (SELECT B1.auction, count(*) AS num, window_start AS starttime, window_end AS endtime "
                 "FROM TABLE(HOP(TABLE bid, DESCRIPTOR(date_time), INTERVAL 2 SECOND, INTERVAL 10 SECOND)) AS B1 GROUP BY B1.auction, window_start, window_end) AS AuctionBids "
                 "JOIN (SELECT max(CountBids.num) AS maxn, CountBids.starttime, CountBids.endtime FROM (SELECT count(*) AS num, window_start AS starttime, window_end AS endtime "
                 "FROM TABLE(HOP(TABLE bid, DESCRIPTOR(date_time), INTERVAL 2 SECOND, INTERVAL 10 SECOND)) AS B2 GROUP BY B2.auction, window_start, window_end) AS CountBids "
                 "GROUP BY CountBids.starttime, CountBids.endtime) AS MaxBids "
                 "ON AuctionBids.starttime = MaxBids.starttime AND AuctionBids.endtime = MaxBids.endtime AND AuctionBids.num >= MaxBids.maxn"],
        regular=True,
        duck="WITH c AS (SELECT p - INTERVAL (k * 2) SECOND AS w, auction, count(*) AS num "
             "FROM (SELECT time_bucket(INTERVAL 2 SECOND, date_time, TIMESTAMP '1970-01-01') AS p, auction FROM bid), range(5) r(k) GROUP BY 1, 2) "
             "SELECT c.w, c.auction, c.num FROM c JOIN (SELECT w, max(num) AS maxn FROM c GROUP BY w) m ON c.w = m.w AND c.num >= m.maxn",
        fp="count(*) AS n, sum(auction) AS a, sum(num) AS s"),
    "q7": dict(  # highest bid of each window, and who made it
        flink="SELECT B.auction, B.price, B.bidder, B.date_time, B.extra FROM bid B JOIN (SELECT MAX(price) AS maxprice, window_end AS date_time "
              "FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(date_time), INTERVAL '10' SECOND)) GROUP BY window_start, window_end) B1 "
              "ON B.price = B1.maxprice WHERE B.date_time BETWEEN B1.date_time - INTERVAL '10' SECOND AND B1.date_time",
        pondra=["CREATE MATERIALIZED VIEW q7_top AS SELECT date_bin(INTERVAL '10 seconds', date_time) AS w, max(price) AS maxprice FROM bid GROUP BY 1 EMIT FINAL",
                "CREATE MATERIALIZED VIEW q7 WITH (join = 'streams') AS SELECT b.auction, b.price, b.bidder, b.date_time, b.extra FROM bid b JOIN q7_top m "
                "ON b.price = m.maxprice AND b.date_time BETWEEN m.w AND m.w + INTERVAL '10 seconds'"],
        feldera=["CREATE VIEW q7_top AS SELECT window_start AS w, max(price) AS maxprice FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(date_time), INTERVAL 10 SECOND)) GROUP BY window_start",
                 "CREATE MATERIALIZED VIEW q7 AS SELECT b.auction, b.price, b.bidder, b.date_time, b.extra FROM bid b JOIN q7_top m "
                 "ON b.price = m.maxprice AND b.date_time BETWEEN m.w AND m.w + INTERVAL 10 SECOND"],
        duck="SELECT b.auction, b.price, b.bidder, b.date_time, b.extra FROM bid b JOIN (SELECT time_bucket(INTERVAL 10 SECOND, date_time, TIMESTAMP '1970-01-01') AS w, "
             "max(price) AS maxprice FROM bid GROUP BY 1) m ON b.price = m.maxprice AND b.date_time BETWEEN m.w AND m.w + INTERVAL 10 SECOND",
        regular=True,
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p"),
    "q8": dict(  # monitor new users: people who sold something in the 10 s they joined
        flink="SELECT P.id, P.name, P.starttime FROM (SELECT id, name, window_start AS starttime, window_end AS endtime "
              "FROM TABLE(TUMBLE(TABLE person, DESCRIPTOR(date_time), INTERVAL '10' SECOND)) GROUP BY id, name, window_start, window_end) P "
              "JOIN (SELECT seller, window_start AS starttime, window_end AS endtime FROM TABLE(TUMBLE(TABLE auction, DESCRIPTOR(date_time), INTERVAL '10' SECOND)) "
              "GROUP BY seller, window_start, window_end) A ON P.id = A.seller AND P.starttime = A.starttime AND P.endtime = A.endtime",
        pondra=["CREATE MATERIALIZED VIEW q8 AS SELECT p.id, p.name, p.w AS starttime FROM "
                "(SELECT id, name, date_bin(INTERVAL '10 seconds', date_time) AS w FROM person GROUP BY 1, 2, 3) p JOIN "
                "(SELECT seller, date_bin(INTERVAL '10 seconds', date_time) AS w FROM auction GROUP BY 1, 2) a ON p.id = a.seller AND p.w = a.w"],
        feldera=["CREATE VIEW q8_people AS SELECT id, name, window_start AS starttime FROM TABLE(TUMBLE(TABLE person, DESCRIPTOR(date_time), INTERVAL 10 SECOND)) GROUP BY id, name, window_start",
                 "CREATE VIEW q8_sellers AS SELECT seller, window_start AS starttime FROM TABLE(TUMBLE(TABLE auction, DESCRIPTOR(date_time), INTERVAL 10 SECOND)) GROUP BY seller, window_start",
                 "CREATE MATERIALIZED VIEW q8 AS SELECT p.id, p.name, p.starttime FROM q8_people p JOIN q8_sellers a ON p.id = a.seller AND p.starttime = a.starttime"],
        duck="SELECT p.id, p.name, p.w AS starttime FROM (SELECT id, name, time_bucket(INTERVAL 10 SECOND, date_time, TIMESTAMP '1970-01-01') AS w FROM person GROUP BY 1, 2, 3) p "
             "JOIN (SELECT seller, time_bucket(INTERVAL 10 SECOND, date_time, TIMESTAMP '1970-01-01') AS w FROM auction GROUP BY 1, 2) a ON p.id = a.seller AND p.w = a.w",
        fp="count(*) AS n, sum(id) AS i, sum(length(name)) AS l"),
    "q9": dict(  # winning bids: each auction's highest bid while it was open
        flink="SELECT id, item_name, description, initial_bid, reserve, date_time, expires, seller, category, extra, auction, bidder, price, bid_date_time, bid_extra FROM "
              "(SELECT A.*, B.auction, B.bidder, B.price, B.date_time AS bid_date_time, B.extra AS bid_extra, "
              "ROW_NUMBER() OVER (PARTITION BY A.id ORDER BY B.price DESC, B.date_time ASC) AS rownum "
              "FROM auction A, bid B WHERE A.id = B.auction AND B.date_time BETWEEN A.date_time AND A.expires) WHERE rownum <= 1",
        pondra=["CREATE MATERIALIZED VIEW q9 AS SELECT id, item_name, seller, category, auction, bidder, price, bid_date_time FROM "
                "(SELECT a.id, a.item_name, a.seller, a.category, b.auction, b.bidder, b.price, b.date_time AS bid_date_time, "
                "row_number() OVER (PARTITION BY a.id ORDER BY b.price DESC, b.date_time ASC) AS rownum "
                "FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires) WHERE rownum <= 1"],
        feldera=["CREATE MATERIALIZED VIEW q9 AS SELECT id, item_name, seller, category, auction, bidder, price, bid_date_time FROM "
                 "(SELECT a.id, a.item_name, a.seller, a.category, b.auction, b.bidder, b.price, b.date_time AS bid_date_time, "
                 "ROW_NUMBER() OVER (PARTITION BY a.id ORDER BY b.price DESC, b.date_time ASC) AS rownum "
                 "FROM auction a, bid b WHERE a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires) WHERE rownum <= 1"],
        duck="SELECT id, item_name, seller, category, auction, bidder, price, bid_date_time FROM "
             "(SELECT a.id, a.item_name, a.seller, a.category, b.auction, b.bidder, b.price, b.date_time AS bid_date_time, "
             "row_number() OVER (PARTITION BY a.id ORDER BY b.price DESC, b.date_time ASC) AS rownum "
             "FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires) WHERE rownum <= 1",
        fp="count(*) AS n, sum(id) AS i, sum(price) AS p, sum(bidder) AS b"),
    "q11": dict(  # user sessions: bids per bidder session, 10 s gap
        flink="SELECT B.bidder, count(*) AS bid_count, SESSION_START(B.date_time, INTERVAL '10' SECOND) AS starttime, "
              "SESSION_END(B.date_time, INTERVAL '10' SECOND) AS endtime FROM bid B GROUP BY B.bidder, SESSION(B.date_time, INTERVAL '10' SECOND)",
        pondra=["CREATE MATERIALIZED VIEW q11 AS SELECT bidder, count(*) AS bid_count FROM bid GROUP BY bidder, SESSION(date_time, INTERVAL '10 seconds') EMIT FINAL"],
        feldera=["CREATE VIEW q11_gaps AS SELECT bidder, date_time, CASE WHEN LAG(date_time) OVER (PARTITION BY bidder ORDER BY date_time) + INTERVAL 10 SECOND >= date_time THEN 0 ELSE 1 END AS fresh FROM bid",
                 "CREATE MATERIALIZED VIEW q11 AS SELECT bidder, count(*) AS bid_count FROM (SELECT bidder, SUM(fresh) OVER (PARTITION BY bidder ORDER BY date_time) AS s FROM q11_gaps) GROUP BY bidder, s"],
        regular=True,
        duck="SELECT bidder, s, count(*) AS bid_count FROM (SELECT bidder, sum(new) OVER (PARTITION BY bidder ORDER BY date_time) AS s FROM "
             "(SELECT bidder, date_time, CASE WHEN date_time - lag(date_time) OVER (PARTITION BY bidder ORDER BY date_time) <= INTERVAL 10 SECOND THEN 0 ELSE 1 END AS new FROM bid)) "
             "GROUP BY 1, 2",
        fp="count(*) AS n, sum(bidder) AS b, sum(bid_count) AS c"),
    "q13": dict(  # a bounded side input: each bid with a value looked up by its auction
        # (Flink: a regular join. Nexmark's lookup join, FOR SYSTEM_TIME AS OF PROCTIME(), needs a lookup
        # source, and Flink 2.3's filesystem source isn't one.)
        flink="SELECT B.auction, B.bidder, B.price, B.date_time, S.label FROM bid B JOIN side_input S ON MOD(B.auction, 10000) = S.id",
        pondra=["CREATE MATERIALIZED VIEW q13 AS SELECT b.auction, b.bidder, b.price, b.date_time, s.label FROM bid b JOIN side_input s ON b.auction % 10000 = s.id"],
        feldera=["CREATE MATERIALIZED VIEW q13 AS SELECT b.auction, b.bidder, b.price, b.date_time, s.label FROM bid b JOIN side_input s ON MOD(b.auction, 10000) = s.id"],
        duck="SELECT b.auction, b.bidder, b.price, b.date_time, s.label FROM bid b JOIN side_input s ON b.auction % 10000 = s.id",
        fp="count(*) AS n, sum(auction) AS a, sum(length(label)) AS l"),
    "q14": dict(  # calculation: a filter, a CASE and a count of characters
        flink="SELECT auction, bidder, 0.908 * price AS price, CASE WHEN HOUR(date_time) >= 8 AND HOUR(date_time) <= 18 THEN 'dayTime' "
              "WHEN HOUR(date_time) <= 6 OR HOUR(date_time) >= 20 THEN 'nightTime' ELSE 'otherTime' END AS bid_time_type, date_time, extra, "
              "CHAR_LENGTH(extra) - CHAR_LENGTH(REPLACE(extra, 'c', '')) AS c_counts FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000",
        pondra=["CREATE MATERIALIZED VIEW q14 AS SELECT auction, bidder, 0.908 * price AS price, CASE WHEN extract(hour FROM date_time) >= 8 AND extract(hour FROM date_time) <= 18 "
                "THEN 'dayTime' WHEN extract(hour FROM date_time) <= 6 OR extract(hour FROM date_time) >= 20 THEN 'nightTime' ELSE 'otherTime' END AS bid_time_type, "
                "date_time, extra, char_length(extra) - char_length(replace(extra, 'c', '')) AS c_counts FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000"],
        feldera=["CREATE MATERIALIZED VIEW q14 AS SELECT auction, bidder, 0.908 * price AS price, CASE WHEN EXTRACT(HOUR FROM date_time) >= 8 AND EXTRACT(HOUR FROM date_time) <= 18 THEN 'dayTime' "
                 "WHEN EXTRACT(HOUR FROM date_time) <= 6 OR EXTRACT(HOUR FROM date_time) >= 20 THEN 'nightTime' ELSE 'otherTime' END AS bid_time_type, date_time, extra, "
                 "CHAR_LENGTH(extra) - CHAR_LENGTH(REPLACE(extra, 'c', '')) AS c_counts FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000"],
        duck="SELECT auction, bidder, 0.908 * price AS price, CASE WHEN hour(date_time) >= 8 AND hour(date_time) <= 18 THEN 'dayTime' "
             "WHEN hour(date_time) <= 6 OR hour(date_time) >= 20 THEN 'nightTime' ELSE 'otherTime' END AS bid_time_type, date_time, extra, "
             "length(extra) - length(replace(extra, 'c', '')) AS c_counts FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000",
        fp="count(*) AS n, sum(CAST(price * 1000 AS BIGINT)) AS p, sum(c_counts) AS c, sum(length(bid_time_type)) AS t"),
}

RANKS = [("rank1", "price < 10000"), ("rank2", "price >= 10000 AND price < 1000000"), ("rank3", "price >= 1000000")]


def stats(day, keys=""):
    """q15–q16's select list: bids, bidders and auctions a day, in all and by price rank."""
    out = [f"{day} AS bid_day{keys}", "count(*) AS total_bids"] + [f"count(*) FILTER (WHERE {w}) AS {r}_bids" for r, w in RANKS]
    for what, col in (("bidders", "bidder"), ("auctions", "auction")):
        out += [f"count(DISTINCT {col}) AS total_{what}"] + [f"count(DISTINCT {col}) FILTER (WHERE {w}) AS {r}_{what}" for r, w in RANKS]
    return ", ".join(out)


STATS_FP = "count(*) AS n, " + ", ".join(f"sum({c}) AS {c}" for c in ["total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders", "rank1_bidders",
                                                                        "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions", "rank3_auctions"])
FLINK_DAY = "DATE_FORMAT(date_time, 'yyyy-MM-dd')"
DAY = "CAST(date_time AS DATE)"
MINUTE = {"flink": ", max(DATE_FORMAT(date_time, 'HH:mm')) AS bid_minute", "pondra": ", max(to_char(date_time, '%H:%M')) AS bid_minute",
          "duck": ", max(strftime(date_time, '%H:%M')) AS bid_minute"}
QUERIES.update({
    "q15": dict(  # bidding statistics a day: distinct counts, filtered
        flink=f"SELECT {stats(FLINK_DAY)} FROM bid GROUP BY {FLINK_DAY}",
        pondra=[f"CREATE MATERIALIZED VIEW q15 AS SELECT {stats(DAY)} FROM bid GROUP BY 1"],
        feldera=[f"CREATE MATERIALIZED VIEW q15 AS SELECT {stats(DAY)} FROM bid GROUP BY {DAY}"],
        duck=f"SELECT {stats(DAY)} FROM bid GROUP BY 1",
        fp=STATS_FP),
    "q16": dict(  # channel statistics a day
        flink=f"SELECT channel, {stats(FLINK_DAY, MINUTE['flink'])} FROM bid GROUP BY channel, {FLINK_DAY}",
        pondra=[f"CREATE MATERIALIZED VIEW q16 AS SELECT channel, {stats(DAY, MINUTE['pondra'])} FROM bid GROUP BY 1, 2"],
        feldera=[f"CREATE MATERIALIZED VIEW q16 AS SELECT channel, {stats(DAY, ', max(SUBSTRING(CAST(date_time AS VARCHAR) FROM 12 FOR 5)) AS bid_minute')} FROM bid GROUP BY channel, {DAY}"],
        duck=f"SELECT channel, {stats(DAY, MINUTE['duck'])} FROM bid GROUP BY 1, 2",
        fp=STATS_FP + ", sum(length(channel)) AS ch"),
    "q17": dict(  # auction statistics a day
        flink="SELECT auction, DATE_FORMAT(date_time, 'yyyy-MM-dd') AS bid_day, count(*) AS total_bids, "
              + ", ".join(f"count(*) FILTER (WHERE {w}) AS {r}_bids" for r, w in RANKS)
              + ", min(price) AS min_price, max(price) AS max_price, avg(price) AS avg_price, sum(price) AS sum_price FROM bid GROUP BY auction, DATE_FORMAT(date_time, 'yyyy-MM-dd')",
        pondra=["CREATE MATERIALIZED VIEW q17 AS SELECT auction, CAST(date_time AS DATE) AS bid_day, count(*) AS total_bids, "
                + ", ".join(f"count(*) FILTER (WHERE {w}) AS {r}_bids" for r, w in RANKS)
                + ", min(price) AS min_price, max(price) AS max_price, avg(price) AS avg_price, sum(price) AS sum_price FROM bid GROUP BY 1, 2"],
        feldera=["CREATE MATERIALIZED VIEW q17 AS SELECT auction, CAST(date_time AS DATE) AS bid_day, count(*) AS total_bids, " + ", ".join(f"count(*) FILTER (WHERE {w}) AS {r}_bids" for r, w in RANKS)
                 + ", min(price) AS min_price, max(price) AS max_price, AVG(CAST(price AS DOUBLE)) AS avg_price, sum(price) AS sum_price FROM bid GROUP BY auction, CAST(date_time AS DATE)"],
        duck="SELECT auction, CAST(date_time AS DATE) AS bid_day, count(*) AS total_bids, " + ", ".join(f"count(*) FILTER (WHERE {w}) AS {r}_bids" for r, w in RANKS)
             + ", min(price) AS min_price, max(price) AS max_price, avg(price) AS avg_price, sum(price) AS sum_price FROM bid GROUP BY 1, 2",
        fp="count(*) AS n, sum(total_bids) AS t, sum(rank1_bids) AS r1, sum(rank2_bids) AS r2, sum(rank3_bids) AS r3, sum(min_price) AS lo, "
           "sum(max_price) AS hi, sum(sum_price) AS s, round(sum(avg_price), 1) AS av"),
    "q18": dict(  # each bidder's last bid on each auction
        flink="SELECT auction, bidder, price, channel, url, date_time, extra FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY bidder, auction ORDER BY date_time DESC) AS rank_number "
              "FROM bid) WHERE rank_number <= 1",
        pondra=["CREATE MATERIALIZED VIEW q18 AS SELECT auction, bidder, price, channel, url, date_time, extra FROM "
                "(SELECT *, row_number() OVER (PARTITION BY bidder, auction ORDER BY date_time DESC) AS rank_number FROM bid) WHERE rank_number <= 1"],
        feldera=["CREATE MATERIALIZED VIEW q18 AS SELECT auction, bidder, price, channel, url, date_time, extra FROM "
                 "(SELECT auction, bidder, price, channel, url, date_time, extra, ROW_NUMBER() OVER (PARTITION BY bidder, auction ORDER BY date_time DESC) AS rank_number FROM bid) "
                 "WHERE rank_number <= 1"],
        duck="SELECT auction, bidder, price, channel, url, date_time, extra FROM "
             "(SELECT *, row_number() OVER (PARTITION BY bidder, auction ORDER BY date_time DESC) AS rank_number FROM bid) WHERE rank_number <= 1",
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p, sum(bidder) AS b"),
    "q19": dict(  # each auction's top ten bids
        flink="SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY auction ORDER BY price DESC) AS rank_number FROM bid) WHERE rank_number <= 10",
        pondra=["CREATE MATERIALIZED VIEW q19 AS SELECT * FROM (SELECT auction, bidder, price, channel, url, date_time, extra, "
                "row_number() OVER (PARTITION BY auction ORDER BY price DESC) AS rank_number FROM bid) WHERE rank_number <= 10"],
        feldera=["CREATE MATERIALIZED VIEW q19 AS SELECT * FROM (SELECT auction, bidder, price, channel, url, date_time, extra, "
                 "ROW_NUMBER() OVER (PARTITION BY auction ORDER BY price DESC) AS rank_number FROM bid) WHERE rank_number <= 10"],
        duck="SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price DESC) AS rank_number FROM bid) WHERE rank_number <= 10",
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p"),
    "q20": dict(  # each bid with its auction, for one category: a join of two streams
        flink="SELECT auction, bidder, price, channel, url, B.date_time, B.extra, item_name, description, initial_bid, reserve, A.date_time AS a_date_time, expires, seller, "
              "category, A.extra AS a_extra FROM bid AS B INNER JOIN auction AS A ON B.auction = A.id WHERE A.category = 10",
        pondra=["CREATE MATERIALIZED VIEW q20 WITH (join = 'streams') AS SELECT b.auction, b.bidder, b.price, b.channel, b.url, b.date_time, b.extra, a.item_name, "
                "a.description, a.initial_bid, a.reserve, a.date_time AS a_date_time, a.expires, a.seller, a.category, a.extra AS a_extra "
                "FROM bid b JOIN auction a ON b.auction = a.id WHERE a.category = 10"],
        feldera=["CREATE MATERIALIZED VIEW q20 AS SELECT b.auction, b.bidder, b.price, b.channel, b.url, b.date_time, b.extra, a.item_name, "
                 "a.description, a.initial_bid, a.reserve, a.date_time AS a_date_time, a.expires, a.seller, a.category, a.extra AS a_extra "
                 "FROM bid b JOIN auction a ON b.auction = a.id WHERE a.category = 10"],
        duck="SELECT b.auction, b.bidder, b.price, b.channel, b.url, b.date_time, b.extra, a.item_name, a.description, a.initial_bid, a.reserve, "
             "a.date_time AS a_date_time, a.expires, a.seller, a.category, a.extra AS a_extra FROM bid b JOIN auction a ON b.auction = a.id WHERE a.category = 10",
        fp="count(*) AS n, sum(auction) AS a, sum(price) AS p, sum(initial_bid) AS i"),
    "q21": dict(  # add a channel id: a CASE and a regular expression
        flink="SELECT auction, bidder, price, channel, CASE WHEN LOWER(channel) = 'apple' THEN '0' WHEN LOWER(channel) = 'google' THEN '1' "
              "WHEN LOWER(channel) = 'facebook' THEN '2' WHEN LOWER(channel) = 'baidu' THEN '3' "
              f"ELSE REGEXP_EXTRACT(url, '{CHANNEL_ID}', 2) END AS channel_id FROM bid "
              f"WHERE REGEXP_EXTRACT(url, '{CHANNEL_ID}', 2) IS NOT NULL OR LOWER(channel) IN ('apple', 'google', 'facebook', 'baidu')",
        pondra=["CREATE MATERIALIZED VIEW q21 AS SELECT auction, bidder, price, channel, CASE WHEN lower(channel) = 'apple' THEN '0' WHEN lower(channel) = 'google' THEN '1' "
                "WHEN lower(channel) = 'facebook' THEN '2' WHEN lower(channel) = 'baidu' THEN '3' "
                f"ELSE regexp_match(url, '{CHANNEL_ID}')[2] END AS channel_id FROM bid "
                f"WHERE regexp_match(url, '{CHANNEL_ID}')[2] IS NOT NULL OR lower(channel) IN ('apple', 'google', 'facebook', 'baidu')"],
        # (Feldera: no regexp_extract; a LIKE guard and REGEXP_REPLACE give the same id here, where `channel_id=` always follows `&`)
        feldera=["CREATE VIEW q21_candidates AS SELECT auction, bidder, price, channel, url, lower(channel) AS lower_channel FROM bid",
                 "CREATE MATERIALIZED VIEW q21 AS SELECT auction, bidder, price, channel, CASE WHEN lower_channel = 'apple' THEN '0' WHEN lower_channel = 'google' THEN '1' "
                 "WHEN lower_channel = 'facebook' THEN '2' WHEN lower_channel = 'baidu' THEN '3' "
                 "ELSE CASE WHEN url LIKE '%channel_id=%' THEN REGEXP_REPLACE(url, '.*(&|^)channel_id=([^&]*).*', '$2') END END AS channel_id "
                 "FROM q21_candidates WHERE lower_channel IN ('apple', 'google', 'facebook', 'baidu') OR url LIKE '%channel_id=%'"],
        duck="SELECT auction, bidder, price, channel, CASE WHEN lower(channel) = 'apple' THEN '0' WHEN lower(channel) = 'google' THEN '1' "
             "WHEN lower(channel) = 'facebook' THEN '2' WHEN lower(channel) = 'baidu' THEN '3' "
             f"ELSE nullif(regexp_extract(url, '{CHANNEL_ID}', 2), '') END AS channel_id FROM bid "
             f"WHERE nullif(regexp_extract(url, '{CHANNEL_ID}', 2), '') IS NOT NULL OR lower(channel) IN ('apple', 'google', 'facebook', 'baidu')",
        fp="count(*) AS n, sum(auction) AS a, sum(length(channel_id)) AS c"),
    "q22": dict(  # a URL's folders
        flink="SELECT auction, bidder, price, channel, SPLIT_INDEX(url, '/', 3) AS dir1, SPLIT_INDEX(url, '/', 4) AS dir2, SPLIT_INDEX(url, '/', 5) AS dir3 FROM bid",
        pondra=["CREATE MATERIALIZED VIEW q22 AS SELECT auction, bidder, price, channel, split_part(url, '/', 4) AS dir1, split_part(url, '/', 5) AS dir2, "
                "split_part(url, '/', 6) AS dir3 FROM bid"],
        feldera=["CREATE MATERIALIZED VIEW q22 AS SELECT auction, bidder, price, channel, split_part(url, '/', 4) AS dir1, split_part(url, '/', 5) AS dir2, "
                 "split_part(url, '/', 6) AS dir3 FROM bid"],
        duck="SELECT auction, bidder, price, channel, split_part(url, '/', 4) AS dir1, split_part(url, '/', 5) AS dir2, split_part(url, '/', 6) AS dir3 FROM bid",
        fp="count(*) AS n, sum(auction) AS a, sum(length(dir1) + length(dir2) + length(dir3)) AS d"),
})
for name, q in QUERIES.items():
    q.setdefault("read", name)
    q.setdefault("regular", False)


def side_input():
    """q13's side input: 10,000 keys and a label each."""
    import pyarrow as pa
    return pa.table({"id": pa.array(range(10000), pa.int64()), "label": pa.array([f"label-{i % 97}" for i in range(10000)])})


_EVENTS = {}


CHUNK = 500_000  # (events a request: --chunk)


def events(n, fmt="arrow"):
    """The stream in event order, a chunk a file: `[(table, path)]`, made before any clock starts and kept for this
    process's later runs. `arrow`: an Arrow IPC stream (Pondra's /append); `parquet`: uncompressed Parquet, strings
    as large_string (Feldera's ingress)."""
    if (n, fmt) in _EVENTS:
        return _EVENTS[(n, fmt)]
    chunk = CHUNK
    import pyarrow as pa
    d = tempfile.mkdtemp(prefix=f"nexmark-{fmt}-")
    atexit.register(shutil.rmtree, d, True)
    out, blocks = [], n // 50
    for b0 in range(0, blocks, chunk // 50):
        b1 = min(blocks, b0 + chunk // 50)
        for s, (per, _, _) in STREAMS.items():
            path = os.path.join(d, f"{len(out):06d}-{s}.{fmt}")
            with open(path, "wb") as f:
                f.write(encode(duck_rows(s, b0 * per, b1 * per), fmt))
            out.append((s, path))
    _EVENTS[(n, fmt)] = out
    return out


def encode(t, fmt):
    """An Arrow table as one request's body."""
    import pyarrow as pa
    buf = io.BytesIO()
    if fmt == "parquet":
        import pyarrow.parquet as pq
        t = t.cast(pa.schema([pa.field(f.name, pa.large_string() if pa.types.is_string(f.type) else f.type) for f in t.schema]))
        pq.write_table(t, buf, compression="none")
    else:
        with pa.ipc.new_stream(buf, t.schema) as w:
            w.write_table(t)
    return buf.getvalue()


def body(path):
    with open(path, "rb") as f:
        return f.read()


_MODEL = {}


def model(n, names, closed=True):
    """Each query's answer by DuckDB over the same events, its fingerprint. `closed`: for engines that emit a window or
    session once the stream closes it (Pondra, Flink), a `regular` query is over the stream without its closing events;
    not closed (Feldera), every query is over all the rows. DuckDB makes the rows from the SQL `events` uses (views
    over `range`), so they never sit in memory."""
    import duckdb
    todo = [x for x in names if (n, closed, x) not in _MODEL]
    if todo:
        d = duckdb.connect()
        close = closing()
        for s in STREAMS:
            cols = ", ".join(f"{sql} AS {c}" for c, _, sql in columns(s, Dialect(False)))
            d.execute(f"CREATE VIEW {s}_regular AS SELECT {cols} FROM range(0, {counts(n)[s]}) r(k)")
            d.register(f"{s}_close", close[s])
            d.execute(f"CREATE VIEW {s}_all AS SELECT * FROM {s}_regular UNION ALL BY NAME SELECT * FROM {s}_close")
        d.register("side_input", side_input())
        for name in todo:
            q = QUERIES[name]
            tables = "regular" if q["regular"] and closed else "all"
            for s in STREAMS:
                d.execute(f"CREATE OR REPLACE TEMP VIEW {s} AS SELECT * FROM {s}_{tables}")
            _MODEL[(n, closed, name)] = fingerprint(d.execute(f"SELECT {q['fp']} FROM ({q['duck']}) r").fetchone(), q)
    return {x: _MODEL[(n, closed, x)] for x in names}


def fingerprint(row, q):
    """A fingerprint's values as numbers (Pondra's JSON may give a big one as text)."""
    vals = row if isinstance(row, (list, tuple)) else [row[k] for k in row]
    return [None if v is None else round(float(v), 3) for v in vals]


def same(got, want):
    """Two fingerprints agree: equal, but for a sum of doubles' last digits. DuckDB adds doubles in
    whatever order its threads finish, and Pondra's sums are exact (`fsum.rs`). (q17's sum of
    120,000 averages is about 2e12: a run once waited its whole deadline on q17 alone, though the
    view equalled a fresh DuckDB answer when checked by hand.)"""
    if not isinstance(got, list) or len(got) != len(want):
        return False
    return all(g == w or (g is not None and w is not None and abs(g - w) <= 1e-11 * max(1.0, abs(w))) for g, w in zip(got, want))


def settle(names, read, want, t0, sent):
    """Each query's answer read (`read(name)`: its fingerprint row) until it is DuckDB's: `(done, got)`, `done` the
    seconds from `t0` each was first right, `got` the last answer read."""
    done, got = {}, {}
    deadline = time.time() + max(600, 5 * sent)  # (an answer still wrong by then is reported with what it was)
    while len(done) < len(names) and time.time() < deadline:
        for name in names:
            if name in done:
                continue
            try:
                got[name] = fingerprint(read(name), QUERIES[name])
            except Exception as e:
                got[name] = str(e)[:200]
            if same(got[name], want[name]):
                done[name] = round(time.time() - t0, 2)
        time.sleep(0.2)
    return done, got


def result(engine, n, t0, sent, done, got, want, refused):
    secs = time.time() - t0
    return {"engine": engine, "events": n, "t0_wall": round(t0, 2), "secs": round(secs, 2), "events_per_s": round(n / secs), "sent_s": round(sent, 2),
            "done_s": done, "wrong": {k: {"got": got.get(k), "duckdb": w} for k, w in want.items() if k not in done}, "refused": refused}


def call(addr, method, path, body=b"", timeout=30, headers=None):
    """harness.call for the node at `addr` (host:port): its answer as JSON, or as bytes."""
    host, port = addr.rsplit(":", 1)
    c = http.client.HTTPConnection(host, int(port), timeout=timeout)
    c.request(method, path, body, headers or {})
    r = c.getresponse()
    data = r.read()
    if r.status != 200:
        raise RuntimeError(f"{r.status}: {data[:3000]!r}")
    return json.loads(data) if data[:1] in (b"{", b"[") else data


def leader(nodes, auth):
    """The node that leads the cluster, as its /stats says (a cluster takes a moment to elect one)."""
    deadline = time.time() + 120
    while True:
        for a in nodes:
            try:
                if call(a, "GET", "/stats", timeout=5, headers=auth).get("role") == "leader":
                    return a
            except (OSError, RuntimeError):
                pass
        if time.time() > deadline:
            raise RuntimeError(f"no leader among {nodes}")
        time.sleep(1)


def drop_all(lead, auth, names):
    """What a cluster run made, dropped again (the lake is shared): the views last made first, then the tables."""
    views = [re.match(r"CREATE MATERIALIZED VIEW (\w+)", s).group(1) for name in names for s in QUERIES[name]["pondra"]]
    for stmt in [f"DROP MATERIALIZED VIEW IF EXISTS {v}" for v in reversed(views)] + [f"DROP TABLE IF EXISTS {t}" for t in ["side_input", *STREAMS]]:
        try:
            call(lead, "POST", "/sql", stmt.encode(), headers=auth)
        except RuntimeError as e:
            print(f"nexmark: {stmt}: {e}", file=sys.stderr)


def pondra(n, names, port=8290, nodes=None, peaks=False):
    """One Pondra node on a temporary lake, or, with `nodes` (`--pondra-nodes`: a running cluster's HTTP addresses), that cluster:
    DDL and the reads to its leader, the appends dealt round-robin over all its nodes, each node its own producer per stream
    (`nexmark-{s}-{run}-{i}`, `run` a random tag) and seq counter, so exactly-once seqs never collide (a follower takes an append and sends its flush to
    the leader, which sequences it per producer: src/server.rs `append`, catalog/src/log.rs). `peaks`: each view's runs' peak too
    (`run_peaks`), after the clock."""
    import harness
    arrow = {"content-type": "application/vnd.apache.arrow.stream"}
    asked, remote, run = list(names), nodes is not None, os.urandom(4).hex()  # (run: a cluster's producers are this run's own, see below)
    if remote:
        lake = node = None
        token = os.environ.get("PONDRA_ADMIN_TOKEN", "")
        auth = {"Authorization": f"Bearer {token}"} if token else {}
        lead = leader(nodes, auth)
    else:
        harness.A = argparse.Namespace(s3=False, port=port)
        lake = tempfile.mkdtemp(prefix="pondra-nexmark-")
        node = harness.Node(lake, port).start()
        nodes, auth, lead = [f"127.0.0.1:{port}"], {}, f"127.0.0.1:{port}"
    q = lambda s: call(lead, "POST", "/sql", s.encode(), headers=auth)
    try:
        for s in STREAMS:
            q(f"CREATE TABLE {s} (" + ", ".join(f"{c} {t}" for c, t, _ in columns(s, Dialect(False))) + ")")
        q("CREATE TABLE side_input (id BIGINT, label VARCHAR)")
        call(lead, "POST", "/append/side_input?producer=side&seq=1", encode(side_input(), "arrow"), headers={**auth, **arrow})
        refused = {}
        for name in names:
            for stmt in QUERIES[name]["pondra"]:
                try:
                    q(stmt)
                except Exception as e:
                    refused[name] = str(e)[:300]
                    break
        names = [x for x in names if x not in refused]
        want = model(n, names)  # (DuckDB's answers and the events, worked out before the clock starts)
        stream = events(n)
        seqs, turn = {}, {s: 0 for s in STREAMS}  # (a producer's last seq, by (stream, node); each stream's next node)

        def send(s, body, timeout=300):
            i = turn[s] % len(nodes)
            turn[s] += 1
            seqs[(s, i)] = seqs.get((s, i), 0) + 1
            producer = f"nexmark-{s}-{run}-{i}" if remote else f"nexmark-{s}"  # (a lake keeps each producer's last seq after its tables go: a run's are its own)
            call(nodes[i], "POST", f"/append/{s}?producer={producer}&seq={seqs[(s, i)]}", body, timeout=timeout, headers={**auth, **arrow})

        cpu0 = None if remote else procstat.cpu_s(node.p.pid)
        t0 = time.time()
        for s, path in stream:
            send(s, body(path))
        sent = time.time() - t0
        for s, t in closing().items():
            send(s, encode(t.select([c for c, _, _ in columns(s, Dialect(False))]), "arrow"))
        done, got = settle(names, lambda x: q(f"SELECT {QUERIES[x]['fp']} FROM {QUERIES[x]['read']}")[0], want, t0, sent)
        out = result("pondra", n, t0, sent, done, got, want, refused)
        if peaks:
            out["peak_pool_mb"] = run_peaks(q)
        if remote:
            out["nodes"] = len(nodes)
        else:
            out.update(cpu_s=round(procstat.cpu_s(node.p.pid) - cpu0, 1), peak_rss_mb=round(procstat.peak_mb(node.p.pid)))
        return out
    finally:
        if remote:
            drop_all(lead, auth, asked)
        else:
            node.kill()
            shutil.rmtree(lake, ignore_errors=True)


def run_peaks(q):
    """The most each view's runs held at once in the node's query memory, in MB: `pondra.runs`' `peak_memory` (J9), what its
    operators reserved, beside the process's RSS. A job's ok runs of a minute are one row, written a second after the minute
    ends, so this waits for the minute the last run ended in to pass."""
    time.sleep(60 - time.time() % 60 + 3)
    rows = q("SELECT routine, max(peak_memory) AS peak FROM pondra.runs WHERE peak_memory IS NOT NULL GROUP BY routine ORDER BY routine")
    return {r["routine"]: round(r["peak"] / 2**20, 1) for r in rows}


FELDERA_API = "http://127.0.0.1:8080"
# Each stream's event time with a lateness, as Feldera's own Nexmark tables have it (its benchmark/feldera-sql): the rows
# come in time order, so none is dropped, and it lets Feldera forget a window's state once the stream is past it.
FELDERA_LATENESS = "LATENESS INTERVAL 4 SECONDS"


def feldera_program(names):
    """A Feldera pipeline's SQL: the streams as `columns` gives them, q13's side input and each query's views."""
    tables = [f"CREATE TABLE {s} (" + ", ".join(f"{c} {t}" + (f" NOT NULL {FELDERA_LATENESS}" if c == "date_time" else "")
                                               for c, t, _ in columns(s, Dialect(False))) + ");" for s in STREAMS]
    return "\n".join(tables + ["CREATE TABLE side_input (id BIGINT, label VARCHAR);"] + [v.rstrip(";") + ";" for x in names for v in QUERIES[x]["feldera"]])


def feldera(n, names, api=FELDERA_API, workers=None, storage=False):
    """One Feldera pipeline of every query asked (`feldera_api`), compiled before any clock, sent the same chunks as
    Pondra but as Parquet. An answer is read by an ad-hoc query (Feldera's DataFusion over the materialized view), from
    the moment the pipeline says every row sent is in every view. `storage`: its state on disk, not only in memory."""
    import feldera_api
    refused = {x: "no Feldera SQL here" for x in names if "feldera" not in QUERIES[x]}
    names = [x for x in names if x not in refused]
    p = feldera_api.Pipeline(api, "nexmark", feldera_program(names), workers or os.cpu_count(), storage=storage)
    try:
        p.start()
        p.wait([p.push("side_input", encode(side_input(), "parquet"))])
        want = model(n, names, closed=False)  # (Feldera's windows are current, not emitted once closed)
        stream = events(n, "parquet")
        cpu0, peak = p.stats()[0], procstat.Peak(read=lambda: p.stats()[1], every=0.5)
        t0 = time.time()
        tokens = [p.push(s, body(path)) for s, path in stream]
        sent = time.time() - t0
        p.wait(tokens + [p.push(s, encode(t, "parquet")) for s, t in closing().items()])
        done, got = settle(names, lambda x: p.query(f"SELECT {QUERIES[x]['fp']} FROM {QUERIES[x]['read']}")[0], want, t0, sent)
        out = result("feldera", n, t0, sent, done, got, want, refused)
        out.update(version=p.version, workers=workers or os.cpu_count(), storage=storage, compile_s=p.compile_s,
                   cpu_s=round(p.stats()[0] - cpu0, 1), peak_rss_mb=round(peak.stop()))
        return out
    finally:
        p.drop()


def feldera_own(n, names, src, api=FELDERA_API, workers=None, storage=False):
    """Feldera's own Nexmark, its best case: its tables and queries (benchmark/feldera-sql/benchmarks/nexmark at the pinned
    tag, checked out in `src`), the events made by its own generator inside the pipeline (no ingest), timed from the start
    until the pipeline says every event is processed (`pipeline_complete`), as its runner times them. Its events aren't
    ours, so its answers aren't checked (`done_s`: processed). (Its runner, run.py, doesn't run against the
    pipeline-manager of its own tag: /shutdown is gone and /metrics changed shape.)"""
    import feldera_api
    w, nx = workers or os.cpu_count(), os.path.join(src, "benchmark", "feldera-sql", "benchmarks", "nexmark")
    text = lambda path: open(path).read() if os.path.exists(path) else ""
    tables = text(os.path.join(nx, "table.sql")).format(lateness=FELDERA_LATENESS, events=n, cores=w, batchsize=10000, folder=nx)
    have = {x: os.path.join(nx, "queries", x) for x in names if os.path.exists(os.path.join(nx, "queries", x + ".sql"))}
    refused = {x: "not in Feldera's own suite" for x in names if x not in have}
    p = feldera_api.Pipeline(api, "nexmark-own", tables + "\n".join(text(q + ".sql") for q in have.values()), w, storage=storage,
                             udf_rust="\n".join(text(q + ".rs") for q in have.values()), udf_toml="\n".join(text(q + ".toml") for q in have.values()))
    try:
        peak = procstat.Peak(read=lambda: p.stats()[1], every=0.5)
        t0 = time.time()
        p.start()
        start_s = time.time() - t0
        while not p.metrics().get("pipeline_complete") and time.time() < t0 + 7200:
            time.sleep(0.1)
        g, secs = p.metrics(), time.time() - t0
        done = {x: round(secs, 2) for x in have} if g.get("pipeline_complete") else {}
        return {"engine": "feldera-own", "events": n, "processed": g.get("total_processed_records"), "secs": round(secs, 2),
                "events_per_s": round(n / secs), "start_s": round(start_s, 2), "done_s": done, "wrong": {x: "not processed in 2 h" for x in have if x not in done},
                "refused": refused, "checked": False, "version": p.version, "workers": w, "storage": storage, "compile_s": p.compile_s,
                "cpu_s": round(g.get("cpu_msecs", 0) / 1000, 1), "peak_rss_mb": round(peak.stop())}
    finally:
        p.drop()


def flink(n, names, venv=os.environ.get("FLINK_PYTHON", "/home/claude/venv-flink/bin/python"), check=False, state="rocksdb", remote=None, parallelism=None, alone=False):
    """All the queries over one source (`flink_nexmark.py`), and with `alone` each by itself first. `remote`: a running cluster's REST address
    (`--flink-remote`), whose slots are `parallelism`; else a MiniCluster in this machine's Flink."""
    here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flink_nexmark.py")
    d = Dialect(True)
    spec = {"counts": counts(n), "streams": {s: [(c, t, sql) for c, t, sql in columns(s, d)] for s in STREAMS},
            "queries": {k: QUERIES[k]["flink"] for k in names}, "side_input": [[i, f"label-{i % 97}"] for i in range(10000)], "check": check,
            "alone": alone, "state": state, "managed": f"{max(ram_gb() // 3, 1)}g", "remote": remote, "parallelism": parallelism}
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(spec, f)
    # Flink's heap, unless JVM_ARGS says otherwise (flink_nexmark.py says why): two thirds of the machine's memory with
    # state on the heap, a third with RocksDB, which has another third as managed memory. (A cluster's memory is its own.)
    jvm = {} if remote else {"JVM_ARGS": os.environ.get("JVM_ARGS") or f"-Xmx{max(ram_gb() * (2 if state == 'heap' else 1) // 3, 1)}g"}
    r = subprocess.run([venv, here, f.name], capture_output=True, text=True, timeout=7200, env={**os.environ, **jvm})
    os.unlink(f.name)
    lines = [l for l in r.stdout.splitlines() if l.startswith("{")]
    return json.loads(lines[-1]) if lines else {"engine": "flink", "error": r.stderr[-2000:]}


def ram_gb():
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") >> 30


def check_streams(n):
    """Flink's rows of each stream == DuckDB's: counts, sums and lengths of every column."""
    import duckdb
    got = flink(n, [], check=True)
    want = {}
    for s in STREAMS:
        d = duckdb.connect()
        d.register("t", duck_rows(s, 0, counts(n)[s]))
        cols = columns(s, Dialect(False))
        parts = ["count(*)"] + [f"sum({c})" if t == "BIGINT" else f"sum(length({c}))" for c, t, _ in cols if t != "TIMESTAMP"] + \
                [f"sum(epoch_ms({c}) // 1000)" for c, t, _ in cols if t == "TIMESTAMP"]
        want[s] = [int(v) for v in d.execute(f"SELECT {', '.join(parts)} FROM t").fetchone()]
    return {"engine": "flink", "check": {s: {"flink": got.get("check", {}).get(s), "duckdb": want[s], "same": got.get("check", {}).get(s) == want[s]} for s in STREAMS},
            "error": got.get("error")}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=10_000_000)
    ap.add_argument("--engines", default="pondra,flink")
    ap.add_argument("--only", default=",".join(QUERIES))
    ap.add_argument("--alone", action="store_true", help="each query by itself too (Pondra, Feldera: after all of them at once, a node or pipeline each)")
    ap.add_argument("--check", action="store_true", help="Flink's streams against DuckDB's rows, then stop")
    ap.add_argument("--flink-state", default="rocksdb", choices=["rocksdb", "heap"], help="where Flink keeps state (rocksdb: as Flink's own Nexmark setup)")
    ap.add_argument("--flink-remote", metavar="HOST:PORT", help="Flink: a running cluster's REST address (flink.sh's JobManager, port 7121), not a local MiniCluster")
    ap.add_argument("--flink-parallelism", type=int, help="Flink: the job's parallelism (a local run's default is 2; a cluster's is its slots, required with --flink-remote)")
    ap.add_argument("--chunk", type=int, default=CHUNK, help="events a request (Feldera's manager gives up on one after 30 s: 100M events with its state on disk needed 100000)")
    ap.add_argument("--feldera-api", default=FELDERA_API, help="Feldera: a running pipeline-manager's address (tools/cloud/feldera.sh)")
    ap.add_argument("--feldera-workers", type=int, help="Feldera: a pipeline's worker threads (default: this machine's cores)")
    ap.add_argument("--feldera-own", metavar="DIR", default=os.path.expanduser("~/feldera-0.392.0"),
                    help="feldera-own: a checkout of Feldera at the pinned tag (tools/cloud/feldera.sh src)")
    ap.add_argument("--feldera-storage", action="store_true", help="Feldera: state on disk too (its advice for state bigger than memory)")
    ap.add_argument("--pondra-nodes", metavar="HOST:PORT,...", help="Pondra: a running cluster's HTTP addresses (port 8080), not one local node; PONDRA_ADMIN_TOKEN is sent to each")
    a = ap.parse_args()
    CHUNK = a.chunk
    if a.flink_remote and not a.flink_parallelism:
        ap.error("--flink-remote needs --flink-parallelism (the cluster's slots)")
    names, nodes = a.only.split(","), (a.pondra_nodes.split(",") if a.pondra_nodes else None)
    if a.check:
        print(json.dumps(check_streams(a.events)), flush=True)
        sys.exit(0)
    run = {"pondra": lambda ns: pondra(a.events, ns, nodes=nodes, peaks=a.alone and len(ns) == 1),
           "feldera": lambda ns: feldera(a.events, ns, a.feldera_api, a.feldera_workers, a.feldera_storage),
           "feldera-own": lambda ns: feldera_own(a.events, ns, a.feldera_own, a.feldera_api, a.feldera_workers, a.feldera_storage),
           "flink": lambda ns: flink(a.events, ns, state=a.flink_state, remote=a.flink_remote, parallelism=a.flink_parallelism, alone=a.alone)}

    def guarded(e, ns):
        """An engine's run, or what stopped it (the other engines still run)."""
        try:
            return run[e](ns)
        except Exception as x:
            return {"engine": e, "error": f"{type(x).__name__}: {x}"[:2000], "done_s": {}, "wrong": {}, "refused": {}}

    for e in a.engines.split(","):
        out = guarded(e, names)
        if a.alone and e != "flink":  # (Flink runs each alone in its own driver, flink_nexmark.py; Feldera's own suite each in a pipeline)
            each = {k: guarded(e, [k]) for k in names if k not in out["refused"]}
            out["alone_s"] = {k: r["done_s"][k] for k, r in each.items() if k in r["done_s"]}
            out["alone_cpu_s"] = {k: r.get("cpu_s") for k, r in each.items()}
            out["alone_peak_mb"] = {k: r.get("peak_rss_mb") for k, r in each.items()}
            if e == "pondra":  # (and what its views' runs held at once, their operators' reservations: `run_peaks`)
                out["alone_peak_pool_mb"] = {k: r.get("peak_pool_mb") for k, r in each.items()}
            out["wrong"].update({f"{k} alone": r.get("error") or r["wrong"].get(k) or r["refused"].get(k) for k, r in each.items() if k not in r["done_s"]})
        print(json.dumps(out), flush=True)
