# Tests: what each check covers

Run the ones your change touches before and after it; CI runs what a change touches (`tools/impact.py`).

```bash
cargo build --release
cargo test --release --lib [filter]     # unit tests (the tests are the library's; --bin pondra runs none)
python3 tools/quick.py [name…]          # the same, unoptimised, for the loop of a change: one build for every worktree, kept between builds; a name no test has is refused
python3 tools/harness.py all            # upsert, fence/split-brain, bulk insert, reader, crash, load
python3 tools/gates.py [--prepare]      # the gates (sqllogictest, TPC-H SF1 vs DuckDB, vs Postgres, Nexmark): a row in logs/gates/README.md; exit 1 on a drop
python3 tools/harness.py guarded        # open nodes and pages from other sites, the row doors and the nodes' routes by grant, a forwarded change as its user, .py files an admin's
python3 tools/harness.py served         # a lake's store over HTTP (pondra://host:port, --serve-store): followers never lead, wait for their holder, and refuse by name
python3 tools/surface.py --bin target/release/pondra --check docs/surface.json   # what 1.0 keeps (ADR-068): reports until the freeze, then fails on a name added or gone
python3 tools/harness.py safety         # panics answered as errors, TLS at every door, mutual TLS, the audit log, quotas
python3 tools/harness.py owned signed guesses   # a program's node answers only it; a lake served with tokens stays signed; failed sign-ins limited per address and name
python3 tools/harness.py sealed         # the admin token as the master key: sealed from the first write, across nodes, rotation, the nodes' key refused
python3 tools/harness.py first          # a node on the network with no token makes the lake's first user and prints its token once; pondra token; a follower answers no one
python3 tools/harness.py sso          # tokens from a provider at every door (409, 410): refusals, USERS 'any', claimed roles, keys fetched at most once a minute
python3 tools/harness.py sso_flow     # the browser's and pondra login's way in (411): kinds apart, the command line's confirmation, HTTP/2, starts that ask the provider nothing
python3 tools/harness.py sso_pg         # psql 18's sign-in through a provider (POSTGRES 'oauth', OAUTHBEARER): told where it is, a token in, refusals, one way a connection
python3 tools/harness.py keycloak       # single sign-on against a real Keycloak (PONDRA_KEYCLOAK): tokens at every door, realm roles, the console's flow, pondra login, psql 18
python3 tools/node_check.py             # a node stopped once it serves, or while it starts, gives its term back: the next leads at once
python3 tools/per_node_check.py         # every static said to outlive a node; no task Node::stop can't end; settings only through env.rs; calls between members only through the node's dial
python3 tools/size_check.py --bin <pondra> --platform linux-x64   # the shipped program within its budget (tools/size-budget.txt): its bytes and its gzip download; more raises the budget there, saying why
cargo test --release --test node_twice  # two lakes in one process, one after the other: nothing of the first in the second
cargo test --release --test node_library       # a node in process: takes over in place, a vital loop's panic answered as 57P03, opened again
python3 tools/inprocess_check.py --lib <pondra_lib> --bin <pondra> [--bench]   # pondra.open() in Python and open() in Node and Bun: every way in, 50 opens, a fork, a process gone without close; --bench: open, idle memory, 10 M rows into pandas against local() and DuckDB
python3 tools/forms_check.py [--form page,memory] [--only keys] --bin <pondra> --lib <pondra_lib>   # tests/forms/*.slt on the server, three nodes, in process on a folder and in memory, and the page (web/pkg): the same answers, or a refusal docs/forms.json lists
python3 tools/fuzz_doors.py --secs 60   # malformed input at HTTP, SQL, Postgres, Kafka and Flight: the node stays up
python3 tools/resilience_check.py [storage cutoff clients doors disk cache server cli]   # every mode under failure: a failing bucket (faulty_s3.py), a cut-off leader, clients and doors through kills, full disks, pondra sql killed
python3 tools/upgrade_check.py [lakes|format|drain|rolling|all] [--s3]   # every release's lake since 0.22 opens and answers as it did; newer formats refused; drains (a leader on a bucket with --s3); a rolling upgrade under load
python3 tools/soak.py --minutes 10 [--hours 24] [--s3]                   # C4: steady ingest, nodes stopped and killed, memory, the log, commits on a timeline
python3 tools/sharing_check.py [--s3]   # shares read by the delta-sharing client (its own venv: it pins pandas < 3) and another Pondra == the provider's rows; refusals; the audit log
python3 tools/environments_check.py [--s3]   # CREATE DATABASE dev CLONE prod: no file copied, ids kept, writes apart, prod's merges and purges under it, REFRESH, DROP lets go; Layout B: two servers, ci init, a pull request's branch on dev from prod (--across: sealed keys, leases, the lent key)
python3 tools/git_check.py              # Git folders against a stand-in GitHub: checkout, status, commit (some paths, all), pull, a conflict refused, a new branch, a pull request; refusals
python3 tools/project_check.py          # pondra init, plan, apply, test, export, branch, switch, diff against a lakes server: migrations once (recorded in a new database, seeds loaded), drift, renames refused, a failed test, a stale plan, one owner per object, apply to test, prod and local, a project held to its schemas, --watch, ci init with a stand-in gh
python3 tools/history_check.py   # DROP/UNDROP, retention, PURGE, Delta; AT (VERSION | TIMESTAMP | OFFSET) == a model of 13 states; RESTORE; CLONE (no copy, apart, merges and drops); refusals
python3 tools/deploy_check.py                  # the image and compose; add python, chart, helm (kind), service: deploy.yml runs them all
python3 tools/harness.py versions       # every file keeps its versions: listed, read, restored, after a delete, retention, old notebooks
python3 tools/harness.py stopped        # a run whose node was killed under it: stopped, not running for good
python3 tools/harness.py scripts        # IF, CASE, loops, handlers, RETURN, EXECUTE IMMEDIATE: errors at their line, scopes, a job run twice writing once, Postgres's protocols
python3 tools/harness.py use            # USE and SET search_path: every door with a session, the cache, writes and DDL, views, tasks, another database, refusals, three nodes
python3 tools/harness.py variables      # DECLARE $x, $x = …, SET VARIABLE, getvariable: sessions, Postgres, procedures, file runs, db.vars, pondra.parameters
python3 tools/harness.py hot            # hot columns skip batches by their ranges (a time range, a top-N either way, a key); NULL filters == the model; merged files leave memory
python3 tools/harness.py backpressure   # writes wait for tiering past --backlog, and never while a view's run holds the lock tiering needs
python3 tools/harness.py memory         # 240 small commits a second, no reader: the node's threads stay few and its own memory doesn't run away
python3 tools/harness.py pace           # a writer's acks beside 64 querying clients stay near its acks alone (queries on their own runtime)
python3 tools/harness.py tails          # a table's log tail kept between queries: reads == a model while rows land, a transaction's snapshot, a column added, tiering
python3 tools/harness.py answers_big    # big answers in pieces in every format == whole, an answer past the node's memory refused (53200), query turns (53300)
python3 tools/backup_check.py           # BACKUP DATABASE twice (the second copies what is new), the source deleted, the backup served and restored (newest and --at the first run) == models, writes refused at every door, a run killed half way, a branch's backup, pondra backup/restore with no node, a dropped table kept, a bucket reached by its secret
python3 tools/harness.py loads          # COPY INTO: each file once a version, through retries, two nodes, a kill; pondra.loads; renames, clones
python3 tools/harness.py minmax         # a global min/max over 24 files skips no row its other answers need (an expression, NULLs so far, FILTER); a wide top-N's answer
python3 tools/harness.py history        # pondra.history: every door's statements, slow ones' plans and three nodes' traces, the rate, off, who reads what
python3 tools/harness.py plans          # EXPLAIN's expected rows, history's fingerprint, plan_id, version, reads, writes, misestimate; what a run learned and pondra.learned
python3 tools/harness.py learn          # the planner uses what runs learned: the join order from a measured filter, on another node too; no slower; the bar; three nodes alike; a restart
python3 tools/harness.py finishes       # GROUP BY views with avg, stddev, HAVING, ORDER BY/LIMIT == ad hoc: changes, EMIT FINAL, a restart, three nodes
python3 tools/harness.py bykey          # views kept by key (median, count(DISTINCT), string_agg, windows within keys) == ad hoc: changes, flows, a restart, three nodes
python3 tools/harness.py refreshed      # views run whole (ORDER BY … LIMIT, windows, joins, now() with a lag) == ad hoc: changes, flows, a restart, three nodes
python3 tools/harness.py friendly       # DuckDB's spellings (PIVOT, COLUMNS, lambdas, ASOF … ON, SUMMARIZE, samples, …) == DuckDB's answers; spread, Postgres, views
python3 tools/harness.py sequences      # nextval on three nodes (every value once), identity columns from every door, ALWAYS, owned sequences, a leader's kill
python3 tools/harness.py enums          # CREATE TYPE … AS ENUM and ENUM('a', 'b') columns: labels from every door (22P02), casts, enum_range, ADD VALUE, RENAME, DROP while used
python3 tools/harness.py uuids          # UUID columns: every door's refusals (22P02), Postgres's spellings, uuidv7, pg_typeof, psycopg/asyncpg/SQLAlchemy as uuid.UUID, COPY, CTAS, ALTER TYPE
python3 tools/harness.py constraints    # UNIQUE from every door and three nodes at once (23505), NOT ENFORCED facts, ADD/DROP CONSTRAINT, SHOW CREATE, the Postgres catalog
python3 tools/harness.py pkey           # a plain INSERT of a held key: 23505 at every door, two nodes at once, transactions and savepoints, upserts still upsert, CTAS, pondra sql
python3 tools/harness.py returning      # INSERT/UPDATE/DELETE … RETURNING at every door == Postgres: ORMs (Django, SQLAlchemy), keys, UNIQUE, upserts, transactions, a follower, jobs (55000), grants (42501)
python3 tools/harness.py colnames       # the Postgres port names answer columns as Postgres 16 does, three protocols, rows == HTTP's
python3 tools/harness.py remembered     # the Postgres port's remembered answers: once for identical asks, a commit, transactions, now(), temp tables, settings, grants, one cache with HTTP's Arrow
python3 tools/harness.py reached        # a reader's temporary secret reaches only public addresses (names as they resolve, redirects); scopes on a boundary
python3 tools/harness.py sqla           # Postgres's catalog over HTTP (?catalog=postgres) == the port's; a user's grants in pg_class and information_schema
python3 tools/sqla_check.py --bin <pondra> --lib <pondra_lib> [--postgres <url>]   # SQLAlchemy (ORM, Core, inspector, pandas, Alembic) and pondra.dbapi on every door == Postgres 16
pytest python/dbt-pondra/tests           # dbt's adapter suite and the adapter's own (PONDRA_BIN: the node)
python3 tools/serve_bench.py --tpch ~/tpch/sf1 [--cache] [--door pg] [--writes] [--alone 35]   # serving like Lakehouse//RT: TPC-H SF1 under 50 to 400 clients, answers == DuckDB's
python3 tools/harness.py registry       # pondra.objects, SHOW CREATE of every kind run again after a drop, COMMENT ON through renames, CREATE OR ALTER TABLE, GET /kinds
python3 tools/harness.py find           # pondra.parts and pondra.find at every door (HTTP, Postgres, MCP, Python, JavaScript), as each user may see them; 1,000 tables and 200 views
python3 tools/harness.py measures       # measures in views: the query's own grain, BI's sum(m), three nodes, Postgres, frames, refusals, cost against the hand-written GROUP BY
python3 tools/harness.py agents         # the agent benchmark without a model: each shop question's gold SQL on Pondra == DuckDB == Postgres as the scorer reads answers, the agent loop with a scripted model, and saved answers replayed (tools/agent_bench.py; a model run: agent-bench.yml)
python3 tools/harness.py facts          # a view's PRIMARY KEY, UNIQUE and FOREIGN KEY NOT ENFORCED: parts, ALTER VIEW, SHOW CREATE again, OR REPLACE, Postgres's catalog, refusals
python3 tools/random_sql.py --queries 100000 # random queries: one node == DuckDB, every tenth == three nodes, each split three ways by a condition (TLP)
python3 tools/random_views.py --rounds 300 # random writes under materialized views of each way they are kept (rows, by key, whole; windows kept once at a lake's end): each view == its query after every round (li1113/F3)

python3 tools/random_fields.py --secs 60 # random queries and views over JSON paths and STRUCT fields (joins, unions, GROUP BY, windows), each held against DuckDB
python3 tools/harness.py tasks          # task graphs on three nodes: AFTER, WHEN, pondra.result, retries, timeouts, SUSPEND, refusals, a failover
python3 tools/harness.py sparksql       # spark.sql / spark_sql('…') in Spark's grammar: literals, LATERAL VIEW, Spark's floor and substring, frames on top, refusals
python3 tools/harness.py flows          # views of views in one commit, rollups, expectations (keep, drop, fail), changes down the flow
python3 tools/harness.py begin          # BEGIN … COMMIT from every door, read-your-writes, 40001 and retries, 25P02, SQLSTATEs
python3 tools/harness.py waits          # READ COMMITTED and row locks: waits in order, 40P01, lock_timeout, FOR UPDATE, leases, idle ends (25P03), a leader killed mid-transaction
python3 tools/harness.py autocommit     # autocommitted keyed UPDATEs from two nodes and two clients at once; a change over 10,000 rows locks none
python3 tools/harness.py round7         # the gate (PONDRA_TEST_NO_GATE=1 shows the lost update); refused key, view and merge-table changes; ON CONFLICT waits
python3 tools/bench/pgbench.py          # pgbench's own TPC-B script, 1 and 4 clients: the balances agree (--postgres: Postgres too)
python3 tools/bench/flow.py             # what a flow of 0 to 3 views costs ingest; every stage right when acknowledged
python3 tools/bench/footprint.py        # install size, start to first answer, idle memory: Pondra, DuckDB, Polars, Spark, Flink (a venv with pyspark, apache-flink)
FLINK_PYTHON=/tmp/engines/bin/python python3 tools/bench/nexmark.py --events 10000000   # Nexmark's 20 queries against Flink 2.3 (RocksDB state; --flink-state heap)
python3 tools/bench/tpch.py --data ~/tpch/sf1 --queries tools/bench/tpch-queries --engines pondra,duckdb,spark --spark-python /tmp/engines/bin/python   # Spark alone if memory is short
bash tools/cold_trace.sh                # a cold start's requests on the simulator at R2's latency, and the node's own steps
python3 tools/c5_check.py               # the bucket's limits: a 10 writes/s bucket, 240 INSERTs at once, the inbox's bell
python3 tools/harness.py crash --runs 3 --batches 60 --size 50000   # kill -9 + injected crashes, 9M events
python3 tools/cluster.py users --secs 30      # 64 writers + 16 readers: 0 torn reads, 0 lost
python3 tools/cluster.py failover --secs 45   # 2 leader kills; task state == inline view == model
python3 tools/cluster.py latency [--load 4]   # event -> view row on another node
python3 tools/harness.py serverless            # pondra sql INSERT with and without a leader, 4 at once, a retry
python3 tools/open_check.py                    # Delta + Iceberg: 8 outside readers (REST catalog included) == Pondra
python3 tools/freshness.py [--flag ack=replicated]  # head to head: nodes, pondra sql, Delta, Iceberg
python3 tools/harness.py clients               # SQL writes, Python client, Postgres drivers, tokens, inbox, attach, vectors, MCP
python3 tools/harness.py kafka                 # Kafka producers/consumers/groups (librdkafka, kafka-python), Debezium, SASL
python3 tools/harness.py alter                 # ALTER TABLE ADD COLUMN under load, 6 outside readers follow
python3 tools/harness.py windows               # event-time windows closed by the data's time, emitted once, late rows, a leader restart
python3 tools/harness.py sessions              # session windows emitted once, whole; late rows; a leader restart
python3 tools/harness.py asof                  # ASOF JOIN over a stream (a view), ad hoc, over Postgres; refusals
python3 tools/harness.py sums                  # sum(DOUBLE) == math.fsum, whole, grouped, windowed, on every node; avg(DECIMAL) rounded == Python's Decimal
python3 tools/harness.py schemas               # schemas, three-part names, attached lakes, DDL, stored and materialized views, drops
python3 tools/harness.py changes               # UPDATE/DELETE/MERGE vs a model on 3 nodes: row ids, views, change feed, purges, Delta, spread
python3 tools/harness.py deal                  # a keyed table's and a view's first tiering round on 3 nodes: deleted keys stay deleted
python3 tools/harness.py guard                 # a query spreads only when it pays (PONDRA_LINK: a slow link keeps it on one node); measured times decide after
python3 tools/harness.py files                 # one-row INSERTs: one Parquet file, one object write each; the catalog's WAL cleared; pondra sql INSERTs not rewritten
python3 tools/harness.py layouts               # PRIMARY KEY + partition_by + cluster_by: rows moving between days vs a model; delta-rs
python3 tools/harness.py clusters              # cluster_by over two columns: row groups narrow in both (Hilbert order)
python3 tools/harness.py copies                # COPY FROM STDIN (text, CSV, binary), TO STDOUT (text, CSV, binary); the ADBC Postgres driver
python3 tools/harness.py streams               # a stream join over two nodes and a restart vs a model; sliding windows vs a model
python3 tools/harness.py columns               # RENAME/DROP COLUMN, a name added again, widened types under streaming vs a model; 4 outside readers
python3 tools/harness.py fills                 # views filled from existing rows while rows stream in, made again, through a leader restart
python3 tools/harness.py dedup                 # a keyed table deduplicated by event time (order_by) vs a model; SELECT * without _deleted
python3 tools/harness.py procedures            # macros, SQL and Python procedures, scripts, parameters, sent rows: rights, depth, 3 nodes, Postgres, MCP, pondra run
python3 tools/harness.py functions             # CREATE FUNCTION (SQL, Python), workers, spread, notices at every door, mail (aiosmtpd), secrets, run log, tasks through failover, speed
python3 tools/harness.py names                 # read_*/write_* names == the tools' fallbacks; dataframe-api.md's table runs; Delta/Iceberg folders (delta-rs, PyIceberg)
python3 tools/harness.py answers               # WITH (cache = '…'): reused within the lifetime, by definition and arguments, only after success
python3 tools/harness.py writes                # PyIceberg (and Pondra) append through the Iceberg REST catalog: once, row ids, 409 + retry, views, refusals
python3 tools/harness.py live                  # live queries: an answer per change of its tables, none for others, gone when closed; JavaScript
python3 tools/harness.py temps                 # TEMP tables and views on 3 nodes: every statement, sessions (HTTP, Postgres, procedures), spread, idle end
python3 tools/harness.py across                # UPDATE/DELETE/MERGE on an attached lake from a follower of another: sent rows, a file, a temp table, no leader
python3 tools/harness.py catalogs              # AWS Glue, S3 Tables and REST catalogs that vend credentials: rows == PyIceberg's, the vended key reads nothing else, refusals, USAGE
python3 tools/harness.py outside               # files on S3 and HTTP (moto): globs, CSV, JSON, Hive folders, spread, COPY … TO (spread too), secrets, who may read
python3 tools/harness.py clouds                # GCS (sim_gcs.py) and Azure (Azurite) lakes and files: failover, COPY, a file changed beside a lake
python3 tools/harness.py kafkas                # Apache Kafka 4 (~/kafka_2.13-*) and a Pondra node's port: topics as tables, COPY to a topic, feeds through kills, SASL
python3 tools/formats_check.py --spark ~/venv-spark/bin/python   # Delta/Iceberg by Spark 4, delta-rs, PyIceberg == Pondra; attached, REST, INSERT, spread; Spark appending through Pondra's catalog
python3 tools/bench/files_tpch.py --data ~/tpch/sf1-bench        # TPC-H from files (local, S3) against the lake's own tables
python3 tools/files_s3_check.py                # files in a real bucket (R2): a glob, the cache by version, a file changed, COPY there
python3 tools/slt_check.py --slt <datafusion>/datafusion/sqllogictest/test_files [--nodes 3]   # DataFusion's sqllogictest: pass rate, failures grouped (D1)
python3 tools/frames_check.py                  # pondra.frame == Polars (26 pipelines); one question asked 10 ways; a sort kept through steps
python3 tools/js_frames_check.py --bin target/release/pondra   # JavaScript's frames == Python's (the same SQL text and rows), its reads and writes, and the client's calls next to Python's
python3 tools/statements_check.py               # each statement's method: Python's text == JavaScript's, a node takes it, and none is without a method or a reason
~/venv-spark/bin/python tools/spark_check.py   # pondra.spark == PySpark 4.0.1 (55 pipelines, files and UDFs among them: values and column names)
python3 tools/bench/tpch_frames.py --data ~/tpch/sf1-bench   # TPC-H: SQL == frames == PySpark code, 22 of 22
python3 tools/bench/nexmark.py [--events 4000000] [--alone] # Nexmark's 20 queries: Pondra (== DuckDB) and Flink 2.3 (venv-flink)
python3 tools/bench/fluss_bench.py --fluss ~/fluss-1.0.0  # Fluss 1.0 side by side: start, memory, appends, acks, freshness, scans, upserts, lookups (pip install pyfluss==1.0.0)
python3 tools/smoke.py target/release/pondra   # what CI runs on Windows, macOS and Linux (stdlib only)
python3 tools/anywhere_check.py --bin <pondra> --dist dist [--docker]   # shell, local(), kill -9, wheel, npm, notebook; glibc 2.17 + Ubuntu 22.04
python3 tools/bench/repeat.py --data ~/tpch/sf1-bench --query 15 --runs 20 [--hot]   # one query many times vs DuckDB
python3 tools/bench/ab_compare.py --a OLD_BIN --b NEW_BIN --data ~/tpch/sf1   # two builds side by side on TPC-H, queries alternating, both load orders: B/A wall and CPU, answers equal
python3 tools/bench/outside_append.py            # what another engine's append costs the node (ADR-028's copy; ADR-029's before/after)
python3 tools/asof_check.py                    # ASOF JOIN == DuckDB's: 4 directions and more, one node and 3, 4 ways of planning
python3 tools/stream_check.py                  # one stream, window + session + as-of views: every click once; clicks/s; emission delay
python3 tools/harness.py scale                 # partitions, manifests, 29 spread query shapes (joins of every kind, subqueries, CTEs, key ranges) == one node, memory limits
python3 tools/shuffle_spill.py                 # a shuffle bigger than memory, a node killed mid-query, the scratch freed
python3 tools/join_order.py --lake <tpch lake> # the same queries written badly: same answers, no slower
python3 tools/spread_tpch.py --expect 22 [--broadcast-mb 0]  # TPC-H SF1 on 3 nodes == one node; 22 of 22 spread either way, 13-14 by key ranges
python3 tools/skew_check.py                     # a hot join key: same answers, the busiest node's work shared out
python3 tools/harness.py flight                # Arrow Flight (pyarrow) and Flight SQL (ADBC): exactly-once DoPut, SQL, the log stream
python3 tools/metadata_bench.py [--files 1000000]   # a million files: commits, pruning, a restart, 3 nodes
python3 tools/plan_bench.py [--files 100000] [--versions 1000]   # Iceberg scans planned on the server vs PyIceberg's own planning
python3 tools/flight_bench.py                  # Flight in, out, and the log as a stream
python3 tools/kafka_bench.py [--flag ack=replicated] [--kafka ~/kafka_2.13-4.3.1]   # Kafka ingest throughput and latency, 3 nodes; --kafka: the same producers into an Apache Kafka broker
python3 tools/kafka_bench.py --s3 --steady 30 [--nodes 3]   # a steady 30 MiB/s through the Kafka port: the bucket's requests a second by class and dollars a month on S3 and R2
python3 tools/mcp_client.py --url http://127.0.0.1:8080/mcp   # the official MCP SDK (pip install mcp) against a node
python3 tools/keyed_bench.py                   # keyed-table compaction: bytes written, correctness
python3 tools/cluster.py race | isolate | split | spread
python3 tools/bench/run.py batch 20000000     # ENGINES=pondra,spark,flink
python3 tools/bench/singlenode.py prepare --data ~/tpch/sf1   # tpchgen-cli output -> the bench copy
python3 tools/bench/singlenode.py run --data ~/tpch/sf1-bench --sf 1   # vs DuckDB, Polars, Daft, Bodo
python3 tools/serve_bench.py --keys 2000000   # serving: point lookups and dashboard queries
```

The Python tools need `pip install -r tools/requirements.txt` (Python 3.11; the versions the
suite last passed with). `harness.py` exits non-zero when any section answers false, in `all` too. `.github/workflows/build.yml` builds what a release ships (which platforms when: below):
the dist profile (Linux with zig, for glibc 2.17), each tried there
(`smoke.py`), packaged and its packages tried (`tools/try_packages.sh`; the Linux wheel on CentOS
7 and Ubuntu 22.04 too). Linux x64's packages are tried in a job of their own (`tried`, with the size,
the startup and the release's npm publish, `tools/npm_publish.sh --dry-run`), beside the jobs that run
`harness.py all`, `frames_check.py` and a failover on the same binary. A tag's `release.yml` builds nothing: it waits for that commit's build
run, refuses one that failed or a tag that isn't Cargo.toml's version, and publishes the run's
packages (a minute or two). `cluster-bench.yml`'s default binary (`ci`) is that run's too.
A pull request's push runs CI only when the pull request is labelled: `ci` builds linux-x64 with
the suite and the tests after it, and a pull request merges once that passes (the owner,
2026-10-16); `full-ci` adds the other platforms but macOS Intel, for a change that wants them
first. `train` is for a pull request whose touched checks passed in its lane's sandbox: the merge
train (`tools/train.py`, `train.yml`) merges up to six of them onto the branch `train`, runs CI once
for all, and moves main to its tip when that is green (merge commits); a red train runs its failed
jobs again, then is halved until the pull request that broke it is sent back with a comment. One
that changes `.github/workflows/` or the version takes `ci`. A pull request's linux-x64 is built in
the release profile (packages `pr-linux-x64`), the page's module compiles the crate without
`server`, and what ships is built on main. Main builds Linux, x64 and arm64, on its newest commit (a push waits while a run goes,
and drops one that waited before it), macOS arm64 and Windows once a night, and every platform, tuned as a release
is, on a version commit, a push to a `release/` branch, or by hand (`release.yml` publishes no other), with deploy.yml when what it tries changes; a platform that
fails there is commented on the pull request it came from, and that lane fixes it at once. Never
turn on auto-merge before its run starts. Three pull requests' runs go at once (ci-slots.yml; the
account's runners are shared with the owner's other work, 2026-10-16; three on GitHub Pro, 2026-10-17;
the repository variable `CI_SLOTS` changes it), and a run does only what its
change touches (build.yml's `plan`: a change no check reads runs nothing; one that leaves the crate
alone skips its unit tests). Within that, a pull request's own `ci` run (not the train's, not main's, not `full-ci`)
runs only the harness sections, suite checks, upgrade steps and resilience parts its changes can reach:
`tools/impact.py` takes each changed line to the function it is in and runs the units that ran that function on
main's coverage map (`impact.yml`, nightly: the program built with coverage runs every unit, `tools/cover.py`), and
anything it can't place (a public const, a macro, a file main added since the map, a check's helper) runs every unit.
The run's summary says what it picked and why. The train runs every check before main has the change. A new harness
section always runs on its pull request; `full-ci` runs everything.

Add `--s3` to any of them with a simulated-R2 bucket to see the object-storage behaviour:

```bash
python3 tools/sim_r2.py --port 9000 &   # moto + R2-like latency (PUT p50 197 ms, GET p50 100 ms)
export AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
       AWS_REGION=auto AWS_ALLOW_HTTP=true PONDRA_BUCKET=testbucket
python3 -c "import boto3; boto3.client('s3', endpoint_url='http://127.0.0.1:9000', region_name='us-east-1').create_bucket(Bucket='testbucket')"
python3 tools/harness.py crash --runs 3 --batches 150 --s3
python3 tools/cluster.py failover --s3 --flag ack=replicated   # recovery of acked-but-not-durable commits
```

**A tiering failure is silent in the correctness tests** — reads stay correct, the log just stops
draining — so it shows up as a throughput drop in `tools/bench/run.py live` (and as
`tiering:` or `compaction:` on the leader's stderr (once while it repeats; a slow step's `slow tiering:` or `slow compaction:` line too) and `pondra_background_failures_total{job="tiering"}`), not as a test failure. `harness.py tiering`
checks the log drains and the file count stays bounded; watch the live benchmark for the rest.

**`failover` and `users` are the tests that catch read-consistency bugs.** `failover` fails about
1 run in 8 when something is wrong — run it 15–20 times before believing a fix. `users` caught the
round-6 mirror bug in 4 of 5 runs; run it at least 5 times after touching `store.rs`.
`crash --size 50000` is the one that catches "the leader can see its own in-flight writes" bugs.
`open_check.py --rounds 1250` is the one that catches slow tiering rounds (and Delta log and
Iceberg snapshot cleanup). Any change to replication or recovery: `users` and `failover` with
`--flag ack=replicated`, locally and with `--s3` on simulated R2, several runs each.

Practical notes for an agent working here:

- **How a thread works (the owner, 2026-10-09).** Its Opus designs, plans, orchestrates and reviews;
  coding and small tasks go to Haiku workers with clear, specific instructions (the files, the
  change, the check to run), and the thread reviews every result against its plan, and checks the
  work itself, before it lands. A Fable worker only as an advisor, on a genuinely hard call. At most
  two or three threads at once. Planned work, a robust core and the APIs come first and the UI at
  the end, so build APIs flexible and reliable enough that a UI is easy to build and fix. Fast and
  token-lean, still well tested, reviewed and bug free.
- **Small pieces, each brief reviewed first (the owner, 2026-10-16).** A thread works in small pieces.
  Before a brief goes to a Haiku worker, a separate Opus reviewer, given only the brief and the code it
  touches, checks that it is flawless and keeps the principles (modular, flexible, fast and light, one
  part reused wherever it is needed, easy to change); the thread fixes the brief first. Workers run side
  by side, each on a small branch off the thread's task branch; the thread reviews each result as hard,
  and merges it into the task branch only when it is right. CI runs on the task branch as a whole, not
  on each piece, and the thread works on the next piece while it runs. Token-lean, the highest quality,
  and fast: all three.
- Never rebuild the binary while a test suite is running (tests exec `argv[0]` when a node restarts).
- Test runs delete their lakes when they exit (`harness.new_lake`; `--keep` or `PONDRA_KEEP=1`
  keeps them). The owner's R2 free tier is 10 GB: after R2 runs, `tools/clean_bucket.py --bucket
  … --newest 3` leaves only the newest three lakes.
- Kill leftover nodes with `pgrep -x pondra` (never `pkill -f` or `pgrep -f <script name>`: it
  matches your own shell) and clean `/tmp/pondra-*/` afterwards, or the disk fills up. The SSD
  tier's default folder `/tmp/pondra-cache/` goes with it.
- Node stderr goes to `/tmp/pondra-<port>-<id>.stderr`; that's where "restarting to rejoin",
  "slow tiering" and panics show up.
