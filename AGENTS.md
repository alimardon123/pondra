# AGENTS.md — working on Pondra

Read this first, then `README.md` (what it does), `docs/adr-005-every-node-writes.md` (why it
works this way) and `docs/adr-028-one-vocabulary-and-open-writes.md` (the latest round;
`docs/adr-029-anyones-compute-one-catalog.md`, phase 1 built in round 27, phase 2 in round 28).
`docs/adr-068-what-1-0-keeps.md` says what 1.0 promises to keep, and `docs/adr-061-pondra-in-your-process.md`
how the crate is a library under the program. `docs/prototype-status.md` has the measured numbers and what's left.

## What this is

**Pondra** is one Rust binary that is a streaming store, a lakehouse and a SQL engine at once.
Object storage (a local directory, S3, R2, MinIO) holds *all* the state: there is no Postgres, no
ZooKeeper, no Kafka, no JVM. Start the same binary on several machines pointed at the same bucket
and they form a cluster. Goal: replace Kafka + Flink + Spark + a metastore for the common jobs,
and compete with Databricks / Snowflake / Fluss on simplicity and cost.

The owner's design principles, which every change must respect:

1. **One small binary that runs anywhere**, DuckDB-like, and joins a cluster with almost no setup.
2. **As serverless as possible**: no always-on services besides the nodes themselves.
3. **SPMD, not driver/executor** (Bodo-style): every node runs the same code on its slice.
4. **No JVM, no Spark, no Flink, no Fluss needed.**
5. **Short, simple, readable code** — without losing functionality. ~82,000 lines of Rust total (the Kafka protocol is 1,300 of them; other engines' formats, Kafka's client side and files anywhere, round 23, 4,650; Python functions, procedures on workers, the run log and tasks, round 24, 1,400; outside appends, live queries, temporary tables, answers kept and changes across lakes, round 25, 1,200; other engines' changes as written, round 28, 1,300).
   If a change makes a file much longer, look for the simpler shape first.
6. **Scale-out is the point** (the owner, 2026-09-27): running across machines is what sets
   Pondra apart from single-node engines (DuckDB, Polars, Daft, Bodo) and makes it leaner than
   Spark and Flink. No feature may slow a cluster down, add a single node everything depends on,
   or cost memory when unused; the cluster bench (3 and 6 nodes) runs every round and must hold or
   improve.
7. **Within the bucket's limits at any size** (the owner, 2026-09-30: "at PB scale we should not
   hit rate limits of S3"). Nothing may count on a bucket taking more requests than it allows:
   - fan-outs are bounded (round 29 puts them all through one request budget per node);
   - keys that many writers add start with a random part, not a time or a counter;
   - nothing lists a whole table or the bucket on a schedule;
   - no key is written more than once a second.

   Round 29 builds the budget and fixes what breaks these today: log segments named by time,
   the hourly orphan sweep's full listing, and the inbox bell (C5: invariant 182).
8. **Every round leaves it better on every angle** (the owner, 2026-09-30): faster, more
   performant, simpler, easier to use, more functional, versatile, scalable and powerful — while
   staying lightweight and efficient. The gates hold each round to it (`logs/gates/`: speed and
   SQL never drop), and the console's budget keeps the page light. The owner, 2026-10-10: whatever
   we add must be really useful and pay its way, shown with numbers before it is called done;
   what doesn't is off by default or taken out.
9. **Easy to change, replace and extend** (the owner, 2026-10-01): the platform will grow tools of
   its own (ETL on a canvas, AI agents, reports, GPUs) and parts will be swapped. Every feature is
   a part with one job behind a small surface — a registry entry (`register.*` in the console, a
   kind of object, a door, a format), not a branch threaded through other code — and works the
   same from the UI, SQL, the clients and the HTTP API. Prefer a shape a new tool can plug into
   over one that has to be edited to admit it. The owner, 2026-10-09: everything, in the code and in
   the product, is flexible and easy to change and maintain. Each thing is defined once (one
   registry, one table of names, one check at every door), so a change made in that one place
   applies everywhere, with no copies to chase. Users customize and extend the whole product
   (their own objects, functions, settings, extensions: ADR-075) as fully as the core does.
   Reliability, simplicity, performance and efficiency stay the bar, and every review holds a change
   to this. The owner, 2026-10-10: code any developer can read, change, extend and maintain later;
   the simple shape first, plain names, and no cleverness a newcomer would have to decode.
10. **Every feature through every door** (the owner, 2026-10-09): what Pondra can do, it can do from
   SQL, Python, JavaScript, the command line, HTTP, Flight, the Postgres port, MCP and the console,
   as far as a door allows (Kafka's protocol carries rows, not statements). A door that can't take
   something refuses it by name, never quietly. A new feature adds its row to the doors matrix
   (`harness.py doors`), and the promises scorecard in `docs/roadmap.md` lists where the doors
   still differ and the round that closes each gap.

## Layout

```
src/      82,000 lines of Rust in 131 files, one per concern (see the table in README.md); `lib.rs` lists
          the modules: the ones every build has (`finish`, `fsum`, `avg`, `casts`, `intervals`, `xlsx`, …: no lake, so a
          browser build shares them) and the rest under feature `server` (on by default: the node);
          `cli.rs` is the command line (its subcommands and what each starts) and `main.rs` sets the
          allocator and calls it (ADR-061); `node.rs` is a node's lake half (`stop`, `say`, the host's state) and
          `node/run.rs` a node started and stopped as an object,
          `lake_state.rs` (a lake's state, which goes with it: no node's state is a static) and `env.rs` every
          setting, from one table (ADR-061 step 2); `library.rs` a node in a host's process (its
          supervisor, restarts in place, requests to its router; ADR-061); round 25 added
          live.rs (live queries) and temp.rs (a session's temporary tables and views); round 31 vars.rs
          (SQL variables and a file's declared parameters, ADR-037, ADR-044) and script.rs (a script's
          blocks, branches, loops and handlers, ADR-045); round 26
          pg_catalog.rs (Postgres's catalog, for dbt and BI tools), dbserver.rs (`pondra serve
          --lakes`: a folder of lakes as databases), defaults.rs (NOT NULL and DEFAULT), ext.rs
          (files read by name: `read_*`, `CREATE EXTERNAL TABLE`) and console.rs + console/ (the
          console at /, ADR-032, ADR-034: index.html, console.css, and its modules — core.js the
          API, state and node; editor.js; grid.js; notebook.js; files.js the Workspace and the
          file tabs; console.js the shell and `window.pondra`; loaded when first used: more.js
          (Runs, Variables, Settings, search, choosing Python), data.js (data files), chart.js,
          plan.js, details.js and more.css, sqlfile.js (a SQL file), rename.js (renaming a file),
          tabs.js (the tabs' and the panes' menus), live.js (live queries), share.js (sharing a
          table with another company)), xlsx.rs (a download as an Excel workbook); round 32 fresh.rs (a view's plan kept from one write to
          the next); round 33 format.rs (the lake's format, ADR-039), drain.rs (stopping without
          dropping work), service.rs (`pondra server`: systemd, launchd, a Windows service;
          ADR-041), past.rs (a table's past: `AT (…)`, `RESTORE`, ADR-043; a view's, a subquery's and a CTE's, their tables' at one moment: invariant 482), attach_at.rs (a database as it was at a moment, `ATTACH shop AS nov1 AT (…)`: invariant 483), past_names.rs (its syntax, in every build) and history.rs (every
          statement a row of `pondra.history`, slow ones with plans and traces, ADR-048; requests.rs its bucket requests,
          invariant 484); round 34
          friendly.rs (DuckDB's spellings, rewritten where SQL comes in: invariant 225), objects.rs
          (one registry of every kind of object: ADR-049, invariant 227), find.rs (`pondra.parts` and
          `pondra.find`: every part of every object, and one search of objects, parts and concepts;
          ADR-065, invariant 345), measures.rs (measures in views: `sum(x) AS MEASURE m`, `MEASURE(m)` at
          the query's own grain; ADR-065 §3, invariants 346–347) and facts.rs (a view's PRIMARY KEY, UNIQUE
          and FOREIGN KEY, NOT ENFORCED; ADR-065 §2, invariant 348), backup.rs (`BACKUP DATABASE`,
          `RESTORE DATABASE`: a backup is a lake;
          ADR-070, invariants 290, 291), seq.rs (sequences and
          identity columns: invariant 234), index.rs (indexes kept as objects: invariant 235),
          constraints.rs (UNIQUE checked on the leader, other keys kept as facts: invariant 236), literals.rs
          (an INSERT's literal rows without a session or a plan: invariant 401), casts.rs (a cast to an integer
          rounds: invariant 293), sso.rs (a company's identity provider signs people in at every door, ADR-074:
          invariants 409, 410, 412), sso_flow.rs (the browser's and `pondra login`'s way in through it: invariant 411),
          types.rs (enum types: invariant 242), and shares.rs, sharing.rs and vend.rs (sharing with other companies, ADR-046: invariants
          237–239); learned.rs (what a run learned about its filters, ADR-050: invariant 244);
          environments (ADR-047): branch.rs (`CREATE DATABASE dev CLONE prod`, REFRESH: invariant
          245), apply.rs (plan, apply, test and export: a project made true in a database;
          `pondra.applies`: invariants 246–250, 279), project.rs (the command line's project commands:
          branch, switch, apply; a project's `objects/` (sequences, indexes and enum types too), `migrations/`,
          `seeds/` and `tests/`), ci.rs
          (`pondra ci init`), path.rs (`USE` and a session's search path: invariant 275), protect.rs
          (a protected database: invariant 266), sync.rs (`pondra workspace pull | push`), git.rs (Git
          folders: a workspace folder paired with a GitHub branch, ADR-060 §8: invariant 282) and status.rs
          (`pondra status` and `pondra capture`: ADR-060 §7, invariant 280); views kept current (ADR-055,
          ADR-056, ADR-059):
          finish.rs (a grouped view's last step, applied as it is read: invariant 252) and rerun.rs (a
          view that runs its query again, by key or whole: invariant 253); held.rs (what a window holds
          counts in the query memory: invariant 414); keys_below.rs (a join's keys cut the rows an aggregate under it
          groups: invariant 437); reuse.rs (a subplan that appears more than once alike runs once: invariant 477); eager.rs (a grouping by a dimension's text columns groups the big table by its keys first: invariant 478); undrop.rs (a dropped definition kept, and UNDROP for each kind: invariant 479); few_groups.rs (a partial aggregate's few groups found with a table of its own: invariant 481); or_ranges.rs (an OR of ranges of one column that meet as one
          range: invariant 438); in_turn.rs (a filter's conditions in turn, each on the rows the ones before it kept: invariant 480); zeros_in.rs (a float IN list's zero, a CASE's and NULLIF's, answer as `=` does: invariant 448); round 35 served.rs (a lake's store over HTTP:
          pondra://host:port, ADR-072 §8, invariant 299); replace.rs (CREATE OR REPLACE TABLE: a staged table filled, then put
          in the old one's place in one commit: invariant 425); round 36 statement.rs (one statement's
          path behind every door: a door reads its wire into a request and writes the answer back in
          its own encoding, designs/statement-run.md); parsed.rs (one parse of a statement's text for the front's
          looks: invariant 462)
brand/    the logo (mark.svg), colours (colors.css) and fonts (fonts/: Geist and Geist Mono, SIL
          OFL): the only copies; tools/brand_check.py
site/     the documentation website (Starlight; ADR-030): site/STYLE.md says how pages are written,
          site/PAGES.md what each covers; every example runs (tools/docs_check.py);
          .github/workflows/pages.yml publishes it to GitHub Pages
python/   the Python client (pure Python, HTTP + Arrow; `local()` starts a node): `client.py`, frames
          (`frame.py`, Polars' names), `spark/` (PySpark's names), `worker.py` (a node's warm
          Python worker: functions' batches and procedures' calls, ADR-027), `plpy.py` (PL/Python's
          `plpy`), `magic.py` (`%%sql`), `__main__.py` (`python -m pondra`, and `--add-to-path`),
          `inprocess.py` (`pondra.open()` over the library), `dbapi.py` (PEP 249 over `connect()`),
          `dialect.py` (SQLAlchemy's dialects and Alembic's), `dbt-pondra/` (dbt's adapter); without pyarrow, rows come as JSON (ADR-024)
install.sh, install.ps1   the one-line installers each release carries (ADR-024)
deploy/   the container image (docker/Dockerfile; tools/image.py lays out its context), a compose
          cluster (compose/) and the Helm chart (helm/pondra); ADR-041
js/       the JavaScript client (`index.js`, and `open()`: the library through Node-API) and its frames
          (`frame.js`, Python's frames with nodejs-polars' names), and the `pondra` npm package's files
capi/     `pondra_lib`: the C ABI (seven functions) and `napi.rs`, the same library as a Node-API module
launcher/ the packages' `pondra`: finds the library and runs it (ADR-061)
examples/ quickstart.ipynb (pip install to an as-of join, in the owner's notebook style),
          console-extension.js (what a console extension adds: a section, a tab, a view, an action)
src/sim/  (redesign step 3) a whole cluster in one test, on paused time, its faults thrown from a seed
          (`PONDRA_SIM_SEEDS`; `PONDRA_SIM_SEED` replays one; nightly 200 seeds, sim.yml). A new cluster test is
          written in the sim first, and gets a harness copy only when it needs sockets or a real bucket: what
          stays in the harness, and why, is listed in `src/sim/mod.rs`.
tools/    harness.py, cluster.py (tests), open_check.py (Delta + Iceberg readers == Pondra),
          keyed_bench.py (compaction cost), clean_bucket.py (keep a bucket to its newest lakes),
          kafka_bench.py (Kafka clients: throughput, latency), mcp_client.py (the MCP SDK),
          freshness.py (head-to-head freshness), clustering.py (what cluster_by buys),
          newuser_bench.py (first reads, new nodes), demo_lake.py (one of everything + the tree),
          serve_bench.py + loadgen.go (serving), bench/tpch.py (TPC-H vs DuckDB and Spark),
          sizes.py, sim_r2.py (local S3 with R2 latency), udf_server.py (a function of your own,
          in Python, over Arrow Flight), bench/singlenode.py (TPC-H and ClickBench vs DuckDB, Polars, Daft, Bodo; bench/clickbench_ties.py: its answers that differ are ties),
          metadata_bench.py (a table with a million files), plan_bench.py (Iceberg scan plans of 100,000 files), flight_bench.py (Arrow Flight),
          shuffle_spill.py (a shuffle bigger than memory, and one that loses a node),
          join_order.py (the same queries written badly: same answers, no slower),
          spread_tpch.py (all 22 TPC-H queries across N nodes == one node, and why not),
          skew_check.py (a hot join key: same answers, the work shared out),
          formats_check.py (Delta and Iceberg tables by Spark 4, delta-rs and PyIceberg == Pondra's reads; attached,
          written, spread), sim_gcs.py and sim_iceberg_rest.py (a local GCS and an Iceberg REST catalog),
          bench/files_tpch.py (TPC-H from files outside the lake against the lake's tables),
          files_s3_check.py (files in a real bucket), slt_check.py (DataFusion's sqllogictest files: D1),
          forms_check.py (tests/forms/ on every form: each answers as a node does, or refuses as docs/forms.json lists),
          bench/nexmark.py (Nexmark's 20 queries, Pondra and Flink), frames_check.py (frames == Polars; SQL and
          Python mixed every way), spark_check.py (pondra.spark == PySpark), bench/tpch_frames.py (TPC-H as
          SQL, frames and PySpark code), asof_check.py (ASOF JOIN == DuckDB's, one node and three), stream_check.py (windows,
          sessions and an as-of view over one stream: every click once; rates and delays),
          cloud/ (a cluster on several machines; cloud/actions/ + .github/workflows/: on GitHub runners),
          bench/tpch-queries/ (the 22 TPC-H queries),
          r2_test.sh (run the suite against a real bucket), bench/ (vs Spark and Flink),
          clients_check.py (dbt against Postgres 16, psql, SQLAlchemy, pgjdbc, psqlODBC, ADBC and
          Npgsql on the Postgres port), console_check.py (the console in headless Chromium, in parts:
          node, files, grid, layout, budget, tokens, server, extensions), console_shots.py (the
          website's pictures of it), docs_check.py (every
          example on the website), package.py (wheels, npm packages and the binary alone from a binary), try_packages.sh
          (them installed and tried as CI does on each OS: pip without and with pyarrow, npm, the
          installer; try_install.ps1 is Windows's), npm_publish.sh (the release's npm publish; CI dry-runs it), anywhere_check.py (the shell, local(),
          the packages, the notebook; old Linux in docker), bench/repeat.py (one query many times),
          cloud/gcp.sh, cloud/tpch_parts.sh, cloud/spark.sh and cloud/scale.py (VMs on Google Cloud,
          SF100 in parts, Spark beside, 1/3/6 nodes into scale.json), deploy_check.py (the image,
          compose, the chart on kind, pondra server), ci_artifact.sh (a platform's packages from a
          commit's build run), distribute.py (Homebrew's formula, Scoop's and winget's manifests from
          a release), sign.py (macOS and Windows signing once the certificates are set),
          upgrade_check.py (every release's lake opens, formats, the drain, rolling upgrades),
          soak.py (C4's soak; heap_report.py: a heap-profiled leg's dumps diffed), faulty_s3.py (an
          S3 proxy that errs, loses replies, slows, holds and goes down), resilience_check.py (every
          mode under failure), git_check.py (Git folders against fake_github.py, a stand-in for
          GitHub's REST API)
docs/     ADRs and reports; lake-format.md is the on-disk layout
```

## The model in one page

- **Tables** are Parquet files in the bucket plus a **log tail**. Every query reads files ∪ tail,
  so data is queryable the moment it commits.
- **The catalog** is a SlateDB key-value store inside the same bucket: `t/` tables, `s/` segments,
  `d/` inline segment data, `p/` producer progress (also Kafka producers, consumer-group offsets
  and window emission; a view's marks are `{kind}:{its id}` (`views::job_id`), so a rename moves none), `g/` the expiry of producers' marks (`g/{due}/{producer}` → its seq; `g/~old` the pass that
  keyed marks from before expiries), `v/` views, `w/` session views' bounds (by id), `k/` tasks, `x/` Delta and `i/`
  Iceberg publish state, `a/` lakes attached, `f/` functions, `r/` macros and procedures, `e/`
  secrets (sealed), `o/` catalogs attached from outside and `fd/` feeds (round 23), `sq/` sequences
  (round 34: only the sequencer writes them), `ix/` indexes (round 34), `ty/` types (round 34), `sh/` shares and `sr/` recipients (ADR-046), `m` members
  (replicated acks), `n` next segment, `c` commit number. One process (the leader) writes it;
  everyone reads it.
- **Writes:** a client POSTs a batch to *any* node. That node encodes it (Arrow IPC + ZSTD), runs
  the inline views on it, writes it to the bucket if it's over 64 KB (1 MB while acks are
  replicated), and asks the leader to sequence it. The leader dedupes `(producer, seq)`, numbers the
  segments and commits — one catalog write for every node's flush in that round. It never
  touches the data itself.
- **Committed** means acknowledged and visible. By default (`--ack auto`) a write commits as
  replicated once the lake has 3+ nodes, and as durable until then. `--ack durable` commits a
  write once it's in the bucket. With `--ack replicated` (or `auto` in 3+ nodes) it commits once
  `--replicas` nodes hold it: the leader in memory, followers in local replica files
  (`replica.rs`). The bucket gets it a moment later either way. A session's
  `SET ack = 'durable'` answers its writes once the bucket has them (`statement::run`, `App::durable`).
- **Exactly-once:** producers send `(producer, seq)` in order, one request in flight, retrying on
  any node. Retries of committed batches come back `"duplicate": true`. Streaming tasks use the
  same mechanism with a compare-and-swap (`prev`), so output and progress commit together.
- **Followers** get every change and commit streamed over `GET /cluster/log` (frames: `Start`,
  `Change`, `Committed`, `Durable`; a change takes effect at its `Committed`). They seed an in-memory
  copy of the whole catalog from their own view and keep it current from the stream (the
  "mirror"), so they see a commit within milliseconds and never ask the bucket for metadata.
  After a gap in the stream they fall back to their view plus the streamed commits (the ADR-005
  rules) until they can seed again.
- **Native first, open formats on request:** Pondra's readers use the catalog directly. Tables
  with `publish` get a Delta log (`data/{table}/_delta_log/`, `delta.rs`) and/or Iceberg metadata
  (`data/{table}/metadata/`, `iceberg.rs`) every tiering round, for engines that don't know
  Pondra.
- **Writes from anywhere** (`write.rs`): `CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE` in SQL on
  any node, over Postgres (`pg.rs`) or from `pondra sql` on any machine. The work runs where the
  statement runs; the leader records it — over HTTP, through the bucket inbox (`inbox.rs`) when
  it can't be reached, or the statement leads for a moment itself when nobody does.
- **Attached lakes** (`--attach name=dir`): other lakes read as `name.table`; writes to them are
  recorded by their own leaders. Several clusters share one bucket this way.
- **Tokens** (`auth.rs`): read / write / admin; none set = open. The same tokens guard HTTP,
  Postgres, MCP (`mcp.rs`, `POST /mcp`: tools `list_tables`, `query`, `write`, `changes`),
  Kafka (SASL/PLAIN) and the Iceberg REST catalog.
- **The Kafka protocol** (`kafka.rs`, `--kafka`): a topic is a table with one partition; every
  node takes producers (idempotent ones exactly-once) and consumers (offsets are `_ord`); the
  leader coordinates consumer groups in memory. JSON values become rows; Debezium events and
  tombstones become upserts and deletes.
- **The Iceberg REST catalog** (`GET /v1/…`, `iceberg.rs`): engines attach a node by URL.
- **Schema evolution:** `ALTER TABLE … ADD COLUMN`; reads conform older rows (`query::conform`).
  `RENAME COLUMN`, `DROP COLUMN` and widening `ALTER COLUMN … TYPE` (round 21, ADR-022) change the
  catalog, never the files: `TableMeta::columns` are the stored names, `names` and `dropped` say
  what SQL sees (`TableMeta::logical`); reads alias them (`query::named`), the log keeps stored
  names (`log::pack`: `to_stored`), Delta maps columns by name and Iceberg by field id.
- **Window views that emit once** (`views.rs`, `?window=w&size_secs=&lateness_secs=`): closed
  windows go to `{view}_final`, emitted by the leader.
- **SSD tier** (lakes on object storage): each node keeps immutable objects on local disk —
  written through, read through, prefetched from the commit stream, warmed at start (`cache.rs`).
- **Leader election** is a put-if-absent object `cluster/term/{n}`; SlateDB fencing stops an old
  leader from writing. HTTP heartbeats decide liveness and who runs which task shard. The leader
  also rewrites `cluster/alive/{n}` every 10 s, so machines outside the cluster can tell a live
  leader from a dead one.
- **Maintenance** (log → Parquet, merging small files, compaction, retention) is decided by the
  leader and dealt out to all nodes as jobs.
- **Table metadata that stays small** (`manifest.rs`, append tables): every file carries its
  columns' min/max; past 128 files, all but the newest 64 are sealed into immutable manifests
  (`data/{t}/_manifests/`) behind one list object (`TableMeta.sealed`). Queries (`query::Pruned`)
  prune manifests, then files, by their filters. `partition_by` keeps one partition per file.
- **Distributed queries** (`spmd.rs`): any statement — joins of every type, subqueries, CTEs,
  unions. `tables()` finds every table it reads; it is sliced on the biggest append table, and
  small and keyed tables are read whole, at the coordinator's snapshot (`Slice::whole`, `upto`).
  Then the physical plan decides (`spread`: states Whole/Split/Keyed): gather (first exchange is a
  gather: the coordinator merges partial results) or shuffle (each exchange becomes a step: every
  node splits its output into `nodes × partitions` buckets and reads its own from every node, in
  node order). Exchanges are Hash, Own (a whole table keeps its own keys' rows) or All-gather (a
  final aggregate over partial ones). Three ways are tried (`How`: broadcast, both sides
  partitioned, every table sliced); a left/semi/anti join that fails as planned is first rewritten
  to shuffle both sides by its key (`by_key`), and a join's collected side that is spread across
  the nodes is all-gathered (`collected`). Scalar subqueries are hoisted out of the plan and answered
  between steps (`hoist`, `Subquery`). A node's slice (`ShareExec`) reports the whole table's
  size; only plans that the spread analysis proves correct run spread (`PONDRA_DEBUG_SPREAD=1`
  says which operator refused). Work is dealt by bytes, a step that fails is
  retried once and then the shuffle runs again without that node, and below three live nodes the
  query falls back to one.
- **Data that knows where it is** (round 15). INSERTs write each partition's rows to their own
  files and merges read files one after another, so rows keep the order they arrived in and each
  file holds a narrow range of a key that came in order. Every file says which columns hold
  NULLs (`DataFile::nulls`) and carries a HyperLogLog sketch per key-like column until the leader
  folds it into its table's (`sketch.rs`, `TableMeta::sketch`; statistics' distinct counts).
- **Key ranges** (`ranges.rs`, `How::Ranged`, tried first): the query's biggest table is cut into
  ranges of a column its files hold narrowly, by bytes, and every other table with a same-typed
  column the query names is cut the same way where that's cheap (small ones too). Each node reads
  the pieces overlapping its range plus the whole log tail and keeps its rows (`Pruned::range`;
  NULLs in the first range). `Spread::Ranged`: `by_range`/`ranged` trace a column back to the
  slice that cut it; repartitions on it stay local, aggregations grouped by it and joins pairing
  it on both sides (`meets`) run where the rows are.
- **Hot keys** (`skew.rs`): exchange steps report the bytes they sent to each node's partitions;
  before a shuffled join's step the coordinator shares out partitions far above the average
  (`PONDRA_SKEW_MB`): one side stays where it was hashed, the other goes to every node
  (`Shuffle::splits`, `received`). NOT IN all-gathers its subquery side (`Exchange::whole`).
- **What a shuffle moves lives in pieces** (`spill.rs`): a bucket is Arrow IPC pieces of
  `PONDRA_SHUFFLE_MEMORY_MB` (64 MB), held in memory while small and written to the node's scratch folder
  beyond. A piece is what is written, what crosses the wire (length-prefixed) and what one
  partition of the next stage reads, so nothing holds a whole bucket — including the coordinator,
  which reads each node's results onto its own disk and finishes the query over them.
- **Join order from the catalog** (`optimize::JoinOrder`, `query::Pruned::statistics`): rows,
  bytes and each column's range (bounding its distinct values) become DataFusion statistics;
  inner joins are rebuilt greedily, from each input in turn, when that costs less than the order the query wrote,
  which is costed the same way as the tree it is. A filter keeps its share by distinct counts and
  the columns' spans (`kept`: a month of dates, one year of 201), a join keeps only the key values
  both sides have (`joined`), and a subquery's semi join goes onto the smaller side first
  (`SemiJoinDown`). `PONDRA_JOIN_ORDER=0` turns the order off; `PONDRA_DEBUG_JOIN_ORDER=1` prints
  each choice.
- **Streams on their own time** (round 16, `views.rs`): the watermark of a window or session
  view is its source's newest event time less the lateness (`views::newest`: file ranges, then
  each new log segment once, in the leader's memory). Window views emit each window to
  `{v}_final` when it passes the window's end; session views (`?session=ts&gap_secs=…`) cut each
  key's rows at gaps in SQL each round, over the rows from the earliest open session's start (a
  lower bound under `w/{v}`), leave out rows inside a session already emitted, and append the
  closed sessions to `{v}`. Both commit their progress as a producer's seq (`emit:{v}`).
- **`ASOF JOIN`** (`asof.rs`): `rewrite` turns it into a LEFT JOIN whose condition carries the
  marker `pondra_asof(l op r)` wherever SQL comes in; the physical rule `asof::Rule` (right after
  `join_selection`) replaces the hash / sort-merge / nested-loop join carrying it with
  `AsOfJoinExec` (children: kept side, looked-up side; `Mode::Collected` one lookup table,
  `Partitioned` one per partition when both sides are hashed by the key, `Keys` the small kept
  side first and only its keys' rows of the other). `KeepOuter` keeps the join outer so a WHERE
  isn't pushed into the lookup. `spmd::asof`: looked-up side whole, both hashed, or sent whole to
  every node.
- **Arrow Flight / Flight SQL** (`flight.rs`, `--flight`): ADBC/JDBC statements and ingest,
  pyarrow `DoPut` exactly-once, `DoGet` SQL or a table's log as a columnar stream.
- **Installed anywhere** (round 17, ADR-018). The Linux release binary is built for glibc 2.17
  (`cargo zigbuild --profile dist --target x86_64-unknown-linux-gnu.2.17`). `tools/package.py`
  puts a binary in a wheel (as a script, like maturin's bin wheels) and in npm packages
  (esbuild's pattern: `pondra` + optional `pondra-<platform>`). `pondra [lake]` with no command
  is a SQL shell (`shell.rs`) over a node it starts (with the other lakes in its folder attached:
  ADR-024); Python's and JavaScript's `local()` start one too. All three start it with `--stop-with-stdin`: the node stops, and a leader gives up its
  term, when its standard input closes.
- **`sum` over DOUBLE is order-independent** (`fsum.rs`): it replaces DataFusion's `sum` in every
  session; Float64 sums carry a second double with the rounding errors (state: two columns),
  other types go to DataFusion's. **`avg` over a DECIMAL is rounded at its last place** (`avg.rs`),
  where DataFusion's cut it off. **`var`, `stddev` and `avg` over DOUBLE are order-independent too** (`fvar.rs`): their
  state is the count and fsum's sums of the values and of their squares (each square split exactly in two), worked out
  once at the end in double-double; a group of one value answers 0. Integers of 32 bits or fewer are taken as they
  are, not cast to DOUBLE (`fvar::with_wholes`), and summed as exact i128s (`fvar::Wholes`), their state a count and
  DECIMAL(38,0) sums (as many columns as DataFusion's own): a plain sum's speed, and no shared cast for CSE to take out
  below the aggregate. DISTINCT, and windows whose frames
  slide, stay DataFusion's (whole numbers cast on their way in: `fvar::as_double`).
- **Rows that change** (round 19, ADR-020, `change.rs`, `sys.rs`). Every row has system columns:
  `_row_id` (stamped as it enters the log or a bulk INSERT's files, from blocks of ids the leader
  hands out as commit numbers: `Ids`, `Flush::reserve`), `_version` (its commit), `_created_at`,
  `_updated_at`; tiering writes them into the files, `SELECT *` hides them (`sys::hide`).
  `UPDATE`/`DELETE`/`MERGE` on an append table are the leader's, under the lock, from one
  snapshot, in one commit: new versions (their `_row_id` kept) into `t`, old ones into the hidden
  `{t}$deleted` (`_version` → `_old_version`); reads anti-join on (`_row_id`, `_version`)
  (`query::current`). Keyed tables' changes are upserts and delete markers, ids kept. Views take
  the old rows back (`views::derive`): adding-up views subtract them, row-by-row views carry their
  source's ids and drop old versions into `{view}$deleted`. `change::feed` is the change feed
  (`_change_type`, Delta CDF's names). `tier::purge` rewrites files without the old rows (every
  round for published tables) and moves `TableMeta::purges` on.
- **Spread only when it pays** (`guard.rs`): a query goes across the nodes when what its plan
  would move (DataFusion's estimates at each exchange), at the slowest link's measured speed, plus
  a few round trips a step, costs less than what it saves on one node (the time it took here when
  last asked, else its tables' bytes at this node's rate). Nothing known yet: it runs here; run
  both ways, the faster way wins. `?spread=1` forces; `PONDRA_LINK=ms,MB/s` states a network.
- **Few objects** (round 20): `INSERT … VALUES` through the log, the catalog's WAL cleared every
  minute, tiering at most every 10 s by default; `store::Counted` counts writes, lists and deletes.
  A keyed table's tiering round is a generation (a file per partition, sorted by `cluster_by` then
  the key); two or more `cluster_by` columns order rows along a Hilbert curve (`hilbert.rs`).
- **Stream joins and sliding windows** (round 20, `views.rs`): `join = 'streams'` views run on the
  leader after commits (Δa ⋈ b ∪ a ⋈ Δb by `_version`); `slide_secs` windows combine panes.
- **The Postgres port** (`pg.rs`): rows a batch at a time, `COPY` in (text, CSV) and out (text,
  CSV, binary), DECIMAL as NUMERIC.
- **Views that start full** (round 21, `views.rs`): the sequencer holds every flush to the inline
  views (`views::Inline`, checked in `log::commit`: a flush with a table's rows carries a part per
  view of it, and none for a view it doesn't have, or its node packs it again); a new view's
  filling ends at the first commit that holds flushes to it (`Fill::upto`, set by
  `views::bound` in that commit) and the leader fills it from the rows up to there once
  (`fill_all`, producer `fill:{view}`).
- **The latest row by event time** (round 21): a keyed table's `order_by` column decides which of
  a key's rows is current (`query::latest_sql`: the greatest, then the last to come); such tables
  read by grouping every generation, not by shadowing. A keyed table's `_deleted` is left out of
  reads unless a query names it (`query::named`).
- **Frames** (round 22, ADR-023, `python/pondra/`; one set of names with SQL and the connection:
  ADR-025): `pondra.frame` (Polars' names) and
  `pondra.spark` (PySpark's) build one SQL statement, a CTE per step; the engine sees only SQL.
  `con.sql` gives a frame; a name the lake lacks is looked up among the caller's Python names (a
  frame goes into the query's `WITH`, pandas / Polars / Arrow data travel with the request as its
  own tables: `query::SENT`); a write that names a frame sends it as a view of the request
  (`routines::Expander` puts its query in place). A frame's sort is put in every step that keeps it.
- **Functions, procedures, scripts, tasks** (rounds 22 and 24, ADR-023 and ADR-027,
  `routines.rs`, catalog `r/`). `CREATE FUNCTION` / `CREATE PROCEDURE` in Postgres's forms,
  `LANGUAGE sql | python`; DuckDB's `CREATE MACRO` is a SQL function too.
  - **SQL functions** are replaced by their bodies in the syntax tree where SQL comes in
    (`routines::expand`: the doors, a materialized view when made, stored views as read), the
    arguments cast to the parameters' types.
  - **Python functions** are DataFusion async functions (`pyfn.rs`) whose batches go to the
    node's warm workers (`python.rs`: `python -m pondra.worker` under `--python`, framed Arrow
    over its standard input and output).
  - **`CALL`** runs a procedure as its caller (`routines::one`), arguments worked out once. A
    Python one runs on a worker with a connection back, lent the caller's rights
    (`auth::lend`); what it prints goes back as notices (`routines::with_notices`), and its
    secrets are blanked out of what it says.
  - **Every call** is a row of `pondra.runs` (`runs.rs`: the hidden keyed table `pondra$runs`).
    `SELECT pondra.start(…)` runs one without waiting. Tasks (`CREATE TASK … SCHEDULE`, catalog
    `j/`, ticks `jt/`) run on the leader, each tick once.
  - **`POST /sql`** takes several statements (`routines::statements`) and `$name` parameters
    (`routines::bind`); MCP lists every procedure as a tool.
  - **Other engines' writes** (ADR-029, `adopt.rs`, `iceberg.rs`): an append through the REST
    catalog is recorded as written (footers checked, lineage given), or copied when the table has
    renamed columns; their changes too — files taken out (copy-on-write), position deletes
    (merge-on-read), several tables at once — as one commit through the log that what follows the
    table follows; a keyed table's as upserts and delete markers through the log. The catalog makes,
    renames and drops tables, and publishes each table's layout for writers.
  - **The workspace** (ADR-033, `workspace.rs`): `CALL run('etl/orders.sql', day =>
    …)` runs a file of the lake's as its caller: a `.sql` file through `routines::script`, a `.py`
    file and a notebook's Python cells in a worker of the run's own (`python::ask_session`, the
    values as variables), `%%sql` cells as scripts. `routines::one` and `start` hand `run` here;
    the run is logged as `files/<path>@<version>`.
- **Files and other engines' tables, anywhere** (round 23, ADR-026). A file, folder or glob
  (`'s3://b/*.parquet'`, `read_csv(…)`), another engine's table (`delta_scan`, `iceberg_scan`), a
  topic (`'kafka://brokers/topic'`) or a name under a catalog attached with `ATTACH … (TYPE delta
  | iceberg | kafka)` is rewritten where SQL comes in to a quoted `"ext:<base64url JSON Spec>"`
  (`routines::expand`, `ext::table`), which `ext::meta` resolves to a TableMeta of its files:
  listed once a statement (`ext::scope`/`listing`), sent with a spread query's slices
  (`Slice::ext`). Plain files are read by DataFusion's listing table (`ext::read`), Delta and
  Iceberg files by `scan.rs` (partition values, deletion vectors and position deletes as a row
  selection, equality deletes as an anti join by sequence number, columns by field id), a topic
  by `kafka_client.rs`. A bucket's store is registered with its secret (`ext::register`;
  `CachedStore::files` keeps byte ranges by the version listed). `CREATE SECRET` (`ext::create`,
  catalog `e/`) seals credentials with `PONDRA_SECRET_KEY`. `COPY … TO` (`copy.rs`) writes files
  anywhere or a topic; a folder from a big table is written by every node (`spmd::copy`).
  `INSERT` into an attached Delta or Iceberg table commits through the format
  (`write_outside.rs`; Iceberg's Avro is `avro.rs`). A materialized view over a topic is a feed
  (`feeds.rs`, catalog `fd/`): a shard per partition, rows and offset committed together. Lakes
  may be on GCS and Azure too (`store::open_store`).
- **Memory:** one spill pool per node (`--memory-gb`); a query out of memory runs again with
  sort-merge joins. **`GET /metrics`** (Prometheus) for everything else.

## Invariants — break these and data goes missing

1. **A read never goes back in time.** A follower combines its catalog view with streamed commits
   only when it can prove the result is a prefix of the lake: it reads its view's commit number
   before *and* after the data, decides under the overlay lock, and pins what it needs so pruning
   can't drop it mid-read (`Catalog::scan`, `refresh`, `apply` in `catalog/src/store.rs`).
2. **"How far can I read" comes from the same view as the read** (`Lake::visible`), never from the
   `hwm` watch (which only wakes readers and may be ahead on a follower). A task that reads
   `(done, hwm]` while its view can't see all of it would commit progress past rows it never read.
   On the leader `visible()` is the committed high-water mark, *not* `last_n`, which counts
   in-flight commits.
3. **Only committed data is visible.** The leader reads its in-memory catalog, which only ever
   holds committed writes (applied in `Lake::commits`), never ones in flight. Followers apply a
   change only at the `Committed` frame that covers it. Committed = durable, or with replicated
   acks (`--ack replicated`, or `auto` in a lake of 3+ nodes) held by `replicas − 1` member
   followers or durable (invariant 15).
4. **A job names its inputs.** Tiering jobs carry the file list and segment range from the leader
   and refuse to run until the node can see the last segment; otherwise a lagging node would write
   an incomplete file that the leader then commits.
5. **A keyed table's files are versions, not a set.** Each file carries `ord`, the last log segment
   it covers, and a row in a higher-`ord` file is a newer version of its key (`_ord` in a read is
   `ord << 32` for file rows, `(segment << 32) + position` for log rows). Two rules follow: a file
   written by a fold keeps delete markers (they shadow older files; only a full compaction drops
   them), and two files of the same `ord` must never cover the same segments.
6. **Segments and files are immutable.** Nothing is ever overwritten (`PutMode::Create`);
   replaced files become `garbage` and are deleted after the retention period.
7. **Expire only what everyone has consumed**, using the floor as of `retain_secs` ago, so a query
   that started earlier still finds its segments.
8. **While the mirror is on, commits reach it only through the stream.** Its reads never consult
   the view, so the view must not mark commits as "already seen" (`pruned`) — that skipped them
   and lost rows (round 6). Gaps are judged against what the mirror holds (`streamed`), not the
   view. Seeding is one attempt per refresh, off the startup path — never a retry loop (a busy
   lake on slow storage kept one from ever finishing, so a restarted node never came up).
9. **A tiering job checks the leader's row count** for its log range before it writes anything
   (`caught_up` in `tier.rs`). A node whose catalog disagrees refuses the job; the next round
   retries. This turns any future "a node saw less than the leader" bug into a retry, not a loss.
10. **The Delta log is derived, never authoritative.** A Delta commit is computed from committed
   catalog state only and written put-if-absent; an unrecorded one found later is adopted (an
   Iceberg version already there is skipped: its next number is taken). Publishing runs one round
   at a time, each committing what it published before the next reads it (`outside::publish_all`):
   a `CHECKPOINT` and a tiering round publishing at once wrote the same Iceberg version on R2.
   Only `_last_checkpoint` is ever overwritten, and nothing in `_delta_log/` goes through the SSD
   tier.
11. **Catalog memtable flushes are rationed:** one loop, every 5 s, only if something committed,
   plus one when a leader takes over (followers' views read no WAL and need it). Each flush is a
   level-0 file; flushing on every tiering call stalled writes for 9 s at a time (round 6). The WAL
   is another matter: a local lake's writer flushes it at each write (`Catalog::write`: `flush_now`),
   since a commit waited about a millisecond for `flush_interval`'s tick; a bucket keeps the tick, so
   writes made together share one PUT (principle 7).
12. **A tiering round is: fold + commit, publish, then maintain.** Merges and compactions come
   after the fresh rows are committed and published, in their own commit. A table with no new
   rows is skipped (no empty commit); `expire` moves its `tiered` mark along every 10 s — don't
   write code that assumes `tiered` advances every round.
13. **Every keyed file holds one row per key** (folds and compactions both write that way). Upsert
   reads rely on it: they anti-join each file against the keys of newer sources instead of
   grouping every row by key (`register_upsert` in `query.rs`), and `/lookup` stops at the first
   file that has the key. A writer that breaks it (say, appending raw rows to a keyed file)
   makes reads return duplicates.
14. **A cached result is valid while what it reads is as it was**: the versions of the tables it reads
   (`Catalog::seen`, sqlp1205/R1), or else exactly one catalog version (`Catalog::version`), which only
   exists where every read reflects exactly that version: the leader (last committed write) and
   nodes with the in-memory catalog (last streamed commit). Identical queries in flight share one
   computation that covers only requests which arrived before it started. `stale_ms` is the one,
   opt-in, exception.
15. **Replicated commits** (`--ack replicated`, and `--ack auto` once two followers count (`Catalog::need`), `replica.rs`). Break one of these and acked writes
   vanish in a failover:
   - A follower acks only a run of *consecutive* changes it holds, and never for a term older
     than the newest it has heard of (a new leader's `/cluster/replica` fetch raises that mark).
   - Only members listed in the catalog (`m`), durably, count. A follower is listed before it
     counts; it stops counting, and everything is made durable, before it leaves the list. Under
     `--ack auto` none is listed until two are live (`Catalog::counted`), so the next leader of a
     2-node lake waits for nobody.
   - A new leader recovers before it takes writes (`replica::recover`, before `Sequencer::start`
     and before its HTTP server): it asks every member (20 s), re-commits the longest chain
     (terms never going down), and waits until it's durable.
   - At most `AHEAD` (256) commits are acknowledged ahead of the bucket; past that, acks wait for
     it (a hung PUT on real R2 once let 279 pile up).
   - `failover --flag ack=replicated` on simulated R2 is the test that exercises recovery: its
     leaders die with commits the bucket doesn't have yet.
16. **Only durable state leaves the catalog.** Delta/Iceberg publishing and deleting objects
   (retention) first wait for everything committed so far to be durable
   (`Catalog::wait_durable`). With replicated acks, a commit that recovery can't find must never
   have reached another engine or deleted a file.
17. **Nobody deposes a live leader from outside the cluster.** A node joining, or a `pondra sql`
   INSERT, claims a new term only if the latest term's `cluster/alive` mark is over 30 s old, or
   its claimer didn't answer the bell. A follower that has never reached its leader
   (`Cluster::heard`) waits for that too; only members that lost a leader they were talking to
   use the 5 s lease.
   A one-off writer claims with an empty address, keeps its mark fresh while it works, and
   deletes it when done. Nodes and other writers wait for it; they never follow it. On the
   claimer's own machine nobody waits: a term names its lock file (invariant 370), and a free one
   means its process ended, so the next node or writer there claims at once. Elsewhere, a claimer
   that says so in its term (`Term::bell`) looks at the inbox's bell every second and marks its
   term when it rang (`terms::listen`), on bucket turns of its own (`budget::urgent`), so a scan
   holding every other turn doesn't stop it. A writer that would wait rings and watches the mark
   (`terms::deaf`, `terms::Ear`, `terms::wait_for`): none in 5 s, by its own clock, means the claimer is gone (a
   process killed or a machine lost: nothing marks for it), and it claims. One that answered isn't
   rung again by that process for 30 s. `harness.py serverless`: a writer elsewhere that can't
   reach a live leader writes through the inbox and leaves its term; after the leader is killed,
   the next writer there leads in about 6 s (30 s before).
18. **The inbox is just another door to the leader.** Its requests carry the same exactly-once
   keys as HTTP (a bulk INSERT's job id, a flush's `(producer, seq)`), and only a process that
   leads answers them (`inbox::drain`, from the leader loop or a one-off writer that leads). A
   writer that gives up waiting withdraws its request first; a late answer is then a duplicate.
19. **Keyed compaction merges consecutive runs only** (`tier::run`). Files are versions in `ord`
   order; merging around a file would let an older version overtake a newer one. A partial
   merge (`Squash`) keeps delete markers and expired rows; only a full compaction (the run
   reaches the oldest file) drops them — or a keyed table's first file, which has nothing older
   to shadow. Tables that publish Delta/Iceberg always compact fully.
20. **A write to an attached lake is recorded by that lake's leader** (`write::deliver`), never
   by ours: our catalog never lists another lake's files.
21. **SQL from users never touches a node's disk.** Every query that arrives over HTTP, Postgres
   or MCP runs with `engine::read_only()` (no `COPY … TO`, no `CREATE EXTERNAL TABLE`, no session
   DDL); writes go through `write.rs`. Local files (`engine::with_files`) are for `pondra sql` on
   its user's own machine only (`prepare(…, files: true)`). `harness.py clients` checks both.
22. **A Kafka batch's seq comes from its producer id and sequence** (`kafka::queue`): seq = base
   sequence + record count, `prev` = base sequence, producer `kafka:{id}:{topic}`, or
   `kafka:{id}/{epoch}:{topic}` once its epoch isn't 0 (an epoch is a producer of its own:
   librdkafka numbers from 0 again after bumping it). Producers
   without a name (non-idempotent Kafka producers) are never checked (`log::commit`); nothing
   else may use an empty name.
23. **Stored columns only grow, at the end** (`write::create_table`), and every read of log rows
   goes through `query::conform` (by name; missing → null). Never read segment rows with the table
   schema without conforming them: rows written before an ALTER have fewer columns. A rename or
   drop changes `names`/`dropped`, never `columns` (invariant 74).
24. **A window is emitted once** (`views::emit`): the rows and the `emit:{view}` producer's seq
   (the watermark, µs) commit together, with `prev` = the last watermark.
25. **An append table's entry lists at most 128 files** (`manifest::seal`, called from
   `tier::maintain` and `write::record`); the rest are in manifests, which never change. Anything
   that needs every file goes through `manifest::all` / `manifest::pruned`, never `meta.files`
   alone (publishing, orphan collection, distributed queries).
26. **A partitioned table's files each hold one partition value** (`tier::split` on every write,
   merges grouped by `part`). Never merge files of different partitions.
27. **Every node plans a distributed query alike.** A slice is scanned through `ShareExec`, which
   reports the whole table's size, and has 2+ partitions; a table read whole through `WholeExec`,
   which reports its size from the catalog (not from what the node holds decoded or in its log);
   every node plans with the coordinator's partition count (`Slice::partitions`). The coordinator
   compares each node's plan shape at every step and falls back to one node on any difference.
28. **A shuffle never carries a whole copy** (`spmd::spread`): a hash exchange over rows every
   node has in full stays inside the node, and what reaches the coordinator is split. New
   operators are refused until the analysis knows them.
29. **Flushes reach the sequencer in the order they were cut** (`log::send`'s turn), so a
   producer's pipelined batches commit in order. Over HTTP from a follower they may still
   overtake each other; a door that pipelines (Flight, Kafka) re-queues a batch refused as out of
   order. Answered OUT_OF_ORDER_SEQUENCE, an idempotent librdkafka producer on a follower stopped for
   good ("sequence desynchronization"): `kafka_bench.py --s3 --nodes 3 --steady 30` on `sim_r2.py`
   lost two of its 24 producers in their first seconds without the Kafka door's re-queue.
30. **A shuffle's scratch folder has the node's own id in it** (`spill::dir`). Two nodes in one
   process share its spill folder and name their buckets the same way; without the id they write
   over each other's rows and the answer is quietly wrong. This is what `tools/shuffle_spill.py`
   caught when the id wasn't there.
31. **A step's buckets are kept, not taken** (`spmd::fetch`, `bucket`): reading one clones it, so
   a step that has to be run again reads the same rows. A step run again runs fresh operators
   (`Shuffle::again`: `reset_plan_states` in `received`), under piece names of its own (`r`):
   DataFusion's scans hand out their files from a queue their first run empties, so a second try on
   the same plan read no rows and answered as if that node's share were empty (since before 0.34). A
   bucket a node doesn't hold is an error (`kept`), never an empty one. Everything a job spilled
   goes when the job ends (`Drop for Job`, `gc`, `?drop=true`), and a dead process's goes with its
   spill folder (invariant 419). A gather's spill is freed by the guard its response stream holds
   instead, since nothing retries it. `shuffle_spill.py`: "a step that fails once on a follower
   answers on its second try with the same rows as one node" (a quarter of the keys missing
   without it), and `PONDRA_DEBUG_FAIL_STEP` with `spread_tpch.py` (22 of 22).
32. **Every node splits the same rows the same way.** `spmd::scatter` runs a stage's partitions at
   once, each into buckets of its own, and joins them in partition order at the end; the hash is
   DataFusion's `BatchPartitioner` over the exchange's own expressions. Anything that made the
   split depend on arrival order would send a key to two nodes.
33. **Every exchange adds up in the same order** (`spmd::scatter`, `spill::chain`, `Received`):
   rows are hashed once into `nodes × partitions` buckets (bucket `i` → node `i / parts`,
   partition `i % parts`, which is DataFusion's own `hash % parts`), and a partition reads every
   node's bucket for it in node order; the coordinator reads the nodes' results the same way.
   Reading them as they arrive made float sums differ run to run (TPC-H q15's `= max(...)`).
34. **Tables not sliced are read at the coordinator's snapshot** (`Slice::whole`, `upto`,
   `query::table_view(.., Some(upto))`): every node reads the very same rows of a small or keyed
   table, waiting (10 s) for its log to reach `upto`. Reading each node's own catalog let two
   nodes see a commit apart. Plan shapes don't count `CoalescePartitionsExec` (`shape`): whether a
   table's partitions are gathered depends on what `hot.rs` holds decoded, not on the query; nor an
   aggregate's `ordering_mode`, which follows from the orders a node's reading of a table gives it
   (TPC-DS q66 and q75 fell back to one node).
35. **A scalar subquery is answered before anything that uses it runs** (`spmd::hoist`): a shuffle
   takes the `ScalarSubqueryExec`s out of the plan, and `step()` fills their shared answer slots
   as soon as the exchanges they read are done — on every node, from the same all-gathered rows.
   A shuffle's pieces are compacted (`answer::compact`, invariant 202) before they are counted or written: a
   `Utf8View` slice otherwise carries every string of the batch it was cut from.
36. **A key range holds its NULLs once.** The first range holds every NULL of the key: a piece
   that may hold one (`DataFile::nulls` lists the column, or doesn't say) is read by the first
   node too, and every node filters to its range (`ranges::overlaps`, `Range::expr`). A tiered
   file holding NULL keys went only to the node owning its range, and the NULLs were lost.
37. **`Ranged` means co-located by value, and only a column traced unchanged from its slice is a
   range key** (`spmd::ranged`): through projections, filters, aggregations' groups and joins — but
   never the side an outer join pads with NULLs, whose NULLs sit wherever the unmatched rows are
   (`harness.py scale`'s "grouped by a padded key" returns a different answer without it).
38. **A slice reports no orderings or constant columns** (`ShareExec::props`,
   `maintains_input_order` false). A node whose files all held one value of a column planned the
   query differently from the others.
39. **A hot partition is shared out only where the join allows it** (`skew::joins`): an inner join
   either side, a left/semi/anti join its left, a right join its right, never a full or NOT IN
   one; and nothing above it in its step may need a key's rows on one node (an aggregation by
   the key, another shuffled join). The split side stays where it was hashed; the other side goes
   to every node, into the partition of the same number (a join only pairs equal keys).
40. **A file's sketch travels only until its commit** (`sketch::add` in `tier_table` and
   `write::record`; `replace` drops merged files' ones). A table's entry lists 128 files; each
   with a sketch of every column would be too big.
41. **A watermark only grows, and comes from the source's own rows** (`views::newest`): the
   newest event time in its files' ranges and in each log segment after them. Read the view (or
   the source's rows) only after working it out: views commit with their rows, so what is read
   then includes every row the watermark counted.
42. **A row inside a session already emitted is late** (`views::sessions`: the `_last` join, per
   key, against the view's own rows). Without it a late row re-emits its session, longer
   (`harness.py sessions` fails). The `w/{v}` bound is a lower bound: written after the append,
   stale is only slower.
43. **An as-of join is never run as a filter.** The marker errs if executed; a plan shape
   `asof::Rule` doesn't know must fail loudly, not return every earlier row. And no WHERE may be
   pushed into its looked-up side (`KeepOuter`; `asof_check.py`'s "filtered after the join"
   differs from DuckDB without it).
44. **An as-of join sees all of a key's rows on its looked-up side** (`spmd::asof`): that side
   whole, both sides hashed by the key (a node's partition *i* holds the keys of a whole copy's
   partition *i*: invariant 33), or all-gathered.
45. **A view's or task's rows go into its table by position, cast** (`query::cast_as`): strings
   a query reads from files are views, the table holds plain ones. `with_schema` refused them, and
   a view that took a string from a table it joins failed every flush (`harness.py asof`'s
   `venue`).
46. **A node started by another program lives as long as its standard input** (`--stop-with-stdin`).
   Whatever spawns one (the shell, `local()` in Python and JavaScript) keeps the pipe open for
   the node's life and stops it by closing the pipe, never by killing it first: closing lets a
   leader release its term, so the next process on the lake leads at once. A parent killed
   outright closes the pipe too. `anywhere_check.py`'s "second shell starts at once" and "the
   lake reopens at once… for writes" fail when a node is killed instead.
47. **Float sums keep their error term everywhere** (`fsum.rs`, `fvar.rs`). A sum of DOUBLEs is a pair (sum,
   error) in every state: partial aggregates, what crosses the nodes, windows; so are a variance's and an average's
   sums (`fvar::Moments`). An operator that added partial sums as plain doubles would bring back order-dependent answers
   (TPC-H q15's `= max(...)`, TPC-DS q39's `stddev_samp / avg`: 11-08 audit H5); `harness.py sums` compares with
   `math.fsum` on every node; `cargo test --lib fvar::`.
48. **The Linux release binary needs nothing newer than glibc 2.17.** A dependency that links a
   newer glibc symbol stops the wheel from installing on older systems.
   `anywhere_check.py --docker` runs the binary on CentOS 7 and Ubuntu 22.04; check `objdump -T
   <pondra> | grep -o 'GLIBC_[0-9.]*' | sort -V | tail -1` after adding one.
49. **A table's name inside the lake is `schema.table`, and just `table` in `public`** (`ddl.rs`).
   Everything keyed by a name (the catalog, the log, `data/…`, Delta, Iceberg, Kafka topics, the
   HTTP API) takes that form; SQL names are resolved to it once (`ddl::resolve`, `ddl::local`),
   unquoted parts lower-cased. A second form of the same table's name anywhere would make two
   tables of one.
50. **A new table starts at the log's end** (`create_table`: `tiered = lake.visible()`). A table's
   log rows are those after `tiered`; starting at 0, a table re-created after `DROP TABLE` read
   the dropped one's rows still in the log (`harness.py schemas`: "a new table of its name is
   empty" fails without it). A table an INSERT makes starts there too (`write::record`):
   `history_check.py`'s "an INSERT under a renamed table's old name makes a table of its own rows only".
51. **A node plans stored views after its shares are in place** (`spmd::plan`:
   `query::register_views` again). A `ViewTable` keeps the table it was planned over; planned
   over whole tables, a spread query over a view counted every row once per node
   (`harness.py schemas`: "queries over views spread" fails without it).
52. **A follower that finds no catalog starts over** (`node/run.rs`: `Lifecycle::restart`). A new lake's
   leader may not have made it yet, or may have died first; the restart waits for the one or
   takes over from the other when its mark is stale. Exiting instead lost a node of the R2
   cluster bench (`cluster.py race`: "a leader that never made the catalog").
53. **A node runs at most one partition per 24 MB of query memory** (`store::partitions`). Each
   partition's sort keeps 10 MB aside to merge its spills; on 4 cores with 50 MB the reserves
   took the budget and the merge above them failed, and smaller reserves can't merge at all
   (`harness.py scale`'s memory check runs as `PONDRA_CORES=4` and fails without it; GitHub's
   4-core runner found it).
54. **A remembered answer is kept by every lake it reads** (`Lake::version_for`): this lake's
   catalog version and those of the attached lakes the query, or a view it reads, names (where the
   tables it reads aren't known: `KeptBy::At`; an attached lake's read is never known, so it is kept so). Keyed
   by this lake's alone, a query over an attached lake kept its answer after a write there or a
   `DETACH` (`harness.py schemas`' `ATTACH` check failed on one node without it).

55. **A changed row keeps its `_row_id`, and its old version leaves in the same commit**
   (`change::commit`): the new versions go into the table, the old ones into `{t}$deleted`, in
   one flush, and every read leaves out the (`_row_id`, `_version`) pairs that table holds. Ids
   are never reused: a block is a commit number the leader reserved (`Flush::reserve`), so no
   segment ever has it. `harness.py changes`: "an UPDATE or MERGE keeps a row's _row_id; ids are
   unique".
56. **A change is the leader's, under the lake's lock, from one snapshot** (`change::run`: every
   query of it `session_for` at `upto`). Two nodes changing the same rows at once would each start
   from the other's old version. `harness.py changes`: "three nodes changing the same rows at
   once: every change counts".
57. **What follows a table follows its changes, or the change is refused** (`views::can_follow`,
   `views::derive`). A view that adds up subtracts the old rows (and needs a count, so a group a
   change empties goes); a row-by-row view over the table alone carries each source row's
   `_row_id` and `_created_at` (`View::ids`, `carry`) and drops its rows of old versions into
   `{view}$deleted`. Windows and sessions emitted once, min/max, joins and tasks can't take a row
   back: refused. Only a change that takes a row back is asked (`change::run`, after its rows are
   worked out): one that matches nothing is `rows: 0`, and one that only adds rows (a MERGE that
   matched none) is followed as an INSERT is; dbt deletes a model's matching keys on every run.
   `harness.py changes`: the view checks and "refused: …"; `found`: "dbt's snapshots…".
58. **A purge covers only changes whose old rows are in files, and a read skips only what the
   entry it read says is purged** (`tier::purge`: up to both tables' `tiered`; `TableMeta::purges`;
   a slice gets the coordinator's mark, `Part::purged`). A `{t}$deleted` file goes only once every
   reader has passed the purge that covered it (`retain_ms`). `harness.py changes` purges every
   round (`PONDRA_PURGE_ROWS=1`) while it changes rows: "== the model, every node, while tiering
   and purging".
59. **A changed table's `{t}$deleted` is read as of the query's snapshot** (`Pruned::at`), also in
   a slice of a spread query that reads none of the table's log (`upto` 0): its files hold rows
   changed since. Read as of the slice's `upto`, a spread query counted deleted rows and both
   versions of updated ones (`harness.py changes`: "spread over three nodes == one node"). Every
   slice waits for its node to see the coordinator's snapshot first.
60. **A query spreads only when it pays, unless asked to** (`guard.rs`). A node that knows nothing
   about a query yet runs it itself, and learns from it. `harness.py guard`: "over a slow
   network, queries that would shuffle stay on one node", "over a fast one, they spread", "?spread=1 spreads anyway".
61. **Only the program that started a node reads files through it** (`server::owner`: the key in
   `PONDRA_OWNER_KEY`, which the shell and `local()` make and send). Invariant 21 holds for
   everyone else. `smoke.py`: "the shell reads a file on this machine…" and "a node doesn't read
   this machine's files for whoever asks". Its answers are remembered apart from everyone else's
   (`server::query`: `owner` in the key, run with its rights), and a statement that reads files
   never is: once expanded it names them (`"ext:…"`), or a view it reads does. `harness.py
   external`: "the owner's answers are remembered, but not one that reads a file here…".
62. **A node never leads another lake in its own process** (`node::lead_once`): a write to an
   attached lake nobody leads, `CREATE DATABASE` and `ATTACH` of a new folder go through a `pondra
   lead` of their own (hidden), which leads for a moment, once, and ends. That lake's catalog writer would
   otherwise stay open in the node, and its next leader would fence it. (No test catches the
   stray writer yet; `smoke.py`'s `CREATE DATABASE` and `harness.py changes` run the path.)
   BACKUP of a lake held in memory runs in the process holding it (`backup::take_here`): a `pondra lead` can't
   reach `memory://`. It claims a term with no address, as a one-off writer does, and closes the backup's
   catalog on every path. `harness.py memorylake`: "BACKUP of a lake in memory runs in this process…".
63. **DataFusion settings that have their own switches are changed through `set`**
   (`enable_dynamic_filter_pushdown`): assigning the umbrella field left the joins' own switch on,
   and a changed table's anti-join, planned with its dynamic filter built, failed when the query
   around it swapped its sides (`harness.py changes`' spread query fell back to one node).
64. **`INSERT … VALUES` goes through the log** (`write::through_log`): a Parquet file per INSERT
   piled up (200 one-row INSERTs, 215 files), and a bucket bills and rate-limits every object.
   Bulk `INSERT … SELECT` still writes Parquet itself (`harness.py files`).
65. **A file's min and max come from its Parquet footer** (`manifest::stats`), except floats
   (Parquet leaves NaN out, and a NaN must not be pruned away): a second pass over every column
   cost more than the system columns' encoding. Only exact statistics count: a row group whose
   min or max is missing or cut short (strings over 64 bytes) leaves the column without a range.
66. **A keyed table's files come in generations** (one `ord` per tiering round: a file per
   partition). Compaction takes whole generations, newest back (`tier::run`), and counts them,
   not files; a keyed table is published only as one generation (`outside::publishable`); reads let
   a newer generation's row for a key shadow an older one's in any partition, so Pondra doesn't
   prune a keyed table by partition (`harness.py layouts`).
67. **A table a stream join follows takes every write through the log** (`View::follows`): its
   rows' `_version` must be the commit that made them visible. A bulk INSERT's files carry the
   commit number reserved before they were written, older than the commit that records them, so
   a join run in between would miss them.
68. **A stream join's pairs and its progress commit together** (`views::join`, producer
   `join:{view}`): over commits (done, now], Δa ⋈ b(≤ now) ∪ a(≤ done) ⋈ Δb, each pair once; a run
   with nothing new on either side commits nothing (`harness.py streams`, a leader restart in it).
69. **A sliding window is its panes, combined** (`slide_secs` divides `size_secs`): the view keeps
   `slide_secs` panes and each emitted window adds counts and sums, takes the min of mins and max
   of maxes — a row is added once, not once per window.
70. **`pondra sql` takes a block of row ids from a reachable leader before a bulk INSERT writes**
   (`write::reserve`): unstamped files are rewritten by the leader to add them, which made loading
   TPC-H 4× slower on round 19 (`harness.py files`: the leader writes nothing but its commits).
71. **COPY is the Postgres port's, not DataFusion's** (`pg::Copy`): described with no columns, never
   planned; `COPY … FROM STDIN` gathers per connection and loads through the log 32 MB at a time,
   split at a line's end (for CSV, outside quotes).
72. **A query that ran both ways goes the way that was faster** (`guard::ran_spread`), unless the
   network is pretended (`PONDRA_LINK`: the model alone, as the tests need). One spread run slower
   than here doesn't decide alone (`guard::spread_runs`: the other nodes saw the query cold), so
   the model decides until a second agrees; one slow first run kept the cluster bench's q1 on one
   node for good (`harness.py guard`: "one spread run slower than here doesn't decide alone").
   Every run here is timed (`app::App::query_listed`), however quick: kept only past 20 ms, a query
   learned spread was never known to be faster here, and the third node of `harness.py guard`
   spread it now and then. Only the bytes it read, for this node's rate, wait for a run of 20 ms.
73. **`pondra_object_requests_total` counts what the store was asked to do** (`store::Counted`), not
   what SlateDB tried: a local disk refuses SlateDB's tagged PUT before writing, and it tries again
   untagged; the refusal isn't counted. Both of a lake's clients are counted (its store, and the
   bucket's client that scans and the SSD tier's misses use; a request goes through one of them),
   in the classes a bucket bills: writes (each part of a multipart upload too), lists, deletes and
   reads. `kafka_bench.py --steady` prices them against `sim_r2.py`'s own count (within 0.5%).
74. **A column keeps the name it was first written under** (`TableMeta::columns`); SQL's names are
   `names` and `dropped` over it (`TableMeta::logical`). Everything users write goes in by SQL's
   names and into the log by stored names (`log::pack` → `to_stored`), and a name SQL no longer
   knows is left out — never taken for the column now stored under it (`harness.py columns`: the
   writer from before the rename). Reads alias stored to SQL names in one place
   (`query::named`, also on every node of a spread query); key ranges and file statistics stay
   in stored names (`ranges::named`).
75. **A table's type only widens** (`ddl::widens`): every file already written must read as the
   new type. Delta readers learn renamed columns from column mapping declared as the
   `columnMapping` table feature (reader 3), never reader version 2 alone: delta-rs's pyarrow
   reader ignored version 2 and read renamed columns as null (`harness.py columns`).
76. **The sequencer holds every flush to the inline views** (`log::commit`, `views::Inline` as the views' `log::Owes`): a
   flush with rows of a table views follow carries a part for each (empty if none derived), and no
   part for a view the table doesn't have; otherwise it goes back to be packed again. A view's
   filling ends at the first commit that holds flushes to it, written in that commit
   (`views::bound`); the fill covers `_version ≤ upto`, as of `upto`. A row-by-row or GROUP BY view's fill streams its
   query over the source into the view's files, recorded in one file commit under `fill:{view}` (`views::Streamed`):
   its rows never go through the log, so they are never held in memory whole. It runs off the leader's loop and
   outside the lake's lock, taken again only to record, once the view is still the one it began for.
   `harness.py fills`: with the
   check off, all 12 checks fail. Making a view waits for its fill, which commits: a crash there
   drops the call, and asking again (the same view) is the answer — `harness.py crash`'s setup
   does, or CI fails now and then. The log names no view: the views are a commit hook
   (`log::CommitHooks`, `views::hook`, added by the engine), and the log calls each hook's `derive`, `refused`,
   `commit` (the `Owes` above, and the fills' ends) and `led`. Anything else that keeps rows in step with a commit is
   another hook, not a call from the log (`log`'s tests: "commits call the hooks the registry has").
77. **The inline views the sequencer holds flushes to are reloaded after every view made or
   dropped** (`views::forget`), and a cache that changed meanwhile is never overwritten with an
   older one (`views::bound` checks it's the same). A stale set refuses every flush of the new
   view's rows forever.
78. **A producer whose progress leaves the catalog leaves the sequencer's memory too**
   (`log::forget_producers`, from `drop_view`): a view dropped and made again under its name had
   its fill taken for a duplicate of the old one's, and never filled (`harness.py fills`: made
   again).
79. **A keyed table with `order_by` is never read by shadowing** (`query::table_view`): a newer
   generation may hold an older event. Reads, folds and compactions take each key's greatest
   `order_by` then the last `_ord` (`latest_sql`); lookups and point queries go through SQL
   (`harness.py dedup`).
80. **A keyed table's `_deleted` is shown only to a query that names it, decided alike on every
   node** (`query::names_deleted` over the query and the stored views it reads, in `session_for` and
   `spmd::plan`): nodes that disagreed would plan the query differently.
81. **A frame puts its sort in every step that keeps order** (`Frame._order`, `_step`, and
   `trailing_order` for SQL given to `con.sql`): DataFusion drops the `ORDER BY` of a CTE or a
   subquery, so `sort().limit(5)` as two CTEs returned rows in scan order (`frames_check.py`'s
   "sort, then limit: the top rows" fails without it). A step that drops a sort column, groups or
   joins ends the sort, as in Polars.
82. **A macro is expanded where SQL comes in, before anything plans it** (`routines::expand`: every
   door, a materialized view's SQL when made, stored views as read — `query::stored_views`), and
   a spread query's coordinator sends the expanded statement. After that it is plain SQL. A
   follower waits to see a macro it made before answering (`ddl::settle`). `harness.py procedures`:
   "a macro made on a follower is used there at once", "spread over three nodes == one node".
83. **A procedure's arguments are worked out once, as its caller** (`routines::call`: one `SELECT
   CAST((arg) AS type)`, bound as `arrow_cast` values): `harness.py procedures`' "random() is one
   value" fails when the argument's text is put in each statement instead.
84. **What a procedure runs, runs with its caller's rights and no more**: each statement is
   checked as the caller's (`routines::one`), and a Python procedure's connection back uses a token
   lent the caller's role and file access (`auth::lend`) that ends with the call. `harness.py
   procedures`: "…it may not write for a reader" fails with a lease of more rights; "its lent
   token dies with it". Procedures and macros call each other 16 deep at most.
85. **Code runs on a node only if its owner allowed it and an admin stored it** (`--python`; a node
   without tokens takes it only on 127.0.0.1). Invariant 21 stands for SQL: a Python procedure is
   the admin's code, run with the caller's rights. `harness.py procedures`: "--python without
   tokens only on 127.0.0.1".
86. **Statements split outside strings, `$tag$` bodies and comments, in one place**
   (`routines::statements`: `POST /sql`, the shell, the Postgres port, procedure bodies): the
   Postgres port split at every `;`. `harness.py procedures`' setup fails without the `$$` rule.
87. **Rows sent with a request are its own, on that node only** (`query::SENT`, a task-local: its
   sessions register them; `App::query_as` never spreads a query that has them; no result cache).
88. **An answer with no rows keeps its columns** (`App::query_as`: one empty batch with the
   plan's schema): a frame learns its columns from `LIMIT 0` (`frames_check.py` fails without it).
89. **`pip install pondra` alone answers queries** (ADR-024): without pyarrow, rows come as the
   node's JSON with nulls put back as `None`; only tables (`collect()`, pandas, Polars) need it,
   and say so. `try_packages.sh` runs `package_check.py` before installing pyarrow (0.22.0's
   client fails it).
90. **After any install, pondra runs with nothing set up** (ADR-024): `python -m pondra` finds the
   binary wherever pip put it; the installers leave their folder on the user's PATH (and on
   Windows on this terminal's). `try_packages.sh` checks `command -v pondra` in a clean shell,
   and `Get-Command pondra` plus the user's `Path` on CI's Windows (both fail without the PATH step).
91. **The shell's lakes found beside it are the session's, never the catalog's** (ADR-024,
   `ddl::attach_found`, `serve --attach-found`): attached in memory like `--attach`, skipping a
   name the catalog attaches, and a lake that won't open never stops the node. `smoke.py`: "the
   shell attaches the lakes beside it", "…for that session only: nothing saved in the shell's lake".
92. **`FROM t` is `SELECT * FROM t` wherever SQL comes in** (`routines::expand`, `select_star`,
   `FROM_FIRST`): DataFusion plans a FROM-first select as no columns. `harness.py schemas` and
   `smoke.py` fail without it.
93. **Only a keyed table's first file drops delete markers** (`tier::run_job`: `first`): the fold
   job whose range starts where the table's files end, when it has none. A round deals a job per
   node, and the others' older rows are in that job's file; they keep their markers, expired rows
   and a view's emptied groups, as every later fold does (invariants 5, 19). `harness.py deal`: a
   first round on three nodes, deleted keys stay deleted and a view keeps an UPDATE of a total;
   both fail without it.
94. **A client's names mean what SQL's do, from the connection and from a frame** (ADR-025):
   `view` is a stored query (`CREATE VIEW`) unless `materialized=True` (`CREATE MATERIALIZED
   VIEW`), in Python's `db.view` and `to_view` and JavaScript's `view`; a connection's verb takes
   what the frame's is called on (`db.view(name, frame)` is `frame.to_view(name)`, `db.write_table`
   is `frame.write_table`); a materialized view's options without `materialized` are refused.
   `frames_check.py` section 5 fails with 0.22's client.

95. **Files outside the lakes are listed once a statement, and never kept longer** (`ext::LISTED`
   through `ext::scope`/`listing` at every door; a spread query's nodes get the coordinator's list:
   `Slice::ext`, `ext::prime`; DataFusion's own list-files cache is off, `Lake::open`). A file added
   to a folder or changed under its name is read as it is by the next statement. `harness.py
   outside`: "a file changed under its name, or one more in a folder" fails with the list kept
   across statements, and with DataFusion's cache on (it never expires).
96. **A file outside the lakes is cached only as the version its statement listed** (`cache::Outside`:
   the e-tag, time and size a listing or HEAD gave; fetched with `if_match`; a reply of another
   version is read, not kept). Only a lake's own `data/` goes through its caches and SSD tier as it
   is. `harness.py outside` (a Parquet file rewritten at the same size) fails with the version out
   of the key; `clouds`' "a file beside the lake, changed under its name" fails with a lake's
   bucket cached whole.
97. **Who reads a file is checked, and an `ext:` name carries no trust** (`ext::check`,
   `check_files`): a URL needs a secret whose scope covers it, or the node's owner (the shell,
   `local()`, a node running a share its coordinator checked); a path on the node's machine only
   its owner; every file another engine's log names is checked, not just its folder. Anyone can
   write an `ext:` name by hand, so a Spec never says which secret to use or who may read.
   `harness.py outside`: the refusals.
98. **A bucket is read with one secret** (`ext::create`): a second scope in a bucket, or the same
   scope twice, is refused, since a bucket's store is registered once (`ext::register`).
   `harness.py outside`: "one secret a bucket".
99. **Nothing writes into a lake but its own catalog's writers** (`copy::copy_to` refuses a target
   in this lake or an attached one; `CachedStore::outside` and `delete_stream` refuse writes and
   deletes under a lake's prefix, whoever asks). `harness.py outside`: "…never into a lake, not
   even by the node's owner"; `clouds`: "COPY … TO into the lake: refused".
100. **A `COPY … TO` a folder spreads only when every row is written by one node from its own
   share** (`spmd::copy`: the plan is `Split` with no exchange and no sort on top; the coordinator
   writes its share and the log tail). A spread that fails takes away what it wrote, then one node
   writes it all. `harness.py outside`: "…an aggregate or a LIMIT… from one node" and "…a lake
   table's files and its log tail" fail without it.
101. **Iceberg deletes follow sequence numbers and written paths** (`read_iceberg`): an equality
   delete removes rows only from files with an older data sequence number (with equality deletes
   about, every data file carries its own: `Outside::seq`); a position delete names the path a file
   was written at, matched before `allow_moved_paths` moves it. `formats_check.py`'s
   `iceberg:equality` (a row inserted after the delete) fails without the first.
102. **A commit to another engine's table is put-if-absent and names its job** (`write_outside`:
   Delta's `{v:020}.json` with a `txn` action `pondra:{job}`; Iceberg's `v{N+1}.metadata.json` or
   a REST commit asserting the snapshot it read, summary `pondra.job`). A lost race reads again; a
   retried job that committed writes nothing. `formats_check.py`: "INSERT retried with its job:
   applied once".
103. **A feed's rows and its offset commit together** (`feeds::shard`: producer
   `feed:{view}:{partition}`, seq = the next offset, `prev` = the offset it read from): every
   record lands once whichever node runs the partition; a refused append starts again from what
   was committed. `harness.py kafkas`: "a view fed by a topic on three nodes, one killed, then the
   leader: every record once".
104. **Each kind of catalog entry has a prefix of its own** (round 23: `o/` catalogs attached from
   outside, `fd/` feeds, `e/` secrets; `f/` is the functions'). A scan of one prefix must never see
   another kind: feeds under `f/` broke `/functions` ("missing field flight"). `harness.py kafkas`:
   "…its feed kept apart from the lake's functions". A prefix that isn't a kind's is registered by the module
   that owns it (`records::Prefixes`, beside its key functions), and the registry refuses one that starts
   another when it is built (`records`' tests); an installed extension's records go under
   `ex/<extension>/` (`records::of_extension`). `pondra.prefixes` lists them all. `harness.py registry`:
   "every key of a lake that made every kind is under a registered prefix".
105. **A query that reads files on the node's machine runs there alone** (`spmd::sliced`:
   `ext::local`): other machines don't have them. One machine can't show it (every node there
   has the files), so no test fails without it; `outside` checks such a query's answer.
106. **A file outside the lake tells the planner what its listing found, and nothing it didn't**
   (`scan::statistics`, `Files::scan`): rows exact from a Parquet footer (an estimate from
   another engine's log), column ranges only from footers, and no statistics at all for a file
   in a NULL's Hive folder — DataFusion adds partition columns' statistics with no NULLs, so
   `count(k)` counted the NULL folder's rows. `harness.py outside`: "Hive-style folders… (NULL's
   folder too)" fails without it. (Without statistics the join order went wrong: TPC-H over files
   took 20% longer.)
107. **Python never runs inside a node** (ADR-027, `python.rs`). Functions and procedures run on
   workers, `python -m pondra.worker`, beside the node. A worker that dies, runs past its time or
   grows past `PONDRA_WORKER_MB` is stopped and replaced; only its request fails, with why.
   `harness.py functions`: "a worker killed mid-query…" and "a batch past its time limit…" fail
   with the Python inside, or with a worker left serving after its time.
108. **A worker costs nothing when unused** (principle 6). Workers start when first asked for,
   and stop after `PONDRA_WORKER_IDLE_SECS` idle (60); the reaper ends when none is left.
   `harness.py functions`: "idle workers are gone…" (`/stats` `python_workers`).
109. **A procedure called by a procedure takes no slot** (`python::Use::Procedure { nested }`): it
   would wait for its caller's slot, which waits for it. Functions' batches have slots of their
   own, so a procedure's query using a Python function never waits for a procedure's.
   `harness.py functions`: "procedures calling procedures take no slot…" hangs without it
   (`PONDRA_PROCEDURES=2`).
110. **A function has no connection to the lake.** A query may run it over millions of rows on
   every node, and a lent token belongs to a procedure's caller. `pondra.sql` in a function is
   refused (`client._inside`), and a worker forgets the connection after each call
   (`_current`, `_last`). `harness.py functions`: "a function has no connection…".
111. **A secret goes only to a procedure's own code, and never out of it.** `GET /secrets/{name}`
   answers only a lent token. What it hands out is replaced by `***` in that procedure's notices,
   its error and the run log (`Lease::redact`), and so is the token. `harness.py functions`: "a
   secret read by a procedure never shows…" fails without either.
112. **A task's tick is committed before it runs, and marked done after its line is in the run
   log** (`runs::due`, `jt/`; `Run::end` answers when written). A leader that finds a tick claimed
   and not done runs it again, with the same job (`task:{name}:{tick}`) and run id, so its writes
   land once and the log has it. `harness.py functions`: "a task through a leader failover: each
   tick's writes once" (ticks == distinct jobs: a leader killed between a tick's end and its
   line's write left one uncounted before the wait).
113. **A query calling a volatile Python function is never answered from the result cache**
   (`routines::volatile`; a Python function is volatile unless IMMUTABLE or STABLE). A query
   reading a Python table function runs on one node (`routines::pinned`): each node would call
   it. `harness.py functions`: "a volatile Python function isn't answered from the result
   cache…" and "…a Python table function runs on one node" fail without them.
114. **An async function works wherever SQL's own do** (`optimize::AsyncBelow`): in a GROUP BY,
   an ORDER BY, a window or a COUNT(DISTINCT), a projection below computes it. A spread plan
   lets `AsyncFuncExec` (`async_func`) split, so each node runs its own rows. `harness.py
   functions`: "a Python function anywhere a SQL one goes…" and "…each node runs its rows
   through its own workers" fail without them.
115. **Procedures calling procedures don't grow the stack by a query each** (`App::query_as` and
   `write::on_node_as` make their futures on the heap, `#[inline(never)]`). A query's future is
   over 100 KB, and 16 nested SQL procedures overflowed a worker thread. `harness.py procedures`:
   "procedures calling procedures stop 16 deep" killed the node without it.
116. **What a procedure prints reaches its caller through every door**: the `x-pondra-notices`
   header (and the Python and JavaScript clients, the shell, `pondra run`), a Postgres NOTICE,
   and MCP's `notices`. `harness.py functions`: HTTP, Postgres, MCP, JavaScript and the shell,
   each "sent to …".

117. **A deterministic function's work is its distinct arguments** (`pyfn::distinct`): an
   IMMUTABLE or STABLE Python function called per row gets each distinct argument tuple of a
   batch once, and its answers are spread back to the rows; a volatile one, or a vectorized one
   (it may look across rows), gets every row. `harness.py functions`: "an IMMUTABLE function gets
   each distinct argument once a batch…" takes 1,000 s without it (past the batch's time limit).
   (107's error names the worker's end because `python::ask` waits up to a second for its exit
   status: its pipes close a moment before the OS reports it gone. CI's busy runner lost that race
   once in a while, round 24's second fix.)

118. **Another engine's append is recorded once, and only on the version it was written on**
   (ADR-028, `iceberg::record`): the leader checks `assert-table-uuid` and
   `assert-ref-snapshot-id` under the lake's lock, against the version last published, and
   answers 409 otherwise (the writer retries on top). A snapshot id already recorded (the job
   `iceberg:{table}:{snapshot}`) is answered as done, before any requirement is checked.
   `harness.py writes`: "two writers at once…" (a lost append without the check) and "a commit
   sent twice…" (a duplicate without the job).
119. **An outside append's rows are the table's own, never the writer's files** (`iceberg::update`):
   they are read and written again, as a bulk INSERT's are (row ids, the table's layout), or go
   through the log when views or tasks follow the table (`write::follows`). The writer's data files
   go once recorded; its manifests go with the table's replaced files, after the retention period
   (Iceberg 1.10 reads its own manifest list once more after a commit). `harness.py writes`: "…the
   rows are the table's own (row ids), the writer's files gone" and "a view of the table follows".
120. **The version published for an outside commit carries the writer's snapshot id**
   (`iceberg::publish`'s `Named`): PyIceberg and Java look their commit up by it after a retry.
   So a version's number (its file `v{N}.metadata.json`, its sequence number) and its snapshot id
   are two things now; only the number names files. `harness.py writes`: "…its snapshot found by
   its id".
121. **Only files in the table's own `data/` folder are taken, and nothing else is deleted**
   (`iceberg::parse`, `inside`): a manifest naming a file anywhere else — another table's, a path
   with `..` — is refused before anything is read. `harness.py writes`: "files outside the table's
   folder" (refused, and the file still there).
122. **A cached function answer is reused only for the same definition and arguments, within its
   lifetime, and only after success** (`pyfn::Answers`: keyed by the routine's JSON and the
   argument row). `harness.py answers`: each check fails without its part.
123. **A live query sends an answer only when one of its tables changed and the answer with it, and
   nothing runs once its client goes** (`live.rs`: a print of its tables' definitions and the
   commits touching them; a keep-alive line every 15 s notices a gone client). `harness.py live`:
   "…none for other tables or the same answer" and "closed: nothing runs…" (`/stats`
   `live_queries`). A page's live queries share one connection (`POST /live` with `queries`, each
   line naming its own: `live.js`): a stream each, six Live cells held all six of a browser's
   connections to the node, and every other request waited. `harness.py live`: "several on one
   connection…"; `console_check.py` (`work`): seven live cells, then Python.
124. **A temporary table is its session's alone, and a query reading one runs on its node and is
   never answered from the result cache** (`temp.rs`; `temp::mentioned` in `App::query_as`,
   `server::query`). `harness.py temps`: "another session doesn't see them", "a query spread over
   three nodes reading one runs on its node, with the same answer" (the other nodes have no such
   table), "not answered from the result cache".
125. **A change to another lake's table is its leader's, with everything it reads that the leader
   can't read sent along** (`change::for_leader`: this lake's tables, files here, the session's
   temporary tables, as `__sent_N`). `harness.py across`: that lake has tables of the same names
   with other rows, so a relation not sent reads the wrong rows.
126. **Each fallback name is its standard name** (ADR-028): DuckDB's, Polars' and PySpark's names
   map to the same code, never a second one. `harness.py names` compares their answers and runs
   every name in `dataframe-api.md`'s table.
127. **A folder named relatively is where the node runs, made absolute** (`ddl::full`: canonical if
   it exists, otherwise absolute with `.` and `..` removed, since object stores refuse them).
   Delta and Iceberg tables written to one (`write_delta("out/x")`) and read back
   (`read_delta`, `read_iceberg`, `delta_scan`), and an Iceberg `location`, are always absolute.
   Tested by `harness.py names`.
128. **A frame shows itself in a notebook** (`_repr_html_`). In `frame.py`, `all`, `len` and friends
   are Polars' expressions, so Python's own must be reached as `builtins.all`, `builtins.len` and
   so on. `package_check.py` calls the display. `anywhere_check.py` fails on any error a notebook
   shows, because IPython turns a failed display into text and the cell still passes.
129. **A table keeps its folder through a rename** (`TableMeta.folder`, `store::folder`): its files,
   and its Delta and Iceberg copies, stay where they are, so other engines keep reading them. A new
   table under a used name gets a folder of its own, `name__N` (not `~`: object_store
   percent-encodes it, and the files would be written where no reader looks). `harness.py renames`.
   The log's rows are kept under a table's name, so a rename sends the table's and its
   `{t}$deleted`'s to files first (`ddl::rename`): left in the log, an `UPDATE`'s old versions came
   back (`harness.py columns`, now and then).
130. **NOT NULL and DEFAULT hold on every door** (`defaults.rs`): `check` in the log's `queue`, in
   `change.rs`, `kafka.rs` and Flight; `checked` for a bulk INSERT's stream; and in
   `write::prepare` for `pondra sql`, which writes its rows to the log itself. `harness.py found`:
   "NOT NULL refused by name on every door…" and "pondra sql: NOT NULL refused…".
131. **The Postgres port's catalog is the lake's** (`pg_catalog.rs`), with stable oids (a hash of
   the name), `pg_type`'s functions under Postgres's own names (ADBC picks a type's binary format
   by `typreceive`) and listed in `pg_proc`, a `regproc` column compared with `0` compared with
   `-`, and joined to a function's `oid` joined by name (Npgsql learns the types that way).
   Visible (`pg_table_is_visible`, `pg_function_is_visible`) means on the search path: `public`,
   the session's temporary schema and `pg_catalog`, so `\dt` and SQLAlchemy's default schema list
   only those, as on Postgres.
   Registered only for SQL that names the catalog (`wanted`), so other queries pay nothing.
   `clients_check.py`: dbt's rows equal Postgres 16's; psql, SQLAlchemy, pgjdbc, psqlODBC, ADBC
   and Npgsql 4.0 and 8.
132. **A lake's table is a `BASE TABLE`** to `information_schema` (`query::Table`), and nothing
   else changes: it passes every call through, its plan included, so DataFusion plans it as
   before. `harness.py found`.
133. **A time without seconds is a timestamp** (`optimize::seconds`): the `Seconds` optimizer rule
   gives a literal DataFusion would cast its `:00` before it is folded, and `query::strict` does
   the same for rows being written. `harness.py found`.
134. **The console's answers are exact** (`server::typed`): rows as lists, so a join's repeated
   column names survive; decimals, and integers past 2^53, as text. `harness.py found`,
   `console_check.py` (a live answer's decimals to their scale).
135. **A `files()` listing is never a remembered answer** (`server::query`'s volatile words): files
   change without a catalog commit. `harness.py found`.
136. **`DO` is an admin's, and its errors count lines from the code's first** (`routines::do_of`
   drops the newline after `$$`; a DO block's errors carry no routine name). `harness.py
   procedures`.
137. **A folder of lakes' server holds no lake.** Each database is a node in the server's own process
   (`node::Options::database`: advertised at `host:port/db/name`, attached to the folder's lakes, its
   settings with `PONDRA_SERVER_URL`), kept by a supervisor of its own (`node::kept`), so its failure or
   restart is its own and the other databases go on. It binds no port: the server routes Postgres by the
   startup message, handing the connection to its door (`pg::Door`), and HTTP by `/db/{name}`, calling its
   router. `harness.py server` (local, `--s3`).
138. **The console asks only the node that served it** (no CDN or other hosts; its page, modules
   and style sheet are `include_str!`ed and its fonts `include_bytes!`ed from `brand/fonts/`;
   extensions are the node's own files). `console_check.py`: "every request went to the node", in
   every part, with and without an extension.
139. **A view of files is a view** (`StoredView.external`, `ext.rs`): `CREATE EXTERNAL TABLE` stores
   `SELECT … FROM read_*(…)`, copies nothing, and `INSERT` into one over a folder is `COPY … TO
   folder/ (APPEND true, …)`, from a node and from `pondra sql` (`write::by_inbox`, a guest's inbox path, calls
   `view_write` too); an `INSERT` into any other view is refused, never a table made. A folder's
   keys are declared (`hive_types`), so an empty folder has its columns. The `ext:` tables such
   views read are deregistered in listing sessions. `harness.py external`.
140. **`to_timestamp` answers a TIMESTAMP with no zone** (`optimize::register_zoned` re-makes
   DataFusion's function with `naive()` config, and again in `with_updated_config`), whatever the
   session's zone; text naming a zone is converted to UTC. `harness.py found`.
141. **A session's `DO` blocks share one worker** (`python::KERNELS`): only a `DO` with a session at
   depth 1 goes to it (`routines::python`); it ends with the session (`temp::end`), idle after
   `PONDRA_SESSION_IDLE_SECS`, or past `PONDRA_WORKER_MB`; another session, and a block with none,
   share nothing. Its variables (`GET`) and restart (`DELETE /sessions/{id}/python`) are an
   admin's. `harness.py procedures`; `console_check.py` (Variables, Restart, the admin check).
142. **`pondra serve PATH` guesses only the unambiguous** (`cli.rs`): a folder holding other things
   is never made a lake, the current folder only when named; `--lake` on a folder of lakes and
   `--lakes` on a lake are refused with the command meant; one lake's options (`--flight`,
   `--kafka`, `--attach`, `--advertise`, `--attach-found`) are refused with `--lakes`, and every
   other reaches each database's node (`Options.node`). A folder whose first node has claimed a
   term but not yet made the catalog is a lake being made (`dbserver::is_lake`): nodes started at
   once on a new folder by its name all join it (two of three exited). The shell's lake is guessed
   the same way (`cli::opened`): a word that isn't a folder and is a command with a letter left out
   or two swapped is refused with the command meant, and a folder holding other things, or lakes, is
   never made one. `harness.py server`, `cluster.py race`, `smoke.py` ("a mistyped command isn't
   made a lake…").
143. **A database's node isn't stopped while in use** (`dbserver::Busy`): an open Postgres
   connection or an HTTP request (until its answer's last byte) holds it; idle time counts from
   when the last one ended; `reap` checks again under the lock before it stops one. `harness.py
   server`: "a database with a connection open isn't stopped…" (on simulated R2, `CREATE DATABASE`
   through psql took longer than the idle time and lost its node before this).
144. **The brand has one source** (`brand/`): nothing else draws the mark or is a logo or favicon;
   the console and the site take it from there. `tools/brand_check.py` (the repository, `--node`,
   `--site`).
145. **Everything the console shows is registered** (`core.js`: `register.*`), the core's own
   parts as an extension's: its views (Data, Workspace, Details, Variables, Runs: `register.view`,
   either side), its kinds of file (`register.doc`), cells, answers' views and actions;
   registrations made while the page starts are drawn with the core's (`started` is set after the
   first drawing). `console_check.py`: the extension's section, tab, view and action; views moved.
146. **The console's files are tagged by their contents** (`console::FILES`: a hash, `no-cache`,
   `304` on a match), so a new binary's console is never a stale one; gzipped when the browser
   takes it; the console's own scripts and style sheet served without whole-line comments,
   blank lines and indentation (`console::lean`: a comment after code too, when no quote or `/`
   follows its `//`), so they hold no string or template literal over several lines. `console_check.py` (every part runs the served code; `budget`: the 304s).
147. **A lake's own files are readable by its readers** (`ext::own_file`), and `GET /objects` reads
   the catalog only (no query). `harness.py external`, `console_check.py` (a file read as a
   table).
148. **A lake's own files are replaced only by their version** (`store::replace`, ADR-034 §4):
   `files/` alone may be overwritten, and only by a `PUT` whose `If-Match` is the version a `GET`
   gave (`412` if it changed: `store::Changed`; `409` with no `If-Match` on a path that exists).
   Everything else in a lake is still never overwritten, which is what lets it be cached; so
   `files/` is never cached: `store::replaceable` keeps it out of the SSD tier (`put` and
   `object`), and DataFusion keeps no list of files (`with_list_files_cache_limit(0)`), so every
   node reads a replaced file at its next statement. `harness.py external` (both nodes read the
   new rows; `--s3`: nothing under `files/` in the tier).
149. **The console keeps its budget** (ADR-034 §7): its scripts and style sheet at most 70 KB
   gzipped as served, first paint under 400 ms, a key under 8 ms in a 1,000-line file, a 10,000-row
   scroll's p95 frame under 20 ms; and axe finds nothing (WCAG 2.1 AA, contrast included), light
   and dark. A change that breaks one makes room first (the ADR's measures: a line highlighted at
   a time, the width in steps, rows drawn in sight). `console_check.py` (`budget`, `layout`).
150. **The editor's highlighting is the whole text's** (`editor.js` `LINE`): each line highlighted
   from the state the one before left (a block comment, a quote, a triple-quoted string), and
   again only as far as a change moves that state, which is what opened a run (`/*`, a quote),
   never a word (an alias `c` once opened a comment). `console_check.py` (`budget`: the lines drawn
   equal to the whole text highlighted, after edits that open and close comments and quotes;
   `files`: an alias `c`).
151. **`run` is Pondra's own procedure** (`workspace.rs`, ADR-033): `CALL run('path', name =>
   value…)` runs a file of the lake's (`.sql`, `.py`, `.ipynb`, or `notebooks/<name>`: its newest
   version), never a procedure of that name (`CREATE PROCEDURE run` is refused). Its values are
   worked out once, as the caller, and bound, never pasted in (`routines::bind`: every `$name`
   missing is named). A file's run is a row of `pondra.runs` named `files/<path>@<version>`, the
   version that ran; its statements get the job's parts, so a retried run writes once. `harness.py
   workspace`.
152. **A file that runs Python needs an admin** (`workspace::run`): a `.py` file, or a notebook with
   a Python cell, runs code on the node, as `DO` does; a writer runs `.sql` files with its own
   rights for each statement, a reader none. Runs inside runs stop 16 deep. `harness.py workspace`.
153. **A file is a file, whoever wrote it** (ADR-029 §1, `adopt.rs`): another engine's appended
   file is recorded where it was written, never copied, once its footer shows it holds the
   manifest's rows, the table's types (by field id, else name), no NULL in a NOT NULL column and
   one partition value; its `lineage` (a first row id, the commit that recorded it, its time)
   gives its rows' system columns, `_row_id` by the row's place in the file (Parquet's row number:
   `scan::adopted`), in every read (`query::read_files`, `files_once`: merges, purges); a merge
   writes them out. Copied instead (round 25's path) when the table has a renamed or dropped column
   (Delta readers go by name: `adopt::fits_as_written`). Pondra's
   own files written without a leader take lineage too, never a rewrite. `harness.py adopted`,
   `writes`.
154. **A table's layout is published for writers** (`iceberg::Layout`): `partition_by` as partition
   spec 1 (spec 0, none, stays for manifests written before), every file's partition record in its
   manifest entry; a `cluster_by` on one column as the sort order; a key as identifier fields
   (required). A new version is published when the schema or layout changes, not only the files
   (`Published::shape`), and at once after `ALTER TABLE … COLUMN`; a renamed column is in the name
   mapping by both names. `harness.py adopted`.
155. **Row ids and log places can't wrap** (ADR-029 §11): row-id blocks come from their own counter
   (catalog `b`, moving only when a node or a bulk write takes a block: `log::To::block`,
   `reserve`), never from commit numbers; a log row's place is `log::ord` (segment << 24, then its
   row), and a segment with more of a table's rows than that takes the numbers after it
   (`log::span`), which a Kafka fetch looks back over. `harness.py ids`.
156. **The REST catalog makes, renames and drops tables and namespaces as the SQL does**
   (`iceberg::create`, `drop_table`, `rename`, `create_namespace`, `drop_namespace`): each is the
   statement, run as the caller (DDL: an admin's); a namespace's properties but `owner`, and a
   namespace not empty (409), are refused by name; what
   Pondra's tables can't be (a type, a spec of two fields or by bucket, a descending order, a
   staged create) is refused by name, and a table made answers its first published version.
   `harness.py adopted`.
157. **Another engine's change is made against the table as Pondra has it** (ADR-029 §2–3,
   `iceberg::parse`, `adopt::record`, `adopt::stale`): a commit's snapshots (one after another, the
   last made main) may add files and take the table's files out (copy-on-write `DELETE`, `UPDATE`,
   `MERGE`, overwrite), in one catalog commit, sealed files too (their manifests unsealed); a file
   taken out must still be the table's (409); a commit that takes files out while the table has
   rows in the log or changes not yet purged gets 409 once they are tiered, purged and published
   (`iceberg::up_to_date`). Position-delete files (merge-on-read) are taken as written, each data
   file they name the table's (`iceberg::deleted`, `adopt::mark`); a delete file taken out must name
   only files taken out too (`iceberg::still_deleting`). Refused by name: equality deletes on an
   append table, `replace`, changes to renamed tables and to tables followed by what can't take
   rows back (`views::can_follow`). `harness.py rewrites`, `formats_check.py --spark … --only commits`.
158. **Another engine's schema change is `ALTER TABLE`** (`iceberg::schema_sql`): a commit of
   `add-schema` and `set-current-schema` alone (the name mapping's `set-properties` taken and
   dropped: Pondra publishes its own) is diffed by field id against the published schema into
   DROP, RENAME, widening ALTER COLUMN TYPE and ADD COLUMN statements, run as the caller; a new
   required column, a reorder, a changed key or a narrower type is refused before any runs.
   `harness.py rewrites`, `formats_check.py --spark … --only commits` (Spark's ADD COLUMN).
159. **A file commit is a commit through the log** (ADR-029 §7, `adopt::file`, `log::Filing`,
   `Segment::files`): a bulk INSERT's files and other engines' commits go through the sequencer
   with the views' derived rows and the jobs' marks, in one catalog write (`t/` under the lake's
   lock); the views derive from the files' rows (and take back the rows taken out or deleted:
   `{t}$deleted` rows passed to `derive` only). The change feed, `/watch`, Kafka topics and tasks
   read a file commit's rows from its files (`Lake::filed_rows`, `deleted_rows`, `query::tail_of`),
   a big one a piece at a time. A bulk INSERT stamps its files' system columns only when nothing
   follows the table (`write::stamp`); files stamped under a reserved commit meeting a table
   followed since go again without them (`write::AGAIN`). `harness.py followers`.
160. **Deleted rows are positions** (ADR-029 §4, `DataFile::deletes`, `deleted`): cold reads skip
   them by Parquet row selections (`scan::with_deletes`, `placed`, `adopted_in`); the hot columns
   hold an append table's file without them, under a key naming its deletes (`hot::key`), and a
   file with a lineage with its system columns from it (`hot::column`): every file of a table is
   read through `hot::HotFiles` (round 28's fix: they had been left out, TPC-H SF1 from memory
   3.48 s instead of 2.03 s); Pondra's purge writes one position-delete file per partition (`tier::purge`,
   `write_positions`) instead of rewriting files; maintenance rewrites a file a tenth deleted
   (`tier::mostly_deleted`). A replaced file's delete files go with it after the retention period,
   unless another file still names them (`TableMeta::garbage_deletes`, `tier::named_deletes`).
   Published as Iceberg delete manifests and Delta deletion vectors (inline, reader 3 and writer 7).
   `harness.py changes`, `rewrites`.
161. **A published version never looks like a change it isn't** (`iceberg::publish`,
   `delta::publish`): a file listed again is an existing entry with the sequence number and snapshot
   that first added it (`Published::since`, and the manifests a version drops, read); a version whose
   rows didn't change (`TableMeta::rows_at`, the last purge) only rewrote files: Iceberg's `replace`,
   Delta's `dataChange: false`. Writers' own conflict checks pass over Pondra's merges.
   `formats_check.py --spark … --only commits`.
162. **A writer's change to files Pondra rewrote since is carried over** (`adopt::carry`): a file it
   takes out or deletes rows of that a merge replaced (`TableMeta::replaced`, kept while the file
   is) has its rows found where they are now by row id, and deleted there by position; a row changed
   since is a 409. `harness.py transactions`.
163. **A transaction is one commit** (`iceberg::transaction`, `record` over several commits): every
   table's change is checked, then all go in one `adopt::file`, or none; a keyed table's changes go
   a table at a time. `harness.py transactions`.
164. **An upsert table that others read publishes every round** (`tier::shadow`, `TableMeta::shadows`):
   the older versions a round's files replace and its delete markers become positions, found by
   key; once a table held one generation (made, or compacted) every generation is published
   (`outside::publishable`). Its `_deleted` is never published (`TableMeta::marker`: Iceberg reserves
   the name). Pondra's own reads of keyed files pass over those positions (`query::files_once`).
   Another engine's change to a keyed table is rows for the log (`iceberg::keyed`, `adopt::upserts`):
   its rows upserts, the keys it deletes (files taken out, positions, equality deletes by the key)
   markers before them; tiered and published before the answer. `order_by` and merge tables refuse
   it. `harness.py upserts`, `formats_check.py --spark … --only commits`.
165. **Data files carry no Arrow schema in their footers** (`file_formats::parquet::plain`): Parquet's own types only,
   so other engines' Arrow reads strings as strings, not views (PyArrow can't yet take rows of a
   `string_view`, which PyIceberg does to apply a position delete). `harness.py upserts`.
166. **Finding Python never waits on one Python** (`python::candidates`, `probe`): every Python the
   machine has is tried at once, each for `PONDRA_PYTHON_PROBE_SECS` at most; a worker must say
   hello (`worker.py` `hello`) within `PONDRA_WORKER_START_SECS`, and a worker's error carries the
   last lines it wrote. The Python chosen in the console (`PUT /python`, loopback and admin only) is
   kept in `python.txt` beside the console's settings and tried first next time. `tools/package_check.py`
   (`--python auto` with a Python that hangs on the PATH).
167. **A session's worker is never out of step with its cells** (`python::ask_session`): a cell the
   caller stopped waiting for is drained before the next one is sent (or the worker restarted, with
   a notice, if it doesn't end); an interrupt (`POST /sessions/{id}/python`) is SIGINT, raised only
   while a request runs (`worker.py` `_running`), so the variables stay; Windows stops the worker.
   `harness.py procedures`.
168. **The console's settings are the machine's** (`console::settings`, `save_settings`): read by
   anyone, written only from loopback, one JSON object of at most 64 KB, written whole (a temporary
   file renamed); a page on another machine keeps its own in its browser. `console_check.py` (`layout`).
169. **A download is every row, as the file says** (`server::render`, `xlsx.rs`): `?format=csv|tsv|ndjson|
   parquet|xlsx` runs the statement again and writes all its rows, not the 10,000 the console
   shows; a workbook over Excel's 1,048,575 rows is refused with the way out (CSV, Parquet), never
   cut. `harness.py clients` (each format read back: pandas, pyarrow, openpyxl).
170. **What the page needs later loads later** (ADR-034 §7, round 29): Runs, Variables, Settings,
   search and choosing the Python (`more.js`), a table's, a file's or an answer's details and a
   table's profile (`details.js`), a data file (`data.js`), charts
   (`chart.js`), plans (`plan.js`) and their style (`more.css`) load the first time they are used,
   through `R.helpers` (no import of `console.js`); each at most 8 KB gzipped. The first load stays
   within 149's 70 KB. Markdown (`md.js`), Jobs (`jobs.js`), Settings, the key list and the
   sign-in dialog (`settings.js`), a SQL file's Messages and its answers' numbers in the gutter
   (`stmts.js`), and the files' menus and a cell's ⋯ (`more.js`) too. A SQL file's editor and
   answers (`sqlfile.js`, as `pyfile.js` is a Python file's), renaming a file (`rename.js`), the
   tabs' and the panes' menus (`tabs.js`), live queries (`live.js`), the database pill's menu and
   New database (`objects.js`), the grid's editing, menus and filter dialog (`gridmore.js`), the
   Data tree's other objects (`groups.js`), uploads (`upload.js`), users, roles and who has access
   (`access.js`), a table's own tab (`table.js`), and a sign-in's return through a provider (`sso.js`, which core.js waits for only when the address carries one) too; the lake's summary loads with Details
   (`details.js`). `console_check.py` (`budget`).
171. **A page of an answer is that answer's rows** (`pages.rs`, `server::page`): every answer the
   console gets is kept whole, under a random id, and a page is a slice of it: the same rows in the
   same order, never the query run again while it is kept; a download (`/sql/pages/{id}?format=`)
   writes every row of it, and only once it is gone does the console run the statement again. Kept within
   `PONDRA_PAGES_MB`, 20 minutes after it was last read; a page of one gone is `410`, never another
   answer's rows. `harness.py found`, `console_check.py` (`grid`).
172. **A notebook's Markdown runs nothing** (`md.js`): the text's HTML is escaped but for tags that
   can't run script or load anything (`br`, `kbd`, `sub`, `sup`, `u`, `mark`, …, no attributes); a
   link is followed only to `http(s):`, `mailto:`, a place in the page or a lake file; a picture is
   `http(s):`, a `data:image/…` or a lake file read with the page's token. `console_check.py` (`work`).
173. **One listing of what a lake holds** (`ddl::listed`): `pondra.tables` (the shell's `.tables`,
   `SHOW VIEWS`, `SHOW MATERIALIZED VIEWS`) and the console's `/objects` are built from it, so a
   table, a view, a materialized view (and its `_final` table) and an external table are called the
   same everywhere; `information_schema.tables` stays as the standard has it (a materialized view a
   `BASE TABLE`), for the tools that read it. `harness.py external`.
174. **The console's actions are SQL (or its Python)** (`objects.js`, ADR-034's third list): every
   menu on an object runs or opens the statement it stands for, one that can't be undone asked
   first; a kind of object is `register.objectKind`, an action `register.objectAction`, so new
   objects (users, grants, flows, an extension's) add a kind, not a tree. `console_check.py` (`work`).
175. **An answer's columns are named apart** (`routines::output_names`): a query DataFusion would
   refuse for two columns of one name (`SELECT ts::date, *`, `SELECT id, *`) runs, a cast named as
   its column or, beside another of that name, as written, a column named twice `id_1`, and a
   scalar subquery named as another item (DataFusion names it by its column: two of `count(*)`) or
   an expression written twice (or but for a cast, which DataFusion's names leave out), as written,
   or with `_1` when DataFusion names the first as written too (`NULL`, `count(*)`: no literal or
   cast in it; `harness.py minmax`'s INSERT of two NULLs failed without it);
   a query that needs no name given is sent as written. Calls that differ only by a cast
   (`sum(id), sum(id::DOUBLE)`, which an aggregate refused as two of `sum(t.id)`) are told apart
   (`routines::casts_apart`): each later form's arguments that cast a column go in `coalesce(…)`,
   once, twice, …, alike in the SELECT, HAVING, QUALIFY and ORDER BY, and the planner takes the
   coalesce out again. `harness.py names`.
176. **One check at every door** (`auth::WHO`, ADR-035): HTTP, Postgres, Kafka and Flight each work
   out a `Principal` (a token's role, or a user's grants) and run the request inside `WHO.scope`;
   anything that reads tables for it (`query::guarded`), writes (`auth::allows`), streams rows
   (`auth::check_all`) or uses a secret (`ext::usable`) asks it. Work no door started (tasks, the
   leader's own) runs as the node. A door that can't tell who it is refuses (no principal is never
   "everything"). Every stream that goes on (the commit feed, `/watch`, `/live`, Flight's follow) ends
   through `rights::follow_until`: asked again as each commit that moves the lake's rights is applied,
   on every node, and at its credential's end; none polls. A wait inside one request (Kafka's long-poll
   fetch) ends on the same (`rights::moved_or_ended`) and answers what it has, so its next request signs
   in again. `harness.py users`.
177. **A password is kept as SCRAM's verifier, a token as its hash, a secret sealed by a key the master
   key wraps** (`users.rs`, `ext.rs`): the catalog gives none of them away, and nothing is written in
   the clear. `harness.py users`, `harness.py secrets`.
178. **A request can't stop a node; the node's own work still can** (`panics.rs`, `spawns.rs`): panics unwind.
   Start every loop the node can't do without on its list, `node.tasks.spawn_node(Vital::Stop, …)` (a panic in it
   stops the node through its lifecycle), on whichever floor it is: the spawns are the base's; a request's work runs in `panics::door` (HTTP's guard, each Postgres
   statement) or in its connection's own task (Kafka, Flight). Never `panic = "abort"` again; never
   a plain `tokio::spawn` for a loop that commits, tiers or follows. `harness.py safety`,
   `tools/fuzz_doors.py`.
179. **With a certificate, nothing crosses a network in the clear** (`tls.rs`): every door takes TLS
   on its own port; a plain connection only from the node's own machine (unless
   `PONDRA_TLS=optional`); a call to another node is `tls::url(…)`, never `format!("http://…")`;
   with `PONDRA_TLS_CA`, the nodes' key only over a connection with the authority's certificate.
180. **Every statement a door is sent goes through `audit::statement`** (`audit.rs`): it is where a
   user's quota (`users::Quota`) is taken and where the audit log is written; a new door or a new
   statement path calls it, once (a nested call is its caller's). A statement that makes a user, a
   token or a secret is kept with its values as `'***'`; `pondra.audit` is a superuser's and is
   never answered from the result cache.
181. **Every save of a lake file is kept** (`files::keep`, ADR-035 §8): a new way to write
   `files/` from a door calls it after the write succeeds; `files/.versions/` is never listed by
   `files()`, and `?version=` reads only that file's own versions. Notebooks are one file each.
182. **A cold start waits only for what serving needs, and the bucket is never stormed** (C5): the
   catalog's compactor and garbage collector start at `store::serving()`; work that can go beside
   serving (a checkpoint, the lake's keys, the leader's mark) does. Every request to a bucket goes
   through its `budget.rs` turns (a new store builder gets `.with_http_connector(Budget::of(…))`);
   keys many writers add have a random first part; nothing lists the whole bucket on a schedule;
   no key is written by many writers faster than once a second. `tools/cold_trace.sh`,
   `tools/c5_check.py`.
183. **A flow moves in one commit** (ADR-036 §1, which calls it a pipeline; renamed by the owner, 2026-10-01): `views::derive` runs views in `in_order`, each
   taking what the views before it derived in the same flush; the sequencer owes a view's rows to
   the views that follow it (any part with rows, not only a producer's). A view of a GROUP BY view
   is a rollup (`views::merges` with `up`) or refused; a flow is dropped from its end.
   `can_follow` and `row_views` follow the chain. A history view (SCD type 2) is an append view
   whose table has `TableMeta::history`: every read of it goes through `views::history_view`
   (`__start_at`, `__end_at`), so nothing may follow it inline. `tools/harness.py flows`.
184. **Expectations count with the rows, and a refusal is the writer's alone** (ADR-036 §2): a
   view's new rows go through `views::expected` (taken-back rows through `let_in`); counts are a
   part of `pondra$expectations` in the same flush; a `Violation` from packing a group sends
   `log::send` back to check each append alone. Errors that are a row refused are `Violation`
   (23514), tables' CHECKs included (`defaults::check`).
185. **Every error has Postgres's code** (`codes.rs`, ADR-036 §4): a new kind of error a client
   should tell apart gets a typed `Coded` or words `codes::by_words` knows, and a test in
   `codes::tests`. Postgres sends it, HTTP's `x-pondra-sqlstate`, Flight's metadata, the clients'
   `sqlstate`. What the writer got wrong is never the node's 500: a table's definition refused is
   42P16 unless it says a code of its own (`write::definition`), an option a table doesn't take
   22023, a feature not taken 0A000, and a request's body or rows that can't be read 22P02
   (`Request::read`, `server::append_rows`). A refusal a follower forwards from its leader keeps the
   leader's code (`write::post_as`, `codes::received`). `harness.py constraints`, `ddlgaps`.
186. **A transaction is a session's, kept where the session is, and one commit** (`txn.rs`, ADR-036
   §5): every read in it goes through `query::session_for`, which takes its snapshot and its overlay
   (`txn::overlaid`); a new path that reads tables for a session must too, or refuse inside a
   transaction. Writes are kept by `txn::keep`, and `COMMIT` is `Request::Txn` → `commit_here`
   under the lake's lock: the conflict check (40001), then `change::appends` for every table, one
   `change::submit`. Its default is READ COMMITTED: each statement reads the newest commit, and its
   writes take row locks on the leader (ADR-067, invariants 322–325); REPEATABLE READ is the
   snapshot of its first statement. `tools/harness.py begin`; `tools/bench/pgbench.py`.
187. **A key lookup isn't planned, on any door** (ADR-036 §6): `serve::point` recognises one (a
   literal or a parameter); Postgres answers it before anything else in `pg::run`, its `Describe`
   and parameter types from it too; in a transaction `statement::lookup` (phase 0, every door); a one-key UPDATE of a keyed
   table is `txn::point_change`, in a transaction or not.
188. **A session's settings are checked as they are set, and travel with its queries only**
   (`set.rs`, round 31): `SET datafusion.*` is validated against DataFusion's options and
   applied in `query::session_for` (and `write::declared`); a session that has any runs its queries
   on its own node and never from `Results`. Postgres's undotted names are kept for `SHOW`;
   `datafusion.runtime.*` is refused. A script sent without a session gets one of its own
   (`temp::of_script`, `#` in its id: no client can name it), ended with the script.
189. **SQL's CREATE TABLE refuses a table that is there** (`write::there`, 42P07), unless `IF NOT
   EXISTS` (left as it is: no rows added) or `OR REPLACE` (invariant 425). Only `POST
   /tables/{name}` may be sent again (it may add columns at the end). A statement's definition carries its job
   (`TableMeta::made_by`), so two statements making one name at once, on two nodes, never share a table: the leader
   refuses the second 42P07 (`IF NOT EXISTS` takes it for the table that is there: `write::raced`), and only that
   statement's own retry is let through. Before, the second's rows went into the first's table.
190. **Spark's functions never change DataFusion's answers by default** (`store::spark`): only
   names DataFusion doesn't have are registered. Spark's versions of shared names come only with
   `datafusion.sql_parser.dialect = 'spark' | 'databricks'` (`settings::apply`), or under names of
   their own (`spark_floor`, `sparksql::renamed`), which only `spark_sql('…')` writes for them.
191. **sqllogictest exceptions are named, never a bucket** (`tools/slt_check.py` `EXCEPTIONS`): a
   failure left out of the pass rate matches a rule with its reason (plan text, a write explained,
   what the runner makes in Rust, the node's memory, microseconds, an order no query asked for).
   A new kind gets a name and a reason, or it is a failure.
192. **`IF NOT EXISTS` and `OR REPLACE` mean one thing for every kind of object** (round 31): a
   kind without its own handling is wrapped (`Ddl::Unless`: nothing if a relation, routine or task
   of the name is there; `Ddl::Replacing`: a materialized view, or one fed by a topic, dropped
   first, refused while another follows it). Both together are refused. Schemas, databases, users
   and roles take only `IF NOT EXISTS`: replacing one would drop what it holds. `harness.py objects`.
193. **`ALTER MATERIALIZED VIEW v DETACH` keeps the table and nothing of the view** (`ddl::detach_view`):
   the view's entry, watermark and producers go, the table stays as it is (a merge table stays
   one); what follows it keeps following the table. A view with a `_final` table is refused. A view
   fed by a topic stops reading it: its feed and offsets go, from the sequencer's memory too
   (invariant 78), as when one is dropped, and a shard running it looks at its feed after every
   fetch, ending when it changed or went (`feeds::shard`), so one made again under its name fills
   again with its own query. `harness.py objects` (a Pondra node's Kafka port as the topic).
194. **A notebook's SQL and Python see each other the same way in the console and in a run**
   (`console.js` `sqlCell`, `workspace::cells`): a SQL query naming a table the session's Python
   holds runs through Python (`db.sql`, which sends it along); a SQL cell named (`%%sql df <<`, the
   console's **→ name**) leaves `df = db.sql(…)` in Python, a frame, not a copy. Only a single query
   is named: a write never runs twice.
195. **The work runs on an 8 MB stack on every OS** (`cli.rs`): Windows gives its main thread 1 MB;
   a session's making and DataFusion's planning need more there than Linux's main thread lets on.
   Tokio's workers get 8 MB too (`thread_stack_size`): at its 2 MB, the dist build's
   "procedures calling procedures stop 16 deep" (`harness.py procedures`) overflowed one and
   killed the node (CI, PR #2); 4 MB passed. A debug build's get 64 MB (`spawns::runtime`): its async
   frames don't overlap, and the write path's took the 8 MB (three node tests overflowed, 12-11).
196. **Spark SQL is turned into Pondra's where SQL comes in, and nowhere else** (`sparksql::inline`,
   from `routines::expand` and `routines::bind`): `spark_sql('…')` in a FROM becomes a subquery in
   Pondra's SQL (Spark's grammar read by `SparkSqlDialect`; `"text"`, `DIV`, `<=>`, `!`, `RLIKE`,
   `LATERAL VIEW`, `explode`, and the names both have as `spark_<name>`), so a frame built on it,
   a view of it, a spread query or a macro sees plain SQL; it takes a query only. A query that is
   `SELECT * FROM spark_sql('…')` alone becomes that query itself, so its sort holds (DataFusion
   drops a subquery's, and Spark sorts by columns it leaves out); a frame's later steps sort again
   only by columns it kept. PySpark's `spark.sql` sends its queries this way, its writes as
   Pondra's SQL. `harness.py sparksql` (its "by a column it leaves out" fails without the first).
197. **A node that just started answers only once it holds what its leader had** (`cluster::catch_up`,
   `Lake::caught_up`, in `query::session_for` and `write::on_node_as`): restarted after a failover,
   its catalog view reads no WAL, and what the new leader took over from the old one's is flushed a
   moment after it leads, so a table made just before the kill was "not found" there. Only a node
   reading the commit stream catches up (a view that replays the WAL has it all). It asks its leader
   for 30 s (a new one answers once it has recovered, up to 20 s), a request waits 10 s, and then it
   is refused with 57P03 (`store::CATCHING_UP`: the clients ask again, or another node), never
   answered from the older catalog. Nor may the two wait on each other: a new leader asks its
   members with the nodes' key (`users::node_key_made`, before `replica::recover`), and a lake's keys
   reach every node's view as soon as they are made (a checkpoint), or a follower restarted soon
   after the lake was made held the new leader's call 10 s, gave up catching up, and answered from
   its older catalog. A Flight log stream that follows a table skips the commits to other tables
   instead of sending them as empty chunks. The website's `guides/clusters.mdx` (a leader killed
   seconds after the lake was made, then a node asked to INSERT into its table) failed one run in
   three without it (PR #50's CI); `cluster.py failover`. A leader whose mark is old by the time a
   node gives up asking died before the node started: it waits on (60 s at most) for whoever takes
   over, which starts it again. The shell, `pondra run` and the project commands send nothing until
   their node is ready (`shell::up`: `/ready`), so a shell opened on a lake whose only node was killed
   answers once the lake is led again (`harness.py functions`' shell check, after every node is
   killed, failed on PR #50's CI without both).

198. **A variable's value is bound, never pasted, and lives where its statements do** (`vars.rs`,
   ADR-037): `DECLARE $day DATE = …` and `$day = …` (DuckDB's `SET VARIABLE`, `RESET VARIABLE`,
   `getvariable` the same) work their value out once, as the caller, cast to the declared type,
   and every `$day` after is a literal in the syntax tree (`routines::bind`). A session holds its
   variables (`temp::Session.variables`); a procedure and a file run hold their own (`vars::own`),
   lent to their Python's connection (`auth::lend`); with no session a `DECLARE` is refused, never
   kept where nothing reads it. A run's given values replace its `DECLARE PARAMETER`s' defaults,
   cast to their types; a value given for a plain `DECLARE` (the script's own) is refused, and a
   file run refuses a name that isn't one of its parameters (`workspace::parameters`: a `.py`
   file's `# %% tags=["parameters"]` cell, a notebook's tagged cell; ADR-044). `pondra.variables` and `pondra.parameters('file')` are never remembered answers
   and run on their node. `harness.py variables`. In the console every tab is a session of its own
   (`core::sessionOf`): a SQL file's variables, a notebook's Python, never another tab's.
199. **A query's session is a copy, and only its functions are shared** (`Lake::session_with`):
   the functions, planners and rules every session has are made once a partition count and
   copied; each copy gets catalogs of its own, so the tables, views and temporary tables a query
   registers are its alone, and what a session changes (settings, its functions) changes its
   copy. Nothing that holds the lake goes into what is kept (`files()`, `file_read`, `secrets()`
   are registered on each copy), or the lake would never be dropped. With the catalogs shared,
   `harness.py temps` fails at its first `CREATE TEMP TABLE … FROM orders` ("the table orders
   already exists": the last query's tables were still registered).
200. **A view's plan is kept from one write to the next only when nothing of that write stays in it**
   (`fresh.rs`): a view or streaming task whose SQL reads the new rows alone (its session registered
   no other table) and calls no function that may answer otherwise next time (`now()` is folded as
   it is planned) keeps its physical plan, keyed by its SQL, the rows' columns, the partitions and
   the lake's functions (`f/`). The rows are a table with no statistics (DataFusion answers a
   `count(*)` from exact ones), and each write resets every operator's state, as DataFusion runs a
   recursive query's plan again, with that write's rows in the leaf. A kept plan is taken out while
   it runs and kept again only after its run succeeds (at most 8 a key): two writes at once never
   share its operators' state. `harness.py flows`: "a kept
   plan keeps no write's count…" (1, 1, 1, 1, 1 with exact statistics) and "…nor its time" fail
   without them.
201. **An inner join runs before a LEFT JOIN only when it reads nothing of the LEFT JOIN's padded side**
   (`optimize::OuterLast`): `(a LEFT JOIN b) JOIN c ON a.x = c.y` is `(a JOIN c) LEFT JOIN b`, never
   when the inner join's keys or condition name a column of `b` (its NULL-padded rows would meet
   it), and never past an as-of join (`asof::marked`: its plan has a shape of its own). The order
   rule then sees the inner joins together; it counts an equality in a join's condition as a key
   (`optimize::equalities`), since filters pushed into joins become keys only a pass later, when
   projections already sit between them. `join_order.py`: "past an outer join, written badly, joins
   the returns last" and "under an exists, written badly, starts from the nation" fail without
   them; `tpcds_check.py`: 99 of 99 the same as DuckDB.
202. **An answer carries only its own rows' strings** (`answer::compact`): a string or binary view
   points into a buffer it may share with every other row of the page or batch it came from, and
   Arrow IPC sends every buffer a view points into. So an answer (`App::query_as`), every IPC stream
   (`answer::ipc`, `log::encode_ipc`), Flight's streams and a shuffle's pieces copy out views whose
   buffers are mostly other rows'. Without it a `LIMIT 5` of a 50,000-row table was 3.2 MB as
   Arrow, a 10-row ClickBench answer 220 MB (and too big for the result cache).
   `harness.py found`: "a few rows of a table's, sent as Arrow (HTTP, Flight), carry only their own
   strings".
203. **A hot batch is skipped only when its ranges rule it out, and its filters stay above**
   (`hot::HotSource`, `Skip`): every hot column of an ordered type (integers, dates, times,
   decimals; not floats or strings) keeps each 8,192-row batch's least and greatest value, NULLs
   and rows, and a scan skips the batches its pushed filters can't match, as a Parquet scan skips
   row groups (`PruningPredicate`), while saying `PushedDown::No`, so every row is still filtered
   above. A fetch turns skipping off. A dynamic filter is looked at again as it moves, soon at
   first and then ever later (a top-N moves its bound after every batch, and each look costs about
   a batch). A top-N reads the batches in its first key's order (`TopFirst`, through filters,
   projections and exchanges; DataFusion's own sort pushdown stops at a filter), never a scan with
   a fetch, and its sort stays above: only the batches' order changes. The source never shows its
   predicate (`apply_expressions`): a join builds its dynamic filter only for a plan that shows it, and
   building them made TPC-H from memory a tenth slower. `harness.py hot`: a range of the time, a
   top-N either way (through a filter too) and a key skip batches, and NULL-sensitive filters over
   a batch of NULLs answer as the model does (fails on a build without it; the newest rows skip
   nothing without `TopFirst`).
204. **A global min/max skips only rows that can't change any of its answers**
   (`optimize::MinMaxBounds`): DataFusion's filter for one (`a < least so far OR b > greatest so
   far`), which the scans skip row groups and hot batches by, leaves out a min or max of anything
   but a column, and one whose column has been NULL so far; nothing above the scan checks those
   rows again, so `min(a), max(b + 1)` came back too low and `min(a), max(c)` NULL (0.30 and 0.31.0
   too). Unless every bound fills at once (one aggregate; several of one column, or of columns never
   NULL, and none with a FILTER), the aggregate keeps a filter of its own and the scans keep theirs,
   which never moves from `true`. `harness.py minmax`: three of its seven checks fail without it.
205. **A node's memory is its container's** (`os::Os`, the native `Machine::ram`): the smaller of the machine's and its
   cgroup's limit (v2 `memory.max`, v1 `memory.limit_in_bytes`, the smallest over its ancestors).
   With the machine's, a node in a 1 GB container planned a third of the host's memory for
   queries, more than the container may use. `deploy_check.py image`: "its queries are sized by
   the container's memory, not the host's".
206. **A service's node stops the way a node stops** (`service.rs`): systemd and launchd send
   SIGTERM; on Windows the supervisor closes the child's standard input (invariant 46), and a
   node that must restart to rejoin exits 75 for the supervisor to start it again
   (`Lifecycle::restart` under `PONDRA_SUPERVISED`), never a process the service manager doesn't
   know. `deploy_check.py service` on all three (deploy.yml): "killed, its manager starts it again,
   with its rows", "installed again with other options: stopped, started on its new port, with its
   rows".
207. **A lake newer than this build is refused before its tables are read** (`format::check` in
   `Lake::open`), by name, at every door; a node that would lead it gives the term back first, and
   a follower whose lake moves past it stops (`format::watch`). `upgrade_check.py format`.
208. **The lake's format moves only to what every live node knows** (`format::raise`: followers'
   heartbeats and the commit streams' `x-pondra-format`, after two leases; a node from before
   formats is 0), except a lake the process made, which is its build's at once. A change an older
   release would read wrongly is written only at its format. `upgrade_check.py format` ("…only to
   the newest format every node knows").
209. **Every release's lake since 0.22 opens in this build and answers as it did**
   (`upgrade_check.py lakes`, `upgrade.yml` on every pull request): row ids and versions included,
   then written on.
210. **A node told to stop drains** (`drain.rs`): `/ready` 503, new requests 503 with `Retry-After`
   (the cluster's own calls and the probes still answered), a new statement on an open Postgres
   connection 57P01; the requests in flight when it was told to stop, and only those, finish within
   `PONDRA_DRAIN_SECS` (a leader's followers keep sending it flushes, and on a bucket one is always
   in flight: waiting for none held a leader the whole 30 s); a leader then waits for durability,
   checkpoints and steps down (`cluster/left/{n}`), and a follower whose leader stopped answering
   and stepped down claims the next term without the lease. A node whose own work fails (`node::stop`:
   a vital loop's panic, the catalog's compactor, a lake newer than the build) is stopped the same
   way without the drain, within 30 s, before `pondra serve` ends with 1 (a library's host stops it so
   too). `upgrade_check.py drain` ("…sooner than when it is killed"; with `--s3`, "…exits within
   10 s, though its followers keep sending"); `resilience_check.py catalog` ("…the stopped leader
   gave up its term").
211. **A key lookup reads `_deleted` only where it is valid** (`serve::lookup`): a NULL's value bit
   means nothing. `upgrade_check.py`'s "a key looked up (GET /lookup, a point query) as SQL reads it".
212. **A hot column's batches share one allocation per file column, and a buffer several batches
   share stays shared** (`hot::whole`): each distinct buffer is copied into it once, and each
   batch's buffers are pieces of it that say their own size. In the decoder's buffers the columns
   kept its short-lived ones' pages from being given back (the process held twice what they
   count); copying each batch's strings out made a join on a low-cardinality string column carry
   and count a copy per batch (TPC-H q12's build 235 MB instead of 68, and slower); slices of one
   array would count a whole file per batch. `harness.py hot`; TPC-H q12's `EXPLAIN ANALYZE` from
   memory.
213. **A lookup's index of the log tail holds for one `tiered` mark and the key's types, and the row
   a hash names is checked** (`serve::Tail`): it is extended with only the segments after the last
   it holds, in order, a later row winning; when the table's `tiered` moves it is made again (the
   segments before it may be gone), and a row whose key isn't the one asked for (two keys of one
   hash) sends the lookup back to scanning the tail. `harness.py upsert` (3,400 lookups against a
   model through compactions and a restart), `begin`, `dedup`, `layouts`.
214. **A leader cut off from its bucket steps aside, and only then** (`cluster::keep_alive`,
   `budget::answered`): cut off is 15 s with no mark written and no answer from the bucket but
   server errors (slow, or asking to slow down, is still there). It answers heartbeats
   `x-pondra-cut-off` and turns requests away (503, 57P03) while another node is there; a follower
   takes the next term once it has reached the bucket for 3 s, so a bucket down for everyone keeps
   its leader. `resilience_check.py` storage and cutoff.
215. **A client goes to another node only with what can't apply twice** (`client.py`, `index.js`):
   a call no node ran, a query, an append, or one INSERT/UPDATE/DELETE/MERGE sent with a job. A
   session a node holds (`x-pondra-session: held`) stays there; its loss is 08006.
   `resilience_check.py` clients.
216. **A dropped table is kept whole, and only its own entry lets it go** (`ddl::drop_table`,
   `undrop`, ADR-043). Its log rows go to files first (the log moves on). Its entries, and its
   `{t}$deleted`'s, move to `dt/{name}/{ms}` in one commit. While one is kept, its folder is taken
   (`ddl::free_folder`) and its files are in use for the orphan sweep (`tier::collect_orphans`).
   `UNDROP` reads the log from its end (invariant 50). `tools/history_check.py`. Which tables use a
   folder is kept as records, `fu/{folder}/{entry}`, by a catalog hook (`ddl::folder_hook`,
   `store::CatalogHooks`): each write of a `t/` or `dt/` entry writes them in its commit, and a living
   leader makes them whole at its start (`Catalog::keep_records`; a release without them may have led
   meanwhile, so no format raise). Readers take them only once that is durable (`records_kept`), else
   read every table (`ddl::folder_used`). `node`'s tests: "the folder records say what every table says".
217. **`t AT (…)` reads only a past the table still holds, or says so** (`past.rs`, `tier::settle`).
   A purge drops `{t}$deleted` files only past the table's retention, and moves
   `TableMeta::past_from` to the newest it dropped. A moment before that, or before the table was
   made (`TableMeta::made`), and any keyed table, is refused by name, never answered with fewer rows.
   `tools/history_check.py`: "AT refused by name…", "AT before the table was made…".
218. **A file in a folder a clone shares is deleted only by the orphan sweep, once no table lists it**
   (`TableMeta::shares`, `tier::expire`, `collect_orphans`): never as one table's garbage, since the
   source's merges, the clone's merges and a `DROP` of either would take files the other reads. The
   sweep counts every table that lists files in a folder (kept dropped tables too). A clone is never
   published (Delta and Iceberg name files under a table's own folder). `tools/history_check.py`:
   "a clone and its source change apart…".
219. **A script's block is one statement on every door** (`script::joined`, `routines::statements`,
   the console's `sqlfile.js` `statements`): a block word opens one only where a statement starts,
   every `CASE` and `END` counts, `BEGIN;` and `BEGIN TRANSACTION|WORK|ISOLATION|READ` are
   transactions, and `if(` and `repeat(` are functions. A script's statements write once per job:
   each one's part is its place and its loop's pass (`{job}:{path}`). A block's `DECLARE`s, a
   loop's row and a handler's `$error` end with them (`vars::local`, `Runner::unwind`); a lone
   `DECLARE` with no session is still refused. A `PARALLEL` pass and an `ASYNC` statement run in
   the script's own task (never spawned: the caller, session and notices hold), each with a copy of
   the variables (`vars::snapshot`). The `ASYNC` statements' state is shared with every step run
   beside them (`Runner::beside`, `Started`), so an `AWAIT` in a block sees them. Their statements
   keep their places in the job, and a script's end waits for what it started. A script that is
   one block has that block's top as its top (`DECLARE PARAMETER`; `script::inside` for a file's
   parameters). `harness.py scripts`.
220. **A lake on local disk lets its catalog's garbage go within a minute** (`store::Catalog::writer`,
   `unpin`): the write-ahead log goes every 5 s, and a compaction's replaced files a minute on, once
   the compactor's 15-minute checkpoint is let go. A small disk the catalog filled otherwise had no
   room to flush, so nothing could clear it. A bucket keeps its minute (C5). `tools/resilience_check.py
   disk` on 64 MB.
221. **An INSERT's own `VALUES` go through the log as `VALUES`** (`routines::values_apart` leaves
   them, and `write::rows` sets apart a subquery's rows), so a subquery in a row never turns a
   one-row INSERT into a Parquet file. `harness.py scripts`, `files`.
222. **A task graph runs once per tick of its first task, and only forward** (`runs::due`): a task is
   due when every task it follows passed (`ok` or `skipped`) at the same tick and it hasn't run at
   it. Its tick (`jt/`) is committed before it runs and marked done, with its status and result,
   after its line is in the run log, so a new leader runs an unfinished one again with its job.
   `CREATE TASK` refuses a graph with two starts or a loop; `DROP TASK` one that others follow.
   Every pass of a script's loop yields (`Runner::pass`), or a task's `timeout` never fires.
   `harness.py tasks`.
223. **Every statement a door was sent is one row of `pondra.history`, written off its path**
   (`history::ended`, from `audit::statement` only, ADR-048): a node's writer appends a second's
   rows through the log (one producer, a seq a batch), at most `PONDRA_HISTORY_RATE` a second, the
   rest of the fast, good ones counted in a `skipped` row; slow (`PONDRA_SLOW_MS`) and failed ones
   always, a slow one with its plan (`history::planned`) and each node's share (`spmd::timed`). An
   admin reads every row, anyone else their own (`history::visible`); a query naming it is never a
   remembered answer. Nothing a statement does may wait on it. `harness.py history`.
224. **A quiet commit doesn't move the version remembered answers are keyed by** (`store::quiet`,
   `Catalog::loud`): one that only adds the node's records' rows (the history's and the audit log's:
   `store::RECORDS`), moves their producers or their tables' entries, writes the lake's own keys
   (`users::KEYS`), takes numbers (sequences' and row ids' blocks, a bulk write's commit:
   `log::commit`'s `takes`), or lets segments go and moves marks (`tier::expire`'s `QUIET`). Anything
   else a read could see is loud: a new kind of periodic commit must be quiet, or every remembered
   answer is forgotten at its pace (history's commits every second made a repeated query 12× slower on
   a lake only read; the audit log's line 50 ms after a `CREATE TABLE` made `harness.py remembered`'s
   five asks run twice now and then). The leader's version is the smaller of `loud` and `committed`
   (`apply` comes first).
225. **DuckDB's spellings are rewritten in one place, and a text with none goes on as it was**
   (`friendly.rs`, from `routines::expand`, ahead of every door, a view as it is read and a
   materialized view when made): what the parser can't read is turned in the text first (`text`:
   `PIVOT t ON …`, comprehensions, `LAMBDA x:`, DuckDB's `ASOF … ON`, `USING SAMPLE`); the rest
   in the tree after the macros (`rewrite`), and a statement it changed nothing in is sent as it
   came (`as_written`). What needs the data (a `PIVOT`'s values, a `FROM`'s columns for `COLUMNS`,
   `RENAME`, an alias in a `WHERE`, `ORDER BY ALL` over `*`, `SUMMARIZE`) is asked with a query of
   its own, as the caller, under the `WITH`s around it: one pass asks, the next takes the answers
   in the same order, so every node of a spread query gets the same text. A lambda stays `x -> …`
   in the text (the generic dialect reads it as JSON's arrow) and becomes one where a query is
   planned (`engine::sql`, at every planning site). A probe made inside a CTE is planned over the
   CTEs before it only, and a recursive one's first term as itself (`Friendly::over`): with its own
   definition in it, the probe asked itself again until the stack overflowed and the node died (a
   plain `WITH RECURSIVE`, found by the 0.33.0 gates); asks inside asks stop 8 deep (`ASKING`).
   `harness.py friendly`: 34 forms == DuckDB's answers (`WITH RECURSIVE` and CTEs among them),
   spread == one node, over Postgres, in a view and a materialized view.
226. **What DataFusion answers wrong is mended where it goes wrong, and the query that showed it
   stays a check** (`tools/random_sql.py`, D2): an IN list that isn't all values (a column, a NULL,
   an expression) is ORs before DataFusion's simplifier sees it (`optimize::InListOfRows`, the
   first logical rule: two lists of one column were intersected as sets of values, and `x NOT IN
   (NULL)` was dropped); `ProjectionPushdown` leaves a projection on a filter that has one of its
   own where it is (`optimize::GuardedPushdown`: DataFusion swapped them as if the filter's own
   weren't there, and the columns pointed at others); a statement written back as text goes through
   `text::sql` (sqlparser writes `- -3` as `--3`, a comment); DataFusion's aggregate schema
   check is off (its two analyses of a CASE's nullability disagree; the rows are the same).
   `harness.py friendly`'s last five checks fail without them.
227. **Every kind of object is one registry entry, and its comments live apart from it** (`objects.rs`,
   ADR-049): a new kind adds a `KINDS` entry (and, for a new family, a lister in `Listers`, registered by the extension that owns it), never a
   listing of its own; `pondra.objects`, `SHOW CREATE`, `COMMENT ON` and `GET /kinds` read the
   registry. A comment is `cm/{family}/{name}` (a column's by its stored name), moved by a rename and
   removed by a drop in `objects::follow`, which `ddl::apply` calls. `SHOW CREATE` of every kind, run
   again after a drop, makes the same object; `CREATE OR ALTER TABLE` never loses or reinterprets a
   row, and refuses by name what it can't do by adding at the end or widening. A kind's entry says
   what code used to keep in lists of its own: its catalog prefix, its privileges, what a clone does
   with it (`OnClone`: copy, pin or leave; `branch::make` leaves what it says), why a project can't
   declare it (`apply::head` asks the entry), whether it holds a secret, a line about it and other
   products' names; `PARTS` and `PATTERNS` beside it, and `pondra.kinds` and `GET /kinds` one list of
   all three (`objects::rows`), from which the glossary is written (`docs_check.py --write-glossary`;
   a stale one fails). `pondra.objects` lists the attached lakes' objects of every family a lake
   holds (not its users, databases, shares or recipients) for whoever may use them
   (`users::across`, invariant 240), with their statements shown by their own lake's nodes.
   `harness.py registry`: every kind made there or named where it is checked (`ELSEWHERE`), a clone
   against `on_clone` (its schemas, routines and tasks were left out of the base's listing of it).
228. **An `INSERT … SELECT` or `CREATE TABLE AS` is written by every node only when its rows split as
   they are, under one reserved commit** (`spmd::insert`, `writers`, `/cluster/insert`): the query's
   biggest append table sliced, the rest read whole, no exchange and no sort on top (a `GROUP BY`, a
   join that shuffles, an `ORDER BY` or a `LIMIT` is written from one node), and this node writes its
   share and the log tail. Every share stamps its rows under the one `Reserved` version with a block
   of row ids of its own (`To::block`), or not at all when something follows the table (invariant
   159); the shares' columns must agree, and the leader records every file in one commit with the
   job's mark, so a retried job writes nothing. A share that fails leaves its files to the orphan
   sweep, and this node writes it all. A spread query that names a system column gets them in its
   tables, as `session_for` gives them (`spmd::shared`: it fell back to one node). A history view
   (invariant 183) is never sliced (`spmd::sliceable`: a version's `__end_at` is the next version's,
   in whichever file) and every node reads it through `views::history_view`: a spread read counted
   its deleted versions (since round 33). `harness.py insert`: "every node writes its share" (the
   followers' object writes), the rows, ids and one version, "a GROUP BY is written by one node", "a
   history view spread == one node…", "nothing fell back… (a spread query naming _row_id too)".
229. **A table's kept log tail holds for one `tiered` mark and one read schema, and a query reads only
   the part its snapshot covers** (`query::Tail`, `tail_rows`): it grows only by the segments after
   `through`, in order; a query as of an older commit (a transaction's snapshot, a spread query's
   slice) takes the rows up to its segment (`ends`), never a later one's; a slice read at an older
   mark never replaces the node's own; a node keeps 128 MB of tails at most. An append table that
   never changed is planned straight from its tail and its files when the hot columns are on
   (`plain_scan`: the rows `raw` reads), any other table as before. Conforming every segment again
   for each query, a batch a segment, made dashboards three times as costly while rows streamed in.
   `harness.py tails`: every read == a model while rows land, a transaction's snapshot held while
   other reads move past it, rows from before an added column, through tiering. The decoded segments
   under it (`store::Tail`, 256 MB at most) go up to a table's new mark as soon as the node sees the
   commit that moved it (`Lake::arrived`), read or not: kept until a read, a table only written after
   one read held them (`fluss_bench.py`: 267 MB of a node's 740 once idle). `harness.py tails`:
   "decoded log rows go when their table is tiered, with no read since".
230. **A merge's file waits for files of its size** (`tier::class`: under 4 MB, 16 MB, 64 MB, each
   class merged on its own, eight files at a time): merging the newest small files into everything
   before them rewrote a streamed table every minute or so, and every query read it cold from
   Parquet until the hot columns had it again. `harness.py tiering`: "a merged file kept while eight
   more merge". A bulk write's and a merge's files are cut at 4M rows or 128 MB (`tier::FILE_BYTES`), past every
   class, encoded a batch at a time on blocking threads (`tier::Encoding`): cut at 64 MB they came
   out at 63.8 and a load was merged again at once (TPC-H SF1's CTAS 21 s, now 5 s).
231. **A request's queries run on a runtime of their own once another has run a while** (`panics::work`,
   `server::queries`: `/sql`, `/mcp`, `/live`, pages, bulk inserts, a spread query's stages and
   shares, tiering jobs; every Postgres statement): appends, commits, heartbeats and the commit
   stream keep the node's runtime, and the OS shares the cores between the two. On one runtime a
   woken append ran after every query task ahead of it (beside 400 dashboard clients a writer landed
   2,860 rows a second of 22,000; now 20,000, acks 5 ms). A request runs where it came in while no
   other running one is `panics::LONG` (10 ms) old: on this VM the hop between runtimes cost 0.9 ms
   a statement (a parked thread woken each way), which halved pgbench's one client and, hopping
   whenever another was running, took a sixth of its four clients' transactions (0.33.0's gates).
   Dropped, as when its client goes, the moved work stops. A new door or a route whose work is a
   query's goes through `work` too. `harness.py pace`: a writer's acks beside 64 querying clients
   (449 ms on one runtime against 5 ms alone; 8 ms now).
232. **A door boxes a statement's future before wrapping it** (`server::sql`: `sql_as`; `pg::told`
   and `caught`): a statement's future is hundreds of KB, and every layer around it (scopes,
   `door`, `work`) copied it whole on each statement. Boxed, a point lookup takes 0.16 ms over
   Postgres (0.35 before) and 0.19 ms over HTTP (0.31), and pgbench's one client 210 transactions a
   second (150). A statement is read by `write::parse` several times on its way, so the registry's
   readers there (shares, users, sequences, …) run only for a statement whose first word could
   start their kinds: each tokenized the whole text again. No test fails without either:
   `tools/bench/pgbench.py` and single-client point lookups show them.
233. **A file a commit replaced leaves the hot columns when the node sees that commit**
   (`Lake::arrived` → `Hot::forget`, over the table's `garbage`, its path and its `path#…` keys):
   no query plans it again, and one that already has holds its own batches. Kept until the budget
   needed room, a busy table's merges filled it with files nobody could read (Durability's soak:
   537 MB after 25 minutes, of a table of a few tens). `harness.py hot`: "a merge's replaced files
   leave memory". A table whose columns are held keeps each file it writes as written (`tier::Encoding` → `Hot::put`, in the
   reader's 8,192-row batches, at most 64 MB a file outside the budget until it is put), so a merge's file
   takes the replaced files' place at once. A lake held in memory (`memory://`) has a budget of the query memory instead of a
   quarter of it, within the memory line (`room_for`), and loads a file on its first read, not its second, so once the first
   query's background loads settle every file it holds is hot (a quarter held the first files loaded and left the rest in
   Parquet); the first query itself reads Parquet, as before. A scan's loads wait for its query (`gated`: each file of the
   scan's plan holds an `Arc` of the sender as a typed extension, so the loads start when the last of those files goes, with
   the query's plan; no plan node is added, so optimizer rules see the scan they always did): they start when the query is
   over, so no query pays for the loads it starts. `harness.py hot`: "rows tiered into a hot table's file are held at once",
   "a lake in memory holds every file hot once its first query's loads settle".
234. **A sequence's values are durable before any is handed out, and only the sequencer moves it**
   (`seq.rs`, `sq/{name}`): `nextval` takes a block in a commit of the sequencer's own (`Flush::sequence`,
   `seq::Held`), answered once durable, so a value given out is never given again, through a
   leader's kill too. Every sequence op takes a log number of its own (`*next += 1`), which is the
   sequence's `version`: a node's block from before a change (`ALTER`, `setval`, a rename) is told
   apart by it and dropped. A commit that only takes blocks is quiet (invariant 224). `VALUES`
   rows take theirs in order (`write::whole_rows` → `seq::taken`: DataFusion plans a `VALUES` with a
   call in it as one-row projections run at once). An identity column owns its sequence; `ALWAYS`
   refuses a value given or set at every SQL door (428C9); loading doors (JSON, Arrow, Kafka,
   Flight, `COPY`) keep a given value, as Postgres's `COPY` does. `harness.py sequences`: with the
   numbers shared, "…RESTART…" hands out the old block; "after the leader is killed…" checks no
   value comes twice.
235. **An index is an object, never a promise of speed** (`index.rs`, `ix/{schema.name}`): `CREATE
   INDEX` keeps its definition (keys over stored column names, so a rename is followed), says in a
   notice that nothing is built (files' ranges and `CLUSTER BY` are what skip data), and shares the
   relation names of tables, views and sequences (`ddl::unclaimed`, `seq::relation`). It goes with
   its table, and with a column it names (`index::follow`, after `objects::follow`). What would be
   a promise (`USING hnsw | ivfflat | bm25`) is refused by name until it is kept; `CREATE UNIQUE
   INDEX` on columns is a UNIQUE constraint (invariant 236), on anything else refused.
   `harness.py registry`: an index through a column's rename, a table's rename and drops; refusals.
236. **A UNIQUE holds because only the leader's check writes its table** (`constraints.rs`, ADR-057):
   every SQL write to a table with an enforced UNIQUE goes to the change path (`write::changes`),
   whose `constraints::check` runs under the lake's lock against the table at `visible()`, and the
   sequencer takes that table's rows only from a flush the change path made (`Flush::checked`,
   never sent between nodes; the sequencer's check, `log::commit`). The other doors refuse the table by name. A
   UNIQUE added to a table is committed before the rows there are checked (with one flush through
   the sequencer between, so those sequenced before it are in), and put back if two share a value.
   Without `checked`, an `ALTER TABLE … ADD CONSTRAINT` raced by a node that hadn't seen it would let
   a duplicate in (no test reproduces that race yet). `harness.py constraints`: three nodes inserting
   the same 40 values at once, 40 go in (more without the lock); every door; ADD over duplicates;
   `CREATE UNIQUE INDEX`; the Postgres catalog.
237. **A recipient reads only what is shared with it, at a published version, through links that end**
   (`sharing.rs`, `vend.rs`, ADR-046). The sharing door serves a table's published Delta log
   (`read_delta::replay`; so only durable state, invariant 16). Its files are filtered by the
   share's partitions, and a file whose partition isn't known is left out. Each link reads one
   object for `PONDRA_SHARE_URL_SECS`: the bucket's signed URL, or the node's, signed with the
   lake's key over the object, its end and its recipient. The door takes recipients' tokens only,
   and users' tokens mean nothing there. A client that can't read deletion vectors or column
   mapping is refused, never given deleted rows. A branch holds none of its base's shares or
   recipients (`branch::make`). `tools/sharing_check.py`, `tools/environments_check.py`.
238. **A node's link carries its signature as a query parameter** (`vend::links`: `?sp=r&sig=…`).
   Delta's kernel, which reads for the delta-sharing client, takes an http link as a link only when
   it has one of the clouds' signature parameters. With the signature in the path, it looked for the
   link's path on the client's own disk. `sharing_check.py`: "a shared table read with pandas…".
239. **Every request at the sharing door is a row of `pondra.audit`, refusals too** (`audit::shared`,
   door `sharing`, class `share`). An `ATTACH` naming a token or a profile is kept with them as
   `'***'`. `sharing_check.py`.
240. **Another database's tables are read and written under its own sign-in** (`users::across`,
   `across_write`; `query::across`, `write::on_node_as`, `iceberg::space`, `ddl::listed`). A lake
   attached here that has a user who signs in, or any lake when the node has tokens, is used through
   it only by whoever runs the nodes (`Principal::operator`: their tokens, their key, the program
   that started the node). A user signed in here, an open node's anyone and a task are not. A user
   granted some tables needs a grant naming the other lake's table (`Access::named`), since `ON ALL
   TABLES` and `ON SCHEMA` are this lake's. A remembered answer over attached lakes is keyed by
   `operator` too (`Lake::version_for`). `harness.py server`: the four cross-database checks.
241. **A procedure started without waiting runs as its caller** (`auth::carried`: `routines::start`
   runs the spawned work in the caller's `auth::WHO` and session). A spawned task keeps no
   task-local, so it ran with no grants at all. `harness.py users`: "a procedure started without
   waiting (pondra.start) has its caller's grants…".
242. **An enum column holds text, and every door checks its labels** (`types.rs`): a table keeps its
   enum columns' labels (`TableMeta::enums`, by stored name), so `defaults::check` (every door,
   invariant 130) refuses a value they don't list without reading anything else (22P02, a
   `Violation`, so a group's appends are checked one by one). `ALTER TYPE … ADD VALUE` adds the label
   to every table using the type in the type's own commit; a label is never renamed or taken away,
   since files are never rewritten. Casts to a type and `enum_range` become text where SQL comes in
   (`types::rewrite`, after the macros). `harness.py enums`.
243. **A statement's history says what it ran, and its path pays nothing for it** (`history.rs`,
   ADR-050): its fingerprint and the tables it read and wrote are worked out by the node's writer
   from the statement as sent; its plan's shape and the commit it read at are noted as it runs; how
   far its joins were from what was expected only for queries of `PONDRA_LEARN_MS` or more. A plan
   shown or kept carries each operator's `expected_rows` before its metrics, which stay last (the
   console reads them there). The history table grows columns only at its end, and a lake's history
   made before gets them (`create_log`). `harness.py plans`.
244. **What a run learned is a part of its history row, and only what it can vouch for**
   (`learned.rs`, ADR-050): a query of `PONDRA_LEARN_MS` or more keeps each filter on a table 2× or
   more off over 1,000 rows or more, named by its table and `learned::about` (the same text from the
   logical plan and the running one). A filter that a join's dynamic filter, a top-N, a min/max or a
   limit may have cut as it ran teaches nothing. `pondra.learned` reads the history the caller may
   read and is never a remembered answer. `harness.py plans`.
245. **A refresh brings a branch's tables to one snapshot of its base, with everything that follows
   them, in one commit, and numbers what comes after past the base** (`branch::refresh`: the pin, the
   closure of following views, `tier::fold_into` for the base's log tail, `Flush.blocks`).
   `environments_check.py`: "ALTER DATABASE dev REFRESH t: t and its view as prod has them now",
   "…what dev writes after it is newer: an upsert wins through tiering, row ids stay unique, prod
   unchanged".
246. **An apply applies the plan it showed, one at a time per database** (`apply::ask`: the plan's id
   is a hash of its steps; `dl` held and kept fresh while it runs, stale after 120 s; each statement
   under the job part `deploy:{project}:{n}:…`). `project_check.py`: "a plan shown before someone
   else applied: refused, plan again", "applied again: nothing to change…".
247. **An object has one owner, and a table changes in place only in ways that keep its rows**
   (`apply::plan`: owners from applies that succeeded; `table_change`: columns added at the end,
   widened types, options; a rename, drop, move, key or partition change is refused with the
   migration to write and the views that read it, `ddl::readers`). `project_check.py`: "another
   project declaring this one's view: refused, naming its owner", "a renamed column: refused, saying
   the migration and what reads it".
248. **A migration runs once in each database, after what an apply adds and before what it replaces**
   (`dm/{project}/{file}`, committed after it runs; the rest of the plan is made again after the
   migrations, `plan_again`). `project_check.py`: "a renamed column: … with it, applied, the views
   made again".
249. **A fingerprint never holds a secret** (`apply::fingerprint`: a secret's value as
   `secret:<sha256>`); secrets are never exported.
250. **Shares and recipients are each database's own** (`branch::make` leaves `sh/` and `sr/` out;
   REFRESH copies only tables and what follows them; plan and export never list them;
   `apply::head` refuses `CREATE SHARE`, `CREATE RECIPIENT` and `GRANT … ON SHARE` in `objects/`).
   `environments_check.py`: "…and no REFRESH brings prod's shares or recipients…";
   `project_check.py`: "prod's shares and recipients: never in a plan, even pruning…".
251. **A rollup's keys are its GROUP BY view's keys, and the columns they determine**
   (`views::merges`: DataFusion groups a merge table read with partial rows by the columns its key
   determines too). `harness.py flows`: "a rollup by all of a GROUP BY view's keys, made while rows
   stream in".
252. **A grouped view that needs a last step keeps partial rows and is finished as it is read**
   (`finish.rs`, ADR-055): its table holds the partial query's rows (`__count`, `__sum_i`,
   `__count_i`, `__min_i`, `__max_i`, `__moments_i`); `TableMeta::finish` is applied in
   `query::table_view`'s merge branch only, so every reader (a session, a spread query's whole
   tables, `EMIT FINAL`'s emission) sees finished answers. A variance's moments are a count and the
   values' sum and sum of squares from a shift: parts add up in any order, a take-back negates the
   count and both sums, and a part whose count is 0 (an `UPDATE`'s) still holds its change. Listings
   describe it by `Finish::columns` (`TableMeta::described`). `harness.py finishes`.
253. **A view that runs its query again commits its rows and its progress together, and only what
   changed** (`rerun.rs`, ADR-056, ADR-059): the leader runs it after commits (`rerun::run_all`),
   from `done` (the `rerun:{view}` producer's seq) to a commit number of its own (`now`); by key,
   only the groups whose rows moved in (done, now], else the whole query; the rows that came out
   different go in, the old ones to `{view}$deleted`, with `prev = done`, so a run that lost a race
   writes nothing. Its log is held until every table it follows has been read past it
   (`rerun::follows` in `tier::expire`). Nothing follows it inline: a view of it takes rows back or
   runs again itself. A row view that looks across its source's rows (`ORDER BY`, `LIMIT`,
   `DISTINCT`, a window, a subquery over it: `rules_of_change::across`) is never kept from each write's rows.
   `harness.py bykey`, `refreshed`.
254. **A branch's key renews and releases its own pin, and opens nothing else** (`branch::key_for`,
   `keyed`; the guard in `server.rs`). A base answers every pin with `pb_` plus an HMAC of the
   branch's place under its session key, so a retry gets the same key and nothing is stored. The key
   reaches `/cluster/ddl` only, as a principal with no role, and there only a renewal of the pin it
   was made for while that pin exists, or its unpin. Every other path is 401.
   `environments_check.py`: "a branch's key renews and lets go of its own pin, and opens nothing
   else" and "…its unpin lets go, and then the key makes no new pin".
255. **REFRESH brings only the schemas the clone took** (`Bases.schemas`, `branch::took`). A table
   named outside them is refused by name; with nothing named, the branch's tables of other schemas,
   and the base's views there, are left alone. `environments_check.py`: "…only the schemas the clone
   took: one named outside them refused; none named, the branch's own table of another schema stays
   its own".
256. **A clone of another database is checked against its sign-in where the statement comes in**
   (`branch::may`, in `write::on_node_listed`): `CREATE DATABASE … CLONE` of a database attached
   here and `ALTER DATABASE … REFRESH` of another database ask `users::across` (invariant 240)
   before anything is made, since the leader the statement goes to runs it as the node.
   `environments_check.py`: "CLONE of a database next door that signs in on its own: refused
   without its own rights, and saying where it is cloned".
257. **A table's rows are written as Parquet can hold them, and read back as the table's type**
   (`answer::storable`, every data file and a Parquet download): Parquet has no type for Arrow's
   intervals of months, days and nanoseconds, so such a column (in a list or a struct too) is written
   as its text, which every read casts back exactly (`hot::decode` and the scans cast a file's
   columns to the table's types). Written as it was, a table with an `INTERVAL` column never left
   the log, and its `DROP TABLE` failed (the 0.33.0 gates). `harness.py tiering`: "INTERVAL columns
   tiered, merged and changed, read back exactly".
258. **One table's tiering round failing stops no other table's** (`app::each`, in `app::App::tier_step` and `compact_step`):
   each table's fold, purge and maintenance is its own, and each step names every table that failed
   once the rest are done. With one round for all, a table with an `INTERVAL` column stopped every
   table of the lake from leaving the log. (No test makes a table's round fail now that 257 holds;
   `harness.py tiering` runs the per-table path, its `spans` table beside the others.)
259. **A share hands out the table it names only while that table is there** (`shares::tables_moved`,
   from `ddl::drop_table`, `rename` and `drop_view`): a rename moves the share's entry to the new
   name, still shared under the old one; a drop takes the table out of every share in the drop's own
   commit, so a new table under its name is shared only once it is added (Snowflake's rule). A
   share's and a recipient's comments are `cm/share/` and `cm/recipient/` (invariant 227), which a
   branch never takes (`branch::make`). `sharing_check.py`: "a shared table renamed: still shared
   under its name…" and "shares and recipients in pondra.objects with their comments…".
260. **A lake's own keys are sealed by its master key when every node shares one** (`users::Kept`,
   `seal_keys`; ADR-058). `z/auth` (the sessions' signing key, the nodes' key) is sealed as a
   secret's values are (`ext::seal`), at format 3: from the first write when this process made the
   lake, otherwise by its leader once every node knows format 3 (tried each minute). A new master
   key, with the previous one set, rewraps it. The machine's own key never seals it
   (`ext::shared_master`): a node on another machine couldn't open it. A key that only reads the
   bucket (a branch on another server) must sign no one in. A lake's format only moves forward
   (`format::set`), so a made lake's mark (`raise`) never lowers what its keys moved it to.
   `harness.py secrets`: "…sealed from its first write (format 3): nothing of them in the clear in
   its files", "…rewraps them…" and "…sealed when its leader starts with one…".
   `upgrade_check.py format`: the release before refuses it by name.
261. **A node that just started signs users in from what its leader had** (`server::guard`,
   `App::open`, `users::keys`). A follower's mirror seeded before the leader flushed its first user
   and its keys knows neither; it waited for its commit stream, which needed those keys to open, and
   meanwhile took the lake for open and answered anyone as an admin. It reads the lake's keys from
   its own view when its mirror lacks them (`Catalog::from_view`; they never change once written),
   and every door asks whether the lake is open only once the node has caught up
   (`Lake::caught_up`, 10 s at most); the cluster's own calls and the paths that need no sign-in are
   never held. `harness.py secrets`: "a follower that joins once users sign in … answering nothing
   unsigned meanwhile".
262. **The planner takes a measured share in place of its estimate only while a door's query is
   planned, and a spread query's every node plans with its coordinator's facts alone** (`learned.rs`:
   `planning`, `given`, `share`; `Slice::learned`; ADR-050 §3). A filter over a table that a run
   measured counts as the share of the table's rows it kept (`optimize::size`; `learned::found` takes
   shares of the whole table as the planner counts it, never of a scan its files' ranges pruned), and
   a join order whose every input is so counted needs only 1.2× to be taken. Each node's copy is read
   from the history's newer rows at most every 10 s, and only while queries are planned. Facts are held
   to a bar measured on the same node, as warm (`learned::ran`): the run after a query's 1st, 2nd, 4th,
   8th… with them is planned without them, and runs with them a tenth slower than the best of those,
   twice in a row, have them set aside. A query is known by its words (`key`: comments and spacing
   left out, so a benchmark's numbered comment doesn't make each run a stranger; `EXPLAIN` of it is
   it and records nothing): a bar measured cold, or by text alone, never held a run to anything.
   A node plans with its own facts only with `PONDRA_LEARN=on` (off by default since 0.34: on TPC-H and
   TPC-DS they changed one plan and sped up none), and with a slice's always. A plan made anywhere
   else (a view, a write's query) uses none. `harness.py learn`: the order starts from the filtered
   customers once learned, on another node too (read from the history); same answer, no slower than an
   equal node without; the bar run's plan among its runs; three nodes plan with the coordinator's
   facts (a node without `PONDRA_LEARN=on` among them, fails without `Slice::learned`); read back after a
   restart.
263. **A lake attached READ_ONLY is read with its own key and written by nothing here** (`store::Reach`,
   `ReadOnly`, `write::across`; ADR-058). Its store is built from the secret whose scope covers its URL
   (`ext::reach`) and wrapped so every put, copy and delete fails by name. `write::deliver` sends it only
   a branch's pin or unpin, to its leader at ENDPOINT, with a TYPE pondra secret's token or the branch's
   own `pb_` key, never this server's key or its user's token. Nothing here claims its term, writes its
   inbox or leads it for a moment. A branch of it keeps that key in its own catalog (`Make.secrets`) and
   none of its users. It is read here by whoever may use that secret (`users::across`).
   `environments_check.py --across`: the gate in front of the base's bucket counts no write, and "a write
   to the attachment is refused by name".
264. **CLONE pins a branch and does nothing else, and a clone takes only the schemas it covers**
   (`users::Access::clones`, `server::guard`, `branch::cloning`, `branch::pin`'s `schemas`). A principal
   below admin that holds CLONE reaches `/cluster/ddl` for a Pin only. The pin's answer names the schemas
   its grant covers, and the clone refuses others before anything is made, letting the pin go. `GRANT
   CLONE ON DATABASE` names the database it runs on. `environments_check.py --across`: "a pin asked with
   the token of a user without CLONE is refused", "dev_server's token … can't drop prod's table", "a
   clone of a schema dev_server has no CLONE on is refused".
265. **A query reads a table as of one commit, its entry and its log alike** (`Catalog::settle`,
   `Pruned::scan`, `query::current`). A node with no in-memory catalog (an attached lake, a follower
   between seeds) reads entries as its reader holds them now, while its log's end (`visible`) moves
   at each refresh; so right after a query reads them, the end is brought up to them (marks only:
   pruning and seeding stay `refresh`'s, invariant 8). A scan then fixes its log's end before asking
   whether a table its entry says never changed has a `{t}$deleted` now (a change makes it in or
   before its commit), and the old rows it leaves out are those up to that same end. With the end
   behind the entries an attached lake's changed row went missing (336 of 607 reads on main
   2801b4d); with an entry read before a table's first UPDATE and its log read past it, a leader too
   kept both versions. `harness.py attached` (55 wrong reads on 0.33.0). And a query fixes that end once
   for every table it reads (`session_for`: this lake's, and each attached lake's after its `settle`), so a
   self-join or a window read twice sees one commit under ingest: `harness.py tails`' pairs (1,296 wrong of
   1,562 reads on the build before, 0 now) and `attached` (3 of 429 before, 0 of 418).
266. **In a protected database, a project's objects change only through an apply by a holder of
   APPLY, and lifting the protection is an admin's, audited** (`protect.rs`, `apply::authorize`,
   ADR-058). `protect::door`, where every statement comes in (`write::on_node_listed`,
   which an inbox guest's statements pass before `write::by_inbox`, and for a user's direct call `server::ddl` and `create_table`), refuses a change
   to anything a project's last finished apply declared (`apply::declared`), unless
   `protect::APPLYING` is set. Only an apply sets it, from its claim to its record (tests included),
   and a procedure it calls back through gets it for that call alone. Its matches over `Stmt` and
   `Ddl` have no `_` arm: a new kind says what it touches. The flag lives in `z/protect`, which a
   branch never copies. `environments_check.py`: "an admin's DROP, CREATE OR REPLACE and ALTER of a
   project's table or view, and of its role's grants, are refused by name", "the cluster's own door
   refuses it too…", "a superuser without APPLY can't apply a protected database; ci's apply
   changes it".
267. **A node keeps few blocking threads** (`spawns::runtime`, both runtimes): at most four a core (16
   at least, `PONDRA_BLOCKING_THREADS`), each gone after a second idle. On a local lake every file
   read and write is a blocking task. Under small steady commits they came often enough that no
   thread ever sat idle a second, so the pool kept the most it had ever needed (about 90 on 4
   cores), and each thread's heap kept what its work had used: a node grew 2–5 MB a minute while its
   live heap stayed at 80–90 MB. Windows keeps tokio's 512, since a child's pipes hold blocking
   threads there. `harness.py memory`: "keeps at most four blocking threads a core" fails with
   `PONDRA_BLOCKING_THREADS=512`.
268. **A branch is its maker's, and the shared ones are CI's** (`branch::door`, ADR-060 §5): CLONE is
   enough to make one; its maker is stamped where the statement comes in and is a superuser in it;
   only its owner or an admin drops it, and test's and `pr-N`'s are dropped by CI alone.
   `environments_check.py` (`owners_check`).
269. **A database is made when a command needs it, and a kept one is kept** (`project::made`,
   `ask_node`): a branch and test are cloned with `CREATE DATABASE IF NOT EXISTS … CLONE`, so a second
   apply finds test as QA left it; only `--fresh` drops it first; prod is made empty on its first
   apply. `project_check.py`: "apply test: kept…", "--fresh…", "prod: a new database…".
270. **A branch's tasks wait to be resumed** (`runs::create_task`): in a lake with a base, a task made
   is suspended unless the one it replaces was resumed. `environments_check.py`: "a task dev makes
   starts suspended too…".
271. **Another database's files are read with a quarter of the node's turns at that bucket**
   (`budget::share`, from `store::add_base`), so a branch's reads never take more than that from its
   base's bucket. `environments_check.py --across`: "ali reads prod's files with a quarter of a node's
   turns…".
272. **A token is never on a command line** (`ci::gh`): `pondra ci init` gives `gh` each token on its
   standard input, where `ps` can't see it. `project_check.py`: "no token in gh's arguments".
273. **Whoever may clone an attached database lends its key** (`ext::lent`, ADR-058): the branch keeps
   the attachment's read-only key though its maker has no USAGE on it, since CLONE is the grant and
   the branch can't read its base without it. `environments_check.py --across`: "a user of dev granted
   CLONE ON DATABASE prod (attached) branches it on dev…"; `layout_b_check`: "pr-1 is made on dev's
   server from prod with ci's token…".
274. **A base on another server is compared where it is attached** (`project::across`,
   `apply::export_attached`): `pondra diff` reads its objects through `GET /export?database=` on the
   branch's server, which CLONE on it allows, and its rows there. `environments_check.py`
   (`layout_b_check`): "pondra diff pr-1 with ci's token on dev: the new view…".
275. **A session's search path is written into its statements where SQL comes in, and nowhere else**
   (`path.rs`: `path::door`, from `routines::expand` and `prepare` and the Postgres port's `run` and
   `describe`): `USE s | db | db.s`, `SET search_path` and `SET SCHEMA` set it, a session's alone
   (Flight SQL, MCP and `pondra sql` refuse it by name). A one-part name becomes the full name of
   the first place on the path that has it (the first place for a new one), and `current_database()`
   and `current_schema()` their values outside a view's body (invariant 286), so the result cache, a spread query, the leader's writes, a
   task's body, a view's stored SQL and history see full names and need no session. Stored SQL is
   read with `routines::expand_stored`, without the reader's path: a view made under `USE crm`
   reads crm whoever reads it, one made in public reads public under `USE crm`. CTEs, temporary
   tables, tables sent along, files (`'x.csv'`), Postgres's catalog, and routines and types nothing
   on the path has stay as written; with no path the text is untouched. `harness.py use`: "the
   result cache isn't fooled…", "a view keeps its names…".
276. **A branch's key is sealed, and its pin in another server is a lease** (`branch::seal_keys`,
   `Base::seal`, `branch::renew`, `branch::lapse` in `tier::expire`): a `pb_` key is kept sealed by the
   master key wherever one is shared; a branch made without one keeps it in the clear until its leader
   starts with one, then seals it. The branch's leader renews each pin in another server every
   `PONDRA_PIN_RENEW_SECS` (3600), and the base lets go of a pin not renewed for
   `PONDRA_PIN_LEASE_SECS` (14 days): prod can't look at dev's bucket, so a branch whose server is gone
   stops holding prod's files. `environments_check.py`: "ali's key to its pin in prod is kept sealed…",
   "…ali's pin is a lease that dev renews…", "a branch on another server nobody renews (dev stopped)
   has its pin let go after its lease…", "a branch whose key was kept in the clear… has it sealed when
   its own leader starts with one…".
277. **The key a branch was lent reads its base and nothing else** (`ext::Secret.lent`, `ext::usable`,
   `ext::reach_base`): only a branch opening or being made reaches its base's folder with it; no
   statement can use it, even with USAGE granted, so a clone of one schema can't read another's files
   by URL. `environments_check.py`: "the key ali was lent reads its base for ali's tables alone…".
278. **A brand-new database is made as the files are now** (`apply::new_database`, `Project::holds`):
   nothing in the project's schemas and nothing of the project applied (or only its first applies, which
   failed), never a clone. Only the project's own applies count: another team's applies to the same
   database don't make it old to this one. Its migrations are recorded as run, never run, and `seeds/`
   load once, each under the job `seed:{project}:{file}`. `project_check.py`: "a new database made after
   the rename (apply local, its lake gone): the migration recorded, not run, and the seed's rows loaded";
   prod (which holds another schema first) gets its seed on its first apply; "a second project's first
   apply: its seed loaded…". A materialized view fed by a topic is one to an apply, `pondra export` and
   `pondra.objects`, not a table of its name (the registry's `objects::KeptViews`: an extension whose record keeps a
   materialized view, `feeds::KEPT`, says where and how it is written; `apply::current` and the listings read
   them beside `v/`): before, every apply of a project with one made it again and was refused.
279. **An apply's kinds are the registry's, and each changes only as its data allows** (`apply::Kind` over
   `objects::KINDS`: `project`, `order`): every kind `GET /kinds` says a project may declare goes through
   export and apply, so a new kind fails `project_check.py` until a project declares it. A sequence changes
   by `ALTER SEQUENCE` (its next value kept; an option taken away refused), an enum type gains labels only
   at the end, an index is made again, and an index is named in its table's schema.
   `project_check.py`: "every kind a project may declare was exported and applied…", "a sequence, a type
   and an index changed…", "…a sequence's option taken away: refused by name", "…a type's label taken
   away: refused by name".
280. **`pondra status` is the plan an apply would make, and a rename is told from a drop by what a rename keeps**
   (`status.rs`, `apply::Shape`, `Record.shapes`): every apply records each declared table's folder and its
   columns' stored names. A table gone from its name with an untracked table in its folder was renamed; a column
   with its stored name under another name was renamed, one gone was dropped. `pondra capture` writes the
   database's statement (its author's when the fingerprints match) and a rename as a migration recorded as run
   where it was made. Elsewhere a table a pending migration renames to, and what reads it, waits for the
   migrations (`apply::renames`). An object as the files say needs no step, and one dropped outside an apply
   isn't dropped again. `project_check.py`: "pondra status: a table renamed outside an apply…", "pondra capture
   sales.memos…", "pondra plan after the capture…", "pondra apply prod: the migration runs there…", "…a column
   added outside an apply…".
281. **A swap exchanges two tables alike but for their rows, in one commit, and leaves no row of
   either under the other's name** (`ddl::swap`, `exchange`): both tables' log rows go to files
   first; every moved entry, its `$deleted` too, takes the largest of the four `tiered` marks (the
   log between two marks holds the other's rows, already in its files); and the four tables' appends are held
   while the entries move (invariant 283). Each entry keeps its folder; comments, indexes, grants and stored views
   stay with the names. Alike is the same `objects::table_sql` and stored columns. Refused by name:
   a view, a materialized view or a part of one, a hidden table, one a materialized view or a task
   follows, a shared or published table, an attached lake's. A clone's shared identity sequence goes
   only when no table, live or kept dropped, names it (`seq::drop_owned`). `history_check.py`:
   "ALTER TABLE … SWAP WITH…", "…one with every row in files and one with rows in the log…" (fails
   with the marks left as they were), "…a follower reads…", "…a writer inserting into one of them
   while they swap again and again…" (a row lost in 3 of 4 runs with neither the hold nor a second look at the log), "SWAP
   refused by name…", "a clone's identity sequence outlives…".

282. **A Git folder only moves its branch forward and loses no one's work, and a git token goes only where its
   secret's SCOPE says** (`git.rs`): a commit goes on top of the folder's commit only while the branch's head is
   that commit, and moves the branch with `force: false`; a pull refuses a file changed both here and on the branch
   to different things, and changes nothing; the record (`.pondra-git.json`: repository, branch, commit, each file's
   blob id) is written last, over the version it was read at. A token, named or picked, is sent only to a
   repository its SCOPE covers, as written (no `..`, no user part), over https or to this machine's own address,
   for a caller with USAGE; git secrets never read files (`ext::scoped`). `git_check.py`: "a commit after someone
   else's push is refused: moved on" (their file lost with the check off and the push forced), "a path changed here
   and on main: git_pull refused…", "a file deleted here and on main…", "refused by name: … a secret named that
   doesn't cover the repository, a token over plain http to another machine…" and "…none of them asked the
   repository anything".
283. **A table's entry moves only with its appends held, and rows go only into a table that is there** (`ddl::still`,
   `Sequencer::hold`, `log::commit`): a rename, a swap, a kept drop and a clone send the tables' rows to files, hold their
   appends (a flush with rows for one goes back to its node, which sends it again, later each time), wait until every
   flush sequenced before is committed, send what came meanwhile to files, and only then commit. The sequencer refuses
   rows for a name with no table (`Ack::gone`: "no table t"), since a node may not have seen it renamed or dropped yet.
   Backpressure pauses commits only while tiering can run, the lake's lock free or held by tiering (`log::Pace`,
   `Sequencer::tiering`): anyone else holding it may be waiting for that round. `history_check.py`: "a table renamed
   back and forth 200 times while two nodes append to it…", "…dropped and undropped 20 times…", "…while they swap again
   and again: every swap goes through at once…", "while writes wait for tiering (backpressure), an UPDATE and a rename
   answer at once…"; `harness.py backpressure`: "150 writes, each in time" (twenty views running their queries again)
   times out at the 11th write with every commit paused, and "never half of 8,000 rows in the log" fails if none is.
284. **A view of windows is kept by key only when each key's rows come from that key's rows alone**
   (`rerun::window_keys`, `partitioned`, `within`): one table read alone under its windows, or tables inner-joined on
   them (`joined`: each table has a column of the key's type equal to each key, through the joins' conditions and the
   filters over them), columns every window partitions by (a stack's shared ones), each selected as it is (`traced`). A
   run then reads only the touched keys' rows under the windows (a semi join below the lowest one, or below each joined
   table: `cut`), so every partition it works out holds all its rows (one RANGE frame of offsets: only the rows within
   the span it reaches from the changed rows, the view's rows outside left as they are: `rerun::Frame`, `Span`, G1e); a
   key column is first kept to the touched keys' least and greatest (a GROUP BY's too), only where none of them is NULL
   and its type isn't a float (`Touched::ranges`), so the scans below skip files and batches outside it and the join
   loses nothing. A join's keys come from every joined table's changes, found over the tables as they are (a table
   replaced by its changes is a query of its own, which `joined` doesn't take), and the view follows each of them
   (`Rerun::joins`, the source among them; `View::follows`: a bulk INSERT into one takes the version of the commit that
   records it). The touched keys are the side a semi join holds, as written (`kept_as_written`): swapped by the
   planner's estimates, the whole table was held and a window's sort above it failed. A window over every row, a key not
   selected, an outer join, a keyed table or a table not joined on the key is run whole. Kept whole, Nexmark's q18 and
   q19 at 2M events answered 35 s after the last bid. `harness.py bykey`: `latest`, `top3` (two windows sharing
   `region`), `led` (a join on the key, its other table changed too) == ad hoc through changes, three nodes and a
   restart; "a key not selected (a window's too)", "a join not on the windows' key", "a keyed table joined".
285. **A view's run does its work before the lake's lock and away from the writes, and goes early only once its
   tables are still** (`rerun::run`, `turn`, `spawns::aside`): a run works out its rows, reads the view's rows as
   they are and compares them before it takes the lock; under it they stand when the view's table has the same
   columns and no commit has changed it since (only its own runs write it), else they are read and compared again
   there. So the lock is held for the commit: at 2M Nexmark events q18's run held it 1.9 s, every other view's
   waiting, and 0.4 s now. Runs start on the queries' runtime (`spawns::aside`, as invariant 231's requests): on
   the node's, a writer's acks beside eight busy views were 19–22 ms against 5–6 ms alone. A view runs again after
   twice its work (ten times for a run of its whole query); once what it reads has been still a second since a
   change its last run didn't see, it runs then, if its runs still take at most half the time, once a wait, and
   again only when a change overtook that run while it ran. With no early run a burst's last row waited out the
   pace; with one at every stillness a stream sent in batches (still between them) was sent slower; with one alone,
   q5 ran while the stream's last windows were being emitted and answered four seconds after that run
   (`logs/round34/nexmark-windows-by-key.json`). `harness.py refreshed`: "a burst's last row is answered within a
   few seconds…" (9.1 s without the early run); `harness.py pace`: "…beside eight views running their queries
   again…" fails with runs on the node's runtime.
286. **A view's `current_schema()` is its reader's** (`path.rs`): `door` leaves `current_schema()`,
   `current_database()` and `current_catalog()` in a `CREATE VIEW`'s or `ALTER VIEW … AS`'s query (not a
   materialized or temporary view's: `Walk.view`), and `routines::expand_stored` puts in the reader's
   session's values (`path::currents`; this lake's public with none), as Postgres reads a view. A macro's
   or a SQL function's body keeps them too, and `routines::expand` writes in its caller's once it is
   expanded (`currents` leaves a stored body's alone). A follower's change that reads such a view sends
   its rows as the session reads them (`path::session_view` in `change::for_leader`). A query
   read under a path of the session's own that reads such a view (`path::reads_current`, over the
   views' stored text) runs on its node (`App::here_only`: the other nodes read it with no session)
   and is never a remembered answer (`server::query`). The Postgres port no longer puts them in itself
   (`pg_dialect`). `spark_sql('…')`'s text is Pondra's SQL before the path is written in
   (`sparksql::inline` in `door`), and `SHOW COLUMNS FROM t` is placed. `harness.py use`: "a view's
   current_schema() and current_database() are its reader's…", "a view made over Postgres keeps its
   current_schema()…", "…a view's current_schema() asked to spread is crm's on every row", "…spark_sql('…')'s
   text reads crm.t… SHOW COLUMNS…", "under USE crm on a follower, an UPDATE and a MERGE reading a view's
   current_schema() write crm…", "a macro with no parameters is made under USE crm…".
287. **SQL's INSERT writes only into a table that is there** (`write::is_there`, `no_table`: 42P01, "no table
   x"), as Postgres and DuckDB refuse it: in `on_node_listed`, looked at again once a follower holds what
   its leader had (`seen_here`), and in `write::by_inbox`. `CREATE TABLE … AS SELECT` defines its table first;
   `POST /insert/{t}`, the bulk door, still makes one (`record`). A file, another engine's attached table
   and a name this lake can't resolve go on to their own paths. `harness.py objects`: "an INSERT into a
   name no table has is refused…"; `doors`: "an INSERT into no table, 42P01" at every door;
   `history_check.py`: "an INSERT under a renamed table's old name is refused…".
288. **An answer is counted until it is sent, and a big one goes in pieces** (`query::collect`,
   `server::answer`, `stream`). A query's answer counts in the node's memory for queries as its
   batches come, each buffer once (`RecordBatchMemoryCounter`: a page's batches share their
   strings' buffers), and one that would pass it is refused (53200) instead of growing the node
   past it. Over HTTP the count is held (`query::HELD`) until the body's last byte is sent. An
   answer bigger than the results cache keeps (1 MB of Arrow, or `PONDRA_STREAM_MB` when lower;
   `statement::big`) goes as JSON, CSV, TSV, NDJSON or Arrow, at every door that takes a format, in
   pieces of about 1 MB, written on the queries' runtime a piece or two ahead of the client, never
   rendered whole. Only a whole body is remembered (`Results`) or handed to the requests that
   waited for the same query; those a streamed run covered run on their own. The Postgres port,
   Flight and MCP let the count go when the answer is made. `harness.py answers_big`: every
   format's pieces == the whole answer; a text table bigger than a 0.25 GB node's memory refused
   (53200), the node answering after; 3M rows' peak at least half their JSON under holding them
   whole before the first piece (259 MB against 439 when written). A door's own query sends its answer from its plan
   (invariant 421).
289. **A node runs at most `PONDRA_QUERIES` queries at once** (`app::TURNS`: four a core, 16 at
   least), the rest in the order they asked, and one that waits `PONDRA_QUEUE_SECS` (60) is
   refused (53300: a client asks again, or another node). A query run inside one this task runs (a
   procedure's, a script's, a probe of DuckDB's spellings) uses its caller's turn (`TURN`), never
   waiting for one its caller holds; the cluster's own calls (a spread query's shares and stages)
   take none, or a coordinator holding every turn would wait for shares waiting for one.
   `pondra_queries_running` and `pondra_queries_waiting` count them. `harness.py answers_big`:
   two turns and four slow queries, two at once and the rest refused (53300) or answered after;
   one turn does for a PIVOT, which asks the data first.
290. **A backup run copies one snapshot, and its commit names nothing it hasn't copied** (`backup::take`,
   ADR-070): the database is pinned and its catalog read at a version that holds the pin
   (`branch::snapshot`); every object that version names (files, delete files, manifests, the log's
   segments, kept dropped tables') is in the backup before the one commit that writes the catalog,
   the log's first (tiering lets them go; the pin holds files). A run stopped half way leaves the
   previous run whole; its mark (`_backups/running`) has the next look before it copies. A branch's
   base's files go under `data/_bases/<id>/`, its manifests sealed again under the backup's paths, so
   a backup of a branch reads nothing of its base. The lake's own keys (`z/auth`), lent keys, pins and
   published state are never carried (`backup::own`). `tools/backup_check.py`.
291. **A backup is written only by its runs, and keeps every object of the runs it keeps**
   (`backup::frozen`, `may_write`, ADR-070). Its catalog takes a commit only from a run (`RUN`), or
   the pins and keys a lake keeps of its own; every door refuses a write by name (25006) before it is
   made: SQL (`write::on_node_listed`, `prepare`), the leader's requests (`write::handle`), rows
   (`log::queue`, `commit`), files (`Lake::put`, `replace`, `remove_file`). Its nodes run no tiering,
   emission, streaming task, feed, task tick or history. An object a run stops naming is deleted only
   past `retention_days` and once no clone of the backup is pinned before it; a run past the
   retention goes with its catalog (`_backups/{ms}-{commit}.json.zst`). A restore copies one run into
   an empty place, suspends its tasks and takes away what it made if it fails. `tools/backup_check.py`.
292. **A join builds a table a thread only where that gives the same rows** (`optimize::SharedBuilds`): a
   join whose side to build has a million rows or more, whose rows are then grouped by its keys
   alone, or a semi or anti join checking only its keys of a table of 50,000 rows or more for a
   million rows or more (TPC-H q4), hashes both sides by the keys instead of building one table
   every thread probes; never a NOT IN's (null-aware: its one table must see every NULL of the
   subquery, as DataFusion keeps it), a HAVING's few groups (`HavingBuilds`) or a spread query's
   joins (its exchanges are the spread analysis's). `harness.py hot`: "NOT IN a subquery with a
   NULL keeps no row…" fails with a NOT IN hashed (the threads that never met the NULL keep their
   rows).
293. **A cast to an integer rounds a fraction as Postgres and DuckDB do** (`casts.rs`): a decimal half
   away from zero (`CAST(2.5 AS INT)` is 3, -2.5 is -3), a float half to even (`2.5::DOUBLE::INT`
   is 2, 3.5 is 4); Arrow's cast drops it. `casts::Rounds`, an analyzer rule after type coercion,
   puts `pondra_whole` in every `CAST`, `::`, `TRY_CAST` and `arrow_cast` of a decimal with places
   or a float to an integer type, the casts coercion adds included, so every node, view and door
   plans it alike; a value written into an integer column is rounded the same way (`casts::into`, through
   `query::strict`: an UPDATE's and a MERGE's rows too, `change::part`, a folded constant and `setval`; JSON rows
   at `/append` and from a topic, `json_rows`, exact past 2^53), so a key an `ON CONFLICT` or a MERGE checks is
   the key written. Spark's and Polars' names cut it toward zero, as those tools do: a session in Spark's
   dialect (`Rounds` puts `pondra_truncate` there instead), `spark_sql('…')`'s casts and `DIV` (`sparksql`),
   and the frames' casts to an integer (`_cast_sql`, `castSql`: Python's and JavaScript's write the same
   text). `harness.py found`: "a cast of a decimal to an integer rounds…"; `pkey`: "a MERGE that
   compares a key in another type…" (a MERGE wrote 7002.5 as 7002, an INSERT as 7003); `sparksql`: the
   casts that cut; `frames_check.py`: a frame's casts == Polars.
294. **A loop a lake starts holds it weakly** (`Lake::commits`, `oom::gives_back`): the catalog's writes and
   their durability upgrade a `Weak<Lake>` for each write, the memory watch each lake's `Weak<Hot>` at each
   look, and each ends when what it holds is gone. The writes' sender is the lake's own
   (`Catalog::writes`), so a loop holding the lake strongly kept a lake a process opened to write (a
   backup taken in it: `backup::take_here`) for the process's life, its catalog never closed.
   `cargo test --lib store::tests::a_lake_opened_to_write_goes`.
295. **SQL answers with the optimizer off** (`optimize::Runnable`, the last analyzer rule): under
   `datafusion.optimizer.max_passes = 0` every scalar function is replaced by what its simplifier
   makes of it, as the optimizer would. `arrow_cast`, `coalesce` and `nvl2` run only as that CAST or
   CASE, and Pondra writes `arrow_cast` (an INSERT's typed VALUES, a bound value) and `coalesce` (an
   `UPDATE … FROM`) itself. `harness.py found`: "with datafusion.optimizer.max_passes = 0, an INSERT
   into a DOUBLE column, UPDATE … FROM, arrow_cast and coalesce answer".
296. **An avg over a DECIMAL is rounded at its last place, in a query and in a view alike** (`avg.rs`):
   DataFusion's accumulators work it out one place further and `RoundedAvg` rounds that place away, half
   away from zero, keeping DataFusion's type, decimal(p + 4, s + 4); a materialized view finishes its avg
   from its kept sum and count with `pondra_avg_of`, the same arithmetic (`finish.rs`). Decimals over 24
   digits keep DataFusion's answer, cut off, in both. TPC-H q1's `avg(l_quantity)` came back 25.522005 for
   25.5220058…; `harness.py sums`: "avg(DECIMAL) rounded at its last place == Python's Decimal… and in a
   materialized view" and "…ties away from zero"; `finishes`: "an avg of a DECIMAL is exact".
297. **`x IN (subquery)` and `EXISTS` outside a WHERE are three-valued** (`optimize::SubqueriesMarked`):
   in a projection or an aggregate each becomes a left mark join, as a WHERE's does; when either side can
   be NULL, an uncorrelated IN asks one scalar subquery whether the values hold a NULL, and a correlated one
   adds a mark join that also matches NULLs, so "no match" and "unknown" stay apart. Only plans DataFusion
   couldn't run are rewritten. `harness.py friendly`: the eight IN and EXISTS forms == DuckDB's answers,
   spread too.
298. **A VARCHAR(n) holds at most n characters, and every door checks it** (`types.rs`,
   `TableMeta::sql_types`: `varchar(n)` by stored name, as a uuid is kept; ADD COLUMN and `LIKE`
   keep it): `defaults::check` refuses a longer value with Postgres's 22001, but for trailing
   spaces, cut to n as Postgres cuts them (`rules::typed::as_held`), so the Postgres port's typmod n + 4
   holds for every value (`pg::typmod`; a named enum column goes as its type's oid). A length only grows (`ALTER
   COLUMN … TYPE VARCHAR(m)`, m ≥ n, or to text, which drops it); a column holding text never takes
   one (42804), since its rows were never checked, and `CREATE OR ALTER TABLE` refuses that before it
   changes anything (`types::grows`). `CHAR(n)` is still plain text. `harness.py ddlgaps`:
   "VARCHAR(n): a longer value refused (22001) by INSERT, Postgres, UPDATE, MERGE, COPY, an append and
   an added column…".
299. **The node that serves a lake's store leads it, and the nodes that reach it through that node never
   claim a term** (`served.rs`, `Cluster::may_lead`, ADR-072 §8): their store is in the holder's process, so a
   holder that followed would restart itself on the next leader change (an exec) and take every node's store
   with it, and a lake in memory would be gone. One check (`served::checked`, from the command line and
   `Node::start`) refuses a holder that is a `--reader`, has its lake on a bucket or has no admin token, and a
   `pondra://` node with no admin token; a holder that didn't win the term stops. A `pondra://` node waits for
   the holder to answer and to lead (`served::wait_up`, `join`), its `follow` only heartbeats, and it starts
   again when its holder answers after the lease (a lake in memory started again is another lake of the same
   term). A holder is never cut off (invariant 214: nobody else could lead). The door answers only
   `auth::operator()` (the nodes' admin token, or the program that started the node; never a user's, a
   superuser's included). Two departures from ADR-072 §8: the flag is `--serve-store` (Delta Sharing has
   "share"), and the nodes open the store with the admin token, not the nodes' key, which a follower can't read
   until it opens the store. `harness.py served`: "a follower that loses its holder for 10 s claims no term",
   "a follower whose holder stops waits, and answers again once it is back", "a lake in memory started again:
   its follower shows none of the old lake's rows", "a superuser's token is refused".
300. **A node is started and stopped as an object, and a stop at any point gives back what it took**
   (`node/run.rs`: `Node::start`, `stop`, `Held`): its term when it leads, then its lake. Stopped once it
   serves, it drains, makes what it committed durable, checkpoints, ends what it started
   (`spawns::abort_all`), closes its catalog and steps down. Stopped while it starts, it gives its
   term back without the durable wait. Either way the next node on the lake leads at once. A write
   that meets the catalog its own stop closed fails, and is never taken for a fence
   (`Catalog::fenced`): restarting there led the term again, and the followers waited out the lease
   (`upgrade_check.py rolling`: a batch waited 5.8 s on #100's CI). The command line is a caller of
   `Node`, never a second copy of it. `tools/node_check.py`: "a node stopped once it serves gives
   its term back…" and "a node stopped while it starts gives its term back too" (both ready in
   under 5 s; a kept term makes the next node wait out the 30 s lease).

301. **A node stopped in a process leaves nothing of itself in it** (ADR-061 §3, redesign step 2): no
   static holds a node's or a lake's state. A lake's is its `LakeState`s (`lake.state::<T>()`) and a
   node's its `NodeState`, which go with them; at `Node::stop` its writers end first, what its list
   (`NodeState::tasks`) started is aborted, and a loop that serves a state (a sessions' reaper, a lake's
   Python's) is on that state's `spawns::Loops`, ended as it goes. A gauge whose guards count themselves down (`metrics::RUNNING`, `WAITING`)
   stays the process's, and the drain counts each node's requests on a counter of that node's own
   (`node_state::Drain`, which every lake is handed: `Lake.node`), as failed sign-ins are counted
   per node (`auth::Guesses`). SlateDB's tasks outlive its handles, so a catalog let go closes what
   SlateDB runs for it (`Drop for Catalog`: a reader's polling, a writer's flushing, the compactor
   and the collector `close` stops too): a lake
   opened for a moment (a branch's base, a lake detached) read its manifest four times a second for
   the life of the process. `tools/per_node_check.py` fails a static that isn't in its list of what
   outlives a node, with the reason, and a `tokio::spawn` outside `spawns.rs`.
   `tests/node_twice.rs`: lake B after lake A in one process has none of A's users, tables, history,
   counters, format or hot columns, and three more opens leave no threads, files or tasks behind
   (the runtime's alive tasks: with the compactor and collector left running, 13 then 19).
   Redesign step 2 moves this state off statics onto values the code already holds, so two nodes
   can run in one process at once: a node's on its `Node`, a lake's on its `Lake`, and what the host
   does when a node must stop or start again on the `Lifecycle` every lake and member is handed
   (`lifecycle.rs`; code below the hosts asks it for facts, never which form it runs in). A new
   piece of node or lake state goes there, never in a new static: a DataFusion task (a UDF, a table
   provider) reaches its node and lake through its session's config (`SessionConfig::with_extension`,
   read from its `TaskContext`), and a task a library spawns for us (SlateDB, hyper) gets a clone of
   what it needs when it is spawned. The machine (its memory with a container's limit, its cores,
   the process's resident memory, a disk's free room) is read through `machine::Machine`, never
   `/proc` or the OS below the hosts: the host installs it once (`machine::install`; natively
   `os::Os`, on a page its device's) and a node's state holds it (`NodeState::machine`), so the
   sim can give each member a machine of its own. A call out is made with a client of
   `net::Net` (`NodeState::net`, installed as the machine is; natively `os::Net`), by the policy
   named for whom it goes to (`net::Policy`: the lake's nodes, a URL someone other than the admin
   named, this machine's own child, a service someone named), never a client made at its site: the
   policy is the security choice, made once, and a URL a statement names gets its policy from
   `net::for_endpoint`. A store's HTTP client is the same factory's (`Net::connector`, by the same
   policy), except a lake's own bucket's, which is its budget's (`budget::Budget`).

302. **Every setting is read through `env.rs`, from one table of names** (ADR-061 §8): what the
   process was given (`open`'s options, the command line's flags: `env::give`), else the
   environment, and an empty value is no value. Nothing sets the environment (`set_var`): beside a
   library's host it is a data race, so a Pondra process it starts gets what it was given as its
   environment (`env::given()`), and `pondra sql`'s job and tries go to its next run through
   `Lifecycle::restart`'s `carried`. The first `give` fixes the settings; a later one may repeat a setting,
   never change one, and each it would change is named, as is a name that isn't a setting (with the
   nearest one). `tools/per_node_check.py` fails a `PONDRA_*` name read past `env.rs` (by its text,
   or through a constant that names it), a name its `NAMES` doesn't list, a listed name nothing
   reads, and any `set_var`. `cargo test --lib env::`.
303. **A node in a library never takes its host's process down** (`library.rs`, ADR-061 §5): what the
   program does by exec, abort or exit, a library does to the node alone. Its `Lifecycle::restart`
   (`node::Native`) halts the node and starts it again in place (its lock file says
   `restarting`, then a `Restarting` unwind that `Tasks::spawn_node` lets go and a door answers as 57P03);
   a vital loop's panic, the catalog's compactor failing and a lake newer than the build stop the
   node with the reason (`node::failed`), and every request is then 57P03 with it until it is
   opened again. A supervisor thread restarts it after 0.5, 1, 2, 4 and 8 s, and gives up after five
   restarts within a minute. A process static that is a `Mutex` is read with
   `lock().unwrap_or_else(PoisonError::into_inner)`, since a restart unwinds through it.
   `tests/node_library.rs`: a node in process follows a leader that is killed, restarts and leads,
   and its write lands once; `PONDRA_CRASH` in a vital loop is 57P03, then the lake opens again with
   its rows. `tools/per_node_check.py` fails a process mutex read with `.unwrap()`.

304. **What a node starts, it starts with the launcher** (`node::exe()`): `pondra lead` and the
   Python workers' search use the `pondra` program the packages carry (`PONDRA_LAUNCHER`, an
   option of `open`), never `current_exe()`, which in a library is the host (Python, Node). A
   library without one refuses by name what needs it.

305. **An in-process request goes to the node's router as its owner, on the library's runtime, and a
   fork is refused** (`library::Opened::request`, `capi/`, `python/pondra/inprocess.py`): the router
   the node serves, never a socket, from 127.0.0.1 with the owner's key, so every check the HTTP
   door makes holds (invariants 21, 61); the node is `owned_by` that key (`Auth`, the one place a
   node's owner key is kept), so its loopback door answers only its host, as a node `local()` starts
   does; on the library's own runtime, never the caller's thread (a host's thread may have 512 KB of
   stack, invariant 195); while the node starts, restarts or has failed, 503 with 57P03 and the
   reason. Its body comes a piece at a time as the node writes it (`pondra_read`, one or two pieces
   ahead), each copied out before the next, so the library never holds a second copy of an answer: 10 M rows into
   pandas take `pondra.open()` 1.77 s and 517 MB, `local()` 2.22 s and 524 MB with its node's (the median of five). Answers that stream for ever (`/live`,
   `/watch`) go to the loopback door. Every C entry
   catches a panic (unwinding across `extern "C"` is undefined) and says why through
   `pondra_last_error`. A child forked after `open` is refused by name, the request and an open
   alike: it shares its parent's node. `tools/inprocess_check.py`: SQL, frames, pandas, a file on
   this machine, a live query, a lake reopened, a second open, a misspelt or changed setting, 50
   opens and closes (threads, files and idle wakeups back where they were), a fork.

306. **The packages run the library through a launcher, and the library is found where it was installed**
   (`launcher/`, `tools/package.py`, ADR-061 §6): the wheel and the npm package carry `pondra_lib` and a small
   `pondra` program that loads it and calls `pondra_main`, so the program and `pondra.open()` are one build. The
   launcher looks in one order: `PONDRA_LIBRARY`, beside itself, the site-packages folder holding
   `pondra-<its version>.dist-info` (two Pythons in one prefix never mix versions), then `..` (`pip install
   --target`); none found, it says where it looked and exits 127. The archive and the container image keep the
   program whole. Both are built for glibc 2.17 (invariant 48). `tools/try_packages.sh`: `pondra --version`
   and a query through the installed launcher, without and with pyarrow, on every OS.

307. **The library is also a Node-API module, and links nothing of Node's** (`capi/src/napi.rs`, `js/index.js`
   `open`): `process.dlopen` loads `pondra_lib` itself, which finds its 17 Node-API functions in the host when
   loaded (`dlsym(RTLD_DEFAULT)`, `GetProcAddress` on Windows), so Python and the launcher load the same file
   and never call them. Every symbol it needs from outside is glibc's or libgcc's, by version, so nothing of
   Node's (zlib, OpenSSL, libuv) binds to its own; it defines its ABI, `napi_register_module_v1` and crc-fast's C API. `open` and `close` run on libuv's pool, never the event loop; the process's `exit` event closes
   a node still open (`closeSync`: `process.exit()` runs no cleanup hooks), a cleanup hook per environment closes
   the nodes it opened when it simply ends (a worker thread too), and a lake opened as `temporary` is removed by
   the library once the node has let it go. A node in a library prints nothing when all goes well. `tools/inprocess_check.py`
   (i–o): SQL, frames, a file and a live query from Node; a lake reopened; 20 opens and closes; a process that
   calls `process.exit()`, and one that just ends, without `close()` (its temporary lake gone either way); Bun; the
   library's dynamic symbols (only its ABI defined but a dependency's C API, nothing needed unversioned).
   A node in a library prints nothing when all goes well: a slow statement too goes only to `pondra.history`
   (`history::ended`; `inprocess_check.py` p).
308. **A lake held in memory keeps its catalog there and its bulk on disk past its budget, and none of it
   outlives the lake** (`memory_lake::Held`): past `PONDRA_MEMORY_LAKE_GB` its new `data/` and `log/` objects go
   to `pondra-memory-{uid}/{pid}-{hex}` (0700, a lock file held), under `PONDRA_CACHE_DIR`, else the
   temporary directory unless that is tmpfs, else the user's cache folder. An object is in one tier only:
   writing it to one takes the other's copy away. The folder goes when the lake is let go, and one whose
   lock is free is swept by the next spill. A spilled file is read in pieces of 8 MB, each one blocking
   call (a file's own stream reads 8 KB a call: 1.4x slower). `cargo test --lib memory::`; TPC-H SF5 in a
   2.5 GB container loads and answers (the build before was killed).
309. **A lake moves whole or not at all** (`memory::set_location`, `settle`, `node::Move`): `ALTER DATABASE
   … SET LOCATION` copies every object while the node serves; then its host drains and stops the node,
   copies again what changed by e-tag and takes away what went, and only then lets the lake in memory go
   and starts the node on the target, as a new term. A second pass that fails clears the target and starts
   the node in memory again, saying why in `/stats` (`move_failed`) and to `db.save`. A lake a branch is
   pinned to doesn't move. `harness.py memorylake`: "every write acknowledged is there once…", "a move
   whose second pass fails leaves the lake in memory…".
310. **A published Iceberg table names the place it was published from** (`iceberg::Published::location`):
   its metadata's paths are absolute, so a lake opened anywhere else (moved, copied) forgets the state and
   publishes it again whole. A leader publishes once at start when a published table names another place
   (`iceberg::elsewhere`, from the catalog alone), and loads no manifests otherwise. `harness.py memorylake`:
   "a published Iceberg table is published again at the target…".
318. **SQL's plain INSERT never replaces a row of its key** (`constraints::key_check`, `key_check_over`,
   `txn::autocommit`, `txn::ByKey`): an INSERT without ON CONFLICT or OR REPLACE | IGNORE into a table
   with a PRIMARY KEY (not a merge table) is refused 23505, in Postgres's words, when two of its rows
   share a key or a live row holds one. A MERGE's and an `ON CONFLICT` on another column's inserted keys
   must be new too (`change::run`), checked by lookups unless the MERGE matches on the key alone with
   source columns of the key's type (`Merge::key_sources`, `compared_as_keys`), which checks only its own
   new rows (`constraints::distinct_keys`); a SET of a key column is 0A000. An upsert's conflict columns
   are cast to the table's types before a conflict is looked for (`Upsert::merge`), so a conflict is
   looked for under the key the row is written as. Outside a transaction it runs as one of its own under its keys'
   row locks, so of two nodes inserting one new key, one wins. In a transaction it is checked at its
   statement over the transaction's kept keys (`ByKey`: its own rows' keys held, the keys it took away
   free, never a pass over its kept rows) and again at COMMIT. A retried job's INSERT is a duplicate
   (`write::sent`). A CREATE TABLE AS refused for a key leaves no table. ON CONFLICT, a MERGE's matched rows, INSERT OR
   REPLACE | IGNORE, the loading doors and views keep upserting, and a change replaces old rows by key,
   not `_row_id` (`change::upserts`). `pondra sql` and an attached lake's INSERT check without locks.
   `harness.py pkey`: "a MERGE that inserts a key the table holds is refused…", "…compares a key in another
   type (7002.5 against BIGINT)…".
322. **Row locks are a schedule, never the authority** (`locks.rs`, `txn::commit_here`, ADR-067
   §4–6): they live in the leader's memory only, by table and key (an append table's by `_row_id`),
   with a lease of `PONDRA_LOCK_LEASE_SECS` (60) that each lock request renews; a new leader starts
   with none, and a transaction's locks go once its commit is visible on the leader. COMMIT still
   checks under the lake's lock that every row it changed is at the version it read, so a lost or
   lapsed lock, or a writer that takes none (a loading door, a UNIQUE table's write), makes a COMMIT
   refuse 40001 and never loses an update. Waits are first come, first served; a wait that would
   close a loop is 40P01 at once; `lock_timeout` is 55P03. `harness.py waits`.
323. **READ COMMITTED reads the newest commit at each statement, and a write that waited is worked
   out again at its grant** (`txn::next`, `locks::passes`, ADR-067 §1–3): a write locks the rows it
   would change and runs again from the commit its locks were granted at, for as long as a pass
   locks a row it hadn't held (`LOCK_MAX`); under REPEATABLE READ the first changed row is 40001,
   and its snapshot is taken at its first statement that isn't a setting. SERIALIZABLE is refused by
   name (0A000), never run as less. A statement over 10,000 rows locks none (COMMIT's check keeps it
   right), and a `FOR UPDATE` over that many is refused. A key is named by its stored type's text
   (`key_text`), so two spellings of one key lock one row. `harness.py waits`, `begin`, `round7`.
324. **An autocommitted UPDATE or DELETE of a keyed table never lands over a change made under the
   lake's lock** (`txn::autocommit`, `locks::take`, `locks::close`, ADR-067 §7): it registers as
   appending to its table in the request that grants its locks, and every writer that changes rows
   under the lake's lock (`txn::commit_here`, `change::run`, `iceberg::record`, `branch::refresh`)
   closes the table's gate first, waiting for the appends in flight. Its locks go once its append is
   answered; an answer lost in transit, or a server error from the leader (`log::Refusal::lost`:
   only a 4xx is the leader's own refusal), keeps them to the lease, since the append may still
   land. A closer waits at most 5 s (`GATE_WAIT`) for the appends in flight, then refuses with
   40001; no writer marked appending takes the lake's lock or waits for it (it waits for its row
   locks before it is marked, and backpressure never pauses commits while a closer holds the lock).
   `harness.py round7` (`PONDRA_TEST_NO_GATE=1` shows the lost update), `autocommit`.
325. **DDL in a transaction runs at once and says so, and an idle transaction ends, never
   autocommitted** (`txn.rs`, ADR-067 §8–10): a DDL statement commits on its own with a notice that
   ROLLBACK won't undo it (refused on a table the transaction wrote, and under REPEATABLE READ); a
   savepoint keeps the transaction's kept writes and reads (`Mark`), and the row locks taken after
   it stay to the end; after `PONDRA_TXN_IDLE_SECS` (600) without a statement (or the session's shorter
   `idle_in_transaction_session_timeout`, by SET or startup option) the kept writes and the locks go, and every statement but BEGIN, COMMIT and ROLLBACK is refused 25P03 (a COMMIT too,
   saying nothing was committed). `harness.py begin`, `waits`.
337. **A file is loaded into a table once a version, and its record lands with its rows** (`copy.rs`,
   `adopt::file`, `log::Filing::also`): `COPY INTO t FROM '…'` loads each file under the job
   `load:{table, file, version}` (an e-tag, else size and time), so the bulk path's job mark keeps a
   retry, a second statement and a failover to one load; the record `ld/{folder}/{sha256(file)}` is
   written in the commit that records the file's rows, and the old version's job mark deleted there.
   Records follow the table's folder through renames, drops and clones, and go 64 days after their load
   (`PONDRA_LOAD_RETENTION_SECS`). `harness.py loads`.
339. **Credentials a catalog vouches for reach its table's files and nothing else** (`catalogs.rs`): a
   REST catalog's vended credentials, or an AWS catalog's secret, serve the table's location only while a
   statement reads or writes that table (`catalogs::within`), through a store of its own
   (`delegated://<id>/…`, `rehome`), never the bucket's store; a file another table's metadata names
   outside that location needs a secret of its own (`ext::check_files`). An AWS catalog's tables are read
   by whoever may use its secret. `harness.py catalogs`: "the vended key reads nothing else…", "…granted
   USAGE on it, reads the rows".
345. **`pondra.parts` and `pondra.find` show only what the caller may see** (`find::parts`, `find::found`):
   parts come only from the objects `objects::list` gave the caller; a user granted some columns of a table
   sees those columns and no other part of it, and that table's definition is not shown. Neither is a
   remembered answer. `harness.py find`: "a user granted one table…", "a user granted some columns…",
   "never a remembered answer…".
346. **A measure is worked out at the query's own grain, from the view's base rows, never from its default
   form's** (`measures::rewrite_with`, first in `front::expand`'s tree stage): a query naming a measure
   reads the view's FROM and WHERE with the dimensions it uses and each column its measures read, and each
   measure is its expression over those, grouped by the query's GROUP BY; the base is then written in place
   (`measures::flattened`) unless that could change a name's meaning. Everything after it sees a plain
   `GROUP BY` (spread, the result cache, the join order). Only a one-argument `MEASURE`, `AGG` or `AGGREGATE`
   is a measure call (`measures::measure_call`): Spark's and DuckDB's `aggregate(list, …)` go to the
   planner. `harness.py measures`: "MEASURE() at the query's own grain…", "every way of naming a
   measure…", "spread over three nodes == one node"; `dialects`' XX000 count.
347. **A view with measures joins only onto keys, so no row is counted twice** (`facts::measures_checked`, in
   `ddl::create_view`): each JOIN or LEFT JOIN's equalities cover a PRIMARY KEY or UNIQUE of the table or
   view it joins (NOT ENFORCED is enough); a query that joins the view to anything else is refused.
   `harness.py measures`: "refused by name, and nothing made" ('not on a key', 'has no key', 'inside the
   view'). A materialized view with measures (M8a) takes the same check in `Ddl::CreateMaterialized` and keeps
   its grain's GROUP BY, its default form (`measures::kept`, which the engine asks through the `views::Keeps`
   registry section): the GROUP BY view's own machinery keeps it, and `View::defined` keeps its query as written
   for SHOW CREATE, the listings and `pg_matviews` (`View::definition`). A query naming one of its measures (M8b)
   reads its kept parts where they add up (M8c: `measures::from_rows` re-merges each partial column over `"parts:<view>"`,
   `query::parts_table`, averages and variances included, at its grain or coarser) when `Definition::stored` is set (kept
   in each commit, filled: `host::own_measure_views`), no plain aggregate sits beside the measures, and the statement isn't
   a materialized view's own query; else the base rows, as any view with measures. tests/forms/measures_materialized.slt.
348. **A view's key facts are its own entry's, name only its columns, and nothing checks them** (`facts.rs`):
   a stored view's in `StoredView::facts`, a materialized view's in its table's constraints, never enforced;
   set by the statement that makes the view; a `CREATE OR REPLACE VIEW` that drops a column one names is
   refused; one naming anything but the view's columns is refused. `harness.py facts`: "kept through CREATE
   OR REPLACE…", "refused by name, and nothing made", "SHOW CREATE VIEW run again after a drop makes the
   same view".
360. **A row pattern is matched in the standard's order of preference, and only a window function sees it**
   (`pattern.rs`, `matcher.rs`, ADR-073): `MATCH_RECOGNIZE` is rewritten where SQL comes in into plain SQL
   around `pondra_match` (or `pondra_matches` where a skip rule lets matches share rows), so the result cache,
   a spread query and history see ordinary SQL. Its `PATTERN` is read by the matcher's own parser, since
   sqlparser takes `a {- b -} c`'s `{` for a count. A lake table's ties on the `ORDER BY` go in `_row_id`
   order, so every node and every run finds the same matches. A coded error raised inside the window function
   keeps its SQLSTATE (`matcher::external`). `harness.py patterns`: 600 random patterns == a reference matcher
   written from the standard; three nodes == one node.
370. **A term's lock file says at once, on its machine only, that its claimer's process ended**
   (`terms::new_lock`, `gone_here`, `relock`). A claim takes an OS lock (`File::try_lock`) on
   `{id}.lock` in the user's own folder of the temporary folder (`pondra-terms-{uid}`, 0700, used
   only while it is the user's alone), and names `id` in its term (`Term.lock`, 32 hex characters,
   never a path). The OS lets go when the process ends, however it ends. A node or writer on that
   machine that finds the latest term's lock free takes the term as over without waiting out its
   mark (invariant 17's 30 s), unless the file says `restarting` from the last 30 s: a leader that
   execs to rejoin (`restart`) says so first and takes the lock back (`relock`). Another machine, or
   another user, finds no file, and the mark decides as before; a member that heard its leader keeps
   the 5 s lease. `smoke.py`: "a node killed, the next writer on this machine writes at once (the OS
   let go of its term)"; `harness.py serverless`: the INSERT after the leader's kill under 10 s, and
   "a writer with another temporary folder still waits".

371. **What 1.0 keeps is a file the build checks** (`docs/surface.json`, `tools/surface.py` in
   `build.yml`'s suite; ADR-068). The command line, HTTP routes, SQL functions and system tables,
   SQLSTATEs, kinds, metrics and the clients' names are read from the build. Until 1.0 the check
   reports (0.80.0 promises no compatibility: the owner, 11-02). From `--write --promise` on, a
   name added fails until the file lists it, and a name gone fails, unless it was deprecated and
   the release is a new major.

372. **An open node answers no page from another site, and no name rebound to it**
   (`auth::cross_site`, in `server::guard` and the folder server's `plain`). With no token and no
   user, a request is refused when its `Sec-Fetch-Site` or `Origin` names another site. A GET
   navigation is the one exception: it opens the console in the user's own tab. From this machine, a
   `Host` that isn't an IP, `localhost`, the machine's name or `--advertise`'s is refused on every
   request: a rebinding page's GETs carry no `Origin`. `harness.py guarded`.

373. **Every row door takes only what its caller may write, and the lake's records are Pondra's alone**
   (`auth::check_rows`, `allows`, `may_read_all`, `flush_from_writer`, `files_from_writer`):
   - `/append`, `/insert`, Flight's DoPut and ingest and Kafka's produce ask the INSERT grant, as SQL's
     INSERT does. A table made through `/insert` is an admin's.
   - No statement writes a `$` table (the lake's records, a table's old versions), a superuser's
     included, and a `$` table's rows stream to a superuser only (Flight's DoGet, `/watch`, `/lookup`,
     Kafka's fetch, MCP's changes); SQL reads the records through `pondra.audit` and `pondra.history`.
   - `/cluster/commit` and `/cluster/files` are the nodes' and write tokens', never a user's.
   - A write token's flush is rows in a segment of the log, never into the lake's records
     (`pondra$audit`, `history`, `runs`), and never moves a sequence or row ids. Its files go in
     their table's folder.

   `harness.py guarded`: "Flight's DoPut and Kafka's produce take a user's rows as its grants say…",
   "a hidden table's rows (pondra$audit) stream to a superuser only…".

374. **A change a follower sends its leader runs there as its user** (`write::post` names the user
   in `x-pondra-as`; `server::guard` takes it from the nodes' own calls only), so what the change
   reads is checked against the user's grants, as on the leader. `harness.py guarded`: "a change a
   follower forwards runs as its user…".

375. **Where the nodes share an admin token and nothing else, it is the master key, and the nodes' key
   opens nothing there** (`ext::master`, `admin_key`, `previous`; `users::who`, `server::cluster_call`):
   with no `PONDRA_SECRET_KEY` or key service, the lake's own keys and its secrets are sealed by a key
   PBKDF2 makes from the admin token (100,000 rounds, once a process), so nothing in the bucket signs
   anyone in. A `pn_` key counts only on a node without an admin token (with one, nodes call each other
   with it). The keys before a change still open (`PONDRA_SECRET_KEY_PREVIOUS`, the admin token when a
   lake moved to `PONDRA_SECRET_KEY`, `PONDRA_ADMIN_TOKEN_PREVIOUS`, a machine's key only if its file is
   there: never made for it), and the leader rewraps with the key in use. A lake whose users sign in
   while its keys are in the clear says so at its leader's start and on every `CREATE USER … PASSWORD`,
   `ALTER USER … PASSWORD` and `CREATE TOKEN`. `harness.py sealed`: "with only an admin token, a new
   lake's own keys are sealed from its first write…", "…the nodes' key read from the bucket opens
   nothing (401)…".

376. **A node that listens beyond this machine is never open** (`Auth::network`, `App::open`,
   `users::first_user`): its `--addr`, `--pg`, `--kafka` or `--flight` on anything but 127.0.0.1,
   localhost or [::1] means every request signs in, tokens or not. With no token, its leader makes the
   lake's first user, `pondra`, a superuser, before it serves, and prints its token once (only the hash
   is kept); a failure stops the node. A follower of a lake with no user yet answers no one. `pondra
   token --dir` makes a token here and sends only its hash, through the bucket (whoever can write the
   bucket owns the lake: invariant 18), making `pondra` first on a lake with no user. `serve --lakes`
   on the network with no token refuses to start. Users that can't be read are taken for ones who sign
   in (`users::any`): a node from before a new kind of grant took the lake for open. `harness.py
   first`: "a node on the network with no token makes user pondra…", "a follower on the network, of a
   lake with no user yet…".

377. **A grant on another database needs format 4** (`users::ACROSS`, `On::Database`): a node from
   0.33 can't read a user holding one, so it waits until every node knows format 4. A new kind of grant
   is stored as one an older node reads (a sequence's as `On::Table`), or waits for its format.
   `upgrade_check.py format`: "…a grant on another database, to 4; and Pondra 0.33.0 then refuses it by
   name". And `terms::alive` asks for `cluster/left` too: a leader's last mark, in flight as it stepped
   down, can land after `release` deleted it (`environments_check.py --s3`'s teardown).

378. **A node a program started answers only that program** (`Auth::owned`, `App::open`,
   `server::guard`). With `PONDRA_OWNER_KEY` (16 characters or more; the shell, `local()` and the project
   commands make one), a request without the program's key (`x-pondra-owner`), a token or a user's
   sign-in gets 401, "this node answers only the program that started it…". While no admin token is set,
   the key is also the `admin` user's password at the doors that take one. `pondra sql` with no token
   sends the lake's own key for its nodes. A lake folder such a node finds empty is made 0700.
   `harness.py owned`: "a request without the program's key: 401…", "its Postgres port takes the
   program's key as admin's password…", "the folder it made is its user's alone (0700)".
379. **A lake served with tokens remembers it** (`users::mark_signed`, `signed`; `App::open`;
   `cli.rs`'s first user). A leader with any token writes `z/signed` once, and nothing clears it
   (`pondra token` is the way back in). A node with no token on such a lake is never open: an unsigned
   request gets 401, "this lake has been served with tokens…". It makes no first user either, on the
   network or not, so an accidental node never writes to a production lake. A key that can't be read
   counts as signed. `/stats` says `signed`. `harness.py signed`: "a node started without the tokens
   its lake was served with answers no one unsigned…", "…on the network with no token: still no one
   unsigned, and it makes no user".
380. **A password crosses only TLS from another machine** (`net::Listening::may_send_password`,
   `Peer::may_send_password`; `server::guard`, `login`; `dbserver::plain`). Under `PONDRA_TLS=optional`,
   a plain connection from another machine may carry a token, never a password. HTTP Basic and
   `POST /login` there get 403 naming https, at a node and at `pondra serve --lakes`, whose databases'
   nodes see only this machine. Kafka's SASL/PLAIN and Flight's Basic handshake take the same hook.
   Postgres's SCRAM never sends the password. The rule's cases are `tls::tests`, since one machine
   can't make a connection from another.
381. **Failed sign-ins are counted per address and user name** (`auth::Guesses`, `guessing`,
   `guessed`; `Peer::client`). Past ten failures in a sliding minute, that pair is refused (429 with
   `Retry-After` at HTTP), the right password too, until its minute has fewer. Each refusal
   costs its 400 ms, as a wrong guess does. At most 10,000 pairs are held. Bearer tokens aren't
   counted. The Postgres, Flight and Kafka doors take the same two hooks. Behind `pondra serve --lakes` the address is the client's, which the server names in
   `x-pondra-client` with its key (`tls::lakes_key`, which only its process holds: its databases' nodes are in it). A
   node takes that header only from this machine and with that key, so no other process here can name an address, and
   the server replaces what a client sent. Without it, ten wrong passwords from anyone locked the user out for everyone. The same
   address decides what a page on this machine is (`Peer::from_here`: saving the console's settings, choosing a node's
   Python), so behind the server a page from another machine can't do either (S28). From an address of
   `PONDRA_TRUSTED_PROXIES` (your own load balancer), the client is the last address in `X-Forwarded-For`
   that isn't one of them; anyone else's `X-Forwarded-For` is never read, and a host name there stops the
   node at start.
   `harness.py guesses`: "the eleventh is 429…", "another user from the same address still signs
   in", "a process here naming another address (x-pondra-client) is still counted by its own", "…while
   from another address cy signs in: the server names each client's address…", "…a page from another address doesn't, nor
   chooses the Python (S28)", "behind a trusted proxy: ten wrong passwords from one client lock al out for that
   client…", "…and what a client writes before its proxy's entry isn't taken".
382. **A user is shown what it may use, at every listing** (`ddl::listed`, `auth::shows_code`). A user
   granted some tables is listed only the tables and views it may SELECT, and that filter lives in
   `ddl::listed` alone, so `GET /objects`, `pondra.tables`, `SHOW VIEWS`, `pondra.objects` and
   `pondra.parts` agree. A routine's code and a task's statement are shown only to a token, a superuser,
   an open node, or a user with APPLY or CLONE ON DATABASE, who holds them anyway: `GET /routines`,
   `pondra.routines.body`, `pondra.tasks.statement`, `pondra.objects`, `information_schema.routines`,
   `pg_proc.prosrc` and `SHOW CREATE` follow `shows_code`, and `GET /export` (every routine's code, task
   and grant) asks it. Anyone else sees a routine's name, parameters and result, enough to call it; a CALL
   still runs as its caller (invariant 84), and its errors quote no code: a stored procedure runs for such a
   caller inside `script::unshown` (a statement by its number, a condition as `…`), and a Python routine's
   `  line 3: <the line>` is cut to `  line 3` (`codes::unquoted`; `codes::of` reads every error without those lines) in `python::ask` and in `ext::said`, where
   every door words an error (a function's batches may run where no caller is known). A user granted some tables saw every table's name and every
   routine's code before. `harness.py users`: "a user is shown only the tables it may read (GET /objects)
   and no routine's code…", "S27, beyond the listings…" (both fail on the build before),
   "…a user granted APPLY on this database (it deploys them) is shown routines' code and the export", "…nor in a
   failed call's error…".
   Postgres's catalog (`pg_catalog::lakes`: `pg_class`, `pg_attribute`, `information_schema`, on the
   port and over `?catalog=postgres`) keeps the same rule, columns granted one by one included
   (`harness.py sqla`: "a user granted one table and one column of another…").

383. **On Linux a node gives memory back** (`main.rs` for the program, `capi/src/lib.rs` for the library that
   the packages' `pondra` and `connect()` run: jemalloc with its background threads, dlopen's thread-locals;
   `build.yml` builds arm64 for 64 KB pages). Under a steady stream of small commits mimalloc kept
   the pages each thread freed: at 240 commits a second a node grew about 50 MB a minute while what
   it held levelled off. jemalloc's threads give back what has been free for ten seconds. macOS and
   Windows keep mimalloc. jemalloc keeps its pages off transparent huge pages (`thp:never`, built into it by
   `.cargo/config.toml`'s `JEMALLOC_SYS_WITH_MALLOC_CONF`, so neither exports a `malloc_conf` that another jemalloc
   in a host's process could read: `inprocess_check.py`'s "what it defines"): where the system makes every page
   huge (THP `always`, GitHub's runners), the kernel joined each 2 MB range jemalloc had given back all but a page
   of into a huge page again, and a node held 120–250 MB more than jemalloc counted over five hours
   (`reviews/soak-heap-33e136c.md`). An allocator
   change shows TPC-H, TPC-DS and `harness.py memory` before and after. `harness.py memory`: "its own memory
   levels off…" fails on mimalloc, and "jemalloc keeps its pages off huge pages" without `thp:never`.

384. **A leader killed and started again takes the next term; only its own restart takes its term back**
   (`cluster::coming_back`): a node whose address leads the latest term takes it back only when the
   term's lock file here is still held or says `restarting` (invariant 370's file: an exec, Windows'
   new process, the supervisor's restart). Killed and started again by its service, or in a new
   container (no file here), it claims the next term as it starts. Taken back, its followers' lease ran
   out while it opened the lake on a bucket, one of them claimed the next term, and both opened the
   lake as leader in turn, the first fenced (writes waited 12–15 s on simulated R2, 21 s on R2).
   `resilience_check.py restart`: "kill 1: …and no node opened the lake as leader only to be fenced".

395. **RETURNING answers the rows the write worked out, never rows read back** (`returning.rs`: `wrote`
   from `write::run_listed`, `txn::autocommit_as`, `insert_as` and `txn::statement`). A change the
   leader would work out (`write::changes`) runs as a transaction of its own (`txn::alone`) in the
   caller's session, so its rows are worked out where they are answered and land in one commit. Its
   job names that commit (`Commit.job`), never the transaction's id, which owns its locks. Everything
   that refuses is checked before the write: the table, the items (42703), and SELECT on the table
   (42501). A job sent again is refused 55000, never answered with no rows. `harness.py returning`:
   "a job's INSERT … RETURNING into a UNIQUE table and a keyed one, sent again: refused 55000, not
   23505" (55P03 with the job as the transaction's id), "a user granted INSERT but not SELECT…".

396. **A uuid column holds one spelling, and every door checks it** (`types.rs`,
   `TableMeta::sql_types`): lower case with hyphens, so it compares, sorts and joins as text;
   `defaults::check` refuses anything else (22P02). SQL reads the other spellings Postgres takes as it
   does, found by their place in the statement, never by their text (`pg_types::rewrite`: a cast, a
   string compared with a uuid or written into one), and so do key lookups (`serve::point`) and the
   Postgres port's COPY (`types::spelled`). A column becomes a uuid only when made (42804 after): its
   rows were never checked. The Postgres port sends a column it traces to a uuid as Postgres's `uuid`
   (`pg_types::typed`, oid 2950), and Describe and the answer agree. `harness.py uuids`: "SQL reads
   upper case, braces and no hyphens as Postgres does…" (a key lookup found nothing before
   `serve::point` read its key so), "what isn't a uuid … is refused 22P02 by every write door…".

399. **The Postgres port names an answer's columns as Postgres 16 does, and never names one wrongly**
   (`pg_names.rs`, `pg_types::columns`, `pg_names::shown`). The names come from the statement as
   written: its SELECT list (the leftmost of a set operation) or RETURNING, by Postgres's
   `FigureColname` (`count(*)` is `count`, `1` is `?column?`, a cast takes its type's name). They go
   into each field's metadata (`pg_name`), so rows, plans and the other doors keep DataFusion's names.
   Where a name's place can't be known (two runs of `*`, a count that doesn't fit), the answer keeps
   DataFusion's names. A Describe names its columns as running the statement does. `harness.py
   colnames`: Postgres 16's names over psycopg three ways (extended, prepared, simple), the rows as HTTP
   answers them.

400. **Every door remembers an answer from one cache** (`App::remembers`, `App::remembered`,
   `statement::query`): the Postgres port asks phase 5 with `Takes::KeptRows`, so its answer is kept as
   HTTP's Arrow answer and either door's is the other's. The same statement as bound, at the same versions
   of what it reads (`KeptBy`: its tables' (`Catalog::seen`), or else the catalog's), gets the same answer,
   and identical statements asking at once share one run. Never inside a transaction, never for what may
   answer otherwise (`remembers`' list), never under MAX_ROWS; a user granted some tables has its answers
   kept under its grants' key (`Scope::key`). An answer over 1 MB is its caller's alone. `harness.py
   remembered`: one run for five asks from two connections, one run for HTTP's Arrow and the port, a commit
   to another table (no run), a transaction's own write, now() and temporary tables, a setting, parameters
   in text and binary, a user's grants.
401. **An INSERT's literal rows are DataFusion's, without its planner** (`literals.rs`, from `write::rows_of`):
   a `VALUES` of literals, casts of them and the statement's time functions is built as the planner would
   build it (its own `sql_to_expr` and `simplify`, one start time a statement, the session's
   `optimize::config`, `optimize::seconds`, `values_typed`'s casts, a cast to an integer rounded as
   `casts::Rounds` rounds it), and anything else (another call, arithmetic, a placeholder, a cast that
   fails, two types in a column, a session's own settings) is planned. Only how the batch is made changes,
   never where it goes. `cargo test --lib literals` compares both paths value by value.

402. **A JSON or JSONB column holds the text as written, and every write door checks it** (22P02). The
   Postgres port types it 114 or 3802. Postgres's JSON operators and functions answer as Postgres 16 does,
   refusals by SQLSTATE; they are planned ahead of datafusion-functions-json's, and only for text
   (`pg_json.rs`, `pg_json_make.rs`, `pg_json_edit.rs`, `pg_json_sets.rs`). `harness.py jsons`,
   `jsonedits`, `jsonfns`.

403. **A lateral over a function's rows is one unnest pass** (`lateral.rs`): `FROM t, f(t.x)`, `CROSS JOIN
   LATERAL`, `LEFT JOIN LATERAL … ON true` padded with NULL. Any other lateral stays DataFusion's. A
   function's rows over an outer query's column are refused by name, never left to the physical planner.
   `harness.py lateral`.

405. **A temporary secret only an admin or the node's owner made reaches past the public internet**
   (`net::Connector`, `ext::temporary`, `For::Public`): anyone else's is refused `PROVIDER credential_chain`
   (the node's own credentials) and `TYPE kafka` when made. Its stores ask only public addresses: one
   written in the URL or as an endpoint is checked at build and at each statement (`net::check`), a
   name as it resolves (`Names`: refused if any address isn't public), every redirect, and never
   through a proxy, which would resolve the names itself (`net::guarded`, the `Public` policy's, which
   the store's `Connector` is made with). A REST catalog or its token server that such a secret names
   is reached with that policy too (`ext::reach_service`). A session holding one runs its queries on
   its node (`temp::holds_secrets` in `App::here_only`): a spread query's shares have no session and
   would register stores without it. `harness.py reached`, `cargo test --lib net::`.

406. **A scope covers a URL whole or followed by `/`, `?` or `#`** (`ext::within`, wherever a secret's
   scope is matched): `http://127.0.0.1:979` isn't port 9790, `s3://data` isn't `s3://data-other`.
   `harness.py reached`, `cargo test --lib ext::`.

407. **What a Kafka door reads is bounded before it is held** (`kafka::decompress`, `MOST`): a produce
   request's batches 256 MB decompressed in all, a fetched batch 256 MB, a batch's records as many as
   its bytes can hold, and a request before sign-in 1 MB. `cargo test --lib kafka::`.

408. **A load asks the grants of what it does** (`auth::check_load`, `check_changes`): every row door
   (`/append`, Flight's DoPut, Kafka's produce, Postgres's `COPY`) asks INSERT, UPDATE too for a keyed
   table's rows (they replace a held key's, as Postgres asks UPDATE for `ON CONFLICT DO UPDATE`), and
   DELETE for rows marked `_deleted` (a tombstone, a Debezium delete). Another engine's commit through
   the Iceberg catalog asks DELETE when it takes files out or adds deletes, and UPDATE when it upserts
   into a keyed table (`iceberg::prepare`). A token's role and the node's own work ask nothing more.
   `harness.py guarded`: "S11: …" (both fail without it).

409. **A provider's token is checked where it arrives, against the provider alone** (`sso.rs`: `checked`,
   `key_for`, `fetch`). It is a JWT of 16 KB at most, signed RS256, RS384, RS512, PS256, ES256 or ES384:
   `none`, HMAC and a `crit` header are refused, since a public key taken for an HMAC secret is the
   classic forgery. `iss` is exactly a provider's ISSUER; `aud` is its CLIENT_ID or one of its AUDIENCE;
   `exp` and `nbf` hold within 60 s. The key is the `kid` from the JWKS that the issuer's own discovery
   names (its `issuer` the provider's), fetched over https (http only to this machine), 1 MB and 10 s at
   most. It is fetched again for an unknown `kid` at most once a minute an issuer, so random `kid`s can't
   make a node hammer the provider, and once an hour old, in the background; a provider that is down
   keeps the keys it had. Nothing is written and the leader isn't asked. Several providers of one issuer
   are tried in name order, and the first whose checks pass and that signs the token's user in is taken
   (`sso::check`), so a listed provider never hides a `USERS 'any'` one. `harness.py sso`: "refused over
   HTTP with 401, the body saying why…", "20 tokens whose kids the keys lack…", "…the node having asked
   for its keys once in all", "two providers of one issuer…".

410. **A token signs in only whom its provider vouches for, through the two doors every door uses**
   (`users::who`, `users::sign_in`, `users::claimed`, `principal_with`). The user is the user claim's
   value, in lower case; with `email`, `email_verified: false` is refused. `USERS 'listed'` signs in only
   a user made here; `'any'` signs in anyone, with `public`'s grants and each claimed name that is a role
   here (never a user who signs in, 64 at most). A token naming `admin`, `writer` or `reader` is refused,
   and one sent as a password must name the user signing in. A user's name may be an address, written in
   lower case. Postgres asks for cleartext only a user with no password, and a name no user has only where
   a password may cross and a provider takes `USERS 'any'`; a password shaped like a JWT is refused when
   it is set, since it would be taken for a token. Kafka takes OAUTHBEARER; MCP's 401 names
   `/.well-known/oauth-protected-resource` (RFC 9728). A provider made or dropped applies at once on the
   node that ran it, and within a second elsewhere, as a grant does. `harness.py sso`: "Basic as ana with
   eve's token is refused…", "USERS 'any': cy@acme.com…", "…naming nosuchrole or boss (a login user)…".

411. **A browser's sign-in is finished by a node, and each value the lake signs is of one kind** (`sso_flow.rs`,
   `users::sign_for`, ADR-074 §5). The flow rides in a cookie the lake's key signs (`pondra_sso`: the database's
   `/sso/`, HttpOnly, SameSite=Lax, ten minutes), so any node finishes a flow another started and none keeps one.
   Its redirect address is the one the browser reached (`Peer::origin`: `Host`, HTTP/2's authority, a trusted
   proxy's or `serve --lakes`'s word), and its ID token is checked as every token is (invariant 409), with the
   flow's state and nonce and PKCE's verifier. A sign-in ends at a path of the node's or at the command line's
   loopback address with a challenge, nowhere else. The page takes the session in its fragment only with the nonce
   its tab kept when it started (`sso.js`, loaded only for that), so a link can't sign it in as someone else. The command line's code
   goes there only once the person continues on the node's page, and redeems within a minute only with its
   verifier. A flow, a code, a share link and a branch's key are signed under labels of their own, sessions bare
   (`sign_for`, `signed_for`), so none passes for another. The provider's discovery document is kept with its keys
   (`sso::discovery`), so starting sign-ins asks it nothing. `harness.py sso_flow`: "…never pass for one another…",
   "…goes only through a page that asks first…", "20 sign-ins started in a row ask the provider for nothing…",
   "a node serving TLS itself: the start over HTTP/2…"; `console_check.py sso`: "a link carrying a session…".

412. **A lake with an identity provider is never open, and has one only at format 5** (`sso::create`,
   `users::any`). Making one writes `z/signed` in its commit (invariant 379), `users::any` counts
   providers (a list that can't be read counts as signed), and it needs every live node to know format
   5, so a 0.33 node never takes such a lake for open. `upgrade_check.py format`: "…an identity
   provider, to 5; and Pondra 0.33.0 then refuses it by name".

413. **psql 18 signs in through the provider, and a connection is asked one way** (`pg.rs`'s
   `ask_oauth` and `oauth_step`, `users::oauth_for`, ADR-074 §4a). With `POSTGRES 'oauth'`, the Postgres
   port asks a user with no password for `OAUTHBEARER` (RFC 7628), then `SCRAM-SHA-256` only so that an
   older client, which takes it, is refused naming the way out (psql 18 with the issuer, or `POSTGRES
   'password'`): such a user has no password, so SCRAM never signs it in. It is asked so through the first
   provider by name that says so, and a name no user has is asked the same way (through a `USERS 'any'`
   provider first), so what the port offers never says whether a user of that name is here.
   - With no token, the client is told the provider's discovery document and scopes, then refused 28000.
   - A token is checked as every token is (invariants 409, 410), and the next message is
     `AuthenticationOk`, never a `SASLFinal` (libpq refuses one).
   - A refusal says why.

   A user with a password is asked for SCRAM. A user with tokens of its own (`CREATE TOKEN … FOR USER`), a
   service's, is asked for one as a password even with `'oauth'` (libpq 18's OAuth can't carry a `pt_` token).
   Without `'oauth'`, a user with no password is asked for the token as a password, as before. libpq 18 takes the first mechanism it knows, in the server's
   order, and doesn't fall back: SCRAM first would be SCRAM for psql 18 too, and a password offered
   beside SASL can't be. `harness.py sso_pg` (a hand-written client, psycopg2's libpq 17, and psql 18
   when there is one); `harness.py keycloak` (psql 18's device flow, approved at Keycloak).

414. **A window counts what it holds** (`held.rs`): every `WindowAggExec` and `BoundedWindowAggExec` is planned
   between a `HeldInExec`, which counts each batch going in against the query memory (its rows' own slices, the
   strings their views point to, and the window's own columns), and a `HeldOutExec`, which lets go of each batch as
   its rows come out (a window gives one row per row, in order), so a window holding more than memory refuses
   (53200) instead of growing the node until the OS kills it, and one that streams holds only what it holds.
   What DataFusion keeps inside a window beyond its rows not yet out (a frame's rows behind those given out,
   `WindowAggExec`'s final concatenation) is still uncounted; a streaming window's strings are plain (invariant 423).
   `harness.py scale`: "…one no rewrite takes refuses (53200) and the node answers after…" (answered by growing past
   its pool without it; killed under a 2 GB cap at SF10). A window over whole partitions is answered instead
   (invariant 422).
415. **A number with an exponent is a whole decimal, and what a query is said to give is what it gives**
   (`optimize::WholeLiterals`, `query::run_schema`). DataFusion types `1e15` as a decimal of negative scale:
   Arrow's cast to a float divides by `10^scale` (`CAST(1e15 AS DOUBLE)` was `9.999999999999999e14`) and
   Parquet has no negative scale (a table made from one couldn't be written). The first analyzer rule makes
   it the same number at scale 0 (Decimal256 past 38 digits, a float past 76). Anything that defines columns
   from a query (`CREATE TABLE … AS`, `POST /insert`, a view's or a task's table, `COPY … TO` Delta or
   Iceberg) or describes them before it runs (Flight's info, a Postgres Describe, the Postgres catalog's
   views, an empty answer) takes the analyzed schema through `run_schema`, never the planner's
   `df.schema()`: the analyzer's rules change types the rows then have. `harness.py found`: "a number with
   an exponent is a whole decimal…" and the bulk door, task, Delta and topic-view checks; `flight`: "the
   FlightInfo schema of SELECT 1e15 AS x is decimal(16, 0)". An expression planned with no analyzer of its own goes
   through the same helper (`optimize::whole_literals`: a DEFAULT, a CHECK, a Python table function's arguments, a
   bucket's expression), and so do the paths that fold a literal without planning it (`literals::fold`, the fast
   INSERT path; `vars::folded`, `DECLARE`, runs the analyzer); a VALUES list is typed again once its literals change
   (`optimize::settled`). `harness.py found`: "INSERT … VALUES (1e15) and INSERT … SELECT 1e15 store the same…",
   "DECLARE $x = 1e15…", "…a keyed table's DOUBLE to 1e15…", "a column DEFAULT 1e15…".
416. **A sort of strings hands up only its own rows' strings** (`held::LeanExec`, `LeanSorts`): a sort that keeps
   all its rows and has a `Utf8View` or `BinaryView` column passes its output through `answer::compact`
   (invariant 202). Its `take` and its merge's `interleave` copy views but keep the buffers they point into, so a
   batch it hands up points into the current batch of every run it merges, and the `SortPreservingMergeExec`
   above counts those buffers whole: a 10M-row sort of md5 strings on 4 partitions counted 66 MB for about 2 MB of
   rows and a 256 MB query memory refused it, one run in three. A top-N keeps a few rows and is left alone.
   `harness.py scale`: "a sort of 10M strings under a 256 MB query memory answers every time…".
417. **A node stops the query that grew it past its memory line, not the node** (`oom.rs`, `panics::work`): some
   operators grow without asking the query memory pool (`array_agg`, `median`, `string_agg` over huge groups), so the
   pool can't refuse them and the OS killed the node. A watch reads the process's resident memory (again before 8 GB/s
   of growth could pass the line, and under the trim line before it could pass that but no sooner than half the time to
   the line: every 5 ms near the line, 20 ms while a stop settles, every second at most) and past `PONDRA_MEMORY_MAX_GB` (85% of the
   machine's or container's memory; 0 is off, and a host's process has none) stops the client query (`/sql`, `/mcp`,
   pages, every Postgres statement) that grew it. Of those that have run 200 ms and started a tenth of the line lower,
   that is the one whose polls allocated the most, less what they freed, if that is a tenth of the line or more; else
   the oldest. `oom::Meter` reads jemalloc's own thread counters around each poll, and DataFusion's spawned tasks are
   metered too (its join-set tracer, `oom::start`), so nothing is counted per allocation. Its future is dropped, it
   answers 53200, and its transaction fails as after an error. A stop holds the watch 10 s while the node stays past its line, and at each look then the freed pages go back to the system at once; under the line nothing holds (held 10 s whatever came next, the next heavy query was killed: `logs/round36/bigger-than-memory/` `watch.py`). A group's `string_agg` tells the pool what its string holds and is refused by name past an eighth of a partition's share (`string_agg.rs`). The cluster's own
   calls, bulk writes and live queries are never stopped. A pool wrapper that looked only when asked found 1.8–1.9 GB
   already resident (parked). `harness.py scale`: "a query the pool doesn't see grow (array_agg over 30M rows) is
   stopped at the node's memory line (53200)…" (a 1 GB line: peak 1,072 MB; 2.1 GB without; looking every second
   below half the line and stopping only after a second, CI's runner reached 1.75 GB), and "the memory watch stops the
   request that grew the node, not an older cheap one beside it…" (the cheap one was stopped by age). The same one watch gives the
   hot columns back first, past 85% of the line, or 320 MB under a small one and never under 70% (`oom::trim_line`; of
   85% of the machine's memory where there is no line), and the cache loads only while the node is under that (`Hot::room_for`), since a column can be
   decoded again and a query can't. After a trim it has jemalloc give its free pages back (`oom::purge`) and reads
   resident memory again, never crediting what was freed: a query growing meanwhile takes those very pages, and with a
   credit the node passed its line by what the cache gave back. A request takes the watch's last reading as it starts
   (`oom::seen`), never reads the process itself. `harness.py hot`: "under a memory line below three fifths of RAM, the
   hot columns are let go before a query is stopped", and "a query that needs more than the line is stopped near it,
   even while the hot columns give memory back…" (with the credit: 128 MB held, a peak of 1,198 MB of a 1 GB line).
418. **A table read cold tells the planner its columns' distinct values, as one read hot does** (`hot::told`): the
   cold branch of `HotFiles::scan` gives its Parquet scan's statistics, and each file group's, the catalog's distinct
   counts (`Known`, from the table's sketch and ranges), where the footers have none. DataFusion bounds a GROUP BY's
   rows by its keys' distinct counts, so without them a GROUP BY of a 3-value column over a table past the hot
   budget was sized at every row, and a join built the big side (SF10's `GROUP BY l_returnflag` at 60M rows, its join
   refused for memory). Rows, bytes, ranges and null counts stay the footers'. `harness.py hot`: "a table read cold
   sizes a GROUP BY by its column's distinct values (3 groups), and a join builds those".

419. **A node spills to a disk with room, as much as it has room for, and says so by name past it** (`store::spill_disk`,
   `scratch::spill_base`, `scratch::Folder`, `spill::dir`). A query's spills (DataFusion's) and a shuffle's go under
   `PONDRA_SPILL_DIR`, else `PONDRA_CACHE_DIR`, else the temporary folder unless it is held in memory (tmpfs: /tmp on
   Fedora and Arch, where a spill frees nothing), then the user's cache folder. A query's go in a folder of the
   process's own (`pondra-spill-{uid}/{pid}-…`, the user's folder 0700, its lock file held; a shuffle's in its
   `shuffle/`), and the folders of processes that ended are swept when the next process makes its own: a node killed
   mid-spill left them for good. One helper makes every folder that is this user's alone (`scratch::own_dir`: the
   spill folders, and in the temporary folder the term locks of invariant 370 and Python's packages); a shuffle used
   to share one folder a machine, open to other users and swept by age while its job ran. A node may spill
   `PONDRA_SPILL_GB`, by default the disk's free space when the lake opens less what a lake keeps for itself
   (`store::lake_keeps`, invariant 220), not DataFusion's 100 GB; past it a query is refused with 53100, worded to
   raise `PONDRA_SPILL_GB` (`codes::words`), never DataFusion's `datafusion.runtime.*` (refused: invariant 188), and
   the frugal retry doesn't run it again (`query::exhausted` leaves 53100 out: a frugal run spills to the same cap).
   The cap is looked at again as queries start, every 500 ms at most (`store::spill_room`), so a node started on a
   full disk spills once room is freed. A shuffle's piece asks for its room before it is written (`store::spill_fits`;
   under the setting, shuffles and spills together), and a step refused for room (any 53) is not run again on that
   node: the query runs on the coordinator. `shuffle_spill.py --cap-gb`: "the shuffle's pieces on disk stayed within
   the setting while it ran" (fails on the build before). `0`: nothing spills. Spills are written uncompressed: on this 4-core VM zstd
   cut a 10M-string sort's spill 2.5× but took 10–24% longer, lz4 5–9%. `harness.py scale`: "a query spills to
   PONDRA_SPILL_DIR, cleans up after, and past PONDRA_SPILL_GB is refused by name (53100)" (a folder not made yet);
   `memory::tests::sweep_removes_a_folder_whose_process_ended_and_keeps_the_rest`, `own_dir_is_this_users_alone…`,
   `spill::tests`.

420. **A `CREATE TABLE … AS SELECT` that fails leaves no table** (`write::run_listed`, `Undo`; `create_as`, which `pondra sql` takes through the inbox too). Its table
   is made first (`Stmt::Define`), so an INSERT of its rows that fails, for any reason, drops it, purged, before the
   statement answers, and the answer stays the statement's own error. A request stopped before the INSERT answers
   (the memory watch drops its future: invariant 417) drops it from `Undo`'s `drop`, as its caller. Left there, the
   user's next try of the fixed statement was refused 42P07. It drops only its own table (`write::drop_made`: the
   name's `made_by` is its job), never one another statement made under the name meanwhile. `harness.py objects`: "a
   CREATE TABLE … AS SELECT that fails leaves no table…" (the old build kept it after a cast's 22P02 and after the
   watch's stop), "two CREATE TABLE of one name at once, on two nodes…".
421. **A big answer goes from its plan as the plan makes it, and a cut one never looks whole** (`query::collect_or_send`,
   `send_rest`, `PIECES`; `server::sql`, `pieces`). The query an HTTP request sends (`run_query`'s `top`: the one that
   took the request's turn), in a format that streams and not `EXPLAIN`ed, is armed (`query::arm`); once its batches
   pass `PONDRA_STREAM_MB` it writes the first piece, hands the body to the door, and pulls the rest of the plan into
   it two pieces ahead of the client, each batch counted only while it is written. The handler then runs the rest of
   the request on the queries' runtime with its principal and apply flag (`auth::carried`). A body ends only after its
   last piece was written (`Handed::ended`): a plan that fails, or a client gone, cuts it, and the client sees an
   error, never a short answer. An answer half sent is never run again (`frugally`, `App::query`'s retry), never
   remembered, and the requests that waited for it run on their own. The turn and the quota are held while the client
   reads, a client that takes no piece for a minute ends it (57014), and its time in `pondra.history` includes
   the reading. `harness.py answers_big`: 12M rows as CSV past a 0.25 GB node's memory for queries at a peak of 171 MB
   (the build before refused it, 53200), a cut answer fails its read, an identical query while another is half read
   answers at once.
422. **A window over whole partitions that ran out of memory is answered as a GROUP BY joined back to its rows, and
   only then** (`frugal::WholePartition`, `query::frugal`). A window's held rows refuse with "Resources exhausted"
   (`held.rs`), which starts the frugal retry (`query::frugally`: a copy of the first try's session, its catalogs
   shared, so it reads the same snapshot); its session carries `pondra_frugal.on` (`frugal::mark`), and only
   there does the rule turn a window whose every expression is `count`, `sum`, `avg`, `min`, `max`, `bool_and` or
   `bool_or` over one partition, with no order, FILTER or DISTINCT and the whole partition as its frame, into each
   partition's aggregates grouped by its keys and joined back on them (NULL equal to NULL), its rows on the side a
   sort-merge join streams; with no keys, one row cross-joined. The rewrite reads its input twice, so it is refused
   when anything below it gives other rows when read again (a LIMIT, a fetch, DISTINCT ON, a volatile or correlated
   expression: `differs_by_reading`), and when its fields would differ; a rewrite that can't be built leaves the
   query to refuse as before. A query that fits plans exactly as before (TPC-H SF1: the same answers, B/A wall
   0.99). `harness.py scale`: `count(*) OVER ()` and `avg(id) OVER (PARTITION BY id % 3)` over 3M rows on a 0.05 GB
   node answer, at a peak of 285 MB (refused before, 53200).

423. **A streaming window holds plain strings, and a merge of spilled runs leaves room beside it** (`held::Windows`,
   `plain_below`, `views_back`; `store::spill_disk`). A `BoundedWindowAggExec` concatenates a partition's batches, and
   concatenated views keep every batch's buffers, so below it each view column no partition key or window function
   reads is cast plain, and cast back above `HeldOutExec` (a key stays a view: the window finds its partitions by its
   ordering, which a cast hides). Its reservation is spillable, though it never spills, so `FairSpillPool` gives it a
   share of its own beside the sorts feeding it (an unspillable grow is refused once their shares are full). The sorts
   feeding a window run on a spill disk of their own (`store::window_sorts`, from `HeldInExec`), whose merges take at
   most as many spilled runs as half a partition's share holds at about 4 MB a run (`merge_fan_in`: `memory_limit /
   partitions / 8 MB`, 4 to 64): a sort's merge reserves memory no one may take back, and with as many runs as the pool
   held the window above it was refused (at 256 MB the check below passes at 16 and is refused at 32). Every other merge
   takes up to 512 open files over the partitions (`merge_files`, 4 to 64), bounded first by memory (a GROUP BY's merge
   reserves from its own fair share): fewer runs at once means more passes, each writing the rows again, and at 5 runs
   under a 2 GB cap (#150) spilling GROUP BYs and joins ran 40-90% slower (B50, 10-31). `PONDRA_SPILL_FAN_IN` sets both
   (0: DataFusion's own, no limit). `harness.py scale`: "a rank() over one partition of 9M long strings streams…" (stopped by the 1 GB
   watch before) and "a rank() over 3 partitions of 6M long strings…" (a 501 MB peak; refused before, 53200).
424. **A GROUP BY over medians that ran out of memory is answered from a sort's middle rows, and only then**
   (`frugal::MiddleRows`, retry-only as invariant 422's rule). DataFusion's median holds every value of its group and
   can't spill; on the frugal retry each `median(x)` with no DISTINCT, FILTER, ORDER BY or null handling (none over
   the rule's own `__pondra_middle` column) is worked out apart: its non-NULL values numbered once over all the rows
   in key then value order, NULLs first (one `row_number`, a sort that spills, then a window that streams; a window per
   group held each group's rows), each group's first number found by a running sum of the groups' counts, and the one
   or two in the middle kept by a `FILTER` on the median itself (a filter above the join was pushed into it, and held
   a group's rows). The other aggregates are one GROUP BY, the medians are joined to it on the keys (NULL equal to
   NULL; a group whose values are all NULL gets NULL), and ROLLUP, CUBE, GROUPING SETS, or input that reads otherwise
   again (`differs_by_reading`) are left as they were. The numbering runs through one sorted stream: slow next to
   the plan it replaces, which couldn't answer. A query that fits plans as before (TPC-H SF1: the same answers, B/A
   wall 0.98). `harness.py scale`: "a median of 12M values in 3 groups past the memory limit answers…" (3.9 s on a
   0.05 GB node; refused before, 53200); `frugal::tests::medians_…`.
425. **`CREATE OR REPLACE TABLE` keeps the old table until the new one takes its place, in one commit** (`replace::replacing`,
   `replace::replace`). The new table is made and filled under a staged name of its job (`sys::staged`: `t$new-…`, hidden,
   never published), so its query may read the old `t`, and a statement that fails or stops leaves `t` as it was; the
   leader then sets the old table's entries aside as a drop sets them (UNDROP brings it back) and moves the staged ones
   under `t`, every entry at the largest `tiered` mark (as a swap, invariant 281), with `t`'s appends held meanwhile
   (283). A table a materialized view or a task follows is refused before any query runs; a stored view reads the new
   `t`. A retry of a replace that went through answers duplicate; a staged table a node left behind goes after
   `PONDRA_STAGED_SECS`, in `tier::expire`'s own scan. A node or `pondra sql` take the same steps (`write::create_as`).
   Before, the old table was dropped first: a failed statement lost it, and `… AS SELECT … FROM t` read nothing.
   `harness.py objects`: "CREATE OR REPLACE TABLE t AS SELECT … FROM t reads the old t", "a CREATE OR REPLACE TABLE
   that fails leaves the old table as it was…", "…sent again with its job answers duplicate…"; `history_check.py`: "a
   follower reading t while the leader replaces it 20 times…: never 'no table t'".
426. **A segment the catalog lists has its rows, so a reader that misses them waits** (`Catalog::inline`): a segment
   and its inline rows (`d/`) are written in one commit and expired in one, but a follower's view can hold less than
   its commit number for a moment while a new writer opens the lake, after its mirror let its streamed copy go. A
   reader then reads again (20 ms, doubling to 500 ms, 10 s in all), its marks moved on between tries; a writer's miss,
   or one past the wait, is still an error. A failover's reader once got "500: missing inline segment 19178".
   `cargo test --lib store::tests::a_listed_segment_waits_for_its_inline_rows` (fails at its first read without it).
427. **The names 1.1 needs are refused now** (`ddl::database_name`, `lake_files::under_files`): a database's name never
   starts with `_` (42602: `_pondra` is the server's own folder, and `ddl::lakes_in` skips `_` folders), and a lake
   file's path never has `~` or `Shared` as its first folder, with or without a leading `/` (0A000: they are the
   workspace of 1.1, ADR-054), at every caller (`PUT /files`, `CALL run`, `files()`, a page, git folders). A database
   server's errors carry `x-pondra-sqlstate` as a node's do (`server::error_response`). `harness.py server`, `files`,
   `workspace`; `cargo test --lib lake_files:: ddl::`.
428. **DuckDB's `INSTALL` and `LOAD` answer a notice for the extensions Pondra has built in, and are refused by name
   (0A000) for any other, never answered as done** (`extension::statement`, ADR-075): `[FORCE] INSTALL x [FROM r]
   [VERSION v]` and `LOAD x`, read from tokens, so `LOAD DATA …` stays another statement; a node's doors answer them
   through `settings::is` (the command tag and the notice), a page and `pondra sql` through `extension::row` (one row).
   A name goes in `BUILT_IN` only when a DuckDB script that loads it and uses it runs here. `harness.py friendly`
   (HTTP, scripts, the Postgres port); `cargo test --lib extension:: page::`.
429. **A table's entry is parsed once a version, wherever a request reads it** (`Catalog::parsed`, `Catalog::meta`): an
   LRU of parsed entries by key (256, 16 MB of raw bytes), a hit when the bytes are the ones it was parsed from. A
   per-request read of one table's entry goes through `cat.meta`, not `cat.get::<TableMeta>`; whole scans of every
   entry, writes and restarts parse as before. `cargo test --lib store::`.
430. **A write's retry mark goes once no resend can come** (`store::kept_ms(producer, now)`, `log::Producers`): a job a
   client named is remembered for `copy::retention_ms` (64 days), unless its name starts `auto-`; an id that starts
   `auto-` (a client's own: `log::auto_job`'s `auto-` and 32 hex digits, an older client's `auto-{producer}-{n}`, or a
   user's `auto-` name) is remembered for `store::retry_ms` (twice the lock lease), as are a transaction's COMMIT and
   a COPY's chunks; an `auto-until<S>-…` id (the Python and JS clients') until `S` (its last resend time, unix
   seconds) plus the retry window, counted from the commit, a day at most. Every other producer is kept for good. A mark goes by the expiry key it was committed with, only while its seq
   still matches, never in a sequencer's first retry window; at most 10 000 a commit (`Catalog::scan_first`), and expiries leave
   a commit quiet. A mark that is due but not yet expired by a commit still answers a resend as a duplicate (`commit`
   checks before `settle`). A job's request answers `{"duplicate":true}` before its statement runs when its mark is kept
   (`write::run_listed`). A new kind of producer names its window in `kept_ms`.
   `cargo test --release --lib log:: store::`, harness `writes`.
431. **A table version's planning facts are worked out once** (`query::facts`): its read schema, manifest list, ranges,
   statistics and `hot::known`, kept by the parsed entry's `Arc` (a hit only while its `Weak` upgrades to that same
   `Arc`) and whether system columns are in. `table_view` takes the catalog's `Arc`; a meta of a caller's own goes
   through `table_view_once`, which keeps nothing. No query copies a table's whole entry on the plain scan path.
   The memo keeps 256 versions and 64 MB of manifests (`query::facts_bytes`: each manifest's path and statistics), the
   least recently used going first; a version past the budget is planned without it (`cache_bytes{cache="facts"}`).
   `cargo test --release --lib query::`, harness `scale`.
432. **A lake's folder takes conditional overwrites** (`store::Local`): SlateDB's collector advances its manifest and
   compactions boundary files with `PutMode::Update` before it deletes, and on a store that refuses one it deletes no
   old manifest or compaction record, so the catalog grows for good (5 h at 25 inserts a second: 206 → 13,373 objects,
   commits' p95 0.4 → 5.2 ms). A store a catalog opens on takes them; the boundary files stay on. SlateDB's errors
   reach the `pondra` command's stderr (`cli::main`). `cargo test --lib store::`, harness `versions`.
433. **A value its column can't take is refused with Postgres's words and code, at every door** (`casts::into`,
   `write::cast_given`): text that doesn't parse is 22P02 `invalid input syntax for type integer: "abc"`, text out of
   range 22003 `value "…" is out of range for type integer`, a number out of range 22003 `integer out of range`
   (`smallint`, `bigint`; `numeric field overflow` for a decimal); never a quiet NULL, never Arrow's words. INSERT, a
   bulk INSERT, COPY INTO, the Postgres port's COPY, setval and a DEFAULT's check all cast through `casts::into`, and
   a new write path does too. `cargo test --lib casts:: codes::`, harness `loads`, `found`.
434. **A lake keeps its newest 16 to 32 leadership records, and a claim that finds a newer term lets go** (`terms::claim`,
   `prune`). After its put, a claim lists `cluster/term` while it writes its `alive` mark, one round trip for both: a term
   above its own number means a newer leader holds the lake, so the claim deletes its own `alive` mark, lets its lock go,
   and returns no term (its record stays; a later prune removes it). Above 32 terms, the claim also lists `alive` and `left`
   (one round trip) and deletes everything below the newest 16, awaited and capped at 10 s, so a one-off writer's prune
   finishes before it exits. A lake of 32 or fewer pays no more than the term listing. The superseded check holds
   (`terms::superseded`): a leader is superseded when term m+1 exists or its own `term/m` is gone, and a record goes only
   once 16 newer terms exist, so a gone record means a newer leader. `cargo test --lib terms::`; harness `serverless`
   (34 one-off INSERTs, which cross 32: at most 32 terms kept, the newest among them, the table reads back 34 rows, and
   nothing below the oldest kept in `alive` or `left`).
435. **The hot columns take up to half of RAM, beside the query memory; the watch gives them back past 85% of the line**
   (`Hot::new`, `Hot::room_for`, `oom::trim_line`; Alimardon's call, 11-01). Inside a third of RAM, less what queries
   reserved, ClickBench's 10 M rows (7.3 GB decoded) didn't fit on a 15 GB machine and its queries read a third of the
   columns from Parquet, while DuckDB held its tables in 7.9 GB. `PONDRA_HOT_GB` still sets the budget. Where no watch runs
   (`oom::watching`: `pondra sql`, a page), nothing would give the columns back, so they stay inside what queries don't
   reserve. At 70% of the line (60% of RAM) a full cache was trimmed as soon as a query took a tenth of RAM; at 85% (72%)
   queries have a fifth of RAM beside it first, and the line is still an eighth further. Under a small line the trim stays
   320 MB under it (never under 70%): at 85% of a 1 GB line, a query passed it by 11% while the columns went (CI). Harness `hot` (a 1 GB line: the
   columns trimmed and the query answered; past the line, one stop near it); `cargo test --lib oom:: hot::`;
   `logs/round36/singlenode-clickbench-10m-half-ram.json` (6.99 s from memory, was 7.79).
436. **A median's values count as memory that can't spill** (`held::HeldValues`). DataFusion's pool (`FairSpillPool`)
   gives each operator that may spill an even share of the query memory, idle ones counted: a median over 3 groups of
   60 M values planned in one step (`held::HeldOnce`) on four partitions had an eighth of a 683 MB pool for its 480 MB
   of values beside the exchanges and sorts, was refused, and answered on the frugal retry's sort (invariant 424) in
   19-40 s under a 2 GB cap; DuckDB 2.0.0 takes 2.8-3.3 s on the same box. Its spill helps nothing (a group needs all
   its values back at once, and spilling its state copied them twice over first), so `HeldValuesExec` above the
   aggregate runs it with no disk to spill to: DataFusion then counts it as memory that can't spill, which takes what
   the pool has free, and past that refuses it at once, for the retry. `HeldValuesInExec` below it runs its input in
   the query's own context, so the exchange and the scan below spill as before. Placed last
   (`optimize::physical_rules`), after the exchanges are in; spread queries pass both through (`spmd.rs`). Its values
   are held in chunks of 64 K (`median::ChunkedMedian`), not DataFusion's arrays that double: those copied each time
   and freed the old one late, so the node's memory reached twice what the pool counted and passed its line first.
   Its middle is picked from the values between two sampled bounds, not a copy of the group in one array (that copy,
   uncounted, got a 2 GB run stopped); the answer is DataFusion's (`cargo test --lib median::`).
   0.8-1.2 s now (`logs/round36/median-3-groups-2gb.json`). `cargo test --lib held:: median::`; `harness.py scale`
   (its medians: 72 M values past a 0.5 GB pool still answer on the retry, no try stopped by the watch).
## Tests: run these before and after any change

437. **A join's keys cut the rows an aggregate on its probe side groups** (`keys_below.rs`). A hash join's dynamic
   filter (its build side's key ranges and hash table) passes down through an aggregate on grouping columns, since it
   only drops whole groups, but a scan of hot columns takes no row filter (`hot::HotSource`), so nothing below took it
   and the join never built it: TPC-H q20 grouped 909,000 lineitems into 543,000 groups for a semi join that kept
   5,830. `KeysBelow` puts a `KeysExec` under each grouping aggregate reached from a probe side through projections,
   exchanges and filters, just before `FilterPushdown(Post)`; it takes the dynamic filters that come down to it and
   that nothing below filters rows by, and they still go on down for a Parquet scan. `KeysUnused` takes away one no
   filter came down to, so other plans stay as they were. Until the build is in the filter is `true` and rows pass.
   Each filter, once it has checked 32,768 rows, stops if it kept more than half (a store key that every row has, a
   semi join below that already cut the rows), and the others go on. In-process at SF1 against main, interleaved:
   q20 71.0 -> 36.7 ms (CPU 231 -> 104 ms; DuckDB 2.0 31 ms), TPC-DS q59 127.6 -> 89.7 ms, TPC-H 0.97x and TPC-DS's
   20 queries with one 0.99x in all, none slower past the A/A band; of TPC-H only q20's plan changes, and TPC-DS's 99
   answers are the same (`logs/round36/keys-below-2026-11-02.txt`). Not on a spread query's slices as they are
   planned; `KeysBelow::in_step` takes a shuffled query's step's own plan, whose exchanges are its leaves.
   `cargo test --lib keys_below::`

438. **An OR of ranges of one column that meet is one range** (`or_ranges.rs`): `(q >= 1 AND q <= 11) OR (q >= 10 AND
   q <= 20) OR (q >= 20 AND q <= 30)` is `q >= 1 AND q <= 30`, two comparisons a row instead of six and no ORs.
   DataFusion derives such ORs for a scan from a query's ORed conditions (TPC-H q19, TPC-DS q13, q48, q85) and works
   them out on every row. `RangesOnce` rewrites each filter's predicate just before `Turns` (480). A row's answer is the
   same (a value is in the union exactly when it is in the one range; a NULL is NULL either way); only columns whose
   values order as the kernels order them (not floats: -0 and NaN), bounds of the column's own type, parts that
   overlap or touch at a value one has, and no part no value is in. In-process at SF1 against main, interleaved,
   both orders: q19 106-110 -> 91-92 ms, TPC-DS q13 80-90 -> 75-80, q48 91-118 -> 90-99, q85 107-125 -> 103-109;
   only those plans change, and the answers are the same (`logs/round36/or-ranges-2026-11-02.txt`).
   `cargo test --lib or_ranges::`

448. **A float IN list answers as its `=`s do: -0.0 is IN a list holding 0.0** (`zeros_in.rs`). DataFusion's comparisons
   make the two zeros one, but the set an IN list of floats is checked against compares bits, so `-(c0 + c1) IN (2.0,
   0.0)` kept no row where the sum was 0.0 (`random_sql.py --seed 20261102`, the nightly; Postgres and DuckDB keep
   them), nor did `a = 0.0 OR a = 2.0`, which the simplifier makes an IN list. `ZerosIn`, after the simplifier, takes
   the zero out as an `=`: `x IN (2.0) OR x = 0.0`, `x NOT IN (2.0) AND x <> 0.0` (an IN list is the OR of its `=`s,
   NULLs alike). Lists with no zero, and lists over a volatile value, are left as they are; joins, IN of a subquery and
   GROUP BY already took the zeros as one. A float's `CASE x WHEN a` is `CASE WHEN x = a` there too, and its NULLIF(x, y)
   is `CASE WHEN x = y THEN NULL ELSE x END`: both compared bits (`CASE x WHEN 0.0` missed a -0.0, NULLIF(-0.0, 0) wasn't
   NULL), and a value they give back keeps its sign. Not yet: a window's peers (rank() over -0.0 and 0.0).
   `cargo test --lib zeros_in::`

451. **A comparison written value first is the same comparison to the filter pushdown** (`optimize::ValuesRight`).
   DataFusion's filter pushdown merges one column's comparisons (`simplify_predicates`) as if the column came first:
   `s = 'b' AND 'b' = s` was FALSE, and `s <= 'b' AND 'b' > s` kept `s <= 'b'`, letting 'b' in (`random_sql.py --seed
   20261102`). Its simplifier swaps a literal as written itself, but not one that is a cast until folded (a lake's text
   is Utf8View, so `'b'` is) or a folded expression (`('ab' = 'b') > t`). `ValuesRight`, just before the pushdown,
   writes each filter's `value op column` as `column op' value`, and each join's ON (a LEFT JOIN's comparisons of its right
   side are moved into a filter there and merged in the same pass: 11-03 audit H6). `cargo test --lib optimize::tests::a_value_written_first`

459. **A DECIMAL `x * 0` is the zero of the product's type, and `x % 1` is its fraction** (`optimize::DecimalIdentities`).
   DataFusion's simplifier, for an `x` that can't be NULL, made `x * 0` the zero as written, of the zero's type (a CASE or
   COALESCE around it was refused, its branches' types apart: `random_sql.py`'s `zero-times-decimal`), and `x % 1` zero,
   though `3.50 % 1` is 0.50. `DecimalIdentities`, just before the simplifier, writes the first as the product's zero and
   the second as `x % -1`, the same remainder, which DataFusion leaves; the zero or one is any constant that folds to one.
   `cargo test --lib optimize::tests::a_decimal_times_zero`

460. **A log segment's entry is parsed once a version** (`Catalog::segments`): every reader of the log's segments goes
   through `cat.segments`, never `cat.scan::<Segment>`: the tier loop, a table's log tail at each query, key lookups
   (`Lake::segments_after`), Kafka fetches, the change feed, live queries, reruns, tasks and expiry. One cache: the
   same LRU as invariant 429 (`Parsed`), by key, a hit only for the bytes it was parsed from, bounded at 65,536
   segments and 64 MB charged raw and parsed (`segment_charge`); a pass over more entries than it keeps doesn't
   push the tail's out. A search for where the log starts reads keys only. `cargo test --lib store::tests::a_segment`

462. **A statement's text is parsed once for the front's looks** (`parsed::generic`): `write::parse` (what kind of
   statement it is), `front::expand` (what to expand) and `expander::named_apart` (its answer's names) each read the text
   as sqlparser's generic dialect does; they share one parse. The last 4 texts of up to 64 KB are kept with what they
   parsed to (a longer one, a bulk INSERT's rows, is parsed each time), and each look takes its own copy to change. A
   look at a statement's strings makes no error to drop: `pg_casts::uuid_spelled` and `pg_json_make::jsonb_text_if`
   answer `Option` (each refusal took a backtrace under `RUST_BACKTRACE`). `cargo test --lib parsed::`

470. **Another database's call written as Pondra's keeps its place inside an operator** (`friendly::expression`,
   `expander::grouped`). A call written as an expression (DATEADD as `(d) + n * INTERVAL '1 day'`,
   TIMESTAMP_TRUNC(ts, WEEK)) is put in parentheses where it isn't one term: sqlparser
   writes an operator back as `left op right`, so `8 / SAFE_DIVIDE(a, b)` was `8 / a / b` (11-03 audit H4).
   SAFE_DIVIDE is a function of its own since (`dialect_fns::register`), typed by its arguments: two integers give a
   DOUBLE, a NUMERIC stays a NUMERIC (L8: text made it a DOUBLE; `cargo test --lib dialect_fns::`). A
   streaming task's or a materialized view's run reads its source in SQL's column order (`query::over`), as its query
   was planned at create: a task made after `ALTER COLUMN b FIRST` wrote each value into the other column (H5); what
   read the table before a move reads it by name since (`ddl::keep_readers`). `cargo test --lib
   friendly::tests::a_call_written`; `harness.py friendly`, `movereaders`

475. **An attached lake's table is read as it was as its plain reads read it** (`past::table`). `b.t AT (…)` and
   `b.s.t AT (…)` resolve as `FROM b.t` does (`ddl::resolve`): that lake's entry, at its newest commit, behind its own
   sign-in (`users::across`), and a limited user reads it by the grants that name it (`query::across`, never `guarded`,
   whose grant on this whole lake would cover it). AT's value is read in the querying lake's words. Another lake's view
   AT is refused by name (0A000), not "no table" (11-03 audit L7); this lake's view over that lake's table is read at a
   time, and refused by this lake's version, naming the table (482). `harness.py schemas`

476. **An INSERT without a column list takes the order it was placed by to the leader** (`log::placed_for`). Each node fills
   such an INSERT by its own catalog (`write::in_sql_order`), which follows the leader's a moment late, so a node that hadn't
   seen `ALTER COLUMN b FIRST` yet filled the old order. Its rows (`log::Part::placed`) and files (`write::Files`) carry
   `TableMeta::placed` (the stored columns in SQL's order: a move, an added or a dropped column changes it, a rename doesn't),
   and the leader refuses them with 40001 when the table's is another (`Ack::moved`, `write::record`): run again, by the new
   order. A page's staged INSERT sends its own (`writer::insert_staged`). Named columns carry none (11-03 audit M9).
   `cargo test --lib store::tests::placed`; `harness.py colorder`

477. **A subplan that appears more than once alike runs once** (`reuse.rs`). A query that names a CTE more than once
   is planned with a copy at each use, and each copy read and grouped its tables again. `Reuse` finds the subplans
   whose text is the same at two uses or more, once the filters are pushed down (uses the filters reach differently
   aren't alike), with what each scan reads where its text doesn't say (`source`: rows in memory, a transaction's
   writes or a VALUES list, show only their batch counts, so two such tables are told apart by their arrays, and a
   scan Pondra doesn't know is alike only to itself), and wraps each that groups, joins or windows and gives a small part of what it reads (an eighth at
   most, or a grouping at its top) in a `ReuseExec`: the first use to run a partition runs the one copy and holds its
   rows, counted in the query memory (each buffer once: an aggregate gives one batch's slices), and every use reads
   them, until the plan goes (a read past the uses counted, a plan run again, gets the same rows); past the memory
   they go to disk and every use reads them there. A partition being held is kept in its slot, not in the use running
   it: a use dropped halfway (an anti join whose build side is empty drops its probe side) leaves it to the next use,
   which goes on from there, and a run that fails tells every use why. No use runs its own copy beside the one that
   ran (a scan's partitions share its files out as they run, so one partition of a second copy, run alone, reads them
   all, and an exchange gives each partition out once). A plan reset to run again (`fresh`'s kept plans, a recursive
   query's rounds) drops its `ReuseExec`s and runs each use's own copy. A held copy takes no dynamic filter from above, so a use on a hash join's probe side whose grouping the join's
   keys would cut (`keys_below`) keeps its own copy, unless the build side is a whole table or holds another use of
   the same copy (q23's `frequent_ss_items`, wanted for 4,200 items of 102,000). It runs just before `KeysBelow`, and
   not on a spread query's slices. At SF10 in process against main (#642 and most memory): TPC-DS 68.6 -> 64.9 s
   (q14 3.75 -> 2.01, q36 1.10 -> 0.34, q47 1.81 -> 0.67, q23 3.21 -> 2.17, q64 2.37 -> 1.95, q65 0.70 -> 0.37),
   TPC-H q15 1.01 -> 0.55; the queries flagged slower hold no copy and are as fast run interleaved; the same answers.
   `cargo test --lib reuse::`
478. **A grouping by a dimension's text columns groups the big table by its keys first** (`eager.rs`, eager aggregation).
   An aggregate over inner joins whose grouping names two text columns or more, or grouping sets, from whole tables
   that give no aggregate an argument and join by equalities (the dimensions), is planned as a grouping of the rest by
   the columns the dimensions join on and its own grouped columns (all of fixed width), the dimensions joined to those
   groups, and the grouping done again: a sum of sums (never a float's: its one sum is rounded once, `fsum.rs`), a sum
   of counts (0 for none), a least of least values, a greatest of greatest, an integer's average as its sum over its
   count. A grouping with no aggregate (a DISTINCT, which would be grouped again and again), DISTINCT, FILTER or ORDER BY
   inside an aggregate, any other aggregate, a filtered dimension, and one text column alone (TPC-DS q05 was 8% slower)
   leave the plan as it was. It looks through a projection of columns as they are (the join order puts one over the
   joins it reorders) and runs just after the join order. At SF10 in process against main: TPC-DS q22 3.46 -> 0.42 s,
   q86 0.079 -> 0.070, q23 1.89 -> 1.80; every other TPC-H and TPC-DS plan as it was; the same answers.
   `cargo test --lib eager::`
479. **A dropped definition is kept, and comes back with UNDROP as a table does** (`undrop.rs`, ADR-043 §2b). A drop of
   a view, an external table, a function, macro or procedure, a task (with its last tick), a type, a secret (still
   sealed) or a connection puts its records as they were, with the comments on it and its columns, in one
   `dk/{family}/{name}/{ms}` record in the drop's own commit. `UNDROP <kind> name` puts the newest back, for the kinds
   whose registry verbs list UNDROP (`objects::Kind`, read by `write::parse`); it is refused while anything of the
   family has the name, and needs the right that kind's DROP needs (`statements::undrops_entry`: an admin's for a
   connection). `UNDROP TABLE` brings back a kept external table when no table is kept. Each is kept for the default
   7 days (`ddl::KEEP_MS`), let go by `tier::expire`; `pondra.dropped` lists it (kind, dropped_by, undrop) to whoever
   may read a relation of its name, any other kind to the whole. `dk/` is no page's and no branch's. A schema's drop,
   CASCADE too, keeps the schema in one record naming what went with it (`Kept::with`: its tables, views and routines,
   each in its own record), kept as long as the longest kept of them; `UNDROP SCHEMA` brings it back, then each of them
   still kept (tables, then routines, then what reads them), and its answer names any that isn't (`left`). A
   materialized view is kept as the statement that makes it again (`Kept::made`, `objects::materialized_sql`): UNDROP
   runs it for the asker, so its rows are its sources' as they are then, and it follows new writes from there. Its
   UNDROP (its schema's too) answers once it is filled, as its CREATE does (`ddl::settle`). Only a DROP keeps one: a view
   replaced, or one refused as it was made, isn't kept (`drop_view`'s `keep`), nor is a topic's view. A dropped
   database (one `pondra serve` serves, or a branch) keeps its folder as it was under a mark at its root
   (`undrop::LAKE_MARK`, the truth every node reads): out of `ddl::lakes_in` and refused an attach or a node, until
   `UNDROP DATABASE` takes the mark off (the server's `POST /databases/{name}/undrop`). A new database of its name lets it
   go (that CREATE's notice says so); the server's ten-minute sweep, and a branch's base's hourly one, delete it once its
   time is up, and a branch's pins keep its bases' files until then. `DROP DATABASE d PURGE` deletes it at once.
   `cargo test --lib undrop::`
480. **A filter works its conditions out in turn** (`in_turn.rs`): each on the rows the ones before it kept, and on only
   the columns it reads, as DuckDB's selection vectors do. DataFusion works an AND out a level at a time and copies a
   batch, all its columns, for the next level only where one condition alone keeps a fifth of the rows or fewer;
   otherwise every condition runs on every row. `InTurn` runs the conditions on the whole batch while they keep more
   than a fifth of its rows (a mask, ANDed), then on the rows left (their indices, each condition's own columns taken).
   A row's answer is the same, no condition runs on a row it didn't before (no error the written order hid shows up),
   and the conditions keep their written order. `Turns`, last of the physical rules, wraps each filter of two or more
   conditions in an `InTurnExec`, which is that filter to everything that looks at a plan (its downcasts through
   `downcast_delegate`, its name, its EXPLAIN text, its properties and estimates) and runs it with `InTurn` for its
   predicate. It replaces `AndsOnce`'s right-deep ANDs. q6's five conditions: 14.2-17.8 ns a row as DataFusion plans
   them, 8.5-10.0 right-deep, 4.9-5.6 in turn. In a node, hot, TPC-H SF10: q6 0.65x, q12 0.64x, q19 0.82x, the other
   12 it touches level; TPC-DS SF1 0.98x in all (q28 0.53x); SF10 the same within the noise (the 34 that swung, cold:
   0.97x, 0.87x to 1.03x each); every answer the same (`logs/round36/in-turn-2026-12-01.txt`).
   `cargo test --lib in_turn::`
481. **A partial aggregate finds few groups with a table of its own** (`few_groups.rs`). DataFusion finds the group of
   a row of two or more keys a column at a time (a hash of each, a probe, each column compared in its own pass), and
   of one string key by its bytes: TPC-H q1's `GROUP BY l_returnflag, l_linestatus` took 14.6 ns a row at SF10, a
   third of the query. `FewGroupsExec` reads each key as one 128-bit word (a fixed-width value's bits, a string of 12
   bytes or fewer its view, which holds all of it; NULL a word no value has) and finds the group with one hash and one
   probe of a table that stays in cache; the accumulators are DataFusion's own, made as it makes them, taking the same
   rows, arguments and filters. Past `MOST` (8,192) groups, once more than half of 4,096 or more rows began a group of
   their own (a sign of many: TPC-DS q01's customers by store go on after one batch), at a batch with a key string
   longer than 12 bytes, or where the memory pool refuses the table's growth, the groups so far go up as they are and
   the rest of the input, that batch first, goes to DataFusion's partial aggregate, whose numbers EXPLAIN ANALYZE adds
   to its own: a partial aggregate may send a group up twice, and the final one merges them. `FewGroups`, last of the
   physical rules, wraps a partial aggregate of one grouping set over input in no order, with no limit, no dynamic
   filter and no DISTINCT or ordered aggregate, whose keys are fixed-width, boolean or view columns, two or more of
   them or one string (one fixed-width key DataFusion finds about as fast); the wrapper is that aggregate to
   everything that looks at a plan, as `in_turn::InTurnExec` is its filter. TPC-H SF10 hot, both nodes up and
   interleaved in both orders: q1 0.89-0.92x with the rule on against off in one program (0.93x against main); q4, q5
   and q21 (which it takes or hands on) 0.98-1.01x; q3, q7, q9, q12, q16, q20 and q22 level within their A/A spread.
   TPC-DS SF1 0.995x over the 99, the ten it flagged level when run 41 times in both orders, every answer the same;
   SF10, one node at a time, 0.973x over the 99, q01 0.955x. Against main, q5 read 1.05x where the rule on and off in
   one program read 0.99x: two programs differ by where their code lands, so a few percent is settled within one.
   `cargo test --lib few_groups::`
482. **A view read AT (…) reads every table, materialized view and view in it at one moment** (`past::view`,
   `past_names::at_moment`, `query::view_at`; V4 of the views design, his yes 12-02). `v AT (…)` is v's query as it is
   now, its moment worked out once (a version as given, a time or an offset to the microsecond: `to_timestamp_micros`),
   each table and materialized view it reads named `"at:…"` with that moment and `within` the view, each view in it
   inlined and read the same way (8 deep); a table's own AT in it keeps its moment, under a name within the view too.
   A name within a view is the view's alone: a reader's query that writes one is told there is no such table
   (`past::table`), and the session registers each for the view's plan and takes it out after, guarded as a plain read
   of the view guards its tables (a user granted the view alone is refused at its base table, as a plain read is). A
   view that reads files or a topic, a temporary or system table, or another database's table by this lake's version
   is refused, naming it (0A000). A subquery read AT (…) in a FROM (`(SELECT …) AT (…) AS q`) and a CTE read AT (…)
   are read the same way: the text pass writes `pondra_at((SELECT …), …)`; a CTE's `pondra_at(c, …)` becomes that with
   c and each CTE it reads as the query has them where it reads c (`past_names::ctes`, before the expander; a CTE's own
   query sees the CTEs before it, a WITH RECURSIVE's all, and one reading itself AT (…) is refused); and the front's
   last tree pass names it `"at:…"` with its query as every pass left it (`Spec::query`, `past_names::queries`). Each
   table in it is guarded as a plain read of it is; a table's, view's or subquery's own AT in it keeps its moment
   (`query::at_read`, which reads each name inside before registering any). `cargo test --lib past_names::
   a_view_is_read_at_a_moment`; tests/forms/past.slt; `harness.py schemas`, `users` (W50)
483. **A database attached at a moment is its database's tables read AT that moment, and nothing more** (`attach_at.rs`;
   V4 of the views design, his yes 12-02). `ATTACH shop AS nov1 AT (VERSION | TIMESTAMP | OFFSET => …)` names this
   database or an attached Pondra one; its moment is worked out once, on the leader (VERSION is shop's commit, up to its
   newest; a time still to come is refused), and kept in the attachment (`ddl::Attachment::at`, `dir` empty). No lake is
   opened for it (`ddl::sync` skips it): `query::session_reading` registers each table and view a statement names under
   nov1 as the `"at:…"` read of `shop.t AT (…)` (`Moment::read`, `query::at_read`), by the grants that read shop's, and
   a table made after the moment isn't there (`past::there`). Anything that takes it for a lake of its own (a write, DDL
   into it, `nov1.t AT (…)`) is refused at `ddl::attached` (25006). The text pass leaves an ATTACH alone. Another
   database's view through it is refused as `shop.v AT (…)` is, for now. `cargo test --lib attach_at::`,
   `node::tests::a_database_is_attached_as_it_was_at_a_moment`

484. **A statement says the bucket requests it made** (`requests.rs`, the catalog's measure, his 12-02 pick). The lake's
   store (`store::Counted`) counts each read (a HEAD too), list, write and delete into its node's metrics and into the
   counter of the statement whose task makes it: `history::noted` sets a door's statement's (`pondra.history`'s
   `object_reads`, `object_lists`, `object_writes`, `object_deletes`), and `App::run_query` a query's within it
   (`EXPLAIN ANALYZE`'s `Bucket requests` row, one node's). Each counter adds to the one it runs within. It rides with
   its task and the tasks DataFusion spawns (`oom`'s tracer); a multipart upload and a delete stream count to the
   statement that began them, wherever they are polled. Work the node does on its own is the node's alone: a commit's
   log flush (the sequencer's, one write for many statements' commits), the disk tier's fetches, the catalog store's
   flushes and compactions, a follower's poll. A read spread over the nodes says none (NULL, no row): each member's are
   its own. It also counts the bytes of the lake's files the statement read, by where they came from (`requests::From`: memory, the SSD tier, the bucket; `CachedStore::get_opts`): `pondra.history`'s `memory_bytes`, `ssd_bytes`, `bucket_bytes`, `EXPLAIN ANALYZE`'s `Bytes read` row. A statement fills at most a quarter of the SSD tier with files it reads for the first time (`CachedStore::admit`, lks1204/L1): past it they are read through and named in `seen`, and kept when another statement reads one; the node's own reads fill it as before. `cargo test --lib requests:: store::tests::a_request cache::tests::a_statement_fills explain::tests::explain_analyze node::tests::explain_analyze`

485. **A `pondra sql` read opens the catalog from its snapshot only while the bucket shows nothing newer** (`kv::snapshot`,
   l1-wip/catalog-plan.md piece 2). A leader writes `catalog/snapshot/{commit}-{term}-{mark}` (every record a read of the
   whole store finds at that commit, zstd) only with nothing in flight, the commit turn held for a moment: at its clean
   stop once its tasks end (`Held::stop`), and a minute after the last try at most while its catalog changes (once after
   it starts, then never while idle). `mark` is the last WAL file its writer wrote (`kv::slate::WholeWal`): every write
   it made is in it or before it. A reader of one view (`READER_ONE_SNAPSHOT`, no stream) lists the snapshots and the
   terms side by side, then reads the newest and lists the WAL after its mark side by side, and trusts it only when its
   term is the latest and the WAL holds nothing after the mark: every commit, and every writer's open (its fence), adds
   a WAL file, so a one-off writer, an older release or a crashed leader's last commits shut it out whoever wrote them.
   Anything else, or any failure, opens SlateDB as before. The newest two are kept. Two round trips where SlateDB's open
   waited on eight (the sim, 50 ms away: 8 calls where it made 38). `cargo test --lib snapshot`
486. **A query wrapped whole answers in its own order** (`wrap_order.rs`, L2's doors' `AT` wrap). `SELECT * FROM (q) AS s`
   or `SELECT * FROM (q) AT (…) AS s`, with nothing else around it, says q's ORDER BY again outside (a selected key by its
   column, a position as it is, another key selected under `__pondra_order_N` and left out by `* EXCLUDE`), because
   DataFusion drops a derived table's ORDER BY without a LIMIT. q keeps its own, so its LIMIT takes the same rows. Left as
   it is where that can't be said outside (DISTINCT or a set operation with a key it doesn't select, a key naming one of
   q's aliases inside an expression, WITH FILL, renamed columns). A front tree pass after the expander (a view named
   alone), before `past_names`. `cargo test --lib wrap_order`
487. **Every pinned statement takes the path `tests/paths/choices.txt` says** (`chosen.rs`, P1, step 8). The phase that
   answered it (a key lookup, remembered, a run), here or spread (and the shuffle), and its plan's choices: each scan
   (hot, a file format, the log tail; filtered, a dynamic filter (a join's keys, a top n's bound), a first n), join (kind, partition mode, whether it
   filters its probe side), sort or top n, aggregate (its input's order) and operator of ours, without the numbers that
   move from run to run, as a warm node takes it (the statements run until two runs agree, the hot columns they started
   loading loaded and the answers they left remembered let go in between). Noted where each is made, only while `chosen::recorded` runs (one task-local lookup otherwise).
   A change that flips one fails `every_statement_takes_its_pinned_path`, showing the flipped statements; review them,
   then `PONDRA_BLESS=1` writes the file and its PR says why. New statements go in `tests/paths/statements.sql`.
488. **Background work takes a share of a busy node, all of an idle one** (`pace.rs`, R1a, step 11). Each merge,
   compaction, squash, history merge and purge is timed as a slice (`pace::slice`); when the node's foreground moved
   meanwhile (statements begun or ended, rows taken in), merges and compactions wait d·(1−s)/s before the next
   (`PONDRA_BACKGROUND_SHARE`, s = 0.25). The wait is never a sleep:
   `tier::maintain` leaves them to a later round (`Pacer::due`). Folds, purges, CHECKPOINT, struct-id rewrites and a table
   fallen behind (16+ small files or generations, `tier::behind`) never wait. A slice that starts beside the foreground
   (it moved during the last slice or since) also plans on that share of the node's partitions (`pace::partitions`,
   round(n·s), at least 1), so a compaction leaves the foreground about 3/4 of the cores; an idle node's slice plans on
   all of them. Gate: `python3 tools/harness.py compacting` (a commit's median beside a big compaction within 10% of
   its median alone, or 5 ms, and none waits a tenth of it, or 1 s: not the p99, which a shared disk's syncs move;
   key lookups' and a dashboard's p99 within 2x). `cargo test --lib pace merges_wait`
489. **A merge or compaction never holds the lake's lock while it runs** (`tier::maintain`, R1b, step 11). A tiering
   round's tier step (`App::tier_step`) holds the lock for its folds, purges and publish; its compaction step (`App::compact_step`,
   the job kind `compaction`) merges outside it: each table's merge reads its files as its entry
   named them and takes the lock only to swap them (`Swap::onto`): every file it read still there with the same record,
   and the table's key, columns, combining and publishing the same, or it is let go and its files deleted. So no commit
   waits for a big compaction. A keyed table keeping its past merges so too, the versions it let go swapped into its
   history with its files (its history tidied under the lock after), and a change to whether it keeps one lets the merge
   go. One compaction step's merges at a time (`App::merging`). The paced `tiering` kind's tier step leaves a table
   being merged out where it would let the merge go (`tier::BeingMerged`: no purge, and no fold where its folds shadow
   its older files or its purge is due); /tier, CHECKPOINT and the `tiering backlog` kind leave none out (a merge they
   let go goes again). CHECKPOINT, and a table with struct ids to check, do it all under the lock.
   `cargo test --lib a_merge_runs_outside`, `a_keyed_tables_merge_beside_the_writes`, `a_tier_step_leaves_a_table_being_merged`
490. **A view's rows read the tables it joins as of the commit they were packed as of** (`Flush::packed`, M18b2). A GROUP
   BY view that joins other tables (`View::looks_up`) derives an append's rows from them as its node has them; a flush
   packed before one of them was written since goes back to be packed again (`log::commit`, `Owes::joins`), and so does
   a write to one that works the view's groups out again when the view's source was written since it was packed. While
   such a write is packed and sequenced, the source's appends wait (`views::holding`: a `Sequencer::hold` that its own
   flush passes), so it is never sent back for long. Rows for a joined table through a door (`Log::queued`) take the
   leader's checked path (`constraints::queue`) and its lock, as an enforced UNIQUE's do, and rework the view there.
   `cargo test --lib a_write_packed_before`
491. **A row view of the tables it joins keeps each row's source row id** (`views::by_source`, M18c). A view without GROUP BY
   over inner joins of this lake's plain tables gets `View::looks_up`, as a GROUP BY one does (M18b), and its `$deleted`
   when made: its rows carry their source row's `_row_id` and `_created_at`, one source row's as many as it matched. A
   change of its source, or a write to a table it joins, works the source rows it touches out again in its commit
   (`rework_rows`: `rerun::after_writes` keyed by `_row_id`, the ids carried through the query): the rows it holds of
   them go to `{view}$deleted` by the versions read from its table, never a version guessed from the source's, and
   their rows now take their place. A row view of it carries those ids on. A subquery keeps the lookup as each write
   arrives (ADR-059 §2). An outer join follows writes to either side (M18d, F2): the written rows' matches, and the other
   side's rows whose matches came or went, NULL-padded (`rules_of_change::delta`), several tables' writes taken one at a
   time; a view whose source an outer join pads with NULLs runs whole (a GROUP BY one too: its padded groups come and go
   with its source's rows, and working them out in each write's commit read the source for every small write: 70 ms
   against 2 ms for a 10-row INSERT over 2 M rows); rows a node packed before a view joined its table are refused as stale, 40001, and sent
   again through the leader's checked path; the write's table as it was and as it is is its written rows' scan swapped
   (`rules_of_change::reading`), the small side of each join hashed; a table read on both sides of a join is worked out
   whole (`Way::note` says so). Whether a view's joins are plain is
   read off its shape over empty tables (`rerun::shape`): a table's own plan, inlined, is never its view's. `SELECT DISTINCT …` with no GROUP BY is a GROUP BY of what it selects with a
   hidden `__count` (`finish::split`, M18c2), so a change subtracts as any count view's. Files committed into a table
   views join (`adopt::file`: `/cluster/files`, Iceberg REST) rework them in that commit too, under `views::LOCKED`, the
   joining views' sources held. `cargo test --lib a_row_view_of_a_join the_join_rule_equals a_distinct_is full_join_kept_from_the_change outer_joins_of_an_append_and_a_keyed_table`
492. **A view with a key keeps each key's newest row of its query** (`rerun::Newest`, M10a, SCD type 1, the default once a
   materialized view has a `PRIMARY KEY`). `(PRIMARY KEY (u)) [WITH (sequence_by = ts, delete_when = gone)] AS <any
   query>` is that query ranked within each key, newest first, the first kept (`Newest::query`), and is kept as such a
   query is: by key, and while rows are only added its newest rows kept from the change (`top.rs`); over tables joined
   on the key, by key too (`rerun::under` sees past the ranking's projection: each table's writes work out their keys),
   over any other join, whole.
   Newest by `sequence_by`, else by the commit that changed the row: `rerun::with_changed` adds `__changed`, the greatest
   `_version` of the tables in its FROM, which `top.rs` reads as commit order (a row the change added is newer than any
   kept) and the view never keeps. `delete_when` (a column, not kept, or a condition) ends a key whose newest row it holds
   for. SHOW CREATE gives back the key and options. `cargo test --lib a_keyed_view_keeps a_rows_commit_is`
493. **A view with a key and scd = 2 (no sequence_by) or scd = 0 keeps versions of that newest row** (`versions.rs`,
   M10b). Its `sql` is type 1's answer; `Rerun::versions` makes its runs fold the answer into stored versions instead of
   replacing rows: a run steps through the commits since its last that moved its tables, one by one (at most 64, its
   progress as far as it got), each one's answer for the keys it touched (every key's when run whole) against their
   open versions (`Fold`). Type 2: a new key opens a version (`__start_at` = the commit's time), a gone key closes it
   (`__end_at`), a tracked change (`track`, else any column) closes and opens, an untracked one updates in place, no
   change does nothing. Type 0: a new key's first row in, a gone key's out. Never placed on a member; REFRESH or a tick
   with no commit does nothing. `cargo test --lib versions:: a_keyed_view_keeps_a_version`
494. **A GROUP BY over joins kept by key answers what its query answers at every tick, whatever the pick**
   (`rerun::by_steps`, `pick`, `slower`; ADR-076): a tick reads each table as of the last tick and as of now, never a
   state that didn't exist (`session_at`); the keys its tables' changes touched are traced through the joins in one
   step order, and each other table is cut only on join columns equal through plain `=`; a tick whose tables can't be
   read as of the last (no kept past, another engine's commit took rows out, a rename since) runs whole. Only a view
   that moves at ticks is kept so (format 28); one moving with every commit runs whole. `node::tests`:
   `a_join_views_tick_misses_no_step`, `a_group_by_over_joins_is_kept_by_key_at_ticks`; `harness.py refreshed`: "a
   GROUP BY over tables joined on equal columns that moves at ticks is kept by key (J8 piece 2) …".

```bash
cargo build --release
cargo test --release --lib [filter]     # unit tests (the tests are the library's; --bin pondra runs none)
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
cargo test --release --test node_library       # a node in process: restarts in place, a vital loop's panic answered as 57P03, opened again
python3 tools/inprocess_check.py --lib <pondra_lib> --bin <pondra> [--bench]   # pondra.open() in Python and open() in Node and Bun: every way in, 50 opens, a fork, a process gone without close; --bench: open, idle memory, 10 M rows into pandas against local() and DuckDB
python3 tools/forms_check.py [--form page,memory] [--only keys] --bin <pondra> --lib <pondra_lib>   # tests/forms/*.slt on the server, three nodes, in process on a folder and in memory, and the page (web/pkg): the same answers, or a refusal docs/forms.json lists
python3 tools/fuzz_doors.py --secs 60   # malformed input at HTTP, SQL, Postgres, Kafka and Flight: the node stays up
python3 tools/resilience_check.py [storage cutoff clients doors disk cache server cli]   # every mode under failure: a failing bucket (faulty_s3.py), a cut-off leader, clients and doors through kills, full disks, pondra sql killed
python3 tools/upgrade_check.py [lakes|format|drain|rolling|all] [--s3]   # every release's lake since 0.22 opens and answers as it did; newer formats refused; drains (a leader on a bucket with --s3); a rolling upgrade under load
python3 tools/soak.py --minutes 10 [--hours 24] [--s3]                   # C4: steady ingest, nodes stopped and killed, memory, the log, commits on a timeline
python3 tools/sharing_check.py [--s3]   # shares read by the delta-sharing client (its own venv: it pins pandas < 3) and another Pondra == the provider's rows; refusals; the audit log
python3 tools/environments_check.py [--s3]   # CREATE DATABASE dev CLONE prod: no file copied, ids kept, writes apart, prod's merges and purges under it, REFRESH, DROP lets go; Layout B: two servers, ci init, a pull request's branch on dev from prod (--across: sealed keys, leases, the lent key)
python3 tools/git_check.py              # Git folders against a stand-in GitHub: checkout, status, commit (some paths, all), pull, a conflict refused, a new branch, a pull request; refusals
python3 tools/project_check.py          # pondra init, plan, apply, test, export, branch, switch, diff against a lakes server: migrations once (recorded in a new database, seeds loaded), drift, renames refused, a failed test, a stale plan, one owner per object, apply to test, prod and local, --watch, ci init with a stand-in gh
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
python3 tools/random_views.py --rounds 300 # random writes under materialized views of each way they are kept (rows, by key, whole): each view == its query after every round (li1113/F3)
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
python3 tools/harness.py copies                # COPY FROM STDIN (text, CSV), TO STDOUT (text, CSV, binary); the ADBC Postgres driver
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
suite last passed with). `harness.py` exits non-zero when any section answers false, in `all` too. `.github/workflows/build.yml` builds on every push what a release ships:
the dist profile for all five platforms (Linux with zig, for glibc 2.17), each tried there
(`smoke.py`), packaged and its packages tried (`tools/try_packages.sh`; the Linux wheel on CentOS
7 and Ubuntu 22.04 too); the Linux job then runs `harness.py all`, `frames_check.py` and a
failover on its own binary, and dry-runs the release's npm publish (`tools/npm_publish.sh
--dry-run`, newest npm). A tag's `release.yml` builds nothing: it waits for that commit's build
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
the release profile (packages `pr-linux-x64`), its unit tests also compile the crate without
`server` as the page builds it, and what ships is built on main. Main builds every platform but macOS Intel on its newest commit (a push waits while a run goes,
and drops one that waited before it; macOS Intel on a version commit, which a release tags, or by
hand), with deploy.yml when what it tries changes; a platform that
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

## State of the work (2026-10-14, round 34 complete: 0.34.0)

Everything in `docs/prototype-status.md` passes on local disk and on simulated R2. The round-11
additions (manifests, partitions, shuffles, memory limits, Arrow Flight) also ran against real
R2; round 12's are in `logs/round12/`, round 13's in `logs/round13/`, round 14's in
`logs/round14/`, round 15's in `logs/round15/`, round 16's in `logs/round16/`, round 17's in `logs/round17/`,
round 18's in `logs/round18/`, round 19's in `logs/round19/`, round 20's in `logs/round20/`, round 21's in `logs/round21/`, round 22's in `logs/round22/`, round 23's in `logs/round23/`, round 24's in `logs/round24/`, round 25's in `logs/round25/`, round 26's in `logs/round26/`, round 27's in `logs/round27/`, round 28's in `logs/round28/`, round 29's in `logs/round29/`, round 30's in `logs/round30/`, round 31's in `logs/round31/` and round 32's in `logs/round32/`; from round 33 on, each pull request's checks are in its body and its one-page review, and the gates' rows in `logs/gates/`.

**Round 34 (0.34.0, the first weekly release of the month to 1.0): SQL as people write it, safe on
a network, the tools people use.** Safety: a node listening beyond its machine is never open (376),
one a program started answers only it (378), the row doors and the nodes' routes take only what the
caller may write (373, 374, 408), the admin token as the master key (375), passwords only over TLS
from elsewhere and sign-ins counted (380, 381), a user shown only what it may use (382), temporary
secrets on the public internet only (405, 406). In a process: `connect()` and a lake in memory
(ADR-061, ADR-072: 300–307), the library on jemalloc (383), bulk loads a batch at a time (5 s for
TPC-H SF1's tables, 21 s before). Fits in: SQLAlchemy, the DB-API, Alembic and a dbt adapter,
Grafana's, Metabase's, Superset's and DBeaver's statements answered as Postgres 16 answers them,
Postgres's column names and remembered answers on its port (399, 400), READ COMMITTED with row locks
(322–325), `RETURNING` (395), `UUID` (396). SQL: 281 statements as newcomers type them, `USE`, IN
and EXISTS outside a WHERE (297), avg over a DECIMAL rounded (296), `VARCHAR(n)` (298), a plain
INSERT never replacing a key's row (318), `pondra.parts` and `pondra.find` (345). Engine: TPC-H SF1
from memory level with DuckDB's own tables, joins sized from what the tables know, Nexmark's views
answering 7× sooner, a lake's only node killed and writable again in 0.1 s (370, 384), backups
(ADR-070: 290, 291), `COPY INTO` (337), Glue, S3 Tables and vended credentials (339), what a stream
costs its bucket. Left for later rounds: the scale runs on machines (Google Cloud), the soak's 24
hours on R2, the browser and ADR-072 §8.

**Round 33 (0.33.0): sure, shared and kept current**, with much of round 34's SQL done beside it.
Safety: the 24-hour soak's first leg on R2 (4.8 hours, eight nodes stopped or killed, 43,138
batches each once, no torn read; memory grows 2–5 MB a minute under steady writes, which round 35
takes), each database read and written under its own sign-in (240, 241), five wrong answers that
100,000 random queries against DuckDB found (226). Teams: branches (`CREATE DATABASE dev CLONE
prod`, zero copy, REFRESH: 245), projects planned, deployed and tested (`pondra plan`, `deploy`,
migrations once: 246–250), sharing with other companies over Delta Sharing (ADR-046: 237–239).
Engine: every materialized view kept current whatever its query (ADR-055, 056, 059: 252, 253),
windows as SQL with `EMIT FINAL` (ADR-052), `INSERT … SELECT` written by every node (228), dashboards
and writes fast together (229–233), plans that learn (ADR-050: 243, 244). SQL: DuckDB's spellings
(225), one registry of objects (ADR-049: 227), sequences, indexes, UNIQUE and enum types (234–236,
242), vector search and model calls (ADR-051 phase 0), task graphs and scripts that run things at
once (219, 221, 222), every statement in `pondra.history` (223, 224). Each change's checks are in
its pull request and its review; `.github/release.md` has the user's view. Left for later rounds:
the soak's other legs and the memory growth (35), branches across servers and protected prod
(ADR-058), the planner using what runs learned, and round 34's scale runs on machines.

**Round 32 (after 0.30.0; 0.31.0, 0.31.1 untagged, 0.32.0): lean and fast.** The join order from
every input (TPC-DS q72 81 s → 0.17 s; the 99 18.2 → 12.1 s), planning and small queries cheaper
(199), flows within 5% of ingest (200), joins under `EXISTS` and past `LEFT JOIN`s (201), answers
carrying only their own strings (202), hot batches skipped by their ranges (203), a global min/max
that skipped rows it needed fixed (204, wrong since before 0.30), a wide top-N filtering as it
decodes Parquet, in-memory columns holding what they count (212), key lookups indexed over the log
tail (213). Measured against DuckDB 1.5.5 and 2.0's preview, Flink 2.3, Apache Kafka 4 and the
single-node engines (`prototype-status.md`, round 32; the site's performance and comparison
pages). In the same release, round 33's first parts from the side threads: the lake format and
upgrades (ADR-039, 207–211), deployment (ADR-041, 205–206), every mode under failure and the five
faults it found (214–215), a full local disk that recovers on its own (220), a table's past (`UNDROP`, retention per table, time travel `AT (…)`,
`RESTORE`, zero-copy `CLONE`: ADR-043, 216–218), `CREATE VIEW v (a, b)`, `DECLARE PARAMETER`
(ADR-044), scripts that branch, loop and handle errors (ADR-045, 219) and the console's batches. After the
release: scripts' `PARALLEL`, `ASYNC` and `AWAIT` and task graphs (ADR-045, 219, 221–222), and
observability: every statement a row of `pondra.history`, slow ones with their plans and each
node's share, a slow-query log (ADR-048, 223–224). Left of 33: the 24-hour R2 soak (the owner's
machine); environments, branching data and the team's workflow are designed in their own thread.

**Round 29, part 1 (ADR-034, after 0.27): the owner's console list.** The grid's outline, header
card and menus, typed filters, Copy and Download in every form (a download is every row:
`?format=csv|tsv|ndjson|parquet|xlsx`, 169); Messages and Runs that say what ran (a `DO` block logs
its code); the plan as a graph with a profile; charts to choose and save; Format for SQL and Python
(`POST /python/format`); calmer toolbars (Save only when there is something to save); Settings as a
dialog, light first, colours per theme, kept on the machine (168); Python found without waiting on
a broken one, chosen in the console, interrupted by Stop, never out of step (166, 167); the first
load back under 70 KB, the rest loaded when first used (170). The Docs workflow builds from a clean
checkout again. **The owner's second list:** Markdown cells drawn as GitHub does (172), a SQL cell's
Chart and Plan kept with its notebook, tabs that scroll and pin, pages of rows kept on the node (171),
Jobs apart from History (`register.jobKind`), a clearer Data tree, the header's card above the
pointer, Format selection and Format file, Settings as sections with a search (`register.setting`).
**The owner's third list:** rows a page as a setting and in the pager (`?rows=`), a quieter pager and
notebook footer, the Run ▾'s items in the editor's right-click with **Create as table or view**,
**Data profile** and **Query profile** as two names for two things, a right-click menu for every kind
of object in the Data tree with **Script as** in SQL or Python (174), a cell made Python or SQL, and
`pondra.tables` for the shell's `.tables` (173), a cell added between two cells, and `SELECT ts::date, *`
running as other engines run it (175).

**Round 28 (ADR-029 phase 2): other engines' changes as written.** Spark's `DELETE`, `UPDATE` and
`MERGE` copy-on-write and merge-on-read, PyIceberg's `delete` and `overwrite`, through the catalog,
against the table as Pondra has it (invariant 157); schema and property changes as `ALTER TABLE`
(158); every file commit through the log, followed by views, tasks, the feed and Kafka in the same
commit (159); deleted rows as positions, Pondra's own too, published as delete files and deletion
vectors (160); versions that don't look like changes they aren't, and changes carried over Pondra's
merges (161, 162); multi-table transactions (163); keyed tables published every round, and other
engines' upserts and deletes into them (164). The console's Workspace got folders and the unsaved
dot, after the owner tried 0.26 on Windows.

**Round 27 (ADR-029 phase 1): other engines' appends as written.** An append through the Iceberg
catalog costs the node its files' footers and a commit, not a copy (a million rows: 0.01 s of its
CPU against 0.24 s); the files keep their lineage for their rows' system columns until a merge
writes them out; tables made, renamed and dropped through the catalog; the layout published
(partition spec, sort order, identifier fields); row ids from blocks of their own and log places
that can't wrap (invariants 153–156). Followers fed from the files and the feed seeing file
commits moved to round 28.

**The workspace (ADR-033), after round 26:** the lake's files run as jobs, `CALL run('etl/orders.sql',
day => …)` from every door (HTTP, Postgres, MCP, Python's and JavaScript's `db.run`,
`pondra.run` in a file, `pondra.start('run', …)`, tasks); `.sql` files with `$name`s bound, `.py`
files with their values as variables, notebooks with a `parameters` cell (papermill's) and a saved
one by name; files running files, 16 deep at most; each run a row of `pondra.runs` named
`files/<path>@<version>`. In the console: a SQL file's parameters bar, a file's Run as a job and
Schedule…, and Runs listing the node's runs and schedules (invariants 151, 152).

**Round 26, continued (ADR-034): the console as the canvas drew it.** Tabs of notebooks, SQL,
Python, data and text files; Data and Workspace on the left (a filter; either view moves to the
right as a tab), Details, Variables and Runs on the right; a SQL file's statements each with its
answer (or, by Settings, the last one's); a Python file's console; CSV and JSON edited in a grid and
saved in place (`If-Match`, invariant 148); one grid everywhere (coloured type marks, a header's
card, a spreadsheet's selection, copy, filter and sort); Geist fonts, the charcoal dark theme,
Settings, Sign in, pane edges, narrow windows; the budget and axe checked (invariants 149, 150).

**Round 26, continued (ADR-032), before the tag:** `CREATE EXTERNAL TABLE` as a view of files;
`to_timestamp` as DataFusion answers it; a page's Python cells sharing a worker (variables,
figures, restart); `pondra serve PATH` / `--lake` / `--lakes` in place of `pondra server`, over a
local folder or a bucket prefix, a database kept up while in use; the brand in `brand/`; the
console rebuilt as a core with an extension API (`window.pondra`, `PONDRA_CONSOLE_EXTENSIONS`),
a details panel, profiles, a virtual grid, completion, variables, figures, an outline. Proposed:
the server's catalog (ADR-032 §9) and a workspace of files, runs and parameters (ADR-033).
Backward compatibility is promised from the production-ready release (1.0) on, not before
(ADR-032 §8).

**Round 26 (ADR-030): the console, the server, dbt and BI, and the documentation website.**

- **The website** (`site/`, Starlight, GitHub Pages through `pages.yml`): 49 pages for users —
  start, guides, reference, concepts — every example run by `tools/docs_check.py` (456 of them,
  in CI too). The owner must turn Pages on once (Settings → Pages → Source: GitHub Actions).
- **Writing it found 37 bugs**, each fixed with a check (most in `harness.py found`): NOT NULL and
  DEFAULT enforced, `INSERT … ON CONFLICT`, `UPDATE … FROM`, `DELETE … USING`, `TRUNCATE`, the
  byte and JSON types, unknown options refused, uncastable values refused, TIMESTAMPTZ in UTC,
  Iceberg field ids in Parquet, read-your-writes on followers, and the guard's estimate of what an
  aggregation moves (the 6-node bench's q1/q3/q4/q12).
- **Postgres's catalog** (`pg_catalog.rs`): dbt (seeds, models of every kind, snapshots, tests,
  docs, run twice) gives the same rows as Postgres 16; psql's backslash commands, SQLAlchemy,
  pgjdbc, psqlODBC, ADBC and Npgsql 4.0 and 8 (Power BI's driver) work. `ALTER TABLE | VIEW …
  RENAME TO` (dbt's swap).
- **A folder of lakes as databases** (`dbserver.rs`; `pondra server` then, `pondra serve --lakes`
  now): each a node started on use and stopped when idle; `CREATE/DROP DATABASE`; queries across
  databases.
- **The console at `/`** (then `console.html`, one file, no CDN): a tree with row counts, SQL, Python
  (`DO LANGUAGE python`) and text cells, live answers, notebooks as `.ipynb` versions in the lake,
  Jupyter's keys, light and dark. `console_check.py` drives it in Chromium.
- **Found at the end:** `pondra sql` didn't check NOT NULL; ADBC's Postgres driver couldn't read
  `pg_type`; Npgsql (Power BI's driver) knew none of the types; SQLAlchemy's default schema listed
  every schema's tables; a node on a lake whose first leader hadn't made its catalog stopped
  instead of waiting (round 26's "holds no lake yet", caught by `cluster.py race`: the wait now
  matches it, `Lake::NO_LAKE`); a time without seconds wasn't a timestamp; tables listed as views in
  `information_schema`; a `files()` listing could be a cached answer. All fixed (invariants
  129–138).
- **Not in this round:** TLS. (A folder in a bucket, completion in the console and Python cells
  sharing variables came in its continuation, ADR-032.)


**Round 23 (ADR-026) read and wrote everything else:** files on S3, GCS, Azure, HTTPS and the
owner's machine as tables (listed each statement, cached only by version, spread, their footers'
statistics in the join order); Delta and Iceberg tables read natively and `INSERT`ed into;
`COPY … TO` files (a big folder by every node) and topics; other Kafka clusters as tables and
feeds; `CREATE SECRET`; lakes on GCS and Azure. TPC-H SF1 from files runs as fast as from the
lake's own tables (`logs/round23/files-tpch-sf1.txt`). D1 began: DataFusion's own sqllogictest
files through Pondra (`tools/slt_check.py`, `logs/round23/slt-*.json`), which found `INSERT INTO t
(columns)` missing and `CREATE TABLE t (a INT) AS VALUES` ignoring its names (both fixed).

**Round 24 (ADR-027) made SQL and Python one.**

- **Functions.** `CREATE FUNCTION` takes Postgres's forms, in SQL (expanded in place) or Python:
  per row, vectorized, or a table. Python functions run on warm workers beside each node, spread
  with their queries, and work in GROUP BY, ORDER BY and windows.
- **Procedures** do anything Python can: mail, HTTP, files. They run as their caller, print
  notices back through every door, read `CREATE SECRET`s that never show, and are logged in
  `pondra.runs`.
- **Tasks** run a statement on a schedule (`CREATE TASK … SCHEDULE`), each tick once through a
  failover.
- **The clients.** `@db.function` and `@db.procedure` take a notebook's function as it is: its
  imports, helpers and constants go along. `pondra.sql` is the current connection. PySpark's
  `udf`, `pandas_udf` and `udf.register` work.
- **Speed.** A warm `CALL` takes 2.4 ms (0.15 s before). A Python function runs at 15M rows/s
  vectorized and 6.6M rows/s per row, on this 2-vCPU sandbox.
- **What the building found:**
  - DataFusion can't run an async function in a GROUP BY, an ORDER BY or a window (a rule now
    moves it below);
  - spread plans refused `AsyncFuncExec`;
  - nested SQL procedures overflowed the stack (a query's future is 120 KB; now on the heap).
- **CI.** Round 23's build run failed after 53 minutes (`logs/round24/ci-round23.txt`):
  - the suite's S3 simulator needs `moto[server]`, which the sandbox had and CI didn't;
  - Apache Kafka from archive.apache.org took most of half an hour (now dlcdn, and cached);
  - rust-cache saved nothing after a failing job, so the Linux job compiled all 394 crates
    (now `cache-on-failure`).

  The pondra crate itself takes about 9 minutes in the dist profile on every push.
- **Round 24's CI** failed three times on the Linux job after the round was pushed; each fix is
  its own commit on top of it (the tag `v0.24.0` goes on the last):
  - two function checks were too tight for the runner (9672068);
  - a dead worker's error lost its reason when the OS reported the exit a moment late (7bf651a);
  - the spread guard chose a query's way by its last run, so one slow run flipped it (e123acf).

**Round 25 (ADR-028): one vocabulary, open writes, live answers.** The owner split the planned
round: the engine first (this), then the console and `--server` (round 26).

- **E9, one vocabulary:** `read_*` / `write_*` in SQL, Python and PySpark; the tools' names are the
  same functions. `dataframe-api.md` has the table, and `harness.py names` runs every name in it.
  `COPY … TO` makes, appends to and overwrites Delta and Iceberg tables in a folder.
- **G8, other engines append** through the node's Iceberg REST catalog: Spark 4, PyIceberg and
  another Pondra. Their rows become the table's own, each commit once (invariants 118–121). The
  owner's reason for not using Polaris or Unity: JVM services, and they'd be the truth, not Pondra.
- **B3, live queries;** **E10, answers kept** (`WITH (cache = …)`); **temporary tables and views**;
  **changes to attached lakes from any node** (invariants 122–126).
- **The owner's questions after it:**
  - Do other engines use Pondra's compute? Reading, no: they read the files. An append costs
    the receiving node a read and a write of the appended rows (the price of row ids). Taking the
    writer's files as they are, with ids by position, would be a design change: ask first.
  - MERGE/DELETE into other engines' tables? Not yet: Pondra appends to Delta and Iceberg
    (INSERT, and `COPY … (FORMAT delta | iceberg, APPEND | OVERWRITE)`), and refuses the rest by
    name. Databases are G6, planned after the console round. Writing Delta's removes and deletion
    vectors and Iceberg's overwrites and position deletes is within reach (Pondra reads all of
    them), when the owner wants it.
- **The owner's direction, 2026-09-29:** "total serverless and compute/storage separation":
  other engines should read *and write* with their own compute. That is **ADR-029, proposed**
  (G9 in the roadmap, in three phases). Its round is the owner's call: before or after the
  console.
  - It **builds on the first step's decisions** (ADR-001: files in place, never copied; ADR-002:
    the streamhouse R1–R6 and the Fluss verdict; ADR-003: serverless, "your compute, the
    leader's commit").
  - It does not reopen them. The owner pointed out that a restated comparison with Flink, Fluss,
    Spark and DuckDB had already been done at the start. **Before writing an ADR, read ADR-001 to
    ADR-003 and cite them instead of re-deriving.**
- **Found while designing ADR-029:** row ids are `(commit << 32) + n` and Kafka offsets `(segment
  << 32) + row`, both 64-bit signed. At about 500 commits a second (a trickle on local disk),
  offsets turn negative after about 50 days and ids repeat after about 100. It is a known limit,
  fixed in ADR-029's phase 1 (blocks from a counter of their own).
- **Found at the end of round 25,** by running the notebook on the wheel:
  - a relatively named Delta or Iceberg folder couldn't be read back (invariant 127);
  - a frame's notebook display had failed since 0.22.1 (invariant 128);
  - on R2, PyIceberg's writes need its fsspec file IO.
- **CI:** `v0.24.0` was released from e123acf (run #21 green on all five platforms). The Kafka
  cache step moved to `actions/cache@v5` (Node 24). The linux-x64 build and the release job are
  pinned to `ubuntu-24.04`, because `ubuntu-latest` becomes 26.04 on 2026-10-19; move them on
  purpose, after a green run there.
- **The cluster bench:** the owner runs it on `main` (v0.24.0) at 3 and then 6 nodes, as round
  25's baseline, and again once round 25 is pushed.
- **The owner's decisions after round 25 (2026-09-29):**
  - Round 26 is the console, `--server`, dbt and BI **and a documentation website**, together.
    The site uses Starlight on GitHub Pages, with every example tested. The owner: "even I can't
    know exactly what things we have and how to use the product full power."
  - ADR-029 comes after that: phase 1 in round 27, phase 2 in round 28. Security moves to round
    29.
  - "Our extension framework" means DuckDB-style `INSTALL`/`LOAD`. Nothing was designed before;
    ADR-031 designed it; ADR-075 (accepted 2026-10-24) replaces it, built from 1.1.
  - pyarrow stays optional ("we might make it required in the future, but not now").

**R2 test buckets.** There are two:

- `ponderabucket-us` (Eastern North America, ~290 ms per PUT from the sandbox; the default);
- `pondbucket` (~670 ms per PUT).

Set `PONDRA_BUCKET=ponderabucket-us` for test runs: `LH_BUCKET` in `~/.r2env` names `pondbucket`,
and runs there take two to three times as long (round 27's `server` and `serverless` missed their
time limits on it, and passed on the near one).

**The owner's R2 free tier is 10 GB.** Test runs delete their lakes; keep at most three lakes in
all. After R2 runs: `tools/clean_bucket.py --bucket ponderabucket-us --bucket pondbucket --newest
3 --dry-run`, then without `--dry-run`.

**The repository (2026-09-27).** `alimardon123/pondra` on GitHub holds the code, pushed by the
owner from the bundles (the sandbox can't push). It is public and, since round 21, licensed
**MIT OR Apache-2.0** (`LICENSE-MIT`, `LICENSE-APACHE`); the wheel and npm packages carry both.
The owner is setting up PyPI (trusted publisher: `release.yml`, environment `pypi`) and npm (a
token for the first release, trusted publishing after); a `v*` tag then builds, tries and
publishes (`.github/workflows/release.yml`); `publish = false` keeps the crate off crates.io.
The first tag, `v0.21.0`, failed on Windows when packaging (`npm` is `npm.cmd` there, which
`subprocess` doesn't look for), so nothing was published (the other four platforms passed); fixed after round 22, with checkouts
kept at `\n` line endings everywhere (`.gitattributes`) and `pondra`'s own npm package
uploaded from Linux only. `v0.22.0` (b70033e) made the GitHub release and put all five wheels
on PyPI, then npm refused its first package: the newest npm (12) reads `dist/x.tgz` as the GitHub
repository "dist/x.tgz" and won't fetch git. `tools/npm_publish.sh` passes `./dist/…`; the npm
packages are published by starting `release.yml` by hand with publish ticked (the GitHub release
is made only on a tag; PyPI skips what it has). The owner installed 0.22.0 from PyPI on Windows:
it worked from Python, but `pondra` wasn't found (a user install: pip's folder isn't on PATH) and
`pip install pondra` without pyarrow couldn't answer a query. 0.22.1 (ADR-024) fixes both, with
one-line installers on every release, and makes the shell's folder of lakes its databases.
npm refused the release's first publish (a token needing a two-factor code; npm doesn't take a
package's first version through trusted publishing), so the owner published 0.22.0's six npm
packages by hand (`npm.cmd`: PowerShell's scripts are off there) and set each one's trusted
publisher (`release.yml`, environment `pypi`, "Allow npm publish"); from 0.22.1 on, the tag
publishes PyPI and npm with no token. 0.22.1 (the tag at 3c59e6a) is on PyPI and npm with its
installers on the release; from the sandbox, the Linux one-liner put `pondra` on PATH in a clean
shell and the PyPI wheel answered `FROM t` without pyarrow (`logs/round22/0.22.1-published.txt`).
`v0.22.2` (the fix of invariant 93) was tagged at c47e2c7, which still builds on the tag; from
0.23.0 on, a tag publishes what the build workflow made and tested. Its history was rewritten once, before it went public, to
put the owner's GitHub noreply address on the four commits that had their email; commit IDs from
before then (in older bundles) differ. Each round the owner downloads the new bundle and, in
their clone, runs `git pull <bundle> main` and `git push`; GitHub then builds it on Linux,
Windows and macOS (`.github/workflows/build.yml`).

**The cluster bench so far (round 18).** The owner has run `cluster-bench.yml` on GitHub's
4-vCPU runners, TPC-H SF10 (60 M lineitems), four times: one node (18.6 s in all); three nodes
(every answer right, all 22 queries spread, but 33.2 s); three nodes again, which lost a node at
start to the follower-before-catalog race (invariant 52, fixed); and three nodes on round 18's
code (`logs/round18/cluster-bench-3-nodes.json`): every answer right, the race hit and handled
(a node restarted once), one node 23.1 s, three nodes 46.6 s. The runners reach each other over
the public internet through Tailscale: 17–54 ms round trips, 51–150 MB/s. The ten queries that
move under 1 MB between nodes take about what one node does (9.8 s against 10.7 s); the twelve
that shuffle move 936 MB and take 36.0 s against 13.3 s: about 0.7 s plus 15 ms per MB (about
68 MB/s). So on this network a shuffle costs more than it saves, and even picking the faster way
per query would give 22.4 s against one node's 23.1 s. Round 19 made that the rule (`guard.rs`,
invariant 60): a query spreads only when the bytes it would move, at the measured speed of the
slowest link, cost less than the work it shares out. `driver.py` now waits for a settled lake and
times each query on one node, as the cluster decides, and spread anyway. Next: that run on round
19's code, then scale-out where machines share a data centre (the owner's Google Cloud trial: one
zone, well under 1 ms, 1–2 GB/s).

**The cluster bench on round 19** (the owner's run, `logs/round20/cluster-bench-round19-run.json`,
links 23–65 ms and 43–116 MB/s): one node 15.7 s, as the cluster decides 18.0 s (5 queries
spread, 4 of them slower for it: 2.3 s in all), spread anyway 39.5 s; 80 MB moved instead of
938; every answer the same. Loading took 442 s against 108 s: a `pondra sql` bulk INSERT's files
were rewritten by the leader to stamp row ids (fixed: invariant 70). A query that has run both
ways now goes the faster way (invariant 72). Next: machines in one data centre.

**The cluster bench on round 20** (the owner's run, `logs/round21/cluster-bench-round20-run.json`,
links 41–53 ms and 53–69 MB/s): loading 105.9 s (442 s on round 19: fixed); one node 24.5 s, as
the cluster decides 24.8 s (8 queries spread: 0.22 s lost, 0.15 s won), spread anyway 34.7 s;
every answer the same. The runners vary: compare within a run. Right after the load the leader's
tiering merged small files for 16–28 s a round on R2 (open).

**The cluster bench on round 21** (`logs/round21/cluster-bench-round21-run.json`, links 34–66 ms,
40–84 MB/s): loading 100.5 s; one node 21.7 s, as the cluster decides **21.5 s** (3 queries
spread, 9 MB moved), spread anyway 38.9 s; every answer the same. The cluster is now no slower
than one node over the internet; the tiering merges after the load took 13–32 s a round again.

**Where the multi-machine run will happen (the owner's plan, 2026-09-23).** The owner has no VMs
of their own. They will run the multi-machine tests themselves, later, on one of:

- **GitHub Actions** — free runners joined into one network with Tailscale's free plan, the lake
  in their R2 bucket. A private repo gets 2-vCPU / 8 GB runners and a monthly minute allowance; a
  small *public* bench repo holding only the workflow gets 4-vCPU / 16 GB runners, free and
  unlimited, while the binary stays in R2 and the source stays private. Jobs last at most 6 hours;
  runners have 14 GB of disk (SF10 fits, SF100 doesn't) and are shared, so compare shapes (1 → 3 →
  6 nodes), not headline numbers. `.github/workflows/cluster-bench.yml` and `tools/cloud/actions/`
  are the workflow; `bench-bin/pondra` in `ponderabucket-us` holds the portable binary
  (Linux x86-64, glibc 2.17) for its `binary: r2` input (round 22's since this round). Rebuild and re-upload it when the code
  changes, and read results from `bench-results/<run id>/results.json`.
- **A Google Cloud VM trial** ($300 for 90 days, no charge unless they upgrade) for dedicated
  machines, SF100 and Spark on the same VMs, with `tools/cloud/cluster.sh`.

An agent can't reach VMs from its sandbox (outbound HTTPS only, through a proxy: no SSH, nothing
inbound) and must not push to GitHub. So the pattern is: the agent prepares the workflow or
scripts, the owner runs them, and the runs write their results under `bench-results/` in the R2
bucket, which the agent can read with the credentials in `/home/claude/.r2env`. If the owner
links a session to their computer, an agent can drive VMs from there instead.

Headline numbers, all on one 2-vCPU box:

- **Frames, macros and procedures** (round 22, ADR-023): `pondra.frame` (Polars' names) and
  `pondra.spark` (PySpark's), one SQL statement each, as fast as the SQL (10 M rows: 0.063 s
  against 0.065 s); 26 pipelines equal to Polars, 44 to PySpark 4.0.1 (values and column names),
  the 22 TPC-H queries equal as SQL, frames and PySpark code; SQL and Python mixed ten ways, one
  answer. Macros cost a small query 0.07 ms; a SQL `CALL` 2.9 ms; a Python procedure a process
  start (0.15 s).

- **Columns that change, views that start full** (round 21, ADR-022): `RENAME COLUMN`, `DROP
  COLUMN`, widening `ALTER COLUMN … TYPE` with no file rewritten (a scan of 10 M rows 0.033 s
  before, 0.034 s after), and Delta (column mapping) and Iceberg (field ids) readers following;
  `CREATE MATERIALIZED VIEW` filled from the rows already there, every row once (10 M rows:
  2.3–2.6 s); keyed tables deduplicated by event time (`order_by`). Nexmark q1, q2, q5, q7, q11
  over 10 M bids: 8.7–10.9 s (Flink 2.3: 24.3–25.0 s), the same answers as DuckDB.

- **Fewer objects, any layout, streams joined** (round 20, ADR-021): a trickle of one-row INSERTs
  writes 1.1 objects each (3.9 before) and leaves 217 (5,962); tiering with system columns 1.10–1.16 s
  per 8 M rows (round 19 1.45–1.55, round 18 0.88–0.98, side by side); a PRIMARY KEY with
  `partition_by` and `cluster_by`; `cluster_by` over two columns along a Hilbert curve (a filter on
  the second 2× faster); `COPY` over Postgres, the ADBC Postgres driver; joins of two streams (a
  pair 14 ms after its second row) and sliding windows.
- **Change any row** (round 19, ADR-020): `UPDATE`/`DELETE`/`MERGE` on every table, system
  columns (`_row_id`, `_version`, `_created_at`, `_updated_at`), views and a Delta-style change
  feed that follow every change, purges so Delta and Iceberg see it. On 10 M rows: an UPDATE of
  100,000 rows 0.26 s, a MERGE of 100,000 0.9–1.2 s; a scan 0.07 s unchanged, 0.08 s with a row
  changed, 0.17 s with 1% changed in every file until the purge (2.6 s). A query spreads only when
  it pays. `CREATE DATABASE`, `CHECKPOINT`, `ALTER TABLE … SET`, local files in the shell.
- **A database you can shape** (round 18, ADR-019): schemas and `lake.schema.table`, other lakes
  attached in SQL (`ATTACH … AS …`) and queried and written across, `CREATE`/`DROP SCHEMA`, `DROP TABLE`, CTAS, stored views that spread over
  the nodes, `CREATE MATERIALIZED VIEW`; the schemas listed over Postgres, Flight SQL, Iceberg
  REST and MCP. Query planning costs what it did. Memory figures on Windows and macOS; a smoke
  test on all three OSes in CI.
- **Installs anywhere** (round 17, ADR-018): a glibc 2.17 binary (CentOS 7, Ubuntu 22.04), a
  wheel and npm packages built by `tools/package.py` and tried in fresh environments (not yet
  published), `pondra` as a shell (a session in 0.14–0.44 s), `pondra.local()` in a notebook,
  and a node that stops, handing the lake on, when whoever started it dies (the lake reopens for
  writes 0.2 s after `kill -9`). `sum(DOUBLE)` gives the same answer in any order (TPC-H q15: 0
  of 20 runs wrong, 8 of 20 before).
- **Any query across the nodes:** all 22 TPC-H queries run on 3 nodes, each answer equal to one
  node's, the same every run, with small tables whole or every table sliced (ADR-015). 13 of them
  run by key ranges, `orders` and `lineitem` meeting on the order key without a shuffle: 4.81 s
  for all 22 on three nodes sharing one box, 5.70 s with every table sliced (round 14: 5.85 /
  7.66 s). A hot key's partition is shared out (busiest node 1.27× the average, not 1.95×)
  (ADR-016).

- **Streaming on event time** (round 16, ADR-017): windows closed by the data's own time, session
  windows, `ASOF JOIN` (1 M trades × 200 k quotes in 0.18–0.32 s on one node, DuckDB 0.24 s; the same
  answers as DuckDB's every way, on one node and three). One stream with window, session and
  as-of views: 0.37 M clicks/s in (2.4 M with none), every click once, windows out 0.5 s after
  the click that closes them.
- **TPC-H on one machine, from Parquet:** SF1 **3.19 s** (round 12; 3.07 s in round 15's run, 2.99–3.17 s in round 16's, DuckDB 3.18–3.38 s), SF10 **38.0 s** — ahead of DuckDB
  (3.36 / 39.8), Polars (3.78 / out of memory), Polars streaming (3.18 / 42.8) and Daft
  (6.11 / 89.0). With the columns in memory: **1.96 s** / **35.9 s** (DuckDB's native tables:
  1.80 s at SF1; SF10 doesn't fit on this machine). Every answer is checked against DuckDB's.
- **Petabyte-shaped metadata:** a table given a million files commits a 20 KB entry, and,
  published as Delta and Iceberg, keeps a 24 KB / 70 KB state and publishes in 17 ms.
- **Arrow Flight:** 15.7 M rows/s in (exactly-once), 9.1 M rows/s out, the log as a stream in
  2.6 ms p50.
- **Writes on R2:** acked in 4 ms with `--ack replicated` (299 ms durable); 87k events/s from 64
  writers, replicated.
- **Kafka:** ~0.8 M events/s exactly-once into 3 nodes, ack 1 ms p50 (replicated).
- **Freshness, like for like:** nodes see a write 10–15 ms after the ack (local and R2); Delta
  and Iceberg readers ~30 ms (local) / 3–4 s (near R2) / 7–10 s (far R2).
- **Serving:** 0.14 ms key lookups, 20–36k/s.
- **Consistency:** 0 torn reads, 0 lost batches, clean failovers, in both ack modes.

The comparison with Spark, Flink, Fluss, Lakehouse//RT and the single-node engines — item by
item, with what each is building next and the plan for the gaps — is
`docs/comparison-spark-flink-fluss.md`.

**Fixed in 0.22.2: deleted keys that came back** (found 2026-09-27 as `harness.py changes`
failing now and then on release builds). A keyed table's first tiering round on a cluster deals a
job per node, and every one of them took its file for the table's first (the table had no files
yet), so each dropped its delete markers and a view's emptied groups. The jobs after the first one
have older rows to shadow, in the first job's file: keys deleted in their part of the log came
back, and an adding-up view lost the part of an UPDATE that changed a total but not a count. Only
multi-node clusters, only the first round (or the first after a compaction left no rows), and
only what that round's later jobs held, hence "now and then". Found by keeping a failing run's
lake and comparing each file with the log segments it covers (the log was right; one file lacked
a group). `harness.py deal` does it on purpose: fails without the fix, every run (invariant 93,
`logs/round22/0.22.2-first-round-dealt.txt`).

Known limits, in the order they matter:

1. **Multi-machine runs only over the internet so far** (GitHub's runners, where a shuffle costs
   more than it saves: the guard keeps such queries on one node). `.github/workflows/cluster-bench.yml`
   and `tools/cloud/` are the kits; the owner starts them.
2. **What follows a table and can't take a row back** (windows and sessions emitted once, stream
   joins, views kept from each write's rows that keep a min or max or read other tables, streaming
   tasks) makes a change of it refused; a view that runs its query again (ADR-056, ADR-059) follows
   any change. Kafka consumers see an UPDATE's new rows, not its deletes; `ALTER TABLE` never
   narrows a type.
3. **Distributed edges:** a `LIMIT` inside a subquery over sliced data and order-preserving
   shuffles run on one node; a join with a hot key on both sides shares out only one side; key
   ranges are found from the files, not declared (a table written out of order isn't sliced by
   them); a query's own answer still passes through the coordinator's memory once.
4. **Join order is only as good as its statistics.** Distinct values come from per-table
   sketches (about 6% off; rows deleted from keyed tables stay counted), and the order the query
   wrote is the baseline to beat. Declaring files' order to DataFusion made TPC-H slower (round
   15), so an aggregation on a sorted key still hashes.
5. **Replicated acks' window.** An acked write survives any one node dying (with `--fsync`,
   followers' power loss too), but not the leader and every holder dying before the bucket has
   it.
6. **One sequencer per lake** orders commits. Attached lakes split the load across leaders, but
   there are no transactions across lakes, and `UPDATE`/`DELETE`/`MERGE` on an attached lake's
   table run only on a node of that lake (an `INSERT` works from anywhere; round 23).
7. **Memory is bounded by budgets, not by accounting.** What DataFusion counts is the big hash
   tables and sort buffers; Parquet decoding and the batches in flight are not counted, so the
   query budget defaults to a third of RAM and the hot columns watch the process's own memory.
   A lake on a local disk needs room for about four minutes of its catalog's inline writes (a few
   hundred MB under a stream of small batches); it no longer grows past that (invariant 220).
8. **Kafka's edges:** one partition per topic, no transactions, sparse offsets, consumer groups
   in the leader's memory.
9. **Streaming:** one watermark per source (not per partition or node), held by a quiet source;
   no timers or CEP, no Top-N per key by event time yet; a view's fill runs in one go on the
   leader (rows in memory); an as-of join in a view joins what the table has when the
   event arrives (Flink's temporal join waits for the table's watermark); keyed tables keep only
   their latest row, so as-of joins need a table's history kept as rows.
10. **Security:** users, roles and grants per table (invariant 176), TLS at every door and between
    the nodes (179), an audit log and quotas (180), each database under its own sign-in (240); the
    review of it all is round 37's, and an environment's node keys sealed before dev reads prod
    across servers is ADR-058's.
11. **`VARIANT` is JSON text**, not a shredded variant; `ai_*` and Flight functions call out of
    the process, so their latency is the endpoint's.
12. **Packages:** 0.22.1 is on PyPI and npm (all five platforms). Outside CI, only the owner's
    Windows machine (0.22.0 from PyPI) and the sandbox's Linux (0.22.1: the installer, the wheel)
    have run a published package; no winget or Homebrew package. The node's JSON leaves out nulls (the Python
    client puts them back; the JavaScript client doesn't yet). Only `sum` over DOUBLE is
    order-independent (not `avg`, `stddev`, …).
13. **Frames and procedures** (round 22): a Python procedure starts a process per call (a warm
    pool would take the 0.15 s away) and doesn't run on a schedule yet; the JavaScript client has
    no frame builder; `pondra run etl/` (a folder of `.sql` and `.py` files in order of what
    reads what) is next; a `MERGE` from rows sent with a request needs the leader to receive it.
    `con.sql(query)` is lazy since round 22: it runs when its rows are asked for, each time.
14. **Outside the lake** (round 23): another engine's table takes `INSERT`, not `UPDATE`,
    `DELETE` or `MERGE`; Iceberg is written as v2 only; Kafka's SCRAM-SHA-512 and TLS are built
    but untested against a broker; `CREATE EXTERNAL TABLE` isn't taken (a view over files is the
    way: `CREATE VIEW t AS SELECT * FROM 's3://…'`); Delta and Iceberg data files aren't kept in
    memory between statements (files named by URL, a glob or a folder are, by version).
15. **SQL conformance (D1):** 67% of DataFusion's sqllogictest records pass on one node (73%
    without its Spark-function files). The rest, grouped in `logs/round23/slt-1-node.json`: session
    `SET`/`RESET`/`PREPARE` (each request is its own session), `CREATE EXTERNAL TABLE` and the
    tables it would have made, Spark's function library, EXPLAIN's text (Pondra plans its own
    way), number literals typed DECIMAL (as Postgres and DuckDB do), strings read as `Utf8View`.

Good next moves: the redesign on main (below), at the owner's bar ("high quality, stable, workable,
fully featured"). No release is tagged while it runs (the owner, 11-07), rc.1 and 0.80.0 included:
first the architecture is made modular, flexible, reusable and easy to extend, swap or remove, and
proven to work; then L1 recommends the version for him to tag, and new features ship on that base.
`docs/roadmap.md` keeps the month that led here and the scorecard 1.0 waits on. Each lane is a
thread that owns its files; edit only your lane's files (the project's `designs/one-month-to-1-0.md`
lists them and each lane's numbers).

**Two branches** (the owner: the freeze 11-03 10:25 UTC, "release branch, redesign on main" 12:06;
no release for now, 11-07). `release/0.80`, cut at main 20c2732, holds 0.80 as it stands. No rc.1 or
0.80.0 is tagged for now and no new release work is done there; the owner may tag it himself later,
once the gates run again on its head. A tag names a `release/0.80` commit. Only a fix already under
way merges into it, if it is cheap, and only of this kind: a fix for a wrong answer, lost or exposed
data, or a crash or hang.

Nothing else merges there, however small: no feature, speed work, refactor or new spelling. A fix's
pull request targets `release/0.80`, says which kind it is, and still proves that no other answer
changes and no query is slower. Its lane then ports it to main in its own pull request, if the code
it fixes is still there.

Main takes the redesign, one step at a time in the order of the project's
`designs/redesign/redesign.md` (v2.1, §12); the project's `redesign-wip/lane-map.md` says which lane
takes which step or part. Each step passes its own gate before the next starts, and main stays
releasable after each. Work parked at the freeze (patches under the project's
`<lane>-wip/`) is redone on the redesigned layout, never landed as it is.

**A new SQL feature joins the random queries and gets a deep-nesting test before it merges into
main** (the owner, 11-03). Its pull request names both:
- **The fuzz:** `tools/random_sql.py` makes it among its other forms, so the nightly run checks it
  inside big queries from then on. A feature DuckDB has is matched against DuckDB. One it lacks
  (`json()`, `files()`, a macro, an AI, http or media function) must answer as it does on its own.
- **The test:** the feature deep inside a query, answering as it does alone: under many CTE layers,
  in subqueries, on either side of joins, and as the source of COPY and MERGE.

## Conventions

- Comments explain *why*, in plain English; the code shows *what*. Keep functions small.
- No new dependencies without a real reason; no new always-on services, ever.
- A new module is one line in `lib.rs`: `#[cfg(feature = "server")] mod x;`, or `pub mod x;` in the
  first block when it needs no lake and builds for WebAssembly. A new subcommand goes in `cli.rs`.
- Every new invariant gets a test in `tools/` that would fail without it.
- Docs live in `docs/`; a design change means a new ADR, not an edit to an old one.
- Backward compatibility is promised from the production-ready release (1.0) on (ADR-032 §8): the
  lake's format, SQL, the HTTP API, the clients and the command line. Before 1.0, change what makes
  the product better, and write each change in its ADR and the release notes.
- The owner's priorities, for every change: performance, simplicity, ease of use, ergonomics,
  a beautiful result, scalability, power, and versatility.
- The logo and colours come from `brand/` only; the console is extended through its registry
  (`window.pondra`), never by editing a copy of it.
- **Every new concept is an object, a part or a pattern, and passes the checks for it**
  (`designs/rules-for-new-kinds.md`):
  - An **object** has a life of its own (a table, a model). It is a `Kind` in `KINDS`.
  - A **part** lives and dies with one object (a column, a measure, a key, a link, a model's
    version or feature). It is a `Part` in `PARTS`, and its owner's lister yields it into
    `pondra.parts`.
  - A **pattern** stores nothing and is read from objects and parts (the ontology, a flow, a
    history view). It is a `Pattern` in `PATTERNS`, naming its listing function.
  - Each entry carries a one-line description and other products' names for it (`also`).
    `pondra.kinds` lists all three and the website's glossary is generated from it. `pondra.find`
    finds all of them, by their names, descriptions and `also` (`search` is ADR-051's search of a
    table's rows).
  - An object passes ten checks: (1) SQL's word, naming nothing else; (2) one registry entry, a
    catalog prefix of its own, `schema.name`; (3) the same verbs, `SHOW CREATE` running again after
    a drop, any other verb refused by name with Postgres's code; (4) its privileges asked by the one
    check, its secret parts never shown; (5) its life cycle declared in its entry (rename, drop,
    `UNDROP`, clone and `REFRESH`, deploy); (6) SQL at every door, a client verb only where SQL
    can't, `register.objectKind`, a row in the doors matrix; (7) written by the leader, free when
    unused, no service, within the bucket's limits; (8) a catalog shape older releases would misread
    waits for the format; (9) `harness.py registry` walks it; (10) a reference page.
  - Other products' words go only in `also`; Pondra's own table functions are `pondra.*`, scalar
    functions and names other engines use unqualified are not (`predict`, `nextval`, `ai_*`); named
    arguments are `=>`, rewritten by one helper.
  - A part takes its owner's verbs (`ALTER … ADD | DROP`, `COMMENT ON`), rights and life cycle,
    shows in its owner's `SHOW CREATE`, and passes checks 1, 2 and 6 to 10.
  - A pattern passes 1, 2 and 10.
  - An extension's entries also name their origin and live under `xt/{extension}/`, its files under
    `ext/{extension}/{version}/` (ADR-075), and may not take a word already used.
