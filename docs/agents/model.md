# The model in one page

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
  (`replica.rs`). The bucket gets it within about a second either way. A session's
  `SET ack = 'durable'` answers its writes once the bucket has them (`statement::run`, `App::durable`).
- **Exactly-once:** producers send `(producer, seq)` in order, one request in flight, retrying on
  any node. Retries of committed batches come back `"duplicate": true`. Streaming tasks use the
  same mechanism with a compare-and-swap (`prev`), so output and progress commit together.
- **Followers** get every change and commit streamed over `GET /cluster/log` (frames: `Start`,
  `Change`, `Committed`, `Durable`; a change takes effect at its `Committed`). They seed an in-memory
  copy of the whole catalog from their own view and keep it current from the stream (the
  "mirror"), so they see a commit within milliseconds and never ask the bucket for metadata.
  At a gap in the stream their reads stay where they were until their own view has what is
  missing; then they go on from it, and seed again (ADR-083).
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
  NULLs in the first range; a file that is all its own, `Range::holds`, has nothing sifted out). A text
  key is one too where SQL orders it by its bytes, as files do (`ranges::named`). `Spread::Ranged`: `by_range`/`ranged` trace a column back to the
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
  `{t}$deleted` (`_version` → `_old_version`); reads leave those out by a filter on
  (`_row_id`, `_version`) (`query::current`, `old_rows.rs`). Keyed tables' changes are upserts and delete markers, ids kept. Views take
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
