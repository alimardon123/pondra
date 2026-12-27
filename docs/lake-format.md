# The lake on disk: the native format, the optional open formats, and who can read and write it

A Pondra lake is one folder: a local directory (`--dir /data/lake`) or a bucket prefix
(`--dir s3://pondbucket/lake`). **Both use exactly the same layout.** Object keys in the bucket
are the same relative paths as the files on disk, and the catalog only stores relative paths. So
you can copy a lake from disk to a bucket (or back) with any sync tool, with its nodes stopped,
and it opens there as it was.

## Native first

Pondra's own format is the lake itself: Parquet files, the log tail, and the catalog that lists
them. It works wherever the binary runs: Linux, macOS or Windows, on a local or network
directory, AWS S3, Cloudflare R2, MinIO — any S3-compatible store with conditional writes.
Anyone with the binary and credentials for the bucket can use it in one of three ways:

| | How | Sees | Writes | Costs |
|---|---|---|---|---|
| **Join**: `pondra serve --dir …` (add `--reader` to only read) | The catalog in memory, kept current by the leader's commit stream; hot objects on the local SSD | Every committed write, milliseconds after the ack | Yes (`--reader`: no) | A running process |
| **Serverless**: `pondra sql --dir … "…"` | Opens the catalog in the bucket, reads the log tail and Parquet directly | Every write already in the bucket (every acknowledged write, in the default `--ack durable` mode) | `CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`: this machine does the work. The leader records it: over HTTP, through the bucket inbox if it can't be reached (`inbox/`), or this process leads for a moment if nobody does | Opening the catalog: ~20 sequential requests (30 ms on local disk, 3–6 s on R2 from this sandbox) |
| **Other engines**, through Delta Lake or Iceberg | The table's `_delta_log/` or `metadata/`, if the table publishes it — directly, or through a node's Iceberg REST catalog (`http://node:8080`, namespace `default`) | The table as of the last tiering round | Appends to an append table publishing Iceberg, through the REST catalog (ADR-028): the node takes the files a commit adds and makes them the table's own rows | Nothing extra for reading; an append is read and written once more, as a bulk INSERT is |
| **Kafka clients**, through a node's `--kafka` port | A topic per table: produce appends through the log, fetch reads the log | Every committed write | Yes | A running node |
| **Arrow Flight / ADBC clients**, through a node's `--flight` port | Flight SQL statements; `DoPut` appends through the log; `DoGet` reads SQL results or a table's log (chosen columns) | Every committed write | Yes | A running node |

**Several lakes, one bucket.** Each lake is its own prefix with its own leader. A node or a
`pondra sql` given `--attach sales=s3://bucket/sales` reads that lake's tables as `sales.orders`
next to its own (joins, views, `SHOW TABLES`). A write to `sales.orders` is recorded by the sales
lake's leader, never by ours. Nothing in either lake's layout changes: attaching is read-only
metadata access plus that leader's usual doors (HTTP, inbox).

Delta and Iceberg are **opt-in per table**: `"publish": ["delta", "iceberg"]` when creating it
(send it again to change it), or `--publish delta,iceberg` for every new table on a node.
Turning a format off deletes its metadata, so nobody reads a stale copy.

## Layout

```
<lake root>/
├── catalog/                    Pondra's catalog: a SlateDB key-value store
│   ├── manifest/               which SSTs make up the store right now
│   ├── wal/                    recent catalog commits (write-ahead log)
│   ├── compacted/              the catalog's sorted tables (.sst)
│   ├── compactions/            compaction bookkeeping
│   └── snapshot/               the whole catalog at one commit, for a reader's quick open
├── cluster/
│   ├── term/0000000001         leader election: one small object per term (put-if-absent)
│   ├── alive/0000000001        "the leader of this term is still here" (rewritten every 10 s)
│   └── left/0000000001         "the leader of this term stopped cleanly": another may lead at once
├── inbox/                      writes from machines that can't reach the leader
│   ├── bell                    touched by every writer; the leader HEADs it once a second
│   ├── <id>.files | .flush | .table   a request: a bulk INSERT's files, a log flush, a new table
│   └── <id>.out                the leader's answer (deleted by the writer, or after an hour)
├── log/<uuid>-<ms>.seg         the log tail: flushes over 64 KB (1 MB with --ack replicated),
│                               Arrow IPC stream + ZSTD (a batch of 1,024 rows or more: its numbers packed as distances,
│                               ADR-108, from format 38); smaller ones ride inside the catalog commit
├── files/                      objects put there with PUT /files/<path>: images, PDFs, models —
│                               what a table's rows point at (files('…'), file_read(path));
│                               `.versions/` keeps each file's earlier saves
├── ext/<name>/<version>/       an installed extension's file (<sha256>.wasm), which every node loads
├── stage/<user>/<job>/         a joined page's INSERT, as Parquet, before its node writes the rows
└── data/<folder>/              one folder per table (views, task outputs, a table's deleted rows
    │                           (`<name>$deleted`) and Pondra's own `pondra$…` are tables too): its
    │                           name when made, kept through a rename; a name used before gets
    │                           `<name>__N` (the table's entry records it as `folder`)
    ├── <uuid>.parquet          the table's rows (Parquet, ZSTD level 1 by default — PONDRA_CODEC=lz4
    │                           decodes cheaper; keyed tables sorted by key, with
    │                           bloom filters on the key; `cluster_by` tables sorted by those columns;
    │                           `partition_by` tables: one partition value per file)
    ├── _manifests/             append tables past 128 files: the older files' list (zstd JSON)
    │   ├── <uuid>.json.zst     a manifest: up to 4,096 files, each with its column ranges
    │   └── <uuid>.json.zst     the manifest list: each manifest with its totals and ranges
    ├── _deletes/               a data file's deleted rows, by their positions (Parquet; below)
    ├── _delta_log/             only if the table publishes Delta
    │   ├── 00000000000000000000.json … 00000000000000000010.checkpoint.parquet
    │   └── _last_checkpoint
    ├── metadata/               only if the table publishes Iceberg (format v2)
    │   ├── v<c>.metadata.json  one per version, numbered by the commit that made it
    │   ├── d-snap-<…>.avro     manifest lists, each named for what it holds
    │   ├── d-<…>-m0.avro       manifests
    │   └── version-hint.text   the newest version
    └── data/                   only while another engine's append is in flight (ADR-028): its
                                Parquet files, before the node reads them into the table
```

| Path | Format | Who reads it | Changes? |
|---|---|---|---|
| `catalog/` | SlateDB (LSM of SSTs + WAL). Keys: `t/` tables, `s/` log segments, `d/` small segments' data, `p/` producer progress (and bulk-insert jobs; `g/` the expiry of each mark, `g/{due, 20 digits}/{producer}` → its seq, and `g/~old`, the pass that keyed marks from before expiries; Kafka producers `kafka:{id}:{topic}` (`{id}/{epoch}` once a producer has bumped its epoch), consumer-group offsets `kafka-group:{group}:{topic}`, window and session emission `emit:{id}`, stream joins `join:{id}`, a view's filling `fill:{id}` (`{id}`: the view's id, its `v/` record's `id`, which a rename keeps; a view made before lake format 25 has none, and its entry's name stands in)), `v/` views (a view's `fill.upto`: the last commit its filling covers; an `EMIT FINAL` view's entry is `v/{view}$open`, the hidden table of its partial rows, with `once`: the table its groups go to, the bucket and its column, `lateness_secs`, `idle_secs`, and its emission is producer `emit:{id}`: ADR-052), `w/{id}` a session view's bound (no open session starts before it), `k/` tasks, `r/` functions and procedures (their kind, parameters, language, body, result and options: ADR-023, ADR-027), `j/` tasks on a schedule and `jt/` their last tick (claimed, then done: ADR-027), `q/` stored views, `f/` functions over Arrow Flight, `ns/` schemas, `a/` attached lakes, `e/` secrets (sealed with `PONDRA_SECRET_KEY`, AES-256-GCM: ADR-026), `o/` catalogs attached from outside (Delta folders, Iceberg REST catalogs, Kafka clusters), `fd/` feeds (a view kept from a topic; its progress is producer `feed:{view}:{partition}` in `p/`), `cm/` comments (`cm/{family}/{name}`, a column's `cm/column/{table}/{stored column}`: ADR-049), `sh/` shares (the tables each holds, as what name, which partitions, with history or not, and the recipients granted it: ADR-046), `sr/` recipients (a token's SHA-256, its end), `x/` Delta state (kept before 14e-3c, read no more: each commit says what it published, in its `commitInfo`), `i/` Iceberg state (a keyed table's; a table published before lake format 17 keeps its, read only, for the versions before its record told them), `m` the followers whose copies count (replicated acks), `n` next segment, `b` the next block of row ids (a counter of its own: ADR-029 §11), `c` commit number | Pondra | new objects only; old ones compacted away |
| `catalog/snapshot/` | zstd: every record of the catalog as the WAL files up to its mark leave it, named `{commit}-{term}-{mark}` (the mark: the last WAL file the snapshot holds; a log file holds whole values and deletes only) | a `pondra sql` read: the snapshot, with the WAL files after its mark laid over it (a gap after the mark, or more than 256 files, and the read opens the store); with no snapshot, the whole log from file 1 (ADR-111) | written by the leader while it runs: 3 s after the last try at the soonest, at once after 32 WAL files, a minute after the last at most while the catalog changes; by a one-off writer that finds 8 log files after the newest (ADR-098); the newest two kept |
| `cluster/term/` | JSON: leader address and term (empty address: a `pondra sql` write that leads for a moment; an INSERT over a lake that was left whole claims none, ADR-098) | Pondra | one new object per election |
| `cluster/alive/` | empty; its timestamp is what counts | Pondra | rewritten every 10 s by the leader; a one-off writer deletes its own when done |
| `cluster/left/` | the number of the last file in `catalog/wal/` as this term's leader left it, as text; empty when its catalog didn't close whole, and from releases before (which read only that it is there) | Pondra: followers take over at once; a `pondra sql` write goes on from that file without opening the store (ADR-094) | written once, as a leader stops |
| `inbox/` | JSON requests (a flush as its binary body), JSON answers | the leader | each request deleted once answered; answers deleted by the writer (unclaimed ones after an hour) |
| `log/` | Arrow IPC stream + ZSTD, one per large flush (rows of any tables); a batch of 1,024 rows or more has its numbers packed as distances (ADR-108, format 38) | Pondra | immutable; deleted once tiered and older than `--retain-secs`, or `--changelog-secs` if longer (the change feed) |
| `data/<table>/*.parquet` | Parquet, ZSTD level 1 (`PONDRA_CODEC=lz4\|snappy\|none`); a loaded file's Snappy chunks stay Snappy in a lake in memory or a page | anyone | immutable; replaced files deleted after `--retain-secs` |
| `files/` | whatever was put there (notebooks, SQL and Python files, data files, images, PDFs, models) | anyone | the one part that changes in place: a file is replaced only by its version (`If-Match`), never blind, so it is never cached (ADR-034) |
| `data/<table>/_manifests/` | zstd JSON: manifests (a list of `DataFile`s) and manifest lists (each manifest's path, files, rows, bytes, column ranges) | Pondra | immutable; a replaced list and merged manifests go to the table's garbage, deleted after `--retain-secs` |
| `data/<table>/_delta_log/` | Delta Lake protocol 1/2: JSON commits, Parquet checkpoints; each commit's `commitInfo` carries `pondra`: the version of ours it published (`c`), the Delta table id, the table's `made`, its schema's hash, its protocol, whether it has deletion vectors (the next commit is worked out from it and the table's record) | Delta readers | append-only; `_last_checkpoint` rewritten; last 100 versions kept |
| `data/<table>/metadata/` | Iceberg v2: metadata JSON, Avro manifest lists and manifests — one manifest per Pondra manifest, written once and named by every later snapshot. Built from the catalog's record (step 14e, lake format 17): a version's number (`v<c>`) is the commit that made it, its sequence number and its snapshot id too, unless another engine's commit named it (then its snapshot id is that engine's, kept in the record from lake format 20, as is how each version changed the table: a compaction is `replace`); its lists, manifests and the metadata a REST load reads are named `d-…` for what they hold and put once. With `PONDRA_ICEBERG_FILES=asked`, nothing is written until a client of the REST catalog loads the version. A keyed table's versions, and those a table published before lake format 17, are numbered from 1 by its `i/` state (`snap-<N>-<uuid>.avro`, `<uuid>-m0.avro`) | Iceberg readers | append-only; `version-hint.text` rewritten; last 100 snapshots kept. An outside writer's own manifest list and manifests land here too, and go with the table's replaced files after `--retain-secs` |
| `data/<table>/data/` | Parquet: an outside writer's files for its append (Iceberg's default data folder), recorded as the table's where they are (a table entry's file with `lineage`: its first row id, the commit that recorded it and its time, which give its rows' system columns: ADR-029) | the writer, then the table's readers | as the table's own files: replaced by merges, deleted after `--retain-secs`. Copied and deleted instead when views or tasks follow the table or it has a renamed or dropped column; a commit that never came, after a day (orphans) |

Not in the lake, on each node:

- **The SSD tier** (lakes on object storage only): `<temp dir>/pondra-cache-<uid>/<bucket>_<prefix>/` (0700),
  or `--cache-dir`. It holds copies of immutable objects under their lake paths, plus the
  catalog's SST cache (`….catalog`). Delete it any time.
- **Replica files** (`--ack replicated`): `….replica/<node address>/`. They hold the leader's
  changes that aren't in the bucket yet, and are deleted as soon as they are.

## Where a row is, over time

1. **Acknowledged.** The row is in the log: in `log/<uuid>-<ms>.seg`, or inside the catalog commit
   for small flushes.
   - **Default (`--ack durable`):** the ack comes once the catalog commit is in the bucket (one
     object-store write).
   - **`--ack replicated`:** the ack comes once the leader and a follower hold the write (a
     follower keeps it in a local file). The bucket gets it within about a second.
   - **Who sees it:** nodes see it within milliseconds either way. `pondra sql` sees it once it
     is in the bucket.
2. **Tiered.** Once rows commit (at most every `--tier-secs`, default 10), they are folded into a
   Parquet file in `data/<table>/`. Tables that publish get a new Delta version and a new
   Iceberg snapshot, written only from state already in the bucket. Other engines see the row
   from here:
   - ~30 ms after the ack on local disk;
   - 3–4 s on a nearby R2 bucket, 7–10 s on a far one (a few sequential bucket round trips);
   - the full head-to-head table is in `comparison-spark-flink-fluss.md`.
3. **Merged / compacted.** Later the row moves into bigger files (below). Delta records the swap
   as `remove` + `add`; Iceberg writes a new snapshot without the old files. Old files are
   deleted after `--retain-secs`.

## Changing a table

`ALTER TABLE t ADD COLUMN c TYPE` adds a column at the end of the table's definition in the
catalog; nothing already written changes. Parquet files and log segments written before read
the column as null (log rows are conformed to the current columns by name). Delta gets a new
`metaData` action; the next Iceberg snapshot carries the new schema (columns mapped by name).
`RENAME COLUMN`, `DROP COLUMN` and `ALTER COLUMN c TYPE` (a type that widens: a bigger integer,
REAL to DOUBLE, a DECIMAL with more digits) change the catalog alone too: no file is rewritten
(*Columns renamed or dropped*, below).

SQL `TIMESTAMP` columns are stored in microseconds (`Timestamp(µs)`), the unit Iceberg, Delta,
Spark and Postgres use; tables with them publish to Iceberg (`timestamp` / `timestamptz`) and
Delta (`timestamp_ntz`, with its table feature: reader 3 / writer 7; `timestamp` for
time-zone-aware ones).

## Small files, compaction and indexes

The same on local disk and on object storage:

- **Small writes don't make small objects.** A node batches everything it received into one
  flush per round. Flushes up to 64 KB (1 MB with replicated acks) ride inside the catalog
  commit.
- **Tiering** writes one Parquet file per busy table per round.
- **Append tables:** once 8 files are small, they are merged 8 → 1 (up to 4 M rows / 64 MB). A
  table has at most ~8 small files plus big ones.
- **Keyed tables** (upsert, merge, GROUP BY views) are an LSM. Each round writes a file with the
  newest version of each key it saw. Once the newest 4 generations form a run (or 8 pile up), the
  newest run of similar-sized files is merged (size-tiered, round 9):
  - going back while each older file is at most twice the size of what's newer;
  - or, under 64k rows together, any size: small generations count as one class;
  - a table whose files are unchanged for 30 s merges its newest run of small generations, under 64k rows together,
    from 2 generations;
  - delete markers are kept, so the merged file still hides older versions.

  Only when the run reaches the oldest file is the whole table rewritten. That drops deleted
  rows and rows past the table's TTL. On a 2 M-key table with 60 rounds of updates this writes
  3x less than rewriting every time.
  - A keyed table's first file drops delete markers at once (nothing older to shadow).
  - Keyed tables that publish Delta/Iceberg compact fully whenever 8 files pile up: other
    engines see them as of their last full compaction.
- **TTL** (`ttl = 'ts:86400'` on a keyed table): reads hide rows whose timestamp column is older
  than that; full compactions delete them.
- **`order_by`** (`order_by = 'ts'` on a keyed table): of a key's versions the one with the
  greatest `ts` is current (then the newest file or log row); reads, folds and compactions all
  choose so, and each file still holds one row per key.
- **Columns renamed or dropped** (round 21): a table's entry lists its columns under the names
  they were first written with (`columns`), what SQL calls them now (`names`: stored → SQL) and
  the ones dropped (`dropped`); files and log segments keep the stored names, a column added
  again under a taken name is stored as `name~2`. Delta publishes such a table with column
  mapping by name (each field's `delta.columnMapping.id` and `physicalName`; the `columnMapping`
  table feature), Iceberg with field ids by stored position and a name mapping to the stored names.
- **Tables renamed** (round 26, `ALTER TABLE … RENAME TO`): the entry moves to the new name and
  keeps its `folder`, so the files, manifests and Delta and Iceberg copies stay where they are and
  other engines keep reading them (Iceberg through the REST catalog by the new name). A table made
  under a name whose folder is taken gets `<name>__N`. An entry without `folder` (every table made
  before round 26) uses its name.
- **`NOT NULL` and `DEFAULT`** (round 26): a table's entry lists its `not_null` columns (a key's
  are among them) and its `defaults` (SQL expressions); every door checks and fills them.
- **Iceberg field ids in Parquet** (round 26): a column's field id (its place among the stored
  columns, from 1; system columns from 1,000,001) is in the schema of each Parquet file written
  since, so readers
  that resolve columns by id (Polars' `scan_iceberg`) read them.
- **Retention:** replaced files and consumed log objects are deleted after `--retain-secs`.
  Objects no commit ever referenced are deleted after a day.
- **The run log** (`pondra.runs`, ADR-027) is a keyed table of the lake's own, `pondra$runs`
  (a `$` in the name keeps it out of listings): a row per run (a procedure call, a task's
  tick, a view's filling), keyed by run id,
  written by every node as one producer each; rows go after `PONDRA_RUNS_DAYS` (30) by its
  `started` column's TTL. It is made the first time a node has a line for it. Its columns grow
  at the end, once, as a newer build first writes to it.
- **Skipping data:**
  - every append-table file's column ranges (its first 32 columns), kept in the catalog or its
    manifest: a query skips whole manifests, then files, before opening any Parquet footer;
  - `partition_by` (a column, or year/month/day/hour of a timestamp): every file holds one
    value, so a filter on it skips all other partitions' files;
  - Parquet min/max statistics per row group and page (a row group holds at most a million rows
    and 64 MB as the writer counts them, about 40 MB written: a scan holds a row group's columns
    while it decodes it);
  - keyed tables sorted by key, with bloom filters and small row groups;
  - a bloom filter for each plain column a `CREATE INDEX` names, in files written while the index exists (ADR-137);
  - the words of each text column an index names `USING gin (c gin_trgm_ops)`, in such files: lists between a file's row groups, which
    its footer's key `pondra.words` places and another reader passes over (ADR-138), and which names under `none` the
    columns asked for that got no lists (ADR-139);
  - `"cluster_by": ["col"]` on append tables: every file sorted by those columns. Measured with
    8 M rows: one-user queries 6.4x faster, ranges 11x; full scans 0.6x
    (`docs/adr-009-native-first.md`).

- **Table metadata that stays small** (append tables): a table's catalog entry lists at most
  128 files. Past that, all but the newest 64 are sealed into manifests (up to 4,096 files each)
  behind one manifest list. Small files of a partition are merged before they're sealed, and
  small manifests are merged 16 at a time. A table of a million files commits a ~19 KB entry, as
  fast as a table of ten (`tools/metadata_bench.py`).

- **Iceberg scans planned on the server** (step 14c): a client that plans on the server is answered from the
  catalog's record of the table's files, pruned by its filter, in pages of 10,000; each node keeps the files of
  the versions it planned, a version its stamps tell read from the record alone (no Iceberg object made or read for
  it). Measured with 100,000 files and 1,000 versions (`tools/plan_bench.py --iceberg-files unpublished`, 12-07,
  the table served from its record, local disk): the whole plan, 11 pages, in 0.57 s warm and 0.85 s on a
  restarted node, where PyIceberg 0.12 reading the manifests itself takes 1.88 s; a filtered plan (5 files) in
  2.8 ms. Our own planner on the same table (`EXPLAIN SELECT *`) takes 1.5 s warm and 1.7 s cold. PyIceberg
  planning on the server takes 2.3 s end to end, most of it its own parsing of the 101,000 tasks. A commit writes
  nothing (0 objects a version). A client that plans itself (DuckDB, Spark, Trino) loads the table: the first load
  of a version writes its manifest lists, manifests and metadata once (226 objects, 14.9 MB here), in 0.78 s; a
  load after a restart finds them there and writes none, in 0.63 s; a warm one takes 2 ms. On S3-compatible storage
  with R2's latency (`tools/sim_r2.py`, 100 versions), plans take 0.49 s warm and 1.13 s cold, filtered 2.5 ms; a
  first load 5.8 s, one after a restart 1.0 s.

**Deleted rows are positions** (round 28, ADR-029 §4). A file's record lists the Iceberg
position-delete files that name it (`deletes`: Parquet files of `file_path` and `pos`, Pondra's own
under `data/{t}/_deletes/`, other engines' where they wrote them) and how many of its rows they
delete (`deleted`). Reads skip those rows by Parquet row selections; a file a tenth deleted is
rewritten without them. A replaced file's delete files go with it after the retention period,
unless another file still names them (`garbage_deletes`); its record stays while it does
(`replaced`), so a writer's change planned before the rewrite can be carried over by row id. An
upsert table that publishes keeps its older versions and delete markers as positions too
(`shadows`). They are published as Iceberg delete manifests and Delta deletion vectors.

Not there yet: clustering across files (Z-order / Hilbert), merging files once they're sealed.

## Reading it with other engines

Only for tables that publish (see above). Point a Delta reader at `<lake root>/data/<table>`, or
an Iceberg reader at `<lake root>/data/<table>/metadata/v<N>.metadata.json` (N is in
`version-hint.text`). `tools/open_check.py` compares eight readers against Pondra's own SQL (the six below, plus
PyIceberg and DuckDB through a node's Iceberg REST catalog); `tools/demo_lake.py` the six:

```python
# Delta: delta-rs and Polars
import deltalake, polars as pl
opts = {"AWS_ENDPOINT_URL": "https://<account>.r2.cloudflarestorage.com", "AWS_REGION": "auto",
        "AWS_ACCESS_KEY_ID": "...", "AWS_SECRET_ACCESS_KEY": "..."}
deltalake.DeltaTable("s3://pondbucket/lake/data/events", storage_options=opts).to_pyarrow_table()
pl.read_delta("s3://pondbucket/lake/data/events", storage_options=opts)

# Iceberg: PyIceberg (on R2, use the fsspec file IO: pip install s3fs) and Polars
from pyiceberg.table import StaticTable
meta = "s3://pondbucket/lake/data/events/metadata/v42.metadata.json"
StaticTable.from_metadata(meta, properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
    "s3.endpoint": "https://<account>.r2.cloudflarestorage.com", "s3.region": "auto",
    "s3.access-key-id": "...", "s3.secret-access-key": "..."}).scan().to_arrow()
pl.scan_iceberg(meta, storage_options=opts).collect()
```

Through the REST catalog, no paths at all:

```python
from pyiceberg.catalog import load_catalog
cat = load_catalog("pondra", type="rest", uri="http://node:8080", token="<read token>")  # (on R2, add the s3.* properties above)
cat.load_table("default.events").scan().to_arrow()
# DuckDB: CREATE SECRET t (TYPE iceberg, TOKEN '<read token>');
#         ATTACH 'pondra' AS p (TYPE iceberg, ENDPOINT 'http://node:8080', SECRET t);  -- no tokens: AUTHORIZATION_TYPE 'none'
#         SELECT count(*) FROM p.default.events;
```

```sql
-- DuckDB (delta, iceberg, avro and httpfs extensions)
CREATE SECRET (TYPE s3, KEY_ID '...', SECRET '...', ENDPOINT '<account>.r2.cloudflarestorage.com',
               REGION 'auto', URL_STYLE 'path');
SELECT user, sum(amount) FROM delta_scan('s3://pondbucket/lake/data/events') GROUP BY user;
SELECT count(*) FROM iceberg_scan('s3://pondbucket/lake/data/events/metadata/v42.metadata.json');
```

Spark, Databricks, Trino and Athena read the same folders through their Delta or Iceberg
connectors (register the table's location or metadata file). Spark 4 and Trino are tested
(`tools/upgrade_check.py`); Trino reads through the node's Iceberg REST catalog, not the Delta
folders, since its Delta reader doesn't take deletion vectors kept inline. Every engine named here
reads ZSTD, the default codec; Trino and Athena don't read LZ4_RAW (`PONDRA_CODEC=lz4`). Keys, prices
and times are often bit-packed (Parquet's `DELTA_BINARY_PACKED`, ADR-097, and in a file loaded whole too, ADR-129): with Spark, use
Iceberg 1.10 or newer; an older one refuses such a column until `read.parquet.vectorization.enabled` is false.

Rules for outside readers:

- **Write through Pondra.** Pondra owns the folder: write through a node or `pondra sql`, or
  append through the node's Iceberg REST catalog (Spark, PyIceberg, Trino). Never commit to the
  metadata folder behind its back: its catalog is the truth, and a version it didn't write would
  be overwritten by its next.
  - On R2, PyIceberg writes its files with its fsspec file IO (`"py-io-impl":
    "pyiceberg.io.fsspec.FsspecFileIO"`, `pip install s3fs`); pyarrow's multipart upload is
    refused there.
  - A table made with its first commit (a staged create: Spark's `CREATE TABLE … AS SELECT`,
    PyIceberg's `create_table_transaction`) is Pondra's `CREATE TABLE` from the schema, spec,
    order and properties it commits, then its files taken as an append's are; if they can't be
    taken, the table is dropped again. It keeps the uuid the engine was given.
  - A rollback through the catalog (Spark's `rollback_to_snapshot`, PyIceberg's
    `manage_snapshots`) is taken as Pondra's `RESTORE TABLE … TO TIMESTAMP AS OF` that snapshot's
    time: the table as it was then, which includes any rows committed by then that its files didn't
    hold yet (the view follows tier rounds).
  - A replace of the table (Spark's `REPLACE TABLE`, `CREATE OR REPLACE TABLE … AS SELECT`) is
    Pondra's `CREATE OR REPLACE TABLE` of the schema, spec, order and properties it makes current,
    its new table filled with the engine's files before it takes the table's place in one commit;
    the old one is set aside as a drop sets it, so `UNDROP TABLE` brings it back. It keeps the
    table's uuid. Files whose field ids aren't the ones Pondra gives the new table's columns are
    copied by column name.
  - An expiry of snapshots or a change of partitioning is refused, naming Pondra's way: the lake's
    retention (`--retain-secs`), the `PARTITION BY` it was made with. Another engine's compaction
    is refused too: Pondra merges its tables' files itself.
  - Today the node reads an appended file's rows and writes them into the table again.
    ADR-029 (proposed) would take the files as written and only commit them.
- **Latest version, plus the history still there:** the Iceberg metadata lists the snapshots from
  the last one that let a file go (a merge, a rewrite) on, so each one listed reads by its id; the
  files of older ones stay for readers already reading them until `--retain-secs` (60 s by
  default) passes. The Delta log lists 100 versions, and files replaced by compaction are deleted
  after `--retain-secs`, so its time travel further back than that fails.
- **Types:** Int32/64, Float32/64, Utf8, Boolean, Date32, Binary and Decimal128 in both formats;
  Int8/16 in Delta only. A table with any other column type isn't published in that format (yet).
- **Keyed tables** are published when one file holds one row per key: after each compaction.
- **Partitions:** a table's `PARTITION BY` (one column, as is, or a date or time column by a time
  transform such as `day`) is published as its Iceberg spec. Engines also prune with Parquet
  statistics and, for keyed and clustered tables, bloom filters and sort order.

Plain Parquet readers can also read `data/<table>/*.parquet` directly. They see every file,
including replaced ones in their grace period and, for keyed tables, older versions of a key.
Only the catalog, the Delta log or the Iceberg metadata gives the right answer.
