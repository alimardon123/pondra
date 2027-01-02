# Writes and DDL

The invariants to read before changing writes, changes, DDL, the registry of kinds, sequences, indexes, constraints, COPY (`write.rs`, `ddl.rs`, `change.rs`, `objects.rs`, `seq.rs`, `index.rs`, `constraints.rs`, `copy.rs`, `defaults.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

20. **A write to an attached lake is recorded by that lake's leader** (`write::deliver`), never
   by ours: our catalog never lists another lake's files.
23. **Stored columns only grow, at the end** (`write::create_table`), and every read of log rows
   goes through `query::conform` (by name; missing → null). Never read segment rows with the table
   schema without conforming them: rows written before an ALTER have fewer columns. A rename or
   drop changes `names`/`dropped`, never `columns` (invariant 74).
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
64. **`INSERT … VALUES` goes through the log** (`write::through_log`): a Parquet file per INSERT
   piled up (200 one-row INSERTs, 215 files), and a bucket bills and rate-limits every object.
   Bulk `INSERT … SELECT` still writes Parquet itself (`harness.py files`), once its rows are more
   than a few (626).
70. **`pondra sql` takes a block of row ids from a reachable leader before a bulk INSERT writes**
   (`write::reserve`): unstamped files are rewritten by the leader to add them, which made loading
   TPC-H 4× slower on round 19 (`harness.py files`: the leader writes nothing but its commits).
74. **A column keeps the name it was first written under** (`TableMeta::columns`); SQL's names are
   `names` and `dropped` over it (`TableMeta::logical`). Everything users write goes in by SQL's
   names and into the log by stored names (`log::pack` → `to_stored`), and a name SQL no longer
   knows is refused or left out (invariant 654) — never taken for the column now stored under it
   (`harness.py columns`: the writer from before the rename). Reads alias stored to SQL names in one place
   (`query::named`, also on every node of a spread query); key ranges and file statistics stay
   in stored names (`ranges::named`).
75. **A column's type changes in its entry alone only where it widens** (`ddl::widens`), or where its rows already read as the new
   type (`ddl::reads_as`): every file already written must read as the new type. Any other `ALTER COLUMN … TYPE` writes the table
   again (`replace::retyped`): no file of the old type is in it. Delta readers learn renamed columns from column mapping declared as the
   `columnMapping` table feature (reader 3), never reader version 2 alone: delta-rs's pyarrow
   reader ignored version 2 and read renamed columns as null (`harness.py columns`).
99. **Nothing writes into a lake but its own catalog's writers** (`copy::copy_to` refuses a target
   in this lake or an attached one; `CachedStore::outside` and `delete_stream` refuse writes and
   deletes under a lake's prefix, whoever asks). `harness.py outside`: "…never into a lake, not
   even by the node's owner"; `clouds`: "COPY … TO into the lake: refused".
104. **Each kind of catalog entry has a prefix of its own** (round 23: `o/` catalogs attached from
   outside, `fd/` feeds, `e/` secrets; `f/` is the functions'). A scan of one prefix must never see
   another kind: feeds under `f/` broke `/functions` ("missing field flight"). `harness.py kafkas`:
   "…its feed kept apart from the lake's functions". A prefix that isn't a kind's is registered by the module
   that owns it (`records::Prefixes`, beside its key functions), and the registry refuses one that starts
   another when it is built (`records`' tests); an installed extension's records go under
   `ex/<extension>/` (`records::of_extension`). `pondra.prefixes` lists them all. `harness.py registry`:
   "every key of a lake that made every kind is under a registered prefix".
125. **A change to another lake's table is its leader's, with everything it reads that the leader
   can't read sent along** (`change::for_leader`: this lake's tables, files here, the session's
   temporary tables, as `__sent_N`). `harness.py across`: that lake has tables of the same names
   with other rows, so a relation not sent reads the wrong rows. That leader carries it out as its node, so what the
   caller may do is asked here: another table of that lake is left to it only where the caller reads all of it, and is
   read here by the caller's grants otherwise (test: 530's).
127. **A folder named relatively is where the node runs, made absolute** (`ddl::full`: canonical if
   it exists, otherwise absolute with `.` and `..` removed, since object stores refuse them).
   Delta and Iceberg tables written to one (`write_delta("out/x")`) and read back
   (`read_delta`, `read_iceberg`, `delta_scan`), and an Iceberg `location`, are always absolute.
   Tested by `harness.py names`.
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
173. **One listing of what a lake holds** (`ddl::listed`): `pondra.tables` (the shell's `.tables`,
   `SHOW VIEWS`, `SHOW MATERIALIZED VIEWS`) and the console's `/objects` are built from it, so a
   table, a view, a materialized view (and its `_final` table) and an external table are called the
   same everywhere; `information_schema.tables` stays as the standard has it (a materialized view a
   `BASE TABLE`), for the tools that read it. `harness.py external`.
189. **SQL's CREATE TABLE refuses a table that is there** (`write::there`, 42P07), unless `IF NOT
   EXISTS` (left as it is: no rows added) or `OR REPLACE` (invariant 425). Only `POST
   /tables/{name}` may be sent again (it may add columns at the end). A statement's definition carries its job
   (`TableMeta::made_by`), so two statements making one name at once, on two nodes, never share a table: the leader
   refuses the second 42P07 (`IF NOT EXISTS` takes it for the table that is there: `write::raced`), and only that
   statement's own retry is let through. Before, the second's rows went into the first's table.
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
234. **A sequence's values are durable before any is handed out, and only the sequencer moves it**
   (`seq.rs`, `sq/{name}`): `nextval` takes a block in a commit of the sequencer's own (`Flush::sequence`,
   `seq::Held`), answered once durable, so a value given out is never given again, through a
   leader's kill too. Every sequence op takes a log number of its own (`*next += 1`), which is the
   sequence's `version`: a node's block from before a change (`ALTER`, `setval`, a rename) is told
    apart by it and dropped. A commit that only takes blocks is quiet (invariant 224). A
    DEFAULT's for rows of `VALUES` are taken in the rows' order before they are written (`write::whole_rows`,
    `seq::taken`), and a `currval` or `lastval()` in them answers by its place among those (`seq::places`). A query's
    calls of one sequence take a number each, row by row, those in rows of `VALUES` too
    (`numbers_in_turn.rs`: DataFusion runs equal calls of a step once, so two were given one number, and a `VALUES`
    with a call in it as one-row queries at once). Rows under an ORDER BY are numbered in its order, and those a LIMIT
    drops take none (`numbers_in_order.rs`; `tests/forms/numbers_in_turn.slt`). An identity column owns its sequence,
    which goes with it; `ALWAYS`
   refuses a value given or set at every SQL door (428C9); loading doors (JSON, Arrow, Kafka,
   Flight, `COPY`) keep a given value, as Postgres's `COPY` does. `harness.py sequences`: with the
   numbers shared, "…RESTART…" hands out the old block; "after the leader is killed…" checks no
   value comes twice. A transaction's `TRUNCATE … RESTART IDENTITY` numbers its rows by its own copy of
   the counter, one such transaction at a time (`txn::restarts`), and its COMMIT carries the copy: the
   leader moves the counter past those rows before the commit (`seq::cleared`: a stop after it leaves a
   gap), and back to them after it, before the transaction's locks go (`txn::commit_here`).
235. **An index is an object, never a promise of speed** (`index.rs`, `ix/{schema.name}`): `CREATE
   INDEX` keeps its definition (keys over stored column names, so a rename is followed), and says in a
   notice what each file written from then on carries for it: a Bloom filter for a plain text or
   whole-number column (`index::built`, ADR-137), nothing for the columns whose ranges already serve, an
   expression, JSON or another method, said by name; a file written before, or with no index, is the
   same bytes as before (`index::built`, `parquet::indexed_writer`), and shares the
   relation names of tables, views and sequences (`ddl::unclaimed`, `seq::relation`). It goes with
   its table, and with a column it names (`index::follow`, after `objects::follow`). What would be
   a promise (`USING hnsw | ivfflat | bm25`) is refused by name until it is kept; `CREATE UNIQUE
   INDEX` on columns is a UNIQUE constraint (invariant 236), on anything else refused.
   `harness.py registry`: an index through a column's rename, a table's rename and drops; refusals.
236. **A UNIQUE holds because only the leader's check writes its table** (`constraints.rs`, ADR-057):
   every SQL write that may give an enforced UNIQUE a value goes to the change path (`write::changes`; 664 for the others),
   whose `constraints::check` runs under the lake's lock against the table at `visible()`, and the
   sequencer takes that table's rows only from a flush the change path made (`Flush::checked`,
   never sent between nodes; the sequencer's check, `log::commit`). The other doors refuse the table by name. A
   UNIQUE added to a table is committed before the rows there are checked (with one flush through
   the sequencer between, so those sequenced before it are in), and put back if two share a value.
   Without `checked`, an `ALTER TABLE … ADD CONSTRAINT` raced by a node that hadn't seen it would let
   a duplicate in (no test reproduces that race yet). `harness.py constraints`: three nodes inserting
   the same 40 values at once, 40 go in (more without the lock); every door; ADD over duplicates;
   `CREATE UNIQUE INDEX`; the Postgres catalog.
668. **A UNIQUE over expressions, or for some rows, is checked by its computed columns, never by the columns they read** (`over.rs`,
   ADR-189). A part that is no column alone stands among its columns under a name no column has, which says how it is worked out, and is
   NULL in a row out of its WHERE. What trusts a UNIQUE's columns asks `is_plain_unique` (a FOREIGN KEY's parent, a fact of the table). What
   looks for who holds a value takes each column by its name (`over::column`, `over::rows`) or says it over the table's row (`over::on`),
   and narrows by one of the table's only where a part holds its value (`over::alone`). Its value is the same in any session's zone, and
   says when two are one: what isn't so is refused (`over::planned`). `cargo test --lib a_unique_over_expressions_holds_whichever_way_a_row_comes`, `tests/forms/unique_parts.slt`.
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
287. **SQL's INSERT writes only into a table that is there** (`write::is_there`, `no_table`: 42P01, "no table
   x"), as Postgres and DuckDB refuse it: in `on_node_listed`, looked at again once a follower holds what
   its leader had (`seen_here`), and in `write::by_inbox`. `CREATE TABLE … AS SELECT` defines its table first;
   `POST /insert/{t}`, the bulk door, still makes one (`record`). A file, another engine's attached table
   and a name this lake can't resolve go on to their own paths. `harness.py objects`: "an INSERT into a
   name no table has is refused…"; `doors`: "an INSERT into no table, 42P01" at every door;
   `history_check.py`: "an INSERT under a renamed table's old name is refused…".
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
337. **A file is loaded into a table once a version, and its record lands with its rows** (`copy.rs`,
   `adopt::file`, `log::Filing::also`): `COPY INTO t FROM '…'` loads each file under the job
   `load:{table, file, version}` (an e-tag, else size and time), so the bulk path's job mark keeps a
   retry, a second statement and a failover to one load; the record `ld/{folder}/{sha256(file)}` is
   written in the commit that records the file's rows, and the old version's job mark deleted there.
   Records follow the table's folder through renames, drops and clones, and go 64 days after their load
   (`PONDRA_LOAD_RETENTION_SECS`). Small files that read alike land in one commit,
   each with its own mark and record, all or none (invariant 630). `harness.py loads`.
395. **RETURNING answers the rows the write worked out, never rows read back** (`returning.rs`: `wrote`
   from `write::run_listed`, `txn::autocommit_as`, `insert_as` and `txn::statement`). A change the
   leader would work out (`write::changes`) runs as a transaction of its own (`txn::alone`) in the
   caller's session, so its rows are worked out where they are answered and land in one commit. Its
   job names that commit (`Commit.job`), never the transaction's id, which owns its locks. Everything
   that refuses is checked before the write: the table, the items (42703), and SELECT on the table
   (42501). A job sent again is refused 55000, never answered with no rows. `harness.py returning`:
   "a job's INSERT … RETURNING into a UNIQUE table and a keyed one, sent again: refused 55000, not
   23505" (55P03 with the job as the transaction's id), "a user granted INSERT but not SELECT…".
420. **A `CREATE TABLE … AS SELECT` that fails leaves no table** (`write::run_listed`, `Undo`; `create_as`, which `pondra sql` takes through the inbox too). Its table
   is made first (`Stmt::Define`), so an INSERT of its rows that fails, for any reason, drops it, purged, before the
   statement answers, and the answer stays the statement's own error, unless another try of the statement
   filled the table and was answered: then the leader keeps it (`ddl::undo_leaves`, asked with its appends held) and this try is a
   duplicate. So that the job's rows can only be in this table, none is made for rows that are in already (`TableSpec`'s
   `fills`, `rows_let_go`). A request stopped before the INSERT answers
   (the memory watch drops its future: invariant 417) drops it from `Undo`'s `drop`, as its caller. Left there, the
   user's next try of the fixed statement was refused 42P07. It drops only its own table (`write::drop_made`: the
   name's `made_by` is its job), never one another statement made under the name meanwhile. `harness.py objects`: "a
   CREATE TABLE … AS SELECT that fails leaves no table…" (the old build kept it after a cast's 22P02 and after the
   watch's stop), "two CREATE TABLE of one name at once, on two nodes…".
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
427. **The names 1.1 needs are refused now** (`ddl::database_name`, `lake_files::under_files`): a database's name never
   starts with `_` (42602: `_pondra` is the server's own folder, and `ddl::lakes_in` skips `_` folders), and a lake
   file's path never has `~` or `Shared` as its first folder, with or without a leading `/` (0A000: they are the
   workspace of 1.1, ADR-054), at every caller (`PUT /files`, `CALL run`, `files()`, a page, git folders). A database
   server's errors carry `x-pondra-sqlstate` as a node's do (`server::error_response`). `harness.py server`, `files`,
   `workspace`; `cargo test --lib lake_files:: ddl::`.
476. **An INSERT without a column list takes the order it was placed by to the leader** (`log::placed_for`). Each node fills
   such an INSERT by its own catalog (`write::in_sql_order`), which follows the leader's a moment late, so a node that hadn't
   seen `ALTER COLUMN b FIRST` yet filled the old order. Its rows (`log::Part::placed`) and files (`write::Files`) carry
   `TableMeta::placed` (the stored columns in SQL's order: a move, an added or a dropped column changes it, a rename doesn't),
   and the leader refuses them with 40001 when the table's is another (`Ack::moved`, `write::record`): run again, by the new
   order. A page's staged INSERT sends its own (`writer::insert_staged`). Named columns carry none (11-03 audit M9).
   `cargo test --lib store::tests::placed`; `harness.py colorder`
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
   `dropped_by` is the statement's user from a follower too, which tells its leader who asked (`write::ddl_for`); a leader
   takes that name from a node alone (`Principal::a_node`), never from a caller's own request.
   `cargo test --lib undrop::`, and the sim's `what_a_followers_statement_drops_is_kept_as_its_users`

498. **A change in the feed names the user whose statement made it (`_changed_by`), or NULL where its writer said none; never
   another user's** (`query::tail_by`, `change::feed`, ADR-080). The test that fails without it is
   `the_change_feed_names_who_made_each_change` (`cargo test --lib the_change_feed_names`).

503. **What one statement changes is one commit, or nothing** (`txn::kept_whole`): `DROP TABLE a, b`, an ALTER's actions, a
   `RETURNING` its rows refuse. Where one of the changes can't be kept until a COMMIT (SET NOT NULL, a constraint, a view's DROP),
   they run one by one, each under its own mark (`{job}#ddl{i}`, `{job}:{i}`). A job's commit that changes more than rows leaves
   `txn:job-{job}:`, so the statement sent again is known, whether what it dropped is still gone or was made again since; one that
   ran one by one is run so again (`write::ran_apart`). `cargo test --lib each_ddl_of_a_statement_has_its_own_mark`
504. **Every word of a write statement is carried out or refused by name (0A000)** (`rules/said.rs`): it takes each of
   sqlparser's statements apart with no `..`, so a field sqlparser learns later doesn't build until it is read. `DELETE … LIMIT 1`
   was read as `DELETE …`, and deleted every row. `cargo test --lib rules::said::`, `tests/forms/writes.slt`
530. **A sequence is moved by the lake it is in, and a table of an attached database takes that database's numbers**
   (`seq::Meant`, `seq::attached`). A row filled here for `b.t` has its DEFAULTs and identities by the names their sequences
   have here (`nextval('b.public.t_id_seq')`, in full, as a schema here may be called `b` too: `seq::in_full`), so
   `seq::next` alone finds the lake: its record, its leader (or whoever leads it for
   the moment, `write::sequence_there`), its block, and the caller's grants on `b.t`. What fills such a row reads its DEFAULTs
   off `seq::attached`'s entry, or through `defaults::Node::of_database`: off the plain entry, they would move this lake's
   sequence of the name, silently. A change sent to that database's leader names its sequences as it knows them, once the
   caller's grants here let it move each; one of this lake's in it is refused (`seq::for_its_leader`). `cargo test --lib node::tests::an_attached_databases_table_takes`,
   `seq::tests::another_databases_sequences`; `harness.py schemas`, "an INSERT into an attached database nobody leads…".
535. **An `ADD COLUMN` that gives the rows there a value gives it to every row, those on their way too, and so does an `ALTER COLUMN … TYPE`
   written again** (`TableMeta::filled`,
   ADR-090). A file without the column reads as NULL in it, so a row shaped before the column came would have no value for
   good: the entry's id of its last such column is one of the ids a write's rows are held to (`TableMeta::rule_ids`), and one shaped
   under another is sent again or refused (40001), another engine's commit too (`adopt::Commit::filled`). The column goes into
   the entry alone only where the table has no row with its appends held (`defaults::unwritten`), at a transaction's COMMIT too.
   A transaction gives the rows there the value itself, in an UPDATE of its own (`txn::filled_kept`), and its COMMIT is refused
   where a row came, changed or went since the commit it read them as of (`ddl::Filled::read`).
   By itself, a table with rows is written again, as for `ADD PRIMARY KEY`, and none of them is lost: a row that came since the copy's
   commit refuses the replace though the log let its segment go (`replace::written_since`), and so does another table in its place
   (`Rewrite::of`); each run copies under a job of its
   own, so a statement sent again finds no set of its first run's "written already", in a table that is gone (`replace::run_of`);
   and the rows read are the lake's, not a session's temporary table's of the name (`temp::aside`).
   `cargo test --lib an_added_columns_value`, `a_part_checked_against_other_rules_is_stale`, `a_row_written_during_a_long_copy`,
   `an_alter_sent_again_after_its_copy`, `a_table_replaced_while_it_was_copied`, `a_table_made_again_keeps_its_own_rows`, `tests/forms/add_column.slt`, `tests/forms/fill_in_transaction.slt`
518. **A script sent again under its job repeats nothing** (`write::run_once`, ADR-088). Every statement of a job its client named
   (`store::client_named`) leaves a mark and is asked for it before it is planned: one that changed no row, or made or altered a
   table, a mark of its own after it (`leave_mark`), since the statements after it may have written what it would now take; a
   script's transaction `txn:job-{job}:` in its commit, or by itself when it changed nothing (`txn::begin`, `Txn::again`). A
   statement with no job, or a client's own `auto-…` one, pays nothing for it.
   `cargo test --lib a_script_sent_again_under_its_job_repeats_nothing`
528. **Files written for a table are recorded into that table, or the write is refused (40001)** (`store::Itself`,
   `write::Files::go_into`): an INSERT … SELECT, a COPY and an Iceberg append write their files outside the lake's lock, for
   minutes, and a SWAP, a RENAME or a DROP and CREATE may give the name to another table meanwhile: the rows went into that
   one, or their files lay in a folder of no table for the sweep. A table is itself while its making, its columns' marks and
   its folder are the same; its rows and options may change. `cargo test --lib a_bulk_write_goes_into`.
550. **A change is written whole or not at all, and answered as what it was** (`log::Flush::checked`, `change::landed`, ADR-092):
   the sequencer refuses a checked flush for any one of its parts, and a change it refused is 40001, never "written". An append's
   flush keeps its good parts. `cargo test --lib a_change_the_sequencer_refused`.
551. **A write's rows are worked out under locks that hold them, or by the table's leader** (`locks::Wide`, `write::by_leader`): an
   autocommitted UPDATE, DELETE or MERGE of over `LOCK_MAX` rows, and every one of another database's table, is sent as the
   statement (`Request::Change`), never as rows made from a read point. With it go its session's settings that say how it is planned
   and the order its values were put in the columns by (`change::Asked`), so the leader works out what its node would have.
   `cargo test --lib two_changes_of_one_row_at_once`, `a_change_sent_to_its_leader_is_its_sessions`.
552. **Rows made for one table go into no other that took its name** (`Src::for_table`, `Src::takes`): every autocommitted write says
   whose rows it made, and runs again when the sequencer has another there. `TableMeta::whose` is the table's `marks` and the
   commit it took its name in (`held`): swapped away and back while a change read, it is the same table, and the rows may be the
   other's. A transaction's rows as well (`txn::Read`). `cargo test --lib rows_go_into_no_table_that_took_its_name`.
553. **Rows say every check they passed, and a check that says it holds, holds** (`TableMeta::against`, `Part::held`,
   `write::Checked`, `constraints::held_from_now`): EXPECT's and links' ids, and one number for the CHECKs, NOT NULLs and VARCHAR(n) lengths
   (`held_to`, a length as `name\x01varchar(n)`). The leader
   refuses rows that passed others (40001). A check is put in the entry first, and the rows there are counted once the flushes before
   it are in, as of a moment taken then, never one from before; it comes off where they break it or the ALTER is stopped (`constraints::kept_while`).
   `cargo test --lib a_part_checked_before_a_check`, `a_check_added_beside_a_load`,
   `a_row_that_lands_before_a_rule_is_kept_is_looked_at`, `a_check_whose_alter_is_stopped`.
537. **No commit leaves a child row whose enforced key no parent row holds** (`Part::parents`, `Written::let_go`, `Flush::children`, `links`): each side says up to which commit it read the other, and the sequencer, which orders every flush, sends back the one whose other side moved. A key made in a transaction is in no entry before its COMMIT, which proves it over both tables and its own rows (`links::proved`), says it read them whole (`Flush::children`), and writes the key and its parent's mark in one flush: the rows sequenced after it are held to them while it is still on its way (`Acked::coming`), when the catalog doesn't say so yet. A key is made with its parents' appends held, and marks them (`links::marked`). A door's rows, a bulk write's files and a COMMIT are looked up again by the node itself (`writer::looked_again`, `links::files_met`, `links::again`), from the parents as they are then, never sent again as they were. A row a change leaves with the key it had is asked of no parent (`links::Had`, as in Postgres): its old version names the parent until the new one, in one commit, does.
   `cargo test --lib a_childs_insert_and_its_parents_delete_never_both_land`, `an_update_asks_a_parent_only_for_the_keys_it_changes`, `a_flush_that_looked_in_a_child_goes_back`, `a_key_made_while_its_parent_loses_rows`, `a_doors_rows_are_looked_up_again`, `a_childs_row_and_its_parents_delete_never_both_land`.
538. **A statement and everything its FOREIGN KEYs' actions change are one commit** (`links::follow`, `txn::acted`): the actions run in the statement's own transaction, on whichever node runs it, never in `change::run`, and a write that can't run them is refused by name while a row needs one (`Kept::unrun`). A row that comes to the child after an action read it sends the statement round again (40001, `LetGo::ran`), never past it.
   `cargo test --lib a_delete_takes_its_children_with_it_in_one_commit`, `a_cascade_is_undone_whole`, `restrict_is_looked_at_before_the_actions_and_no_action_after`, `a_child_that_comes_as_its_parent_goes`.
539. **Every way rows enter a child or leave a parent is checked, or refused by name, and one list in the tests names them** (`TableMeta::kept_for`, `links::in_no_key`, `rules::checked`): the doors, SQL's writes, TTL, swaps, replaces, clones, UNDROP, a branch's REFRESH, other engines. A new way joins the list.
   `cargo test --lib every_way_rows_enter_a_child_or_leave_a_parent`.
561. **A keyed write's keys are looked up again when rows came in after they were** (`log::Looked`, `Src::keys`, `Ack::met`,
   `log::met`, `txn::insert_as`, `txn::Tried::Met`): an autocommitted INSERT, UPDATE or MERGE says the commit its keys were looked
   up as of; the leader refuses its rows, unwritten, when a row of the table came after that commit (one under a key lock meets only
   the rows of an INSERT over `LOCK_MAX`, which takes none: a change the leader carries out waits for it at the gate, and a COMMIT too or is sent back for it, 657). So two writes of one new key are refused (23505) whichever comes first, and
   a big INSERT over `LOCK_MAX` that meets one is sent again, `alone` (`Looked::alone`):
   its leader looks the keys up again and lands the rows itself (`constraints::landed_alone`), under `Sequencer::alone`'s hold, which
   ordinary appends of the table wait for and a DDL's hold or a pause sends back. That takes no lake lock, which a tiering pass
   that is behind holds through its folds, so no try after the first waits for it. Met more than four times, the statement goes to its leader (`locks::Wide`).
   The mark of its producer stays where it was.
   `cargo test --lib two_writes_of_one_new_key_one_is_refused`, `a_keyed_write_met_by_rows_after_its_look_is_not_written`,
   `a_locked_keyed_write_is_met_only_by_an_unlocked_row`, `a_big_insert_beside_others_never_waits_for_the_lakes_lock`,
   `a_write_landed_alone`, `a_flush_landed_alone_passes_its_hold_and_waits_for_a_pause`.
564. **What a deferred FOREIGN KEY owes is worked out at COMMIT from the rows the transaction kept, for every DEFERRABLE key, whatever SET CONSTRAINTS said** (`links::again`, `LetGo::check`, `txn::waits`): the transaction keeps only which keys wait (`Txn::waits`), never what they owe, and a statement asks nothing of a key that waits (`Host::waits`). A transaction that switched keys off (`txn::switched_off`: DISABLE TRIGGER ALL, `session_replication_role = replica`) says so in its COMMIT (`Commit::unasked`), whose leader asks every enforced key of its rows, so none is left broken either. So a savepoint, a retry or a row moved since can't lose a check.
   `cargo test --lib a_deferred_key_is_checked_at_commit`, `what_a_deferred_key_owes_outlives_savepoints_and_races`,
   `set_constraints_immediate_looks_at_what_waits`.
605. **What an installed extension requires is installed, at a version that fits, for as long as it is** (`extension::needs_met`, `extension::uninstall`, `ext_requires.rs`, ADR-140): the leader asks it of the catalog as it keeps or drops the record, never the node that read the file, whose catalog may lag. An INSTALL that would leave another extension's range unmet is refused as an UNINSTALL is (2BP01), a cycle too (42P17), and CASCADE takes the extensions and the objects of their kinds in one commit, so no reader sees one without what it requires. What runs an extension doesn't ask again.
   `cargo test --lib an_extension_waits_for_what_it_requires`, `a_cascade_takes_the_objects_of_its_kinds`, `harness.py extensions`.
626. **An `INSERT … SELECT` whose query ends within 8,192 rows and 1 MB goes into the log, by the way `VALUES` goes** (`few::came`,
   `write::rows_or_files`, `Writer::insert`; ADR-156): on a node, by `/insert`, and from a guest or into another database (`write::prepare`).
   Its first rows are read, and many go on as they came, so nothing is planned, read or cast twice. Its commit number is reserved only
   once files are written (`write::Stamp`): a reservation is a commit. Whichever way, the job's one mark is `job:{job}`: a resend whose
   rows are many by then is a duplicate still. A new way to write a query's rows asks `rows_or_files`, not `write_files`, where the
   table is there already. `cargo test --lib few::`, `a_small_insert_of_a_query_goes_into_the_log`.
627. **A load's plan is run by `query::plan_parts`**, a task for each of its parts, never by `execute_stream_partitioned` alone: polled where
   the writers take them, every part was worked out on their task's one core (a load whose WHERE did the work: 1,883 ms, with 1,914 of
   CPU; ADR-156). One node's filling of a view does take them in one task, on purpose: it runs beside the node's readers.
692. **Writes that wait for the lake's lock land in one commit, each as if it had held the lock alone** (`together.rs`, ADR-222). What looks at the lake under
   the whole lock and then writes rows alone goes through `together::in_turn` (or takes a `seat`): in a group its commit is handed over by `change::submit_with`,
   and no two of a flush write one row, one value of a UNIQUE or one producer's mark (`Written::takes`, by the values as
   the table's own check compares them, a jsonb by its value: what a new rule of a table compares its rows by is added there). What commits anything else under that lock asks `together::by_itself` first, before it writes anything: in a group it runs again, alone.
   The group closes the tables its writes change (`together::closed` is asked before `locks::close`, which would wait for the group's own gate).
