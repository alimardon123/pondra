# Other engines' tables and files outside the lake

The invariants to read before changing Iceberg and Delta, files read by name, adopted files, catalogs attached from outside (`iceberg.rs`, `adopt.rs`, `ext.rs`, `catalogs.rs`, `cache.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

10. **The Delta log is derived, never authoritative.** A Delta commit is computed from committed
   catalog state only and written put-if-absent; an unrecorded one found later is adopted (an
   Iceberg version already there is skipped: its next number is taken). Publishing runs one round
   at a time, each committing what it published before the next reads it (`outside::publish_all`):
   a `CHECKPOINT` and a tiering round publishing at once wrote the same Iceberg version on R2.
   Only `_last_checkpoint` is ever overwritten, and nothing in `_delta_log/` goes through the SSD
   tier.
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
101. **Iceberg deletes follow sequence numbers, partitions, field ids and written paths** (`read_iceberg`): an equality
   delete removes rows only from files with an older data sequence number (with equality deletes
   about, every data file carries its own: `Outside::seq`), and only in its own partition (its spec
   partitions by nothing: everywhere; `Delete::Equality::part`); it finds its columns by field id, not
   by name; a position delete names the path a file was written at, matched before `allow_moved_paths`
   moves it. `formats_check.py`'s `iceberg:equality` (a row inserted after the delete) fails without the
   first; `tests/forms/iceberg_rules.slt` (its fixtures in `tests/fixtures/iceberg-rules`) runs the rest.
102. **A commit to another engine's table is put-if-absent and names its job** (`write_outside`:
   Delta's `{v:020}.json` with a `txn` action `pondra:{job}`; Iceberg's `v{N+1}.metadata.json` or
   a REST commit asserting the snapshot it read, summary `pondra.job`). A lost race reads again; a
   retried job that committed writes nothing. `formats_check.py`: "INSERT retried with its job:
   applied once".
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
139. **A view of files is a view** (`StoredView.external`, `ext.rs`): `CREATE EXTERNAL TABLE` stores
   `SELECT … FROM read_*(…)`, copies nothing, and `INSERT` into one over a folder is `COPY … TO
   folder/ (APPEND true, …)`, from a node and from `pondra sql` (`write::by_inbox`, a guest's inbox path, calls
   `view_write` too); an `INSERT` into any other view is refused, never a table made. A folder's
   keys are declared (`hive_types`), so an empty folder has its columns. The `ext:` tables such
   views read are deregistered in listing sessions. `harness.py external`.
147. **A lake's own files are readable by its readers** (`ext::own_file`), and `GET /objects` reads
   the catalog only (no query). `harness.py external`, `console_check.py` (a file read as a
   table).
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
   follows the table (`write::Stamp`); files stamped under a reserved commit meeting a table
   followed since go again without them (`write::AGAIN`). `harness.py followers`.
161. **A published version never looks like a change it isn't** (`iceberg::publish`,
   `delta::publish`): a file listed again is an existing entry with the sequence number and snapshot
   that first added it (`Published::since`, and the manifests a version drops, read); a version whose
   rows didn't change (`TableMeta::came`, the last purge) only rewrote files: Iceberg's `replace`,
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
310. **A published Iceberg table names the place it was published from** (`iceberg::Published::location`):
   its metadata's paths are absolute, so a lake opened anywhere else (moved, copied) forgets the state and
   publishes it again whole. A leader publishes once at start when a published table names another place
   (`iceberg::elsewhere`, from the catalog alone), and loads no manifests otherwise. `harness.py memorylake`:
   "a published Iceberg table is published again at the target…".
339. **Credentials a catalog vouches for reach its table's files and nothing else** (`catalogs.rs`): a
   REST catalog's vended credentials, or an AWS catalog's secret, serve the table's location only while a
   statement reads or writes that table (`catalogs::within`), through a store of its own
   (`delegated://<id>/…`, `rehome`), never the bucket's store; a file another table's metadata names
   outside that location needs a secret of its own (`ext::check_files`). An AWS catalog's tables are read
   by whoever may use its secret. `harness.py catalogs`: "the vended key reads nothing else…", "…granted
   USAGE on it, reads the rows".
406. **A scope covers a URL whole or followed by `/`, `?` or `#`** (`ext::within`, wherever a secret's
   scope is matched): `http://127.0.0.1:979` isn't port 9790, `s3://data` isn't `s3://data-other`.
   `harness.py reached`, `cargo test --lib ext::`.
555. **What is kept of an object is for that object, not for its name** (`read_delta::Log::tip`, `cache::renewed`): a table deleted and
   written again at the same place, or published again, starts its log over at 0. A Delta log kept from an earlier read is gone on
   from only while its newest commit is the file it was read from (its e-tag, or its time and size; at a web server its bytes too,
   as one may name another e-tag each time), and of a web server's, once the commits after it are read, still is. The node's memory and SSD tier never keep a name that is written again: a Delta log's,
   `v3.metadata.json`, `version-hint.text`. `cargo test --lib a_table_written_again`,
   `a_server_that_names_another_tag`, `a_name_that_is_written_again`.
560. **Another engine is told whole versions only** (ADR-093): a table without a key whose files hold a changed row's old
   version beside its new one is torn (`TableMeta::torn`, set where its log is folded, `tier::unpurged`; cleared by the purge).
   Whoever folds a table's log folds its `{t}$deleted` to the same commit first (`tier::all_to_files`, `App::tier_one`). A door
   that hands out a table's files takes its entry from `App::whole`, never from `table_meta_if`, and derives everything it
   answers from that one entry; `outside::publish_named` purges a torn table before its next version. `stamps::stamp` moves what
   torn versions changed to the purge's commit, so no history lists one. `harness.py every_table` ("a change never read half"),
   `a_torn_table_is_handed_out_whole`, `a_torn_table_tells_its_whole_version_and_its_purge_tells_its_own`.
629. **A short way through a CSV gives what the long one gives** (ADR-158, the changed `arrow-csv`): `reader/plain.rs` splits only
   whole records with the right number of fields and leaves any other to `csv_core` from its first byte, and `reader/values.rs`
   reads only the plain spelling of a value and leaves any other, and every refusal, to `arrow_cast`. A new spelling there comes
   with its comparison against the parser. A field is a `Span` of the record's data, cut at ASCII marks, and the data stays UTF-8
   when doubled quotes are taken out, since a field is read unchecked. The crate's tests `test_plain_records_are_what_csv_core_reads`,
   `a_plain_date_is_what_the_parser_reads` and those beside it (run as `docs/agents/raise-datafusion.md` says).
635. **A short way through JSON gives what the long one gives** (ADR-160, the changed `arrow-json`): `reader/tape/plain.rs` reads a
   row that is whole and right, or puts back all it wrote and leaves the row to the tape's states, which word every refusal. A
   key's number on the tape stands for one text in a batch, so whoever remembers a key by it (`struct_array.rs`, `met`) forgets
   it with the tape. Values are left out only where a key without a column is (`with_keys`: not strict, objects only), and a text
   left out is still refused when it is no UTF-8. The crate's `rows_are_read_as_the_states_read_them` and those beside it.
630. **Files loaded together are loaded as each would be alone** (ADR-159, `copy::Loading::together`, `write::load_together`, `file_parts.rs`): a COPY INTO's next small
   files go in one INSERT only where they fill the same columns read as the same types, by each one's own sample, into a table a bulk INSERT writes files for and
   does no more (`Loading::plain`). The plan must have one whole file to a part, with only columns worked out over it (`file_of_each`): a file's rows are its part's,
   counted there. Its commit holds each file's job mark and record, or nothing. Any refusal sends them the one way there was, a file at a time, which says
   which file, line and value it was, so a new refusal needs no words here; an answer lost is the statement's error. What a load does beside its rows, says by
   its job, or asks of the rows of one load, belongs in `plain`'s list. A leader
   from before never gets one (`/cluster/files/together`): it would keep the rows and lose the marks. `small_files_are_loaded_in_one_commit_as_one_by_one`.
666. **A column of several files has one type that every value of theirs fits** (ADR-188, `file_types.rs`): a guess (CSV, JSON) gives way,
   to a DOUBLE or at last to text (`guessed`); a type that a file says (Parquet, Arrow) is only made one that changes no value
   (`stored`; beside a DOUBLE a number is the nearest DOUBLE, as in a UNION ALL), or the files are refused by name (`Columns::apart`), unless the caller declared the columns. Never add a pair to
   `kept` that rounds, cuts or moves a value. A column whose type isn't every file's own (`Columns::differ`) has no statistics from
   the files. And the types are guessed as Arrow's inference would (`csv_guess.rs`, `json_guess.rs`): a new spelling there comes
   with its comparison, `a_columns_type_is_the_one_arrow_infers` and
   `a_files_columns_are_those_arrow_infers`. What is looked at is `file_shape::look`'s alone: the first 1,000 records, and past them
   whole lines at places all over the file, which may only add to what a column can be. Never refuse a file for what a place shows:
   its first line may be cut, and what is wrong there is the scan's to say. `a_column_s_type_is_guessed_from_all_over_a_file`.
691. **What files were found to be is believed only while a listing says they are the same** (`seen_files::Kept`, ADR-221): every statement lists the files it names,
   and takes the columns, rows, ranges and options kept for them only where each one's name, size, time and e-tag are what they were, none more and none less. A file
   without an e-tag or with a weak one, or changed less than two seconds before its listing, is never kept, nor what an extension's format reads, nor types written out in
   a session with settings of its own (a TIMESTAMPTZ is in its time zone). Who may read a file is asked before, each time (`ext::check`), and what
   one secret found is kept for that one (`ext::Stores::opened`). `cargo test --lib a_table_of_files_is_found_anew_once_one_of_them_changes`, `a_table_is_kept_for_the_listing_it_was_found_from`
695. **What is held of a file outside the lake is one version of it, read through one store** (`hot::key`, `DataFile::version`, ADR-226): its listing's e-tag, and none where that is
   missing, weak, or of a file changed less than two seconds before. Every answer of a load names that e-tag or the load is thrown away (`Stored::part`). The key names what the
   store was opened with (`ext::register`'s word), and a load reads through that store or not at all (`ext::opened_as`): who may list a file may not be one who may read it. Only a column that the file has as the table has it is held (`as_it_is`), of a
   file with nothing else to it (`DataFile::outside`). And no outside file takes a table's room (`State::room`). `cargo test --lib a_file_outside_the_lake_is_held_by_its_version`,
   `a_file_held_for_one_secret_isnt_told_to_another`, `a_file_outside_the_lake_takes_no_tables_room`, `what_a_load_asks_of_a_file_is_its_columns_of_one_version`
