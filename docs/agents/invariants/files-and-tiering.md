# Files and tiering

The invariants to read before changing tiering rounds, folds, merges and compactions, manifests and sketches, a table's past, background work (`tier.rs`, `manifest.rs`, `sketch.rs`, `file_formats`, `past.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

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
9. **A tiering job checks the leader's row count** for its log range before it writes anything
   (`caught_up` in `tier.rs`). A node whose catalog disagrees refuses the job; the next round
   retries. This turns any future "a node saw less than the leader" bug into a retry, not a loss.
12. **A tiering round is: fold + commit, publish, then maintain.** Merges and compactions come
   after the fresh rows are committed and published, in their own commit. A table with no new
   rows is skipped (no empty commit); `expire` moves its `tiered` mark along every 10 s — don't
   write code that assumes `tiered` advances every round.
13. **Every keyed file holds one row per key** (folds and compactions both write that way). Upsert
   reads rely on it: they anti-join each file against the keys of newer sources instead of
   grouping every row by key (`register_upsert` in `query.rs`), and `/lookup` stops at the first
   file that has the key. A writer that breaks it (say, appending raw rows to a keyed file)
   makes reads return duplicates.
19. **Keyed compaction merges consecutive runs only** (`tier::run`). Files are versions in `ord`
   order; merging around a file would let an older version overtake a newer one. A partial
   merge (`Squash`) keeps delete markers and expired rows; only a full compaction (the run
   reaches the oldest file) drops them — or a keyed table's first file, which has nothing older
   to shadow. Tables that publish Delta/Iceberg always compact fully.
25. **An append table's entry lists at most 128 files** (`manifest::seal`, called from
   `tier::maintain` and `write::record`); the rest are in manifests, which never change. Anything
   that needs every file goes through `manifest::all` / `manifest::pruned`, never `meta.files`
   alone (publishing, orphan collection, distributed queries).
26. **A partitioned table's files each hold one partition value** (`tier::split` on every write,
   merges grouped by `part`). Never merge files of different partitions.
40. **A file's sketch travels only until its commit** (`sketch::add` in `tier_table` and
   `write::record`; `replace` drops merged files' ones). A table's entry lists 128 files; each
   with a sketch of every column would be too big.
58. **A purge covers only changes whose old rows are in files, and a read skips only what the
   entry it read says is purged** (`tier::purge`: up to both tables' `tiered`; `TableMeta::purges`;
   a slice gets the coordinator's mark, `Part::purged`). A `{t}$deleted` file goes only once every
   reader has passed the purge that covered it (`retain_ms`). `harness.py changes` purges every
   round (`PONDRA_PURGE_ROWS=1`) while it changes rows: "== the model, every node, while tiering
   and purging".
65. **A file's min and max come from its Parquet footer** (`manifest::stats`), except floats
   (Parquet leaves NaN out, and a NaN must not be pruned away): a second pass over every column
   cost more than the system columns' encoding. Only exact statistics count: a row group whose
   min or max is missing or cut short (strings over 64 bytes) leaves the column without a range.
   A scan prunes by a float column's range only where no NaN can satisfy the filter, or where the file's own entry gives the range (`nans.rs`).
66. **A keyed table's files come in generations** (one `ord` per tiering round: a file per
   partition). Compaction takes whole generations, newest back (`tier::run`), and counts them,
   not files; a keyed table is published only as one generation (`outside::publishable`); reads let
   a newer generation's row for a key shadow an older one's in any partition, so Pondra doesn't
   prune a keyed table by partition (`harness.py layouts`).
93. **Only a keyed table's first file drops delete markers** (`tier::run_job`: `first`): the fold
   job whose range starts where the table's files end, when it has none. A round deals a job per
   node, and the others' older rows are in that job's file; they keep their markers, expired rows
   and a view's emptied groups, as every later fold does (invariants 5, 19). `harness.py deal`: a
   first round on three nodes, deleted keys stay deleted and a view keeps an UPDATE of a total;
   both fail without it.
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
165. **Data files carry no Arrow schema in their footers** (`file_formats::parquet::plain`): Parquet's own types only,
   so other engines' Arrow reads strings as strings, not views (PyArrow can't yet take rows of a
   `string_view`, which PyIceberg does to apply a position delete). `harness.py upserts`.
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
230. **A merge's file waits for files of its size** (`tier::class`: under 4 MB, 16 MB, 64 MB, each
   class merged on its own, eight files at a time): merging the newest small files into everything
   before them rewrote a streamed table every minute or so, and every query read it cold from
   Parquet until the hot columns had it again. `harness.py tiering`: "a merged file kept while eight
   more merge". A bulk write's and a merge's files are cut at 4M rows or 128 MB (`tier::FILE_BYTES`), past every
   class, encoded a batch at a time on blocking threads (`tier::Encoding`): cut at 64 MB they came
   out at 63.8 and a load was merged again at once (TPC-H SF1's CTAS 21 s, now 5 s).
233. **A file a commit replaced leaves the hot columns when the node sees that commit**
   (`Lake::arrived` → `Hot::forget`, over the table's `garbage`, its path and its `path#…` keys):
   no query plans it again, and one that already has holds its own batches. Kept until the budget
   needed room, a busy table's merges filled it with files nobody could read (Durability's soak:
   537 MB after 25 minutes, of a table of a few tens). `harness.py hot`: "a merge's replaced files
   leave memory". A table whose columns are held keeps each file it writes as written (`tier::Encoding` → `hot::Keeping`, in
   the reader's 8,192-row batches), so a merge's file takes the replaced files' place at once. What the files being written keep
   counts as the cache's from their first batch, on the memory line too, by each batch's own rows and not the buffers it is a slice
   of, up to a quarter of the budget for all of them together (at 64 MB a file, a big load's files were read cold twice each:
   `cargo test --lib a_file_written_of_a_big_batchs_slices the_files_being_written_keep`). A lake held in memory (`memory://`) has a budget of the query memory instead of a
   quarter of it, within the memory line (`room_for`), and loads a file on its first read, not its second, so once the first
   query's background loads settle every file it holds is hot (a quarter held the first files loaded and left the rest in
   Parquet); the first query itself reads Parquet, as before. A scan's loads wait for its query (`gated`: each file of the
   scan's plan holds an `Arc` of the sender as a typed extension, so the loads start when the last of those files goes, with
   the query's plan; no plan node is added, so optimizer rules see the scan they always did): they start when the query is
   over, so no query pays for the loads it starts. `harness.py hot`: "rows tiered into a hot table's file are held at once",
   "a lake in memory holds every file hot once its first query's loads settle".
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
475. **An attached lake's table is read as it was as its plain reads read it** (`past::table`). `b.t AT (…)` and
   `b.s.t AT (…)` resolve as `FROM b.t` does (`ddl::resolve`): that lake's entry, at its newest commit, behind its own
   sign-in (`users::across`), and a limited user reads it by the grants that name it (`query::across`, never `guarded`,
   whose grant on this whole lake would cover it). AT's value is read in the querying lake's words. Another lake's view
   AT is refused by name (0A000), not "no table" (11-03 audit L7); this lake's view over that lake's table is read at a
   time, and refused by this lake's version, naming the table (482). `harness.py schemas`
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
489. **A merge or compaction never holds the lake's lock while it runs** (`tier::maintain`, R1b, step 11), nor does a fold
   (519). A tiering round's tier step (`App::tier_step`) holds the lock for its purges and publish; its compaction step
   (`App::compact_step`, the job kind `compaction`) merges outside it: each table's merge reads its files as its entry
   named them and takes the lock only to swap them (`Swap::onto`): every file it read still there with the same record,
   and the table's key, columns, combining and publishing the same, or it is let go and its files deleted. So no commit
   waits for a big compaction. A keyed table keeping its past merges so too, the versions it let go swapped into its
   history with its files (its history tidied under the lock after), and a change to whether it keeps one lets the merge
   go. One compaction step's merges at a time (`App::merging`). The paced `tiering` kind's tier step leaves a table
   being merged out where it would let the merge go (`tier::BeingMerged`: no purge, and no fold where its folds shadow
   its older files or its purge is due); /tier, CHECKPOINT and the `tiering backlog` kind leave none out (a merge they
   let go goes again). CHECKPOINT, and a table with struct ids to check, do it all under the lock.
   `cargo test --lib a_merge_runs_outside`, `a_keyed_tables_merge_beside_the_writes`, `a_tier_step_leaves_a_table_being_merged`
519. **A fold never holds the lake's lock while it runs** (`tier::tier_table`, ADR-089). The log's rows are written as files
   outside it, and it is taken to land them: on the entry the fold read (`tier::folds_as`: all of it but what a merge, a purge, a
   bulk write or a commit's stamps write there meanwhile), else the files are deleted and the table is folded again there, under the
   lock. Held for a fold, it made every write that takes it wait 1.5 to 2.5 s a million rows: a COMMIT, an UPDATE, an append to a table
   with a UNIQUE or one that a view joins. Three things follow. Between a table's fold and its purge its entry is torn, and other
   engines are not told of it (560). A table's `rows_at` never goes back, though a bulk write's newer rows landed meanwhile: a
   REPEATABLE READ snapshot tells by it that the files hold rows it must not see. Nor does it pass the lake's last commit: the number
   of a commit to come made that one's rows look only rewritten to other engines (161). Such a fold says that its rows came in
   `TableMeta::folded_late`. And well past `--backlog` (576) the folds take the lock as they did
   (`Sequencer::behind`): what holds back the writes that take it, whom the sequencer's pause lets by (283). One tier step at a
   time (`App::folding`). `cargo test --lib a_fold_runs_outside a_fold_lands_beside`, `harness.py backpressure`
576. **A small write goes past the line a load waits at** (`log::line`, ADR-119). `--backlog` rows may wait in the log, a quarter more
   for a write of a hundredth of them or fewer. A load leaves the log filled up to the line, and the small write that crossed it
   waited for all the load's folds: 3 s for 77,000 rows. A big append waits in the sequencer (with those queued beside it), and one that takes the lake's
   lock waits before it does (`Sequencer::paced`), as under it the pause lets it by. So tiering takes the lock for its folds only
   past the small writes' line (`Sequencer::behind`). `cargo test --lib a_small_write_goes_past`, `harness.py backpressure`
577. **A tiering round sets the count of waiting rows right** (`log::Backlog::passed`, from `tier::LogPass`). The count that makes writes wait
   goes up with a commit and down with a fold, and nobody folds what a table dropped with PURGE, or a view dropped or made again,
   left in the log. So each round's look counts the tables there are, and what a commit adds meanwhile stays.
   `cargo test --lib rows_of_a_dropped_table`, `a_look_at_the_log_sets`
583. **A keyed table's files are merged by key, and the merge checks their order** (`tier::keyed_files`, `by_key::parted`, ADR-123). Each file
   is read as it stands, sorted by key, and rows of one key come oldest file first; of each key the last row stays, and the others go to
   the table's history. A row is decided once the next one is known, across batches too. Keys compare as SQL compares them
   (`sql_order::order_key`), and a key after a greater one, or a key's rows not in their places' order, is an error (`OutOfOrder`): the
   rows are sorted instead, so no file's order is trusted, only used; where the pool has no room for a batch of each file, too. The row
   held between two batches is a copy of its own (a slice would hold all the text read so far). Both files are put once both are whole.
   `cargo test --lib by_key::`, `a_merge_of_sorted_files`
593. **A page a load packs holds the source's page** (`keep_parquet::packed`, ADR-129). Only the plain numbers of an INT32 or INT64 column
   are written again (`DELTA_BINARY_PACKED`): as many of them, in their order, behind the page's own levels, with its row count and
   statistics, so the page index finds the same rows. The chunk's entry in the footer names the encodings its pages have, and gives
   up the source's count of its pages by encoding. A page stays plain where a written file's would (`packs_page`) or where packing
   doesn't make it smaller. `cargo test --lib another_writers_plain_numbers_are_packed`
622. **A stream's file is the same however many threads encode it** (`tier::write_until`, `parquet::File`, ADR-152). Each column of a
   row group is encoded alone, and `File` cuts row groups by the rows `ArrowWriter` cuts them by. A step takes helpers only when the
   write has fewer streams than cores and 1 MB of rows in hand, takes only free ones (`spawns::helpers`, never a wait), and its
   threads end within it (`std::thread::scope`), so an error or a stop leaves no thread and no file. What a file notes (its ranges, its
   sketches, its rows kept in memory) is noted by one thread, in the rows' order. `_version` is written `DELTA_BINARY_PACKED` where
   its number has one byte that isn't zero (`parquet::versions`): ZSTD's fastest level takes five times as long over those.
   `cargo test --lib a_stream_written_apart`, `cargo test -p pondra-catalog --lib parquet::`
527. **The orphan sweep leaves what someone may still read, though no table lists it** (`tier::collect_orphans`). A pin keeps
   what was let go from its moment to an hour past when its holder last listed the files (`branch::Pin::newest`): a branch
   that only renews its pin still reads the files it listed then, while its base merges them. A share's links keep what they
   point at for as long as they last (`shares::readers`), a published table's folder its metadata though its own files are
   gone, and a branch's backup restored its base's files (`backup::BASES`). A write whose files may have waited past the
   sweep's day looks that each is there as it is recorded (`adopt::still_there`, 54000). `cargo test --lib the_sweep_keeps`,
   `a_file_let_go_of_stays`, `a_write_whose_first_files_the_sweep_took`.
556. **The SSD tier holds no file a loss of power may have cut short** (`cache::Disk::open`, `Machine::boot`): none is synced, as
   the bucket has them all. At the first open after another start of the machine the files of the last two minutes before it are
   let go, an empty one at any, and a read past a file's end forgets it. `cargo test -p pondra-catalog files_written_just_before`.
543. **A bulk write keeps the clusters' order** (`tier::in_runs`, `hilbert::ordered`, ADR-103): whichever statement writes them, the
   rows of a table with cluster columns go into its files in sorted runs, nulls last, a partitioned table's part by part. A run ends
   where memory does, and is never refused for want of it. `a_bulk_writes_files_are_in_the_clusters_order`,
   `a_run_ends_where_memory_does`.
600. **What an index builds never leaves out a row that matches, and a table with none writes the bytes it did** (`index::built`,
   `parquet::indexed_writer`, ADR-137). A file's Bloom filter covers every value of its column in its row group, or the column has none
   there; a file written before the index has none and is read as before. Which columns have one is read from the index objects as a
   file begins, so a missing record means no filter, never a wrong answer. `cargo test --lib an_indexed_columns_files_have_a_filter`,
   `cargo test -p pondra-catalog an_index_adds_a_bloom_filter_and_nothing_else`
658. **A changed table's old rows are asked for in one place** (`old_rows::OldRows`, ADR-180): a read's filter (`query::current`) and a
   purge's places (`tier::positions_of`) ask the same sorted list, by (`_row_id`, `_version`) both. A row is an old one only where both
   are in it: an id alone names the row's new version too. The filter's function carries its own list, so two reads of one table as of
   two moments are two functions, and its last argument names the table and the commits. A read takes the list the last ones
   kept (`old_rows::Kept`) only for the same table (the changed one, since it has its name: a new `{t}$deleted` looks like the one
   before a swap or a REFRESH) and purge, and where it holds no change past the read's own moment; it adds the
   changes after the last one listed, by the commit each was made in (`_version`), wherever they lie by now, in the log or in files.
   An old row fails no condition of a read either: a query's filter and this one become one filter only as DataFusion pushes them down to
   each other, and are written again then as one AND (`undecided::Together`), so a cast that fails on a deleted text is asked of the rows left.
   A file's reader asks each condition by itself, so it is given none of them where one may fail beside this one (`optimize::fails_on_old_rows`).
   `cargo test --lib old_rows::`, `a_changed_tables_old_rows_are_listed_once`, `a_changed_tables_list_grows`, `harness.py changes`,
   `filters_that_came_together_are_one_and`, `tests/forms/old_rows_fail_nothing.slt`.
601. **A file's word lists never leave out a row that may match** (`words::Segment::may`, `word_lists`, ADR-138): a scan reads fewer rows by them,
   and the filter stays above it. A word too long to list marks its stretch, which is always read. A list that is damaged, or whose
   rows don't add up to the file's, says nothing, and the file is read whole. What `ask` can't put as words that a row must hold (NOT, a
   pattern, a word of one or two letters, JSON, a join's filter) isn't asked.
   `cargo test -p pondra-catalog a_list_never_leaves_out_a_row_that_matches`, `cargo test --lib word_lists_never_change_an_answer`,
   `a_file_whose_word_list_is_damaged_is_read_whole`, `what_a_filter_asks`, `tests/forms/word_lists.slt`
602. **A common word costs no more than its few KB of list** (`words::Encoded::common`, ADR-138): a file's common words are asked first, in one short
   read, and where they alone leave more than 3/4 of its rows the whole lists aren't read; after four files that kept so many, no
   more are asked. Where another condition leaves the scan few of a file's rows, the lists of the others aren't read. `cargo test --lib a_common_word_reads_no_whole_list`
603. **REINDEX swaps a file only for one of the same rows in the same place** (`tier::reindex`, `Kind::Merge`'s `alone`, ADR-139): the copy holds the
   file's rows in their order, without those deleted by position, and takes its `ord`, `whole`, part and spec. A copy lands under the lake's lock only
   if the file's record is still what was copied (`Swap::fits`); another file's change doesn't stop it. A keyed table that others read is
   compacted whole, as its positions name rows by file and place. What came out of a manifest goes back into one, without `unseal`'s mark.
   `cargo test --lib reindex_gives_the_files_there_already`, `reindex_copies_sealed_files`, `tests/forms/reindex.slt`
604. **A file says which lists it was asked for and hasn't** (`parquet::WordsKey::none`, ADR-139), so REINDEX never writes it again for them.
   `cargo test --lib reindex_gives_the_files_there_already`
