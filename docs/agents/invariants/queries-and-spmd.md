# Queries across the nodes

The invariants to read before changing planning and running a query on every node, slices, shuffles and buckets, key ranges, hot columns, answers and the result cache (`spmd.rs`, `spmd/`, `query.rs`, `hot.rs`, `answer.rs`, `guard.rs`, `serve.rs`, `skew.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

14. **A cached result is valid while what it reads is as it was**: the versions of the tables it reads
   (`Catalog::seen`, sqlp1205/R1), or else exactly one catalog version (`Catalog::version`), which only
   exists where every read reflects exactly that version: the leader (last committed write) and
   nodes with the in-memory catalog (last streamed commit). Identical queries in flight share one
   computation that covers only requests which arrived before it started. `stale_ms` is the one,
   opt-in, exception.
27. **Every node plans a distributed query alike.** A slice is scanned through `ShareExec`, which
   reports the whole table's size, and has 2+ partitions; a table read whole through `WholeExec`,
   which reports its size from the catalog (not from what the node holds decoded or in its log);
   every node plans with the coordinator's partition count (`Slice::partitions`). The coordinator
   compares each node's plan shape at every step and falls back to one node on any difference.
28. **A shuffle never carries a whole copy** (`spmd::spread`): a hash exchange over rows every
   node has in full stays inside the node, and what reaches the coordinator is split. New
   operators are refused until the analysis knows them.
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
   Its size (`Spill::bytes`) is what its rows take, the strings their views point to with them (`answer::size`), and the
   same once they are on disk: `skew::adapt` weighs one bucket's against another's. Counted at 16 bytes a string, or as
   its LZ4 file, a big side went whole to every node, a hot partition wasn't shared out, and long strings were held past
   the memory line (`a_buckets_long_strings_count_as_what_they_hold`).
32. **Every node splits the same rows the same way.** `spmd::scatter` runs a stage's partitions at
   once, each into buckets of its own, and joins them in partition order at the end; the hash is
   DataFusion's `BatchPartitioner` over the exchange's own expressions. Anything that made the
   split depend on arrival order would send a key to two nodes.
33. **Every exchange adds up in the same order** (`spmd::scatter`, `spill::chain`, `Received`):
   rows are hashed once into `nodes × partitions` buckets (bucket `i` → node `i / parts`,
   partition `i % parts`, which is DataFusion's own `hash % parts`), and a partition reads every
   node's bucket for it in node order; the coordinator reads the nodes' results the same way.
   Reading them as they arrive made float sums differ run to run (TPC-H q15's `= max(...)`).
   A lost member's bucket may come in shares, in share order, which only jobs that take their rows in any order (invariant 501) are dealt.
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
   node too, and every node filters to its range (`ranges::overlaps`, `Range::expr`), but for a file whose
   values, and NULLs, all lie in it (`Range::holds`). A tiered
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
44. **An as-of join sees all of a key's rows on its looked-up side** (`spmd::asof`): that side
   whole, both sides hashed by the key (a node's partition *i* holds the keys of a whole copy's
   partition *i*: invariant 33), or all-gathered.
51. **A node plans stored views after its shares are in place** (`spmd::plan`:
   `query::register_views` again). A `ViewTable` keeps the table it was planned over; planned
   over whole tables, a spread query over a view counted every row once per node
   (`harness.py schemas`: "queries over views spread" fails without it).
54. **A remembered answer is kept by every lake it reads** (`Lake::version_for`): this lake's
   catalog version and those of the attached lakes the query, or a view it reads, names (where the
   tables it reads aren't known: `KeptBy::At`; an attached lake's read is never known, so it is kept so). Keyed
   by this lake's alone, a query over an attached lake kept its answer after a write there or a
   `DETACH` (`harness.py schemas`' `ATTACH` check failed on one node without it). The version is read before what the answer is
   made from, a transaction's snapshot among it: read after, a commit between the two was in the version and not in the answer
   (`an_answer_is_kept_under_no_newer_version_than_it_read`).
59. **A changed table's `{t}$deleted` is read as of the query's snapshot** (`Pruned::at`), also in
   a slice of a spread query that reads none of the table's log (`upto` 0): its files hold rows
   changed since. Read as of the slice's `upto`, a spread query counted deleted rows and both
   versions of updated ones (`harness.py changes`: "spread over three nodes == one node"). Every
   slice waits for its node to see the coordinator's snapshot first.
60. **A query spreads only when it pays, unless asked to** (`guard.rs`). A node that knows nothing
   about a query yet runs it itself, and learns from it. `harness.py guard`: "over a slow
   network, queries that would shuffle stay on one node", "over a fast one, they spread", "?spread=1 spreads anyway".
72. **A query that ran both ways goes the way that was faster** (`guard::ran_spread`), unless the
   network is pretended (`PONDRA_LINK`: the model alone, as the tests need). One spread run slower
   than here doesn't decide alone (`guard::spread_runs`: the other nodes saw the query cold), so
   the model decides until a second agrees; one slow first run kept the cluster bench's q1 on one
   node for good (`harness.py guard`: "one spread run slower than here doesn't decide alone").
   Every run here is timed (`app::App::query_listed`), however quick: kept only past 20 ms, a query
   learned spread was never known to be faster here, and the third node of `harness.py guard`
   spread it now and then. Only the bytes it read, for this node's rate, wait for a run of 20 ms.
79. **A keyed table with `order_by` is never read by shadowing** (`query::table_view`): a newer
   generation may hold an older event. Reads, folds and compactions take each key's greatest
   `order_by` then the last `_ord` (`latest_sql`); lookups and point queries go through SQL
   (`harness.py dedup`).
80. **A keyed table's `_deleted` is shown only to a query that names it, decided alike on every
   node** (`query::names_deleted` over the query and the stored views it reads, in `session_for` and
   `spmd::plan`): nodes that disagreed would plan the query differently.
87. **Rows sent with a request are its own, on that node only** (`query::SENT`, a task-local: its
   sessions register them; `App::query_as` never spreads a query that has them; no result cache).
88. **An answer with no rows keeps its columns** (`App::query_as`: one empty batch with the
   plan's schema): a frame learns its columns from `LIMIT 0` (`frames_check.py` fails without it).
100. **A `COPY … TO` a folder spreads only when every row is written by one node from its own
   share** (`spmd::copy`: the plan is `Split` with no exchange and no sort on top; the coordinator
   writes its share and the log tail). A spread that fails takes away what it wrote, then one node
   writes it all. `harness.py outside`: "…an aggregate or a LIMIT… from one node" and "…a lake
   table's files and its log tail" fail without it.
123. **A live query sends an answer only when one of its tables changed and the answer with it, and
   nothing runs once its client goes** (`live.rs`: a print of its tables' definitions and the
   commits touching them; a keep-alive line every 15 s notices a gone client). `harness.py live`:
   "…none for other tables or the same answer" and "closed: nothing runs…" (`/stats`
   `live_queries`). A page's live queries share one connection (`POST /live` with `queries`, each
   line naming its own: `live.js`): a stream each, six Live cells held all six of a browser's
   connections to the node, and every other request waited. `harness.py live`: "several on one
   connection…"; `console_check.py` (`work`): seven live cells, then Python.
135. **A `files()` listing is never a remembered answer** (`server::query`'s volatile words): files
   change without a catalog commit. `harness.py found`.
171. **A page of an answer is that answer's rows** (`pages.rs`, `server::page`): every answer the
   console gets is kept whole, under a random id, and a page is a slice of it: the same rows in the
   same order, never the query run again while it is kept; a download (`/sql/pages/{id}?format=`)
   writes every row of it, and only once it is gone does the console run the statement again. Kept within
   `PONDRA_PAGES_MB`, 20 minutes after it was last read; a page of one gone is `410`, never another
   answer's rows. `harness.py found`, `console_check.py` (`grid`).
187. **A key lookup isn't planned, on any door** (ADR-036 §6): `serve::point` recognises one (a
   literal or a parameter); Postgres answers it before anything else in `pg::run`, its `Describe`
   and parameter types from it too; in a transaction `statement::lookup` (phase 0, every door); a one-key UPDATE or DELETE of a
   keyed table, or one of a few keys, is `txn::point_change`, in a transaction or not, for a writer who may read the whole table; a
   `FOR UPDATE` of one key's row is `txn::locked_key`. One reader names the key for all of them, `serve::point_asked`, with what else the
   WHERE asks of its row (`deleted_at IS NULL`, `version = 3`, `stock >= 1`: each is held against the row found), so a spelling it takes (`"t"."id" = 5`, `id IN (5)`, `$1::INTEGER`, `1=1`) is taken by a
   read and a write alike: a statement a Python, Ruby, Java or TypeScript library sends must stay among them
   (`one_keys_row_is_found_unplanned_however_its_table_is_named`). A read of several keys (`id IN (1, 2)`, `id = ANY($1)`) is one
   lookup of them all (`serve::found_many`, up to `serve::BATCH`), each key once and in their order. A lookup
   finds what `=` finds: each takes only a value one stored value equals as it is written (`serve::exact`), and SQL compares any other
   ('24 hours' for a stored '1 day', 1.005 for a `NUMERIC(10, 2)`: `tests/forms/key_equals.slt`).
199. **A query's session is a copy, and only its functions are shared** (`Lake::session_with`):
   the functions, planners and rules every session has are made once a partition count and
   copied; each copy gets catalogs of its own, so the tables, views and temporary tables a query
   registers are its alone, and what a session changes (settings, its functions) changes its
   copy. Nothing that holds the lake goes into what is kept (`files()`, `file_read`, `secrets()`
   are registered on each copy), or the lake would never be dropped. With the catalogs shared,
   `harness.py temps` fails at its first `CREATE TEMP TABLE … FROM orders` ("the table orders
   already exists": the last query's tables were still registered).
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
   projections and exchanges; DataFusion's own sort pushdown stops at a filter), floats and text by their
   batches' first and last rows, never a scan with a fetch, and its sort stays above: only the batches' order changes. The source never shows its
   predicate (`apply_expressions`): a join builds its dynamic filter only for a plan that shows it, and
   building them made TPC-H from memory a tenth slower. `harness.py hot`: a range of the time, a
   top-N either way (through a filter too) and a key skip batches, and NULL-sensitive filters over
   a batch of NULLs answer as the model does (fails on a build without it; the newest rows skip
   nothing without `TopFirst`).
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
533. **A held batch reads as it was, at every width** (`narrow::narrow`, `wide`; ADR-091): a batch of whole numbers (integers,
   dates, times, decimals) is held as distances from its least value in one, two or four bytes, by its own `scan::bounds`,
   and made wide as a scan gives it out. A distance is taken in the type's own width, unsigned, so the ends of a type
   don't wrap to a small one, and a batch that needs more than four bytes stays as it was. A batch of doubles is held as counts
   (`PARTS`) only where every one of them reads back bit for bit: a NaN, a -0.0 or a double beside its decimal leaves it as it
   was (`doubles_that_are_decimals_are_held_as_counts`). The statistics count the wide
   bytes (`hot::Sizes::more`): the planner's sides are what a query holds. `narrow::tests::a_batch_held_narrow_is_read_as_it_was`
   (i64's and u64's ends, a decimal's distance of 2^64), `hot::tests::statistics_count_from_the_held_sizes_what_the_listed_batches_hold`.
534. **Log rows read in some of their columns are never kept as the table's rows** (`query::tail_bounded`, `Lake::segments_rows`).
   A log past what a node keeps whole (`TAILS`, 256 MB) is read in the columns the scan asks for, and kept under those columns'
   own form, held narrow as the hot cache holds a file's (`hot::Piece`), in pieces that end where a segment ends (`Tail::hold`):
   a fold leaves the pieces past its mark (`Tail::within`), and past the room the oldest stay (`Tail::cut`). A big append's
   pieces, made on several cores, are all of its segments, and go together. A log that fits is read whole, once for every query,
   or its next columns would decode it again; one that turns out not to fit is kept in the columns asked too (`Tail::narrow`).
   A segment's rows are kept whole or not at all, as they answer any columns.
   `node::tests::a_log_past_what_is_kept_is_read_in_the_columns_asked`, `query::tail_pieces`.
213. **A lookup's index of the log tail holds for one `tiered` mark and the key's types, and the row
   a hash names is checked** (`serve::Tail`): it is extended with only the segments after the last
   it holds, in order, a later row winning; when the table's `tiered` moves it is made again (the
   segments before it may be gone), and a row whose key isn't the one asked for (two keys of one
   hash) sends the lookup back to scanning the tail. `harness.py upsert` (3,400 lookups against a
   model through compactions and a restart), `begin`, `dedup`, `layouts`.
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
   the part its snapshot covers** (`query::Tail`, `tail_bounded`): it grows only by the segments after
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
526. **A scan of a table's log rows says what its files' scan says of their columns** (`log_rows::LogRows`): each
   number's, date's and time's least and greatest value (a running range kept with
   the tail, so a plan pays for the new rows alone), and the
   distinct values the catalog knows. A union knows of a column only what all its parts do, so one row in the log had a
   key taken for as many values as the table has rows, a star join for the rows of its dimension, and each join after
   it held the big side. `a_star_over_rows_in_the_log_expects_every_row`: one row there, every row there, a changed row
   (whose table's reads, planned as a query of their own, are told what the catalog knows too: `query::known_in`).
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
   take none, or a coordinator holding every turn would wait for shares waiting for one. A query whose
   answer nobody takes for a second (a portal read in part, a client that stopped reading) lets go of its
   turn (`app::rests`, at `query::give`, the one place a plan waits for its door), and stands in line for
   one again before more of its plan runs: the test is `a_portal_read_in_part_gives_its_turn_to_who_waits`.
   Its `statement_timeout` doesn't count that time where its client fetches rows a few at a time (`audit::rests`).
   A read whose Postgres client went is stopped within two seconds, and a write runs to its end (`Backend::gone`:
   `a_client_that_went_stops_its_read_and_not_its_write`).
   `pondra_queries_running` and `pondra_queries_waiting` count them. `harness.py answers_big`:
   two turns and four slow queries, two at once and the rest refused (53300) or answered after;
   one turn does for a PIVOT, which asks the data first.
400. **Every door remembers an answer from one cache** (`App::remembers`, `App::remembered`,
   `statement::query`): the Postgres port asks phase 5 with `Takes::KeptRows`, so its answer is kept as
   HTTP's Arrow answer and either door's is the other's. The same statement as bound, at the same versions
   of what it reads (`KeptBy`: its tables' (`Catalog::seen`), or else the catalog's), gets the same answer,
   and identical statements asking at once share one run. Inside a transaction only a READ COMMITTED one's that
   has changed nothing (`txn::reads_as_anyone`), whose run reads as of the version its answer is kept by, not as of
   when its statement began (`txn::caught_up`): `a_transaction_that_only_reads_takes_and_leaves_remembered_answers`,
   `an_answer_a_transaction_leaves_misses_no_commit`. Never for what may answer otherwise (`remembers`' list), never
   under MAX_ROWS; a user granted some tables has its answers kept under its grants' key (`Scope::key`). An answer over 1 MB is its caller's alone. `harness.py
   remembered`: one run for five asks from two connections, one run for HTTP's Arrow and the port, a commit
   to another table (no run), a transaction's own write, now() and temporary tables, a setting, parameters
   in text and binary, a user's grants.
418. **A table read cold tells the planner its columns' distinct values, as one read hot does** (`hot::told`): the
   cold branch of `HotFiles::scan` gives its Parquet scan's statistics, and each file group's, the catalog's distinct
   counts (`Known`, from the table's sketch and ranges), where the footers have none. DataFusion bounds a GROUP BY's
   rows by its keys' distinct counts, so without them a GROUP BY of a 3-value column over a table past the hot
   budget was sized at every row, and a join built the big side (SF10's `GROUP BY l_returnflag` at 60M rows, its join
   refused for memory). Rows, bytes, ranges and null counts stay the footers'. `harness.py hot`: "a table read cold
   sizes a GROUP BY by its column's distinct values (3 groups), and a join builds those".
421. **A big answer goes from its plan as the plan makes it, and a cut one never looks whole** (`query::collect_or_send`,
   `send_rest`, `PIECES`; `server::sql`, `pieces`). The query an HTTP request sends (`run_query`'s `top`: the one that
   took the request's turn), in a format that streams and not `EXPLAIN`ed, is armed (`query::arm`); once its batches
   pass `PONDRA_STREAM_MB` it writes the first piece, hands the body to the door, and pulls the rest of the plan into
   it two pieces ahead of the client, each batch counted only while it is written. The handler then runs the rest of
   the request on the queries' runtime with its session and apply flag (`auth::carried`). A body ends only after its
   last piece was written (`Handed::ended`): a plan that fails, or a client gone, cuts it, and the client sees an
   error, never a short answer. An answer half sent is never run again (`frugally`, `App::query`'s retry), never
   remembered, and the requests that waited for it run on their own. The turn is held while the client
   reads (289), the quota until the end, a client that takes no piece for a minute ends it (57014), and its time in
   `pondra.history` includes the reading. `harness.py answers_big`: 12M rows as CSV past a 0.25 GB node's memory for
   queries at a peak of 171 MB (the build before refused it, 53200), a cut answer fails its read, an identical query
   while another is half read answers at once.
431. **A table version's planning facts are worked out once** (`query::facts`): its read schema, manifest list, ranges,
   statistics and `hot::known`, kept by the parsed entry's `Arc` (a hit only while its `Weak` upgrades to that same
   `Arc`) and whether system columns are in. `table_view` takes the catalog's `Arc`; a meta of a caller's own goes
   through `table_view_once`, which keeps nothing. No query copies a table's whole entry on the plain scan path.
   The memo keeps 256 versions and 64 MB of manifests (`query::facts_bytes`: each manifest's path and statistics), the
   least recently used going first; a version past the budget is planned without it (`cache_bytes{cache="facts"}`).
   `cargo test --release --lib query::`, harness `scale`.
496. **A cache keyed by a schema compares its fields, never their print**: a field's metadata is a map, and each copy
   prints its entries in an order of its own, so a printed `{:?}` of fields told one schema (a JSON column's, two
   entries) as two, and a keyed table's upserts rebuilt its whole log tail every other statement (12-19). The log
   tail's forms (`query::Form`) and the flush plans' keys (`fresh::Key`) hold the `Fields` themselves.
   `cargo test --lib query::tests::a_json_columns_tail_is_one_form_however_its_metadata_prints`.
501. **A lost member's step is dealt again only where no step of the job depends on the order of its rows** (`Job::shareable`,
   `spmd::by_rows`): its part's shares (`Coordinator::stand_in`) hold the same rows as its whole part only where every operator
   of the step takes its rows in any order, so a window, a top K, a limit, `first_value` or `array_agg` below or above keeps one
   stand-in, and a volatile expression gives the run up whole (`gone_whole`). A tie broken by the order of rows that the live
   members split between them would count a row twice or not at all.
   `cargo test --release --lib spmd::tests::which_steps_are_dealt_again`; the sim's `a_ranking_below_a_shuffle_keeps_one_stand_in`
   and `a_lost_members_scans_are_shared_and_every_row_counts_once` (ADR-085).
505. **A session's time zone goes with what it asks**: every slice carries it (`Slice::of`, one place) and each node plans its
   part in it (`shared`, `set::in_zone`), and an answer is kept and found under it (`App::remembered`); so a zone, which
   pgjdbc sends on every connection, keeps no query on its node (`set::pins`) and no session is given another zone's
   answer. A lake not yet at `format::ZONES` may have a member that would plan in UTC: there a zoned session's queries
   stay on their node (`spmd::keeps_session`), and a change that may read the zone is refused while an earlier release may
   lead. A change says it to its leader, with each other setting that can change what it writes, DataFusion's or an installed
   extension's (`set::sent`, `write::change_for`, `ChangeBody::set`; refused alike before `ZONES`), and the leader plans it in
   a session that has them (`seq::telling`); a session with none set sends nothing more. A view's rows are planned by the
   node's settings and in its zone, whoever writes (`set::of_node`). `cargo test --lib time_zone` (the sim's spread queries
   and INSERT, a follower's changes, the answers of three zones, a view's rows), `cargo test --lib sessions_settings`.
507. **A TIMESTAMPTZ meets its session's time zone in one place** (ADR-086): a plan's casts, calls and sums in
   `zones::InZone`, after type coercion (`zones::Paired` before it, for the pairs coercion would match in UTC), and the
   rows a statement gives a table where they are fitted, by the zone their fields carry (`zones::given`, read by
   `fit::strict_from`). `fit::strict` and `conform` know no zone: rows no session wrote are in UTC. A new path that casts
   a statement's values outside a plan marks them, or their texts are read in UTC. A constant is an instant before the
   query runs, so files are pruned and a key is looked up; a session in UTC has no step of either, but where the plan reads a
   column labelled with another zone (a frame's or a Parquet file's `Europe/Paris`, `zones::names_another`): a label never says
   whose clock is read, in a plan or where rows are fitted (`zones::in_utc`). What is kept (a
   column's type, a CHECK, a DEFAULT's value, a grant's filter, a view's rows) never says who wrote it: a time its text
   writes is kept as its maker's instant (`write::constants_told`, `zones::Constants`), and a new kind that keeps a
   condition or a query joins it there. So a view's last step, worked out as it is read, reads no clock either (`views::finished`,
   `zones::clocked`): such a view is kept whole or by key.
   `tests/forms/zones.slt`, `cargo test --lib zones::`, `cargo test --lib time_zone`, `a_materialized_views_days_are_utcs_whoever_reads_them`.
529. **What many nodes answer or write is what one node does.** An operator that counts what is equal (a GROUP BY, EXCEPT ALL,
   a top K a key) runs where every row of a key is: tables read by ranges of a join's key bring that for one set of keys, not
   for a ROLLUP's set that leaves the key out (`spmd::one_set`), and a join that goes broadcast after all takes it away from
   the operator above it (`skew::keyed`). Every part has the statement's one `now()`, its coordinator's (`engine::Began`). A
   COPY … TO that reads what only its session has is written here (`write::copied_over`), and one that starts over takes away
   the files of its own tries alone, by their names (`copy::Target::tag`); where a member that wrote may be writing still, it
   ends with 40003. A kept job's pieces stay while a step or a take holds it, and half a minute after
   (`spmd::left_alone`). `cargo test --lib a_spread_grouping_set`, `a_spread_statement_has_one_now`, `a_spread_copy_`,
   `a_kept_job_goes`, `a_member_back_mid_shuffle`, `a_spread_query_that_fails`.
542. **What only the node's own work reads is held within its share, and a size told to the planner comes with its columns'
   values** (`hot::OWN`; `sketch::statistics`, `query::mostly_logged`, ADR-101): a kept view's reads take an eighth of
   the held columns' budget at most, and never a query's place. A change tells its rows and about how many values each join column
   holds; what can't tell both tells neither, as a count alone made joins that met every customer with every supplier.
   `a_changes_joins_start_from_its_rows`, `a_changes_rows_tell_which_columns_hold_few_values`,
   `a_table_mostly_in_its_log_is_of_unknown_size_not_empty`, and `hot`'s own tests of the share.
567. **Rows asked for by another column than the key are the rows a plan would give** (`serve::by_column`, ADR-118): a
   `WHERE customer = 77`, with an ORDER BY of stored columns and a page, or its `count(*)`, is looked up in the held columns
   with no plan. A row counts only when no newer part of the table (a newer file, the log, a later row of the log) holds its
   key, whether that newer row meets the condition or not: a row moved to another customer, deleted or written again is gone from
   the old one's. Only where the key's own columns alone are asked is a newer row of a key looked for among the rows found, those that delete with them: it meets
   the condition as the older one does. A transaction that wrote the table reads its own rows with them (585). What isn't sure is a plan's: files that took
   rows, or let them go, after the commit it reads as of, a column not held, a row filter, a cap on rows, a transaction that altered the
   table or reads a snapshot of its own, a session that sorts NULLs its way. A remembered answer comes first, so the same statement again
   costs what it did. Its columns are headed as a plan's are, `COUNT(*)` and `1` by their own text (`an_answer_with_no_plan_is_headed_as_it_was_written`).
   `a_point_by_another_column_answers_what_the_plan_answers`, `tests/forms/by_column.slt`.
584. **A join by key answers as of one commit** (`serve::joined`, ADR-122): a row found by its key, a list of keys or a parent, with
   the row each JOIN, LEFT JOIN or table after a comma finds by its whole key, is looked up a table at a time with no plan, each
   table as it is by then. So the catalog's version is read before the plan is taken, and the answer counts only where none of its tables
   changed since (`Catalog::seen`, `Catalog::still`); else it is looked up once more, then planned. It counts on 575: a commit's
   rows are readable before the version says it is there.
   `a_join_by_key_reads_its_tables_as_of_one_commit`, `a_join_by_key_answers_what_the_plan_answers`, `tests/forms/join_by_key.slt`,
   `tests/forms/comma_joins.slt`.
585. **A change by another column changes the rows the planned one would, each to the same** (`txn::keys_met`, ADR-124): the rows an
   UPDATE or a DELETE names by another column than the key, or by a part of it, are looked for as 567's are, as of the read point, and with
   them the transaction's own that meet the WHERE; then each key's row is read as it is by then and held against the WHERE again, as a
   change by key's is (187). Rows a later commit put straight into files, or took out of them, are the plan's to tell apart. A read
   by another column in a transaction that wrote the table is the lake's rows less every key the transaction changed, and its own that meet
   the WHERE (`txn::met_here`). `a_change_by_another_column_changes_what_the_planned_one_does`,
   `a_point_by_another_column_is_the_plans_for_a_capped_filtered_or_changing_reader`, `tests/forms/change_by_column.slt`.
586. **What is worked out over the rows found is what a plan of the whole statement answers** (`serve::worked`, ADR-125): the rows are
   567's, or 584's joined to them, every one that meets what of the WHERE a look can ask, and the rest of the statement, with what is left of the WHERE, runs over them in the types a scan gives them.
   What is left of an outer join's ON has no place there, so it is planned. Its plan is kept by its
   text, so it takes nothing that a session, a user or a moment changes: the functions of `KNOWN` alone, no parameter outside the
   WHERE, and only a session in the lake's own settings and UTC. Each run starts every step anew (`fresh::renew`: the first rows of a sort
   keep a bound, which would drop another parent's rows). What goes wrong in it is planned whole.
   `a_point_by_another_column_answers_what_the_plan_answers`, `a_join_by_key_answers_what_the_plan_answers`,
   `tests/forms/worked_out.slt`, `tests/forms/worked_joins.slt`.
590. **A scan that finds a join's rows by their keys first leaves out only what the join would** (`keys_first`, ADR-126): it goes by the join's own
   filter as it lies in the scan, never by one made beside it, and not where the filter or a condition beside it may fail on a row
   (`undecided::may_fail`), as a condition below the join may be what keeps that row out. Its two ways are of one scan, and all its partitions take the same.
   Whoever waits for a join's keys waits by `join_filters::complete`, which listens before it looks: DataFusion's `wait_complete` looks first, and
   a filter completed in between leaves it waiting for ever.
   `a_joins_few_keys_are_looked_up_in_the_files_first`, `a_filter_completed_as_it_is_waited_for_is_heard_of`.
610. **A top N run twice reads each row once, and the bound of the first run never meets its own rows** (`best_pages`, ADR-143): the first run takes some
   pages of one file, the second the rest of that file and all others, so a step between the sort and the scan must say of each row by itself what
   becomes of it (`best_pages::way`: no aggregate, no limit, no join whose other side is big). The sort lets go of a row that ties with its bound, and
   the first run's last row is that tie: its rows go past the second's sort, into the one that takes both.
   `a_top_n_reads_the_best_pages_of_a_file_first`.
612. **A join that leaves rows out by key gives exactly DataFusion's rows, whoever leaves them out** (`left_out`, ADR-146): a scan leaves out only once it has all the keys, and only the keys whose
   build rows the join's condition is true of for that input of the union; a NULL key stays; and where the plan runs anew the scan stops leaving out before the join starts again (`LeftOut::off`), or a row would be
   lost whose key is no longer among the keys. The rule runs before `best_pages`, whose second run shares the keys of the first.
   `a_join_that_leaves_rows_out_gives_the_joins_own_rows`, `a_keyed_table_leaves_out_the_rows_replaced_since`.
613. **A keyed table's scan gives each key's newest row of the commit it is read as of, and no other** (`newest`, ADR-147): the log's rows with no later one of
   their key up to that commit, and a generation's rows whose key neither those nor a newer generation has, deleted rows' keys with them. What it reads of the newer keys is cut by filters on the key alone: one on another column
   may be false of the newer row and true of the one it replaced. A scan that leaves rows out waits for all its keys (`LeftOut::ready`), and says no limit of its own.
   `a_keyed_table_leaves_out_the_rows_replaced_since`, `the_newest_rows_of_a_log_are_known_as_it_grows`.
614. **A generation of a merge table's files, those one commit recorded under one `ord`, holds each key once** (`combined`, ADR-148; a NULL key too, and beside it at most one marker, `_reset`, which takes back no row of its own generation): whatever writes one writes one GROUP BY of all it writes (`query::latest_sql`, a view's fill, which can share its `ord` with the first fold beside it: `since` tells them apart). A read stands on it: a row of
   the biggest generation whose key no other part has is an answer as it is, not added up with others of its own generation. And a partial row is no answer: a filter on a merged column goes to those rows alone, never to the ones still to
   be combined. The function that combines a column is the one a query's GROUP BY has for its type (`sql_order::extreme_of`: no analyzer sees this plan). `a_view_that_groups_combines_only_the_keys_that_came_since`, `a_range_meets_the_ranges_it_meets`.
615. **A key found by its hash is compared itself before anything is said of its row** (`row_keys`, ADR-149): 64 bits are not the key. The columns compared are the key's own types, none whose equal values have different bytes
   (`row_keys::tells_apart`: no float, no jsonb, no interval). `a_row_is_found_by_its_whole_key`, `a_hash_is_no_key`, `a_key_of_any_kind_is_read_as_a_number_is`.
644. **A lookup in steps is the one SELECT it is** (`serve::steps`, ADR-165): a WITH's steps and a query in FROM go into the statement that reads
   them only where each is columns of rows that meet a condition, read once, and nothing else is in its text. The names outside are the
   step's, not its table's: `WITH a AS (SELECT id AS v, v AS id FROM kv) SELECT v FROM a` is the id. The answer's columns are headed as before,
   and what isn't sure is planned, for a reader of only some of the table's columns or rows too (`Asked::steps`).
   `steps_are_written_into_one_select`, `a_lookup_in_steps_answers_as_its_plan_does`,
   `tests/forms/lookups_in_steps.slt`.
653. **A column's rows read a zone, or the calendar, through `zone_clock`** (`Clock`, `Kept`; ADR-176): `zones::Rows`, `date_trunc::Cuts` and
   `date_trunc::days` ask once for the rows of one day or stretch, and give a clock change's rows to the zone's own rules, so a new function of
   local time uses them and never `offset_from_utc_datetime` for each row. `Clock` goes by an offset that both ends of 18 hours share: no zone has
   left one and come back sooner than 167. What a filter on a function of a moment asks of the moment itself (`date_trunc::asked_of`) is a range
   that starts and ends at moments cut to themselves, and nothing where the clock reads a day's start twice or never.
   `a_clock_says_what_its_zones_rules_say`, `many_rows_are_moved_as_each_is`, `a_filter_on_a_day_is_asked_of_the_moment`.
639. **A statement reads every table as of the one moment it was planned** (`query::stands`): the entry of its `$deleted`, where its log starts and
   where it ends are found as it is planned and go with the plan (`Pruned`, a slice's `Stood`), and a scan looks up nothing by the table's name. By then the
   name may be another table's (CREATE OR REPLACE, or DROP and CREATE), whose `$deleted` holds none of the old rows and whose log starts later. The end of the
   log is fixed first and the entry under the name asked after: still the table's (`Itself`), so each row under the name up to that end is its own. Where it
   isn't, the read is refused (40001) and the statement planned again (`session_reading`), or, a member's part, run where it was asked. A keyed table's log
   is read as it is planned, and asks once it is (`tail_bounded`).
   `a_view_replaced_between_a_querys_plan_and_its_scan_is_read_whole`, `a_view_of_rows_replaced_between_a_querys_plan_and_its_scan_is_read_whole`,
   `a_table_in_the_hot_log_made_again_between_a_querys_plan_and_its_scan_is_the_old_one`, `a_keyed_table_made_again_as_it_is_read_is_the_old_one_or_refused`,
   `a_view_replaced_as_several_nodes_read_it_is_read_whole_or_refused`.
