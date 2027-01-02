# Views kept current

The invariants to read before changing views, windows and watermarks, stream joins, flows, feeds, views run again by key or whole, measures and facts (`views.rs`, `rerun.rs`, `fresh.rs`, `finish.rs`, `measures.rs`, `facts.rs`, `feeds.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

24. **A window is emitted once** (`views::emit`): the rows and the `emit:{view}` producer's seq
   (the watermark, µs) commit together, with `prev` = the last watermark.
41. **A watermark only grows, and comes from the source's own rows** (`views::newest`): the
   newest event time in its files' ranges and in each log segment after them. Read the view (or
   the source's rows) only after working it out: views commit with their rows, so what is read
   then includes every row the watermark counted.
42. **A row inside a session already emitted is late** (`views::sessions`: the `_last` join, per
   key, against the view's own rows). Without it a late row re-emits its session, longer
   (`harness.py sessions` fails). The `w/{v}` bound is a lower bound: written after the append,
   stale is only slower. A run whose append was a conflict (another one emitted first) moves none: its
   sessions aren't in, and a bound past them would leave them behind (`a_session_views_overtaken_run_moves_no_bound`).
45. **A view's or task's rows go into its table by position, cast** (`query::cast_as`): strings
   a query reads from files are views, the table holds plain ones. `with_schema` refused them, and
   a view that took a string from a table it joins failed every flush (`harness.py asof`'s
   `venue`).
57. **What follows a table follows its changes, or the change is refused** (`views::can_follow`,
   `views::derive`). A view that adds up subtracts the old rows (and needs a count, so a group a
   change empties goes); a row-by-row view over the table alone carries each source row's
   `_row_id` and `_created_at` (`View::ids`, `carry`) and drops its rows of old versions into
   `{view}$deleted`. Windows and sessions emitted once, min/max, joins and tasks can't take a row
   back: refused. Only a change that takes a row back is asked (`change::run`, after its rows are
   worked out): one that matches nothing is `rows: 0`, and one that only adds rows (a MERGE that
   matched none) is followed as an INSERT is; dbt deletes a model's matching keys on every run.
   `harness.py changes`: the view checks and "refused: …"; `found`: "dbt's snapshots…".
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
77. **The inline views the sequencer holds flushes to are reloaded after every view made or
   dropped** (`views::forget`), and a cache that changed meanwhile is never overwritten with an
   older one (`views::bound` checks it's the same). A stale set refuses every flush of the new
   view's rows forever. **A flush's view rows are made by the views there are as it is sequenced**: it names the
   inline ones it feeds, each with its id (`Flush::made_by`, `views::fed`), and goes back to be packed again when one of them is
   another now, dropped and made again under its name or swapped. (Only those it feeds: a big flush would never land beside a job
   that makes views of other tables.) One replaced while its rows are worked out fails no write: they are worked out again
   (`derive_hook`). And a view's DROP holds its tables' rows until it is done (`ddl::rows_held`), as a table's does: a flush on its way would land
   past where one made next under the name starts, and count twice there. `rows_made_by_a_view_replaced_since_go_back_to_be_packed_again`
   fails without either.
103. **A feed's rows and its offset commit together** (`feeds::shard`: producer
   `feed:{view}:{partition}`, seq = the next offset, `prev` = the offset it read from): every
   record lands once whichever node runs the partition; a refused append starts again from what
   was committed. `harness.py kafkas`: "a view fed by a topic on three nodes, one killed, then the
   leader: every record once".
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
200. **A view's plan is kept from one write to the next only when nothing of that write stays in it**
   (`fresh.rs`): a view or streaming task whose SQL reads the new rows alone (its session registered
   no other table, or only ones whose rows are looked up: 687) and calls no function that may answer otherwise next time (`now()` is folded as
   it is planned) keeps its physical plan, keyed by its SQL, the rows' columns, the partitions and
   the lake's functions (`f/`). The rows are a table with no statistics (DataFusion answers a
   `count(*)` from exact ones), and each write resets every operator's state, as DataFusion runs a
   recursive query's plan again, with that write's rows in the leaf. A kept plan is taken out while
   it runs and kept again only after its run succeeds (at most 8 a key): two writes at once never
   share its operators' state. `harness.py flows`: "a kept
   plan keeps no write's count…" (1, 1, 1, 1, 1 with exact statistics) and "…nor its time" fail
   without them.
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
284. **A view of windows is kept by key only when each key's rows come from that key's rows alone**
   (`rerun::window_keys`, `partitioned`, `within`): one table read alone under its windows, or tables inner-joined on
   them (`joined`: each table has a column of the key's type equal to each key, through the joins' conditions and the
   filters over them), columns every window partitions by (a stack's shared ones), each selected as it is (`traced`). A
   run then reads only the touched keys' rows under the windows (a semi join below the lowest one, or below each joined
   table: `cut`), so every partition it works out holds all its rows (RANGE frames of offsets, over a table or a join on
   its keys: only the rows within the span they reach from the changed rows, the view's rows outside left as they are:
   `rerun::Frame`, `Span`, G1e); a key column is first kept to the touched keys' least and greatest (a GROUP BY's too), only where none of them is NULL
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
   again…" (it doesn't tell the two runtimes apart any more: with a view's runs and their plans' tasks put back on the node's,
   12-24, a writer waited the same 7.7 ms; `a_heavy_plans_partitions_start_on_the_queries_runtime` holds the tasks).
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
490. **A view's rows read the tables it joins as of the commit they were packed as of** (`Flush::packed`, M18b2). A GROUP
   BY view that joins other tables (`View::looks_up`) derives an append's rows from them as its node has them; a flush
   packed before one of them was written since goes back to be packed again (`log::commit`, `Owes::joins`), and so does
   a write to one that works the view's groups out again, or adds the view's partial rows, when the view's source was
   written since it was packed. While such a write is packed and sequenced, the source's appends wait (`views::holding`:
   a `Sequencer::hold` that its own flush passes), so it is never sent back for long. Rows for a joined table through a
   door (`Log::queued`) take the leader's checked path (`constraints::queue`) and its lock, as an enforced UNIQUE's do,
   and reach the view there. An append to one plain table it joins, alone of its tables in the flush, adds its rows'
   partial rows, as an append to its source does, where the table's rows reach the query only through inner joins or an
   outer join's kept side (`rules_of_change::appends_alone`); any other write works the groups it touches out again (M18b).
   Groups worked out again for a change come from their rows as they stream through the view's query (`rerun::after_change`,
   `after_writes`), past the few rows gone (`without`): neither they nor the table are held, which one changed row of a big group would ask for.
   `cargo test --lib a_write_packed_before an_append_to_a_joined_table a_changed_rows_groups_are`
491. **A row view of the tables it joins keeps each row's source row id** (`views::by_source`, M18c). A view without GROUP BY
   over inner joins of this lake's plain tables gets `View::looks_up`, as a GROUP BY one does (M18b), and its `$deleted`
   when made: its rows carry their source row's `_row_id` and `_created_at`, one source row's as many as it matched. A
   change of its source, or a write to a table it joins, works the source rows it touches out again in its commit
   (`rework_rows`: `rerun::after_writes` keyed by `_row_id`, the ids carried through the query): the rows it holds of
   them go to `{view}$deleted` by the versions read from its table, never a version guessed from the source's, and
   their rows now take their place. A row view of it carries those ids on. A view that reads a table it can't follow (in a
   subquery, a view, …) runs whole (`Source::unfollowed`, ADR-088). An outer join follows writes to either side (M18d, F2): the written rows' matches, and the other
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
   Newest by `sequence_by`, else by the commit that changed the row, and of one commit's rows the one inserted later:
   `rerun::with_changed` adds `__changed`, the greatest `_version` of the tables in its FROM, and `__row_1`, … (each
   one's `_row_id`), which `top.rs` reads as commit order (a row the change added is newer than any kept) and the view
   never keeps. So a view filled again answers as the one kept
   from each change (rows that one source row gave, `unnest`, tie: say which is newest with `sequence_by`). `delete_when` (a column, not kept, or a condition) ends a key whose newest row it holds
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
578. **A run that goes in steps ends where one run would** (`rerun::run`, `rerun::step`, ADR-120). A view of each key's first row far
   behind takes the rows added since in steps of about 2 million, each a commit with its mark (`done`) and cut once the run has its
   slot (`run_step`: what comes while it waits is another step's), and ends no earlier than the
   commit that was the newest as it began: a REFRESH waits for the last step, and only that one marks a tick. A row deleted or
   replaced since, or its changes no longer whole: one go. `cargo test --lib first_rows_far_behind_are_taken_in_steps`
599. **Views changed with the ones that follow them are swapped in in one commit** (`ddl::swapped_together`, ADR-047 §4). Each new
   materialized view of the set is made under a staged name (`sys::next`, one job's for all), over the staged ones it reads, plain
   views of the set written into it, and filled while the old ones answer. Then the old ones' runs are held still, the new ones
   brought up to date in order, and under the lake's lock `read_as_far` compares: each new one has surely read every row of the
   tables outside the set that the old one can have shown, however many views are between, so no answer goes back; from that look to the
   commit the writes wait of every such table that an old view kept in each write's commit reads, itself or through others of the
   set, or looks up (`sources_held`). One behind: let go, wait, again; at the fifth try those writes wait from before the new ones'
   runs, 3 s at most (`HELD_MOST`), and one still behind is refused (55006) with the old ones as they were. The commit (`swap_all`)
   writes every entry with the names and the query its statement gave (`unstaged`), never a staged one, and leaves the views in the
   shares that hand them out: no commit after it is part of the swap, so an error past it is logged, not the apply's. A set with one
   view that can't be made beside (`fits_beside`: fed by a topic, published, EMIT FINAL or a stream join as it is or will be, turned
   plain or materialized, …) is dropped first and made again whole (`remade`), as the plan says, or the apply's answer where only
   making it tells (`dropped_first`). What a stopped leader left goes together (`replace::drop_stale_staged`). `cargo test --lib a_view_set_`
   A query planned before the swap and scanned after it reads the old views whole (invariant 639).
   A write that asks what follows its table takes the list of views and each one's table in two reads: where a table is gone by the
   second, the list is read again (`views::tabled`), and the write isn't refused.
611. **Counts of distinct values are kept from a change only on rows that are exactly their table's as of the last run** (`counted`,
   `rerun::exact_mark`, ADR-145). Such a view's every run, by key and whole too, reads its table as of its commit (`session_as_of`) and
   marks that commit with its own; a run whose last mark isn't its last run's works its groups out from the table. What came and what went
   are read a commit at a time where any row went, so one that came and went between two runs is in both. One row's coming must change
   nothing of another's: no window, GROUP BY or LIMIT under the view's own, no `_version`. A branch's REFRESH takes the mark with the rows.
   `counts_of_distinct_values_are_kept_from_what_came`, `a_refreshed_branchs_distinct_counts_are_worked_out`.
616. **First rows are worked out exactly as of their run's commit** (`rerun::work_plan`): the next run adds to them the rows of the
   commits since (`rerun::added`), so a row of a later commit read already, from a file a load or a tier round put there between the
   run's number and its read, stood there twice (12-26: 21 looks of 251 beside loads and updates).
   `cargo test --lib a_first_rows_view_never_holds_a_row_twice`
617. **A window's new rows go on from their key's last row only when every one comes past it** (`goes_on`, ADR-169): a row before it, or beside it
   where a place, a `lag` or a ROWS frame reads one row at a time and the view shows no `row_number()` to tell which came first, has its keys worked
   out from the table. Never a running total of a FLOAT or a DOUBLE: added in another order, its last digits differ from the query's.
   `windows_go_on_from_each_keys_last_row`, `a_tie_at_a_keys_last_rows`.
618. **A window kept once is changed by the joined tables' writes until it is kept, and never after** (`once`, `View::looks_up` on `{v}$open`, ADR-170):
   each group a write came too late for counts one late row (`late_groups`). Only the first table's time says when a group is over; another
   table's is refused by name. A window is cut in a commit of its own, then read as of it: a write sequenced before it is in the window, one
   packed before it and sequenced after goes back (`log::Owes::marked`) and is late. `windows_kept_once_take_the_writes_to_the_tables_they_join`,
   `a_write_beside_a_windows_cut_is_in_it_or_late`, `a_cut_window_has_its_rows_of_the_log`.
682. **A change is taken by its difference only where the change or the view's own rows show what stays** (`by_difference`, ADR-208): a sum of
   what may be NULL needs a value left in its group, a min or a max one at least as low or as high, and a view with no `count(*)` a row; a group with
   no row left gets a marker, so that nothing of it comes back with the next row of its key. Else the groups are worked out from the table
   (`rework`). Never a sum of DOUBLEs, nor a view that another follows. `a_change_is_taken_by_its_difference_where_it_shows_what_stays`,
   `views_taken_by_their_difference_are_their_queries`.
683. **A view over joined tables is kept from each change with keys or without, and a joined table's change is a difference only where its rows
   say all of it** (`views::looked`, `rules_of_change::plain_joins`, `appends_alone`, ADR-210): that table on one side of each join only, never on one
   that comes out NULL, and nothing else written with it. Its old rows are whole: a keyed table's are read by its written keys as of the commit
   before (`rerun::Written::rows`), under the lake's lock, the first table's appends held (`views::holding`). Else the groups or rows it touches are
   worked out again. `views_that_join_keyed_tables_take_each_change`, `views_of_joined_tables_are_their_queries`.
652. **A view's DISTINCT ON is kept as a window only where the planner reads both alike** (`views::first_said`, `top::same_first`, ADR-175): one input,
   the same columns, keys and order, by the two plans and not by their words. Under a LIMIT, a GROUP BY or a join it stays a DISTINCT ON.
   `a_distinct_on_is_each_keys_first_row`, `first_rows_through_joins_are_kept_from_what_came`.
687. **A joined table's rows are looked up for a change only where one left out can be in no row of the answer** (`looked_up::met`, ADR-216): each table by its
   whole key, through equalities that every row of the answer holds, or an outer join's ON from the side it keeps to the side it pads; the change's own rows on no
   padded side. All are read as of one commit (680), and the plan kept over them is for the tables' shapes then (`looked_up::found`), holds no row of any
   write (200), and is told no row count.
   `a_joined_tables_rows_are_looked_up_by_a_kept_plan`.
684. **The changes of a live view of totals are read from which groups its log says a commit touched, and each group's row from the view at one commit**
   (`view_changes`, ADR-213): a group whose newest touch is past that commit is left for the next read, never given with a row it doesn't have yet, and a
   fold that passes meanwhile has it read again. So whoever applies each row by its key, an `upsert` or a `delete`, and goes on from the last commit it read has the
   view's answer. Refused where one group's touch doesn't say which rows change: a LIMIT, a window over the groups, an answer without its keys.
   `a_reader_of_a_live_views_changes_has_its_answer`.
