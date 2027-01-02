# The optimizer and SQL's answers

The invariants to read before changing optimizer rules, joins, as-of joins, row patterns, numbers and their rounding, what runs learned (`optimize.rs`, `learned.rs`, `asof.rs`, `fsum.rs`, `literals.rs`, `matcher/`, `in_turn.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

43. **An as-of join is never run as a filter.** The marker errs if executed; a plan shape
   `asof::Rule` doesn't know must fail loudly, not return every earlier row. And no WHERE may be
   pushed into its looked-up side (`KeepOuter`; `asof_check.py`'s "filtered after the join"
   differs from DuckDB without it).
47. **Float sums keep their error term everywhere** (`fsum.rs`, `fvar.rs`). A sum of DOUBLEs is a pair (sum,
   error) in every state: partial aggregates, what crosses the nodes, windows; so are a variance's and an average's
   sums (`fvar::Moments`). An operator that added partial sums as plain doubles would bring back order-dependent answers
   (TPC-H q15's `= max(...)`, TPC-DS q39's `stddev_samp / avg`: 11-08 audit H5); `harness.py sums` compares with
   `math.fsum` on every node; `cargo test --lib fvar::`.
63. **DataFusion settings that have their own switches are changed through `set`**
   (`enable_dynamic_filter_pushdown`): assigning the umbrella field left the joins' own switch on,
   and a changed table's anti-join (a filter since ADR-180), planned with its dynamic filter built, failed when the query
   around it swapped its sides (`harness.py changes`' spread query fell back to one node).
114. **An async function works wherever SQL's own do** (`optimize::AsyncBelow`): in a GROUP BY,
   an ORDER BY, a window or a COUNT(DISTINCT), a projection below computes it. A spread plan
   lets `AsyncFuncExec` (`async_func`) split, so each node runs its own rows. `harness.py
   functions`: "a Python function anywhere a SQL one goes…" and "…each node runs its rows
   through its own workers" fail without them.
133. **A time without seconds is a timestamp** (`optimize::seconds`): the `Seconds` optimizer rule
   gives a literal DataFusion would cast its `:00` before it is folded, and `query::strict` does
   the same for rows being written. `harness.py found`.
140. **`to_timestamp` answers a TIMESTAMPTZ of microseconds in every session**, as Postgres's and DuckDB's does; `to_timestamp_seconds`,
   `_millis`, `_micros`, `_nanos` and `from_unixtime` a TIMESTAMP with no zone in a session in UTC, a TIMESTAMPTZ in any
   other (`optimize::register_zoned` re-makes DataFusion's functions with `naive()` config, and again in
   `with_updated_config`): a TIMESTAMP is the session's clock (507), and what they were given is an instant
   (ADR-086). Text naming a zone is converted to UTC. `harness.py found`, `tests/forms/zones.slt`, `to_timestamp.slt`.
190. **Spark's functions never change DataFusion's answers by default** (`store::spark`): only
   names DataFusion doesn't have are registered. Spark's versions of shared names come only with
   `SET language = 'spark'` (`datafusion.sql_parser.dialect = 'spark' | 'databricks'` is the same setting, `set::language_named`), or under names of
   their own (`spark_floor`, `sparksql::renamed`), which only `spark_sql('…')` writes for them.
201. **An inner join runs before a LEFT JOIN only when it reads nothing of the LEFT JOIN's padded side**
   (`optimize::OuterLast`): `(a LEFT JOIN b) JOIN c ON a.x = c.y` is `(a JOIN c) LEFT JOIN b`, never
   when the inner join's keys or condition name a column of `b` (its NULL-padded rows would meet
   it), and never past an as-of join (`asof::marked`: its plan has a shape of its own). The order
   rule then sees the inner joins together; it counts an equality in a join's condition as a key
   (`optimize::equalities`), since filters pushed into joins become keys only a pass later, when
   projections already sit between them. `join_order.py`: "past an outer join, written badly, joins
   the returns last" and "under an exists, written badly, starts from the nation" fail without
   them; `tpcds_check.py`: 99 of 99 the same as DuckDB.
204. **A global min/max skips only rows that can't change any of its answers**
   (`optimize::MinMaxBounds`): DataFusion's filter for one (`a < least so far OR b > greatest so
   far`), which the scans skip row groups and hot batches by, leaves out a min or max of anything
   but a column, and one whose column has been NULL so far; nothing above the scan checks those
   rows again, so `min(a), max(b + 1)` came back too low and `min(a), max(c)` NULL (0.30 and 0.31.0
   too). Unless every bound fills at once (one aggregate; several of one column, or of columns never
   NULL, and none with a FILTER), the aggregate keeps a filter of its own and the scans keep theirs,
   which never moves from `true`. `harness.py minmax`: three of its seven checks fail without it.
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
244. **What a run learned is a part of its history row, and only what it can vouch for**
   (`learned.rs`, ADR-050): a query of `PONDRA_LEARN_MS` or more keeps each filter on a table 2× or
   more off over 1,000 rows or more, named by its table and `learned::about` (the same text from the
   logical plan and the running one). A filter that a join's dynamic filter, a top-N, a min/max or a
   limit may have cut as it ran teaches nothing. `pondra.learned` reads the history the caller may
   read and is never a remembered answer. `harness.py plans`.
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
292. **A join builds a table a thread only where that gives the same rows** (`optimize::SharedBuilds`): a
   join whose side to build has a million rows or more, whose rows are then grouped by its keys
   alone, or a semi or anti join checking only its keys of a table of 50,000 rows or more for a
   million rows or more, hashes both sides by the keys instead of building one table every thread
   probes (not where the other side's scan looks its keys up itself, 540: TPC-H q4); never a NOT IN's (null-aware: its one table must see every NULL of the
   subquery, as DataFusion keeps it), a HAVING's few groups (`HavingBuilds`) or a spread query's
   joins (its exchanges are the spread analysis's). `harness.py hot`: "NOT IN a subquery with a
   NULL keeps no row…" fails with a NOT IN hashed (the threads that never met the NULL keep their
   rows).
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
360. **A row pattern is matched in the standard's order of preference, and only a window function sees it**
   (`pattern.rs`, `matcher.rs`, ADR-073): `MATCH_RECOGNIZE` is rewritten where SQL comes in into plain SQL
   around `pondra_match` (or `pondra_matches` where a skip rule lets matches share rows), so the result cache,
   a spread query and history see ordinary SQL. Its `PATTERN` is read by the matcher's own parser, since
   sqlparser takes `a {- b -} c`'s `{` for a count. A lake table's ties on the `ORDER BY` go in `_row_id`
   order, so every node and every run finds the same matches. A coded error raised inside the window function
   keeps its SQLSTATE (`matcher::external`). `harness.py patterns`: 600 random patterns == a reference matcher
   written from the standard; three nodes == one node.
401. **An INSERT's literal rows are DataFusion's, without its planner** (`literals.rs`, from `write::rows_of`):
   a `VALUES` of literals, casts of them and the statement's time functions is built as the planner would
   build it (its own `sql_to_expr` and `simplify`, one start time a statement, the session's
   `optimize::config`, `optimize::seconds`, `values_typed`'s casts, a cast to an integer rounded as
   `casts::Rounds` rounds it), and anything else (another call, arithmetic, a placeholder, a cast that
   fails, two types in a column, a session's own settings) is planned. Only how the batch is made changes,
   never where it goes. `cargo test --lib literals` compares both paths value by value.
403. **A lateral over a function's rows is one unnest pass** (`lateral.rs`): `FROM t, f(t.x)`, `CROSS JOIN
   LATERAL`, `LEFT JOIN LATERAL … ON true` padded with NULL. Any other subquery that reads the outer row, a
   LATERAL's too, is DataFusion's where it joins one right (`correlated::stock`), and else is written to run
   once for all of the outer rows (`correlated.rs`, `pushed.rs`). Outer rows it reads twice must be the same
   each time (`steady.rs`), or they are held for both (`named_once::held`); in a recursive query it is refused.
   `harness.py lateral`, `tests/forms/correlated.slt`, `tests/forms/outer_rows_held.slt`.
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
   A join built in parts from a whole table, with no `KeysExec` on its probe side, is given a filter that holds nothing
   (`idle_keys.rs`, the next rule): its own would be a range of all its keys, which few scans can skip by where that is a whole table's, and a look in
   one table of their bits (ADR-192: a key that is in is always found, whatever part built it; the crate's
   `a_filter_of_all_parts_keeps_what_meets_one`), and every partition would wait for the others to make it (TPC-H q9: 157 ms with it, 124 without, from memory). A build side with
   a filter, or one collected whole, keeps its own.
   `cargo test --lib keys_below::`, `cargo test --lib idle_keys::`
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
   A WITH query named twice that draws its rows anew at each run (`random()`, a LIMIT whose order leaves ties:
   `steady::redrawn`) is held whatever it costs, as the rows must be the same (`named_once.rs`): it is planned whole on
   its own and is a leaf (`OnceExec`) to every rule above, which may push no bound or order into it; `reuse::Onces`, the
   last rule, gives its uses one held copy. A plan with one is not kept for a later run (`fresh.rs`).
   `cargo test --lib reuse::` `cargo test --lib named_once::` `cargo test --lib a_plan_that_holds_rows`
478. **A grouping by a dimension's text columns groups the big table by its keys first** (`eager.rs`, eager aggregation).
   An aggregate over inner joins whose grouping names two text columns or more, or grouping sets, from whole tables
   that give no aggregate an argument and join by equalities (the dimensions), is planned as a grouping of the rest by
   the columns the dimensions join on and its own grouped columns (all of fixed width), the dimensions joined to those
   groups, and the grouping done again: a sum of sums (never a float's: its one sum is rounded once, `fsum.rs`), a sum
   of counts (0 for none), a least of least values and a greatest of greatest by the query's own functions (DataFusion's
   lose a NaN), an integer's average as its sum over its count. A BIGINT's first sums are kept in 128 bits, whatever rows
   the joins drop, and the second is refused past its range as the query's own (`checked::in_two`): DataFusion's wraps
   round, and answered -9223372036854750810 (12-26). No argument may fail on a row the joins drop (650). A grouping with no aggregate (a DISTINCT, which would be grouped again and again), DISTINCT, FILTER or ORDER BY
   inside an aggregate, any other aggregate, a filtered dimension, and one text column alone (TPC-DS q05 was 8% slower)
   leave the plan as it was. Where the rest's groups are found by their keys' places (`few_groups::near`: whole numbers,
   8,192 groups or fewer, 16 rows each on each core) it is grouped first by any number of keys, whatever the dimensions give the
   grouping, and they may be filtered, as long as the joins keep half of its rows: TPC-DS q99 at SF5 57 -> 41 ms, q70
   93 -> 49. It looks through a projection of columns as they are (the join order puts one over the joins it reorders)
   8,192 groups or fewer, 16 rows each) it is grouped first by any number of keys, whatever the dimensions give the
   grouping, and they may be filtered, as long as the joins keep half of its rows and half a
   million rows' joins are saved (q77's 300,000 were 7% slower): TPC-DS q99 at SF5 57 -> 41 ms, q70 93 -> 49. It looks through a projection of columns as they are (the join order puts one over the joins it reorders)
   and runs just after the join order. At SF10 in process against main: TPC-DS q22 3.46 -> 0.42 s,
   q86 0.079 -> 0.070, q23 1.89 -> 1.80; every other TPC-H and TPC-DS plan as it was; the same answers.
   `cargo test --lib eager::`
480. **A filter works its conditions out in turn** (`in_turn.rs`): each on the rows the ones before it kept, and on only
   the columns it reads, as DuckDB's selection vectors do. DataFusion works an AND out a level at a time and copies a
   batch, all its columns, for the next level only where one condition alone keeps a fifth of the rows or fewer;
   otherwise every condition runs on every row. `InTurn` runs the conditions on the whole batch while they keep more
   than a fifth of its rows (a mask, ANDed), then on the rows left (their indices, each condition's own columns taken).
   A row's answer is the same, no condition runs on a row it didn't before (no error the written order hid shows up),
   and the conditions keep their written order. `Turns`, last of the physical rules, has each filter of two or more
   conditions run with `InTurn` for its predicate, and it stays the filter it was to everything that looks at a plan:
   `shown::ShownExec`, which 481 and 520 use too, answers with the operator's own downcasts (`downcast_delegate`), name,
   EXPLAIN text, properties and estimates, and a rule says only how it runs (`shown::Runs`). It replaces `AndsOnce`'s
   right-deep ANDs. q6's five conditions: 14.2-17.8 ns a row as DataFusion plans them, 8.5-10.0 right-deep, 4.9-5.6 in turn. In a node, hot, TPC-H SF10: q6 0.65x, q12 0.64x, q19 0.82x, the other
   12 it touches level; TPC-DS SF1 0.98x in all (q28 0.53x); SF10 the same within the noise (the 34 that swung, cold:
   0.97x, 0.87x to 1.03x each); every answer the same (`logs/round36/in-turn-2026-12-01.txt`).
   `cargo test --lib in_turn::`
481. **A partial aggregate finds few groups with a table of its own** (`few_groups.rs`). DataFusion finds the group of
   a row of two or more keys a column at a time (a hash of each, a probe, each column compared in its own pass), and
   of one string key by its bytes: TPC-H q1's `GROUP BY l_returnflag, l_linestatus` took 14.6 ns a row at SF10, a
   third of the query. `few_groups::Few` reads each key as one 128-bit word (a fixed-width value's bits, a text's
   word, 645; NULL a word no value has) and finds the group with one hash and one
   probe of a table that stays in cache; the accumulators are DataFusion's own, made as it makes them, taking the same
   rows, arguments and filters. Past `MOST` (8,192) groups, once more than half of 4,096 or more rows began a group of
   their own (a sign of many: TPC-DS q01's customers by store go on after one batch), at a batch with a longer
   text where the tables' counts don't say that there are 16 rows for each group (or its texts are too much to keep), or
   where the memory pool refuses the table's growth, the groups so far go up as they are and the rest of the input, that
   batch first, goes to DataFusion's partial aggregate, whose numbers EXPLAIN ANALYZE adds to its own: a partial aggregate may send a group up twice, and the final one merges them.
   Until then, while nearly every row is a group of its own (`Alone`), each goes up as the state its values alone make, ungrouped
   (`alone` in EXPLAIN ANALYZE): nine in ten of a batch's first 256 rows, and eight in ten of the rows so far of a thousand keys,
   counted over all batches, since groups that come round again and again look so in each batch. `FewGroups`, last of the
   physical rules, does so for a partial aggregate of one grouping set over input in no order, with no limit, no dynamic
   filter and no DISTINCT or ordered aggregate (a key that a filter gives one value in every row is no order: our DataFusion's
   `AggregateExec` leaves it out, where the published one finds such input's groups a row at a time: TPC-DS q78 0.70 of the time, q39
   0.76), whose keys are fixed-width, boolean or view columns, two or more of
   them or one string (one fixed-width key DataFusion finds about as fast); it stays that aggregate to everything that
   looks at a plan (`shown`, 480). TPC-H SF10 hot, both nodes up and
   interleaved in both orders: q1 0.89-0.92x with the rule on against off in one program (0.93x against main); q4, q5
   and q21 (which it takes or hands on) 0.98-1.01x; q3, q7, q9, q12, q16, q20 and q22 level within their A/A spread.
   TPC-DS SF1 0.995x over the 99, the ten it flagged level when run 41 times in both orders, every answer the same;
   SF10, one node at a time, 0.973x over the 99, q01 0.955x. Against main, q5 read 1.05x where the rule on and off in
   one program read 0.99x: two programs differ by where their code lands, so a few percent is settled within one.
   `cargo test --lib few_groups::`
520. **No part of a join waits for a part nobody reads** (our copy of `datafusion-physical-plan`, `hash_join/shared_bounds.rs`).
   A hash join that builds one table for all its parts tells its keys to its other side's scans (a dynamic filter), and
   DataFusion's has each part wait until every one has said the table is built. A part of an outer join with no rows to join
   drops its other side unread, and with it one part of such a join within: the others waited for ever, with nothing running
   (12-22: `a JOIN (SELECT … FROM small JOIN big …)` with both sides of the outer join hashed in parts). All parts share one
   table, so the first says all there is, and ours waits for that one alone. A semi, an anti or a mark join drops its other side
   sooner still: once each of its first side's rows has its match. The crate's `a_dropped_partition_holds_up_no_other` and
   `a_join_of_marks_stops_once_all_are_matched`, tests/forms/joins_in_parts.slt
521. **A key a plan says its rows have is one they have** (`true_keys.rs`). DataFusion drops a DISTINCT, a sort key and a
   grouping column that a key tells, and makes a join to a table by its key a look whether a row is there. Its nodes
   carry the keys up (`FunctionalDependencies`), and three of them say too much: an unnest (a row for each value of a
   list), a GROUP BY over a join (`GROUP BY c.id, o.status`, `c.id` a PRIMARY KEY, came back unsorted by status), and a
   table with NULLs in a UNIQUE column. `kept` puts their keys right, from the lowest node up: in
   each relation of a FROM as it is planned (`Relations`: the columns allowed beside a GROUP BY, a window's frame), and
   before each optimizer rule that reads keys (`ByKeys`), since the rules between make nodes anew. A new DataFusion rule
   that reads `functional_dependencies()` goes in `BY_KEYS`; a rule of ours that does (`one_row::by_key`) runs
   where they were just put right. A lake's table tells its PRIMARY KEY at its name in the FROM, which a step made anew
   from the one below it doesn't: values are put into the steps that read them alone (`bound.rs`), not by DataFusion's
   `with_param_values`. `cargo test --lib true_keys::`, `a_parameter_makes_only_the_steps_over_it_anew`,
   tests/forms/true_keys.slt, tests/forms/subqueries_by_key.slt
522. **Rows are in the order their plan says** (`true_orders.rs`). A physical step says which of its columns hold one
   value, are equal or in order, and `EnsureRequirements` leaves out the sorts that makes needless. Three steps say too
   much: a GROUP BY of several GROUPING SETS (its input's word, though it leaves columns NULL), an outer join (of the
   side it fills with NULLs: `LEFT JOIN b ON b.k = a.id AND b.kind = 'x' ORDER BY b.kind, a.v` came back by `a.v`), and
   a join of two sides in order (tied rows of the one repeat the other's order). `holds` is what each may say: `Placed`
   orders the joins' keys first, a pass of `EnsureRequirements` that makes joins anew, and has the steps say that while
   the sorts are placed (after is too late: a top-N whose sort looked needless is a LIMIT by then). `TrueOrders` has
   them say it once more before the check, since a rule that makes such a step anew takes it back. A plan that misses a
   sort gets it at the check (`Met`), where it was refused. An operator of ours that puts out NULLs or repeats rows says
   so in its own properties. And one value in each partition isn't one in all: a UNION ALL whose branches each write a
   label says nothing of it while the sorts are placed, or a top-N by `label, x` keeps rows by `x` alone (its partitions
   share one bound); and partitions merged by one order are in no other (`SortPreservingMergeExec`, in the copy of
   DataFusion). `cargo test --lib true_orders::`, tests/forms/true_orders.slt; the merge's own test is
   `test_merged_rows_have_the_order_they_are_merged_by`, in the copy's workspace
655. **The rows of a LIMIT and an OFFSET are cut by their own order, and then sorted by another** (`cut_first.rs`).
   `EnsureRequirements` hands a sort down through every step that keeps its input's order, a limit too, which then cuts
   other rows: `SELECT * FROM (SELECT * FROM t ORDER BY a OFFSET 6) q ORDER BY b` left out the first six by `b`. `Placed`
   (522) places the sorts of a limit below an order that is asked for by itself, and hands the rule one step with nothing
   below it; so too for a sort that has its LIMIT (`ORDER BY y LIMIT 100` below `ORDER BY y, x` merged by `y` alone, and
   nothing sorted by `x`). A step of ours that leaves rows out by the order they come in asks for that order (`required_input_ordering`),
   or is held so too. Nor does the rule see the steps over a sort that the answer or a limit takes the rows of: `SELECT
   upper(name) FROM (SELECT * FROM t ORDER BY a) q` dealt them out to every core, and gave them as they came. A test of an
   order needs more rows than one batch, or batches of two. `cargo test --lib cut_first::`, tests/forms/cut_first.slt
656. **A merge join's condition reads the columns it names** (`merge_joins.rs`). A query run again because memory ran out
   (`query::frugal`) joins by sort-merge joins, which nothing else plans, so what is wrong in one is a wrong answer only under
   load: DataFusion's moved a projection below such a join and left its condition reading the old places (a sum of 830 for 3,240
   under 16 MB), read a turned join's columns side for side, and passed over a condition that names no column. No rule goes
   through one that asks a condition (`around`), and `Conditions` puts each as the join reads it. A new way to run a query again
   passes every record that way too: `PONDRA_SQL_OPTIONS=datafusion.optimizer.prefer_hash_join=false` and `tools/forms_check.py`.
   `cargo test --lib merge_joins::`, tests/forms/merge_joins.slt
486. **A subquery's ORDER BY holds for what reads its rows in turn** (`kept_order.rs`). DataFusion's planner drops it
   (`enable_subquery_sort_elimination`, off in `optimize::config`), and nothing below asks for an order nobody said. `kept`
   reads each statement's and each view's plan as it is made (`engine::planned_in`): the statement's own answer through
   projections, filters and aliases keeps its sort, and so do a LIMIT's rows; `array_agg`, `string_agg`, `first`, `row_number()
   OVER ()`, `lag`, a `DISTINCT ON` that say no order of their own are given the subquery's keys (`carried`: one it doesn't
   select under `__pondra_order_N`); every other sort is dropped, as before. A new aggregate that takes its rows in turn goes
   in `IN_TURN`. A DISTINCT one that says no order gives its values from the least to the greatest, as Postgres's (`ordered_aggs::OverLists`
   sorts the list once it is made: an ORDER BY in the call would sort every row). `cargo test --lib kept_order::`,
   `cargo test --lib ordered_aggs::`, tests/forms/kept_order.slt
573. **A sort of numbers gives DataFusion's order to the bit** (`packed_sort.rs`). A row's keys (integers, floats, booleans, moments,
   DECIMALs of 64 bits) are one number of 128 bits, compared as arrow compares them: NaN's sign and -0.0 too, for a sorted merge
   above compares the same rows its way. Keys that don't fit, or memory refused, hand the rows held and the rest to DataFusion's
   sort, which spills. The step names and shows itself as that sort. `cargo test --lib packed_sort::`
574. **A window answered a batch at a time answers what DataFusion's does, for every type** (`windows_by_batch.rs`). It takes a
   `BoundedWindowAggExec` whose rows come sorted by group and whose functions are all `row_number`, `rank`, `dense_rank`, `lag`,
   `lead`, `first_value` or an aggregate over a frame that doesn't run to its group's end, and leaves any other whole (IGNORE
   NULLS, a FILTER, so many GROUPS, an offset that isn't a constant). A group's end is known by a row of the next one, a row's last
   peer by a row that is none, and a RANGE's last row by a key past it: a row's answer waits for them (`Run::pop_ready`). An
   aggregate's accumulator is the one DataFusion's window makes, given the same rows; a count, a sum or an average of whole
   numbers or DECIMALs is the difference of two running totals, finished by the aggregate itself from a partial state
   (`window_frames::exact`), so a type joins those only where no rounding is in its sum. The sums of DOUBLEs a moving frame keeps
   (`slides::Frame`: sum, avg, variances, corr and its kin) read their rows themselves, a batch at a time (`slides::ByRow`), by the
   same steps. It names and shows itself as
   DataFusion's window, so what knows a window by its type and runs after it asks `windows_by_batch::functions` too
   (`held::key_columns`). A row held is counted once: by its batch while that waits, and then by the function that still reads it
   (`window_frames::Kept`), and what is held past two batches takes part in the pool (`held::Room`); every sort below merges on the
   windows' spill disk (423). `cargo test --lib windows_by_batch::`, `tests/forms/window_frames.slt`, harness `max_memory`
580. **A window function that reads whole groups answers many of them in one call, each as it would alone** (`windows_whole.rs`).
   MATCH_RECOGNIZE's functions and `ntile` are `InGroups`: `Groups::answer` gets the arguments' columns over some groups, where
   each group starts, and where to cut the answer, and must keep nothing of one group for the next (a budget, a match's number, a
   row counted from the group's start). A window all of whose functions are such runs as `ByGroups`, which holds no rows but
   those of groups still coming; beside any other function, DataFusion's window calls them a group at a time (`Alone`). An answer is
   made anew for each cut, so no batch keeps another's rows. `cargo test --lib partitions_together_answer_as_each_alone`,
   `cargo test --lib a_rank_is_a_bigint`
581. **A group's first and last value by an order answer as DataFusion's, and their states mix with its** (`first_values.rs`; `arg_max`
   and `max_by` are written as them). A row's keys are one number (`packed_sort::places`, 127 bits), in the order arrow's
   comparison has; keys that don't fit, and a call without an ORDER BY, are DataFusion's. Of rows with equal keys the first met
   stays, or for a last value the last. The rows a later one beat are let go of once they are most of what is held, so a
   group costs its best row. `cargo test --lib first_values::`, `tests/forms/first_values.slt`
502. **A filter that a join makes for its other side keeps every row the join matches** (`join_filters::fit`). The join takes `0.0`
   and `-0.0` for one value, and a list's NULL for a NULL; the filter's bounds and its list of keys don't. A float's filter is
   widened by both zeros, and lets every row through where the build side holds a NaN (a Parquet footer's greatest value leaves NaN
   out); a list, a struct or an interval makes none. Both filters ask it, DataFusion's own (`same_names::Unmixed`) and the shuffled
   one (`Keys::filter`). DataFusion isn't patched: a rule of its that goes wrong on such a join, or on `IS NOT DISTINCT FROM`
   beside `=`, runs with those joins set aside (`apart.rs`). `cargo test --lib a_filter_of_floats`,
   `cargo test --lib a_join_on_floats`, `cargo test --lib apart::`, `tests/forms/join_keys.slt`
509. **A filter the Parquet reader takes for its own is one it can apply in every file.** It says yes from the table's
   schema alone, and the plan then filters nowhere else; at a file, a condition it can't read a column for is left out
   without a word (DataFusion's `build_row_filter`). It is asked where a wide top-N filters as it reads (`WideTopN`). So a
   column adapter keeps a read of a struct's field a plain `get_field` of the file's own column (`scan::Renamed::field`:
   whatever makes it the table's goes around it, never between the two), a map's key inside a struct stays a read of
   its own (`optimize::MapKeys`), which the reader refuses by the schema, and a condition a file could answer a part of
   and be left with one the reader doesn't take stays above the scan, which reads with it too (`TableFileFormat::applies`:
   a list's element beside an `IS NULL`). `tests/forms/iceberg_rules.slt`, `wide_filters.slt`.
540. **A scan that looks a join's keys up drops only rows the join would drop.** Its bits are the keys of the join's build side, set as
   the join reads it (`kept_keys::Tells`), and nothing is dropped before that side is read to its end. Where NULLs meet
   (`IS NOT DISTINCT FROM`, a view's run by its changed keys), a build side with a NULL in the key tells nothing of it. A NOT IN
   (a NULL on its other side empties it) and a join that keeps rows without a match on the scan's side are never asked for, nor is a key
   that is worked out from the column. Of a join on several columns each is looked up by itself. A key outside the values the column is
   known to hold goes up. A step that counts its rows (a
   LIMIT's) between the two stops the asking. A plan started again (a recursive query's next round) has other keys: its reset lets the
   bits go. Eight keys looked up at once (`Eights`, AVX2) have the bits each has alone, and none is read past the bits
   (`eight_keys_at_once_have_the_bits_they_have_alone`).
   `cargo test --lib kept_keys::`

544. **A lookup of a join's keys never hides what a filter fails on, and a held number compares as its wide one does** (`unread.rs`,
   `narrow::compared`, ADR-107): over a scan of held columns the filter and the lookup go first by which takes less time, but
   a filter that may fail on some row (`undecided::may_fail`) always goes first. A comparison told from the distances covers a
   signed column and a constant of its very type alone, in the order Arrow's own has (a double's total order).
   `cargo test --lib kept_keys::tests::a_filter_that_may_fail`, `… narrow::tests::a_held_value_compares_as_its_wide_one`

571. **A group's first row is one row of it, whole** (`first_rows.rs`). Where a filter keeps the rows a `row_number() OVER (PARTITION
   BY k ORDER BY o)` numbers 1, or a GROUP BY's aggregates are all `first_value(… ORDER BY o)` of one order (`DISTINCT ON`), two
   `FirstRowsExec`s take the place of the sort and what stood over it. The first may hand up more rows than one a group (most
   rows are groups of their own, or no memory is left); the second, over each group's rows in one partition, answers one row a
   group whatever happens: out of memory, it sorts what it holds with the rest of its input, which spills, and takes each
   group's first. Its groups are a GROUP BY's and its order the row format's, which sorts merge by; a key that says something else
   each time it is asked (`random()`) has no first row and is left alone. The rule runs before the one that places sorts and
   exchanges, which puts a sort over the step where an order is asked for. A filter that keeps a group's best few (`<= 3`, a
   `rank()`'s or `dense_rank()`'s, a page's with no PARTITION BY) gets the first step alone, under the window (`best_rows.rs`):
   it only lets go of rows that others of its partition already put past the last number asked for, those that tie with the
   last kept for the two ranks, so the window's answer hangs on nothing it does. A window that also computes a function that
   reads other rows (`lead`, `count`) is left alone. DataFusion's own rule for such a filter, a heap for each partition
   (`WindowTopN`, `enable_window_topn`), is left out: it took a filter on another column for the ranking's, kept too many rows of a
   key named twice in PARTITION BY, panicked over a ranking with no ORDER BY of its own, and its heaps don't spill.
   `cargo test --lib first_rows:: best_rows:: a_rankings_first_rows`, tests/forms/first_rows.slt, best_rows.slt
572. **Lists in an order come from rows sorted once** (`ordered_aggs::ListsInOrder`). An aggregation whose `array_agg`s and
   `string_agg`s say an order is one step: under a GROUP BY over its groups' rows sorted by group and then by the first list's
   order, with none over the partitions' sorted rows merged. A list that says another order holds its rows and sorts them when
   their groups are done (`own_order`), so it has no state and must never run in two steps. A DISTINCT that says an order keeps
   DataFusion's two steps. An item of such a list, `(array_agg(x ORDER BY y))[n]`, is its first or last row, or under a GROUP BY
   the list's item (`OverLists`): DataFusion's `nth_value` can take rows in one order alone, and two of them were refused.
   `cargo test --lib ordered_aggs::`, tests/forms/kept_order.slt, tests/forms/lists_in_order.slt
579. **A ROLLUP's rows are looked up once, and its coarser sets among the finer one's groups** (`sets_once.rs`). A partial aggregate
   of grouping sets, one of which is of all the keys, finds its groups by all of them as a plain GROUP BY does, and each other
   set's among the groups of the set with the fewest keys more, from their states. What goes up are a partial aggregate's rows,
   which the final one merges. So nothing spills here: a set whose memory is refused sends up the groups it has and begins
   again (a `PartialReduce` of grouping sets loses the set's column when it spills), and one whose first rows are mostly groups
   of their own sends the rest on as they come. A partition of no rows is DataFusion's (the grand total has a row there).
   DISTINCT and ordered aggregates, those that go by their rows' order (`kept_order::exec_in_turn`), and those whose state is a
   list, stay with DataFusion's.
   `cargo test --lib sets_once::`, `tests/forms/grouping_sets.slt`
592. **A query over one table sent with it gives its rows in the table's order** (`slices.rs`, ADR-132): a caller puts the answer
   beside its frame. Where the plan is nothing but projections, filters, limits and `unnest` over it, it is made with one partition, so
   DataFusion adds no exchange, and its steps run over slices of the table, handed on in order (`SlicesExec`). Every step
   listed there works on a partition alone and in order; one that doesn't must stay out, and one that may fail or costs money must not
   run on rows a LIMIT or an OFFSET leaves out. A table sent with a statement is registered as one partition, and must stay so: writes,
   windows and `array_agg` over it go by that order.
   `cargo test --lib slices::`, `inprocess_check.py` rows
582. **Several distinct counts of one column answer as each would alone** (`one_set.rs`, ADR-121). Four or more `count(DISTINCT x)`
   of one GROUP BY, each under a FILTER or none, are `count_distinct_by(x, filters…)`: one set of (group, value) with a bit a filter. Only a plain column's
   values, and only filters that can't fail, since both are worked out for every row there. Its text tells every cast's type and bracket
   (`human_display`): `reuse.rs` runs two subplans of one text once. All sets hash alike, a group only moving its values on, so a merge fills one front to
   back, and makes room for what is new of a run first, or the merge is quadratic. `cargo test --lib one_set::`
588. **A nested loop join reads the side it holds once** (`nested_rows.rs`). Into memory, or to disk from the batch on whose memory
   is refused; the join is given rows it may read again. From disk, a join that hands up held rows by whether they were met (LEFT,
   FULL, EXISTS, NOT EXISTS, a mark) reads its other side as one partition: DataFusion's own way there hands each such row up
   once for each partition of it.
   `cargo test --lib nested_rows::`
589. **A join by a range gives the nested loop's rows** (`range_join.rs`). Where a nested loop's condition holds a comparison between
   the sides over numbers, moments or booleans, the held side is sorted by it and each row of the other side looks its rows up;
   what else the condition says is asked of the pairs left. The values are compared as `packed_sort::places` tells them (-0.0 is
   0.0), a NULL meets nothing. A condition that may fail on a row the others settle isn't looked up by (`undecided`). Under 24
   held rows, or refused memory, it is the nested loop. A spread query's steps know it as that (`spmd`: its line says `join_type=`).
   `cargo test --lib range_join::`, tests/forms/range_joins.slt
631. **A key's least and greatest value answer whether it has another one** (`another_value.rs`). A semi or an anti join on `y.k = x.k`
   whose filter is `y.v <> x.v` alone meets `y` grouped by its keys to `min(v)` and `max(v)`, and asks whether either isn't `x.v`.
   The rows are the same: a NULL on either side is neither, as in the pairs. Not for a float (its NaN and its zeros of two signs),
   a value that draws anew, a filter that says more, or a NOT IN that counts NULLs. And only where the counts say `y` has four rows
   a key or more and `x`, a join's rows weighed as `JoinOrder` weighs them, no fewer rows than `y` has keys: fewer are looked up in
   `y` as they are.
   `cargo test --lib another_value::`, `a_few_keys_cut_a_big_table_before_its_join`
632. **A pivot's branches are worked out for every row, so each is one that can't fail** (`pivoted.rs`). Aggregates of CASEs (or with
   FILTERs) whose conditions read a few columns are made of a grouping by the keys and those columns first, then of the CASEs over
   its groups. In one such group every row takes the same branch, so the answers are the same, NULLs too: the conditions read
   nothing but what it is grouped by, no float (two zeros are one group) and nothing that draws anew. A branch is a column, a
   literal, a widening cast, a sum or product of DECIMALs with room for every value (`safe`), and a sum's type is one whose sums
   can't pass their own (`exact`): a division, or a BIGINT's sum, would fail for a row its condition leaves out.
   `cargo test --lib pivoted::`, `tests/forms/pivots.slt`
633. **A kept plan answers as the values' own would** (`kept_plans.rs`, ADR-131). A statement's optimised plan is kept by its form
   only where, with its own values back in, it reads as the plan those values gave; and only for forms where no other value
   could have decided more than what is compared: each value stands beside a column in a comparison that takes it by its type,
   no two bounds on one column, none over the groups of a subquery that reads the row outside it. It is taken only where its
   tables, their keys and constraints, and its functions are those it was made from; one that rests on its tables' counts (650) says
   so where it is taken, and never by what nothing runs again. No rows, files or grants are in it.
   `cargo test --lib a_statement_sent_again_takes_the_plan_kept`, `a_kept_plan_that_rests_on_counts_is_run_again_where_it_fails`
636. **A place is no more than a remembered answer of the table's** (`places.rs`). Where every key of a grouping is a whole number, a
   boolean or a text (by its word's number among the column's) and the values lie close together, a row's group
   is read at its keys' places in their columns' ranges, put together, NULL the first of each. A place met for the first time is
   asked of `few_groups`' table, which alone holds the keys and numbers the groups; a value outside a range moves the ranges, and
   every place is empty again. So the groups, their order and what goes up are the table's, and where the values lie too far apart
   (past 262,144 places, four for each group the rows are worth, or 32 a row) the table goes on as if there had been none.
   `cargo test --lib places::`, `few_groups::`
645. **Two texts have one word only where their bytes are the same** (`texts.rs`). A grouping's text is a word of 128 bits: of 12 bytes
   or fewer, its view, which holds all of it; a longer one's, the view of the copy kept when it was first met, found by its bytes.
   A row's address stands for its text only while the buffers it points into are held, and is forgotten once a batch comes in others:
   memory given back and taken again holds other texts at the same address. Texts of more than 16 MB in all, or of which most rows have
   one of their own, are not kept: the rest of the input goes to DataFusion's partial aggregate, as all of it does whose groups aren't
   known to be few (481: TPC-DS q57 found 8,192 of its 76,000 first and was 4% slower).
   `cargo test --lib texts::`, `few_groups::`
647. **Two rows have one packed number only where every key is the same** (ADR-167, `GroupValuesPacked` in our copy of
   `datafusion-physical-plan`). Nothing is compared after the number, so a value outside its column's bits is never cut to fit: all the
   batch's rows are looked at before one is grouped, and one outside has every column's bits worked out again from the groups held and the rows to
   come. A group keeps its index through that, and through the change to DataFusion's table of several columns, which is given the groups as
   they stand (`take_groups`): looked up, two of one hash would change places with those between them. The state of every aggregate stands at that index. A place's bits end no later than the greatest BIGINT, whose next number would come round to the least.
   `a_rows_number_has_its_groups_index`, `the_greatest_number_is_not_before_the_least`, `groups_keep_their_indexes_apart`, `a_number_of_more_bits_is_not_cut`,
   `many_texts_are_grouped_apart`, `the_first_row_of_each_new_group_stays` (the crate's), `tests/forms/recursive.slt`
650. **A plan that rests on its tables' counts may fail, never answer wrong, and its statement is then run again without them**
   (`undecided::safe_early`, `frugal::rest`, `query::frugally`). A grouping put before the joins (478) works its arguments out for rows
   the joins drop, so none may fail on one: by the types, or, for `a - b` of two BIGINTs, by the least and greatest value the table's
   counts give each column. A row in the log may lie outside those. The arithmetic is checked as everywhere, so such a row fits all the
   same or is refused (22003); and a first try that rests on counts and is refused is planned again by the types alone, and answers, or
   fails, as it is written. Only a first try goes by counts (`frugal::trying`, which `frugally` alone says): nothing runs a member's step,
   a change's rows or a kept plan again, and members must plan alike. Such an answer is handed to its door in pieces only where its first row
   waits for every grouping put early to end (`eager::settled`: not a UNION ALL's other half), and a refusal for memory or a spill's room
   has it run again too. A second try for memory puts no grouping early. A page's staged INSERT goes by the types alone: what
   it has staged can't be taken back.
   `cargo test --lib a_number_past_its_type_early_has_the_statement_run_as_written`, `safe_early_by_counts_only_in_a_first_try`
661. **A table read a second time for its keys has those the join meets** (`GroupOnlyJoined`, `optimize.rs`: a filtered table's keys
   cut a grouping before its join). Its filter gives the same rows each time (`random() < 0.5` is another draw), and the keys
   match as the join's do: under `IS NOT DISTINCT FROM` a NULL key's group is kept.
   `cargo test --release --lib a_few_keys_cut_a_big_table_before_its_join`, and `tests/forms/distinct_from.slt`
671. **What each group counts once is kept in one table** (the crates' `distinct_counts.rs`). A `count(DISTINCT x)` beside other
   aggregates holds each value once, whatever groups have it, and gives it a number; a bit says whether a group has met that number,
   and a (group, number) pair does where the bits would take over 1 MB and more than the pairs. A table a group took 25 KB for five
   texts. What a step hands on is the list a group's values make, as DataFusion's own state is, so one step may
   be kept so and the next not. A type whose equal values aren't equal bits (an interval) keeps DataFusion's; a float's come here as
   `pondra_order_key` made them. `create_group_accumulator` is the one place that says which accumulator an aggregate has.
   `cargo test --lib distinct::`
674. **The groups a LIMIT picks before they are made are the same in every partition, and every row of theirs counts** (ADR-196,
   `any_groups.rs`). One first batch picks them, for all partitions of one step, before any row is dropped; a step made anew (a recursive
   query's next round) picks anew. Never in a spread query's slice: each node would pick its own, so the rule leaves those plans and `spmd::spread` refuses
   the step. Where the first batch has fewer groups than the LIMIT asks for, no row is ever dropped, or fewer than there are would be given.
   `a_limit_with_no_order_gives_whole_groups`, `every_row_counts_where_the_groups_are_few`, `a_query_that_says_which_groups_is_left_as_it_is`,
   `few_groups_are_told_by_the_rows_that_bring_no_new_one`
681. **A NOT IN's join that builds on its subquery knows every NULL there before it answers** (ADR-205, `optimize::lists_its_subquery`;
   the crates' `null_aware` RightAnti). One NULL and no row passes; else none whose own key is NULL, but where the subquery has no row. So its
   build side is collected whole on every node, never hashed apart, and a join with a further condition isn't turned: a NULL there
   counts only for the rows the condition holds for.
   `cargo test --lib a_not_in_builds_on_its_subquery_of_fewer_rows`, and the crates' `a_not_in_that_collects_its_subquery`
594. **A set that hands each key on once is only ever a saving** (`keys_once.rs`, ADR-130). The side of a semi, anti or mark join that
   only says which keys are there drops the rows whose key it handed on already. So a key may come twice, and must come once: the
   first row of a key always goes on, a set is let go of (its keys too many, no memory, too few repeats, more keys than the plan
   was told) only once its batch is handed on, and no set outlives a run or is shared by partitions, for a plan may run again. Its
   keys are all the join reads of that side, its filter's columns too, except that one comparison of a column of that side
   (`<>`, `<`, `<=`, `>`, `>=`) is kept as two values of the column that differ, or its least or greatest, and not as a key
   (ADR-144: under such a comparison a row goes on only if its value is one the comparison needs, and a NULL never does).
   A join is left alone whose filter draws anew for each pair (`random()`), or tells two values apart that the set takes for one
   (a float's zeros, which a join's own keys take for one too).
   `cargo test --lib keys_once::`
620. **A join's table keeps every bit of a hash that says where to look for it** (`PackedRows` in our copy of
   `datafusion-physical-plan`, ADR-150). An entry of 8 bytes has the row in its low bits and the hash's lowest bits above it. Two
   keys that look the same there are one key to the table, always: with a bit that names the place left out, which of two entries
   is met first depends on what else is in the table, and a row put in one chain is looked for in another. Whoever reads a match
   compares the keys. `cargo test -p datafusion-physical-plan --lib every_row_is_found_by_its_hash`, in the copy's own workspace
   (`docs/agents/raise-datafusion.md`, step 4)
621. **`GroupValues::intern` numbers groups in the order their first rows come** (`group_values/` in the same copy, ADR-150). A
   `WITH RECURSIVE … UNION` keeps the rows whose numbers go up: with entries of half a hash, a row that shared one was numbered
   after its batch, and the rows between were lost. An entry holds the whole hash, or what its equality is decided by.
   `cargo test -p datafusion-physical-plan --lib groups_are_numbered_in_the_order_they_are_met`
638. **A sort with a LIMIT tells the scan the worst row it still takes, whatever the LIMIT** (ADR-161, the changed
   `datafusion-physical-plan`, `topk/kept.rs`). Rows gather and the best `k` are picked out now and then, so the bound may lag a
   quarter of `k` rows behind, and is never better than the worst of the best `k`. It is known as soon as `k` rows are there, up
   to 4,096 rows it is exact after each batch, and so it is for rows that come in the order of the first keys, where the sort
   stops once a batch is past it. Rows that tie by every key stay in the order they came. `cargo test -p datafusion-physical-plan
   --lib topk` in the copy's own workspace, `cargo test --lib a_top_n_of_the_newest_rows_reads_the_newest_file_alone`
625. **A JOIN is a page's LEFT JOIN only by a FOREIGN KEY that holds for every row read** (`linked.rs`). `ORDER BY o.id DESC LIMIT 20`
   over `JOIN customers c ON c.id = o.customer` takes its twenty orders before the join, so none of them may be one the join drops:
   the key is enforced and proven (not NOT VALID), its ON holds each of its columns to its own of the parent's and says nothing else, the
   parent is the whole table and both are read as of one commit (`query::links_of`: another version, a row filter, a transaction
   that wrote say none), and the orders that name no customer are left out by a filter.
   What would take a parent and leave its child is refused or checked (TRUNCATE, a TTL, SWAP, CREATE OR REPLACE: 0A000; RESTORE: 23503),
   and a child brought back by UNDROP has its key unproven.
   `cargo test --lib a_page_over_a_foreign_key` (both tests), tests/forms/page_linked.slt
628. **An optimizer rule that changes the plan says so** (`Transformed::yes`), a rule of ours or of DataFusion's (ADR-157). The
   optimizer passes over a rule that said it changed nothing until another one changes the plan, so a rule that did and didn't say
   it leaves the others looking at a plan they never saw. A schema worked out again over the same steps is no change (`true_keys`
   puts the keys right that way). A debug build stops at such a rule: every unit test that plans a query checks all of them.
   `cargo test -p datafusion-optimizer --lib a_rule_is_asked_again_only_of_a_plan_it_has_not_seen`, in the
   copy's own workspace (`docs/agents/raise-datafusion.md`, step 4)
672. **An answer that is gathered whole has its rows in the order of its plan's partitions** (`query::gather`, `in_task::numbered`), whichever
   ends first: a UNION ALL's sides come as they are written, in every form, as in Postgres and DuckDB. SQL promises no order without an
   ORDER BY, but a report made of such sides is read in it. Nothing waits for it: the batches are put in order once all are there, so an
   answer sent in pieces (past `PONDRA_STREAM_MB`) has none, and neither has a LIMIT without an ORDER BY.
   `cargo test --lib a_union_all_s_sides_come_as_they_are_written`, tests/forms/unions.slt
