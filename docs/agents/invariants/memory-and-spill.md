# Memory and spilling

The invariants to read before changing the memory line, what a window, sort or median holds, spilling, giving memory back (`oom.rs`, `held.rs`, `frugal.rs`, `spill.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

53. **A node runs at most one partition per 24 MB of query memory** (`store::partitions`). Each
   partition's sort keeps 10 MB aside to merge its spills; on 4 cores with 50 MB the reserves
   took the budget and the merge above them failed, and smaller reserves can't merge at all
   (`harness.py scale`'s memory check runs as `PONDRA_CORES=4` and fails without it; GitHub's
   4-core runner found it).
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
   (`reviews/soak-heap-33e136c.md`). And it keeps an arena a core (`narenas_ratio:1`), not four: the free pages of a
   load's buffers were kept once in each. A zeroed block from 16 KB up it clears by a `memset` (`jemalloc::Cleared`): the
   kernel, which jemalloc leaves that to, does it a page at a time, twice where a page is read before it is written, and
   stops every core at each (`a_big_zeroed_block_has_its_pages`). An allocator
   change shows TPC-H, TPC-DS and `harness.py memory` before and after. `harness.py memory`: "its own memory
   levels off…" fails on mimalloc, "jemalloc keeps its pages off huge pages" without `thp:never`, and "an arena a core" without
   `narenas_ratio:1`.
414. **A window counts what it holds** (`held.rs`): every `WindowAggExec` and `BoundedWindowAggExec` is planned
   between a `HeldInExec`, which counts each batch going in against the query memory (its rows' own slices, the
   strings their views point to, and the window's own columns), and a `HeldOutExec`, which lets go of each batch as
   its rows come out (a window gives one row per row, in order), so a window holding more than memory refuses
   (53200) instead of growing the node until the OS kills it, and one that streams holds only what it holds.
   A window `windows_by_batch.rs` answers has no such pair: it counts the few batches it waits with itself.
   What DataFusion keeps inside a window beyond its rows not yet out (a frame's rows behind those given out,
   `WindowAggExec`'s final concatenation) is still uncounted; a streaming window's strings are plain (invariant 423).
   `harness.py scale`: "…one no rewrite takes refuses (53200) and the node answers after…" (answered by growing past
   its pool without it; killed under a 2 GB cap at SF10). A window over whole partitions is answered instead
   (invariant 422).
416. **A sort of strings hands up only its own rows' strings** (`held::LeanExec`, `LeanSorts`): a sort that keeps
   all its rows and has a `Utf8View` or `BinaryView` column passes its output through `answer::compact`
   (invariant 202). Its `take` and its merge's `interleave` copy views but keep the buffers they point into, so a
   batch it hands up points into the current batch of every run it merges, and the `SortPreservingMergeExec`
   above counts those buffers whole: a 10M-row sort of md5 strings on 4 partitions counted 66 MB for about 2 MB of
   rows and a 256 MB query memory refused it, one run in three. A top-N keeps a few rows and is left alone.
   `harness.py scale`: "a sort of 10M strings under a 256 MB query memory answers every time…". A join
   whose rows another join gathers as its build side, or a recursive query's next round, hands up batches that name few
   buffers, each once (`LeanBuilds`, `answer::few_names`): a build side is its batches end to end, and each batch read out
   of it names every buffer of them all, a shared one once a batch, so the buffers a batch names grew by the build side's
   batches with each join (six joins of 200,000 rows ran past 8 s, ten ran a node out of memory). Long strings stay in the
   buffers they share: copied out, a dimension's text would be held once for each row that names it. `joins_that_gather_joins_name_each_buffer_a_few_times`,
   `a_batch_names_each_buffer_of_its_strings_once`. The lists of texts a grouping makes (`array_agg(DISTINCT …)`,
   `collect_list`) come in one buffer a group: `ScalarValue::iter_to_array` (our copy) puts them into few where that takes no more
   room, and batches put end to end name a buffer they share once. 4,000 groups took 5 to 8 seconds, by the square of the groups.
   `a_groupings_lists_of_texts_name_few_buffers`.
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
   ordering, which a cast hides; `windows_by_batch`'s too, whose own input stays as it is). Its reservation is spillable, though it never spills, so `FairSpillPool` gives it a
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
516. **A small holder always has what it works in, whatever the others hold** (`ledger::Ledger::lend`: 16 MB each, or a
   64th of a line under 1 GB, and a 16th of the root's line for all of them together). A spilling operator past its part, or
   past the whole line beside caches that can't give way (a query's own scans hold their hot columns), is refused, and
   spills. One that has spilled still merges its runs a few batches at a time, with nothing left to spill: refused that too,
   it failed its query (TPC-H q10 on small full nodes: 168 bytes refused to an aggregate that held 4 KB, or "a single record
   batch of 24 bytes exceeds the available merge memory"). So what the pool refuses a small holder is lent it (a sort's
   room to merge too, and a join's small build side, which can't spill), counted by consumer and paid back first; a loan
   is at most half of what is left to lend, so operators that still gather never leave nothing for one that merges. A cap
   (`MAX_MEMORY`, a retry's half) lends a 64th of itself the same way. A spiller's first batch, with nothing to spill
   either, has what nobody holds, past the operator's part, up to a 16th of the room (a larger one is a whole state,
   `array_agg`'s lists, copied beside what is counted: given it, a GROUP BY too big for its node overshot the stop line).
   `cargo test -p pondra-base ledger::` (`a_spiller_has_what_it_works_in_beside_caches_that_keep_the_line`,
   `a_spillers_working_room_stands_whatever_the_others_hold`, `a_cap_lends_a_merge_its_room_as_the_line_does`,
   `a_spillers_first_batch_has_what_nobody_holds`).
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
