# Commits, reads and leadership

The invariants to read before changing the log and the sequencer, the catalog store, replicas, terms and the lease, the lake's format, the bucket's request budget (`store.rs`, `log.rs`, `terms.rs`, `format.rs`, `replica.rs`, `cluster.rs`, `budget.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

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
7. **Expire only what everyone has consumed**, using the floor as of `retain_secs` ago, so a query
   that started earlier still finds its segments.
8. **While the mirror is on, commits reach it only through the stream.** Its reads never consult
   the view, so the view must not mark commits as "already seen" (`pruned`) — that skipped them
   and lost rows (round 6). Gaps are judged against what the mirror holds (`streamed`), not the
   view. Seeding is one attempt per refresh, off the startup path — never a retry loop (a busy
   lake on slow storage kept one from ever finishing, so a restarted node never came up).
499. **A gap in the commit stream costs a follower freshness, never a step back** (`Catalog::apply`, `pass_gap`). Commits
   that never reached it (its stream cut for longer than the leader's `recent` keeps, or a new leader at the same address
   going on after commits this node was never told of) lay nothing: its reads stay where the stream was, what follows waits
   (`Overlay::past`, 64 MB at most), and all of it goes in under one lock once its own view has the missing ones. It dropped
   its mirror and read its view at once, up to a flush (5 s) old: a writer's batch 714, then 707 (12-21, resilience's
   `restart`). A read of its own write waits for it by name (`Catalog::holds`), and the mirror isn't seeded while a gap is
   open. `cargo test -p pondra-catalog store::tests::`
   (`a_gap_in_the_stream_takes_no_read_back`, `reads_go_forward_through_every_gap`).
515. **A member takes the frames of the term it follows, and no other's** (`cluster::mirror`). The leader it follows, killed and
   started again at its own address, leads the next term there, and numbers its commits and row ids over again. The member's
   stream ends at that term's first frame and wakes its follow loop, which follows the term on a node beside the old one
   (ADR-077 part 2), so what the member runs goes on. An attached lake's stream, which no follow loop keeps, goes on with
   whoever leads there (`members::follow` starts the ids again). `cargo test --lib a_members_stream_ends`,
   `cargo test --lib a_follower_rejoins_beside`.
517. **A node started beside one that found a newer term follows it without asking its leader first** (`Cluster::join`,
   `found`). A new leader answers and takes writes once it has its members' copies (`replica::recover`), and this member gives
   its own once it has started: asking first, each waited for the other, and writes waited 11 s instead of 6 for a leader
   started again on a slow bucket. A leader gone meanwhile is the follow loop's to pass. And a member whose beat waits at a
   leader started again looks for the next term meanwhile (`Cluster::next`), so its new node starts while that leader opens
   the lake. `cargo test --lib a_node_beside_follows_the_term_found`, `cargo test --lib a_follower_finds_the_next_term`,
   `tools/resilience_check.py restart` (the longest wait).
524. **What only a leader does, it does for its own term's nodes alone** (`calls::TERM`, `server::its_term`). A node that found
   a newer term goes on running what it had (`kept::retire`), its reads standing where its own term's stream ended, while the
   next leader may answer at the old one's address: an UPDATE of the old node, sent there, would be worked out again or
   committed over rows it never saw, and an INSERT's key checked against a catalog that lacks the newest. So each call to the
   leader a node follows names that term, and a leader of another refuses it (421) before anything runs, which the client
   hears as never run (57P03, `log::led`). A guest (`pondra sql`) names its leader's too. A call that names none (an older
   release's, another lake's) is taken as it comes, and one asks for any term's leader (`Call::any_term`): the drop of the
   table a failed CREATE TABLE … AS made, which the term that refused its rows holds. `cargo test --lib what_an_old_node_runs`,
   `cargo test --lib a_table_made_as_its_leader_restarts`.
525. **A write's failure says "it never ran" only when that is sure** (`log::Refusal::told`, `log::ask_leader`,
   `calls::unsent`). Sent and not answered, it is told as an answer lost: 08006 when sent again it lands once (its client
   named the job or the producer), 40003 when it may land twice. A script's later statement refused as never run is 40003
   too once an earlier one wrote, or may have (`log::stands`), a write whose durable wait broke off (`statement::durably`), and a
   request left in the bucket (`inbox::send`), and a commit whose leader stopped leading before it was answered
   (`lake_lock::Answer`). A create that meets its own bytes under its name is the create that landed, its answer lost
   (`Lake::put`; not a published version's name, which another node may hold with the same bytes).
   And once a commit is in, what fails after it is a warning beside its answer (`write::landed`), never the statement's error. Sent again under its job, a write is answered from the job's mark before
   anything is read: a DELETE's rows are gone, a TRUNCATE's other tables may hold new ones, a CREATE TABLE … AS's table may
   be gone. `cargo test --lib sent_again`.
   A write is waited for as long as its leader holds the lake, not longer: a frozen one keeps its connections and answers nothing.
   A node that lives finds that out by its beats (`Cluster::stop_following`). One that never beats (`pondra sql`), or that
   writes to another lake (`write::deliver`), looks at the term's mark (`terms::over`). The write then ends as one whose
   answer was lost, never sent again (`calls::lead`; a query's parts on that node run on). A leader that didn't answer as the
   program came is written to through the bucket alone, where whoever leads next finds the request. (Not at `pondra://`: the
   mark there is read through the frozen node itself.) `cargo test --lib leader_that_freezes_ends`.
11. **Catalog memtable flushes are rationed:** one loop, every 5 s, only if something committed
   (a second on once 32 files of its WAL wait, `Catalog::checkpoint_due`: files, not commits, which share them),
   plus one when a leader takes over (followers' views read no WAL and need it). Each flush is a
   level-0 file; flushing on every tiering call stalled writes for 9 s at a time (round 6). The WAL
   is another matter: its next file is written at once when something waits for it in the bucket (`Kv::hurry`: a commit
   no follower's copy acknowledges, or whose followers are 20 ms late, one more than 64 ahead of the bucket,
   `Catalog::wait_durable`), else a second after the last (`slate::LOG_EVERY`). One PUT at a time, so writes made
   together share it (principle 7): anything new that waits for the bucket must ask, or it waits a second. However many ask, one
   flush is on its way and one waits (`slate::Hurry`): with one for each commit they queue in SlateDB for as long as a load lasts.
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
   use the 5 s lease. A node's term with no mark whose record is under 5 s old is being claimed (the mark is
   written after the record): every look waits for its mark (`terms::held`), or nodes started together each took the
   next term over the one that had begun to lead. `cargo test -p catalog a_term_being_claimed_is_not_free`.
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
29. **Flushes reach the sequencer in the order they were cut** (`log::send`'s turn), so a
   producer's pipelined batches commit in order. Over HTTP from a follower they may still
   overtake each other; a door that pipelines (Flight, Kafka) re-queues a batch refused as out of
   order. Answered OUT_OF_ORDER_SEQUENCE, an idempotent librdkafka producer on a follower stopped for
   good ("sequence desynchronization"): `kafka_bench.py --s3 --nodes 3 --steady 30` on `sim_r2.py`
   lost two of its 24 producers in their first seconds without the Kafka door's re-queue.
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
78. **A producer whose progress leaves the catalog leaves the sequencer's memory too**
   (`log::forget_producers`, from `drop_view`): a view dropped and made again under its name had
   its fill taken for a duplicate of the old one's, and never filled (`harness.py fills`: made
   again).
155. **Row ids and log places can't wrap** (ADR-029 §11): row-id blocks come from their own counter
   (catalog `b`, moving only when a node or a bulk write takes a block: `log::To::block`,
   `reserve`), never from commit numbers; a log row's place is `log::ord` (segment << 24, then its
   row), and a segment with more of a table's rows than that takes the numbers after it
   (`log::span`), which a Kafka fetch looks back over. `harness.py ids`.
182. **A cold start waits only for what serving needs, and the bucket is never stormed** (C5): the
   catalog's compactor and garbage collector start at `store::serving()`; work that can go beside
   serving (a checkpoint, the lake's keys, the leader's mark) does. Every request to a bucket goes
   through its `budget.rs` turns (a new store builder gets `.with_http_connector(Budget::of(…))`);
   keys many writers add have a random first part; nothing lists the whole bucket on a schedule;
   no key is written by many writers faster than once a second. `tools/cold_trace.sh`,
   `tools/c5_check.py`.
197. **A node that just started answers only once it holds what its leader had** (`cluster::catch_up`,
   `Lake::caught_up`, in `query::session_for` and `write::on_node_as`): restarted after a failover,
   its catalog view reads no WAL, and what the new leader took over from the old one's is flushed a
   moment after it leads, so a table made just before the kill was "not found" there. Only a node
   reading the commit stream catches up (a view that replays the WAL has it all). It asks its leader
   for 30 s (a new one answers once it has recovered, up to 20 s), a request waits 10 s, and then it
   is refused with 57P03 (`store::CATCHING_UP`: the clients ask again, or another node), never
   answered from the older catalog. It says so before its first door opens: a client waits at the door
   while the node before it retires, and one was answered from the older catalog the moment after
   (`resilience_check.py flight`, CI, 12-26). Nor may the two wait on each other: a new leader asks its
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
214. **A leader cut off from its bucket steps aside, and only then** (`cluster::keep_alive`,
   `budget::answered`): cut off is 15 s with no mark written and no answer from the bucket but
   server errors (slow, or asking to slow down, is still there). It answers heartbeats
   `x-pondra-cut-off` and turns requests away (503, 57P03) while another node is there; a follower
   takes the next term once it has reached the bucket for 3 s, so a bucket down for everyone keeps
   its leader. `resilience_check.py` storage and cutoff.
220. **A lake on local disk lets its catalog's garbage go within a minute** (`store::Catalog::writer`,
   `unpin`): the write-ahead log goes every 5 s, and a compaction's replaced files a minute on, once
   the compactor's 15-minute checkpoint is let go. A small disk the catalog filled otherwise had no
   room to flush, so nothing could clear it. A bucket keeps its minute (C5). `tools/resilience_check.py
   disk` on 64 MB.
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
384. **A leader killed and started again takes the next term; only its own restart takes its term back**
   (`cluster::coming_back`): a node whose address leads the latest term takes it back only when the
   term's lock file here is still held or says `restarting` (invariant 370's file: an exec, Windows'
   new process, the supervisor's restart). Killed and started again by its service, or in a new
   container (no file here), it claims the next term as it starts. Taken back, its followers' lease ran
   out while it opened the lake on a bucket, one of them claimed the next term, and both opened the
   lake as leader in turn, the first fenced (writes waited 12–15 s on simulated R2, 21 s on R2).
   `resilience_check.py restart`: "kill 1: …and no node opened the lake as leader only to be fenced".
426. **A segment the catalog lists has its rows, so a reader that misses them waits** (`Catalog::inline`): a segment
   and its inline rows (`d/`) are written in one commit and expired in one, but a follower's view can hold less than
   its commit number for a moment while a new writer opens the lake, after its mirror let its streamed copy go. A
   reader then reads again (20 ms, doubling to 500 ms, 10 s in all), its marks moved on between tries; a writer's miss,
   or one past the wait, is still an error. A failover's reader once got "500: missing inline segment 19178".
   `cargo test --lib store::tests::a_listed_segment_waits_for_its_inline_rows` (fails at its first read without it).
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
432. **A lake's folder takes conditional overwrites** (`store::Local`): SlateDB's collector advances its manifest and
   compactions boundary files with `PutMode::Update` before it deletes, and on a store that refuses one it deletes no
   old manifest or compaction record, so the catalog grows for good (5 h at 25 inserts a second: 206 → 13,373 objects,
   commits' p95 0.4 → 5.2 ms). A store a catalog opens on takes them; the boundary files stay on. SlateDB's errors
   reach the `pondra` command's stderr (`cli::main`). `cargo test --lib store::`, harness `versions`.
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
460. **A log segment's entry is parsed once a version** (`Catalog::segments`): every reader of the log's segments goes
   through `cat.segments`, never `cat.scan::<Segment>`: the tier loop, a table's log tail at each query, key lookups
   (`Lake::segments_after`), Kafka fetches, the change feed, live queries, reruns, tasks and expiry. One cache: the
   same LRU as invariant 429 (`Parsed`), by key, a hit only for the bytes it was parsed from, bounded at 65,536
   segments and 64 MB charged raw and parsed (`segment_charge`); a pass over more entries than it keeps doesn't
   push the tail's out. A search for where the log starts reads keys only. `cargo test --lib store::tests::a_segment`
485. **A `pondra sql` read opens the catalog from its snapshot and the log after it, never from a stale one** (`kv::snapshot`,
   l1-wip/catalog-plan.md piece 2, ADR-111). A leader writes `catalog/snapshot/{commit}-{term}-{mark}`: every record of the catalog as the log's
   files up to `mark` leave it (zstd), while commits go on. Under the commit turn it takes the store's own snapshot and the number of the last log file that landed; then it flushes
   the log, so all that snapshot holds is in it, and lays the files since over the snapshot, in order, up to the last that landed: that one is the mark. That is exact because a log file holds
   whole values and deletes only (a merge is refused). A put that answered an error may have landed all the same, so no snapshot is written until a later file lands (`Put::sure`).
   One is due once 32 log files came since the last (3 s after the last try at the soonest, and five times what it took), a minute after the last while the catalog changes, and at a clean stop; it has a loop of
   its own (`node.rs`). Its mark is a file that holds a commit, which the next one-off writer goes on from (562): where the log ends with the store's own fence, the last commit's record is written once more first, and a
   leader whose log has a file since its last snapshot takes one though no commit came (ADR-113). A reader of one view (`READER_ONE_SNAPSHOT`, no stream) lists the snapshots and the
   log at once (`kv::slate::log_files`), then reads the newest and the WAL files after its mark (`log_after`) side by side, and lays their changes over it. With no snapshot listed it lays the whole log
   over nothing, if that starts at file 1 (the first writer's fence, which the collector never takes).
   The WAL alone decides, whatever the term: every commit, and every writer's open (its fence), is a WAL file, numbered
   one after another, so a one-off writer, an older release or a crashed leader's last commits are in the log whoever
   wrote them. A gap after the mark, more than 256 files, or a merge in the log opens SlateDB as before, as does any
   failure. The newest is the one with the greatest mark. The newest two are kept. Three requests, and one more a WAL
   file, where SlateDB's open waited on eight (the sim, 50 ms away: 8 calls where it made 38). `cargo test --lib snapshot`, and
   in the catalog's crate `a_snapshot_taken_under_load_is_the_catalog_at_its_mark`, `a_replaced_leaders_late_snapshot_is_never_the_newest`,
   `a_log_put_that_lands_but_answers_with_an_error_is_no_snapshot_before_it`, `a_lake_with_no_snapshot_is_read_from_its_whole_log`.
506. **What stops a statement never says "canceled" of what was written** (`landing`). From a commit handed over (queued in the
   log or for the sequencer, in the catalog's order, posted to the leader, put as another engine's next file) until its answer
   is in, a cancel request, a timeout and the memory watch wait, and the statement answers what the commit does, as in Postgres. Whatever hands a
   commit over holds a `landing::UnderWay` (`landing::post` to a leader, `landing::commit` for one made in one call), a new way
   to stop a statement goes through `landing::unless`, a task a statement waits for is `landing::carried`, and a statement that
   goes on to another commit says so first (`landing::goes_on`): there a stop that waited stops it. A RETURNING's rows are
   no more than its answer (`landing::ended`, `reads_on`), and what runs on once they are handed over keeps its mark (`panics::rest`). A leader stops a post its
   sender's statement was stopped in (`/cluster/stop/{name}`) by the same rule. A wait that comes after a commit hears the
   stop itself (`landing::asked`) and says what stands (40003, `statement::durably`). A COMMIT, or a landing, stopped before
   its commit is queued lets go of its row locks; one that is queued keeps them (`txn::CommitLocks`). A client that saw 57014 wrote
   its row again (H7). `cargo test --lib a_cancel_request_ends_a_landings_wait_and_lets_go_of_its_rows`, `cargo test -p pondra-catalog landing::`, `cargo test --lib a_write_its_timeout_stopped_was_never_written` (the sim's
   leader and follower), `a_stop_while_a_commit_is_on_its_way_hears_what_it_answers`, `a_returnings_rows_are_heard` (the Postgres
   port's), `a_stop_takes_a_stoppable_request`, `a_page_stops_no_write` (the memory watch's).
531. **Whoever takes the lake's lock reads the lake with every write asked for under it before, though its asker went away**
   (`lake_lock::Left`, `LakeLock::settled`; the sequencer's own loop too, `Catalog::settled`). A caller's future may be
   dropped at any await (a follower died, a timeout, a client closed its connection): its guards go at once, and a flush in the
   sequencer's queue or a catalog write on its way lands a moment later. So a write's answer is an `Answer`, which counts the
   write as left when it is dropped unheard, and the next holder waits for those first; nobody waits where every asker heard.
   The next holder read the entry as it was, and wrote it over the first's: files said to be recorded went. For the same reason
   a step that is neither done nor undone when left halfway runs to its end (`Tasks::to_its_end`: `Catalog::ordered`).
   A statement left before its end in a session's transaction fails that transaction (`txn::Busy`, 25P02 until it is rolled
   back, as a cancelled one's does): it may have kept its rows there, and its client sends it again.
   Test: `sim::tests::a_caller_gone_mid_commit_loses_nobodys_rows`, `lake_lock`'s, `a_write_left_halfway_is_whole_or_nothing`,
   `a_statement_sent_again_in_its_transaction_fails_it_and_writes_nothing`. What a stopped statement
   has to undo under the lock is owed to it (`LakeLock::owe`), and done by its next holder before anything else: a rule taken off
   later was one an ALTER had been answered for (`cargo test --lib a_rule_added_while_a_stopped_alter`).
532. **A new leader recovers no follower's copy from before the term that last listed the members** (`mt`, written with `m`;
   `replica::recover`), its own folder's neither, and none at all where no member is listed: that leader took over whatever
   such a copy could be needed for. A node that was away for a term, then led, committed what it held of the one before over it.
   Test: `replica::tests::a_copy_from_before_the_last_leader_is_not_recovered`.
559. **A table's rows are numbered in the order its flushes came** (`log::Inline::seal`, `log::parted`, ADR-092): a key's newest row
   is the one with the highest number. The small flushes of a batch share one segment, which ends before a flush of its own segment, or
   a file commit, that writes a table it holds; and a flush that waits for a pause has those behind it that share a table wait too.
   The shared segment was numbered last, over a later flush's rows of the same key.
   Test: `a_batchs_flushes_of_a_table_are_numbered_as_they_came`, `paused_flushes_go_in_as_they_came`.
562. **A one-off writer adds its commit to the log, and opens no store, only where the leader before said the log ends** (`kv::slate::log_writer`, `kv::proven`,
   `Cluster::guest`, `terms::step_down`, ADR-094). It reads the newest snapshot and the log after it beside its claim (`kv::claimed`), as a read
   does (485; with no snapshot, the whole log from its file 1), claims its term, and goes on from what it read only when `cluster/left/{n}` of the term before holds the number of the last file it saw.
   A leader writes that number only once its catalog closed whole in its time (`Kv::log_end`), so nothing of its term can come after. Anything
   else (killed, an older release's empty `left`, a gap, a long log) opens the store whole: its empty fence file takes the number that a leader which
   was cut off would write next, so the collector must never take fences (`slate::collector`). A log file is the lake's last number + 1, written if absent, whatever
   the staged store calls it. The stop writes the snapshot, then `left`. Past a multiple of 256 files, or 4 MB of its own log files (`FOLD`, `FOLD_BYTES`; looked at after its last commit, `Catalog::checkpoint_last`), or for a CHECKPOINT, it changes to the whole store for good.
   Tests: `a_one_off_write_adds_to_the_log_and_opens_no_store`, `a_one_off_writer_after_a_killed_node_opens_the_store_whole`,
   `one_off_writers_fold_the_log_now_and_then`, `one_off_writes_at_the_same_moment_each_land_once`, `a_one_off_writer_that_slept_through_others_writes_its_row_once`, `a_view_is_gone_on_from_only_where_the_leader_before_says_its_log_ends`,
   `a_one_off_writer_commits_by_the_log_and_reads_what_a_model_holds`, `the_collector_keeps_every_fence`.
563. **Every leader starts on the catalog's log, and opens the store whole only where a follower or a long log needs it** (`kv::claimed`,
   `Cluster::join`, `write::lead`, `backup::take_here`, `Lake::open_as`, `Lake::leave`, `Catalog::tend`, `Catalog::followed`, ADR-096). A node that may lead reads
   the view beside its claim (`kv::claimed`) and takes it with the term where it is `proven`, as a one-off writer does (562), so its start asks no store's manifest.
   It opens the store whole once its log passes a multiple of 256 files, or 4 MB of its own (`tend`, or `Catalog::checkpoint_last` as a short program stops), once a node of the lake follows its stream (`followed`, in `peers::feed`, not for a page),
   and at a `CHECKPOINT` (`app::checkpoint` folds the catalog first). Its stop is `Lake::leave`: the snapshot, the close, and `left` with the log's end when the close returned in time; `left` goes out beside a
   snapshot whose store is done (`Kv::snapshot_apart`), as a reader finds that snapshot or the one before it with a longer log.
   A term taken back, a term followed, and a new or unproven lake open whole, as before.
   A node's own view skips the log, and a leader on the log has commits there that neither the store nor its stream has: the nodes' key, and all from before its start. `Kv::ahead` moves the view to the
   snapshot and the log, for a key not found (`Catalog::from_view`) and for a leader's commit that doesn't come (`cluster::catch_up`), however long the log is (`log_reader::one_view`: nodes killed over and over leave more files of it than `LOG_FILES`, and no snapshot); it never goes back. A leader that changes the nodes' key asks for the
   store as a follower would (`users::seal_keys`). Without these, whatever started beside a lake's first node waited 10 s for a key, then up to 3 s for the store.
   A leader's own block of row ids makes no commit (`Sequencer::block`, `Flush::own`): the counter goes in with the catalog's next write, whoever's (`Catalog::along`), so
   with or before every row that has one of its ids. A block for another node (`To::block`) is committed before it is answered: that node's files may be recorded by a later leader.
   Tests: `a_node_starts_on_the_log_of_a_lake_left_cleanly`, `a_node_that_is_followed_opens_the_store_and_its_followers_read_every_commit`,
   `what_starts_beside_a_lakes_first_node_finds_its_key_at_once`, `a_view_that_skips_the_log_moves_ahead_to_it`,
   `a_node_that_started_light_and_was_killed_loses_nothing`, `a_leader_frozen_after_its_light_start_is_passed_and_its_later_write_lands_once`,
   `a_restart_at_its_own_address_asks_whether_its_term_left_only_when_coming_back` (src/node.rs), `a_leaders_own_block_of_row_ids_goes_in_with_the_next_write`.
545. **A logged batch's numbers are packed only once the lake is at `format::PACKED`, and come back as they were: each marked column wide with its own type, its metadata but the mark** (`packed_rows::pack`, `packed_rows::unpack`, `log::logged`, `log::decode_part`, `format::at_packed`, ADR-108). A node from before the format would read the distances as the numbers, so no batch is packed on a lake below it, and a read takes a part's bytes through `decode_part` (its one caller, `store.rs` `segment_columns`, reads them so) or not at all.
   Tests: `every_type_comes_back_as_it_was`, `a_wrong_mark_is_an_error` (catalog/src/packed_rows.rs), `packed_rows_come_back_from_the_log` (catalog/src/log.rs).
565. **A program of one statement that writes rows takes no term where the lake was left whole: all it commits is one file of the log** (`cluster::alone`, `unled.rs`,
   `Catalog::answer_staged`, `Node::finish`, `Guest::WritesOnce`, ADR-098). Whether the next term is still nobody's is asked after the snapshots and the log's files are listed (`kv::view_then`), so a leader whose file or snapshot it saw is seen. It claims all the same
   where `left` doesn't say the log's end, the inbox holds anything, the log is about to pass a multiple of 256, the answers carry no date, or it lost two races. Its file is the log's next number, created if absent: refused, the
   statement runs again with its job. So a leader that lives answers nobody before a file of its own is in the log (`Catalog::begin`). A statement that runs for 5 s, and a file that goes out 40 s after the look, claim the next term first
   (`Unled::lead`), and an answer 50 s after the look is not believed: the collector leaves a bucket's log files a minute (`slate::collector_of`), whatever `PONDRA_GC_SECS` says.
   A writer with a term asks before and after its first file too, once its look is as old (`unled::Gate`, `First::holds`): the number may have been a one-off writer's file that the next leader folded and deleted.
   Nothing that others hear goes out on a staged answer: the inbox is answered with staging off, and a script never stages.
   Tests: `a_one_off_write_adds_to_the_log_and_opens_no_store`, `a_leader_that_starts_beside_a_one_off_write_answers_with_its_row`, `a_one_off_writer_that_slept_alone_writes_its_row_once`,
   `a_one_off_writer_that_slept_through_others_writes_its_row_once`, `one_off_writers_whose_clocks_are_apart_write_beside_each_other`, `one_off_writes_leave_a_snapshot_now_and_then`,
   `eight_one_off_writers_at_once_each_land_once`, `a_program_of_one_statement_puts_all_it_wrote_in_one_file_of_the_log`, `two_commits_over_a_taken_number_leave_nothing`, `a_bucket_keeps_a_wal_file_a_minute_at_least`,
   `what_is_asked_after_the_look_is_asked_after_both_listings`, `a_first_file_long_after_the_look_goes_out_only_where_nobody_led_since`, `a_leader_that_slept_before_its_first_file_doesnt_take_a_deleted_files_number`.
568. **A node that finds its lake left whole and led by nobody answers before it leads** (`cluster::join` with `late`, `node/late.rs`, `Unled`, ADR-105). It claims its term when something needs a leader, at the second file it writes, once its reads have waited 0.2 s
   for their look alone, or after 5 s; at once where it has a door for others. Until it rules the lake (`Unled::rule`) it has no term: `Cluster::leader()` is the term that was left, it marks nothing alive, runs no loop of a leader's and answers nothing
   under `/cluster/`. A read is current only if the log's next file isn't there (`Unled::current`) and the look is young: otherwise the node starts again in place, and claims as it starts (`Options::late` is for a node's first start alone).
   The log writer lets one file of such a node out and claims before the next (`Unled::before_a_file`), so a new path that writes needs no thought; one that needs a leader and writes nothing (a new kind of request, a loop) waits for
   `Unled::leads` or begins in `late::lead`. A claim first waits for the node's own files to land.
   The log's next file is another writer's only once its put's name says so (`Unled::next`, `kv::put_as`): one whose answer was lost is this node's own, there all the same. Taken for another's, it started the node again, and the write in it was
   answered 57P03, which a client sends again. Every put of a log file asks the same as it is refused (`slate::put_log`), so what counts the files (`slate::Put`) knows of it too.
   Tests: `a_program_that_opens_a_lake_and_reads_takes_no_term`, `a_program_that_writes_one_row_takes_no_term_and_leads_at_its_second`, `a_program_leads_after_five_seconds_and_what_needs_a_leader_leads_first`,
   `a_program_that_reads_after_others_wrote_reads_their_rows`, `a_program_that_slept_reads_what_others_wrote_and_folded`, `three_nodes_that_start_at_once_over_a_lake_left_whole_each_write_once`,
   `a_program_that_ends_while_another_leads_leaves_that_ones_term`, `a_program_whose_first_writes_answer_is_lost_knows_its_own_file`.
570. **A node that reads a lake by the bucket alone holds its catalog in memory and follows the log** (`slate::log_reader`, ADR-106): a `--reader` with nobody to stream from, any node with that lake attached. A look is one GET of
   the log's next file. "Not there" is proof of nothing new for 30 s after a listing was sent (`log_reader::FRESH`), as the collector leaves a bucket's log files a minute; both come from `slate::LOG_KEPT`, never made
   shorter while a lake has such readers. Past it the look lists from the last file it read, which must be there with the same ETag, and the numbers must run on from it; anything else and the state is read again from the
   snapshot, or from the store's files. `Kv::ahead` is a look now, not a wait for the poll; callers who wait share one. As a lake is opened, a snapshot over 16 MB (or none) with a store over
   64 MB is read by SlateDB's reader as before; a held state is read again whatever its size, or its reader would stay on it.
   A guest beside a server opens the same view (`snapshot::opened`, `log_reader::over`), follows the log from there (`Catalog::follow`, `Kv::poll`), and takes the server's stream over it (ADR-115). As it stops, its own lines alone go out as
   `later`, answered once queued (`log::later_ok`, `log::answer_flush`): one row for any other table in the flush, and it waits for its commit.
   A lake attached as a node starts (`node::run::attach`) takes its leader's stream only where the stream itself answered: a node that asks for a login says who leads and keeps its commits from another lake's node, and
   a view opened to be streamed leaves the log out (it showed the folded rows alone, for good). While a stream it has is down, it looks each second. Shown by `inprocess_check.py`'s `second`.
   Tests: `a_reader_node_opens_a_lake_nobody_leads_in_few_requests`, `an_attached_lake_asks_little_while_idle`, `a_guest_beside_a_leader_reads_its_snapshot_and_log_not_the_stores_files`,
   `a_guests_own_lines_go_to_its_leader_and_it_ends_without_waiting_for_them`, `a_leaving_nodes_own_lines_are_let_go_once_queued_and_a_users_rows_wait_for_their_commit`, and the tests of `log_reader.rs`.
575. **A commit's rows are readable on the leader before its version says the commit is there** (`Lake::readable`: the catalog's entries and what changed (`Catalog::apply`), then the log's end (`Lake::visible`), then `Catalog::version`, then
   whoever waits for rows is woken). An answer reads the version and then the rows, and is kept by that version (`Catalog::seen`): with the rows last, one that began in between was kept without them until the table's next commit, and a repeated
   SELECT missed a row whose INSERT had been answered. Followers take a commit's changes under one lock (`Catalog::visible_n`).
   Test: `a_commits_rows_are_readable_before_the_version_says_it_is_there`.
680. **A statement's tables and how far it reads the log are of one commit** (`store::Records::end`, `Lake::get_ended`, `query::Named::end`,
   `ext::metas`). One commit may add rows to a table's files, which its entry names, and to its view's log rows: a statement that read
   the entries and only then asked how far the log goes showed the view a commit ahead of the table. With the whole catalog in memory
   the end is the "n" beside the entries, under one hold of the lock; a node that reads its own view checks that no commit between
   changed them (`Lake::end_of`) and reads them again. The nodes of a spread query get both from its coordinator.
   `cargo test --lib a_table_and_its_view_are_read_as_of_one_commit`, `reads_go_forward_through_every_gap` (catalog).
