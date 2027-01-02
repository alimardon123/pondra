# Sessions and transactions

The invariants to read before changing a session's settings and temporary tables, transactions and row locks (`txn.rs`, `locks.rs`, `set.rs`, `temp.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

124. **A temporary table is its session's alone, and a query reading one runs on its node and is
   never answered from the result cache** (`temp.rs`; `temp::mentioned` in `App::query_as`,
   `server::query`). `harness.py temps`: "another session doesn't see them", "a query spread over
   three nodes reading one runs on its node, with the same answer" (the other nodes have no such
   table), "not answered from the result cache".
186. **A transaction is a session's, kept where the session is, and one commit** (`txn.rs`, ADR-036
   §5): every read in it goes through `query::session_for`, which takes its snapshot and its overlay
   (`txn::overlaid`); a new path that reads tables for a session must too, or refuse inside a
   transaction. Writes are kept by `txn::keep`, and `COMMIT` is `Request::Txn` → `commit_here`
   under the lake's lock: the conflict check (40001), then `change::appends` for every table, one
   `change::submit`. Its default is READ COMMITTED: each statement reads the newest commit, and its
   writes take row locks on the leader (ADR-067, invariants 322–325); REPEATABLE READ is the
   snapshot of its first statement. A statement writes in its own transaction alone (`txn::its_own`): the one it began in,
   or one the statements sent with it began since. One begun outside it, or stopped, is refused where it comes to write
   (`with_own`) and where it keeps its rows (`still`); a new thing a transaction keeps asks the same.
   The rows its INSERTs keep in memory have a COPY's room (`insert_room`, `copy_room`): a quarter of the node's memory for
   queries, refused past it (53200).
   `tools/harness.py begin`; `tools/bench/pgbench.py`; `a_statement_keeps_nothing_in_a_transaction_that_isnt_its_own`.
188. **A session's settings are checked as they are set, and travel with its queries only**
   (`set.rs`, round 31): `SET datafusion.*` is validated against DataFusion's options and
   applied in `query::session_for` (and `write::declared`); a session that has any runs its queries
   on its own node and never from `Results`. Postgres's undotted names are kept for `SHOW`;
   `datafusion.runtime.*` is refused. A script sent without a session gets one of its own
   (`temp::of_script`, `#` in its id: no client can name it), ended with the script.
322. **Row locks are a schedule, never the authority** (`locks.rs`, `txn::commit_here`, ADR-067
   §4–6): they live in the leader's memory only, by table and key (an append table's by `_row_id`),
   with a lease of `PONDRA_LOCK_LEASE_SECS` (60) that each lock request renews; a new leader starts
   with none, and a transaction's locks go once its commit is visible on the leader. COMMIT still
   checks under the lake's lock that every row it changed is at the version it read, so a lost or
   lapsed lock, or a writer that takes none (a loading door), makes a COMMIT
   refuse 40001 and never loses an update. Each row is held to the commit its own statement read it at
   (`txn::note`), locked or not: another session's change that a later statement saw is no conflict. Waits are first
   come, first served; a wait that would close a loop is 40P01 at once; `lock_timeout` is 55P03. `harness.py waits`,
   `cargo test --lib a_row_read_after_another_sessions_change`.
323. **READ COMMITTED reads the newest commit at each statement, and a write that waited is worked
   out again at its grant** (`txn::next`, `locks::passes`, ADR-067 §1–3): a write locks the rows it
   would change and runs again from the commit its locks were granted at, for as long as a pass
   locks a row it hadn't held (`LOCK_MAX`); under REPEATABLE READ the first changed row is 40001,
   and its snapshot is taken at its first statement that isn't a setting. SERIALIZABLE is refused by
   name (0A000), never run as less. A transaction's statement over 10,000 rows locks none (COMMIT's check
   keeps it right), one outside a transaction is its leader's (invariant 551), and a `FOR UPDATE` over that many is refused. A key is named by its stored type's text
   (`key_text`), so two spellings of one key lock one row. `harness.py waits`, `begin`, `round7`.
324. **An autocommitted UPDATE or DELETE of a keyed table never lands over a change made under the
   lake's lock** (`txn::autocommit`, `locks::take`, `locks::close`, ADR-067 §7): it registers as
   appending to its table in the request that grants its locks, and every writer that changes rows
   under the lake's lock (`txn::commit_here`, `change::run`, `iceberg::record`, `branch::refresh`)
   closes the table's gate first, waiting for the appends in flight (but for a COMMIT that holds each of its rows' locks: 657). Its locks go once its append is
   answered; an answer lost in transit, or a server error from the leader (`log::Refusal::lost`:
   only a 4xx is the leader's own refusal), keeps them to the lease, since the append may still
   land. A closer waits at most 5 s (`GATE_WAIT`) for the appends in flight, then refuses with
   40001; no writer marked appending takes the lake's lock or waits for it (it waits for its row
   locks before it is marked, and backpressure never pauses commits while a closer holds the lock).
   `harness.py round7` (`PONDRA_TEST_NO_GATE=1` shows the lost update), `autocommit`.
325. **DDL a transaction can't keep runs at once and says so, and an idle transaction ends, never
   autocommitted** (`txn.rs`, ADR-067 §8–10): such a statement commits on its own with a notice that
   ROLLBACK won't undo it (refused on a table the transaction wrote, and all DDL under REPEATABLE READ); a
   savepoint keeps the transaction's kept writes and reads (`Mark`), and the row locks taken after
   it go back with them (660); after `PONDRA_TXN_IDLE_SECS` (600) without a statement (or the session's shorter
   `idle_in_transaction_session_timeout`, by SET or startup option) the kept writes and the locks go, and every statement but BEGIN, COMMIT and ROLLBACK is refused 25P03 (a COMMIT too,
   saying nothing was committed). `harness.py begin`, `waits`.
508. **Statements sent as one to the Postgres door are written together or not at all, and one sent alone opens no
   transaction** (`txn::together`, `land`, `apart`; `pg/messages.rs`; ADR-087). The transaction their first write begins is
   its implicit block's (`Implicit`): none to its client (`at_begun`), and gone with the block's end, whatever ended it. A
   statement that can't be held in it (`write::held_together`) goes through `apart` before it writes, never refused for what
   it was sent with; so a new kind of write is held, or asks `apart`. `cargo test --lib node::run::tests::a_querys_statements`,
   `a_pipelines_statements`, `what_no_transaction_holds`, `a_statement_sent_alone`.
523. **A FOREIGN KEY to a table only its transaction has is kept in the transaction, with its parent by the lake's name**
   (`txn::Renamed::links`, `KeptLink`, `link_kept`). The hidden entries never hold it before COMMIT, so ROLLBACK TO forgets
   it with the rest of `Kept`; its statements read it through `Kept::named` alone, which gives each parent the name the
   transaction has for it, so no hidden name is ever said. COMMIT writes the keys first (`write_links`), before the rows whose
   counts go by their ids, and its renames name the parents (`ddl::follow`), so the entries are those the same statements
   make outside one. No leader that would drop them unread is sent one (`links_sent`), and a CREATE TABLE … AS, which the
   leader writes whole, takes none by a name only the transaction has (`parents_there`: the entry would keep that name).
   `cargo test --lib node::tests::a_foreign_key_to_a_table_made_in_the_same_transaction`, `a_transactions_`;
   `clients_check.py`, "a migration's transaction".
500. **A session its node lost is refused, never replaced by an empty one** (`temp::of`, `statement::WAS_HELD`,
   ADR-084). A client told `x-pondra-session: held` says so with each request (`x-pondra-held`), and a node that doesn't
   keep that session any more answers 08006 before anything runs: run without it, half a transaction was committed and an
   INSERT went to another schema (12-21). A node that says `held` keeps the session from then on (`Sessions::hold`); only
   one a client names goes idle (`temp::idles`), never while it answers; and a transaction that a statement begins for
   itself ends with it (`txn::as_one`). `cargo test --lib a_session_its_node_lost_is_refused_not_run`, `harness.py temps`,
   `resilience_check.py clients`.
554. **COMMIT's check doesn't end where the log does** (`txn::log_since`, `txn::forgotten`, ADR-092): the log is kept a minute past its
   rows' move into files, a transaction may be open for ten. Where it no longer reaches back to a row's read point, the table's rows
   say what changed: `_version`, and a row read that is gone. An autocommitted write whose locks waited that long works its rows
   out again. `cargo test --lib a_commit_sees_the_changes_the_log_forgot`, `a_write_reads_again_what_the_log_forgot`.
558. **What was read under the lake's lock holds until its rows are in** (`log::Flush::read`, `log::Ack::behind`, `change::Overtaken`,
   ADR-092): a loading door waits for no lock and no gate, so its rows may be sequenced between a COMMIT's checks, or a change's
   reading of a keyed table, and its own flush. The sequencer, which alone knows, sends such a flush back: the doors' rows for its
   tables wait in their order (`Sequencer::pause`) while a COMMIT's rows are checked again (40001 where a door wrote one), or a
   change's, which is worked out again where a door wrote one, and it goes in next. An autocommitted write of up to `LOCK_MAX` rows
   isn't held to this (ADR-067's departures). `cargo test --lib a_row_loaded_as_a_commit_is_checked`, `paused_flushes_go_in`.
569. **An advisory lock is held only while a session counts it** (`advisory.rs`, `advisory::Held`, `txn::advisory`, ADR-104 §6): each
   take is an owner of its own at the leader, and dropped (the session ends, `DISCARD ALL`, an idle end, a transaction's end, an
   unlock to none) it is let go of, so a lock outlives neither. The leader's answer waited for where a session asks. `cargo test --lib
   a_loop_through_two_sessions_locks_is_refused`, `a_session_lock_waits_for_another_session_and_is_granted_as_it_is_let_go`;
   `cargo test --release --lib advisory_locks_are_the_lakes_and_go_with_their_session`, `a_followers_advisory_locks_are_the_leaders_and_renewed`.
566. **A rule a transaction adds holds for every row its COMMIT leaves** (`txn::rules_proved`, `constraints::rules_met`, ADR-104 §7): SET NOT
   NULL, a CHECK or a UNIQUE is in no entry until COMMIT, so others' writes don't meet it. The statement looks at the rows as the
   transaction has them; COMMIT looks at the lake's, less those it takes away, where any came since, after its writes in flight are in, and
   its flush says it read the table, so one that comes between is sent back and looked at too. A rule is told from the lake's by the
   stored columns it reads (`check_by_stored`, `TableMeta::held_to`), as a name may move to another. `cargo test --lib
   a_check_kept_until_commit_meets_a_row_that_came_since`, `a_rule_rolled_back_leaves_no_trace`,
   `a_column_that_took_anothers_name_is_the_one_a_commit_looks_at`.
646. **A read that passes over held rows answers only rows it holds, as they are under its locks** (`locks::passes_over`,
   `Table::first_free`, `txn::lock_select`, ADR-166): the leader takes the first free of the keys the read found, in one look, and a
   row that changed since is read again at the commit it was granted at. So of many workers each job goes to one, in the state it is
   read in. A part of a statement that locks rows is a step before the parts that read it (`with_writes::hoisted`), and what can't be
   locked so is refused, never read unlocked. A join's rows are locked table by table and read again together (`locks::passes_of`). A
   change that takes no row lock (one under REPEATABLE READ) isn't seen so: a COMMIT refuses it, or the holder's (40001).
   `cargo test --lib workers_take_each_job_once`, `a_read_that_passes_over_held_rows`, `a_joins_rows_are_locked_table_by_table`,
   `a_part_that_locks_its_rows_is_a_step`; `harness.py waits`.
649. **A held row is waited for by every write of it, whatever its table is** (ADR-173): a READ COMMITTED statement locks the rows
   it changes, a table's with a UNIQUE or without a key too. A change its leader works out under the lake's lock (`change::run`)
   takes its rows' locks all at once and holds them until its commit is in (`locks::writing`), and never waits there: where
   another holds one it is refused (55P03) with nothing written, and its node runs it as a transaction of its own, which waits
   and works it out again (`write::by_leader`). Its job is one name on both ways, so a resend is a duplicate. More than
   `LOCK_MAX` rows take no locks. `cargo test --lib a_held_row_is_waited_for_whatever_its_table_is`; `harness.py waits`.
651. **A new value of a UNIQUE is locked by who gives it** (`txn::value_keys`, `hold_values`, ADR-174): as an ON key beside the rows'
   keys, so two that give one wait for each other and the second is refused at its statement (23505), or goes on where the first rolled
   back. Where another holds it, the table is asked first: a value a committed row has is refused at once and never waited for, or two
   transactions that each took such a refusal back would wait in a loop. The locks are a schedule: COMMIT checks every value (236).
   `cargo test --lib two_that_give_a_unique_one_new_value_wait_for_each_other`.
670. **Each part of a WITH that writes reads the data as it was before the statement** (`txn::reading_as`, `Aside`, ADR-194): what the
   parts before it wrote is out of its transaction's sight while it reads, and goes back whether it answered, failed or was dropped.
   So no way to read a table knows about it, and another statement of the session, or its COMMIT, waits till they are back
   (`all_there`): its rows, or the statement's, would be lost. Two parts never change one row (`unwritten`). `cargo test --lib what_a_statement_wrote_is_out_of_sight`.
665. **A session's own tables, views, functions and secrets change through `temp::Session::put` alone**, which keeps what each was with
   the open transaction, or with the statements sent with it (`txn::undoes`): a ROLLBACK, one to a savepoint and an error put it back
   (`Sessions::undo`), as they drop the lake's writes. So a statement on them runs in any transaction, with no notice, and a new kind of
   object is one more `Own`. `cargo test --lib statements_sent_together_change_a_temporary_table`, `a_rollback_undoes_a_copy_into`;
   `tests/forms/temp_transactions.slt`.
664. **Rows of a table with an enforced UNIQUE go in unchecked only where they give it no value, and say so** (`txn::gives_unique`,
   `Looked::uniques`, ADR-187): an UPDATE that sets neither the key nor a UNIQUE's column, or a DELETE, under its rows' locks. The log
   takes them while the table has the UNIQUEs they name (`Src::keeps_uniques`), and their leader carries out any other. They bring
   their row's old value back, so a writer under the lake's lock that may take a value from a row closes the table's gate before it
   reads, a loading door's rows too (`constraints::append`). `cargo test --lib a_change_that_gives_no_unique_a_value`.
657. **A `COMMIT` leaves its tables open only where it holds the lock of every row it writes** (`txn::holds_its_rows`, `locks::holds`,
   ADR-183), as its leader finds in its own book, and keeps them until it has landed (`locks::kept`). Rows outside a transaction go in
   beside it: they were changed under their own rows' locks and say so (`Part::locked`), so the log sends no `COMMIT` back for them. The
   leader believes that only of an owner it has as appending to the table now (`locks::lands`), not of one that an earlier leader let
   in. `cargo test --lib a_commit_that_holds_its_rows_locks`.
675. **Rows changed under row locks go into the log only while their leader has those locks, which then last until the commit is in**
   (`log::Landing`, `locks::lands`, `locks::landed`), however long the bucket takes: one that gave them to the next writer meanwhile had
   it read the row as it was before, and write over this one. Rows whose locks ran out on their way, or came from a leader before this
   one, are sent back as met (`Ack::met`) and worked out again; their mark stays, so a job is still done once.
   `cargo test --lib rows_whose_locks_ran_out a_lock_lasts_until_its_rows_are_in`.
660. **A lock is let go of before its transaction ends only where no kept row was changed under it** (`locks::Table::back_to`, ADR-184).
   Each is of the part of its transaction that first took it (`Txn::part`, a savepoint begins one), and `ROLLBACK TO` lets go of
   those of the parts it undoes, whose writes are gone. One taken before the savepoint stays, asked for again since or not. A `DO
   NOTHING` waits for who holds the row it finds and keeps no lock on it (`txn::looked_past`). A request to let go of a part is one an
   older leader reads as asking for nothing, never as a release of all. `cargo test --lib a_transaction_keeps_no_lock_it_has_no_use_for`.
662. **What a transaction drafted is read by its own statements alone, and `COMMIT` has the leader carry the statements out again**
   (`txn/drafted.rs`, `store::Draft`, ADR-185), never the records they wrote here: what others did meanwhile is met by the same checks.
   Only a statement that changes the catalog alone is drafted (`drafts`, `WRITES`), for a draft holds no rows, files or appends. While a
   draft is read or written, `Catalog::version` and `seen` are None, so nothing kept by a version answers from it or is made of it, and a
   prefix that says who may do what (`records::Rights`) is never drafted, as `rights_version` doesn't move with it. A statement whose reads
   leaned on the transaction's tables goes after their DDL, and one of those that would change what it read of the tables runs at once
   (`in_the_way`). A record it writes is the one it was checked on, else 40001 before anything is carried out (`Drafted::was`), and it
   writes no other kind's there (`alone`). The transaction's hidden tables aren't found by it.
   `cargo test --lib a_transactions_other_ddl_is_its_own_until_commit what_a_transaction_drafts drafted_ddl_meets`.
696. **A store opened with a session's TEMPORARY SECRET is that session's alone** (`temp::Session.stores`, `ext::register`): its statements
   read through it by a registry over the lake's (`ext::Stores::over`, set where a session is made, `engine::sessions`), and a place that
   asks for a store itself asks `ext::opened`, never `lake.rt`. In the lake's runtime, where a bucket has one store, a statement would read
   with the key of whoever came last. The stores go when one of the session's secrets is made, replaced or dropped. Its queries run on its
   node alone (`temp::holds_secrets`), so no other node opens one for them. The lake's own secrets need none of this: a bucket has one.
   Its ENDPOINT may be any server, which says what it likes of a path: so what is kept of outside files by their paths is that session's
   alone too (`ext::learned`, and the footers `over` keeps), and what everyone reads through (a connection, an attached catalog, an identity
   provider) finds the secret it names by `ext::lakes_secret`, never in `ext::list`, where a session's own come first.
   `cargo test --lib sessions_read_a_bucket_each_with_its_own_secret a_sessions_secret_moves_nobody_elses_reads`.
