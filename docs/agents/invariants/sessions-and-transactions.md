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
   snapshot of its first statement. `tools/harness.py begin`; `tools/bench/pgbench.py`.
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
   lapsed lock, or a writer that takes none (a loading door, a UNIQUE table's write), makes a COMMIT
   refuse 40001 and never loses an update. Waits are first come, first served; a wait that would
   close a loop is 40P01 at once; `lock_timeout` is 55P03. `harness.py waits`.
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
   closes the table's gate first, waiting for the appends in flight. Its locks go once its append is
   answered; an answer lost in transit, or a server error from the leader (`log::Refusal::lost`:
   only a 4xx is the leader's own refusal), keeps them to the lease, since the append may still
   land. A closer waits at most 5 s (`GATE_WAIT`) for the appends in flight, then refuses with
   40001; no writer marked appending takes the lake's lock or waits for it (it waits for its row
   locks before it is marked, and backpressure never pauses commits while a closer holds the lock).
   `harness.py round7` (`PONDRA_TEST_NO_GATE=1` shows the lost update), `autocommit`.
325. **DDL in a transaction runs at once and says so, and an idle transaction ends, never
   autocommitted** (`txn.rs`, ADR-067 §8–10): a DDL statement commits on its own with a notice that
   ROLLBACK won't undo it (refused on a table the transaction wrote, and under REPEATABLE READ); a
   savepoint keeps the transaction's kept writes and reads (`Mark`), and the row locks taken after
   it stay to the end; after `PONDRA_TXN_IDLE_SECS` (600) without a statement (or the session's shorter
   `idle_in_transaction_session_timeout`, by SET or startup option) the kept writes and the locks go, and every statement but BEGIN, COMMIT and ROLLBACK is refused 25P03 (a COMMIT too,
   saying nothing was committed). `harness.py begin`, `waits`.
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
