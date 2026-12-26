# Procedures, Python and the workspace

The invariants to read before changing procedures and functions, Python workers, tasks and their runs, the workspace's files (`routines.rs`, `python.rs`, `pyfn.rs`, `runs.rs`, `workspace.rs`, `files.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

83. **A procedure's arguments are worked out once, as its caller** (`routines::call`: one `SELECT
   CAST((arg) AS type)`, bound as `arrow_cast` values): `harness.py procedures`' "random() is one
   value" fails when the argument's text is put in each statement instead.
84. **What a procedure runs, runs with its caller's rights and no more**: each statement is
   checked as the caller's (`routines::one`), and a Python procedure's connection back uses a token
   lent the call's role, scope and file access under its caller's name (`Who::lend`, `auth::lend`)
   that ends with the call: in an apply, the apply's admin rights, by whoever applies
   (`apply::tests::an_applys_python_code_calls_back_as_whoever_applies`). `harness.py
   procedures`: "…it may not write for a reader" fails with a lease of more rights; "its lent
   token dies with it". Procedures and macros call each other 16 deep at most.
85. **Code runs on a node only if its owner allowed it and an admin stored it** (`--python`; a node
   without tokens takes it only on 127.0.0.1). Invariant 21 stands for SQL: a Python procedure is
   the admin's code, run with the caller's rights. `harness.py procedures`: "--python without
   tokens only on 127.0.0.1".
107. **Python never runs inside a node** (ADR-027, `python.rs`). Functions and procedures run on
   workers, `python -m pondra.worker`, beside the node. A worker that dies, runs past its time or
   grows past `PONDRA_WORKER_MB` is stopped and replaced; only its request fails, with why.
   `harness.py functions`: "a worker killed mid-query…" and "a batch past its time limit…" fail
   with the Python inside, or with a worker left serving after its time.
108. **A worker costs nothing when unused** (principle 6). Workers start when first asked for,
   and stop after `PONDRA_WORKER_IDLE_SECS` idle (60); the reaper ends when none is left.
   `harness.py functions`: "idle workers are gone…" (`/stats` `python_workers`).
109. **A procedure called by a procedure takes no slot** (`python::Use::Procedure { nested }`): it
   would wait for its caller's slot, which waits for it. Functions' batches have slots of their
   own, so a procedure's query using a Python function never waits for a procedure's.
   `harness.py functions`: "procedures calling procedures take no slot…" hangs without it
   (`PONDRA_PROCEDURES=2`).
110. **A function has no connection to the lake.** A query may run it over millions of rows on
   every node, and a lent token belongs to a procedure's caller. `pondra.sql` in a function is
   refused (`client._inside`), and a worker forgets the connection after each call
   (`_current`, `_last`). `harness.py functions`: "a function has no connection…".
111. **A secret goes only to a procedure's own code, and never out of it.** `GET /secrets/{name}`
   answers only a lent token. What it hands out is replaced by `***` in that procedure's notices,
   its error and the run log (`Lease::redact`), and so is the token. `harness.py functions`: "a
   secret read by a procedure never shows…" fails without either.
112. **A task's tick is committed before it runs, and marked done after its line is in the run
   log** (`runs::due`, `jt/`; `Run::end` answers when written). A leader that finds a tick claimed
   and not done runs it again, with the same job (`task:{name}:{tick}`) and run id, so its writes
   land once and the log has it. `harness.py functions`: "a task through a leader failover: each
   tick's writes once" (ticks == distinct jobs: a leader killed between a tick's end and its
   line's write left one uncounted before the wait).
113. **A query calling a volatile Python function is never answered from the result cache**
   (`routines::volatile`; a Python function is volatile unless IMMUTABLE or STABLE). A query
   reading a Python table function runs on one node (`routines::pinned`): each node would call
   it. `harness.py functions`: "a volatile Python function isn't answered from the result
   cache…" and "…a Python table function runs on one node" fail without them.
115. **Procedures calling procedures don't grow the stack by a query each** (`App::query_as` and
   `write::on_node_as` make their futures on the heap, `#[inline(never)]`). A query's future is
   over 100 KB, and 16 nested SQL procedures overflowed a worker thread. `harness.py procedures`:
   "procedures calling procedures stop 16 deep" killed the node without it.
116. **What a procedure prints reaches its caller through every door**: the `x-pondra-notices`
   header (and the Python and JavaScript clients, the shell, `pondra run`), a Postgres NOTICE,
   and MCP's `notices`. `harness.py functions`: HTTP, Postgres, MCP, JavaScript and the shell,
   each "sent to …".
117. **A deterministic function's work is its distinct arguments** (`pyfn::distinct`): an
   IMMUTABLE or STABLE Python function called per row gets each distinct argument tuple of a
   batch once, and its answers are spread back to the rows; a volatile one, or a vectorized one
   (it may look across rows), gets every row. `harness.py functions`: "an IMMUTABLE function gets
   each distinct argument once a batch…" takes 1,000 s without it (past the batch's time limit).
   (107's error names the worker's end because `python::ask` waits up to a second for its exit
   status: its pipes close a moment before the OS reports it gone. CI's busy runner lost that race
   once in a while, round 24's second fix.)
122. **A cached function answer is reused only for the same definition and arguments, within its
   lifetime, and only after success** (`pyfn::Answers`: keyed by the routine's JSON and the
   argument row). `harness.py answers`: each check fails without its part.
136. **`DO` is an admin's, and its errors count lines from the code's first** (`routines::do_of`
   drops the newline after `$$`; a DO block's errors carry no routine name). `harness.py
   procedures`.
141. **A session's `DO` blocks share one worker** (`python::KERNELS`): only a `DO` with a session at
   depth 1 goes to it (`routines::python`); it ends with the session (`temp::end`), idle after
   `PONDRA_SESSION_IDLE_SECS`, or past `PONDRA_WORKER_MB`; another session, and a block with none,
   share nothing. Its variables (`GET`) and restart (`DELETE /sessions/{id}/python`) are an
   admin's. `harness.py procedures`; `console_check.py` (Variables, Restart, the admin check).
148. **A lake's own files are replaced only by their version** (`store::replace`, ADR-034 §4):
   `files/` alone may be overwritten, and only by a `PUT` whose `If-Match` is the version a `GET`
   gave (`412` if it changed: `store::Changed`; `409` with no `If-Match` on a path that exists).
   Everything else in a lake is still never overwritten, which is what lets it be cached; so
   `files/` is never cached: `store::replaceable` keeps it out of the SSD tier (`put` and
   `object`), and DataFusion keeps no list of files (`with_list_files_cache_limit(0)`), so every
   node reads a replaced file at its next statement. `harness.py external` (both nodes read the
   new rows; `--s3`: nothing under `files/` in the tier).
151. **`run` is Pondra's own procedure** (`workspace.rs`, ADR-033): `CALL run('path', name =>
   value…)` runs a file of the lake's (`.sql`, `.py`, `.ipynb`, or `notebooks/<name>`: its newest
   version), never a procedure of that name (`CREATE PROCEDURE run` is refused). Its values are
   worked out once, as the caller, and bound, never pasted in (`routines::bind`: every `$name`
   missing is named). A file's run is a row of `pondra.runs` named `files/<path>@<version>`, the
   version that ran; its statements get the job's parts, so a retried run writes once. `harness.py
   workspace`.
152. **A file that runs Python needs an admin** (`workspace::run`): a `.py` file, or a notebook with
   a Python cell, runs code on the node, as `DO` does; a writer runs `.sql` files with its own
   rights for each statement, a reader none. Runs inside runs stop 16 deep. `harness.py workspace`.
166. **Finding Python never waits on one Python** (`python::candidates`, `probe`): every Python the
   machine has is tried at once, each for `PONDRA_PYTHON_PROBE_SECS` at most; a worker must say
   hello (`worker.py` `hello`) within `PONDRA_WORKER_START_SECS`, and a worker's error carries the
   last lines it wrote. The Python chosen in the console (`PUT /python`, loopback and admin only) is
   kept in `python.txt` beside the console's settings and tried first next time. `tools/package_check.py`
   (`--python auto` with a Python that hangs on the PATH).
167. **A session's worker is never out of step with its cells** (`python::ask_session`): a cell the
   caller stopped waiting for is drained before the next one is sent (or the worker restarted, with
   a notice, if it doesn't end); an interrupt (`POST /sessions/{id}/python`) is SIGINT, raised only
   while a request runs (`worker.py` `_running`), so the variables stay; Windows stops the worker.
   `harness.py procedures`.
181. **Every save of a lake file is kept** (`files::keep`, ADR-035 §8): a new way to write
   `files/` from a door calls it after the write succeeds; `files/.versions/` is never listed by
   `files()`, and `?version=` reads only that file's own versions. Notebooks are one file each.
194. **A notebook's SQL and Python see each other the same way in the console and in a run**
   (`console.js` `sqlCell`, `workspace::cells`): a SQL query naming a table the session's Python
   holds runs through Python (`db.sql`, which sends it along); a SQL cell named (`%%sql df <<`, the
   console's **→ name**) leaves `df = db.sql(…)` in Python, a frame, not a copy. Only a single query
   is named: a write never runs twice.
222. **A task graph runs once per tick of its first task, and only forward** (`runs::due`): a task is
   due when every task it follows passed (`ok` or `skipped`) at the same tick and it hasn't run at
   it. Its tick (`jt/`) is committed before it runs and marked done, with its status and result,
   after its line is in the run log, so a new leader runs an unfinished one again with its job.
   `CREATE TASK` refuses a graph with two starts or a loop; `DROP TASK` one that others follow.
   Every pass of a script's loop yields (`Runner::pass`), or a task's `timeout` never fires.
   `harness.py tasks`.
241. **A procedure started without waiting runs as its caller** (`routines::start` gives the spawned
   work the caller's `Who`, and runs it in its session: `auth::caller`). A spawned task keeps no
   task-local, so it once ran with no grants at all. `harness.py users`: "a procedure started without
   waiting (pondra.start) has its caller's grants…".
270. **A branch's tasks wait to be resumed** (`runs::create_task`): in a lake with a base, a task made
   is suspended unless the one it replaces was resumed. `environments_check.py`: "a task dev makes
   starts suspended too…".
606. **An installed extension's job runs as the extension's role, never as the node** (`runs::job_who`, ADR-141): the role is read anew at each try, one that signs in is refused, and no user can write a task that says `EXTENSION JOB`. A task's `sql` is read as SQL only after `Task::runs` says it is.
   `cargo test --lib a_job_runs_as_its_extensions_role`, `an_extensions_task_is_its_own`, `a_job_of_a_role_that_signs_in_is_refused`, `harness.py extensions`.
607. **An extension's tasks and role come and go with its record, in one commit** (`ext_jobs`), and a job's statements land once a tick by their text, since a try after a failure may answer other SQL (`ext_host::answered`).
   `cargo test --lib an_extensions_job_is_a_task_run_as_its_role`, `uninstall_takes_the_jobs_role_from_its_members`, `a_jobs_statements_land_once_a_tick`.
608. **An extension's clause is read before anything classes the statement, at every way in** (`clauses::read`, ADR-142): `statement::ran_body` and `describe_in`, `script::Runner::plain` and `ready`, the Postgres door's `in_language`, `/live`'s `one_read` and an extension's own SQL (`ext_host`). A new way to run a statement's text goes through one of them.
   `cargo test --lib clause` (a test for each way), `random_sql.py`'s `Claused`, `harness.py extensions`.
609. **A clause's answer hangs on the text alone, and is a statement of the same kind** (`ext_host::clause`, `clauses::fit`): the part is asked with nothing granted and its settings' defaults, so an answer may be kept for every session; and one that turns a read into a write, a SET or a COMMIT is refused, since the doors asked that of the text sent.
   `cargo test --lib a_session_s_set_of_the_part_s_setting_reaches_no_clause`, `an_answer_that_is_not_one_statement_or_is_a_write_to_a_read_is_refused`.
