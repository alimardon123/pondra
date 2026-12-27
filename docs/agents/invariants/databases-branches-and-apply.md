# Databases, branches, apply and backups

The invariants to read before changing clones and branches, apply and projects, protected databases, Git folders, sharing, backups (`branch.rs`, `apply.rs`, `project.rs`, `protect.rs`, `git.rs`, `shares.rs`, `sharing.rs`, `backup.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

237. **A recipient reads only what is shared with it, at a published version, through links that end**
   (`sharing.rs`, `vend.rs`, ADR-046). The sharing door serves a table's published Delta log
   (`read_delta::replay`; so only durable state, invariant 16). Its files are filtered by the
   share's partitions, and a file whose partition isn't known is left out. Each link reads one
   object for `PONDRA_SHARE_URL_SECS`: the bucket's signed URL, or the node's, signed with the
   lake's key over the object, its end and its recipient. The door takes recipients' tokens only,
   and users' tokens mean nothing there. A client that can't read deletion vectors or column
   mapping is refused, never given deleted rows. A branch holds none of its base's shares or
   recipients (`branch::make`). `tools/sharing_check.py`, `tools/environments_check.py`.
238. **A node's link carries its signature as a query parameter** (`vend::links`: `?sp=r&sig=…`).
   Delta's kernel, which reads for the delta-sharing client, takes an http link as a link only when
   it has one of the clouds' signature parameters. With the signature in the path, it looked for the
   link's path on the client's own disk. `sharing_check.py`: "a shared table read with pandas…".
245. **A refresh brings a branch's tables to one snapshot of its base, with everything that follows
   them, in one commit, and numbers what comes after past the base** (`branch::refresh`: the pin, the
   closure of following views, `tier::fold_into` for the base's log tail, `Flush.blocks`).
   `environments_check.py`: "ALTER DATABASE dev REFRESH t: t and its view as prod has them now",
   "…what dev writes after it is newer: an upsert wins through tiering, row ids stay unique, prod
   unchanged". The node it was asked of, where the branch is attached, reads up to that commit before it answers
   (`write::reads_refresh`): "prod's next statement reads dev.sales.orders as the REFRESH it asked for left it".
   Asked from the base, the base's leader pins what is read before it asks the branch's (`Ddl::Refresh.pinned`): with no server that
   leader is a `pondra sql`, which nobody can ask anything (the harness's `serverless`, check l).
246. **An apply applies the plan it showed, one at a time per database** (`apply::ask`: the plan's id
   is a hash of its steps; `dl` held and kept fresh while it runs, stale after 120 s; each statement
   under the job part `deploy:{project}:{n}:…`). `project_check.py`: "a plan shown before someone
   else applied: refused, plan again", "applied again: nothing to change…".
247. **An object has one owner, and a table changes in place only in ways that keep its rows**
   (`apply::plan`: owners from applies that succeeded; `table_change`: columns added at the end,
   widened types, options; a rename, drop, move, key or partition change is refused with the
   migration to write and the views that read it, `ddl::readers`). `project_check.py`: "another
   project declaring this one's view: refused, naming its owner", "a renamed column: refused, saying
   the migration and what reads it".
248. **A migration runs once in each database, after what an apply adds and before what it replaces**
   (`dm/{project}/{file}`, committed after it runs; the rest of the plan is made again after the
   migrations, `plan_again`). `project_check.py`: "a renamed column: … with it, applied, the views
   made again".
249. **A fingerprint never holds a secret** (`apply::fingerprint`: a secret's value as
   `secret:<sha256>`); secrets are never exported.
250. **Shares and recipients are each database's own** (`branch::make` leaves `sh/` and `sr/` out;
   REFRESH copies only tables and what follows them; plan and export never list them;
   `apply::head` refuses `CREATE SHARE`, `CREATE RECIPIENT` and `GRANT … ON SHARE` in `objects/`).
   `environments_check.py`: "…and no REFRESH brings prod's shares or recipients…";
   `project_check.py`: "prod's shares and recipients: never in a plan, even pruning…".
254. **A branch's key renews and releases its own pin, and opens nothing else** (`branch::key_for`,
   `keyed`; the guard in `server.rs`). A base answers every pin with `pb_` plus an HMAC of the
   branch's place under its session key, so a retry gets the same key and nothing is stored. The key
   reaches `/cluster/ddl` only, as a principal with no role, and there only a renewal of the pin it
   was made for while that pin exists, or its unpin. Every other path is 401.
   `environments_check.py`: "a branch's key renews and lets go of its own pin, and opens nothing
   else" and "…its unpin lets go, and then the key makes no new pin".
255. **REFRESH brings only the schemas the clone took** (`Bases.schemas`, `branch::took`). A table
   named outside them is refused by name; with nothing named, the branch's tables of other schemas,
   and the base's views there, are left alone. `environments_check.py`: "…only the schemas the clone
   took: one named outside them refused; none named, the branch's own table of another schema stays
   its own".
256. **A clone of another database is checked against its sign-in where the statement comes in**
   (`branch::may`, in `write::on_node_listed`): `CREATE DATABASE … CLONE` of a database attached
   here and `ALTER DATABASE … REFRESH` of another database ask `users::across` (invariant 240)
   before anything is made, since the leader the statement goes to runs it as the node.
   `environments_check.py`: "CLONE of a database next door that signs in on its own: refused
   without its own rights, and saying where it is cloned".
259. **A share hands out the table it names only while that table is there** (`shares::tables_moved`,
   from `ddl::drop_table`, `rename` and `drop_view`): a rename moves the share's entry to the new
   name, still shared under the old one; a drop takes the table out of every share in the drop's own
   commit, so a new table under its name is shared only once it is added (Snowflake's rule). A
   share's and a recipient's comments are `cm/share/` and `cm/recipient/` (invariant 227), which a
   branch never takes (`branch::make`). `sharing_check.py`: "a shared table renamed: still shared
   under its name…" and "shares and recipients in pondra.objects with their comments…".
263. **A lake attached READ_ONLY is read with its own key and written by nothing here** (`store::Reach`,
   `ReadOnly`, `write::across`; ADR-058). Its store is built from the secret whose scope covers its URL
   (`ext::reach`) and wrapped so every put, copy and delete fails by name. `write::deliver` sends it only
   a branch's pin or unpin, to its leader at ENDPOINT, with a TYPE pondra secret's token or the branch's
   own `pb_` key, never this server's key or its user's token. Nothing here claims its term, writes its
   inbox or leads it for a moment. A branch of it keeps that key in its own catalog (`Make.secrets`) and
   none of its users. It is read here by whoever may use that secret (`users::across`).
   `environments_check.py --across`: the gate in front of the base's bucket counts no write, and "a write
   to the attachment is refused by name".
264. **CLONE pins a branch and does nothing else, and a clone takes only the schemas it covers**
   (`users::Access::clones`, `server::guard`, `branch::cloning`, `branch::pin`'s `schemas`). A principal
   below admin that holds CLONE reaches `/cluster/ddl` for a Pin only. The pin's answer names the schemas
   its grant covers, and the clone refuses others before anything is made, letting the pin go. `GRANT
   CLONE ON DATABASE` names the database it runs on. `environments_check.py --across`: "a pin asked with
   the token of a user without CLONE is refused", "dev_server's token … can't drop prod's table", "a
   clone of a schema dev_server has no CLONE on is refused".
266. **In a protected database, a project's objects change only through an apply by a holder of
   APPLY, and lifting the protection is an admin's, audited** (`protect.rs`, `apply::authorize`,
   ADR-058). `protect::door`, where every statement comes in (`write::on_node_listed`,
   which an inbox guest's statements pass before `write::by_inbox`, and for a user's direct call `server::ddl` and `create_table`), refuses a change
   to anything a project's last finished apply declared (`apply::declared`), unless
   `protect::APPLYING` is set. Only an apply sets it, from its claim to its record (tests included),
   and a procedure it calls back through gets it for that call alone. Its matches over `Stmt` and
   `Ddl` have no `_` arm: a new kind says what it touches. The flag lives in `z/protect`, which a
   branch never copies. `environments_check.py`: "an admin's DROP, CREATE OR REPLACE and ALTER of a
   project's table or view, and of its role's grants, are refused by name", "the cluster's own door
   refuses it too…", "a superuser without APPLY can't apply a protected database; ci's apply
   changes it".
268. **A branch is its maker's, and the shared ones are CI's** (`branch::door`, ADR-060 §5): CLONE is
   enough to make one; its maker is stamped where the statement comes in and is a superuser in it;
   only its owner or an admin drops it, and test's and `pr-N`'s are dropped by CI alone.
   `environments_check.py` (`owners_check`).
269. **A database is made when a command needs it, and a kept one is kept** (`project::made`,
   `ask_node`): a branch and test are cloned with `CREATE DATABASE IF NOT EXISTS … CLONE`, so a second
   apply finds test as QA left it; only `--fresh` drops it first; prod is made empty on its first
   apply. `project_check.py`: "apply test: kept…", "--fresh…", "prod: a new database…".
271. **Another database's files are read with a quarter of the node's turns at that bucket**
   (`budget::share`, from `store::add_base`), so a branch's reads never take more than that from its
   base's bucket. `environments_check.py --across`: "ali reads prod's files with a quarter of a node's
   turns…".
272. **A token is never on a command line** (`ci::gh`): `pondra ci init` gives `gh` each token on its
   standard input, where `ps` can't see it. `project_check.py`: "no token in gh's arguments".
273. **Whoever may clone an attached database lends its key** (`ext::lent`, ADR-058): the branch keeps
   the attachment's read-only key though its maker has no USAGE on it, since CLONE is the grant and
   the branch can't read its base without it. `environments_check.py --across`: "a user of dev granted
   CLONE ON DATABASE prod (attached) branches it on dev…"; `layout_b_check`: "pr-1 is made on dev's
   server from prod with ci's token…".
274. **A base on another server is compared where it is attached** (`project::across`,
   `apply::export_attached`): `pondra diff` reads its objects through `GET /export?database=` on the
   branch's server, which CLONE on it allows, and its rows there. `environments_check.py`
   (`layout_b_check`): "pondra diff pr-1 with ci's token on dev: the new view…".
276. **A branch's key is sealed, and its pin in another server is a lease** (`branch::seal_keys`,
   `Base::seal`, `branch::renew`, `branch::lapse` in `tier::expire`): a `pb_` key is kept sealed by the
   master key wherever one is shared; a branch made without one keeps it in the clear until its leader
   starts with one, then seals it. The branch's leader renews each pin in another server every
   `PONDRA_PIN_RENEW_SECS` (3600), and the base lets go of a pin not renewed for
   `PONDRA_PIN_LEASE_SECS` (14 days): prod can't look at dev's bucket, so a branch whose server is gone
   stops holding prod's files. `environments_check.py`: "ali's key to its pin in prod is kept sealed…",
   "…ali's pin is a lease that dev renews…", "a branch on another server nobody renews (dev stopped)
   has its pin let go after its lease…", "a branch whose key was kept in the clear… has it sealed when
   its own leader starts with one…".
277. **The key a branch was lent reads its base and nothing else** (`ext::Secret.lent`, `ext::usable`,
   `ext::reach_base`): only a branch opening or being made reaches its base's folder with it; no
   statement can use it, even with USAGE granted, so a clone of one schema can't read another's files
   by URL. `environments_check.py`: "the key ali was lent reads its base for ali's tables alone…".
278. **A brand-new database is made as the files are now** (`apply::new_database`, `Project::holds`):
   nothing in the project's schemas and nothing of the project applied (or only its first applies, which
   failed), never a clone. Only the project's own applies count: another team's applies to the same
   database don't make it old to this one. Its migrations are recorded as run, never run, and `seeds/`
   load once, each under the job `seed:{project}:{file}`. `project_check.py`: "a new database made after
   the rename (apply local, its lake gone): the migration recorded, not run, and the seed's rows loaded";
   prod (which holds another schema first) gets its seed on its first apply; "a second project's first
   apply: its seed loaded…". A materialized view fed by a topic is one to an apply, `pondra export` and
   `pondra.objects`, not a table of its name (the registry's `objects::KeptViews`: an extension whose record keeps a
   materialized view, `feeds::KEPT`, says where and how it is written; `apply::current` and the listings read
   them beside `v/`): before, every apply of a project with one made it again and was refused.
279. **An apply's kinds are the registry's, and each changes only as its data allows** (`apply::Kind` over
   `objects::KINDS`: `project`, `order`): every kind `GET /kinds` says a project may declare goes through
   export and apply, so a new kind fails `project_check.py` until a project declares it. A sequence changes
   by `ALTER SEQUENCE` (its next value kept; an option taken away refused), an enum type gains labels only
   at the end, an index is made again, and an index is named in its table's schema.
   `project_check.py`: "every kind a project may declare was exported and applied…", "a sequence, a type
   and an index changed…", "…a sequence's option taken away: refused by name", "…a type's label taken
   away: refused by name".
280. **`pondra status` is the plan an apply would make, and a rename is told from a drop by what a rename keeps**
   (`status.rs`, `apply::Shape`, `Record.shapes`): every apply records each declared table's folder and its
   columns' stored names. A table gone from its name with an untracked table in its folder was renamed; a column
   with its stored name under another name was renamed, one gone was dropped. `pondra capture` writes the
   database's statement (its author's when the fingerprints match) and a rename as a migration recorded as run
   where it was made. Elsewhere a table a pending migration renames to, and what reads it, waits for the
   migrations (`apply::renames`). An object as the files say needs no step, and one dropped outside an apply
   isn't dropped again. `project_check.py`: "pondra status: a table renamed outside an apply…", "pondra capture
   sales.memos…", "pondra plan after the capture…", "pondra apply prod: the migration runs there…", "…a column
   added outside an apply…".
282. **A Git folder only moves its branch forward and loses no one's work, and a git token goes only where its
   secret's SCOPE says** (`git.rs`): a commit goes on top of the folder's commit only while the branch's head is
   that commit, and moves the branch with `force: false`; a pull refuses a file changed both here and on the branch
   to different things, and changes nothing; the record (`.pondra-git.json`: repository, branch, commit, each file's
   blob id) is written last, over the version it was read at. A token, named or picked, is sent only to a
   repository its SCOPE covers, as written (no `..`, no user part), over https or to this machine's own address,
   for a caller with USAGE; git secrets never read files (`ext::scoped`). `git_check.py`: "a commit after someone
   else's push is refused: moved on" (their file lost with the check off and the push forced), "a path changed here
   and on main: git_pull refused…", "a file deleted here and on main…", "refused by name: … a secret named that
   doesn't cover the repository, a token over plain http to another machine…" and "…none of them asked the
   repository anything".
290. **A backup run copies one snapshot, and its commit names nothing it hasn't copied** (`backup::take`,
   ADR-070): the database is pinned and its catalog read at a version that holds the pin
   (`branch::snapshot`); every object that version names (files, delete files, manifests, the log's
   segments, kept dropped tables', and the past versions a keyed table keeps) is in the backup before the one commit that writes the catalog,
   the log's first (tiering lets them go; the pin holds files). A run stopped half way leaves the
   previous run whole; its mark (`_backups/running`) has the next look before it copies. A branch's
   base's files go under `data/_bases/<id>/`, its manifests sealed again under the backup's paths, so
   a backup of a branch reads nothing of its base. The lake's own keys (`z/auth`), lent keys, pins and
   published state are never carried (`backup::own`). `tools/backup_check.py`.
291. **A backup is written only by its runs, and keeps every object of the runs it keeps**
   (`backup::frozen`, `may_write`, ADR-070). Its catalog takes a commit only from a run (`RUN`), or
   the pins and keys a lake keeps of its own; every door refuses a write by name (25006) before it is
   made: SQL (`write::on_node_listed`, `prepare`), the leader's requests (`write::handle`), rows
   (`log::queue`, `commit`), files (`Lake::put`, `replace`, `remove_file`). Its nodes run no tiering,
   emission, streaming task, feed, task tick or history. An object a run stops naming is deleted only
   past `retention_days` and once no clone of the backup is pinned before it; a run past the
   retention goes with its catalog (`_backups/{ms}-{commit}.json.zst`). A restore copies one run into
   an empty place, suspends its tasks and takes away what it made if it fails. `tools/backup_check.py`.
541. **`pondra apply` changes a view and all that follows it together, or changes none of them** (`ddl::remake`, `apply::followers`):
   what can be told is told before the first is dropped; one that can't be made, or whose first run fails on the rows there, puts
   every one back with its comments, indexes and shares. The leader does the whole of it, and goes on where its asker went away. A
   view of a topic, a suspended one and one that is its rows' only past (`scd` without `sequence_by`) are refused first, and so is a
   set that something else follows. What is put back is in the leader's memory: one that dies between the first drop and the last view
   made leaves some of them gone, and the next apply makes only what the project's files say.
   `cargo test --lib an_apply_changes_views_and_what_follows_them`.
557. **A store that didn't answer is never read as "nothing is there"** (`ddl::lakes_found`, `dbserver::Server::databases`,
   `store::missing`): a folder of databases that can't be listed is an error at the start, and later the last list that was read, so
   no lake is made at its root or as its default. `file_read` is NULL for a file that isn't there, and an error for one its store
   can't read. `cargo test --lib a_folder_that_cannot_be_listed`, `a_file_its_store_cannot_read`.
595. **A migration runs once, judged by its print: an edited one is refused by name, a renamed one is recorded under its new name and
   never run, and a pending one that sorts before one already run is refused** (`apply::migrations_due`, `applies::migration`,
   `applies::ran`, ADR-047 §4): a migration's time (`dm/project/file`) and its print (`df/…`: its fingerprint as written, comments,
   spacing and case aside, no values or secrets) are written by the one commit that records it. A file whose print differs from the
   one it ran with is refused; a file whose print is that of a run under a name no longer among the files is that one, renamed, with
   its old time, and the old keys go in the same commit. A file sorts by its leading number, then its name (`order_key`), and one
   that sorts before a run is refused unless the run is `captured` (`capture` numbers its file after the others), or, on a clone, the
   base never ran it (only a run at or before the base's `at_ms` counts). A new database records them all, as before. Known limit: a
   migration that ran before this release kept no print, so it is never found edited or renamed. `cargo test --lib
   an_edited_migration_is_refused_by_name`, `a_renamed_migration_is_recorded_under_its_new_name_and_not_run`,
   `two_alike_files_take_one_old_name_each_and_a_copy_beside_the_old_one_runs`, `a_migration_sorting_before_one_that_ran_is_refused_unless_a_clone_never_ran_it`,
   `two_pending_migrations_apply_in_one_go`, `a_rename_moves_its_run_and_keeps_its_time`; `tools/project_check.py`.
596. **A database that waits for an approval runs only a plan an APPROVE holder accepted, judged by its leader in the claim's own
   commit** (`applies::keep`, `applies::kept`, `apply::approve`, `apply::protected_right`, ADR-135): an apply on an `approval` database
   that changes something is kept as `pa/<id>` with its files as one object, and its answer is `waiting`. A claim is refused unless its
   plan is kept and approved, of the same project and the same `after`, or its kind is `emergency` (whoever runs the nodes, with a reason).
   The record's approval is copied from the kept plan, never from what the caller sent. The claim's commit checks the plan, writes the
   record and deletes every kept plan (each has an older `after` now), so two claims of one approved plan have one winner. A plan's id
   covers its files, environment, prune and secrets' hashes, so a changed value, test or secret needs a new approval. An approval is spent
   by the claim that uses it, whether the apply then succeeds. A superuser without APPROVE is refused, as without APPLY on a protected
   database; whoever runs the nodes and an open lake pass. A kept plan's files and each apply's are refused to who may not see code
   (42501) by every door that reads a file by its name: each asks `files::shown`. A pattern of files above them passes over them
   (`lake_files::hidden`). `cargo test --lib an_approval_database_runs_only_the_plan_an_approver_accepted`,
   `a_plan_is_kept_and_approved_only_while_its_apply_is_the_newest`, `an_applier_approves_its_own_plan_only_when_self_approval_allows_it`,
   `an_emergency_and_nothing_to_change_pass_without_an_approval`, `a_protected_right_is_held_or_run_by_the_nodes_or_open`,
   `a_kept_plans_files_are_shown_to_who_may_see_code_only`, `an_applys_files_are_read_by_who_may_see_code_only`, `approve_is_a_database_right_that_reads_no_rows`; `tools/project_check.py`
   (section "approval").
597. **A stage of a release path takes only what the stage before passed: these files, with their tests, as the newest finished record
   of them there says (`apply::released`, `apply::files_hash`, `applies::Record`, ADR-136).** An apply of a stage that is on
   `[project] release` (and not an emergency) is refused unless the stage before has, on this server, an `ok` record of the same
   files (their hash), with `tested` set, bound to that stage. The check runs on `plan` and `apply` before `guard` and `gate`, so a
   plan of a change that hasn't passed is never kept. A plan's id does not cover the path; the record keeps the files, `tested`,
   `passed` and the path it ran with. Judged by the unit tests of `apply::files_hash` and `envs::release_path`, and by
   `tools/project_check.py`'s release-path checks, which fail without the check.
640. **In a branch, its maker reads through SQL no row of the base that they may not read in the base** (`branch::door`,
   `branch/withheld.rs`, `make`, `refresh_body`, ADR-162): a table they don't read whole there (every column, every row) comes with no
   rows, and none is in the branch's catalog, log or files. It goes by a list of what may come, stamped where the statement comes in: a
   missing list, a table made since it and a hidden table whose owner isn't known are withheld. A hidden table goes as its owner
   (`Rows::owner_of`), and the log is folded, never copied, unless the maker reads everything. The base's pin keeps the maker, whose
   rights a REFRESH asks again there; a base on another server goes by the user its pin is asked with. `cargo test --lib withheld`;
   `environments_check.py` (`withheld_check`, and `--across`: "a base on another server goes by the rights of the user…").
641. **What reaches outside waits in a clone until the branch binds it: a connection, an attached lake, an outside catalog or a function's address
   copied from its base is refused (55000) while it waits, and only a bind here clears the mark** (`branch::copied`, `branch::waits`, `ADR-162`).
   `make` marks each base copy of `cn/`, `a/`, `o/` and `f/` (not an attachment at a moment, not an agent's branch, not an attachment over a
   connection, which waits with it); the openings refuse by the one helper's words; CREATE OR REPLACE and ALTER CONNECTION, a plain ATTACH over the
   entry, POST `/functions/{name}` and an apply's own statement clear it. `apply.rs` skips an attachment only when it is present and not waiting.
   Judged by `tools/environments_check.py`'s `waiting_check`: each of the four is refused with its words in a branch, works in its base, and works
   once bound; a stand-in server counts no request from the branch before binding.
642. **An apply of a project with `[project] schemas` changes nothing outside them, at any door** (`protect::Fence`, `protect::outside`, ADR-163).
   The fence is in the apply's `Scope`, so it goes where the scope goes: a procedure, a script, a test, a Python procedure's token. Every
   statement is asked at `protect::door`, by names resolved as its own path resolves them, in matches with no `_` arm; a row door in
   `rights::may_in`; a sequence as it moves (`seq::may_move`), on a leader for a follower too (`change::Asked::fence`); any other HTTP route
   that changes something is refused whole. A fenced caller starts no other apply, test or approval. What isn't known is refused.
   `cargo test --lib a_fence_holds_every_statement`, `the_door_asks_the_fence_of_who_sends`,
   `a_fence_stays_on_its_scope_and_holds_at_the_row_doors`; `tools/project_check.py` (`fence_check`).
643. **A task keeps the fence it was made with, whoever asks for a run** (`runs::Task::fence`, ADR-163). `protect::door` sets it from its
   maker's scope over whatever the request says; `run_tick` and `values` hold each run to it, its Python's token too (`Who::lend`); a plan
   makes a task again whose fence isn't what the project gives now. A node from before `format::FENCED` never opens such a lake.
   `cargo test --lib a_tasks_fence_is_kept_and_signed`; `tools/project_check.py` (`fence_check`).
679. **Nothing in a copy of a database reads from outside until somebody resumes it there** (ADR-200). A clone, a clone of some schemas, a restored
   backup and a feed made in a branch hold their feeds suspended, as their tasks, and say so; a suspended feed reads and commits nothing. Its place
   in the topic goes with its rows, never without them: a view that comes withheld or with no rows leaves its offsets behind, and a branch's
   REFRESH brings both or refuses. A feed that goes on from another place than its rows' reads records twice or misses some.
   `cargo test --lib a_feed_suspended_keeps_its_place_and_a_clones_waits`; `harness.py server`: "a clone's feed waits, suspended, with its rows".
686. **A REFRESH of a protected database changes no definition: whoever may apply to it refreshes it, and a table whose definition
   differs here is refused by name before a row moves; a branch keeps its own publishing through a REFRESH** (`branch::redefined`,
   `protect::refresh`, `branch::refresh_as`, ADR-215). A REFRESH by a user with APPLY names only the database it runs on, and only a
   protected one. `cargo test --lib redefined_is_a_definition_that_differs`; `tools/environments_check.py --refresh`: "a column and an
   enum label refused by name, and no row moved".
