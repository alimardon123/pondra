# src/: the engine (crate `pondra`)

```
src/      one file per concern (see the table in README.md); `lib.rs` lists
          the modules: the ones every build has (`finish`, `fsum`, `avg`, `casts`, `intervals`, `xlsx`, …: no lake, so a
          browser build shares them) and the rest under feature `lake` (what answers a statement) or `doors`
          (what listens and runs a node; `server` is both, on by default);
          `cli.rs` is the command line (its subcommands and what each starts) and `main.rs` sets the
          allocator and calls it (ADR-061); `node.rs` is a node's lake half (`stop`, `say`, the host's state) and
          `node/run.rs` a node started and stopped as an object,
          `lake_state.rs` (a lake's state, which goes with it: no node's state is a static) and `env.rs` every
          setting, from one table (ADR-061 step 2); `library.rs` a node in a host's process (its
          supervisor, restarts in place, requests to its router; ADR-061); round 25 added
          live.rs (live queries) and temp.rs (a session's temporary tables and views); round 31 vars.rs
          (SQL variables and a file's declared parameters, ADR-037, ADR-044) and script.rs (a script's
          blocks, branches, loops and handlers, ADR-045); round 26
          pg_catalog.rs (Postgres's catalog, for dbt and BI tools), dbserver.rs (`pondra serve
          --lakes`: a folder of lakes as databases), defaults.rs (NOT NULL and DEFAULT), ext.rs
          (files read by name: `read_*`, `CREATE EXTERNAL TABLE`) and console.rs + console/ (the
          console at /, ADR-032, ADR-034: index.html, console.css, and its modules — core.js the
          API, state and node; editor.js; grid.js; notebook.js; files.js the Workspace and the
          file tabs; console.js the shell and `window.pondra`; loaded when first used: more.js
          (Runs, Variables, Settings, search, choosing Python), data.js (data files), chart.js,
          plan.js, details.js and more.css, sqlfile.js (a SQL file), rename.js (renaming a file),
          tabs.js (the tabs' and the panes' menus), live.js (live queries), share.js (sharing a
          table with another company)), xlsx.rs (a download as an Excel workbook); round 32 fresh.rs (a view's plan kept from one write to
          the next); round 33 format.rs (the lake's format, ADR-039), drain.rs (stopping without
          dropping work), service.rs (`pondra server`: systemd, launchd, a Windows service;
          ADR-041), past.rs (a table's past: `AT (…)`, `RESTORE`, ADR-043; a view's, a subquery's and a CTE's, their tables' at one moment: invariant 482), attach_at.rs (a database as it was at a moment, `ATTACH shop AS nov1 AT (…)`: invariant 483), past_names.rs (its syntax, in every build) and history.rs (every
          statement a row of `pondra.history`, slow ones with plans and traces, ADR-048; requests.rs its bucket requests,
          invariant 484); round 34
          friendly.rs (DuckDB's spellings, rewritten where SQL comes in: invariant 225), objects.rs
          (one registry of every kind of object: ADR-049, invariant 227), scopes.rs (the walk of a statement's scopes, a query at a time: `Scopes`, by which using.rs reads joins by names), find.rs (`pondra.parts` and
          `pondra.find`: every part of every object, and one search of objects, parts and concepts;
          ADR-065, invariant 345), measures.rs (measures in views: `sum(x) AS MEASURE m`, `MEASURE(m)` at
          the query's own grain; ADR-065 §3, invariants 346–347) and facts.rs (a view's PRIMARY KEY, UNIQUE
          and FOREIGN KEY, NOT ENFORCED; ADR-065 §2, invariant 348), backup.rs (`BACKUP DATABASE`,
          `RESTORE DATABASE`: a backup is a lake;
          ADR-070, invariants 290, 291), seq.rs (sequences and
          identity columns: invariant 234), index.rs (indexes kept as objects: invariant 235),
          constraints.rs (UNIQUE checked on the leader, other keys kept as facts: invariant 236), literals.rs
          (an INSERT's literal rows without a session or a plan: invariant 401), casts.rs (a cast to an integer
          rounds: invariant 293), sso.rs (a company's identity provider signs people in at every door, ADR-074:
          invariants 409, 410, 412), sso_flow.rs (the browser's and `pondra login`'s way in through it: invariant 411),
          types.rs (enum types: invariant 242), and shares.rs, sharing.rs and vend.rs (sharing with other companies, ADR-046: invariants
          237–239); learned.rs (what a run learned about its filters, ADR-050: invariant 244);
          environments (ADR-047): branch.rs (`CREATE DATABASE dev CLONE prod`, REFRESH: invariant
          245), apply.rs (plan, apply, test and export: a project made true in a database;
          `pondra.applies`: invariants 246–250, 279), project.rs (the command line's project commands:
          branch, switch, apply; a project's `objects/` (sequences, indexes and enum types too), `migrations/`,
          `seeds/` and `tests/`), ci.rs
          (`pondra ci init`), path.rs (`USE` and a session's search path: invariant 275), protect.rs
          (a protected database: invariant 266), sync.rs (`pondra workspace pull | push`), git.rs (Git
          folders: a workspace folder paired with a GitHub branch, ADR-060 §8: invariant 282) and status.rs
          (`pondra status` and `pondra capture`: ADR-060 §7, invariant 280); views kept current (ADR-055,
          ADR-056, ADR-059):
          finish.rs (a grouped view's last step, applied as it is read: invariant 252) and rerun.rs (a
          view that runs its query again, by key or whole: invariant 253); held.rs (what a window holds
          counts in the query memory: invariant 414);
          slides.rs (an aggregate that can't take a row back, over a frame whose first row moves; sums of DOUBLEs over one);
          pairs.rs (corr, covar_samp, regr_slope and kin, over one too);
          modes.rs (the most frequent value: each value counted once for its group);
          own_order.rs (a list that sorts its own rows, beside one that has them in order);
          keys_below.rs (a join's keys cut the rows an aggregate under it groups: invariant 437);
          nested_rows.rs (a nested loop join reads the side it holds once, into memory or to disk);
          keys_once.rs (the side of a semi join that only says which keys are there hands each on about once: invariant 594);
          best_pages.rs (a top N over files runs first over the best pages of the best file: invariant 610);
          left_out.rs (a join that leaves rows out by key, done by the scan: invariant 612); newest.rs (a keyed table as one scan: 613); combined.rs (a kept GROUP BY's answers as one scan: 614); by_days.rs (`ts::DATE = …` asked of `ts`);
          word_lists.rs (a scan of files reads only the rows whose word lists may hold what its filter asks: ADR-138);
          reuse.rs (a subplan that appears more than once alike runs once: invariant 477);
          eager.rs (a grouping by a dimension's text columns groups the big table by its keys first: invariant 478);
          another_value.rs (whether a key has another value, from its least and greatest: invariant 631);
          pivoted.rs (a pivot of CASEs sums its rows once, by what the conditions read, then turns them: invariant 632);
          undrop.rs (a dropped definition kept, and UNDROP for each kind: invariant 479);
          few_groups.rs (a partial aggregate's few groups found with a table of its own: invariant 481);
          places.rs (before that table, a row's group by where its keys, whole numbers or short texts near each other, lie: invariant 636);
          first_rows.rs (each group's first row held before the sort that a `row_number() … = 1` reads, and best_rows.rs its best
          few, that a `… <= 3` or a `rank()`'s does: invariant 571);
          first_values.rs (`first_value` and `last_value` of each group by keys packed into one number, which `arg_max` is: invariant 581);
          packed_sort.rs (a sort whose keys are packed into one number a row: invariant 573);
          collations.rs (COLLATE: taken where it names the order text has, else a notice or a refusal by name);
           range_join.rs (a join by a comparison, whose rows are looked up and not compared one by one);
          headings.rs (an answer's columns with no name, and those of a table made of a query, are headed as they were written);
          brackets.rs (`(id)::text`: the brackets round a name taken off, before a pass looks for a column);
          dotted_keys.rs (`payload.userId`, a key of a JSON column or a STRUCT's field read by a dot: put in quotes as it is written, and what it is named by);
          folded.rs (a name written without quotes is read in lower case, before a pass compares it: `text::folded`);
          by_name.rs (INSERT … BY NAME: its query's columns listed, wherever the statement stands);
          explain_writes.rs (EXPLAIN of a write: the query whose rows it takes in its place);
          whole_table.rs (`TABLE t`, wherever a query may stand: `SELECT * FROM t`, written before a parse);
          star_names.rs (an item named as a column a `*` beside it gives: named apart once the planner refuses it);
          twins.rs (`orders` and `staging.orders` in one statement with no alias: each is given its own before a column's table is looked for);
          beside_rows.rs (an item beside an `unnest` that is named as a column: the query is said in two);
          windows_by_batch.rs (row_number, ranks, lag, lead, first_value and aggregates over frames of sorted rows, answered a batch at a time: invariant 574);
          windows_whole.rs (window functions that read whole groups, MATCH_RECOGNIZE's and ntile, answered many groups at a time);
          window_frames.rs (where each row's frame starts and ends, and the aggregate over it);
          decimal_text.rs (a column of DECIMALs written as text in one buffer);
          moment_text.rs (a column of dates, timestamps or times written as text in one buffer, for every door);
          sets_once.rs (a ROLLUP's rows looked up once, by all its keys, and each set among a finer one's groups: invariant 579);
          moment_format.rs (strftime's codes and to_char's templates read once: a column written and texts read a digit at a time);
          or_ranges.rs (an OR of ranges of one column that meet as one range: invariant 438);
          in_turn.rs (a filter's conditions in turn, each on the rows the ones before it kept: invariant 480);
          zeros_in.rs (a float IN list's zero, a CASE's and NULLIF's, answer as `=` does: invariant 448); round 35 served.rs (a lake's store over HTTP:
          pondra://host:port, ADR-072 §8, invariant 299); replace.rs (CREATE OR REPLACE TABLE: a staged table filled, then put
          in the old one's place in one commit: invariant 425); round 36 statement.rs (one statement's
          path behind every door: a door reads its wire into a request and writes the answer back in
          its own encoding, designs/statement-run.md); parsed.rs (one parse of a statement's text for the front's
          looks: invariant 462)
src/sim/  (redesign step 3) a whole cluster in one test, on paused time, its faults thrown from a seed
          (`PONDRA_SIM_SEEDS`; `PONDRA_SIM_SEED` replays one; nightly 200 seeds, sim.yml). A new cluster test is
          written in the sim first, and gets a harness copy only when it needs sockets or a real bucket: what
          stays in the harness, and why, is listed in `src/sim/mod.rs`.
```

## Rules here

- A new module is one line in `lib.rs` and has a floor in `tools/layers.txt`; nest it under a gated module rather than
  raise a baseline (layers.py, scope_check.py, scans_check.py, each `--baseline`). A door reaches rights through the
  `Scope` or `Principal` it holds, never a `crate::rights::` function (layers.py).
- An engine module's test that opens an app (`crate::node::start_app`) is an upward edge too: such a test goes in
  `node.rs`'s tests, which have `lake_app()` (layers.py counts `#[cfg(test)]` code).
- A new `static` is a type per_node_check.py knows as unchanging (its PLAIN set), or the state goes in a `LakeState` or
  `NodeState` (per_node_check.py). Every setting is read through `env.rs`'s table (per_node_check.py).
- A new field on `txn::Commit`, its parts or `adopt::Pointer` has `skip_serializing_if`: older nodes read them (the
  upgrade job's rolling sections, judgment).
- Hash with `crate::crypto`: `sha2` is a dev-dependency, so a green unit suite doesn't prove the program builds; build
  the release binary too (judgment).
- A name rewritten or refused as another database's must not be one Spark has (`to_number`, `to_varchar(x, fmt)`):
  `tools/spark_golden/check.py` and `check_sql.py`, with `PYTHONPATH=python`.
- Big async functions are boxed at their definition (a `BoxFuture` wrapper and a `_body`), and a rule's walk over a
  tree uses optimize's shared walks, not a closure of its own: every codegen unit gets a copy of an async body
  (judgment; the release build's time and the page's size). Work is started through `spawns.rs`, which boxes it, and a
  nodes' route reads its body as `peers::Wire`, not axum's `Json`: tokio's and serde's code comes once a type (judgment).

## Tests

- Run the unit test binary from the checkout's root: a test runs `tools/random_sql.py` by a relative path.
- A local release build is incremental, so its stack frames are bigger than CI's: run the whole suite with
  `RUST_MIN_STACK=268435456 PONDRA_SIM_SEEDS=8`, as `sim.yml` does.
- The sim (`src/sim/`): `PONDRA_SIM_SEED` runs one seed alone, `PONDRA_SIM_SEEDS` and `PONDRA_SIM_FROM` a run of
  them; CI runs 8 a pull request and up to 2,000 a night (`sim.yml`, `tools/sim_seeds.py`: a failure keeps its seed and
  output). A seed that fails on CI may not fail alone: read its output before changing code. A scenario that starts
  clusters anew for each of many ways deals them over the seeds (`dealt`): its time is every pull request's.

## Invariants, by topic

- `docs/agents/invariants/queries-and-spmd.md` (50): planning and running a query on every node, slices, shuffles and buckets, key ranges, hot columns, answers and the result cache (`spmd.rs`, `spmd/`, `query.rs`, `hot.rs`, `answer.rs`, `guard.rs`, `serve.rs`, `skew.rs`)
- `docs/agents/invariants/sql-where-it-comes-in.md` (15): what is rewritten before planning: macros, statements split, DuckDB's and Spark's spellings, the search path, variables, scripts (`routines.rs`, `friendly.rs`, `sparksql/`, `path.rs`, `vars.rs`, `script.rs`)
- `docs/agents/invariants/sql-and-optimizer.md` (33): optimizer rules, joins, as-of joins, row patterns, numbers and their rounding, what runs learned (`optimize.rs`, `learned.rs`, `asof.rs`, `fsum.rs`, `literals.rs`, `matcher/`, `in_turn.rs`)
- `docs/agents/invariants/views.md` (28): views, windows and watermarks, stream joins, flows, feeds, views run again by key or whole, measures and facts (`views.rs`, `rerun.rs`, `fresh.rs`, `finish.rs`, `measures.rs`, `facts.rs`, `feeds.rs`)
- `docs/agents/invariants/writes-and-ddl.md` (38): writes, changes, DDL, the registry of kinds, sequences, indexes, constraints, COPY (`write.rs`, `ddl.rs`, `change.rs`, `objects.rs`, `seq.rs`, `index.rs`, `constraints.rs`, `copy.rs`, `defaults.rs`)
- `docs/agents/invariants/sessions-and-transactions.md` (11): a session's settings and temporary tables, transactions, row locks and advisory locks (`txn.rs`, `locks.rs`, `advisory.rs`, `set.rs`, `temp.rs`)
- `docs/agents/invariants/types-and-values.md` (7): enum, VARCHAR(n), uuid and JSON columns, casts, a value its column can't take, a name the table lacks (`types.rs`, `casts.rs`, `pg_json*.rs`, `defaults.rs`)
- `docs/agents/invariants/other-engines-and-files.md` (28): Iceberg and Delta, files read by name, adopted files, catalogs attached from outside (`iceberg.rs`, `adopt.rs`, `ext.rs`, `catalogs.rs`, `cache.rs`)
- `docs/agents/invariants/procedures-python-and-workspace.md` (26): procedures and functions, Python workers, tasks and their runs, the workspace's files (`routines.rs`, `python.rs`, `pyfn.rs`, `runs.rs`, `workspace.rs`, `files.rs`)
- `docs/agents/invariants/doors-and-sign-in.md` (37): the HTTP, Postgres, Kafka and Flight doors, the one check at every door, users, tokens, TLS, single sign-on, error codes (`server.rs`, `auth.rs`, `users.rs`, `pg.rs`, `pg_catalog.rs`, `kafka.rs`, `tls.rs`, `sso.rs`, `codes.rs`)
- `docs/agents/invariants/databases-branches-and-apply.md` (31): clones and branches, apply and projects, protected databases, Git folders, sharing, backups (`branch.rs`, `apply.rs`, `project.rs`, `protect.rs`, `git.rs`, `shares.rs`, `sharing.rs`, `backup.rs`)
- `docs/agents/invariants/history-and-audit.md` (6): `pondra.history`, `pondra.audit`, the requests a statement made (`history.rs`, `audit.rs`, `requests.rs`)
- `docs/agents/invariants/nodes-and-the-library.md` (26): starting and stopping a node, settings, runtimes and threads, the command line, services, draining, the library in a host's process (`node.rs`, `node/`, `lifecycle.rs`, `spawns.rs`, `env.rs`, `cli.rs`, `library.rs`, `drain.rs`, `capi/`)
- `docs/agents/invariants/memory-and-spill.md` (12): the memory line, what a window, sort or median holds, spilling, giving memory back (`oom.rs`, `held.rs`, `frugal.rs`, `spill.rs`)
- `docs/agents/invariants/console-and-page.md` (9): the console's files, budget, registry and settings, what loads later (`console.rs`, `src/console/`)
