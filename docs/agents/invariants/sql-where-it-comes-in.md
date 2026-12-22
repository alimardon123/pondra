# SQL where it comes in

The invariants to read before changing what is rewritten before planning: macros, statements split, DuckDB's and Spark's spellings, the search path, variables, scripts (`routines.rs`, `friendly.rs`, `sparksql/`, `path.rs`, `vars.rs`, `script.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

82. **A macro is expanded where SQL comes in, before anything plans it** (`routines::expand`: every
   door, a materialized view's SQL when made, stored views as read — `query::stored_views`), and
   a spread query's coordinator sends the expanded statement. After that it is plain SQL. A
   follower waits to see a macro it made before answering (`ddl::settle`). `harness.py procedures`:
   "a macro made on a follower is used there at once", "spread over three nodes == one node".
86. **Statements split outside strings, `$tag$` bodies and comments, in one place**
   (`routines::statements`: `POST /sql`, the shell, the Postgres port, procedure bodies): the
   Postgres port split at every `;`. `harness.py procedures`' setup fails without the `$$` rule.
92. **`FROM t` is `SELECT * FROM t` wherever SQL comes in** (`routines::expand`, `select_star`,
   `FROM_FIRST`): DataFusion plans a FROM-first select as no columns. `harness.py schemas` and
   `smoke.py` fail without it.
175. **An answer's columns are named apart** (`routines::output_names`): a query DataFusion would
   refuse for two columns of one name (`SELECT ts::date, *`, `SELECT id, *`) runs, a cast named as
   its column or, beside another of that name, as written, a column named twice `id_1`, and a
   scalar subquery named as another item (DataFusion names it by its column: two of `count(*)`) or
   an expression written twice (or but for a cast, which DataFusion's names leave out), as written,
   or with `_1` when DataFusion names the first as written too (`NULL`, `count(*)`: no literal or
   cast in it; `harness.py minmax`'s INSERT of two NULLs failed without it);
   a query that needs no name given is sent as written. Calls that differ only by a cast
   (`sum(id), sum(id::DOUBLE)`, which an aggregate refused as two of `sum(t.id)`) are told apart
   (`routines::casts_apart`): each later form's arguments that cast a column go in `coalesce(…)`,
   once, twice, …, alike in the SELECT, HAVING, QUALIFY and ORDER BY, and the planner takes the
   coalesce out again. `harness.py names`.
196. **Spark SQL is turned into Pondra's where SQL comes in, and nowhere else** (`sparksql::inline`,
   from `routines::expand` and `routines::bind`): `spark_sql('…')` in a FROM becomes a subquery in
   Pondra's SQL (Spark's grammar read by `SparkSqlDialect`; `"text"`, `DIV`, `<=>`, `!`, `RLIKE`,
   `LATERAL VIEW`, `explode`, and the names both have as `spark_<name>`), so a frame built on it,
   a view of it, a spread query or a macro sees plain SQL; it takes a query only. A query that is
   `SELECT * FROM spark_sql('…')` alone becomes that query itself, so its sort holds (DataFusion
   drops a subquery's, and Spark sorts by columns it leaves out); a frame's later steps sort again
   only by columns it kept. PySpark's `spark.sql` sends its queries this way, its writes as
   Pondra's SQL. `harness.py sparksql` (its "by a column it leaves out" fails without the first).
198. **A variable's value is bound, never pasted, and lives where its statements do** (`vars.rs`,
   ADR-037): `DECLARE $day DATE = …` and `$day = …` (DuckDB's `SET VARIABLE`, `RESET VARIABLE`,
   `getvariable` the same) work their value out once, as the caller, cast to the declared type,
   and every `$day` after is a literal in the syntax tree (`routines::bind`). A session holds its
   variables (`temp::Session.variables`); a procedure and a file run hold their own (`vars::own`),
   lent to their Python's connection (`auth::lend`); with no session a `DECLARE` is refused, never
   kept where nothing reads it. A run's given values replace its `DECLARE PARAMETER`s' defaults,
   cast to their types; a value given for a plain `DECLARE` (the script's own) is refused, and a
   file run refuses a name that isn't one of its parameters (`workspace::parameters`: a `.py`
   file's `# %% tags=["parameters"]` cell, a notebook's tagged cell; ADR-044). `pondra.variables` and `pondra.parameters('file')` are never remembered answers
   and run on their node. `harness.py variables`. In the console every tab is a session of its own
   (`core::sessionOf`): a SQL file's variables, a notebook's Python, never another tab's.
219. **A script's block is one statement on every door** (`script::joined`, `routines::statements`,
   the console's `sqlfile.js` `statements`): a block word opens one only where a statement starts,
   every `CASE` and `END` counts, `BEGIN;` and `BEGIN TRANSACTION|WORK|ISOLATION|READ` are
   transactions, and `if(` and `repeat(` are functions. A script's statements write once per job:
   each one's part is its place and its loop's pass (`{job}:{path}`). A block's `DECLARE`s, a
   loop's row and a handler's `$error` end with them (`vars::local`, `Runner::unwind`); a lone
   `DECLARE` with no session is still refused. A `PARALLEL` pass and an `ASYNC` statement run in
   the script's own task (never spawned: the caller, session and notices hold), each with a copy of
   the variables (`vars::snapshot`). The `ASYNC` statements' state is shared with every step run
   beside them (`Runner::beside`, `Started`), so an `AWAIT` in a block sees them. Their statements
   keep their places in the job, and a script's end waits for what it started. A script that is
   one block has that block's top as its top (`DECLARE PARAMETER`; `script::inside` for a file's
   parameters). `harness.py scripts`.
221. **An INSERT's own `VALUES` go through the log as `VALUES`** (`routines::values_apart` leaves
   them, and `write::rows` sets apart a subquery's rows), so a subquery in a row never turns a
   one-row INSERT into a Parquet file. `harness.py scripts`, `files`.
225. **DuckDB's spellings are rewritten in one place, and a text with none goes on as it was**
   (`friendly.rs`, from `routines::expand`, ahead of every door, a view as it is read and a
   materialized view when made): what the parser can't read is turned in the text first (`text`:
   `PIVOT t ON …`, comprehensions, `LAMBDA x:`, DuckDB's `ASOF … ON`, `USING SAMPLE`); the rest
   in the tree after the macros (`rewrite`), and a statement it changed nothing in is sent as it
   came (`as_written`). What needs the data (a `PIVOT`'s values, a `FROM`'s columns for `COLUMNS`,
   `RENAME`, an alias in a `WHERE`, `ORDER BY ALL` over `*`, `SUMMARIZE`) is asked with a query of
   its own, as the caller, under the `WITH`s around it: one pass asks, the next takes the answers
   in the same order, so every node of a spread query gets the same text. A lambda stays `x -> …`
   in the text (the generic dialect reads it as JSON's arrow) and becomes one where a query is
   planned (`engine::sql`, at every planning site). A probe made inside a CTE is planned over the
   CTEs before it only, and a recursive one's first term as itself (`Friendly::over`): with its own
   definition in it, the probe asked itself again until the stack overflowed and the node died (a
   plain `WITH RECURSIVE`, found by the 0.33.0 gates); asks inside asks stop 8 deep (`ASKING`).
   `harness.py friendly`: 34 forms == DuckDB's answers (`WITH RECURSIVE` and CTEs among them),
   spread == one node, over Postgres, in a view and a materialized view.
275. **A session's search path is written into its statements where SQL comes in, and nowhere else**
   (`path.rs`: `path::door`, from `routines::expand` and `prepare` and the Postgres port's `run` and
   `describe`): `USE s | db | db.s`, `SET search_path` and `SET SCHEMA` set it, a session's alone
   (Flight SQL, MCP and `pondra sql` refuse it by name). A one-part name becomes the full name of
   the first place on the path that has it (the first place for a new one), and `current_database()`
   and `current_schema()` their values outside a view's body (invariant 286), so the result cache, a spread query, the leader's writes, a
   task's body, a view's stored SQL and history see full names and need no session. Stored SQL is
   read with `routines::expand_stored`, without the reader's path: a view made under `USE crm`
   reads crm whoever reads it, one made in public reads public under `USE crm`. CTEs (past their own
   query, which reads the table of the name, as in Postgres; a recursive one throughout), temporary
   tables, tables sent along, files (`'x.csv'`), Postgres's catalog, and routines and types nothing
   on the path has stay as written; with no path the text is untouched. `harness.py use`: "the
   result cache isn't fooled…", "a view keeps its names…".
286. **A view's `current_schema()` is its reader's** (`path.rs`): `door` leaves `current_schema()`,
   `current_database()` and `current_catalog()` in a `CREATE VIEW`'s or `ALTER VIEW … AS`'s query (not a
   materialized or temporary view's: `Walk.view`), and `routines::expand_stored` puts in the reader's
   session's values (`path::currents`; this lake's public with none), as Postgres reads a view. A macro's
   or a SQL function's body keeps them too, and `routines::expand` writes in its caller's once it is
   expanded (`currents` leaves a stored body's alone). A follower's change that reads such a view sends
   its rows as the session reads them (`path::session_view` in `change::for_leader`). A query
   read under a path of the session's own that reads such a view (`path::reads_current`, over the
   views' stored text) runs on its node (`App::here_only`: the other nodes read it with no session)
   and is never a remembered answer (`server::query`). The Postgres port no longer puts them in itself
   (`pg_dialect`). `spark_sql('…')`'s text is Pondra's SQL before the path is written in
   (`sparksql::inline` in `door`), and `SHOW COLUMNS FROM t` is placed. `harness.py use`: "a view's
   current_schema() and current_database() are its reader's…", "a view made over Postgres keeps its
   current_schema()…", "…a view's current_schema() asked to spread is crm's on every row", "…spark_sql('…')'s
   text reads crm.t… SHOW COLUMNS…", "under USE crm on a follower, an UPDATE and a MERGE reading a view's
   current_schema() write crm…", "a macro with no parameters is made under USE crm…".
428. **DuckDB's `INSTALL` and `LOAD` answer a notice for the extensions Pondra has built in, and are refused by name
   (0A000) for any other, never answered as done** (`extension::statement`, ADR-075): `[FORCE] INSTALL x [FROM r]
   [VERSION v]` and `LOAD x`, read from tokens, so `LOAD DATA …` stays another statement; a node's doors answer them
   through `settings::is` (the command tag and the notice), a page and `pondra sql` through `extension::row` (one row).
   A name goes in `BUILT_IN` only when a DuckDB script that loads it and uses it runs here. `harness.py friendly`
   (HTTP, scripts, the Postgres port); `cargo test --lib extension:: page::`.
462. **A statement's text is parsed once for the front's looks** (`parsed::generic`): `write::parse` (what kind of
   statement it is), `front::expand` (what to expand) and `expander::named_apart` (its answer's names) each read the text
   as sqlparser's generic dialect does; they share one parse. The last 4 texts of up to 64 KB are kept with what they
   parsed to (a longer one, a bulk INSERT's rows, is parsed each time), and each look takes its own copy to change. A
   look at a statement's strings makes no error to drop: `pg_casts::uuid_spelled` and `pg_json_make::jsonb_text_if`
   answer `Option` (each refusal took a backtrace under `RUST_BACKTRACE`). Every parse is settled (`balanced.rs`): a long
   chain of ORs or UNIONs is held as a balanced tree, and a tree too deep to walk is refused (54001), since a walk of
   it overflows the stack and ends the process. So a text goes to a parser through `parsed.rs`, or `engine::statement_of`
   where DataFusion's own statement is wanted, never `sql_to_statement` or a `Parser` alone. `cargo test --lib parsed::`,
   `cargo test -p pondra-base balanced::`, tests/forms/long_statements.slt
470. **Another database's call written as Pondra's keeps its place inside an operator** (`friendly::expression`,
   `expander::grouped`). A call written as an expression (DATEADD as `(d) + n * INTERVAL '1 day'`,
   TIMESTAMP_TRUNC(ts, WEEK)) is put in parentheses where it isn't one term: sqlparser
   writes an operator back as `left op right`, so `8 / SAFE_DIVIDE(a, b)` was `8 / a / b` (11-03 audit H4).
   SAFE_DIVIDE is a function of its own since (`dialect_fns::register`), typed by its arguments: two integers give a
   DOUBLE, a NUMERIC stays a NUMERIC (L8: text made it a DOUBLE; `cargo test --lib dialect_fns::`). A
   streaming task's or a materialized view's run reads its source in SQL's column order (`query::over`), as its query
   was planned at create: a task made after `ALTER COLUMN b FIRST` wrote each value into the other column (H5); what
   read the table before a move reads it by name since (`ddl::keep_readers`). `cargo test --lib
   friendly::tests::a_call_written`; `harness.py friendly`, `movereaders`
495. **A tree printed back to SQL reads back as the same tree** (`text::print`): what writes a parsed statement, an
   expression or a relation back as text for a later parse (a statement sent to the leader, a relation's key, a rewrite)
   prints it through `text::print`, never through sqlparser's `Display` alone, which writes a string's value as it holds
   it (`'O''Neil'` as `'O'Neil'`: 12-15, 12-18 and 12-19 audit Highs). One rule per string kind (`own`): a kind that
   sqlparser's generic dialect reads back as itself is kept, with its quotes doubled; any other is written as a plain
   `'…'`; a quoted relation part keeps its quote. The print reads back in the generic dialect only. A session may plan in
   another dialect, which can read a printed value otherwise and then read what follows it as SQL (12-20 audit H1): a
   `\` where it reads backslash escapes (MySQL, BigQuery, Snowflake, ClickHouse, Redshift), a leading `'` where `'''`
   opens a string (BigQuery). So such a value is refused (0A000) wherever a value is written into a text
   (`routines::into_text`: `bind_as`, `written_in`, the Postgres door's `pg::bound` too; bound typed in the plan it is safe), and no caller reads the refusal as a bind that failed (`routines::refused`). Pondra's printed text
   is planned in the generic dialect whatever the session's for a write's queries, an INSERT's rows and VACUUM's probe
   (`query::for_printed`), and a row write the session's dialect (its own, or the node's) reads as another statement than Pondra's reader is
   refused (0A000, `set::written_as_read`: MySQL's `"a"`, its `'a\\b'`), so a write's condition picks the rows a query's
   does; a placeholder is one in every dialect (`set::read_in`: MySQL and Hive read `$1` as a name). Rollups print nothing for such a session, and `row_filter` and `once.rs` plan in their own dialect. Other
   planners of a text Pondra writes plan it in the session's dialect still (`Host::ask`, `measure_query`, `connect`,
   `objects`, `learned`, `diff`'s column names: 12-21 audit L2). Quoted names go the same way (`own_ident`): in expressions, select and table aliases, CTE
   names, and a CTE or a name printed alone (`print_cte`, `print_name`); `print`'s doc lists the names it doesn't
   reach. `cargo test --lib text::`, `change::tests::a_relation_key_reads_back_as_the_relation`, `node::tests::a_bound_backslash_stays_in_its_string_whatever_the_sessions_dialect`, `node::tests::a_write_its_sessions_dialect_reads_otherwise_is_refused`, `set::tests::a_write_s_placeholders_are_placeholders_in_every_dialect`, `pg::tests::a_binds_value_the_sessions_dialect_reads_otherwise_is_refused`. `tools/prints_check.py` counts the direct prints left (`--baseline` in CI; a new one fails there).
536. **A session is in one database, and only a `USE` leaves it**, as Postgres's is in the one it connected to: a schema alone in
   `search_path`, or a path of nothing, is that database's, however it is set (`SET`, `SET LOCAL`, `SET SCHEMA`, `set_config`, a
   startup's `options`). The database is kept beside the settings (`set::DATABASE`), so what undoes a `SET` (a ROLLBACK, RESET,
   DISCARD ALL) undoes a `USE`, back to the database the session began in: this lake, the attached one its client named, or its
   branch (`path::home`). A name of two parts that the database hasn't the schema of is refused there, never this lake's, unless
   the path names that schema of this lake (`lake.crm`); what a path of two databases finds here is said in full (`Path::prefix`), so
   a text placed twice is as placed once (`path::tests::a_text_placed_twice_is_as_placed_once`).
   Kept as `dev.public` in the path, the database was lost at the first `SET search_path`, which every pg_dump file begins with, and the
   file's tables were made here. `path::tests::a_paths_schemas_are_the_sessions_databases`,
   `node::tests::a_session_stays_in_the_database_it_connected_to`; `harness.py use`: "a dump restored with dbname=other…".
