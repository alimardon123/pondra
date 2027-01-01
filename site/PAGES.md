# The site's pages

Paths are under `site/src/content/docs/`. The menu is `astro.config.mjs`: four sections, each a group of
groups, and a page's place there is its order (no `sidebar.order` in pages). A page keeps its path when its
place in the menu changes, so old links still land. `site/STYLE.md` says how a page is written; this file says
what each page **owns**. A topic is explained on its owner page only; every other page says one line and links there.

| Section | What it is for |
|---|---|
| **Start** | understand Pondra, and run it for the first time |
| **Guides** | get one job done |
| **Operate** | run it for others |
| **Reference** | look up every statement, option, method, route and setting |

## Start

### First steps

| Page | Owns | Sources |
|---|---|---|
| `start/install.mdx` | pip, npm, the one-line installers, the plain binaries, each OS, `python -m pondra`, pyarrow optional | ADR-018, ADR-024 |
| `index.mdx` | the start page: what Pondra is, where it runs, the same question in every API, and every topic's links | `site/STYLE.md` |
| `start/tour.mdx` | a ten-minute tour: a CSV file, a question, a materialized view that follows a write, the answer from Python and JavaScript | `examples/quickstart.ipynb` |
| `start/shell.mdx` | `pondra` and `pondra <lake>`: the shell, its dot commands, lakes beside it as databases, piped scripts, `pondra run file --name value` | `src/shell.rs`, ADR-024 |
| `start/console.mdx` | the console at `/`: opening it, SQL and Python cells, the lake, jobs, live answers, the first keys | `src/console/`, ADR-032, ADR-034 |
| `start/features.mdx` | **Everything Pondra does**: every feature in one line and one example that runs, grouped as the home page's areas, each linking to its owner page | the whole site; checked against the code |

### Coming from

| Page | Owns | Sources |
|---|---|---|
| `start/from-duckdb.mdx` | DuckDB's SQL here: what answers otherwise, bringing tables over, what is gained and missing | `sql/differences.mdx`, `sql/not-supported.mdx` |
| `start/from-postgres.mdx` | Postgres's drivers and SQL here: transactions, keys, copying a database in, what is missing | `reference/postgres.mdx`, `sql/differences.mdx` |
| `start/from-spark.mdx` | a PySpark job by its imports, Delta tables and `MERGE`, streaming jobs as views | `guides/pyspark.mdx`, `reference/pyspark.mdx` |
| `start/from-kafka-flink.mdx` | topics as tables, a Flink job as a view, windows, what Flink has that Pondra doesn't | `guides/kafka.mdx`, `guides/windows.mdx` |

### How it works

| Page | Owns | Sources |
|---|---|---|
| `concepts/ways-to-run.mdx` | in your process, in memory, in a web page, on a server, as a cluster: which to choose | `docs/adr-061-pondra-in-your-process.md` |
| `concepts/how-it-works.mdx` | the binary, the lake, nodes and the leader, the log, tiering, the catalog in the bucket, SPMD queries | `docs/agents/model.md` |
| `concepts/lake-format.mdx` | what's in the folder, and who can read it | `docs/lake-format.md` |
| `concepts/keyed-tables.mdx` | how a key's newest row is found and kept: files as versions, merging, totals, partitions | ADR-006, ADR-021 |
| `concepts/freshness-and-guarantees.mdx` | exactly-once, acks (durable, replicated), what each reader sees when | ADR-009 |
| `concepts/failures.mdx` | what a running lake survives, door by door | `tools/resilience_check.py` |
| `concepts/performance.mdx` | the measured numbers and how to measure them yourself | `docs/prototype-status.md` |
| `concepts/compared.mdx` | Pondra next to Spark, Flink, Fluss, DuckDB, Databricks, Snowflake | `docs/comparison-spark-flink-fluss.md` |

## Guides

### Tables

| Page | Owns | Sources |
|---|---|---|
| `guides/tables.mdx` | make a table from columns, a query, a file or another table; rename, drop and bring it back | ADR-020 |
| `guides/keys.mdx` | what a key does, adding one, looking a row up, `SEQUENCE BY`, merge columns | `concepts/keyed-tables.mdx` | how a key's newest row is found and kept: files as versions, merging, totals, partitions | `guides/rules.mdx` | `NOT NULL`, `DEFAULT`, `CHECK`, `UNIQUE`, foreign keys, enums, and `pondra.rejects` | ADR-036 |
| `guides/change-columns.mdx` | `ALTER TABLE` on columns by example, and what happens to views | `sql/alter-table.mdx` |
| `guides/layout.mdx` | `PARTITION BY` and `CLUSTER BY`: when they pay, and seeing that files are skipped | `concepts/lake-format.mdx` |
| `guides/expire.mdx` | `TTL`: set, change, remove, and what it hides | ADR-020 |
| `guides/schemas.mdx` | schemas, three-part names, several databases, `ATTACH`, the search path | ADR-028 |

### Load

| Page | Owns | Sources |
|---|---|---|
| `guides/load-data.mdx` | CSV, JSON and Parquet files into a table, the types, a row that does not fit, `COPY FROM STDIN` | ADR-009, ADR-020 |
| `guides/load-folder.mdx` | `COPY INTO`: each file of a folder once, on a schedule, `pondra.loads` | ADR-020 |
| `guides/append.mdx` | rows from a program exactly once (producer, seq), a load with a `job`, when a write is visible | ADR-009 |
| `guides/load-dataframes.mdx` | `write_table` from pandas, Polars and Arrow, and its modes | `python/pondra/client.py` |
| `guides/kafka.mdx` | the Kafka port (producers, Debezium, consumers, groups, SASL), other Kafka clusters as tables, `COPY … TO` a topic, views fed by a topic | ADR-011, ADR-026 |
| `guides/change-data-capture.mdx` | another database's changes into tables: Debezium, how each change arrives | ADR-011, ADR-036 |

### Query

| Page | Owns | Sources |
|---|---|---|
| `guides/query.mdx` | asking in SQL from each client, DuckDB's short forms in brief, parameters, the shapes of an answer, kept answers, what a query sees | ADR-015, ADR-020 |
| `guides/files-and-other-lakes.mdx` | files read where they are (`read_*`, globs, buckets), Delta and Iceberg tables and catalogs, external tables | ADR-026, ADR-028 |
| `guides/write-files.mdx` | a query's rows as files: `COPY … TO`, folders by value, buckets, an answer saved by a client | ADR-026 |
| `guides/nearest-time.mdx` | `ASOF JOIN` by example | `sql/join.mdx` |
| `guides/patterns.mdx` | `MATCH_RECOGNIZE` by example | `sql/row-patterns.mdx` |
| `guides/measures.mdx` | a number said once in a view, asked by any column, running totals, balances | ADR-065, `sql/measures.mdx` |
| `guides/slow-queries.mdx` | reading a plan, `EXPLAIN ANALYZE`, files read, joins, memory, a slow query that already ran | `sql/explain.mdx` |

### Change

| Page | Owns | Sources |
|---|---|---|
| `guides/change-rows.mdx` | `UPDATE`, `DELETE`, `ON CONFLICT` and `MERGE` by example, a change sent once (`job`), system columns, what follows a change | ADR-020, ADR-036 |
| `guides/transactions.mdx` | several tables changed together, savepoints, locks, a retry, checking a table before a swap | ADR-036 |
| `guides/follow-changes.mdx` | the change feed: `changes()`, `/watch`, `db.watch`, going on where you stopped | ADR-020 |
| `guides/past.mdx` | `AT (…)`, `RESTORE`, `UNDROP`, `CLONE`, how long the past is kept | ADR-043 |
| `guides/history.mdx` | history views: the newest row per key, `scd = 2`, a feed of changes, as it was at a time | ADR-036 |
| `guides/history-from-sources.mdx` | one history of a thing whose values come from several systems | ADR-036 |

### Views

| Page | Owns | Sources |
|---|---|---|
| `guides/views.mdx` | make a materialized view, write and read it, when it may lag, schedule, change and remove | ADR-020 |
| `guides/live-queries.mdx` | a query's answer, sent again as the data changes: `db.live`, `/live` | ADR-020 |
| `concepts/views.mdx` | how a view is kept: from each change, by key, run whole; when it moves; what it can't follow; queries that read a view | ADR-020, ADR-055, ADR-056, ADR-059 |
| `guides/windows.mdx` | windows and sessions: `EMIT FINAL`, lateness, the watermark, late rows, quiet streams, sliding windows, sessions | ADR-016, ADR-017, ADR-052 |
| `guides/stream-joins.mdx` | `join = 'streams'`: two tables' rows paired as they arrive | ADR-017, ADR-020 |
| `guides/flows.mdx` | views of views in one commit, rollups, expectations, `DETACH`, `pondra.flows` | ADR-036 |

### Code

| Page | Owns | Sources |
|---|---|---|
| `guides/sql-and-python.mdx` | SQL and Python together, both ways: `db.sql` naming frames and pandas data, `write_table`, `%%sql` and a cell named into Python | ADR-022, ADR-023, ADR-025 |
| `guides/dataframes.mdx` | `pondra.frame` with Polars' names: building, joining, windows, writing, views | `docs/dataframe-api.md`, `python/pondra/frame.py` |
| `guides/pyspark.mdx` | `pondra.spark`: the session, DataFrames, `functions as F`, windows, readers and writers, UDFs, `spark_sql`, what differs | `python/pondra/spark/` |
| `guides/functions-and-procedures.mdx` | functions in SQL and Python, a table from a function, `@db.function`, who code runs as | ADR-023, ADR-027 |
| `guides/procedures.mdx` | procedures in SQL and Python, parameters, a secret in one, `@db.procedure`, `START CALL`, `pondra.runs` | ADR-023, ADR-027 |
| `guides/scripts.mdx` | variables (`DECLARE $x`), scripts' blocks, branches, loops, handlers, `PARALLEL`/`ASYNC`/`AWAIT`, `EXECUTE IMMEDIATE`, `IDENTIFIER` | ADR-037, ADR-044, ADR-045 |
| `guides/workspace.mdx` | the lake's files run as jobs: `CALL run(…)`, parameters, Python files, files running files, the run log, git | ADR-033 |
| `guides/tasks.mdx` | `CREATE TASK`: schedules, graphs (`AFTER`, `WHEN`), retries, timeouts, `SUSPEND`/`RESUME`, `pondra.tasks` | ADR-045 |
| `guides/notebooks.mdx` | Jupyter with `pondra.connect()`, `%load_ext pondra`, frames' display (SQL cells are `sql-and-python.mdx`'s) | ADR-023 |
| `guides/extensions.mdx` | an extension's functions: writing, building, installing, what it may reach | ADR-075 |
| `guides/extension-formats.mdx` | what an extension adds beyond functions: file formats, aggregates, kinds, statements and clauses | ADR-075 |
| `guides/extension-jobs.mdx` | an extension's jobs and their role, and what it requires of another | ADR-075 |

### AI

| Page | Owns | Sources |
|---|---|---|
| `guides/agents.mdx` | AI agents through MCP: connecting Claude, Cursor and others, their token, procedures as tools | `src/mcp.rs` |
| `guides/agent-traces.mdx` | keeping AI agents' spans: the table named after OpenTelemetry's span fields and AI conventions, questions over it, spans that arrive in parts | `tools/bench/agent_traces.py` (the same workload, measured) |
| `guides/ai-and-files.mdx` | vectors and search, model calls in SQL, files in the lake (`files()`, `file_read`) | ADR-013, ADR-051 |

### Work together

| Page | Owns | Sources |
|---|---|---|
| `guides/environments.mdx` | branches: `CREATE DATABASE … CLONE`, writes apart, `pondra.diff`, `REFRESH`, `pondra branch` and `switch`, separate servers | ADR-047, ADR-058 |
| `guides/projects.mdx` | project files, `pondra init`, `plan`, `apply`, `test`, `status`, `capture`, `export`, migrations, seeds | ADR-060, `src/project.rs`, `src/apply.rs` |
| `guides/deploy-from-ci.mdx` | `pondra ci init`, a database for each pull request, `pondra diff`, protected databases | ADR-060, `src/ci.rs` |
| `guides/approvals.mdx` | a database whose applies wait: `approval`, `GRANT APPROVE`, `pondra approve`, `pondra.plans`, `--emergency` | ADR-135 |
| `guides/git.mdx` | Git folders: git tokens and their `SCOPE`, `git_checkout`, `git_status`, `git_commit`, `git_pull`, `git_pull_request` | ADR-060 §8, `src/git.rs` |

### People

| Page | Owns | Sources |
|---|---|---|
| `guides/people.mdx` | what an admin does, in order, when someone joins, changes team or leaves: the user or the company account, roles, the queries that show what a person has | `src/users.rs`, `src/rights.rs`, `src/branch.rs`, `src/stages.rs` |

### Connect

| Page | Owns | Sources |
|---|---|---|
| `guides/bi-tools.mdx` | BI tools, SQL clients, SQLAlchemy and pandas through the Postgres port | `src/pg_catalog.rs` |
| `guides/dbt.mdx` | dbt with dbt-postgres or `dbt-pondra`: the profile, incremental models, what differs | `python/dbt-pondra/` |
| `guides/browser.mdx` | the engine in a web page: the module, sending it SQL from JavaScript, people's files, tables kept across reloads, what it refuses | `web/` |

### Share

| Page | Owns | Sources |
|---|---|---|
| `guides/other-engines.mdx` | publishing Delta and Iceberg, other engines reading them, the Iceberg REST catalog, other engines writing through it | `docs/lake-format.md`, ADR-028, ADR-029 |
| `guides/sharing.mdx` | sharing with another company: shares, recipients, profiles, the delta-sharing client, `ATTACH … (TYPE share)`, the audit | ADR-046 |

## Operate

### Run

| Page | Owns | Sources |
|---|---|---|
| `guides/server.mdx` | one node: starting it, its doors and checks, a folder of lakes as databases | ADR-030, ADR-032 |
| `guides/docker.mdx` | the container image, its volume and settings, Compose, a clean stop | ADR-041, `deploy/` |
| `guides/kubernetes.mdx` | the Helm chart: values, bucket, tokens, TLS, readers, scaling | ADR-041, `deploy/helm/` |
| `guides/service.mdx` | `pondra server` on systemd, launchd and Windows, `--idle-exit` | ADR-041, `src/service.rs` |

### Scale

| Page | Owns | Sources |
|---|---|---|
| `guides/clusters.mdx` | several nodes on one lake, the leader, failover, `--ack replicated`, readers, spread queries and the guard, `pondra sql` with no node | ADR-004, ADR-005, ADR-015, ADR-020 |
| `guides/object-storage.mdx` | lakes on S3, R2, MinIO, GCS, Azure: credentials, the SSD cache, what requests cost | ADR-006, ADR-009 |
| `guides/memory-and-disk.mdx` | `--memory-gb`, what spills, the caches, queries at once, small machines | `base/src/settings.rs` |

### Security

| Page | Owns | Sources |
|---|---|---|
| `guides/security.mdx` | the first admin, the three tokens, what each door checks, TLS, what a request can't do | ADR-035, `src/tls.rs` |
| `guides/users.mdx` | users, roles, grants down to columns, tokens for programs | ADR-035, `src/users.rs` |
| `guides/row-limits.mdx` | `GRANT … WHERE`: a grant that holds some rows | ADR-035, `src/users.rs` |
| `guides/quotas.mdx` | limits on statements, time, memory and rows, `READ ONLY`, `WRITES TO BRANCH` | ADR-035, `src/users.rs` |
| `guides/secrets.mdx` | secrets in queries and procedures, temporary ones, the master key and changing it | ADR-035 |
| `guides/audit-log.mdx` | `pondra.audit`: its classes, reading it, how long it stays | ADR-035 |
| `guides/single-sign-on.mdx` | identity providers: `CREATE IDENTITY PROVIDER`, `USERS`, `ROLES_CLAIM`, the console's buttons, `pondra login`, Postgres (token as password, psql 18's `POSTGRES 'oauth'`), Kafka, Flight, MCP; Okta, Entra ID, Google, Keycloak | ADR-074, `src/sso.rs`, `src/sso_flow.rs` |

### Look after

| Page | Owns | Sources |
|---|---|---|
| `guides/observability.mdx` | `pondra.history`, slow statements and their plans, `/metrics`, `/stats` | ADR-048, ADR-050 |
| `guides/backups.mdx` | `BACKUP DATABASE`, `RESTORE DATABASE`, `pondra backup` and `restore`, runs and their retention, reading and cloning a backup, what a backup holds | ADR-070, `src/backup.rs` |
| `guides/upgrades.mdx` | rolling upgrades, stopping without dropping work, going back, the lake's formats | ADR-039 |

## Reference

### SQL

| Page | Owns | Sources |
|---|---|---|
| `sql/index.mdx` | the dialect (DataFusion's, Postgres's forms, DuckDB's and Spark's spellings) and a map of the SQL pages | |
| `sql/merge.mdx` | `MERGE`, every option in every API (the model for a statement's page) | `src/write.rs` |
| `sql/select.mdx` | `SELECT`, every clause; every option with an example in each API | |
| `sql/join.mdx` | every kind of join, `LATERAL` and `ASOF` too; every option with an example in each API | |
| `sql/with.mdx` | `WITH`: names, recursion, writes; every option with an example in each API | |
| `sql/insert.mdx` | `INSERT`, `ON CONFLICT`, `RETURNING`, job ids; every option with an example in each API | |
| `sql/update.mdx` | `UPDATE … FROM`, defaults, `RETURNING`; every option with an example in each API | |
| `sql/delete.mdx` | `DELETE … USING`, `TRUNCATE`; every option with an example in each API | |
| `sql/create-table.mdx` | `CREATE TABLE`: columns, rules, layout, `LIKE`, `CLONE`; every option with an example in each API | |
| `sql/alter-table.mdx` | `ALTER TABLE`, every action; every option with an example in each API | |
| `sql/create-view.mdx` | `CREATE VIEW`, temporary views; every option with an example in each API | |
| `sql/create-materialized-view.mdx` | `CREATE MATERIALIZED VIEW`: checks, windows, schedules, `REFRESH`, `DETACH`; every option with an example in each API | |
| `sql/measures.mdx` | every form of `MEASURE`, `AT`, `over_time`, `pondra.measures`, `rows_behind`, what a column means, tags, questions, key facts, Mermaid and Ossie | ADR-065 §2–3, `src/measures.rs`, `src/facts.rs` |
| `sql/pivot.mdx` | `PIVOT` and `UNPIVOT`, both forms; every option with an example in each API | |
| `sql/at.mdx` | `AT` and its other spellings, `retention`; every option with an example | |
| `sql/explain.mdx` | `EXPLAIN` of a query, a view and a drop; every option with an example | |
| `sql/copy.mdx` | `COPY INTO`, `COPY … TO`, `COPY … FROM STDIN`; every option with an example in each API | |
| `sql/begin.mdx` | transactions, savepoints, isolation levels, row, table and advisory locks; every option with an example | |
| `sql/create-index.mdx` | indexes, sequences and enum types; every option with an example in each API | |
| `sql/drop.mdx` | `DROP` of every kind, `UNDROP`; every option with an example in each API | |
| `sql/restore.mdx` | `RESTORE TABLE`, `CLONE`, copying the past; every option with an example in each API | |
| `sql/create-function.mdx` | functions in SQL and Python, macros; every option with an example in each API | |
| `sql/create-procedure.mdx` | procedures, `CALL`, `DO`; every option with an example in each API | |
| `sql/scripting.mdx` | variables, branches, loops, handlers, `ASYNC`; every option with an example | |
| `sql/create-task.mdx` | tasks on a schedule or after others, their options, `EXECUTE TASK`; every option with an example in each API | |
| `sql/set.mdx` | `SET`, `SHOW`, `DESCRIBE`, `SUMMARIZE`, `PREPARE`; every option with an example | |
| `sql/create-database.mdx` | schemas, databases, branches, `ATTACH`, `USE`; every option with an example in each API | |
| `sql/create-secret.mdx` | secrets, their types and scopes; every option with an example in each API | |
| `sql/grant.mdx` | users, roles, grants, quotas, tokens; every option with an example in each API | |
| `sql/create-share.mdx` | shares and recipients; every option with an example in each API | |
| `sql/create-external-table.mdx` | `CREATE EXTERNAL TABLE`: formats, options, folders; every option with an example | |
| `sql/create-connection.mdx` | connections: types, options, change, test, drop; every option with an example | |
| `sql/create-identity-provider.mdx` | the provider of a sign-in: who signs in, the options; every option with an example | |
| `sql/backup.mdx` | `BACKUP DATABASE`, `RESTORE DATABASE`, `CHECKPOINT`, and `ANALYZE` and `VACUUM`, which are taken | |
| `sql/install.mdx` | `INSTALL`, `LOAD`: extensions; every option with an example | |
| `sql/comment.mdx` | `COMMENT ON`, labels, tags, verified questions, `SHOW CREATE`, `pondra.objects` | |
| `sql/types.mdx` | every column type, its other names, casts, literals and what is refused | |
| `sql/differences.mdx` | where Postgres and DuckDB answer the same query differently, and which one Pondra follows | |
| `sql/statements.mdx` | the map of statements by what they do, and every form this build takes, each with its page (written by `docs_check.py --write-tables`; a statement with no page in `STATEMENT_PAGES` fails) | `pondra.statements` |
| `sql/not-supported.mdx` | what is refused by name, with its code and what to write instead; the lists of refused statements and functions (written by `docs_check.py --write-tables`) | `pondra.statements`, `pondra.functions` |
| `sql/functions.mdx` | the functions Pondra adds to DataFusion's (JSON, vectors, files, AI, Spark's, `pondra.*`) | `src/udf.rs`, `src/files.rs`, `src/ai.rs` |
| `sql/function-list.mdx` | every function by topic: its names, what it gives, an example and its answer (written by `docs_check.py --write-tables`) | `src/function_texts.tsv` |
| `sql/row-patterns.mdx` | `MATCH_RECOGNIZE`: the clauses, `ONE ROW` and `ALL ROWS PER MATCH` with their empty-match and unmatched options, the pattern's operators, `DEFINE`, `RUNNING` and `FINAL`, the aggregates, and what isn't supported yet with what to write instead | ADR-073, `src/pattern.rs`, `src/matcher.rs` |
| `sql/table-options.mdx` | every `WITH (…)` option of tables, materialized views and functions | the ADRs |
| `sql/system-tables.mdx` | system columns and every `pondra.*` table | ADR-020, ADR-027, ADR-048 |

### Clients

| Page | Owns | Sources |
|---|---|---|
| `reference/python.mdx` | the Python client: `local`, `connect`, every method, with its signature and an example | `python/pondra/client.py` |
| `reference/frames.mdx` | every frame method and expression | `python/pondra/frame.py` |
| `reference/pyspark.mdx` | every PySpark name that works, and what differs | `python/pondra/spark/` |
| `reference/javascript.mdx` | the JavaScript client | `js/index.js` |
| `reference/c.mdx` | the library's functions for C and languages that call it; the coverage check reads them from the source | `capi/src/lib.rs` |
| `reference/names.mdx` | the one vocabulary: `read_*`, `write_*` and their fallbacks everywhere | `docs/dataframe-api.md` |
| `reference/cli.mdx` | every `pondra` command and flag | `src/main.rs`, `src/project.rs`, `src/service.rs` |

### Protocols

| Page | Owns | Sources |
|---|---|---|
| `reference/index.mdx` | **Every door**: what each is for, where it listens, the same statement through several | `src/main.rs` |
| `reference/http.mdx` | every HTTP route: method, path, parameters, body, answer | `src/server.rs` (`router`) |
| `reference/http-requests.mdx` | what every request may carry and what its answer says: tokens and roles, parameters, forms, sessions, retries, statuses | `src/server.rs` |
| `reference/postgres.mdx` | the Postgres port: connecting, types, `COPY`, parameters, drivers | `src/pg.rs` |
| `reference/flight.mdx` | Arrow Flight and Flight SQL | `src/flight.rs` |
| `reference/kafka-protocol.mdx` | the Kafka port's details: topics, keys, offsets, compression, auth | `src/kafka.rs` |
| `reference/iceberg-rest.mdx` | the Iceberg REST catalog: routes, namespaces, what writers may commit | `src/iceberg.rs` |
| `reference/mcp.mdx` | MCP's look-up: the tools, the wire, errors (connecting an agent is `guides/agents.mdx`'s) | `src/mcp.rs` |
| `reference/agent-guide.mdx` | **What an agent reads**: the guide served as `llms.txt` and the Agent Skill (`site/public/`); its tables of tools, statements, refusals and functions written by `docs_check.py --write-tables` | `src/mcp.rs` (`tools/list`), `pondra.statements`, `pondra.functions` |

### Look up

| Page | Owns | Sources |
|---|---|---|
| `reference/errors.mdx` | every SQLSTATE, its HTTP status, what to do, catching one in each language; the coverage check reads the codes from the source | `base/src/codes.rs` |
| `reference/metrics.mdx` | every metric and span (written by `docs_check.py --write-tables`), how to read them, which to watch | `pondra.metrics`, `pondra.span_kinds` |
| `reference/environment.mdx` | every `PONDRA_*` environment variable, with its default | `grep -rn 'PONDRA_' src python js` |
| `reference/helm-values.mdx` | every value of the Helm chart, with its default (held to the chart by `docs_check.py`'s coverage) | `deploy/helm/pondra/values.yaml` |
| `reference/console.mdx` | every key, menu and setting of the console, and its registry for extensions | `src/console/` |
| `sql/glossary.mdx` | every kind, part and pattern, written from `GET /kinds` (`tools/docs_check.py --write-glossary`) | `src/objects.rs` |
| `reference/stability.mdx` | what 1.x keeps stable, what may change in any release, how something is deprecated, which releases get fixes | `catalog/src/format.rs`, `tools/upgrade_check.py` |
| `reference/releases.mdx` | what changed in each release, newest first | the release notes |

## Who owns a topic that many pages touch

| Topic | Owner | Others say one line and link |
|---|---|---|
| materialized views kept current | `guides/views.mdx`, `concepts/views.mdx` | tables, flows, tour |
| keyed tables | how: `guides/keys.mdx`; why: `concepts/keyed-tables.mdx` | views, change-rows, kafka |
| `connect()` | `reference/python.mdx`, `reference/javascript.mdx` | the tour and `concepts/ways-to-run.mdx` show it once |
| tokens and TLS; users and grants | `guides/security.mdx`; `guides/users.mdx` | every protocol page |
| identity providers, single sign-on | `guides/single-sign-on.mdx` | security, postgres, kafka-protocol, cli |
| `CREATE SECRET` | `guides/files-and-other-lakes.mdx` (its use); `guides/secrets.mdx` (its sealing) | kafka, other-engines, procedures, deploy |
| `CALL run` and parameters | `guides/workspace.mdx` | functions-and-procedures, notebooks |
| files on S3 and other clouds | `guides/files-and-other-lakes.mdx` | object-storage (lakes there, not files) |
