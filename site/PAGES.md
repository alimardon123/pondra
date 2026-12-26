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
| `start/first-lake.mdx` | the first five minutes from Python and JavaScript: `local()`, a table, a view, a query (the model for every page) | `python/pondra/client.py`, `js/index.js` |
| `start/tour.mdx` | a ten-minute tour: a keyed table, a view kept current, a frame, a Python function, a live query, a file, an export | `examples/quickstart.ipynb` |
| `start/shell.mdx` | `pondra` and `pondra <lake>`: the shell, its dot commands, lakes beside it as databases, piped scripts, `pondra run file --name value` | `src/shell.rs`, ADR-024 |
| `start/console.mdx` | the console at `/`: its parts, keys, settings, extensions | `src/console/`, ADR-032, ADR-034 |
| `start/features.mdx` | **Everything Pondra does**: every feature in one line and one example that runs, grouped as the home page's areas, each linking to its owner page | the whole site; checked against the code |

### How it works

| Page | Owns | Sources |
|---|---|---|
| `concepts/how-it-works.mdx` | the binary, the lake, nodes and the leader, the log, tiering, the catalog in the bucket, SPMD queries | `docs/agents/model.md` |
| `concepts/lake-format.mdx` | what's in the folder, and who can read it | `docs/lake-format.md` |
| `concepts/keyed-tables.mdx` | why and how keyed tables work: upserts, files as versions, compaction, merge tables, TTL | ADR-006, ADR-021 |
| `concepts/freshness-and-guarantees.mdx` | exactly-once, acks (durable, replicated), what each reader sees when | ADR-009 |
| `concepts/failures.mdx` | what a running lake survives, door by door | `tools/resilience_check.py` |
| `concepts/performance.mdx` | the measured numbers and how to measure them yourself | `docs/prototype-status.md` |
| `concepts/compared.mdx` | Pondra next to Spark, Flink, Fluss, DuckDB, Databricks, Snowflake | `docs/comparison-spark-flink-fluss.md` |
| `concepts/design-notes.mdx` | the ADRs, one line each | `docs/README.md` |

## Guides

### Tables

| Page | Owns | Sources |
|---|---|---|
| `guides/tables.mdx` | `CREATE TABLE` and its layouts (keys, `PARTITION BY`, `CLUSTER BY`, `SEQUENCE BY`, `TTL`, merge columns), schemas, `ALTER TABLE`, `DROP`, `SWAP`; sequences, indexes, types and constraints in short | ADR-019, ADR-021, ADR-022, ADR-049 |

### Load

| Page | Owns | Sources |
|---|---|---|
| `guides/load-data.mdx` | `INSERT`, exactly-once `append` (producer, seq), bulk loads with a job, `COPY FROM STDIN`, files into tables, `write_table` from pandas, Polars and Arrow | ADR-009, ADR-020 |
| `guides/kafka.mdx` | the Kafka port (producers, Debezium, consumers, groups, SASL), other Kafka clusters as tables, `COPY … TO` a topic, views fed by a topic | ADR-011, ADR-026 |
| `guides/change-data-capture.mdx` | another database's changes into tables: Debezium, how each change arrives | ADR-011, ADR-036 |

### Query

| Page | Owns | Sources |
|---|---|---|
| `guides/query.mdx` | how a read sees the lake (snapshot, log tail), DuckDB's spellings, `ASOF JOIN`, `$name` parameters, the result cache, `EXPLAIN`, what runs learned, spreading over nodes | ADR-015, ADR-020, `src/friendly.rs` |
| `guides/files-and-other-lakes.mdx` | files anywhere (`read_*`, globs, Hive folders, S3, GCS, Azure, HTTPS), `CREATE SECRET`, Delta and Iceberg read and written, `ATTACH`, `COPY … TO`, external tables | ADR-026, ADR-028 |
| `guides/measures.mdx` | `MEASURE` and measures in views, key facts (keys, uniques, references) declared on views | ADR-065 §2–3, `src/measures.rs`, `src/facts.rs` |

### Change

| Page | Owns | Sources |
|---|---|---|
| `guides/change-rows.mdx` | `UPDATE`, `DELETE`, `ON CONFLICT` and `MERGE` by example, a change sent once (`job`), system columns, what follows a change | ADR-020, ADR-036 |
| `guides/transactions.mdx` | several tables changed together, savepoints, locks, a retry | ADR-036 |
| `guides/follow-changes.mdx` | the change feed: `changes()`, `/watch`, `db.watch`, going on where you stopped | ADR-020 |
| `guides/past.mdx` | `AT (…)`, `RESTORE`, `UNDROP`, `CLONE`, how long the past is kept | ADR-043 |

### Views

| Page | Owns | Sources |
|---|---|---|
| `guides/views.mdx` | make a materialized view, write and read it, when it may lag, schedule, change and remove | ADR-020 |
| `guides/live-queries.mdx` | a query's answer, sent again as the data changes: `db.live`, `/live` | ADR-020 |
| `concepts/views.mdx` | how a view is kept: from each change, by key, run whole; when it moves; what it can't follow; queries that read a view | ADR-020, ADR-055, ADR-056, ADR-059 |
| `guides/windows.mdx` | windows and sessions: `EMIT FINAL`, lateness, the watermark, late rows, quiet streams, sliding windows, sessions | ADR-016, ADR-017, ADR-052 |
| `guides/stream-joins.mdx` | `join = 'streams'` and `ASOF JOIN` over a stream | ADR-017, ADR-020 |
| `guides/flows.mdx` | views of views in one commit, rollups, expectations, history views (SCD type 2), `DETACH`, `pondra.flows` | ADR-036 |

### Code

| Page | Owns | Sources |
|---|---|---|
| `guides/sql-and-python.mdx` | SQL and Python together, both ways: `db.sql` naming frames and pandas data, `write_table`, `%%sql` and a cell named into Python, `DO LANGUAGE python`, Python functions in SQL | ADR-022, ADR-023, ADR-025 |
| `guides/dataframes.mdx` | `pondra.frame` with Polars' names: building, joining, windows, writing, views | `docs/dataframe-api.md`, `python/pondra/frame.py` |
| `guides/pyspark.mdx` | `pondra.spark`: the session, DataFrames, `functions as F`, windows, readers and writers, UDFs, `spark_sql`, what differs | `python/pondra/spark/` |
| `guides/functions-and-procedures.mdx` | `CREATE FUNCTION` (SQL, Python), macros, procedures, notices, secrets in procedures, `@db.function`, `@db.procedure`, `pondra.runs`, `pondra.start` | ADR-023, ADR-027 |
| `guides/scripts.mdx` | variables (`DECLARE $x`), scripts' blocks, branches, loops, handlers, `PARALLEL`/`ASYNC`/`AWAIT`, `EXECUTE IMMEDIATE`, `IDENTIFIER` | ADR-037, ADR-044, ADR-045 |
| `guides/workspace.mdx` | the lake's files run as jobs: `CALL run(…)`, parameters, files running files, the run log | ADR-033 |
| `guides/tasks.mdx` | `CREATE TASK`: schedules, graphs (`AFTER`, `WHEN`), retries, timeouts, `SUSPEND`/`RESUME`, `pondra.tasks` | ADR-045 |
| `guides/notebooks.mdx` | Jupyter with `pondra.local()`, `%load_ext pondra`, frames' display (SQL cells are `sql-and-python.mdx`'s) | ADR-023 |
| `guides/extensions.mdx` | writing, building and installing an extension, what it may reach | ADR-075 |

### AI

| Page | Owns | Sources |
|---|---|---|
| `guides/agents.mdx` | AI agents through MCP: connecting Claude, Cursor and others, their token, procedures as tools | `src/mcp.rs` |
| `guides/agent-traces.mdx` | keeping AI agents' spans: the table named after OpenTelemetry's span fields and AI conventions, questions over it, spans that arrive in parts | `tools/bench/agent_traces.py` (the same workload, measured) |
| `guides/ai-and-files.mdx` | vectors and search, model calls in SQL, files in the lake (`files()`, `file_read`), JSON functions | ADR-013, ADR-051 |

### Work together

| Page | Owns | Sources |
|---|---|---|
| `guides/environments.mdx` | branches: `CREATE DATABASE … CLONE`, writes apart, `pondra.diff`, `REFRESH`, `pondra branch` and `switch`, separate servers | ADR-047, ADR-058 |
| `guides/projects.mdx` | project files, `pondra init`, `plan`, `apply`, `test`, `status`, `capture`, `export`, `diff`, `login`, migrations, seeds, protected databases, `pondra ci init` | ADR-060, `src/project.rs`, `src/apply.rs` |
| `guides/git.mdx` | Git folders: git tokens and their `SCOPE`, `git_checkout`, `git_status`, `git_commit`, `git_pull`, `git_pull_request` | ADR-060 §8, `src/git.rs` |

### Connect

| Page | Owns | Sources |
|---|---|---|
| `guides/dbt-and-bi.mdx` | dbt, psql, DBeaver, Tableau, Power BI, Excel through the Postgres port | `src/pg_catalog.rs` |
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
| `guides/server.mdx` | `pondra serve --lakes`: a folder of lakes as databases, local or in a bucket | ADR-030, ADR-032 |
| `guides/deploy.mdx` | the container image, Compose, the Helm chart, `pondra server` | ADR-041, `deploy/` |

### Scale

| Page | Owns | Sources |
|---|---|---|
| `guides/clusters.mdx` | several nodes on one lake, the leader, failover, `--ack replicated`, readers, spread queries and the guard, `pondra sql` with no node | ADR-004, ADR-005, ADR-015, ADR-020 |
| `guides/object-storage.mdx` | lakes on S3, R2, MinIO, GCS, Azure: credentials, the SSD cache, costs, freshness | ADR-006, ADR-009 |

### Security

| Page | Owns | Sources |
|---|---|---|
| `guides/security.mdx` | tokens, users, roles, grants, TLS on every door, the audit log, quotas, secrets' sealing, `--python` | ADR-035, `src/users.rs`, `src/tls.rs` |
| `guides/single-sign-on.mdx` | identity providers: `CREATE IDENTITY PROVIDER`, `USERS`, `ROLES_CLAIM`, the console's buttons, `pondra login`, Postgres (token as password, psql 18's `POSTGRES 'oauth'`), Kafka, Flight, MCP; Okta, Entra ID, Google, Keycloak | ADR-074, `src/sso.rs`, `src/sso_flow.rs` |

### Look after

| Page | Owns | Sources |
|---|---|---|
| `guides/observability.mdx` | `pondra.history`, slow statements and their plans, `/metrics`, `/stats` | ADR-048, ADR-050 |
| `guides/backups.mdx` | `BACKUP DATABASE`, `RESTORE DATABASE`, `pondra backup` and `restore`, runs and their retention, reading and cloning a backup, what a backup holds | ADR-070, `src/backup.rs` |
| `guides/upgrades.mdx` | stopping without dropping work, `/healthz` and `/ready`, rolling upgrades, the lake's format | ADR-039 |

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
| `sql/glossary.mdx` | every kind, part and pattern, written from `GET /kinds` (`tools/docs_check.py --write-glossary`) | `src/objects.rs` |
| `reference/stability.mdx` | what 1.x keeps stable, what may change in any release, how something is deprecated, which releases get fixes | `catalog/src/format.rs`, `tools/upgrade_check.py` |

## Who owns a topic that many pages touch

| Topic | Owner | Others say one line and link |
|---|---|---|
| materialized views kept current | `guides/views.mdx`, `concepts/views.mdx` | tables, flows, tour |
| keyed tables | how: `guides/tables.mdx`; why: `concepts/keyed-tables.mdx` | views, change-rows, kafka |
| `local()` and `connect()` | `reference/python.mdx`, `reference/javascript.mdx` | first-lake shows them once |
| tokens, users, grants, TLS | `guides/security.mdx` | every protocol page |
| identity providers, single sign-on | `guides/single-sign-on.mdx` | security, postgres, kafka-protocol, cli |
| `CREATE SECRET` | `guides/files-and-other-lakes.mdx` (its use); `guides/security.mdx` (its sealing) | kafka, other-engines, procedures, deploy |
| `CALL run` and parameters | `guides/workspace.mdx` | functions-and-procedures, notebooks |
| files on S3 and other clouds | `guides/files-and-other-lakes.mdx` | object-storage (lakes there, not files) |
