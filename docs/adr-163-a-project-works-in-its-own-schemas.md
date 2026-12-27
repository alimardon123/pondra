# ADR-163: a project works in its own schemas

**Date:** 2026-12-26 · **Status:** built · **Builds on:** ADR-047 (a project's apply), ADR-058 (protected databases), ADR-134 (one strict pondra.toml), ADR-136 (the release path)

## Context

Several teams' projects share a database. A plan refuses an object another project declares, but an apply runs as an admin, so a migration, a seed, a procedure, a test or a task of one project may write any table of the database.

## Decision

1. **The key.** `[project] schemas = ["sales", "sales_raw"]` names the only schemas the project changes. `public` counts only when it is listed. An empty list, or a name that isn't plain, is refused (22023). Without the key nothing changes.
2. **The fence goes with who asks.** An apply's `Scope` holds a `protect::Fence` (the project, its schemas, and the roles, secrets and attachments it declares). It is no role and no task-local, so it follows into procedures, `EXECUTE IMMEDIATE`, a Python procedure's lent token and its calls back. It only takes away: rights are asked as before.
3. **One check, by name, where every statement comes in.** `protect::outside`, first in `protect::door`, lists what a statement changes and refuses (42501) what is outside. Its matches have no catch-all arm: a new statement doesn't build until it is placed. Grants on the project's tables and schemas pass; users, shares, extensions, databases and their settings are an admin's.
4. **The other doors.** `/append`, `/insert`, Kafka, Flight and COPY ask `rights::may_in`. Any other HTTP request that changes something by an admin's route, the Iceberg catalog or `/cluster/` is refused whole: use SQL.
5. **Sequences** are asked as they move (`seq::may_move`), so a view or a DEFAULT that calls `nextval('finance.s')` is refused too. A change a follower sends its leader carries the fence (`change::Asked`); a sequence it names as it runs is refused there (0A000).
6. **A task keeps its fence** (`runs::Task::fence`): set from its maker's scope and never from the request, asked at each run, its WHEN, its values and its failure's procedure. A node from before would run it unfenced, so the first one moves the lake to format 40 (`FENCED`).
7. **The plan says it first.** A step outside, or a schema another project's last finished apply lists, refuses the plan before anything runs. A task whose fence isn't what the project gives now is made again.

## Consequences

- Reading is free: a view over `finance.t`, or `INSERT INTO sales.t SELECT … FROM finance.t`, works.
- Allowed, since another's own definition does it when ours changes: a materialized view of theirs follows our rows, a FOREIGN KEY of theirs cascades from our row's DELETE, and a view's text of theirs follows our rename.
- Not covered: files (COPY TO, the workspace), and a task made before the key, until the next apply makes it again.
- The key is the file's: whoever may change `pondra.toml` may take it out. An approval (ADR-135) is where a person sees that.
- A procedure is fenced by its caller, not its maker: an admin who CALLs sales' procedure runs it with an admin's rights.
