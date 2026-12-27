# ADR-220: a backup in pondra.toml

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-070 (backups; §7, a task runs one), ADR-047 (branches),
ADR-163 (a project's fence), ADR-200 (what a task's run waits for)

## Context

A backup was a task someone wrote by hand in the database: `CREATE TASK … AS BACKUP DATABASE TO …`. Nothing in the project said
it existed. A clone copied it, a new database had none, and a task left suspended went unnoticed until someone needed a restore.
A backup is the one thing a project most needs to say, and the one it said nowhere.

## Decision

1. **The key.** `[env.NAME] backup` takes a place alone, `backup = "s3://acme-backups/prod"`, or a table: `to`, `schedule`
   (default `cron 0 3 * * * UTC`) and `retention_days` (none: the number the backup was last given, 7 at first, as `BACKUP DATABASE` has it). The place
   must be a bucket. A folder on the server's disk is backed up by its owner, who makes the task by hand. The key is refused by
   name, as the file is read, in an environment that is a clone (a clone's tasks are suspended: back up its base), in a project
   with `[project] schemas` (a backup copies the whole database), and in `[branch]` (which names no one database).
2. **Declared.** The apply makes the key a task named `backup`, declared by pondra.toml: it is planned, applied, dropped and
   approved as any task is. An objects/ file that declares a task `backup` too is refused as declared twice. The statement is
   `CREATE TASK backup SCHEDULE '…' AS BACKUP DATABASE TO '…'`, the same backup `pondra backup` runs.
3. **Clones.** A clone's copy of its base's backup task is the base's. Its apply does not drop it, and status does not list it
   as untracked. `pondra diff` needs nothing: it compares what each database says, and the copy says what the base says.
4. **Status.** `pondra status` on main, or `pondra status --all`, reads each database's own backup and adds it to the stage's
   row: `backed up 5 hours ago` from its newest ok run. One setup line, at most, when the task is suspended, when its newest
   finished run failed (with the first line of its error), or when two of its ticks have passed since its newest ok run and no
   run is under way. A clone says nothing, unless
   pondra.toml declares a backup of it: a stage first made by a clone keeps its tasks suspended, and the line says so. A stage on a folder or a lake on this machine shows nothing.
5. **Capture.** `pondra capture` refuses a backup task changed by hand, and says that pondra.toml declares it: the change goes
   there, and no objects/ file is written for it.
6. **Finding it.** The task is the one whose statement begins `BACKUP DATABASE TO`, in any case. Another database's backup
   (`BACKUP DATABASE sales TO …`) is not this database's. A task is found by its name alone only where its statement is hidden
   from the sign-in and pondra.toml declares a backup.
7. **Holding.** A project's declared objects hold a schema only when they are in files. The backup task is in `public`, so a
   project of `sales` alone does not hold all of `public` because of it.

## Not done

- No "you have no backup" nag and no alerts: status says it when someone asks, and nothing else.
- A folder is not a place for the key (decision 1).
- A restored database in a new place needs a new `backup` place of its own, since the old one belongs to the database it came
  from (55000). Then apply, then `ALTER TASK backup RESUME`.
- A run's row is kept 30 days (`PONDRA_RUNS_DAYS`), so a monthly schedule can lose the note of its last ok run.
- Every stage's server and CI's pondra are upgraded before the key is added: an older server refuses a key it does not know.

## Checks

`cargo test --lib envs:: apply:: stages:: status:: backup::` (both forms and each refusal; the declared task and its duplicate;
the clone's copy; each status line and its boundary; capture's refusal). `tools/environments_check.py` (the two-server check,
`layout_b_check`): the plan shows the task, apply makes it, a second apply changes no task, EXECUTE TASK runs it and its objects
are in `acme-backups`, status says `backed up`, a suspended task and a run that fails (a bucket that is not there) are named,
and the clone `pr-1` names no backup task in its apply, its plan or its status.
