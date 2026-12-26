# ADR-141: An extension's job is a task, run as the extension's own role

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-027 and ADR-045 (tasks), ADR-075 (the extension system), ADR-140

## Context

An extension could answer a call and nothing more: one that syncs a tool or looks at alerts needed someone to write a task that called
it, with that person's rights or the node's. Pick P3 of the review of 21 December: an extension exports a `job`.

## Decision

1. **`describe()` names jobs**, `"jobs": [{"name": "sync", "every": "5 minutes"}]`, and the part exports `job(name)`, which answers the SQL to
   run as a statement's answer is, or `{}` for nothing to do. `every` is a task's SCHEDULE.
2. **INSTALL makes a task of each**, `<extension>_<job>`, in the commit that keeps the extension's record. The scheduler that runs every task runs it:
   one run a tick, taken over by a new leader, `pondra.runs`, SUSPEND, RESUME, EXECUTE TASK, suspended in a branch and after a restore. A scheduler
   of extensions' own would have been a second one to keep right.
3. **The task's text says which job**: `EXTENSION JOB maps.sync`, read in one place (`Task::runs`). A field of its own would be lost when an older leader
   wrote the task back in a rolling upgrade. Only INSTALL writes that text: a `CREATE TASK … AS EXTENSION JOB` is refused, and the
   word is reserved from extensions' statements.
4. **It runs as a role named as the extension**, made with it, with no grants and no sign-in. An admin grants it what its jobs need, and until then a run
   fails naming the GRANT. It never runs as the node, which may do anything. A role with the name already there refuses the INSTALL, since its grants were
   made for someone else.
5. **A job's statements land once a tick, by their text.** A run that failed halfway, or whose leader was lost, asks the job again, which may answer
   other SQL. A statement that landed is passed over, and one that is new runs. (A statement's own answer is keyed by place, as a script's is.)
6. **The task and the role are the extension's.** DROP, CREATE OR REPLACE, and a password or LOGIN for the role are refused (2BP01). UNINSTALL takes both in its one commit,
   also from who was granted the role. It is refused while a task of someone's own runs AFTER the job, with CASCADE too.

## Consequences

- INSTALL turns no sign-in on: a role alone is no user, and the first user of a lake is still made after it.
- A project's files leave out the tasks and the role: `INSTALL` makes them.
- A job is one call, with `PONDRA_EXTENSION_SECS`: a long sync works in slices, one a tick.
- The leader runs jobs, so it must allow the extension (`PONDRA_ALLOW_UNSIGNED_EXTENSIONS`), as any node that runs its functions.
- A job that works out a time in the part and writes it in its SQL answers another text at each try, so that statement can land twice: `now()` in
  the SQL is the way.
- In a rolling upgrade an older node that takes a job's tick reads its text as SQL and records a failed run, with nothing written. Upgrade every
  node, then INSTALL an extension with jobs.
- A lake with no such extension writes and reads what it did.
