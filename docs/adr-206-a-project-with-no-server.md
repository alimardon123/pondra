# ADR-206: a project with no server works whole on a laptop

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-047 (a branch copies no file), ADR-060 (projects), ADR-204 (what CI does) ·
**From:** the team workflow design's W23

## Context

`pondra init`, then `pondra apply`, answered "on main: name the environment", and in a Git branch "where is prod?": a project needed a server before
its first branch. `pondra apply local` made this machine's database in `lake/`, but a branch of it had nowhere to be: a clone lands beside its base,
in the middle of the project's files, where Git sees it. `pondra ci init` wrote jobs that needed tokens of a server there was none of.

## Decision

1. **A project whose pondra.toml names no place is local**: no `server`, `url` or `lake`, in no section (`[env.local] lake` is one), and none on the command line. There, no name means
   `local` on Git's main line (and outside Git), and a branch is a clone of `local`. A project that names a place is as before: main says which
   environments there are, and a branch is a clone of prod.
2. **A local branch's database is in `lake.branches/NAME`**, beside `lake/`, both out of Git. Where `lake/` isn't there yet (a fresh
   checkout), a branch says `pondra apply local` first.
3. **Every project command works there**: branch, switch, apply, plan, test, diff, `branch -d`, `--fresh`. The node is started for the command, as `local`'s is.
   A dropped branch is kept a week, as every dropped database is. The console, which has no such folder to make one in, says `pondra branch NAME`.
4. **`pondra ci init` writes a workflow with one job and no secret**: `pondra ci pull-request` applies the project to a new local database on the runner and runs the tests; the
   report has the plan and the tests, and says there is no base to compare with. Prod's jobs come when a place is named and `ci init` runs again.
5. `prod` by name, with no place, still asks where it is, and says `pondra apply local` needs none.

## Not chosen

- **Branches inside `lake/`.** A lake's folder is the lake's: its sweep looks at what is in it.
- **A server started in the background.** It would be an always-on service.
