# ADR-134: one strict pondra.toml, with [branch] for every branch and names that can't collide

**Date:** 2026-12-26 · **Status:** built · **Builds on:** ADR-047 (environments and branches), ADR-058 (an environment is a server)

## Context

pondra.toml was read by two loose structs: the command line's (`envs.rs`) and the node's (`apply.rs`). Neither refused an unknown key, so `protcted = true` was ignored without a word, and `pondra apply prdo` for a name nobody declared cloned prod into a database `prdo`. A branch's values came from `[env.dev]`, a stage named `dev` that every branch shared, and a `dev` branch was special in several places. The console's Git checkout read the file a third way, and skipped a file it couldn't read without saying so. Secrets were one table for the whole file, so every environment's apply sent every secret.

## Decision

1. **One reader.** `envs::read` is the only parser of pondra.toml. Its structs refuse an unknown key (`deny_unknown_fields`), and say what it was meant to be when a name is near (`did you mean protected?`), or where a key moved (`secrets` at the top, `base` in an environment). toml's own line and column stay in the message.
2. **`[branch]` is every branch's section.** A name the file doesn't declare is a branch and takes `[branch]`; `prod` never is. `[env.dev]` is an ordinary stage now, and a file with `[env.dev]` and no `[branch]` is refused with the rename. `[env.branch]` is refused. `[branch]` takes no `url`, `lake`, `database` or `protected`: it describes many databases.
3. **`[project] pondra` states the Pondra versions a project needs** (`>=0.95, <1.0`), checked by every command and every node that reads the file. A malformed range is refused by name.
4. **A database's name is `database_of`.** An environment's declared `database`, else for a pull request's name (`pr-12`) `{project}_pr_12`, else the plain spelling. Every door that turns a name into a database uses it. Two projects' pull requests no longer share one database.
5. **A name nobody declared makes no database.** `pondra apply NAME` for an undeclared name is refused unless a Git branch of that name (local or remote-tracking) or a pull request's name is there, or the database is there already (asked of its own node). The refusal names the environment it may have meant. `pondra branch` and `pondra switch` still make databases.
6. **Secrets belong to their environment.** `[env.NAME.secrets]` (or `[branch.secrets]`) is sent only with that environment's apply. The Python and JavaScript clients read the same tables.
7. **A branch's database remembers its project.** The record names the first project that applied (`Identity.project`), and a database an older release bound as `dev` may be rebound to `branch` while no project is recorded.

## What changes for a file written before

- `[env.dev]` as a branch's section becomes `[branch]`. Its `clone`, `server` and `values` move unchanged; `[env.dev]` alone is refused until it does.
- `base = "prod"` becomes `clone = "prod"`.
- Top-level `[secrets]` becomes a table in each environment that uses it, as `[env.prod.secrets]`.
- A key that was ignored before, such as a misspelling, is refused now, by name.
- A `pondra apply NAME` for a name that is no environment and no branch is refused; `pondra branch NAME` starts one.

## Consequences

- A typo in pondra.toml fails the command that reads it, and the node's `POST /plan` refuses it the same way.
- A production apply can't carry another environment's secrets.
- Two projects that share a server and have pull requests of the same number get two databases.
- The Python and JavaScript clients send an environment's secrets only when they name that environment (`plan(folder, env)`).
- Tests: `envs` (every refusal above, `in_range`, `database_of`, the Acme file of the team design §3.2 with its unbuilt keys left out), `apply`, `applies` (the rebind), `branch`, `project`, `ci`, `git`; and the checks in `tools/project_check.py` (`apply prdo` refused, `protcted` refused by `plan` and by `POST /plan`), `environments_check.py` and `git_check.py`.

## CI's names

The users CI signs in as are `ci_pr_{p}`, `ci_test_{p}` and `ci_prod_{p}`, where `p` is the project's database name and
the stage comes first, so two projects' users never meet. An empty `[project] name` is refused by `ci init`. A user with
its token keeps it when `ci init` runs again; `--rotate` makes new ones. The GitHub names follow the project too: the
environments are `{name}-test` and `{name}-prod`, the repository's secret is `PONDRA_DEV_TOKEN_{P}`, and the workflow is
`pondra-{name}.yml` at the Git root, with a subfolder's jobs and paths. An approval in pondra.toml makes prod's step wait
for `pondra approve` (exit 3) and GitHub asks nobody. The users of before (`ci`, `ci_test`, `ci_prod`) are named by
`ci init` and kept until someone drops them.

This section is brief 4a's part. What brief 4b adds to CI's names is not in it yet.
