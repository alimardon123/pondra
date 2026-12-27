# ADR-204: what CI does is in the program

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-060 (branch, apply, merge), ADR-135 (an approved plan), ADR-136 (the
release path) · **From:** the team workflow design's W7, W9 and E4

## Context

`pondra ci init` wrote a GitHub workflow that held the logic: which commands a pull request runs, in what order, and a shell script
that told "waits for an approval" (exit 3) from a failure. A fix to that logic reached a team only when it wrote the file again, another
CI host needed the logic written once more, and what a reviewer wanted to know (the plan, the tests, the rows that change) was in a job's
log or its summary, a click away from the pull request. A pull request whose apply failed showed only a red cross.

## Decision

1. **Two commands hold what CI does**, on any host:
   - `pondra ci pull-request [N]`: the pull request's copy made fresh, applied and tested, then what it changes. `--closed` drops the copy.
   - `pondra ci release ENV`: does the next thing for a stage. It applies, or, where the stage waits for an approval, keeps the plan,
     says who runs what, and ends well: the next run applies the approved plan. The workflow's
     later stages don't start while an earlier one waits.
   The workflow only calls them. N comes from the host's own variables when it isn't given (GitHub, GitLab).
2. **One report, in Markdown**, made in one place and shown everywhere: printed, in GitHub's job summary, and as **one comment on the pull
   request, updated in place**. It has the result, each step of the plan with the seconds it took, the tests, the rows inserted, changed and
   deleted in each table and view, and what reads what changed. A failed apply has a report too, with what failed.
3. **The comment is found by a hidden first line** with the project's name, among the comments a bot made, so two projects of one repository
   have one each, and nobody's own comment is written over. A job that may not comment (a fork's, or a workflow from before) says so and goes
   on: the comment never decides the job's result.
4. **Rows are counted only where the copy has them.** A table the copy's maker may not read comes empty (ADR-162): it is named as not
   compared, not as every row deleted, and so is each view that reads it. A changed plain view is compared by running both definitions over the
   copy's tables, so only the code moves its rows.
5. **A step of an apply says how long it took** (`ms`, in the apply's record and answer).
6. **A host is a small thing**: how its number and its run are named, and how a comment is put. GitHub's is through `gh`, which its runners
   have. Another host has the report on standard output until it has an entry.

## Security

The comment holds names, counts and the text of an error, never rows: a failed test is its name and how many rows came back, and the rows are
in the job's log. The values of the environment's `secrets` and the token are taken out first, as GitHub hides them in a log and not in a
comment. Text that isn't ours is shown as code that it can't close, so it pings nobody and links nowhere. The job's token gets `pull-requests: write` and nothing more; the pull request's Pondra token is as before. A
fork's pull request gets neither secret from GitHub, so it makes no copy.

## Not chosen

- **A GitHub Action or an app.** One more thing to version and install, for one host.
- **A comment on each push.** Ten pushes would be ten comments; the last is the one that counts.
