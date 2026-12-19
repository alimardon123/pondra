# The order of the work, and what merges where

The owner's standing rules for what lands, where and in what order. AGENTS.md's "Rules that bite" points here.

## The redesign, one step at a time

Main takes the redesign, one step at a time in the order of the project's `designs/redesign/redesign.md` (v2.1, §12);
the project's `redesign-wip/lane-map.md` says which lane takes which step or part. Each step passes its own gate before
the next starts, and main stays releasable after each. Work parked at the freeze (patches under the project's
`<lane>-wip/`) is redone on the redesigned layout, never landed as it is. No release is tagged while it runs (the
owner, 11-07), rc.1 and 0.80.0 included: first the architecture is made modular, flexible, reusable and easy to extend,
swap or remove, and proven to work; then L1 recommends the version for him to tag.

## Two branches

(The owner: the freeze 11-03 10:25 UTC, "release branch, redesign on main" 12:06; no release for now, 11-07.)
`release/0.80`, cut at main 20c2732, holds 0.80 as it stands. No rc.1 or 0.80.0 is tagged for now and no new release
work is done there; the owner may tag it himself later, once the gates run again on its head. A tag names a
`release/0.80` commit. Only a fix already under way merges into it, if it is cheap, and only of this kind: a fix for a
wrong answer, lost or exposed data, or a crash or hang.

Nothing else merges there, however small: no feature, speed work, refactor or new spelling. A fix's pull request
targets `release/0.80`, says which kind it is, and still proves that no other answer changes and no query is slower.
Its lane then ports it to main in its own pull request, if the code it fixes is still there.

## A new SQL feature: the random queries and a deep-nesting test

A new SQL feature joins the random queries and gets a deep-nesting test before it merges into main (the owner, 11-03).
Its pull request names both:

- **The fuzz:** `tools/random_sql.py` makes it among its other forms, so the nightly run checks it inside big queries
  from then on. A feature DuckDB has is matched against DuckDB. One it lacks (`json()`, `files()`, a macro, an AI, http
  or media function) must answer as it does on its own.
- **The test:** the feature deep inside a query, answering as it does alone: under many CTE layers, in subqueries, on
  either side of joins, and as the source of COPY and MERGE.
