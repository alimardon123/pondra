# ADR-088: A view follows every table it reads, a graph runs once at a time, and a script sent again repeats nothing

**Date:** 2026-12-22 · **Status:** accepted and built · **Builds on:** ADR-005 (a job's writes land
once), ADR-045 (scripts and task graphs), ADR-059 (views that run whole), invariants 491 and 503. **Replaces:** ADR-059 §2's last sentence
("joins with other tables stay as they were: looked up as each write arrives") for a table no write's rows can be followed to.

Three promises that a hunt for wrong answers (12-21: about 67,000 comparisons of a view with its own query, and runs stopped
half way) found broken in silence. Each had one place where the engine knew it couldn't keep the promise, and went on.

## 1. A view follows every table it reads

A view kept from each change (ADR-059) follows its source, and the tables it joins whose written rows can be matched to its own
(`View::looks_up`). A table it reads any other way was looked up as each row of the source arrived, and a later change of it never
reached the view: `… WHERE k IN (SELECT k FROM p)` kept its old rows for good once `p` changed, REFRESH answered OK and changed
nothing, and nothing said so.

**Decision.** A view that reads a table it can't follow is run whole when that table changes, as a view with a median is. That is a
table of this lake read in a subquery, a semi, anti or LATERAL join, a derived table with a GROUP BY, or another materialized view. It
is the last question `rules_of_change::chosen` asks (`Source::unfollowed`), so no view that is followed today is kept otherwise, and
`EXPLAIN CREATE MATERIALIZED VIEW` gives the reason by the table's name.

Still looked up as rows arrive, and said: the right side of an ASOF join (a late quote isn't counted, as its page says), files, other
databases' tables, and what a view with history, checks, windows or EMIT FINAL reads beside its source (a notice at CREATE: such a
view can't run whole without forgetting what it keeps).

**Considered.** Refusing such a view: it takes away views that work, for a cost we can carry. Keeping the lookup and saying so: a view
whose answer isn't its query's is wrong, said or not. Following semi and anti joins from each change (which rows' matches came or went):
it is the right end, gives the speed back, and comes later as a rule of its own; this decision is what makes it an optimization.

**Cost.** A view over a subquery works its query out again after a change, at ADR-059 §3's pace (a tenth of the time at most), where it
cost a write its own rows' lookups. A view made before this release keeps its old way until CREATE OR REPLACE.

## 2. A task graph has one run at a time

A scheduled task's tick waits until every task that runs after it, in the run its last tick began, has ended (`runs::going`). Of the
ticks that pass meanwhile the latest runs, one run after the other. Before, a tick that came while a follower still ran moved the root on, and
the follower ended in a run whose root had gone past it: it was skipped, or read the next run's rows. A suspended task holds nothing up, and
a task resumed counts from its RESUME, not from what it missed.

**Considered.** Runs side by side, each with its own snapshot: two runs of one graph would write the same tables. Skipping the ticks missed:
the last one is the one whose data nobody has read.

## 3. A script sent again under its job repeats nothing

A script or a task's run is sent again whole under its job, and each statement has its own (`{job}:{path}`), whose mark says that it
ran. A statement that did nothing left no mark, and that is the one that does harm the second time: in `DELETE FROM t WHERE day = 5;
INSERT INTO t …; <stops>` the DELETE found nothing the first time, and the second time deleted the rows the INSERT had written, which the
INSERT, marked, then didn't write again. A script's own `BEGIN … COMMIT` had no job, so it ran again; `CREATE TABLE`, `CREATE TABLE AS` and
`ADD COLUMN` were refused for what they had made themselves.

**Decision.** Every statement of a job its client named leaves a mark, and is asked for it before it is planned (`write::run_once`):

- one whose own writes leave none (no row changed; a table made or altered) leaves it after them, as a write of no rows to its table, whose
  progress alone is kept (`leave_mark`, as a Kafka group's offset is);
- a transaction is named by its BEGIN's job (`txn::begin`): its COMMIT leaves the transaction's own mark in the same commit as its rows, or
  by itself when it changed nothing. Sent again, its writes answer `duplicate` and do nothing, and its reads read;
- a CREATE TABLE stopped between its table and its mark finds the table its own (`TableMeta::made_by`) and goes on;
- a write's RETURNING rows went with the first answer. The script goes on past it, unless it is the last statement, whose rows are the
  script's answer: that is refused by name, as before.

**Considered.** Reading how far the script got from the last mark there is: a loop or a branch has no "after". One mark for the script's place, moved on
by each statement: two writes where most statements need one, and not in the statement's own commit.

**Cost.** Nothing for a statement whose client named no job, or sent under a client's own `auto-…` id, which only its immediate retries reuse.
Under a named job, one or two keys read before a statement, and one flush for each that did nothing.

**Left open.** An ALTER TABLE … ADD COLUMN whose leader dies after the column is in and before its mark is (one flush apart) is refused when it is
sent again, as it is today.
