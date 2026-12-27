# ADR-214: a table's changes since a place come from its log, and from its files once the log has let them go

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-080 (who made a commit's rows), `past.rs` (a table as it
was) · **From:** the approved streaming design (`since`, one word in every door)

## Context

`changes(t)` read the log. A node keeps its log for a minute, or as long as a consumer group or a task still reads it, so the
function answered with the last minute's changes and said nothing of the others: a reader that came back after a lunch break
missed what happened meanwhile, in silence. A renamed table's changes from before the rename were gone too, as the log holds
them under the old name.

The table's files hold the same story. Every row says the commit that made it (`_version`), an UPDATE and a DELETE keep the old
version beside them with the commit that ended it (`t$deleted`, a keyed table's versions), and the table keeps both as long as its
past, 7 days unless it says otherwise.

## Decision

1. **`since` says what the reader has.** `changes(t, since => x)`: a commit's number, a time read as the session reads one, `'now'`,
   or nothing yet: left out, 0 and NULL are one, so a reader's first statement and its next are the same with another value. A
   client that binds every value as a text means the same (`'41'` is commit 41). `Since::of` reads it, for every door.
2. **The changes since a place are the same rows, wherever they are kept now** (`change_feed::story::read`): from the files up to
   where the log begins, and from the log after that. Where the log goes back far enough, the files aren't opened. What a row of the
   files was, is told by the row beside it: a version that ends in the commit that made another of the same `_row_id` is an
   UPDATE's `update_preimage`, else a `delete`. Only `_changed_by` is lost with the log. This stands on a row's `_version` being the
   commit that landed it, however it was written: a bulk write whose rows carried a number taken before it landed would hide them
   from a reader whose place lies between (ADR-217 gives such rows their commit's own).
3. **Nothing yet is the whole table, then every change**: the rows as the oldest commit kept had them, each with the commit that
   made it, and each change after it. So what a reader has after it is the table.
4. **A place that can't be gone on from is refused** (22023), never answered with less: one older than the table's past (the
   refusal names the oldest commit kept and its time), one from before `CREATE OR REPLACE` made the table anew, a commit still to
   come, and for a table that keeps no past (a MERGE table's sums, a `ttl`, one published to other engines) one older than its log.
5. **The place is part of the table's name in the plan** (`"changes:t since x"`), as `t AT (…)`'s moment is, and becomes a filter
   over the scan (`pondra_since(_version, x)`), which the scan takes whole. So a parameter is bound in it, `now()` is the
   statement's, and a view or a macro keeps it as written. A subquery there is refused: a variable holds one.

## What it costs

Changes the log holds are read as before. From the files, a scan reads what changed after the place (files and row groups by their
ranges of `_version`), joins the versions made to those ended over `_row_id`, and sorts by commit. It runs in the statement's
memory and spills.

## Not here

`net => true` and `name => 'n'` (1.1, with pipelines) are refused by name. The log's own readers that keep a place (`/watch`,
Flight's and MCP's changes, Kafka) take the same read next.
