# ADR-213: the changes of a live view of totals: each group that changed, once, as its newest row

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-020 (a table's changes), ADR-080 (`changes(t)`), the streaming design (approved 2026-12-27)

## Context

`changes(t)`, `/watch` and MCP's `changes` follow every table and every view, but for the one people most want to follow: a `GROUP BY`
view kept from each change. It was refused:

    CREATE MATERIALIZED VIEW stock AS SELECT item, sum(qty) AS left_over FROM moves GROUP BY item;
    SELECT * FROM changes(stock);
    -- stock is a GROUP BY view: its groups change as rows arrive, so there are no new rows of it to follow

The same view with a `SCHEDULE` could be followed, as each of its runs compares whole answers. So the view that is up to date in the write's own
commit was the one that couldn't tell anybody. A pipeline that starts on a view's change, a copy kept in Postgres, an alert: all want this one.

Such a view has no rows that came or went. Its log holds what each write added to its groups (partial rows), and a marker for each group worked out
again. A group's row before a change isn't kept anywhere once the log is folded into files.

## Decision

1. **A live view of totals changes as a table with a key does**, its groups being the key: an `upsert` with the group's row, or a `delete` where the group is
   gone (or a `HAVING` leaves it out), with the group's own columns and NULL in the rest. These are the words a keyed table's changes have now, so whoever
   takes those takes these. `_version` and `_updated_at` are the newest commit that touched the group, `_changed_by` who made it.
2. **Each group once, as it is now.** A group touched a thousand times since the reader's last look is one row. The log says which groups were touched; their rows
   come from the view, by key, finished as a read finishes them. So a reader far behind pays for the groups that moved and not for each write, and what it misses between
   two looks is a value that was true for a moment, never a group.
3. **`changes(v)` is one table at one commit.** A bound on `_version` keeps the groups whose *newest* change is within it. So a reader that goes on from the last commit
   it read has each group's newest row, and one that asks for a stretch of the past gets the groups that haven't changed since. A group touched after the statement's
   own commit, whose row can't be read as it was before, is left for the next read.
4. **Refused where one group's change doesn't say which rows change:** a `LIMIT`, or a window function over the groups (`rank()`); and where the answer
   leaves out what it groups by, so a row can't be told from another. The refusal says what to write: the totals in a view of their own, the column in the
   SELECT, or a `SCHEDULE`.
5. **New rows are still refused** (`/watch` without `changes=true`, Flight's table stream, a Kafka topic, a streaming task): the view has none.

Not taken: a row before and after each change, as an append table's. It would hold back the folding of a view's log, or keep every group twice, for a value whose readers mostly
write to a target by key. And a row a commit: a view fed 1,000 writes a second would send 1,000 rows for one group to a reader that wants the last.

## Consequences

- One new module, `src/view_changes.rs`; nothing new is kept, and the lake's format is what it was. A view made before can be followed from its first commit
  still in the log.
- A `delete` can come for a group the reader never saw: one that came and went between two looks, or that a `HAVING` always left out. It changes nothing where it is applied.
- A row can come with the values it had: a write that touched the group and left its answer as it was.
- Measured on 4 cores: a reader that goes on from its last commit has one changed group in 9 ms and 1,000 in 10 ms, of a view of 20,000 groups and of one of 1,000,000.
- `docs/agents/invariants/views.md` 684; `a_reader_of_a_live_views_changes_has_its_answer`: seven views, each mirrored from its changes alone after every one of 17 writes.
