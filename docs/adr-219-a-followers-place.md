# ADR-219: a follower's place is a record of its own: a commit, a place inside a first load, and which table

**Date:** 2026-12-27 · **Status:** accepted; built with the first statement that keeps one (`since => 'last_run'`, 1.1) · **Builds on:** the streaming design (approved 2026-12-27), ADR-213, ADR-214

## Context

What the lake follows today (a view, a Kafka feed, a streaming task) keeps its place in the catalog's producer marks, `p/{name}`: one number, a commit's or an offset. The mark goes
in with the rows it stands for, so nothing is taken twice.

A reader that sends rows out (`COPY v TO shop.stock (mode = 'merge', key = 'item', since = 'last_run')`) needs three things that one number doesn't say:

- **How far a first load has got.** It begins with the whole table, and one of a billion rows that stops half way should go on from there, not begin again.
- **Which table it followed.** `stock` dropped and made again is another table: its commits go on from the old one's, so the number alone would leave out the new table's first rows.
- **Which of its own runs is the newest.** A reader told to begin again (`since => 0`) must not have the late batch of its run before put on top.

And two places can disagree: the target's transaction went through and the lake never heard of it.

## Decision

1. **A record of its own, `fo/{id}`**, not a wider `p/` mark. The marks are read as a number in some ninety places, run out by themselves, and stay as they are. So nothing of the
   lake's format has to change before 1.0 to leave room for this.

        {"follower": "stock_to_shop", "table": "stock", "of": {…}, "to": "shop.stock", "at": 4120, "after": {"file": "…", "row": 1048576}, "run": 3}

   - `at`: the commit up to which everything was delivered. While `after` is there, the commit the first load reads the table as of.
   - `after`: the last row of the first load that was delivered, by the file it lies in and its place there; gone once the load is through, and then the changes past `at` follow.
   - `of`: which table it was (`store::Itself`). Another one under the name: the follower begins again, and its next run says so.
   - `run`: goes up by one each time it begins again. A batch of an older run is refused by the target.
2. **The target's copy wins.** A target with transactions keeps the same record beside the rows, written in the same transaction: a table `pondra_positions` with one row a
   follower. A run reads it first; the lake's record is what `pondra.positions` shows, and what a target that can't keep one goes by (files, a topic: at least once).
3. **Held rows.** A follower's `at` holds the log's trimming back as a Kafka group's offset does, for 7 days or two of its intervals, whichever is longer. Past that it stops and
   says so, since what it missed can't be told any more.
4. **Dropped with what it follows**, and by `DROP PIPELINE` or `ALTER … SET (since = 0)`; a clone of the lake starts with none, so a copy never sends what production sends.

## Consequences

- No change to the lake's files or records now. The kind comes with its first writer and that release's format number, as every new kind does (`docs/agents/new-kinds.md`).
- Set aside: an object in place of the number in `p/{name}`. Every reader of a mark would have to know both, for followers that are a handful among millions of marks.
- `docs/agents/invariants/` 690 is written with the code: a batch is applied only where its `run` is the target's own and its place is past the target's.
