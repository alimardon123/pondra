# ADR-200: a database stays up for what runs in it, and a clone's feeds wait

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-030 and ADR-032 (a folder of lakes, one node a database),
ADR-026 (views fed by a topic) · **From:** the team workflow design's W18

## Context

`pondra serve --lakes FOLDER` stops a database's node once nobody has used it for ten minutes, so a database nobody uses costs
nothing. It looked at two things: the connections and requests, and the rows not yet tiered. A database with an hourly task and no
client was stopped too, and its task never ran again until somebody happened to ask that database something. A view fed by a Kafka
topic stopped reading the same way. And after a restart of the server neither ran at all until the first request. Nothing said so.

`pondra serve --idle-exit` had met half of this: it kept a node up for a task on a schedule, and not for a feed.

A clone had the other half of the problem. A view fed by a topic came to it as a plain table, with no word of it: its rows stood still,
`CREATE OR REPLACE` was needed to have a feed again, and that one read the topic from its start. A restored backup did the opposite:
its tasks were suspended, and its feeds read on beside the database it was copied from.

## Decision

1. **One question, asked in one place.** `idle::waits(lake)` names the first thing of a lake that runs only while a node of it does: a
   task on a schedule, a view fed by a topic, a view its maker put on the clock (a cron schedule, or a pace for one whose answer changes
   with no commit here, by `now()` or another lake's table). Not a suspended one, and not what follows a commit (a view kept from
   each write, a task after another): with no node there is no commit. A view that reads `now()` and was given no schedule doesn't count
   either: it catches up when a node next runs, and one such view would keep a start-on-request node up for good. A new kind of thing
   that runs by the clock, or from outside, joins that function.
2. **Both idle stops ask it** (`idle::Work::left`): `--idle-exit`, and the server of a folder of lakes, which asked its node's `/stats`
   over HTTP before. The log says once which thing keeps the node up.
3. **The server starts such databases itself**, as it starts: it reads each database's catalog once, one after another, beside its
   doors. An UNDROP DATABASE has the one it brings back looked at. Every ten minutes the server looks again at those that stay up,
   whose node failed, or whose look failed, and starts what isn't running. No catalog is read on a schedule for a database nothing
   waits for. A server of readers (`--reader`) does none of this: readers run no task and no feed.
4. **Two servers at one folder each keep a node of it.** One leads, and the other follows: a feed's partitions are shared out, and the
   follower takes over when the leader's machine goes. A follower with `--idle-exit` still ends as before: whoever starts nodes on
   request keeps one, not all.

5. **A feed can be suspended**: `ALTER MATERIALIZED VIEW v SUSPEND | RESUME`, as a view on a schedule and a task can. Its place in the
   topic is its offsets, which commit with its rows, so RESUME goes on after the last record it took. `RESUME FROM EARLIEST | LATEST` lets
   that place go, and is refused (55000) for a feed that is reading: one of its appends may be on its way. The rows it has stay.
6. **Nothing in a copy reads from outside on its own.** A clone takes its base's feeds suspended, with their offsets, and says so, as it
   does its tasks. So do a clone of some schemas, a restored backup, and a feed made in a branch. A branch's REFRESH brings a feed's
   offsets with its rows, or a RESUME after it would read some records again, and is refused (55000) where the branch's topic or query is
   another than the base's now. A view that comes without its rows (`DATA false`, or one the branch's maker may not read) comes without
   its place, and starts where it was made to start. The branch has none of its base's secrets, so a topic behind a sign-in needs one made there first.
7. **`pondra.flows` lists feeds** (kind `topic`), with `suspended`.
8. **Format 41** (`format::HELD_FEEDS`), moved to only when a feed is first suspended, or cloned: a node from before would skip the
   word and read the topic.

## What it costs

A database with a task on a schedule now holds its node's memory for as long as the server runs. That is what the task asked for.
`ALTER TASK … SUSPEND` lets it go. A clone's tasks are suspended already, and its views on the clock don't count (they catch up when it is
next used), so a hundred branches of a database still stop.
The start reads each catalog once, in the background.

## Not chosen

- **Wake a database at its next tick and stop it between.** It would save memory for a nightly task. A feed has no next tick,
  and the server would have to know each schedule while its database sleeps. It can be added behind the same question.
- **A mark in the bucket for the databases to start.** The start would read one object, not each catalog, and every path that
  makes, suspends or drops a task would have to keep it right.

- **A clone's feed left out, and named in a notice.** That needs its statement by hand, and loses its place.
- **RESUME FROM EARLIEST that empties the view first.** A word that resumes should not delete rows. `CREATE OR REPLACE` does it.

Left for later: a feed's place says which Kafka cluster it is in (the ledger's X5). Until then, a view resumed after its address was pointed at another
cluster goes on at the same numbers there: resume it `FROM EARLIEST` or `FROM LATEST`.

## Checks

`feeds::tests::a_feed_suspended_keeps_its_place_and_a_clones_waits`. `harness.py server`: "a clone's feed waits,
suspended, with its rows; resumed, it goes on from its base's place in the topic".

`node::tests::what_runs_only_while_a_node_does_keeps_it_up` asks the question for each kind. `harness.py server`: "a database with a task on
a schedule isn't stopped when idle, and starts with the server; its task suspended, it stops". `harness.py`'s idle-exit check c.
