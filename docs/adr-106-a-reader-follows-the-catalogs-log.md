# ADR-106: a reader follows the catalog's log

Status: accepted 12-23 (read by L1 and L7), built and measured.

## Why
A node that reads a lake by the bucket alone is a `--reader` server with no leader to stream from, or any node with that lake attached.
Counted 12-23 on main (bucket 197 ms a write, 100 ms a read):
- first answer of a `--reader` server: 34 to 44 requests, 1.6 to 2.0 s (`pondra sql`: 8, 0.38 s);
- idle: **28 requests a second** for each such lake, all day: 22 are looks for log files that aren't there (SlateDB's reader probes 1, 2, 4 … 128
  ahead at every poll), the rest the next manifest and SlateDB's gc boundary. That is 72 million reads a month: $26 on R2, $29 on S3;
- a write into an attached lake answers up to 250 ms late, as it waits for that poll.

## What
Such a reader holds the catalog in memory, from the snapshot with the log after it, and moves on by the log alone. Every commit is in the log,
whoever wrote it: a leader, a one-off writer (ADR-098), a late node (ADR-105).

1. **A look is one request:** a GET of the log's next file (`last + 1`). When it is there its changes go in, in one step, and the look asks for the next 2, 4,
   8, 16 at once, until one isn't there. When it isn't there, nothing is new. Beside the second round it asks for the head of the file it held before: another file
   there (its ETag) means the lake was made again in the same place, and the state is read again (4). Looks that wait for one that runs share the next.
2. **"Not there" is proof only for 30 s after the log was listed.** The collector deletes a folded file a minute after it was written, on a bucket, so past that the
   number may have been written and taken away. The time runs from before the listing was sent to when the answer came, by the larger of the wall
   clock and the other one, which stands still while a machine sleeps. The minute is one constant (`slate::LOG_KEPT`) that the collector's floor and the
   reader's half of it are made from: it may never be made shorter while a lake has such readers.
3. **Past that, the look lists the log from `last` on.** `last` itself must be there as the same file (its ETag): the collector keeps the file at the
   replay point and all after it, in every release since 0.33 (SlateDB 0.16). The numbers must run on from it without a gap. Then the files listed are
   read, 16 at once, and laid in order. Anything else (a gap, a file gone before its GET, no `last`, another file under its number) and the state is
   read again (4). Writers' empty fences are never collected and a delete may fail, so the first number alone proves nothing.
   A lake in a folder, whose log files go after seconds and where a listing costs microseconds, is listed at every look.
4. **The state begins, and begins again,** from the newest snapshot and the log after it, or, where that can't be had (a leader under steady load writes none), from the
   store's own files read once (SlateDB's reader without its log, the manifest's replay point the mark) and the log after them. A state read again
   replaces the one held when it ends at the same file or after, or when the log was replaced (a lake made again in the same place). One that can't be
   had is asked for again after 1 s, then 2, 4, up to 30, and the log says so once. It says once, too, when no look has got through for 30 s: what is read
   since is the state held. A bucket that refuses the listings or the snapshot is an error at once: the store's files aren't opened then, as SlateDB asks for ever.
5. **`Kv::ahead` is a look now.** A write into an attached lake asks for one when its answer comes and its mark isn't in the view yet, and doesn't wait for the poll.
6. **A `--reader` node opens the lake beside its look at the terms**, as a guest that reads does.
7. **A catalog too big to hold as the lake is opened** (its snapshot's object over 16 MB, or none, and the store's files over 64 MB) is read by SlateDB's reader as before. What
   is held is counted in the node's memory (`Charged`); one that grows past the limits while it is held stays held until the node starts again, and is read again (4) whatever its size.

A node that follows a live leader's stream keeps SlateDB's reader: it asks the bucket nothing while the stream is up.
A guest that reads one statement keeps its one view: no look, no task.

## Not covered
The poll stays at 250 ms for a lake that nobody reads just now (4 GETs a second and a listing each half minute, about $4 a month). A lake nobody has read for a while could let its
state go. A follower's own view could follow the log the same way.

## Numbers
12-23, one machine, a simulated bucket (197 ms a write, 100 ms a read); before is main with ADR-098.

| | before | after |
|---|---|---|
| A `--reader` server with nobody leading, idle | 27.6 requests a second | 2.9 |
| A server with such a lake attached, idle | 29.1 | 7.2 (2.8 for the attached lake, the rest for its own) |
| First answer of a `--reader` server | 1.6 to 2.0 s, 34 to 44 requests | 0.55 s, 9 requests |
| Rows of an attached lake whose leader commits ten times a second, seen after | 255 ms (median), 635 ms (p99) | 90 ms, 311 ms |
| A one-row write into the attached lake | 0.79 s | 0.67 s |
| Memory of that `--reader` (300 tables of 60 columns) | 120 to 126 MB | 124 to 125 MB |
