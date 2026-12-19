# ADR-077: A node restarts in place in every form, and a claimer leads beside its follower node

**Date:** 2026-12-19 · **Status:** accepted; part 1 built (the program restarts in place), part 2 next (a claimer
leads beside) · **Builds on:** ADR-061 §5 (a library's node restarts in place), ADR-039 (stopping without dropping
anything), step 11's plan §5 (lead in place, L1's call 12-19)

## Context

A node that must rejoin its cluster (it claimed the next term, a newer leader leads, it was fenced) started again. A
library's node, each database of a folder of lakes and each sim member did that in their process
(`node::kept::supervise`); the program ran its binary again (exec). Exec cut everything the node ran: its requests and
spread parts got `PONDRA_REJOIN_DRAIN_SECS` (10 s) to answer, and a claimed term had no serving leader for that drain
plus the new process's start, so every write waited. On Google Cloud (3 nodes, TPC-H SF10) q9 with its leader killed at
0.3 of its run took 12.1 to 32.8 s, and at 0.7 25.8 to 29.7 s, against 7.4 to 8 s spread.

## Decision

1. **One supervisor for every form.** The program's node is kept by `kept::supervise` too (`Host::program`): a restart
   halts it and starts it again in this process, after its requests answer and its HTTP door closes (a connection a
   client kept alive is then closed, or answered by the node that starts again, never 503 by the halted one). It never
   gives up restarting, as exec didn't (a library still gives up after five in a minute). A failure ends the program
   with its reason, exit 1. Exec stays for two cases: a guest (`pondra sql`'s node), and a program whose executable file
   changed since it started (an upgrade put another binary there: `Exe::changed`, its length, time and inode), whose
   restart must run the new one.
   The doors' ports are the host's, bound once (`node::Ports`: `pondra serve` and a library bind them before the node
   joins its cluster, a port given as 0 made the real one): each start serves a clone of each socket and its accept loop
   ends as its node's door closes, so a connection that comes between two starts waits in the backlog and the next start
   answers it, never refused. A final stop lets them go first. A stream that never ends by itself (`/watch`, Flight's log
   stream, `/live`) ends as its node's door closes, and its client resumes on the next start, as when a node goes.
2. **A claimer leads beside its follower node** (part 2). Every leader-only piece is decided once, at a node's start
   (the catalog's writer, the sequencer, the replica recovery, the leader's loops), so the running node never changes
   role: the claimer's supervisor starts a second node in the process that leads the claimed term through the one start
   path, handed the claim (its lock file), the replica log, the shuffles and what the old node's statements read. Once
   it serves, the doors move to it; the old node takes no new statement (its catalog no longer moves), finishes what it
   runs, at most `PONDRA_FOLLOW_DRAIN_SECS` and no longer than it is busy, and halts.

## Consequences

- The program's takeover by restart in place costs the supervisor's first pause (0.5 s) and the door's close (at most
  1 s): the harness's `fence` takeover went 8.3 to 8.9 s. Part 2 takes the claimer's restart away altogether.
- What exec cleaned up (a task that never ends, memory a halt leaves) now stays in the process: the supervisor's halt
  ends the node's tasks, and the gate counts tasks and RSS over 20 restarts in place.
- Rejected: promoting the running node to leader (every leader-only piece made switchable: the catalog's store and
  writer, the App's sequencer and log, the member's term, a new start and stop for each loop); counting the parts that
  arrive during a claimer's drain (no serving leader for up to 10 s).
