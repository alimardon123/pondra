# ADR-077: A node restarts in place in every form, and a claimer leads beside its follower node

**Date:** 2026-12-19 · **Status:** accepted; part 1 built (the program restarts in place), part 2 built (a claimer
leads beside, and a follower follows beside) · **Builds on:** ADR-061 §5 (a library's node restarts in place), ADR-039 (stopping without dropping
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

## Part 2, as built

The order, for a member that wins a term (`won`, which calls `Cluster::beside`): the claim is won → the follow loop
stops following (no new turn, requests turned away, the view emptied: `stop_following`) → its mirror is stopped and awaited
(`stop_mirror`), so nothing more goes into the replica log → the host is told `Event::Beside(Beside::Lead(term))`
(`Lifecycle::hand_over`) → the old node's
door shuts and its claims say it is coming back (`Node::handing_over`) → the supervisor starts a node beside it through
its one start path, with the handover in its options (`Options::handover`): the claim (`Claims::hand`), the replica log,
and the lake's `Shuffles`, `Pages` and `Readings` adopted (`States::adopt`) → the new node serves, and the doors move to
it → the old node retires (`Node::retire`): its running requests and spread parts answer, at most
`PONDRA_FOLLOW_DRAIN_SECS`, then it halts. A handover is not a restart: it is not counted and has no pause.

- **Followers too.** A member that follows a newer term starts a node beside it that follows it (`Beside::Follow`), handed
  the replica log and the lake but no claim: the same order (`Cluster::beside` through `before_following`, after the
  `led_elsewhere` and bound checks), with no `Claims::hand`. The old node goes on telling the new leader what it reads
  until it halts (`tell`, `kept::retire`: at most `PONDRA_FOLLOW_DRAIN_SECS`, and no longer than it is busy). The sim's gap
  from a member's first following to the new leader's listing it and to its first served request
  (`sim::tests::a_follower_rejoins_beside_what_it_runs`, seeds 1-8): before, 1.5 s and 0.5 s idle, 21.6 s and 20.6 s with a
  20 s statement, 26.6 s and 25.6 s with a 20 s spread part; beside, the test asserts at most 2.5 s and 1.5 s for each.
  Measured on this branch (seeds 1-8, the same for Nothing, Statement and Part): listed after 1 s, serving at once.
- **At the leader's own address too** (2026-12-22). A leader killed and started again leads the next term at the address its
  followers know. They restarted in place at their next beat, cutting what they ran, and until then took the new term's
  commit stream for their own term's. A follower's stream now ends at the first frame of another term (`cluster::mirror`),
  which wakes its follow loop, and it follows beside as above (`a_follower_rejoins_beside_what_it_runs`, `back`).
- **Without asking its leader first** (2026-12-22). A new leader first asks each member for its copies of what the bucket may
  lack (`replica::recover`). The node beside a member gave them only once it had started, and that start asked first
  whether the leader answers: each waited for the other, for seconds on a slow bucket. It now follows the term its old node
  found, as it is (`Cluster::join`, `found`; invariant 517). A leader started again at its own address answers no beat
  before that either: a member whose beat waits there looks for the next term meanwhile (`Cluster::next`), and follows it
  while that leader still opens the lake, not once its lease on the old one is out.
- A start beside that fails gives the term's lock back (the claims say it is coming back), and the start in place after
  it takes the term back: a failure costs what a claim costs now (`PONDRA_TEST_FAIL_BESIDE` makes one for a test). A
  follower's failed start beside halts its old node at once, cutting its statements where today they'd drain, and then it
  restarts in place as today.
- A host that can't hand over (a guest, a page, a program whose file changed) restarts as before: `hand_over` is false.
- The old node's own trouble after the handover ends it alone (`Native.handed`): its stop is said and ignored, its
  restart unwinds the task that asked, and the host halts it once it is idle.
- `Readings` is adopted, so the new leader counts the old node's running statements: no feed over HTTP in process.
- `Shuffles` is adopted: a step of a job the old node made that reaches the new node (a later step, or one run again for
  a member stood in for) takes its pieces on the new node's tasks (`pieces::Pieces::take`). The job keeps only its folder
  and counters, so the old node halts on its own requests and parts, and no take is cut by its halt.
- SSD tier: the tier is not handed. A `Disk` holds its node's state and its watch is that node's task. The new node
  opens its own `Disk` on the same folder (P2b-1 keeps a live fetch's `.tmp`); a read of a file the other evicted falls
  back to the store (`cache.rs`: NotFound forgets the key), so the window costs a refetch of such a file and at most two
  caps. It lasts the retire: a few seconds, or up to `PONDRA_FOLLOW_DRAIN_SECS` while the old node runs a statement. On
  Windows a delete of a file the other has open fails, and the file waits for a later eviction. Accepted for that window.
- A host that calls its node in its own process (a library, a folder's server) has no backlog: while the new node
  starts, its requests are answered as during a start (`State::Starting`), as a restart answered them. The sim's members
  are reached as over their ports: a peer's call waits for the node that serves next while one starts (`sim::net`), and
  the test's own requests are told at once.
- One known race, harmless: a task of the old node that read `handed` false just before the hand-over may still ask a
  restart after it, which restarts the new leader once.
- A busy member claims as an idle one does. Before, a member running a statement for a second waited 3 s for another
  member to claim the term (running a spread part, 1 s), since its restart would have cut them; leading beside cuts
  neither, so that wait went. In the sim, from the leader's kill to the first commit through the member that claims:
  5.0 s idle, with a statement or a part, where they were 8.0 s and 6.0 s
  (`sim::tests::a_busy_member_takes_over_as_soon_as_an_idle_one`). Where its host can't hand over, a busy claimer
  restarts once its requests answer, at most `PONDRA_REJOIN_DRAIN_SECS` (`drain::rejoin`).
