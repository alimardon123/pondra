//! Stopping without dropping anything (ADR-039). A node told to stop (SIGTERM from a scheduler or
//! `pondra` scaling down, Ctrl-C, the program that started it ending) drains first:
//!
//! 1. it says it isn't ready (`GET /ready` answers 503; `GET /healthz` stays 200 while the process
//!    runs), so a load balancer stops sending it work, and waits `PONDRA_DRAIN_GRACE_SECS` (0) for
//!    one to notice;
//! 2. new requests are turned away with an answer a client retries elsewhere (HTTP 503 with
//!    `Retry-After`, on a kept-alive connection too; a new Postgres connection is refused, a new statement
//!    on an open one answered 57P01, simple, extended or a COPY; a new Flight call answered 57P01, on an
//!    open connection too; a new Kafka connection is closed at once, and an open one before its next request),
//!    except the cluster's own calls, which a leader's followers and a query's other nodes still need;
//! 3. requests in flight at every door that has them (HTTP, each Postgres statement, each Flight call until
//!    its stream is read, each Kafka produce and offset commit until its answer is written) finish, for up to `PONDRA_DRAIN_SECS` (30). Only those that came before the signal are waited for: a leader's
//!    followers keep sending it flushes until it steps down, and on a bucket one is always in flight,
//!    so waiting for none held a leader the whole 30 s (and a scheduler's kill came first). A transaction at work
//!    when the signal came (`txn::finishing`) is waited for too, and its statements are taken until it ends; one left
//!    idle is rolled back at the stop (ADR-079);
//! 4. then the leader checkpoints its catalog. Everything acknowledged was durable already
//!    (`--ack durable`) or is held by the followers (`--ack replicated`), so nothing waits on the
//!    bucket here;
//! 5. then the HTTP and Flight doors close (`close_door`, from `Held::stop`): an answer still being written goes
//!    out whole, for at most what is left of `PONDRA_DRAIN_SECS`, and the streams that never end by themselves (a
//!    commit feed, a watch, a live query) end there, their clients reconnecting to another node.
//!    Then a leader gives up its term, so the next leader takes over at once, and last the node waits until 250 ms
//!    after the doors began to close, for the last bytes hyper holds, once it took a connection (`last_bytes`).
//!
//! A restart in place to rejoin the cluster (`Node::rejoining`) answers its requests in flight first (`rejoin`), then closes
//! the HTTP door too (`close_door`, at most 1 s): the connections the node's halted tasks left open (a client's kept-alive
//! one) are closed or answered by the node that starts again, never answered 503 by the halted one.
//!
//! A connection is served on a task of its own, which a node's stop doesn't end: in a process that
//! goes on after the node stops (a library, a lake moved), one still writing past the bound stays up
//! on the old router until its client goes; a program's exit ends it, as before.
use crate::node_state::{Door, NodeState};
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

/// Drain: stop being ready, wait out the grace, then for the requests in flight and the transactions at work (bounded).
/// `also` counts the transactions at work (`txn::finishing`, ADR-079), read on each pass: the node's home lake's sessions,
/// which `Node::drain` gives. The node's state says what is in flight (`node_state::Drain`): a door asks it, never this
/// module. The row locks of its transactions are let go by the node after this (`Node::drain` in `node/run.rs`, which has
/// its home lake), not here.
pub async fn drain(node: &NodeState, also: impl Fn() -> usize) {
    let d = &node.drain;
    d.stop_begins();
    d.begin();
    tokio::time::sleep(crate::env::secs("PONDRA_DRAIN_GRACE_SECS")).await;
    let (start, most) = (tokio::time::Instant::now(), crate::env::secs("PONDRA_DRAIN_SECS"));
    *d.started.lock().unwrap_or_else(|e| e.into_inner()) = Some(start); // (the door's wait is what is left of `most`: `door_bound`)
    let left = d.settle_with(0, most, Duration::ZERO, &also, |_| {}).await;
    if left > 0 {
        eprintln!("stopping with {left} {} still running after {:?} (PONDRA_DRAIN_SECS)", requests(left), most);
    }
}

/// The most a restart to rejoin the cluster waits for its requests (`rejoin`): `PONDRA_REJOIN_DRAIN_SECS` (10), never past
/// 15 s, well under the lease (30 s), so a node that claimed the next term leads, and says so in its alive mark, before
/// anyone could take the term from it.
const REJOIN_AT_MOST: Duration = Duration::from_secs(15);

/// Before a node restarts to rejoin its cluster (`Lifecycle::restart`: it follows a newer term, leads the one it claimed,
/// or was fenced), its requests in flight answer first, as before a stop (rules 2 and 3): new ones are turned away with an
/// answer a client retries elsewhere, the cluster's own calls still taken (another member's shuffle reading this one's
/// pieces), for at most `PONDRA_REJOIN_DRAIN_SECS` (0: none, as a restart was before). A leader's death cost every member
/// the queries it was running, reads too, though nothing they needed was gone (11.11, Google Cloud, 11-30). `own` are the
/// requests the restart was asked from (`panics::own`), which can't answer before it. A restart doesn't wait for a load
/// balancer to notice (rule 1's grace): the node comes back at once. A node that only follows a newer leader waits
/// `PONDRA_FOLLOW_DRAIN_SECS` first (`cluster::Cluster::before_following`).
pub async fn rejoin(node: &NodeState, own: usize) {
    let bound = crate::env::secs("PONDRA_REJOIN_DRAIN_SECS").min(REJOIN_AT_MOST);
    if bound.is_zero() {
        return;
    }
    node.drain.begin();
    let say = |left: usize| eprintln!("restarting to rejoin the cluster once its {left} running request(s) and spread part(s) answer (at most {} s)", bound.as_secs_f64());
    let left = node.drain.settle(own, bound, Duration::ZERO, say).await;
    if left > 0 {
        eprintln!("restarting with {left} {} still running after {} s (PONDRA_REJOIN_DRAIN_SECS)", requests(left), bound.as_secs_f64());
    }
}

fn requests(n: usize) -> &'static str { if n == 1 { "request" } else { "requests" } }

/// How long `close_door` waits: what is left of the drain's `PONDRA_DRAIN_SECS`, a second when no drain ran (a
/// library's stop after a failure), nothing after a second signal.
fn door_bound(node: &NodeState) -> Duration {
    if node.drain.hurried.load(SeqCst) {
        return Duration::ZERO;
    }
    match *node.drain.started.lock().unwrap_or_else(|e| e.into_inner()) {
        Some(start) => crate::env::secs("PONDRA_DRAIN_SECS").saturating_sub(start.elapsed()),
        None => Duration::from_secs(1),
    }
}

/// Stops the node's doors taking connections, without waiting: a door that is open, or never opened, goes to `Closing`, so
/// every accept loop ends at `NodeState::closing` (the Postgres, Kafka and Flight loops too, of a node whose HTTP door
/// never opened). Returns whether the HTTP door was open. (`close_door` waits for the rest.)
pub fn shut_door(node: &NodeState) -> bool {
    let mut was_open = false;
    node.drain.door.send_if_modified(|door| {
        was_open = *door == Door::Open;
        let shut = matches!(*door, Door::Unopened | Door::Open);
        if shut {
            *door = Door::Closing;
        }
        shut
    });
    was_open
}

/// Closes the HTTP door (`Held::stop`, once the leader has checkpointed): the streams that never end by themselves end
/// (`Drain::endless`), and the answers being written go out whole. Returns once the door has closed or `door_bound` has
/// passed, with the moment the process may end, at the soonest: 250 ms after it began, which lets the last bytes hyper holds
/// reach the client, when the door took a connection (a library's, asked in its process, mostly takes none: its close took
/// 0.26 s for this wait alone). The caller waits that out last (`last_bytes`): a leader gives up its term first, as its
/// followers' writers wait for the next one from the moment the door is shut.
pub async fn close_door(node: &NodeState) -> Option<tokio::time::Instant> {
    let d = &node.drain;
    let started = tokio::time::Instant::now();
    let unopened = *d.door.borrow() == Door::Unopened;
    shut_door(node); // (its accept loops end whether or not its HTTP door opened)
    if unopened {
        return None; // (no door was opened: a node that failed to start, or a program with no HTTP door)
    }
    let bound = door_bound(node);
    let mut door = d.door.subscribe();
    let others = d.others.clone();
    let shut = tokio::time::timeout(bound, async {
        drop(door.wait_for(|d| *d == Door::Closed).await);
        while others.load(SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await; // (Flight's door: its connections closing, `Drain::serving`)
        }
    })
    .await
    .is_ok();
    if !shut {
        eprintln!("stopping with a door still open after {:?}", started.elapsed());
    }
    d.took.load(SeqCst).then(|| started + Duration::from_millis(250))
}

/// Waits until the moment `close_door` gave, unless a second signal came.
pub async fn last_bytes(node: &NodeState, until: Option<tokio::time::Instant>) {
    if let Some(until) = until.filter(|_| !node.drain.hurried.load(SeqCst)) {
        tokio::time::sleep_until(until).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_wait_ends_once_the_requests_but_its_own_answer_or_at_its_bound() {
        let node = NodeState::unhosted();
        let ten = Duration::from_secs(10);
        let t = tokio::time::Instant::now();
        assert_eq!(node.drain.settle(0, ten, Duration::ZERO, |_| panic!("nothing to wait for")).await, 0);
        assert_eq!(t.elapsed(), Duration::ZERO, "nothing in flight: at once");
        let (own, other) = (node.drain.busy(), node.drain.busy());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            drop(other);
        });
        let said = std::sync::Mutex::new(vec![]);
        let t = tokio::time::Instant::now();
        assert_eq!(node.drain.settle(1, ten, Duration::ZERO, |n| said.lock().unwrap().push(n)).await, 0, "the other answered; its own is not waited for");
        assert!(t.elapsed() >= Duration::from_secs(3) && t.elapsed() < Duration::from_millis(3100), "until the other answered: {:?}", t.elapsed());
        assert_eq!(*said.lock().unwrap(), vec![1], "said once, a second on, with one left");
        let stuck = node.drain.busy();
        let t = tokio::time::Instant::now();
        assert_eq!(node.drain.settle(1, ten, Duration::ZERO, |_| {}).await, 1, "one never answers");
        assert!(t.elapsed() >= ten && t.elapsed() < Duration::from_millis(10_100), "given up at the bound: {:?}", t.elapsed());
        rejoin(&node, 2).await;
        assert!(node.drain.draining() && !node.drain.busy().counted(), "a rejoin turns new requests away");
        drop((own, stuck));
    }

    /// `settle_with` also waits while its count is more than 0: until it drops to 0, and at the bound while it stays up.
    #[tokio::test(start_paused = true)]
    async fn settle_with_waits_for_what_else_the_stop_counts() {
        let node = NodeState::unhosted();
        let ten = Duration::from_secs(10);
        let also = std::sync::atomic::AtomicUsize::new(1);
        let t = tokio::time::Instant::now();
        let also_ref = &also;
        tokio::join!(
            async {
                assert_eq!(node.drain.settle_with(0, ten, Duration::ZERO, || also_ref.load(SeqCst), |_| {}).await, 0);
            },
            async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                also_ref.store(0, SeqCst);
            }
        );
        assert!(t.elapsed() >= Duration::from_secs(2) && t.elapsed() < Duration::from_millis(2100), "until the transaction ended: {:?}", t.elapsed());
        also.store(1, SeqCst);
        let t = tokio::time::Instant::now();
        assert_eq!(node.drain.settle_with(0, ten, Duration::ZERO, || also_ref.load(SeqCst), |_| {}).await, 1, "one never ends");
        assert!(t.elapsed() >= ten && t.elapsed() < Duration::from_millis(10_100), "given up at the bound: {:?}", t.elapsed());
    }

    /// `shut_door` moves a door that is open, or never opened, to closing without waiting, so its accept loops end; a door
    /// that is already closing isn't open, and a second call finds nothing to shut.
    #[tokio::test]
    async fn shut_door_stops_the_accept_loops_without_waiting() {
        let fresh = NodeState::unhosted();
        assert!(!shut_door(&fresh), "never opened: not open");
        assert!(futures::FutureExt::now_or_never(fresh.drain.closing()).is_some(), "its loops end");
        let open = NodeState::unhosted();
        open.drain.door_open();
        assert!(shut_door(&open), "it was open");
        assert!(futures::FutureExt::now_or_never(open.drain.closing()).is_some(), "its loops end");
        assert!(!shut_door(&open), "a second call finds it closing");
    }
}
