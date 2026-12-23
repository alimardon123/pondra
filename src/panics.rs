//! A panic in a request is answered as an error, and the node stays up; a panic in the work the
//! node can't do without (committing, tiering, following the leader, the run log…) still stops it,
//! as before: a crashed writer restarts and reloads its state from the catalog.
//!
//! - **Doors** run each request in [`door`]: HTTP (`server::guard`), each Postgres statement, and
//!   each Kafka and Flight connection (its task: a panic ends that connection only); a query's
//!   request in [`work`], on the queries' runtime when another has run a while.
//! - **The node's own loops** are started with `NodeState::tasks`' `spawn_node(Vital::Stop, …)`: a panic in one stops
//!   the node.
//! - DataFusion's own tasks (a query's partitions) hand a panic back to the request that ran them.
use futures::FutureExt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use crate::clock::Instant;

/// Run a request of `node`'s: `Err` (the panic's message) if it panicked. It is counted in flight as it comes (its node
/// stopping waits for it: `drain.rs`), and the future holds no borrow of the node.
pub fn door<T>(node: &crate::node_state::NodeState, f: impl Future<Output = T>) -> impl Future<Output = Result<T, String>> {
    let (busy, depth) = counted(node); // (taken where the request came in: in its task, inside the door around it)
    caught(busy, depth, f)
}

tokio::task_local! {
    /// How many places in its node's count of requests in flight the work of this task holds: one for each counted
    /// [`door`] or [`work`] it runs inside (a query's request comes through both). A restart asked from inside a request
    /// doesn't wait for those (`drain::rejoin`).
    static HELD: usize;
}

/// The places in its node's count of requests in flight that the running task's request holds (`HELD`): 0 outside one.
pub(crate) fn own() -> usize { HELD.try_with(|n| *n).unwrap_or(0) }

/// A request's place in `node`'s count (`Drain::busy`), and the places held with it, the ones around it too.
fn counted(node: &crate::node_state::NodeState) -> (crate::node_state::Busy, usize) {
    let busy = node.drain.busy();
    let depth = own() + usize::from(busy.counted());
    (busy, depth)
}

/// `door`, with its place in its node's count of requests in flight already taken, and the places it holds (`HELD`).
async fn caught<T>(busy: crate::node_state::Busy, depth: usize, f: impl Future<Output = T>) -> Result<T, String> {
    let _busy = busy;
    HELD.scope(depth, AssertUnwindSafe(f).catch_unwind()).await.map_err(|p| crate::spawns::said(&*p))
}

/// Run a request on the runtime queries run on, as [`door`] does. Queries and the node's own work
/// (appends, commits, heartbeats, the commit stream) then never wait behind each other's tasks:
/// the OS shares the cores between two runtimes, where one ran a woken append only after every
/// query task ahead of it (a writer beside 400 dashboard clients landed 2,860 rows a second of
/// 22,000). A request runs where it came in while no other has run for [`LONG`]: the hop wakes a
/// parked thread each way, which cost pgbench's four clients, whose statements take a millisecond
/// or two, a sixth of their transactions. Its plan's partition tasks run on the queries' runtime
/// either way (`spawns::off_node`). Dropped, as when its client goes, it stops the work.
///
/// A `stoppable` request is one the node may stop for memory (`oom.rs`), where the node has a line to
/// stop it at: then it answers [`crate::oom::OOM`] and its future is dropped, its memory let go, and its
/// polls' allocations are counted to it (`oom::charge`), so the watch stops the one that grew the node. One whose commit is on
/// its way, or in, answers what that does instead, as whoever stops a statement hears it (`landing::unless`). A page (wasm32) has no
/// watch loop, so it watches each poll of one instead (`oom::polled`), and answers its own [`crate::oom::PAGE_OOM`].
/// Any other request is not wrapped, and runs where it came in or on the queries' runtime, as the others do.
pub fn work<T: Send + 'static>(node: &crate::node_state::NodeState, stoppable: bool, f: impl Future<Output = T> + Send + 'static) -> impl Future<Output = Result<T, String>> + Send + 'static {
    let (busy, depth) = counted(node); // (counted as it comes, as `door` counts it)
    let mark = crate::landing::Landing::inside(); // (as it comes too: its door's is around it, wherever it then runs)
    worked(busy, depth, mark, node.metrics.clone(), stoppable, node.one_runtime, f)
}

/// `work` for the rest of a stoppable request, `f`, once its answer was handed over (`query::told`): on the request's own mark, as
/// what it wrote before is in (a RETURNING's rows past 1 MB: a mark of its own knew of no commit, and a stop said 53200 of one).
pub fn rest<T: Send + 'static>(node: &crate::node_state::NodeState, f: impl Future<Output = T> + Send + 'static) -> impl Future<Output = Result<T, String>> + Send + 'static {
    let (busy, depth) = counted(node);
    worked(busy, depth, crate::landing::Landing::rest(), node.metrics.clone(), true, node.one_runtime, f)
}

/// `work`, with its place in its node's count of requests in flight already taken, the places it holds (`HELD`), and what its
/// commits on their way are counted on.
async fn worked<T: Send + 'static>(busy: crate::node_state::Busy, depth: usize, mark: std::sync::Arc<crate::landing::Landing>, metrics: std::sync::Arc<crate::metrics::Metrics>, stoppable: bool, one_runtime: bool, f: impl Future<Output = T> + Send + 'static) -> Result<T, String> {
    use futures::future::Either;
    use std::sync::atomic::Ordering::Relaxed;
    // (one loop, a page's one thread, runs no watch loop beside a request, so each poll of a stoppable one is watched:
    // `Machine::one_loop`, `oom::polled`)
    if let Some(line) = (stoppable && crate::machine::process().one_loop()).then(crate::oom::line).flatten() {
        return caught(busy, depth, crate::oom::polled(|| crate::machine::process().resident().unwrap_or(0), line, mark.clone(), Box::pin(crate::landing::within(mark, f)))).await?.map_err(|()| crate::oom::PAGE_OOM.to_string());
    }
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    struct Stop(u64, Option<tokio::task::AbortHandle>);
    impl Drop for Stop {
        fn drop(&mut self) {
            let mut running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
            match running.get_mut(&self.0) {
                // (stopped, its tasks end at their next poll, and until then they may still grow the node: their
                // last polls took the node over its line again after the stop, and the watch stopped the cheap
                // query beside it, by age: CI, 11-01)
                Some(r) if r.stopped && r.spawned() => r.left = Some(Instant::now()),
                _ => {
                    running.remove(&self.0);
                }
            }
            drop(running);
            if let Some(t) = self.1.take() {
                t.abort();
            }
        }
    }
    let id = NEXT.fetch_add(1, Relaxed);
    let stoppable = stoppable && crate::oom::line().is_some(); // (nothing could stop it otherwise)
    let f = REQUEST.scope(id, f); // (a first try in it finds its entry: `first_try`)
    // A request the node may stop is charged the memory its polls allocate (`oom::charge`): the watch stops the one that grew it.
    let used = stoppable.then(|| std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0)));
    let (f, handle) = match &used {
        Some(used) => {
            let (asked, handle) = futures::future::abortable(std::future::pending::<()>());
            (Either::Left(crate::landing::unless(mark.clone(), crate::oom::charge(used.clone(), f), asked.map(|_| ()))), Some(handle))
        }
        None => (Either::Right(crate::landing::within(mark.clone(), f).map(Some)), None),
    };
    let long = {
        let mut running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
        let long = running.first_key_value().is_some_and(|(_, r)| r.since.elapsed() >= LONG);
        running.insert(id, crate::oom::Running { since: Instant::now(), noted: crate::oom::seen(), stop: handle, mark, stopped: false, resting: false, used, left: None, first_try: None, metrics });
        long && !one_runtime // (the sim's member keeps it on its test's runtime: `Given::one_runtime`)
    };
    crate::oom::wake(); // (the watch looks now, once this request is in RUNNING: it may be one to stop)
    let mut stop = Stop(id, None);
    let out = if !long {
        caught(busy, depth, f).await
    } else {
        apart(caught(busy, depth, f), &mut stop.1).await
    };
    match out? {
        Some(v) => Ok(v),
        None => {
            // (the node stopped it for memory: `stop_one`)
            if let Some(r) = RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&id) {
                r.stopped = true; // (one that was asked while its commit was on its way too: what it spawned holds the next stop, `Stop`)
                crate::metrics::add(&r.metrics.stopped_for_memory, 1); // (a query answered 53200, on its node: a first try's stop isn't one)
            }
            Err(crate::oom::OOM.to_string())
        }
    }
}

/// Runs a request that has run a while (`work`) as `door` does, on the queries' runtime, with its abort handle in `stop`
/// before it runs, so the node can stop it there. One loop (a page's) has no such runtime: it runs the request in place.
async fn apart<T: Send + 'static>(f: impl Future<Output = Result<T, String>> + Send + 'static, stop: &mut Option<tokio::task::AbortHandle>) -> Result<T, String> {
    let Some(queries) = crate::spawns::queries_runtime() else { return f.await };
    let task = queries.spawn(f.boxed()); // (boxed, as every task is: `spawns::leaving`)
    *stop = Some(task.abort_handle());
    task.await.unwrap_or_else(|e| Err(format!("internal error: {e}")))
}

// The requests running through [`work`] in this process, by id (ids grow with time, so the first is the oldest): every
// node's, as the process has one memory watch, which stops the one that grew its memory whatever node it is on (`oom.rs`),
// and one queries' runtime, which a long one of any node sends the ones after it to (each says its node's counters).
static RUNNING: std::sync::Mutex<std::collections::BTreeMap<u64, crate::oom::Running>> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Is a request running through [`work`]: the watch has something to look at (`oom::start` waits on it).
pub(crate) fn running() -> bool {
    !RUNNING.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
}

/// Is a request the watch stopped still running, or work it spawned (a DataFusion task ends at its next poll): until
/// it has all ended, the memory is still its own (`oom::pick` stops no other meanwhile). A stopped request whose own
/// future and spawned work have ended leaves here, as one does whose spawned work runs past [`crate::oom::HOLD`] (a
/// blocking closure runs to its end). Only the watch's loop calls it, at each look.
pub(crate) fn stopping() -> bool {
    let mut running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
    running.retain(|_, r| r.left.is_none_or(|at| r.spawned() && at.elapsed() < crate::oom::HOLD));
    running.values().any(|r| r.stopped)
}

tokio::task_local! {
    /// The request running through [`work`] that this task's work is part of, by its id in `RUNNING`.
    static REQUEST: u64;
}

/// Runs `f`, the first try of work that can be tried again in a frugal session (`query::frugally`), so that when the
/// memory watch picks its request to stop, it stops this try alone: the try's future is dropped and its memory let
/// go, and the request runs on to its second try, which the watch stops whole. What the pool refuses
/// comes back as an error and is tried again there; what grows the node without asking the pool (a median's copies of
/// its groups' values) is stopped by the watch, and was answered 53200 with no second try (B50 under 2 GB, 10-31).
/// Outside a request the node may stop, and inside another first try, `f` runs as it is. Stopped, it returns once the
/// node's memory has come back under its line (`oom::come_back`): [`Stopped::Again`], and the request may be stopped
/// again; [`Stopped::Over`] if the memory stayed over it, and the request ends out of memory. A try that ended in a
/// way the caller tries again (`again`: the pool refused it) waits the same way, and is answered as it ended whether or
/// not the memory came back (it was tried again before the watch could stop it). (Refused by the pool at the line, the
/// median's first try ended on its own, and the watch stopped the request whole for that try's memory as its second try
/// began: harness scale, 11-01.)
///
/// While it waits, the request rests: the watch doesn't stop it, and stops another that grows the node. Only a try the
/// watch stopped holds every stop (`oom::pick`), and only until its future and the tasks it spawned have ended (at most
/// [`crate::oom::HOLD`]): until then the memory over the line is still its own. (A pool refusal held every stop for up to
/// 10 s, while a median beside it grew the node unwatched: audit 11-01 H5.)
pub async fn first_try<T>(f: impl Future<Output = T>, again: impl Fn(&T) -> bool) -> Result<T, Stopped> {
    let Ok(id) = REQUEST.try_with(|id| *id) else { return Ok(f.await) };
    let (f, handle) = futures::future::abortable(f);
    let mine = match RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&id) {
        Some(r) if r.stop.is_some() && !r.stopped && r.first_try.is_none() => {
            r.first_try = Some(handle);
            Some(r.holders()) // (what holds its counter before the try: the request alone, and work of its own)
        }
        _ => None,
    };
    let out = f.await; // (stopped, the try's future is dropped here, before the request goes on)
    let Some(before) = mine else {
        return out.map_err(|_| Stopped::Over); // (never stopped: only a registered try is)
    };
    let tried_again = out.as_ref().map_or(true, &again);
    let noted = match RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&id) {
        Some(r) => {
            r.first_try = None;
            r.resting = tried_again; // (its memory is going: the watch doesn't stop it for that)
            r.noted
        }
        None => usize::MAX,
    };
    if out.is_err() {
        // (the watch stopped it, and holds every stop while the try's tasks end, at their next poll)
        let since = Instant::now();
        let ending = || RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get(&id).is_some_and(|r| r.holders() > before);
        while ending() && since.elapsed() < crate::oom::HOLD {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        if let Some(r) = RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&id) {
            r.stopped = false;
        }
    }
    let back = !tried_again || crate::oom::come_back(noted).await;
    if let Some(r) = RUNNING.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&id) {
        r.resting = false; // (its try and the try's memory gone, or not coming back: the request may be stopped, whole)
    }
    match out {
        Ok(v) => Ok(v),
        Err(_) if back => Err(Stopped::Again),
        Err(_) => Err(Stopped::Over),
    }
}

/// How a [`first_try`] the memory watch stopped ended.
#[derive(Debug, PartialEq)]
pub enum Stopped {
    /// The node's memory came back under its line: the work may be tried again.
    Again,
    /// It stayed over it: the request is out of memory.
    Over,
}

/// Gives each request that started while the watch waited (no reading: `oom::seen` was `usize::MAX`) the
/// reading of the watch's look after it started, which the watch calls before any stop decision. The
/// others keep theirs. Only the watch's loop calls it: a request's `noted` is one reading, never a file read.
pub(crate) fn note(resident: usize) {
    for r in RUNNING.lock().unwrap_or_else(|e| e.into_inner()).values_mut() {
        if r.noted == usize::MAX {
            r.noted = resident;
        }
    }
}

/// Stops the request the watch chose (`oom::pick`), if one qualifies: its first try, if it is in one ([`first_try`]),
/// which it then runs again frugally; else the request, which is asked to stop once: its future is dropped and answers
/// [`crate::oom::OOM`], but for one with a commit on its way, which answers that. `None` if none qualified, else whether a first
/// try was what stopped.
pub(crate) fn stop_one(now: Instant, margin: usize) -> Option<bool> {
    let mut running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
    let id = crate::oom::pick(&running, now, crate::oom::seen(), margin)?;
    let r = running.get_mut(&id)?;
    // (until the stopped future is gone: `first_try` or the request's end. A commit on its way may take its time: the next look
    // may stop another request meanwhile, as this one's memory goes only with its answer)
    r.stopped = r.first_try.is_some() || !r.mark.lands();
    if let Some(first) = r.first_try.take() {
        first.abort(); // (as below, at its next poll)
        return Some(true);
    }
    if let Some(stop) = r.stop.take() {
        stop.abort(); // (heard at its next poll: the future is dropped there, `worked`)
    }
    Some(false)
}

/// How long a request runs before the ones after it go to the queries' runtime: under load a
/// query's time grows as the cores are shared, so dashboards beside writers pass it at once.
const LONG: std::time::Duration = std::time::Duration::from_millis(10);

/// `pondra_panic()`: a SQL function that panics, for the tests (`PONDRA_TEST_PANICS=1` only).
pub fn test_function(ctx: &datafusion::prelude::SessionContext) {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
    if crate::env::flag("PONDRA_TEST_PANICS") {
        let f = |_: &[ColumnarValue]| -> datafusion::error::Result<ColumnarValue> { panic!("pondra_panic() was called") };
        ctx.register_udf(create_udf("pondra_panic", vec![], DataType::Int64, Volatility::Volatile, std::sync::Arc::new(f)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // (a request that started while the watch waited has no reading: `note` gives it the watch's next one, and
    // keeps the others'; the entries are this test's own, with no stop, so no other test can stop them)
    #[test]
    fn a_request_that_started_unread_takes_the_watchs_next_reading() {
        let unread = crate::oom::Running { since: Instant::now(), noted: usize::MAX, stop: None, mark: Default::default(), stopped: false, resting: false, used: None, left: None, first_try: None, metrics: Default::default() };
        let read = crate::oom::Running { since: Instant::now(), noted: 5, stop: None, mark: Default::default(), stopped: false, resting: false, used: None, left: None, first_try: None, metrics: Default::default() };
        RUNNING.lock().unwrap().insert(u64::MAX - 1, unread);
        RUNNING.lock().unwrap().insert(u64::MAX, read);
        note(7 << 20);
        {
            let running = RUNNING.lock().unwrap();
            assert_eq!(running.get(&(u64::MAX - 1)).expect("the unread one").noted, 7 << 20, "the unread one takes the reading");
            assert_eq!(running.get(&u64::MAX).expect("the read one").noted, 5, "a read one keeps its own");
        }
        RUNNING.lock().unwrap().retain(|id, _| *id < u64::MAX - 1);
    }

    // (a restart asked from inside a request waits for the others in flight, never for the places its own holds: a query's
    // request holds two, its door's and its work's; `door` alone here, as `work` is seen by the memory watch's tests)
    #[tokio::test]
    async fn a_request_knows_the_places_it_holds_in_its_nodes_count() {
        let node = crate::node_state::NodeState::unhosted();
        assert_eq!(own(), 0, "outside a request");
        let held = door(&node, async { (own(), door(&node, async { (own(), node.drain.in_flight()) }).await) }).await;
        assert_eq!(held, Ok((1, Ok((2, 2)))), "a request inside another holds both places");
        node.drain.begin();
        assert_eq!(door(&node, async { own() }).await, Ok(0), "one that came once the drain began holds none");
    }

    // (one test, not two: the running requests are the process's, and a parallel test's stop would be
    // this one's to see)
    #[test]
    fn a_stop_takes_a_stoppable_request_and_answers_out_of_memory() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
        let node = crate::node_state::NodeState::unhosted();
        rt.block_on(async {
            let later = || Instant::now() + std::time::Duration::from_secs(2); // (a request that has run a second or more)
            let asked = tokio::spawn(work(&node, false, std::future::pending::<()>()));
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert_eq!(stop_one(later(), 0), None, "a request that may not be stopped is passed over");
            asked.abort();
            let stoppable = tokio::spawn(work(&node, true, std::future::pending::<()>()));
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert_eq!(stop_one(later(), 0), Some(false), "a stoppable request is stopped");
            assert_eq!(stoppable.await.expect("the task ends"), Err(crate::oom::OOM.to_string()));
            assert_eq!(stop_one(later(), 0), None, "a stopped request is not stopped again");
            assert_eq!(work(&node, true, async { 5 }).await, Ok(5), "a request that ends on its own answers");
            // A stopped request whose spawned work still runs holds the stop until that work has ended: the cheap
            // request beside it is not stopped meanwhile, and is once the work is done (and the memory still over).
            let cheap = tokio::spawn(work(&node, true, std::future::pending::<()>()));
            let (done, held) = tokio::sync::oneshot::channel::<()>();
            let grower = tokio::spawn(work(&node, true, async move {
                let used = crate::oom::counter().expect("a stoppable request's counter");
                tokio::spawn(async move {
                    let _used = used; // (as a DataFusion task holds it: `oom::TRACER`)
                    let _ = held.await;
                });
                std::future::pending::<()>().await
            }));
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            {
                let mut running = RUNNING.lock().unwrap();
                let first = running.values_mut().find(|r| r.stop.is_some()).expect("the cheap one");
                first.used.as_ref().expect("its counter").store(-(1 << 40), std::sync::atomic::Ordering::Relaxed); // (it freed, not grew)
                let last = running.values_mut().last().expect("the grower");
                last.used.as_ref().expect("its counter").store(1 << 40, std::sync::atomic::Ordering::Relaxed);
            }
            assert_eq!(stop_one(later(), 0), Some(false), "the grower is stopped");
            assert_eq!(grower.await.expect("the task ends"), Err(crate::oom::OOM.to_string()));
            assert!(stopping(), "its spawned work still runs: the stop holds");
            assert_eq!(stop_one(later(), 0), None, "the cheap one is not stopped for the grower's memory");
            drop(done);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert!(!stopping(), "its spawned work has ended: the grower has left");
            assert_eq!(stop_one(later(), 0), Some(false), "a stop now takes the cheap one, the one left");
            assert_eq!(cheap.await.expect("the task ends"), Err(crate::oom::OOM.to_string()));
            // One with a commit on its way isn't told that it was stopped: it answers what the commit does, and holds no
            // other's stop meanwhile. One that goes on to more after that commit is stopped there, once.
            for goes_on in [false, true] {
                let (put, landed) = tokio::sync::oneshot::channel::<()>();
                let writer = tokio::spawn(work(&node, true, async move {
                    let way = crate::landing::under_way().expect("not stopped yet");
                    landed.await.expect("the log answers");
                    way.landed();
                    if goes_on {
                        crate::landing::goes_on().await;
                    }
                    "written"
                }));
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                assert_eq!(stop_one(later(), 0), Some(false), "the writer is asked to stop");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                assert!(!writer.is_finished() && !stopping(), "its commit is waited for, and holds no other's stop");
                assert_eq!(stop_one(later(), 0), None, "asked once");
                put.send(()).expect("the writer waits for it");
                let answer = if goes_on { Err(crate::oom::OOM.to_string()) } else { Ok("written") };
                assert_eq!(writer.await.expect("the task ends"), answer);
            }
            // The rest of one whose answer was handed over stands as it did: its write is in, and a stop waits for its end.
            let on = node.clone();
            let handed = work(&node, true, async move {
                crate::landing::under_way().expect("not stopped yet").landed();
                crate::landing::ended();
                tokio::spawn(rest(&on, async {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    "its rows"
                }))
            });
            let handed = handed.await.expect("it is answered");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert_eq!(stop_one(later(), 0), Some(false), "the rest is asked to stop");
            assert_eq!(handed.await.expect("the task ends"), Ok("its rows"));
            // A request in a first try: the stop takes the try, the request goes on to its second, and a stop then
            // takes the request. A first try inside another isn't one of its own, and outside a request it just runs.
            let (tried, mut told) = tokio::sync::watch::channel(0);
            let twice = tokio::spawn(work(&node, true, async move {
                let first = first_try(async {
                    assert_eq!(first_try(async { 1 }, |_| false).await, Ok(1), "a try inside a first try runs as it is");
                    let _ = tried.send(1);
                    std::future::pending::<()>().await
                }, |_| false).await;
                let _ = tried.send(2);
                std::future::pending::<()>().await;
                first
            }));
            told.wait_for(|n| *n == 1).await.expect("the first try runs");
            assert_eq!(stop_one(later(), 0), Some(true), "a request in its first try: the try is stopped");
            told.wait_for(|n| *n == 2).await.expect("the request goes on after its first try");
            assert_eq!(stop_one(later(), 0), Some(false), "past its first try, the request is stopped");
            assert_eq!(twice.await.expect("the task ends"), Err(crate::oom::OOM.to_string()));
            assert_eq!(first_try(async { 7 }, |_| false).await, Ok(7), "outside a request, a first try just runs");
            // A first try that ends in a way its caller tries again (the pool refused it) is answered as it ended, once its
            // memory has gone, and its request may then be stopped whole, as after a stopped try.
            let (tried, mut told) = tokio::sync::watch::channel(0);
            let refused = tokio::spawn(work(&node, true, async move {
                let first = first_try(async { 8 }, |n| *n == 8).await;
                let _ = tried.send(1);
                std::future::pending::<()>().await;
                first
            }));
            told.wait_for(|n| *n == 1).await.expect("the first try ends");
            assert_eq!(stop_one(later(), 0), Some(false), "after a try tried again, the request is stopped whole");
            assert_eq!(refused.await.expect("the task ends"), Err(crate::oom::OOM.to_string()));
        });
    }
}
