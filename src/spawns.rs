//! What the node starts, and what ends with it (redesign step 5, piece 7). A node's tasks are its [`Tasks`]
//! (`NodeState::tasks`), started two ways, each saying whose work it is: the node's own ([`Tasks::spawn_node`], vital or
//! not: [`Vital`]) or a request's ([`Tasks::spawn_as`], as a [`Carry`]: its caller's, or a door's connection), and on the
//! queries' runtime the same ([`Tasks::aside`]). A node's stop ends them all ([`Tasks::abort_all`], ADR-061 §4). Also here:
//! the memory watch's thread ([`alone`]), a close the stop must not cut ([`untracked`]) and the runtimes ([`runtime`]).
//! Every floor starts its tasks here, so it is the base's. The requests' half (a door's panic answered as an error, the
//! memory watch's stops) is `panics.rs`'s, in the engine. A loop that serves a node's or a lake's state, with no node in
//! hand, is that state's ([`Loops`]): it ends as the state goes.
use futures::FutureExt;
use std::future::Future;
use std::panic::AssertUnwindSafe;

/// Start a loop that must keep its pace whatever the queries do (the memory watch) on a thread of its own: on the
/// node's runtime, a query's partitions busy on every core held its timer back past the moment it had to look (the
/// hot memory-line check passed its line now and then). It is the process's, not a node's (`oom::Watch`): no node's
/// stop ends it, as a node's [`Tasks`] are ended.
pub fn alone<T: Send + 'static>(f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        static R: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        let watch = R.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread().worker_threads(1).max_blocking_threads(1).thread_name("pondra-watch").enable_all().build().expect("a runtime")
        });
        watch.spawn(f)
    }
    #[cfg(target_arch = "wasm32")]
    tokio::task::spawn(f) // (a page has one loop, and the watch runs on it)
}

/// The queries' runtime: made when first asked for, with a thread a core, as [`runtime`] makes them.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn queries() -> &'static tokio::runtime::Runtime {
    static R: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    R.get_or_init(|| {
        runtime().thread_name("pondra-query").build().expect("a runtime")
    })
}

/// A query's partition task (DataFusion's, spawned where its query runs: `oom`'s tracer) run on the queries' runtime when
/// it was spawned on another multi-threaded one (the node's): there, it is only a wait for that task, which ends with it
/// (DataFusion ends its task when its stream goes) and whose panic is its own. A query alone runs where its request came
/// in (`panics::work`: it hops only when another has run a while), and its partitions' polls, each up to seconds of CPU,
/// held the node's own runtime then: on 2 vCPUs a leader running TPC-DS q23 at SF10 answered no heartbeat for 12 s, and
/// its followers took its term (12-02, Google Cloud). Here the OS shares the cores between the two runtimes, as it does
/// for a request that hopped. A runtime of one thread (a test's, the sim's members') keeps its work: its time may be paused.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn off_node<T: Send + 'static>(f: futures::future::BoxFuture<'static, T>) -> futures::future::BoxFuture<'static, T> {
    let here = tokio::runtime::Handle::try_current();
    if !here.is_ok_and(|h| h.runtime_flavor() != tokio::runtime::RuntimeFlavor::CurrentThread && h.id() != queries().handle().id()) {
        return f;
    }
    struct Ends(tokio::task::AbortHandle); // (the task, ended when its wait is dropped: a stopped query's partitions stop too)
    impl Drop for Ends {
        fn drop(&mut self) { self.0.abort() }
    }
    let task = queries().spawn(f);
    let ends = Ends(task.abort_handle());
    async move {
        let _ends = ends;
        match task.await {
            Ok(v) => v,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()), // (DataFusion hands it to the query, as before)
            Err(_) => std::future::pending().await, // (cancelled: the process is ending)
        }
    }
    .boxed()
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn off_node<T>(f: futures::future::BoxFuture<'static, T>) -> futures::future::BoxFuture<'static, T> {
    f // (a page has one loop)
}

/// A runtime as the node's are made (`main.rs`'s and the queries'): Linux's main stack on every
/// thread, 8 MB (invariant 195), and few blocking threads, each gone after a second idle. On a
/// local lake every file read and write is a blocking task; under small steady commits they come
/// often enough that no thread of the pool ever sat idle a second, so it stayed at the most it had
/// ever needed at once (about 90 on 4 cores), and each thread's heap kept what its work had used: a
/// node grew 2–5 MB a minute (the 24-hour soak) while what it held stayed at 80–90 MB. With four a
/// core, 16 at least, it levels off, and TPC-H reads files as fast (`harness.py memory`). Windows
/// keeps tokio's 512: there a child's pipes are read on blocking threads (each Python worker
/// holds one), and a cap could leave none for files.
#[cfg(not(target_arch = "wasm32"))]
pub fn runtime() -> tokio::runtime::Builder {
    let most = crate::env::value("PONDRA_BLOCKING_THREADS");
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all().thread_stack_size(8 << 20).thread_keep_alive(std::time::Duration::from_secs(1)).max_blocking_threads(most);
    b
}

/// Start a task the node's stop must not end (its list's `abort_all`), which ends by itself: a catalog's close, or a guest's
/// open that closes after (`node.rs`). Cut midway, a close leaves its flush half done and an open its reader's poller
/// running for ever. (Also one that ends by itself, soon, and serves no node: a Python worker's error reader, which ends
/// as its worker does, or a provider's keys fetched once.)
pub fn untracked<T: Send + 'static>(f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
    tokio::spawn(f)
}

/// The loops that serve a state with no node in hand (a node's sessions' reaper, a lake's Python's), kept by that state
/// and ended as it goes (`Drop`), as a node's tasks end with its stop: the lake goes with its node, and its states with
/// it. A loop holds its state weakly (a strong hold would keep it, and the loop, for ever). Each runs as nobody (no
/// principal, not the node's: it reads no table), and its panic is its own.
#[derive(Default)]
pub struct Loops(std::sync::Mutex<Started>);

impl Loops {
    /// Starts `f`, ended when this list goes, if it hasn't ended by itself.
    pub fn spawn<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) {
        let t = tokio::spawn(f);
        self.0.lock().unwrap_or_else(|e| e.into_inner()).track(t.abort_handle());
    }
}

impl Drop for Loops {
    fn drop(&mut self) { self.0.get_mut().unwrap_or_else(|e| e.into_inner()).end() }
}

/// What a list started and hasn't seen end (a node's [`Tasks`], a state's [`Loops`]).
#[derive(Default)]
struct Started {
    tasks: Vec<tokio::task::AbortHandle>,
    /// How many before the finished ones are let go: twice what was left last time, so a task costs
    /// O(1) on average however many stay running (1,000 connections open).
    prune_at: usize,
    /// Has it ended (`end`)? Then a task it is given from now on ends at once: what is stopped starts nothing more.
    ended: bool,
}

impl Started {
    fn track(&mut self, t: tokio::task::AbortHandle) {
        if self.ended {
            return t.abort(); // (a task its node starts as it stops, a log writer a failing statement starts, say: `end`)
        }
        if self.tasks.len() >= self.prune_at {
            self.tasks.retain(|h| !h.is_finished());
            self.prune_at = 64.max(2 * self.tasks.len());
        }
        self.tasks.push(t);
    }

    /// Ends every one but the task asking, and every one it is given from now on. (On a page a task has no id, and the one
    /// asking is the page's own call, not a task: every one ends.) A task started after the end ran on for ever: a
    /// statement that failed as its node stopped (at a crash point) started its log writer then, which waits for lines
    /// holding its lake, and the lake its catalog's files, so a process that stopped node after node ran out of files.
    fn end(&mut self) {
        self.ended = true;
        #[cfg(not(target_arch = "wasm32"))]
        let me = tokio::task::try_id();
        for t in std::mem::take(&mut self.tasks) {
            #[cfg(not(target_arch = "wasm32"))]
            if Some(t.id()) == me {
                continue;
            }
            t.abort();
        }
    }
}

/// A panic's message.
pub fn said(p: &(dyn std::any::Any + Send)) -> String {
    if let Some(r) = p.downcast_ref::<crate::lifecycle::Restarting>() {
        return r.to_string(); // (57P03: a request that met a node restarting in place asks again)
    }
    let m = p.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| p.downcast_ref::<String>().cloned());
    format!("internal error: {}", m.unwrap_or_else(|| "a panic".into()))
}

tokio::task_local! {
    /// Set around the node's own work, which no request asked for ([`as_node`]: a loop of the node's, a task's tick).
    static NODE: ();
}

/// `f` as the node's own work: with no principal set, rights take it for the node's (`auth::Principal::node`), and work
/// with neither is refused and sees nothing. A spawned task keeps no task-local, so [`Tasks::spawn_node`] sets it.
pub async fn as_node<F: Future>(f: F) -> F::Output { NODE.scope((), f).await }

/// Is this the node's own work ([`as_node`])?
pub fn node_work() -> bool { NODE.try_with(|_| ()).is_ok() }

/// Whether a panic in the node's own task stops the node ([`Tasks::spawn_node`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Vital {
    /// A loop the node can't do without (committing, tiering, following the leader, an accept loop): its panic stops it.
    Stop,
    /// Work whose panic is its own (a sweep's round, a cache's fetch): the task ends, the node goes on.
    Own,
}

/// Whose work a task a request starts is, carried into it ([`Tasks::spawn_as`]): a spawned task keeps no task-local, so
/// what it would read of its caller (its principal, its session) is captured here when it is started, and set again
/// around it. `auth` makes them: the caller's (`auth::Carried`), or a door's connection (`auth::Door`), which sets each
/// request's principal itself.
pub trait Carry: Send + 'static {
    /// `f`, run as whoever this says.
    fn carry<F: Future + Send + 'static>(self, f: F) -> impl Future<Output = F::Output> + Send + 'static
    where
        F::Output: Send;
}

/// What a node started, so its stop ends it all (ADR-061 §4: the runtime outlives the node, and a loop left on it would go
/// on writing its lake). Its two ways to start a task say whose work it is, and the compiler checks every site says one.
/// A clone is the same list (a loop that starts tasks of its own keeps one).
#[derive(Clone)]
pub struct Tasks {
    life: crate::lifecycle::Life, // (what a vital panic stops: the node's host's, or a page's member)
    started: std::sync::Arc<std::sync::Mutex<Started>>,
    /// Does its work all stay on the runtime it runs on, none of it started on the queries' runtime (`Given::one_runtime`)?
    one_runtime: bool,
}

impl Tasks {
    /// What a node with this lifecycle starts: nothing yet.
    pub fn new(life: crate::lifecycle::Life) -> Tasks { Tasks { life, started: Default::default(), one_runtime: false } }

    /// The same, its work all kept on the runtime it runs on when `one` (`Given::one_runtime`: the sim's member).
    pub(crate) fn kept_on_one_runtime(self, one: bool) -> Tasks { Tasks { one_runtime: one, ..self } }

    /// Start the node's own work (no request asked for it), as [`as_node`]. A panic in it stops the node (its lifecycle's
    /// `stop`) when `vital` is [`Vital::Stop`], and ends only the task otherwise.
    pub fn spawn_node<T: Send + 'static>(&self, vital: Vital, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        let (f, life) = (as_node(f), self.life.clone());
        self.track(|| tokio::spawn(async move {
            match AssertUnwindSafe(f).catch_unwind().await {
                Ok(v) => v,
                Err(p) => {
                    // (a library's node restarting in place unwinds the task that asked for it, and its supervisor has been
                    // told already: that is no stop. Otherwise the node stops; in a library `stop` returns and the panic
                    // unwinds on)
                    if vital == Vital::Stop && p.downcast_ref::<crate::lifecycle::Restarting>().is_none() {
                        life.stop(format!("a panic in the node's own work: {}", said(&*p)));
                    }
                    std::panic::resume_unwind(p)
                }
            }
        }))
    }

    /// Start work a request asked for, as `who` (its caller, or a door's connection): its panic is its own, never the
    /// node's.
    pub fn spawn_as<T: Send + 'static>(&self, who: impl Carry, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        self.track(|| tokio::spawn(who.carry(f)))
    }

    /// Start work that reads and writes as queries do (a view running its query again) on the queries' runtime, as `who`
    /// ([`Node`], or a request's caller): appends and commits never wait behind it (invariant 231). Its panic is its own,
    /// as a request's is.
    pub fn aside<T: Send + 'static>(&self, who: impl Carry, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        let (f, one_runtime) = (who.carry(f), self.one_runtime);
        self.track(move || {
            #[cfg(not(target_arch = "wasm32"))]
            let task = if one_runtime { tokio::task::spawn(f) } else { queries().spawn(f) }; // (the sim's member: on its test's runtime)
            #[cfg(target_arch = "wasm32")]
            let task = {
                let _ = one_runtime; // (all its work is on its one loop anyway)
                tokio::task::spawn(f) // (a page has one loop, and no queries' runtime: the work runs on it)
            };
            task
        })
    }

    /// The node's own work `f` run on the queries' runtime ([`aside`](Tasks::aside)), waited for here: its panic is its
    /// caller's, so a [`Vital::Stop`] loop stops the node as before. For work that keeps cores busy a while (a tiering
    /// round's sort and merge of a million rows): on the node's runtime it held back every request it serves, a key
    /// lookup 20-560 ms for the 3 s after a 2M-row upsert (p99 140-280 ms on GCP), 0.7 ms with tiering off.
    pub async fn apart<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) -> T {
        match self.aside(Node, AssertUnwindSafe(f).catch_unwind()).await {
            Ok(Ok(v)) => v,
            Ok(Err(p)) => std::panic::resume_unwind(p),
            Err(_) => std::future::pending().await, // (ended with its node, as the caller is: `abort_all`)
        }
    }

    /// Starts what `start` spawns, kept to end with the node, unless the list has ended (`abort_all`): then nothing is spawned,
    /// so none of it runs, not a first poll on another worker before its abort (a keep-alive would send one mark after its
    /// node gave its term back: 11-29 audit L3). Its handle then says it was cancelled, as an aborted task's does.
    fn track<T: Send + 'static>(&self, start: impl FnOnce() -> tokio::task::JoinHandle<T>) -> tokio::task::JoinHandle<T> {
        let mut started = self.started.lock().unwrap_or_else(|e| e.into_inner());
        if started.ended {
            let none = tokio::task::spawn(std::future::pending::<T>()); // (a handle, of a task that does nothing: aborted)
            none.abort();
            return none;
        }
        let t = start();
        started.track(t.abort_handle());
        t
    }

    /// Ends every task this node started, but the one asking, and every one it starts from now on (`Node::stop`, before its
    /// catalog closes and its term is given back: a keep-alive left running would mark it alive again). Each start of a
    /// node is a new list (`NodeState`), so nothing that ends here is started again on it; what must outlive the end, a
    /// catalog's close, runs untracked (`node::run::Held::stop`).
    pub fn abort_all(&self) { self.started.lock().unwrap_or_else(|e| e.into_inner()).end() }
}

/// The node's own work, as a [`Carry`] ([`Tasks::aside`] of a view's run): [`as_node`].
pub struct Node;

impl Carry for Node {
    fn carry<F: Future + Send + 'static>(self, f: F) -> impl Future<Output = F::Output> + Send + 'static
    where
        F::Output: Send,
    {
        as_node(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    /// A node's list, once ended, starts nothing more: whichever way a task is started after `abort_all`, it never runs,
    /// and its handle says it was cancelled. (A log writer started then held its lake for the rest of the process.) On
    /// several workers, and the queries' runtime, where a task spawned and only then aborted could run its first poll on
    /// another worker first (11-29 audit L3): asked 200 times each way.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_task_started_after_its_node_ended_its_tasks_never_runs() {
        let tasks = Tasks::new(crate::lifecycle::unhosted());
        let ran = Arc::new(AtomicUsize::new(0));
        let counted = |ran: &Arc<AtomicUsize>| {
            let ran = ran.clone();
            async move {
                ran.fetch_add(1, SeqCst);
                std::future::pending::<()>().await
            }
        };
        let before = tasks.spawn_node(Vital::Own, std::future::pending::<()>());
        tasks.abort_all();
        assert!(before.await.unwrap_err().is_cancelled(), "a task started before the end ends with it");
        for _ in 0..200 {
            let after = [tasks.spawn_node(Vital::Stop, counted(&ran)), tasks.spawn_as(Node, counted(&ran)), tasks.aside(Node, counted(&ran))];
            for (way, task) in ["spawn_node", "spawn_as", "aside"].into_iter().zip(after) {
                let ended = tokio::time::timeout(std::time::Duration::from_secs(5), task).await.unwrap_or_else(|_| panic!("{way}: a task started after the end ran on"));
                assert!(ended.unwrap_err().is_cancelled(), "{way}: a task started after the end ends at once");
            }
        }
        assert_eq!(ran.load(SeqCst), 0, "none of them ran");
        assert!(tasks.started.lock().unwrap().tasks.is_empty(), "an ended list keeps none");
    }

    /// A query's partition task (DataFusion's) runs on the queries' runtime wherever its query runs: a poll of it that
    /// holds its thread 2 s (a big join's build on 2 vCPUs) holds back none of the node's work. On one worker, which such a
    /// poll held for its whole length (a leader's heartbeats waited behind TPC-DS q23, 12-02). Its panic still comes back
    /// to its query, and a query that goes stops it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_querys_partition_tasks_never_hold_the_nodes_runtime() {
        use datafusion::common::runtime::SpawnedTask;
        use std::time::{Duration, Instant};
        crate::oom::trace();
        let t0 = Instant::now();
        let busy = SpawnedTask::spawn(async {
            std::thread::sleep(Duration::from_secs(2)); // (one poll that keeps its thread)
            std::thread::current().name().map(String::from)
        });
        let node = tokio::spawn(tokio::time::sleep(Duration::from_millis(50))); // (the node's own work: a heartbeat's answer)
        node.await.unwrap();
        assert!(t0.elapsed() < Duration::from_secs(1), "the node's work waited {:?} behind a query's partition", t0.elapsed());
        assert_eq!(busy.join().await.unwrap().as_deref(), Some("pondra-query"), "it ran on the queries' runtime");

        let failed = SpawnedTask::spawn(async { panic!("a partition's own panic") }).join().await;
        assert!(failed.unwrap_err().is_panic(), "its panic comes back to its query");

        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();
        let stopped = SpawnedTask::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            r.fetch_add(1, SeqCst);
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stopped); // (its query went)
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(ran.load(SeqCst), 0, "a query that goes stops its partitions on the queries' runtime too");
    }
}
