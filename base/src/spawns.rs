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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// `work`, a statement's work on the CPU that others of its kind go on beside, in a task of its own: as a plan's partition
/// tasks run (`oom`'s tracer), so on the queries' runtime and its memory the statement's. In place on a page, which has one
/// loop. Its panic is its caller's, and a caller that goes takes work that hasn't begun with it.
pub async fn on_a_core<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> anyhow::Result<T> {
    match crate::machine::process().one_loop() {
        true => Ok(work()),
        false => Ok(datafusion::common::runtime::SpawnedTask::spawn(async move { work() }).join_unwind().await?),
    }
}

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
        watch.spawn(f.boxed())
    }
    #[cfg(target_arch = "wasm32")]
    tokio::task::spawn(f) // (a page has one loop, and the watch runs on it)
}

/// The queries' runtime: made when first asked for, with a thread a core, as [`runtime`] makes them.
#[cfg(not(target_arch = "wasm32"))]
pub fn queries() -> &'static tokio::runtime::Runtime {
    static R: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    R.get_or_init(|| {
        runtime().thread_name("pondra-query").build().expect("a runtime")
    })
}

/// The queries' runtime where there is one, to run a request on apart from its door's (`panics::apart`): None on one loop (a
/// page's), whose requests run in place.
pub fn queries_runtime() -> Option<tokio::runtime::Handle> { queries_here().map(|(q, _)| q) }

/// The queries' runtime, where there is one (a page has one loop, and no such runtime), and whether the caller runs on it:
/// None on a runtime of one thread, or on none.
fn queries_here() -> Option<(tokio::runtime::Handle, Option<bool>)> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        let queries = queries().handle().clone();
        let here = tokio::runtime::Handle::try_current().ok().filter(|h| h.runtime_flavor() != tokio::runtime::RuntimeFlavor::CurrentThread);
        let on = here.map(|h| h.id() == queries.id());
        Some((queries, on))
    }
    #[cfg(target_arch = "wasm32")]
    None
}

/// Where a heavy plan's partition tasks run ([`off_node`]): the queries' runtime, and whether the caller runs on it already.
/// None where a task stays where it is spawned: a light plan's, on a runtime of one thread, on a page.
fn partitions_run() -> Option<(tokio::runtime::Handle, bool)> {
    if is_light() {
        return None;
    }
    let (queries, on) = queries_here()?;
    Some((queries, on?))
}

/// A query's partition task (DataFusion's, spawned where its query runs: `oom`'s tracer) run on the queries' runtime when
/// it was spawned on another multi-threaded one (the node's): there, it is only a wait for that task, which ends with it
/// (DataFusion ends its task when its stream goes) and whose panic is its own. A query alone runs where its request came
/// in (`panics::work`: it hops only when another has run a while), and its partitions' polls, each up to seconds of CPU,
/// held the node's own runtime then: on 2 vCPUs a leader running TPC-DS q23 at SF10 answered no heartbeat for 12 s, and
/// its followers took its term (12-02, Google Cloud). Here the OS shares the cores between the two runtimes, as it does
/// for a request that hopped. A runtime of one thread (a test's, the sim's members', a page's) keeps its work: its time
/// may be paused. A light plan's run ([`light`]) keeps its tasks where they are spawned: its polls are all short, and
/// the hop woke a parked thread of the queries' runtime on the statement's way, about 0.25 ms of a 4 ms grouped query.
/// A heavy plan's run starts with the queries' runtime entered ([`starts_on_queries`]), so the tasks its start spawns are
/// that runtime's own and stay on it; what its root spawns later, polled where its request runs, is sent there. Either way
/// each is a [`Handed`] one.
pub fn off_node<T: Send + 'static>(f: futures::future::BoxFuture<'static, T>) -> futures::future::BoxFuture<'static, T> {
    let Some((queries, here)) = partitions_run() else { return f };
    let f = Handed { f, wakers: None };
    if here {
        return f.boxed();
    }
    struct Ends(tokio::task::AbortHandle); // (the task, ended when its wait is dropped: a stopped query's partitions stop too)
    impl Drop for Ends {
        fn drop(&mut self) { self.0.abort() }
    }
    let task = queries.spawn(f);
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

/// A partition task on the queries' runtime, whose wake hands it to whichever thread is free. A tokio worker keeps the last
/// task its own poll woke for itself, where no other worker may take it (its LIFO slot), and a partition's poll goes on for
/// up to its budget's 128 batches. So the partition that finished a hash join's build side woke the three others waiting
/// for it, probed on, and the last of them started 3 to 9 ms late with a core idle. An empty task spawned after such a wake
/// takes that place, and the one woken goes to the queue the free workers take from: hot TPC-H q3, q5, q10 and q21 at SF1
/// on 4 cores take 18 to 26% less, all 22 queries 10% less and none measurably more (12-22).
struct Handed<T> {
    f: futures::future::BoxFuture<'static, T>,
    /// The task's own waker, and the one its future is given ([`HandsOver`]).
    wakers: Option<(std::task::Waker, std::task::Waker)>,
}

impl<T> Future for Handed<T> {
    type Output = T;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<T> {
        let Handed { f, wakers } = &mut *self;
        let (_, ours) = match wakers {
            Some(w) if w.0.will_wake(cx.waker()) => w,
            _ => wakers.insert((cx.waker().clone(), std::sync::Arc::new(HandsOver(cx.waker().clone())).into())),
        };
        let _polling = Polling(POLLING.replace(true));
        f.as_mut().poll(&mut std::task::Context::from_waker(ours))
    }
}

thread_local! {
    /// Is this thread in a partition's poll ([`Handed`]), so on a worker of the queries' runtime?
    static POLLING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// What [`POLLING`] was before a poll, put back as it ends (by a panic too).
struct Polling(bool);

impl Drop for Polling {
    fn drop(&mut self) { POLLING.set(self.0) }
}

/// A [`Handed`] task's waker.
struct HandsOver(std::task::Waker);

impl std::task::Wake for HandsOver {
    fn wake(self: std::sync::Arc<Self>) { self.wake_by_ref() }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.wake_by_ref();
        if POLLING.get() {
            tokio::spawn(std::future::ready(()));
        }
    }
}

/// Said by a step that may hold its thread a while with no wait in it (a statement's parse, its plan), just before it: another
/// thread of the runtime wakes and watches the sockets and the timers. A tokio worker watches them where it parks, and one
/// that an event wakes runs what came of it itself. With nothing else to run it wakes no other, so while it planned one
/// statement the node answered nobody, its other threads parked (12-27, 4 cores: a point read of 0.4 ms took up to 120 ms
/// beside plans of 120 ms). Two empty tasks: the worker keeps the last it spawned for itself (its LIFO slot), and the one
/// before it, or what stood there, goes to the queue, which wakes a parked worker. It finds little to run, and parks where
/// the sockets are watched. On a page or a runtime of one thread there is no other to wake, and a program's own thread that waits
/// for its answer (in process, no task) watches nothing.
pub fn long_step() {
    if tokio::task::try_id().is_some() && tokio::runtime::Handle::try_current().is_ok_and(|h| h.runtime_flavor() != tokio::runtime::RuntimeFlavor::CurrentThread) {
        tokio::spawn(std::future::ready(()));
        tokio::spawn(std::future::ready(()));
    }
}

/// `start`, a plan's run starting (`query::gather`), with the queries' runtime entered where [`off_node`] would send its
/// partition tasks there. DataFusion spawns them where it runs, so started with it entered they are that runtime's tasks
/// at once, each without a wait for it on the node's runtime: such a wait was a task there whose end woke a parked thread
/// of the node's runtime, and with a few dozen of them a hot TPC-H query at SF1 (12 to 135 ms) parked threads 30 to 210
/// times more than with no hop (12-20, 4 cores: the same program with the hop off was 2.8% faster over the 9 slowest
/// queries, q20 14%). Entered, they run level with no hop. Its root is still polled where its request runs, with all of
/// the request's own state: only its start (`ExecutionPlan::execute`, which spawns) is entered, never across an await.
/// Where `off_node` keeps a task where it is spawned (a light plan, a runtime of one thread, a page), nothing is entered.
pub fn starts_on_queries<T>(start: impl FnOnce() -> T) -> T {
    let queries = partitions_run().filter(|(_, here)| !here);
    let _entered = queries.as_ref().map(|(q, _)| q.enter());
    start()
}

tokio::task_local! {
    /// Whether the plan this task runs, or runs a part of, is light (`query::light`): its partition tasks stay where they
    /// are spawned (`off_node`). `oom`'s tracer carries it into the tasks a run spawns, as their tasks are spawned there too.
    static LIGHT: bool;
}

/// `f`, a plan's run, its partition tasks kept where they are spawned when `light` (`off_node`).
pub fn light<F: Future>(light: bool, f: F) -> impl Future<Output = F::Output> { LIGHT.scope(light, f) }

/// Is the running task's plan light (`light`)? No outside a run.
pub fn is_light() -> bool {
    LIGHT.try_with(|l| *l).unwrap_or(false)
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
///
/// A debug build's threads get 64 MB (virtual: only the pages a thread touches are held). A debug
/// async fn's poll frame doesn't overlap its branches' locals, so the write path's frames alone took
/// the 8 MB (gdb, 12-11: `write::run_listed` 2.9 MB, `log::placed_as` 1.5, `write::on_node_listed`
/// 1.4, `write::listed_in_order` 1.35, `write::ddl_listed` 0.6) and three node tests overflowed a
/// query thread in debug builds only: `outer_joins_of_an_append_and_a_keyed_table`,
/// `full_join_kept_from_the_change` and `a_by_key_runs_row_has_its_peak_memory`. A release build
/// keeps 8 MB.
#[cfg(not(target_arch = "wasm32"))]
pub fn runtime() -> tokio::runtime::Builder {
    let most = crate::env::value("PONDRA_BLOCKING_THREADS");
    let mut b = tokio::runtime::Builder::new_multi_thread();
    let stack = if cfg!(debug_assertions) { 64 << 20 } else { 8 << 20 };
    b.enable_all().thread_stack_size(stack).thread_keep_alive(std::time::Duration::from_secs(1)).max_blocking_threads(most);
    if std::thread::available_parallelism().is_ok_and(|n| n.get() == 1) {
        b.worker_threads(2); // (on one core too a second thread answers while the first plans, `long_step`: the system shares the core)
    }
    b
}

/// Start a task the node's stop must not end (its list's `abort_all`), which ends by itself: a catalog's close, or a guest's
/// open that closes after (`node.rs`). Cut midway, a close leaves its flush half done and an open its reader's poller
/// running for ever. (Also one that ends by itself, soon, and serves no node: a Python worker's error reader, which ends
/// as its worker does, or a provider's keys fetched once.)
pub fn untracked<T: Send + 'static>(f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
    tokio::spawn(f.boxed()) // (boxed: `leaving` says why)
}

/// Threads that a load's step may start beside its own: `count` of them, at most the `most` asked for, given back when this is dropped.
pub struct Helpers {
    pub count: usize,
    _held: Option<tokio::sync::SemaphorePermit<'static>>,
}

/// The threads a process may start beside its loads' own: one fewer than its cores, for all its loads together.
static HELPERS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();

/// Threads that a load's step may start beside its own, at most `most`: a process has one fewer than its cores for all its loads together, given to whoever asks first and never
/// waited for (0: the step runs on its own thread, as it did). Given back when this is dropped. None on a page (one loop, where a thread can't start).
pub fn helpers(most: usize) -> Helpers {
    if crate::machine::process().one_loop() {
        return Helpers { count: 0, _held: None };
    }
    let pool = HELPERS.get_or_init(|| tokio::sync::Semaphore::new(crate::env::cores().saturating_sub(1)));
    let count = pool.available_permits().min(most);
    match pool.try_acquire_many(count as u32) {
        Ok(held) if count > 0 => Helpers { count, _held: Some(held) },
        _ => Helpers { count: 0, _held: None }, // (a race lost to another load: none)
    }
}

/// `work` on each of `items`, on this thread and on `threads - 1` others, each taking the next when it is done with one. The others' memory is a
/// load's, of `bytes` of rows (`machine::own_work`). All of them are over when it returns: the first error.
pub fn share<T: Send>(threads: usize, items: impl Iterator<Item = T> + Send, bytes: usize, work: impl Fn(T) -> anyhow::Result<()> + Sync) -> anyhow::Result<()> {
    if threads <= 1 {
        return items.into_iter().try_for_each(work);
    }
    let items = Mutex::new(items);
    let failed = AtomicBool::new(false);
    let first: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    let run = || {
        while !failed.load(Ordering::Relaxed) {
            let Some(item) = items.lock().ok().and_then(|mut items| items.next()) else { break };
            if let Err(e) = work(item) {
                failed.store(true, Ordering::Relaxed);
                if let Ok(mut first) = first.lock() {
                    first.get_or_insert(e);
                }
            }
        }
    };
    std::thread::scope(|s| {
        let helpers: Vec<_> = (1..threads).map(|_| s.spawn(|| crate::machine::own_work(bytes, run))).collect();
        run();
        for helper in helpers {
            if helper.join().is_err() {
                failed.store(true, Ordering::Relaxed);
                if let Ok(mut first) = first.lock() {
                    first.get_or_insert(anyhow::anyhow!("a thread of a step panicked"));
                }
            }
        }
    });
    match first.into_inner().ok().flatten() {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// The loops that serve a state with no node in hand (a node's sessions' reaper, a lake's Python's), kept by that state
/// and ended as it goes (`Drop`), as a node's tasks end with its stop: the lake goes with its node, and its states with
/// it. A loop holds its state weakly (a strong hold would keep it, and the loop, for ever). Each runs as nobody (no
/// principal, not the node's: it reads no table), and its panic is its own.
#[derive(Default)]
pub struct Loops(std::sync::Arc<std::sync::Mutex<Started>>);

impl Loops {
    /// Starts `f`, ended when this list goes, if it hasn't ended by itself.
    pub fn spawn<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) {
        drop(track(&self.0, |leaves| tokio::spawn(leaving(f, leaves))));
    }
}

impl Drop for Loops {
    fn drop(&mut self) { lock(&self.0).end() }
}

/// A node's list in shards, each a list of its own (`Started`): a task takes one shard's lock as it starts and again as it
/// leaves, so many threads starting and ending tasks at once don't all wait on one lock (8 threads each starting 100k at
/// once took twice main's time with one). Starts go round the shards; the end takes each in turn, and a start meets its
/// shard's end before or after, never between.
#[derive(Default)]
struct Shards {
    lists: [std::sync::Arc<std::sync::Mutex<Started>>; SHARDS],
    next: std::sync::atomic::AtomicUsize,
}

const SHARDS: usize = 16;

impl Shards {
    /// The shard the next task starts in.
    fn next(&self) -> &std::sync::Arc<std::sync::Mutex<Started>> { &self.lists[self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % SHARDS] }

    fn end(&self) {
        for list in &self.lists {
            lock(list).end();
        }
    }
}

/// What a list started and hasn't seen end (a shard of a node's [`Tasks`], a state's [`Loops`]).
#[derive(Default)]
struct Started {
    /// The tasks running, each in its slot until it leaves (`Leaves`): a finished task's handle would keep its cell, the
    /// whole future's size (a Postgres connection's, ~7 KB), until it was let go.
    tasks: Vec<Option<tokio::task::AbortHandle>>,
    free: Vec<usize>, // (the slots left, taken first)
    /// Has it ended (`end`)? Then a task it is given from now on ends at once: what is stopped starts nothing more.
    ended: bool,
}

thread_local! {
    /// Is this thread starting a task under its list's lock (`track`), and did that task's future go at once, as a runtime
    /// that is shutting down drops it (`Leaves::drop`, which can't take the lock then)?
    static STARTING: std::cell::Cell<(bool, bool)> = const { std::cell::Cell::new((false, false)) };
}

/// A task's place in its list (`Started`), carried in its future: dropped as it ends (finished, aborted, or never polled),
/// it takes the task out, so the list holds the tasks running and no more.
struct Leaves {
    list: std::sync::Weak<std::sync::Mutex<Started>>,
    slot: usize,
}

impl Drop for Leaves {
    fn drop(&mut self) {
        if STARTING.with(|s| s.get().0) {
            return STARTING.with(|s| s.set((true, true))); // (dropped as it was started: `track` holds the lock, and lets it go)
        }
        if let Some(list) = self.list.upgrade() {
            lock(&list).leave(self.slot);
        }
    }
}

/// `f`, with its place in its list: let go as it ends, or as it is dropped unfinished (with the closure that holds it). Not an
/// `async` block that awaits `f`: one keeps the future it captured beside the one it awaits, so a task's cell took the future
/// twice (an idle Postgres connection's 27.5 KB became 34.3 KB, #1556's first CI run).
///
/// Boxed, so that tokio's code for a task is in the program once for each kind of answer, not again for each of the 130 kinds
/// of work we start (0.8 MB of it, 12-23). The work's memory then goes as it ends, whoever still holds its handle.
fn leaving<F: Future + Send + 'static>(f: F, leaves: Leaves) -> futures::future::BoxFuture<'static, F::Output> {
    f.map(move |out| {
        drop(leaves);
        out
    })
    .boxed()
}

fn lock(list: &std::sync::Mutex<Started>) -> std::sync::MutexGuard<'_, Started> { list.lock().unwrap_or_else(|e| e.into_inner()) }

/// Starts what `start` spawns with its place in `list` (`Leaves`, which its future must hold), kept to end with the list,
/// unless the list has ended (`end`): then nothing is spawned, so none of it runs, not a first poll on another worker before
/// its abort (a keep-alive would send one mark after its node gave its term back: 11-29 audit L3). Its handle then says it was
/// cancelled, as an aborted task's does. The lock is held while it spawns, so `end` comes before or after, never between.
fn track<T: Send + 'static>(list: &std::sync::Arc<std::sync::Mutex<Started>>, start: impl FnOnce(Leaves) -> tokio::task::JoinHandle<T>) -> tokio::task::JoinHandle<T> {
    // (generic only in what it spawns: the list's part is `Place`'s, made once, not again in every spawn's copy)
    let Some(place) = Place::take(list) else {
        let none = tokio::task::spawn(std::future::pending::<T>().boxed()); // (a handle, of a task that does nothing: aborted)
        none.abort();
        return none;
    };
    let t = start(place.leaves());
    place.keep(t.abort_handle());
    t
}

/// A task's place in its list as it starts (`track`): the list's lock, held while it spawns, and its slot. This thread is
/// starting a task (`STARTING`) until the place goes, by a panic too.
struct Place<'a> {
    list: &'a std::sync::Arc<std::sync::Mutex<Started>>,
    started: std::sync::MutexGuard<'a, Started>,
    slot: usize,
}

impl<'a> Place<'a> {
    /// None once the list has ended (`Started::end`).
    fn take(list: &'a std::sync::Arc<std::sync::Mutex<Started>>) -> Option<Self> {
        let mut started = lock(list);
        if started.ended {
            return None;
        }
        let slot = started.free.pop().unwrap_or_else(|| {
            started.tasks.push(None);
            started.tasks.len() - 1
        });
        STARTING.with(|s| s.set((true, false)));
        Some(Place { list, started, slot })
    }

    fn leaves(&self) -> Leaves { Leaves { list: std::sync::Arc::downgrade(self.list), slot: self.slot } }

    /// The task started: its handle kept in its slot, or the slot free again when its future went at once.
    fn keep(mut self, t: tokio::task::AbortHandle) {
        match STARTING.with(|s| s.get().1) {
            true => self.started.free.push(self.slot),
            false => self.started.tasks[self.slot] = Some(t),
        }
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) { STARTING.with(|s| s.set((false, false))) }
}

impl Started {
    /// Task `slot` has ended: its handle goes (and its cell with it), its slot is taken next.
    fn leave(&mut self, slot: usize) {
        if let Some(h) = self.tasks.get_mut(slot).filter(|h| h.is_some()) {
            *h = None;
            self.free.push(slot);
        }
    }

    /// Ends every one but the task asking, and every one it is given from now on. (On a page a task has no id, and the one
    /// asking is the page's own call, not a task: every one ends.) A task started after the end ran on for ever: a
    /// statement that failed as its node stopped (at a crash point) started its log writer then, which waits for lines
    /// holding its lake, and the lake its catalog's files, so a process that stopped node after node ran out of files.
    fn end(&mut self) {
        self.ended = true;
        self.free.clear();
        for t in std::mem::take(&mut self.tasks).into_iter().flatten() {
            #[cfg(not(target_arch = "wasm32"))]
            if Some(t.id()) == tokio::task::try_id() {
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

/// `f`, the node's own vital work ([`Vital::Stop`]): a panic in it stops the node (its `life`'s `stop`), and unwinds on.
/// Where it runs (a task of the node's, or a job's run on the queries' runtime) is the caller's.
pub async fn stops_the_node<T>(life: crate::lifecycle::Life, f: impl Future<Output = T>) -> T {
    match AssertUnwindSafe(f).catch_unwind().await {
        Ok(v) => v,
        Err(p) => {
            // (a library's node restarting in place unwinds the task that asked for it, and its supervisor has been
            // told already: that is no stop. Otherwise the node stops; in a library `stop` returns and the panic
            // unwinds on)
            if p.downcast_ref::<crate::lifecycle::Restarting>().is_none() {
                life.stop(format!("a panic in the node's own work: {}", said(&*p)));
            }
            std::panic::resume_unwind(p)
        }
    }
}

/// `f`, a panic in it its `Err` (`said`): a job's run that panics fails as one that errs does (12-09 audit M1). A
/// library's node restarting in place unwinds on, as `stops_the_node`'s does.
pub async fn caught<T>(f: impl Future<Output = T>) -> Result<T, String> {
    match AssertUnwindSafe(f).catch_unwind().await {
        Ok(v) => Ok(v),
        Err(p) if p.downcast_ref::<crate::lifecycle::Restarting>().is_some() => std::panic::resume_unwind(p),
        Err(p) => Err(said(&*p)),
    }
}

/// `f`, a panic in it an error of its own ([`caught`]), so whoever waits for it hears why it ended.
pub async fn erring<T>(f: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    caught(f).await.unwrap_or_else(|p| Err(anyhow::anyhow!(p)))
}

/// Whether a panic in the node's own task stops the node ([`Tasks::spawn_node`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Vital {
    /// A loop the node can't do without (committing, tiering, following the leader, an accept loop): its panic stops it.
    Stop,
    /// Work whose panic is its own (a sweep's round, a cache's fetch): the task ends, the node goes on.
    Own,
}

/// Whose work a task a request starts is, carried into it ([`Tasks::spawn_as`]): a spawned task keeps no task-local, so
/// what it would read of its caller (its session) is captured here when it is started, and set again around it. `auth`
/// makes them: the caller's (`auth::Carried`), or a door's connection (`auth::Door`). Whom the work asks as is no part of
/// it: the work is given its principal or its scope.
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
    started: std::sync::Arc<Shards>,
    /// Does its work all stay on the runtime it runs on, none of it started on the queries' runtime (`Given::one_runtime`)?
    one_runtime: bool,
}

/// A step run to its end though its caller goes away ([`Tasks::to_its_end`]).
pub struct ToItsEnd<T: Send + 'static> {
    f: Option<futures::future::BoxFuture<'static, T>>, // (None once it has ended)
    tasks: Tasks,
}

impl<T: Send + 'static> Future for ToItsEnd<T> {
    type Output = T;
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<T> {
        let mut f = self.f.take().expect("awaited once"); // (out of here while it is polled: one that panics is not gone on with)
        let out = f.poll_unpin(cx);
        if out.is_pending() {
            self.f = Some(f);
        }
        out
    }
}

impl<T: Send + 'static> Drop for ToItsEnd<T> {
    fn drop(&mut self) {
        let Some(f) = self.f.take() else { return };
        // (off a runtime, as one shuts down, nothing goes on. A page's loop is always there, and no handle says so)
        if cfg!(target_arch = "wasm32") || tokio::runtime::Handle::try_current().is_ok() {
            drop(self.tasks.spawn_node(Vital::Own, f));
        }
    }
}

impl Tasks {
    /// What a node with this lifecycle starts: nothing yet.
    pub fn new(life: crate::lifecycle::Life) -> Tasks { Tasks { life, started: Default::default(), one_runtime: false } }

    /// The same, its work all kept on the runtime it runs on when `one` (`Given::one_runtime`: the sim's member).
    pub(crate) fn kept_on_one_runtime(self, one: bool) -> Tasks { Tasks { one_runtime: one, ..self } }

    /// Start the node's own work, which no request asked for. A panic in it stops the node (its lifecycle's
    /// `stop`) when `vital` is [`Vital::Stop`], and ends only the task otherwise.
    pub fn spawn_node<T: Send + 'static>(&self, vital: Vital, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        let (life, f) = (self.life.clone(), f.boxed()); // (boxed first: what is around it keeps what it is given three times over)
        let f = async move {
            match vital {
                Vital::Stop => stops_the_node(life, f).await,
                Vital::Own => f.await,
            }
        };
        track(self.started.next(), |leaves| tokio::spawn(leaving(f, leaves)))
    }

    /// `f`, polled where it is awaited, and gone on with as the node's own work when whoever awaits it goes away first (a
    /// request's caller gone, a timeout): for a step that is neither done nor undone when it is left halfway.
    pub fn to_its_end<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) -> ToItsEnd<T> { ToItsEnd { f: Some(Box::pin(f)), tasks: self.clone() } }

    /// The lifecycle a vital task's panic stops the node by (`stops_the_node`).
    pub fn life(&self) -> crate::lifecycle::Life { self.life.clone() }

    /// Start work a request asked for, as `who` (its caller, or a door's connection): its panic is its own, never the
    /// node's.
    pub fn spawn_as<T: Send + 'static>(&self, who: impl Carry, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        let f = who.carry(f);
        track(self.started.next(), |leaves| tokio::spawn(leaving(f, leaves)))
    }

    /// Start work that reads and writes as queries do (a view running its query again) on the queries' runtime, as `who`
    /// ([`Node`], or a request's caller): appends and commits never wait behind it (invariant 231). Its panic is its own,
    /// as a request's is.
    pub fn aside<T: Send + 'static>(&self, who: impl Carry, f: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
        let (f, one_runtime) = (who.carry(f), self.one_runtime);
        track(self.started.next(), move |leaves| {
            let f = leaving(f, leaves);
            match queries_runtime().filter(|_| !one_runtime) {
                Some(q) => q.spawn(f),
                None => tokio::task::spawn(f), // (the sim's member: on its test's runtime; a page: on its one loop)
            }
        })
    }

    /// Ends every task this node started, but the one asking, and every one it starts from now on (`Node::stop`, before its
    /// catalog closes and its term is given back: a keep-alive left running would mark it alive again). Each start of a
    /// node is a new list (`NodeState`), so nothing that ends here is started again on it; what must outlive the end, a
    /// catalog's close, runs untracked (`node::run::Held::stop`).
    pub fn abort_all(&self) { self.started.end() }

    /// Has the node's stop ended its work (`abort_all`)? Asked of a node kept after its host started another: the sim's
    /// tests ask whether a member's old node had halted yet.
    pub fn ended(&self) -> bool { self.end().came() }

    /// Its end, which can be asked for once the node itself is gone ([`End`]).
    pub fn end(&self) -> End { End(self.started.clone()) }
}

/// The end of a node's work ([`Tasks::end`]), kept by what outlives the node: its lifecycle, which must tell a node that
/// was halted from one only let go of. It holds the list and not the node, nor its lifecycle.
pub struct End(std::sync::Arc<Shards>);

impl End {
    /// Did the node's stop end its work (`Tasks::abort_all`)?
    pub fn came(&self) -> bool { self.0.lists.iter().any(|l| lock(l).ended) }
}

/// The node's own work, as a [`Carry`] ([`Tasks::aside`] of a view's run): in no session.
pub struct Node;

impl Carry for Node {
    fn carry<F: Future + Send + 'static>(self, f: F) -> impl Future<Output = F::Output> + Send + 'static
    where
        F::Output: Send,
    {
        f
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
        assert!(tasks.started.lists.iter().all(|l| l.lock().unwrap().tasks.is_empty()), "an ended list keeps none");
    }

    /// A step run to its end (`Tasks::to_its_end`) goes on as the node's work when its caller goes away, holding what it holds
    /// until it ends, and gives its caller what it made otherwise. One that panics isn't gone on with.
    #[tokio::test]
    async fn a_step_run_to_its_end_outlives_its_caller() {
        let tasks = Tasks::new(crate::lifecycle::unhosted());
        assert_eq!(tasks.to_its_end(async { 7 }).await, 7);
        let (lock, ran) = (Arc::new(tokio::sync::Mutex::new(0)), Arc::new(AtomicUsize::new(0)));
        let step = |held: tokio::sync::OwnedMutexGuard<i32>, ran: Arc<AtomicUsize>| async move {
            tokio::task::yield_now().await;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            ran.fetch_add(1, SeqCst);
            drop(held);
        };
        let mut left = tasks.to_its_end(step(lock.clone().lock_owned().await, ran.clone()));
        assert!(futures::poll!(&mut left).is_pending());
        drop(left);
        assert_eq!(ran.load(SeqCst), 0);
        drop(lock.lock().await); // (it holds the lock until its end)
        assert_eq!(ran.load(SeqCst), 1, "it ran to its end");
        let failed = AssertUnwindSafe(tasks.to_its_end(async { panic!("its own") })).catch_unwind().await;
        assert!(failed.is_err_and(|p: Box<dyn std::any::Any + Send>| said(&*p).contains("its own")));
    }

    /// A task leaves its list as it ends, finished or aborted before its first poll, so the list holds the tasks running and
    /// no more (a finished one's handle kept its cell, a Postgres connection's ~7 KB, until the list next doubled: 10,000
    /// connections closed kept ~70 MB, or not, by where that fell, and `harness.py idle_cost` failed now and then). Its slots
    /// are taken again; `abort_all` still ends the ones running, from every way they were started.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_task_leaves_its_list_as_it_ends() {
        let tasks = Tasks::new(crate::lifecycle::unhosted());
        let held = |t: &Tasks| t.started.lists.iter().map(|l| l.lock().unwrap().tasks.iter().flatten().count()).sum::<usize>();
        let slots = |t: &Tasks| t.started.lists.iter().map(|l| l.lock().unwrap().tasks.len()).sum::<usize>();
        let done: Vec<_> = (0..10_000).map(|i| tasks.spawn_as(Node, async move { i })).collect();
        for (i, t) in done.into_iter().enumerate() {
            assert_eq!(t.await.unwrap(), i);
        }
        assert_eq!(held(&tasks), 0, "10,000 finished: none held, with no prune");
        let before = slots(&tasks);
        for _ in 0..1_000 {
            tasks.spawn_node(Vital::Own, async {}).await.unwrap();
        }
        assert_eq!(slots(&tasks), before, "one after another: their slots are taken again");
        let never: Vec<_> = (0..100).map(|_| tasks.spawn_as(Node, std::future::pending::<()>())).collect();
        for t in &never {
            t.abort();
        }
        for t in never {
            assert!(t.await.unwrap_err().is_cancelled());
        }
        assert_eq!(held(&tasks), 0, "aborted: none held");
        let live = [tasks.spawn_node(Vital::Own, std::future::pending::<()>()), tasks.spawn_as(Node, std::future::pending::<()>()), tasks.aside(Node, std::future::pending::<()>())];
        assert_eq!(held(&tasks), 3, "the running ones are held");
        let loops = Loops::default();
        loops.spawn(async {});
        let left = async {
            while loops.0.lock().unwrap().tasks.iter().flatten().count() > 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), left).await.expect("a state's loop leaves its list too");
        tasks.abort_all();
        for t in live {
            assert!(tokio::time::timeout(std::time::Duration::from_secs(5), t).await.expect("ended").unwrap_err().is_cancelled(), "abort_all ends the running ones");
        }
    }

    /// A partition that wakes another and works on doesn't keep it waiting while another worker is free (`Handed`): the one
    /// woken runs before the waker's poll ends. Spawned from the node's runtime, and from the queries' own.
    #[test]
    fn a_woken_partition_starts_while_its_waker_works_on() {
        use std::time::{Duration, Instant};
        if queries().metrics().num_workers() < 2 {
            return; // (one core: nobody else to run it)
        }
        async fn late() -> bool {
            let (tell, told) = tokio::sync::oneshot::channel::<()>();
            let (ready, waits) = tokio::sync::oneshot::channel::<()>();
            let woken = tokio::spawn(off_node(async move {
                ready.send(()).unwrap();
                told.await.unwrap();
                Instant::now()
            }.boxed()));
            let waker = tokio::spawn(off_node(async move {
                waits.await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await; // (the other waits by now)
                tell.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(500)); // (one long poll, as a probe's)
                Instant::now()
            }.boxed()));
            woken.await.unwrap() > waker.await.unwrap()
        }
        let node = runtime().build().unwrap();
        assert!(!node.block_on(async { tokio::spawn(late()).await.unwrap() }), "spawned on the node's runtime");
        assert!(!queries().block_on(async { tokio::spawn(late()).await.unwrap() }), "spawned on the queries' own");
    }

    /// Starts on several threads racing the node's end, which ends its shards one after another: each start meets its
    /// shard's end before (ended with it) or after (never runs), so none runs on after `abort_all`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn starts_racing_the_end_leave_none_running() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        struct Live(std::sync::Arc<AtomicUsize>);
        impl Drop for Live {
            fn drop(&mut self) { self.0.fetch_sub(1, SeqCst); }
        }
        let (tasks, live) = (Tasks::new(crate::lifecycle::unhosted()), std::sync::Arc::new(AtomicUsize::new(0)));
        let starters: Vec<_> = (0..4)
            .map(|_| {
                let (tasks, live) = (tasks.clone(), live.clone());
                tokio::spawn(async move {
                    let mut started = Vec::new();
                    for i in 0..20_000 {
                        let live = live.clone();
                        started.push(tasks.spawn_as(Node, async move {
                            live.fetch_add(1, SeqCst);
                            let _live = Live(live);
                            std::future::pending::<()>().await
                        }));
                        if i % 100 == 0 {
                            tokio::task::yield_now().await;
                        }
                    }
                    started
                })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        tasks.abort_all();
        for s in starters {
            for t in s.await.unwrap() {
                assert!(tokio::time::timeout(std::time::Duration::from_secs(5), t).await.expect("ended").unwrap_err().is_cancelled(), "a start racing the end never runs on");
            }
        }
        assert_eq!(live.load(SeqCst), 0, "none runs after the end");
        assert!(tasks.started.lists.iter().all(|l| l.lock().unwrap().tasks.is_empty()), "an ended list keeps none");
    }

    /// A task that holds its thread is no reason for another's timer to wait, where a thread is free (`long_step`): in most of
    /// nine rounds, as a machine under load may be late for one. (With no `long_step` the thread whose park ended for the long
    /// task was the one that watched the timers, and every other's waited for it.)
    #[test]
    fn a_long_step_leaves_the_watch_to_another_thread() {
        use std::time::{Duration, Instant};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        let soon = rt.block_on(async {
            let mut soon = 0;
            for _ in 0..9 {
                let other = tokio::spawn(async {
                    let from = Instant::now();
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    from.elapsed()
                });
                let long = tokio::spawn(async {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    long_step();
                    std::thread::sleep(Duration::from_millis(200));
                });
                soon += usize::from(other.await.unwrap() < Duration::from_millis(120));
                long.await.unwrap();
            }
            soon
        });
        assert!(soon > 4, "{soon} of 9 timers fired while a task held its thread");
    }
}
