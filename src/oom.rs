//! A node stops the query that grows it past its memory line, rather than be killed for memory.
//!
//! Some operators grow without asking the query memory pool: `array_agg`, `median` and `string_agg`
//! over huge groups, and the last steps that build their answers. The pool can't refuse what it
//! isn't asked for, so on a machine or in a container with too little memory the OS killed the whole
//! node: `array_agg` of 30 M values in 3 groups peaked at 1,941 MB resident. A cap that looked only
//! when something asked the pool found 1.8–1.9 GB already resident when it refused, no better than
//! none. So a watch reads the process's resident memory on a timer, whatever asked for it, and when
//! it passes the node's line it stops the request that grew it: its future is dropped, so its memory
//! is let go, and it answers 53200. The node stays up and answers the rest. A query in its first try, which a
//! frugal session can try again (`query::frugally`), has that try stopped alone, and runs again there holding
//! less (a median from a sort's middle rows, `frugal.rs`); a second stop takes the request. Which request grew it is
//! read from the allocator (`Meter`): each request is charged what its own polls allocated, less what
//! they freed, so a long cheap request started early is not stopped for a query that grew the node.
//! The one watch lets the node's caches go first, under the line (`of_line`), since what a cache held is read
//! again when it is needed: the caches charged to the node's lines (`ledger::Charged`), each lake's in the order
//! `Lake::caches` lists them, its hot columns first (`hot.rs`). It stops a query only past the line itself. At each
//! look it notes what the caches hold, which a query's grow past the whole line goes by to take cache bytes back
//! before it spills (`ledger::Ledger`): the trim line is that whole line, unless `PONDRA_MEMORY_GB` sets it.
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll};
use crate::clock::Instant;
use std::time::Duration;

/// What a stopped request answers (SQLSTATE 53200: `codes::by_words` reads "out of memory").
pub const OOM: &str = "out of memory: the node was nearly out of memory and stopped this query, the one that grew it (PONDRA_MEMORY_MAX_GB); a write in it may or may not have been applied";

/// What a query the page's watch stopped answers (SQLSTATE 53200: `codes::of` reads "out of memory"): the page's words, as `OOM` is the node's.
pub(crate) const PAGE_OOM: &str = "out of memory: the page was nearly out of memory and stopped this query, the one that grew it (memory_max_gb)";

/// How long a stop holds the watch while the node stays over its line: the node's allocator gives freed
/// pages back over about ten seconds (`main.rs`), so resident memory falls after a stop, and a second stop
/// would be for memory the first one already let go. Once under the line, nothing holds.
pub(crate) const HOLD: Duration = Duration::from_secs(10);

/// How long the watch goes on handing freed pages back (`purge`) after a stop, and after a stopped request last wound
/// down: its tasks' last drops free its memory after it has left (`panics::stopping`), and those pages would stay
/// resident for seconds, which the next query would be stopped for. (A stopped `array_agg` left 606 MB of them with the
/// node idle, 0.5 s on: harness `hot`, 12-01.)
const SETTLE: Duration = Duration::from_secs(1);

/// The watch's stops, between its looks: when it last stopped a query, and since when it hands freed pages back.
#[derive(Clone, Copy, Default)]
struct Stops {
    /// When the last stop was made: it holds the watch while the node stays over its line (`pending`).
    last: Option<Instant>,
    /// The last stop, or the last look that found a stopped request still winding down: the watch purges for [`SETTLE`]
    /// after it.
    wound: Option<Instant>,
    /// When the watch last handed freed pages back (`purge`): at most every [`PURGE_EVERY`] while a stop settles.
    purged: Option<Instant>,
}

impl Stops {
    /// A query stopped now. Its memory starts going back now, so the purges start now too: its tasks may all end
    /// before the next look finds it winding down. (Harness `hot` on CI, 12-06: they ended within 21 ms, freeing 815 MB
    /// the node still held; it read 982 MB, under its 1 GB line, so nothing held the watch or kept it purging, and it
    /// went idle for 30 s with those pages. 16 of 308 runs held 273-634 MB of them half a second after the answer.)
    fn stopped(&mut self, now: Instant) {
        self.last = Some(now);
        self.wound = Some(now);
    }

    /// Does the watch hand freed pages back at a look now, `winding` when a stopped request is still winding down
    /// (`panics::stopping`): while one is, and for [`SETTLE`] after it last was or after the last stop.
    fn settling(&mut self, winding: bool, now: Instant) -> bool {
        if winding {
            self.wound = Some(now);
        }
        self.wound.is_some_and(|at| now.duration_since(at) < SETTLE)
    }

    /// Does a look now that wants freed pages handed back (a stop holding or settling) hand them back: [`PURGE_EVERY`]
    /// after the last time, or at once when it may stop a query (`stopping`), which it stops by what the process holds.
    fn purge_due(&self, stopping: bool, now: Instant) -> bool {
        stopping || self.purged.is_none_or(|at| now.duration_since(at) >= PURGE_EVERY)
    }
}

/// While a stop settles, the watch hands freed pages back at most this often (`Stops::purge_due`), though it looks
/// every 5 ms near the line: each purge hands back what the stopped query let go, and a query running then (the stopped
/// one's frugal try) would fault its own freed pages in again.
const PURGE_EVERY: Duration = Duration::from_millis(20);

/// How long a request must have run to be stopped: one that has only just started did not grow the
/// memory the watch sees, and its own cost is still arriving. (A second let `array_agg` of 30M values
/// reach 1.75 GB on a 1 GB line on CI's runner, where it grows faster.)
const FIRST: Duration = Duration::from_millis(200);

/// How fast the watch takes a query to grow, at most: it looks again before memory growing at this
/// rate could pass the line, every 5 ms near it and every second at most far below it.
const RATE: f64 = 8.0 * (1u64 << 30) as f64;

/// The process's memory watch (redesign step 2): one a process, as the memory it reads is and the line it holds the
/// process to (`ledger::Root`). It starts at the first node's start (`start`) and lives as long as the process, so
/// a node that stops ends nothing another node in the process goes by. (Not in a root: a test's lake gets a root of
/// its own sizes, and the process still has one watch.)
struct Watch {
    /// The resident memory read last (0 before the first look).
    seen: AtomicUsize,
    /// The watch is waiting: a request that starts then has no reading until the watch's next look gives it one.
    idle: AtomicBool,
    /// The watch runs in this process: the hot columns may then sit beside the query memory (`Hot::room_for`).
    watching: AtomicBool,
    /// A wake-up holding no data: a request started, or the hot columns grew, so the watch looks again now.
    wake: tokio::sync::Notify,
    /// The loop started (`start`): once a process.
    started: std::sync::Once,
    /// Whether it has a line to stop a request at, from its start on (`stops`).
    stops: std::sync::OnceLock<bool>,
}

static WATCH: Watch = Watch {
    seen: AtomicUsize::new(0),
    idle: AtomicBool::new(false),
    watching: AtomicBool::new(false),
    wake: tokio::sync::Notify::const_new(),
    started: std::sync::Once::new(),
    stops: std::sync::OnceLock::new(),
};

/// The process's memory line in bytes: `PONDRA_MEMORY_MAX_GB`, else 85% of the machine's or container's memory, in every
/// form, a host's process too (11-08 audit H3). None when it is 0 (off). A host's memory is the host's as well as ours,
/// but past the line the OS ends the process, host and all, where the watch could have stopped the query that grew it:
/// it stops only a query that grew the process by a tenth of the line itself (`pick`), and that query's first try runs
/// once more holding less, as on a node. (With no line there, a query grew to the queries' line, 72% of the host's
/// memory, beside what the host held and what the reservations don't count, with nothing to stop it.)
pub fn line() -> Option<usize> {
    let machine = crate::machine::process();
    // (a line the platform draws itself is its device's (a page's: `Machine::line`), and it has one only where its memory is
    // read: `Machine::resident`, a page's `Device`)
    if let Some(device) = machine.line() {
        return machine.resident().and_then(|_| line_on(Some(device)));
    }
    crate::env::memory_line(machine.ram().map(|ram| (ram as f64 * 0.85) as usize))
}

/// Could the watch stop a request: is there a line (`line`)? Every request asks, so the watch's own is kept once it runs: the
/// environment is read a name at a time.
pub fn stops() -> bool { WATCH.stops.get().copied().unwrap_or_else(|| line().is_some()) }

/// The memory line on a page's device, which gives the module `device` bytes (its machine's line, `Machine::line`): the
/// device's, else `env::PAGE_LINE`, through `PONDRA_MEMORY_MAX_GB` as `env::memory_line` takes it.
pub(crate) fn line_on(device: Option<usize>) -> Option<usize> {
    crate::env::memory_line(Some(device.unwrap_or(crate::env::PAGE_LINE)))
}

/// A request watched at each of its polls, where no watch loop can run beside it (a page's one thread): before each poll,
/// past `line` by `reading` and grown by its own polls by a tenth of the line (`pick`'s margin), it is stopped: its
/// future dropped, its memory let go, and `Err(())` answered (the caller says why). Its one caller, `panics::work`, calls it on
/// one loop alone (`Machine::one_loop`): a node has a watch loop. `mark`: `f`'s, whose commit on its way, or in, it answers for
/// (`Landing::stops`).
/// (`f` comes boxed, and its type erased: a node, which never calls this, builds it once for each answer's type alone.)
pub(crate) async fn polled<T>(reading: fn() -> usize, line: usize, mark: Arc<crate::landing::Landing>, f: futures::future::BoxFuture<'static, T>) -> Result<T, ()> {
    let margin = line / 10; // (`pick`'s margin, a node's)
    let mut inner = Some(f);
    let mut grown = 0usize; // (what this query's polls grew the page by, less what they let go)
    std::future::poll_fn(move |cx| {
        let now = reading();
        if now >= line && grown >= margin && mark.stops() {
            inner = None; // (the query's memory goes with its future, before anything else is read)
            return Poll::Ready(Err(()));
        }
        let Some(future) = inner.as_mut() else { return Poll::Ready(Err(())) }; // (never polled once it has answered: an answer is the stop's)
        let out = future.as_mut().poll(cx);
        let after = reading();
        grown = grown.saturating_add(after.saturating_sub(now)).saturating_sub(now.saturating_sub(after));
        out.map(Ok)
    })
    .await
}

/// The resident memory the watch read last (0 before its first look). While the watch waits it is
/// `usize::MAX`, not read yet: a request that starts then takes the watch's next reading as its own
/// (`panics::note`), and `pick` passes it over until then.
pub fn seen() -> usize {
    if WATCH.idle.load(Relaxed) {
        usize::MAX
    } else {
        WATCH.seen.load(Relaxed)
    }
}

/// Waits, at most [`HOLD`], until the watch reads the node back near `noted`, what it held when the request started:
/// within a tenth of its line (the margin `pick` stops by), and a tenth under the line. After a first try it stopped
/// (`panics::first_try`), whose partitions' tasks may still be in a poll that holds the try's memory, and whose freed
/// pages the watch is handing back (`purge`), so the second try doesn't start in that memory and get stopped for it.
/// (B50's median under 2 GB: started once the node was a tenth under its line, at 1,560 MB, the second try was stopped
/// at 1,742 MB on a 1,740 MB line, 0.6 s later.) True if it came back. One loop (a page's: `Machine::one_loop`) stops no
/// first try (`panics::first_try` runs it as it is there).
pub(crate) async fn come_back(noted: usize) -> bool {
    if crate::machine::process().one_loop() {
        return true;
    }
    let Some(line) = line() else { return true };
    let near = noted.saturating_add(line / 10).min(line - line / 10);
    let since = Instant::now();
    while seen() >= near {
        if since.elapsed() >= HOLD {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

/// The resident memory past which the hot columns are given back, before a query is stopped (`of_line`). With no line
/// (`PONDRA_MEMORY_MAX_GB=0`), that of the line the machine would have (85% of its memory): no query is stopped then, but
/// our own caches are still ours to drop.
pub fn trim_line() -> Option<usize> {
    line().or_else(|| Some(crate::machine::process().ram()? / 20 * 17)).map(of_line)
}

/// The process's lines for its queries and caches (`store::root_line`, `ledger::Root`): the trim line (`trim_line`), and
/// where no stop line watches the process (`line`: `PONDRA_MEMORY_MAX_GB=0`) a third of the machine's memory, the most its
/// queries hold together: nothing stops what can't spill short of the machine's memory there (11-08 audit H3, whose rest
/// gives a host's process the stop line; a third was every process's before #643).
pub fn roots() -> (Option<usize>, Option<usize>) {
    let third = line().is_none().then(|| crate::machine::process().ram().map(|ram| ram / 3)).flatten();
    (trim_line(), third)
}

/// The trim line under a memory line (`env::of_line`): a page's query share is the same (`env::page_line_share`).
fn of_line(line: usize) -> usize {
    crate::env::of_line(line)
}

/// Does the watch run in this process (`start`)? Where it doesn't, nothing gives the hot columns back.
pub fn watching() -> bool {
    WATCH.watching.load(Relaxed)
}

/// Wakes the watch, so it looks again now. `notify_one` keeps a wake sent between a look and the wait
/// after it, so none is lost.
pub fn wake() {
    WATCH.wake.notify_one()
}

/// Takes about `bytes` back from the caches of every node in the process (`ledger::budgets`), and says how many bytes came
/// back: in the one order a grow takes them from other nodes in too (`ledger::give_back_across`: a kind at a time, the
/// node holding the most of it first). The watch gives them back past [`trim_line`], before it stops any query. A lake
/// opened outside a node (`pondra catalog`, `pondra backup`) holds its caches to their own budgets alone, since no watch
/// runs in its process.
fn give_back(bytes: usize) -> usize {
    crate::ledger::give_back_across(&crate::store::ledgers(), bytes, false)
}

/// Starts the process's watch (`Watch`), when the process can say how much memory it holds and the caches can be given
/// back (`trim_line`): at the first node's start, once a process. The line is checked only where there is one (a node's
/// own process). It runs on a thread of its own (`spawns::alone`) for as long as the process: a node that stops ends its
/// own loops, not the process's watch, which then reads the caches and requests of the nodes still running (none: it
/// waits, and looks every 30 s).
pub fn start() {
    // (one loop (a page's one thread: `Machine::one_loop`) can't run this loop beside a query: its requests are watched at each
    // poll instead, `panics::work`)
    if crate::machine::process().one_loop() {
        return;
    }
    // DataFusion's spawned work runs as the request that spawned it, and charges it where there is a line, as the
    // request's own polls do (`charge`: with no line, no request is charged), on the queries' runtime (`spawns::off_node`).
    // (A tracer a program embedding the library set first is kept: its error is ignored.)
    trace();
    WATCH.started.call_once(watch);
}

/// Sets DataFusion's tracer, once a process (`start`).
pub(crate) fn trace() {
    let _ = datafusion::common::runtime::set_join_set_tracer(&TRACER);
}

/// The watch's loop (`start`).
fn watch() {
    let Some(trim) = trim_line() else { return };
    if crate::machine::process().resident().is_none() {
        return;
    }
    let line = line(); // (None when it is off: the watch then only gives the caches back)
    let _ = WATCH.stops.set(line.is_some());
    WATCH.watching.store(true, Relaxed);
    crate::spawns::alone(async move {
        let mut stops = Stops::default();
        let mut said = false; // the line for this stretch over the line, said once
        loop {
            let resident = crate::machine::process().resident().unwrap_or(0);
            WATCH.seen.store(resident, Relaxed); // (what the OS says: `noted` and `pick` compare it)
            for ledger in crate::store::ledgers() {
                ledger.note(); // (what the caches hold, which a query's grow goes by until the next look: `ledger::Ledger`)
            }
            crate::panics::note(resident); // (a request that started unread takes this look's reading, before any stop)
            let now = Instant::now();
            let mut felt = resident;
            if felt > trim {
                // The caches go first: what they held is read again when it is needed, a query can't be.
                let freed = give_back(felt - trim);
                if freed > 0 {
                    // The pages just freed would stay resident for seconds (`purge`), so they are handed back now:
                    // the reading after it is what the process holds, and the watch goes by that alone.
                    purge();
                    felt = crate::machine::process().resident().unwrap_or(felt);
                    WATCH.seen.store(felt, Relaxed);
                    crate::panics::note(felt);
                }
            }
            if let Some(line) = line {
                // (a request stopped and not gone yet is still letting its memory go: no other is stopped for that memory)
                let winding = crate::panics::stopping();
                let after = stops.settling(winding, now); // (winding, or just stopped or done)
                if (pending(stops.last, felt, line, now) || after) && stops.purge_due(due(stops.last, felt, line, now), now) {
                    // A stopped query's memory goes back to the allocator as its tasks drop, and from there to the system
                    // over ten seconds: handed back now, the node is under its line again before the next query comes
                    // (stopped median, then string_agg at once: killed with the stop's memory still resident, B50 10-31).
                    purge();
                    stops.purged = Some(now);
                    felt = crate::machine::process().resident().unwrap_or(felt);
                    WATCH.seen.store(felt, Relaxed);
                    crate::panics::note(felt);
                }
                if felt < line {
                    said = false;
                    // (under the line, the stop's memory has gone: a query that passes it now grew it, and is stopped,
                    // though the stop was under ten seconds ago; held, the next heavy query was killed, B50 10-31)
                    stops.last = None;
                }
                if due(stops.last, felt, line, now) {
                    let mb = |bytes: usize| bytes >> 20;
                    if let Some(first) = crate::panics::stop_one(now, line / 10) {
                        let again = if first { "'s first try (it runs again frugally)" } else { "" };
                        eprintln!("stopped a query{again}: the node held {} MB, its line {} MB (PONDRA_MEMORY_MAX_GB)", mb(felt), mb(line));
                        stops.stopped(now);
                    } else if !winding && !std::mem::replace(&mut said, true) {
                        // (nothing to stop yet: a request old enough that grew the node is stopped at a later look,
                        // so no hold starts here; the line is said once per stretch over the line)
                        eprintln!("the node holds {} MB, past its line {} MB, and no query grew it", mb(felt), mb(line));
                    }
                }
            }
            // The wait: as often as the trim and the stop need while a request runs (a plain sleep, since a wake on every
            // request would look on every statement); otherwise until a request starts, a lake opens, the hot columns
            // grow, or the timer ends: 2 s while the caches hold what they could give back (Flight, Kafka and tiering grow
            // the node outside `work`, and the caches are what can answer them), else 30 s. (The log's rows and the
            // catalog's blocks are never empty, and keep what they hold: counted, an idle node looked every 2 s.)
            match line {
                // (and for SETTLE after a stopped request leaves, though none runs: its last frees are purged)
                Some(line) if crate::panics::running() || stops.wound.is_some_and(|at| at.elapsed() < SETTLE) => tokio::time::sleep(every(felt, trim, line)).await,
                _ => {
                    let timer = if crate::store::ledgers().iter().any(|l| l.givable()) { Duration::from_secs(2) } else { Duration::from_secs(30) };
                    WATCH.idle.store(true, Relaxed);
                    let _ = tokio::time::timeout(timer, WATCH.wake.notified()).await;
                    WATCH.idle.store(false, Relaxed);
                }
            }
        }
    });
}

/// When to look again: before memory growing at [`RATE`] could pass the line from where it is now, and while under the
/// trim line before it could pass that too (the cache must go before the line comes), though no sooner than half the
/// time to the line: a full cache holds the node just under its trim line (`Hot::room_for`), and looks every 5 ms there
/// read `/proc` and take the requests' lock 200 times a second (11-03 audit L12). (Looking every second while under
/// half the line, a query that grew from there in that second passed a 1 GB line by 0.75 GB before the watch saw it.)
/// No sooner than 5 ms: near the line a GROUP BY's `array_agg` grows the node 1-6 GB/s, and at 20 ms at least the watch
/// stopped one up to 17 MB past a 1 GB line (its peak 1,031-1,041 MB, harness `hot`), at 5 ms 3 MB (1,029-1,033 MB:
/// `logs/round36/memory-line-check.json`). While a stop it made settles too: it looked every 20 ms then, and a stopped
/// query's frugal try, growing 5.5 GB/s, passed the line by 86 MB before the next look (harness `hot` on CI, 12-07 and
/// 12-08); the purges of a settling stop are what wait 20 ms (`PURGE_EVERY`).
fn every(resident: usize, trim: usize, line: usize) -> Duration {
    let soonest = Duration::from_millis(5);
    let until = |mark: usize| mark.saturating_sub(resident) as f64 / RATE;
    let secs = match resident < trim {
        true => until(line).min(until(trim).max(until(line) / 2.0)),
        false => until(line),
    };
    Duration::from_secs_f64(secs).clamp(soonest, Duration::from_secs(1))
}

/// Is a request to be stopped now: over the line, and no stop still holding.
fn due(last_stop: Option<Instant>, resident: usize, line: usize, now: Instant) -> bool {
    resident >= line && !pending(last_stop, resident, line, now)
}

/// Is a stop still holding: the node is over its line, and the last stop was less than [`HOLD`] ago. (A
/// look that finds nothing to stop holds nothing: a request old enough by the next look is stopped then.)
fn pending(last_stop: Option<Instant>, resident: usize, line: usize, now: Instant) -> bool {
    resident >= line && last_stop.is_some_and(|at| now.duration_since(at) < HOLD)
}

// The request's memory. The allocator counts, for each thread, the bytes it has allocated less the bytes it has freed
// (`machine::Allocator`: jemalloc's thread counters). A poll of a future runs on one thread, so the difference of that
// count across the poll is what that poll did, and a request charged each poll's difference is charged its own memory,
// less what it gave back. jemalloc is the node's allocator on Linux with glibc (`main.rs`); a program with another
// allocator, and every other OS, has no counters: `thread_net` is then 0, and every request counts 0, so `pick` goes by
// age.
fn thread_net() -> i64 {
    // (the allocator's counter, looked up once: this runs twice a poll)
    static NET: std::sync::OnceLock<Option<fn() -> i64>> = std::sync::OnceLock::new();
    NET.get_or_init(|| crate::machine::allocator().thread_net).map_or(0, |net| net())
}

/// Hands the allocator's free pages back to the OS now. jemalloc keeps freed pages about ten seconds (`main.rs`):
/// purged, resident memory read after this says what the process holds, and the watch goes by that. Where jemalloc
/// isn't the allocator (another OS, or a program embedding the library), there is nothing to purge, and a big free
/// goes back at once.
fn purge() {
    if let Some(purge) = crate::machine::allocator().purge {
        purge();
    }
}

// The tests run on jemalloc too, as the node does, so the meter has counters to read there.
#[cfg(all(test, feature = "doors", target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static TEST_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A future that charges what its polls allocate, less what they free, to `used`. The poll reads the
/// thread's counters before and after the inner poll, so what the inner future does on its thread is
/// what counts; work it only starts (a spawned task, a blocking closure) is charged where it runs, through
/// [`charge`] and [`TRACER`]. The inner future is boxed, so the meter is `Unpin` and needs no `unsafe`.
pub struct Meter<F> {
    inner: Pin<Box<F>>,
    used: Arc<AtomicI64>,
}

impl<F: Future> Meter<F> {
    pub fn new(inner: F, used: Arc<AtomicI64>) -> Self {
        Meter { inner: Box::pin(inner), used }
    }
}

impl<F: Future> Future for Meter<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let before = thread_net();
        let out = this.inner.as_mut().poll(cx);
        this.used.fetch_add(thread_net().wrapping_sub(before), Relaxed); // (one relaxed add per poll)
        out
    }
}

tokio::task_local! {
    /// The memory counter of the request the current task is part of, set by [`charge`]. Work it spawns
    /// (DataFusion's tasks and blocking closures, through [`TRACER`]) charges the same counter.
    static REQUEST: Arc<AtomicI64>;
}

/// Runs `f` as a request whose memory is `used`: its polls are metered, and the work it spawns is too.
/// Work that Pondra spawns itself is not: the hot columns' decoding (`hot.rs`), which the cache owns, and a
/// write's Parquet encoding (`tier.rs`), which is bounded.
pub fn charge<F: Future>(used: Arc<AtomicI64>, f: F) -> impl Future<Output = F::Output> {
    REQUEST.scope(used.clone(), Meter::new(f, used))
}

/// DataFusion's tracer (`datafusion::common::runtime`): a task or a blocking closure it spawns while a
/// request runs is charged to that request, wherever it runs, and a task runs in its session (`auth::carried`), on the
/// queries' runtime (`spawns::off_node`).
struct Tracer;

static TRACER: Tracer = Tracer;

impl datafusion::common::runtime::JoinSetTracer for Tracer {
    fn trace_future(
        &self,
        fut: futures::future::BoxFuture<'static, Box<dyn std::any::Any + Send>>,
    ) -> futures::future::BoxFuture<'static, Box<dyn std::any::Any + Send>> {
        use futures::FutureExt;
        // (and its session, as a task it spawns would lose it: a function that asks back mid-query: `auth::carried`)
        let fut = crate::auth::carried(fut).boxed();
        // (and the counter of its statement's bucket requests: a scan's reads in a task it spawns are the statement's, `requests.rs`)
        let fut = match crate::requests::current() {
            Some(r) => crate::requests::counting(r, fut).boxed(),
            None => fut,
        };
        let fut = match REQUEST.try_with(Arc::clone) {
            Ok(used) => charge(used, fut).boxed(),
            Err(_) => fut,
        };
        // (and whether its plan is light: the tasks it spawns in turn stay where they are spawned too, `spawns::light`)
        let fut = match crate::spawns::is_light() {
            true => crate::spawns::light(true, fut).boxed(),
            false => fut,
        };
        crate::spawns::off_node(fut) // (on the queries' runtime, wherever its query runs, but for a light plan's: the node's own work never waits behind a long poll)
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Box<dyn std::any::Any + Send> + Send>,
    ) -> Box<dyn FnOnce() -> Box<dyn std::any::Any + Send> + Send> {
        match REQUEST.try_with(Arc::clone) {
            Ok(used) => Box::new(move || {
                let before = thread_net();
                let out = f();
                used.fetch_add(thread_net().wrapping_sub(before), Relaxed);
                out
            }),
            Err(_) => f,
        }
    }
}

/// A request running through `panics::work`, as the choice of which to stop sees it (`panics::RUNNING`,
/// by id).
pub struct Running {
    /// When it started.
    pub since: Instant,
    /// The resident memory the watch read when it started.
    pub noted: usize,
    /// How to ask it to stop, when it may be stopped (the node has a line: `panics::work`) and wasn't asked yet.
    pub stop: Option<futures::future::AbortHandle>,
    /// Its commits on their way, which a stop waits for.
    pub mark: Arc<crate::landing::Landing>,
    /// Stopped by the watch, and its memory still its own until its stopped work has ended: no stop is made meanwhile.
    pub stopped: bool,
    /// Between its first try and its second, waiting for the first try's memory to go (`panics::first_try`): the watch
    /// doesn't stop it, and may stop another.
    pub resting: bool,
    /// What the request's polls have allocated, less what they freed (its [`Meter`]'s counter): set only for
    /// a request the node may stop, and 0 for the rest. The request's polls and each task or blocking closure
    /// it spawned hold it ([`charge`], [`TRACER`]), so this entry's is the last one once they have all ended.
    pub used: Option<Arc<AtomicI64>>,
    /// When a stopped request's own future ended while work it spawned was still running: the entry stays,
    /// stopped, until that work has ended too (`panics::stopping`).
    pub left: Option<Instant>,
    /// How to stop the first try it is in (`panics::first_try`), which a frugal session can try again: the watch
    /// stops that rather than the request.
    pub first_try: Option<futures::future::AbortHandle>,
    /// Its node's counters, which count a stop of it (`panics::stop_one`; a stop not run again counts on its node in `query::frugally`).
    pub metrics: Arc<crate::metrics::Metrics>,
}

impl Running {
    fn used(&self) -> i64 {
        self.used.as_ref().map_or(0, |u| u.load(Relaxed))
    }

    /// Is work the request spawned still running: a task or a blocking closure holds its counter.
    pub(crate) fn spawned(&self) -> bool {
        self.holders() > 1
    }

    /// How many hold the request's counter: this entry, the request's future while it runs, and each task or blocking
    /// closure it spawned that hasn't ended.
    pub(crate) fn holders(&self) -> usize {
        self.used.as_ref().map_or(0, Arc::strong_count)
    }
}

/// The memory counter of the request the current task is part of (a test's stand-in for a task it spawned).
#[cfg(test)]
pub(crate) fn counter() -> Option<Arc<AtomicI64>> {
    REQUEST.try_with(Arc::clone).ok()
}

/// The request to stop, of those that may be stopped, have run for [`FIRST`], and started at least `margin`
/// bytes below the memory now (so they may have grown it). Of those, the one whose own allocations are the
/// most, if that is at least `margin`: the request that grew the node. Otherwise the oldest, as before: the
/// growth was elsewhere (an operator that doesn't count what it holds, or no counters at all), and age is
/// then all there is to go on. None when no request qualifies. Of requests that tie, the lower id (the
/// map's first) is the older, and is taken. None too while a request stopped before is still running, or the work
/// it spawned is (`panics::stopping`): it goes at its next poll, and until then it may still be growing the node
/// (its answer's last steps run in one poll), so the memory over the line is still its own. (Under the line for a moment after its stop and over it again
/// before it had gone, the watch stopped the older cheap request beside it, by age: CI, 10-31.)
pub fn pick(running: &std::collections::BTreeMap<u64, Running>, now: Instant, resident: usize, margin: usize) -> Option<u64> {
    if running.values().any(|r| r.stopped) {
        return None;
    }
    let fit: Vec<(&u64, &Running)> = running
        .iter()
        .filter(|(_, r)| r.stop.is_some() && !r.stopped && !r.resting)
        .filter(|(_, r)| now.duration_since(r.since) >= FIRST)
        .filter(|(_, r)| r.noted.saturating_add(margin) <= resident)
        .collect();
    let grew = fit.iter().min_by_key(|(_, r)| std::cmp::Reverse(r.used())).filter(|(_, r)| r.used() >= margin as i64);
    grew.or_else(|| fit.iter().min_by_key(|(_, r)| r.since)).map(|(id, _)| **id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const LINE: usize = 1 << 30;
    const MARGIN: usize = LINE / 10;
    const MB: usize = 1 << 20;

    fn at(secs: u64) -> Instant {
        Instant::now() + Duration::from_secs(secs)
    }

    fn req(since: Instant, noted: usize) -> Running {
        Running { since, noted, stop: Some(futures::future::AbortHandle::new_pair().0), mark: Default::default(), stopped: false, resting: false, used: None, left: None, first_try: None, metrics: Default::default() }
    }

    // A request that has allocated `used` bytes so far (its meter's counter).
    fn grew(since: Instant, noted: usize, used: usize) -> Running {
        Running { used: Some(Arc::new(AtomicI64::new(used as i64))), ..req(since, noted) }
    }

    fn runs(list: Vec<(u64, Running)>) -> BTreeMap<u64, Running> {
        list.into_iter().collect()
    }

    /// A task DataFusion spawns runs in its query's session, where a task spawned with nothing lost it (a function that asks
    /// back mid-query reads the session's temporary tables).
    #[tokio::test]
    async fn a_task_datafusion_spawns_keeps_its_session() {
        use datafusion::common::runtime::JoinSetTracer;
        use futures::FutureExt;
        let url = format!("memory://oom-{}", uuid::Uuid::new_v4().simple());
        let lake = crate::store::Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let session = || async { Box::new(crate::temp::current()) as Box<dyn std::any::Any + Send> }.boxed();
        let ran = |traced: futures::future::BoxFuture<'static, Box<dyn std::any::Any + Send>>| async { *tokio::spawn(traced).await.unwrap().downcast::<Option<String>>().unwrap() };
        let mine = || crate::temp::named(&lake, Some("mine".into()));
        assert_eq!(ran(crate::temp::SESSION.scope(mine(), async { session() }).await).await, None, "spawned as is: none");
        assert_eq!(ran(crate::temp::SESSION.scope(mine(), async { TRACER.trace_future(session()) }).await).await.as_deref(), Some("mine"), "traced: its query's");
        assert_eq!(ran(TRACER.trace_future(session())).await, None, "no session: none");
        // (and its statement's bucket requests: a read in the task it spawns counts to it)
        let mine = crate::requests::Requests::within_current();
        let read = || async { crate::requests::add(None, crate::requests::Kind::Read, 1); Box::new(()) as Box<dyn std::any::Any + Send> }.boxed();
        tokio::spawn(crate::requests::counting(mine.clone(), async { TRACER.trace_future(read()) }).await).await.unwrap();
        tokio::spawn(crate::requests::counting(mine.clone(), async { read() }).await).await.unwrap();
        assert_eq!(mine.counts().reads, 1, "traced: its statement's; spawned as is: none");
    }

    /// A page's one thread stops what it polls past its line, but not a write whose commit is on its way: that answers what the
    /// commit does.
    #[tokio::test]
    async fn a_page_stops_no_write_whose_commit_is_on_its_way() {
        let mark = Arc::<crate::landing::Landing>::default();
        let over = || polled(|| 1, 0, mark.clone(), Box::pin(async { 5 })); // (past its line, and grown by its margin, from its first poll)
        let way = crate::landing::within(mark.clone(), async { crate::landing::under_way().expect("nobody stopped it") }).await;
        assert_eq!(over().await, Ok(5));
        drop(way);
        assert_eq!(over().await, Err(()));
    }

    #[test]
    fn the_watch_looks_sooner_the_nearer_the_line() {
        let trim = of_line(LINE);
        assert_eq!(every(0, of_line(64 << 30), 64 << 30), Duration::from_secs(1), "far below a big line: a look a second");
        assert_eq!(every(LINE - (1 << 20), trim, LINE), Duration::from_millis(5), "near it: every 5 ms, a stop settling or not");
        assert_eq!(every(2 * LINE, trim, LINE), Duration::from_millis(5), "past it too");
        let half = every(LINE / 2, trim, LINE);
        assert!(half > Duration::from_millis(20) && half < Duration::from_millis(35), "half a 1 GB line: before 8 GB/s could pass its trim line ({half:?})");
        // Just under the trim line, where a full cache holds the node: half the time to the line, not 5 ms (11-03 audit L12).
        let parked = every(trim - (1 << 20), trim, LINE);
        let to_line = (LINE - trim + (1 << 20)) as f64 / RATE;
        assert!(parked >= Duration::from_secs_f64(to_line / 2.0 - 1e-6) && parked < Duration::from_secs_f64(to_line), "{parked:?}");
        assert!(parked > Duration::from_millis(15), "a 1 GB line's trim line is 300 MB under it: ~18 ms ({parked:?})");
    }

    #[test]
    fn under_the_line_nothing_is_stopped() {
        let now = at(60);
        assert!(!due(None, LINE - 1, LINE, now));
        assert!(due(None, LINE, LINE, now)); // (at the line: over it)
        assert!(!due(Some(now), LINE - 1, LINE, now));
    }

    #[test]
    fn over_the_line_the_oldest_grown_request_is_stopped() {
        let start = Instant::now();
        let running = runs(vec![(7, req(start + Duration::from_secs(2), 0)), (3, req(start, 0)), (9, req(start, 0))]);
        // (3 and 9 started together: the lower id is the older in the map, and both qualify; 3 comes first)
        assert_eq!(pick(&running, start + Duration::from_secs(5), LINE, MARGIN), Some(3));
    }

    #[test]
    fn the_request_that_grew_the_node_is_stopped_not_the_oldest() {
        let start = Instant::now();
        let now = start + Duration::from_secs(5);
        let margin = 100 * MB;
        // An old request that has allocated 1 MB, and a young one that has allocated 500 MB: the young one grew the node.
        let old = grew(start, 0, MB);
        let young = grew(start + Duration::from_secs(1), 0, 500 * MB);
        assert_eq!(pick(&runs(vec![(1, old), (2, young)]), now, LINE, margin), Some(2));
    }

    #[test]
    fn below_the_margin_no_request_grew_the_node_and_the_oldest_is_stopped() {
        let start = Instant::now();
        let now = start + Duration::from_secs(5);
        let margin = 100 * MB;
        // Both allocated less than the margin: the growth was elsewhere, so age is all there is to go on.
        let old = grew(start, 0, 10 * MB);
        let young = grew(start + Duration::from_secs(1), 0, 20 * MB);
        assert_eq!(pick(&runs(vec![(1, old), (2, young)]), now, LINE, margin), Some(1));
    }

    #[test]
    fn younger_stopped_unstoppable_and_fresh_requests_are_passed_over() {
        let start = Instant::now();
        let now = start + Duration::from_secs(5);
        let young = req(now - Duration::from_millis(150), 0);
        assert_eq!(pick(&runs(vec![(1, young)]), now, LINE, MARGIN), None, "just started");
        let stopped = || Running { stopped: true, ..req(start, 0) };
        assert_eq!(pick(&runs(vec![(2, stopped())]), now, LINE, MARGIN), None, "already stopped");
        let cheap = req(start, 0); // (the oldest, which age alone would pick)
        assert_eq!(pick(&runs(vec![(1, cheap), (2, stopped())]), now, LINE, MARGIN), None, "one stopped is still going: its memory, not another's");
        let not = Running { stop: None, ..req(start, 0) };
        assert_eq!(pick(&runs(vec![(3, not)]), now, LINE, MARGIN), None, "not stoppable");
        let near = || (4, req(start, LINE - MARGIN / 2));
        assert_eq!(pick(&runs(vec![near()]), now, LINE, MARGIN), None, "started near today's memory: it didn't grow it");
        let grown = (5, req(start, LINE - 2 * MARGIN));
        assert_eq!(pick(&runs(vec![near(), grown]), now, LINE, MARGIN), Some(5), "the one that grew is chosen past the others");
        let unread = Running { noted: usize::MAX, ..req(start, 0) };
        assert_eq!(pick(&runs(vec![(6, unread)]), now, LINE, MARGIN), None, "no reading yet (it started while the watch waited): passed over");
        // (audit 11-01 H5: a request between its tries, its first try's memory going, isn't stopped, and holds no stop)
        let resting = || (7, Running { resting: true, used: Some(Arc::new(AtomicI64::new(LINE as i64))), ..req(start, 0) });
        assert_eq!(pick(&runs(vec![resting()]), now, LINE, MARGIN), None, "resting between its tries");
        assert_eq!(pick(&runs(vec![resting(), (8, grew(start + Duration::from_secs(1), 0, MARGIN))]), now, LINE, MARGIN), Some(8), "the one beside it that grew is stopped");
    }

    #[test]
    fn a_stop_holds_for_ten_seconds_or_until_the_memory_is_under_the_line() {
        let now = at(100);
        let half_a_second_ago = now - Duration::from_millis(500);
        let ten_and_a_half_ago = now - Duration::from_millis(10_500);
        assert!(pending(Some(half_a_second_ago), LINE, LINE, now));
        assert!(!pending(Some(ten_and_a_half_ago), LINE, LINE, now));
        assert!(!pending(Some(half_a_second_ago), LINE - 1, LINE, now), "under the line: nothing holds");
        assert!(!pending(None, LINE, LINE, now));
        assert!(!due(Some(half_a_second_ago), LINE, LINE, now), "held: not again");
        assert!(due(Some(ten_and_a_half_ago), LINE, LINE, now), "held past ten seconds: again");
    }

    /// A stop starts the watch's purges itself: a stopped query whose tasks all end before the next look, leaving the node
    /// under its line on the pages they freed, has those pages handed back at that look (harness `hot` on CI, 12-06: the
    /// watch read 982 MB, 815 MB of it freed, and went idle). They go on for a second after the stop, and for a second
    /// after a look last finds a stopped request still winding down.
    #[test]
    fn a_stop_hands_its_freed_pages_back_though_its_query_ends_before_the_next_look() {
        let stop = at(100);
        let mut stops = Stops::default();
        assert!(!stops.settling(false, stop), "no stop yet: nothing to hand back");
        stops.stopped(stop);
        let next = stop + Duration::from_millis(21);
        assert!(!pending(stops.last, 982 * MB, LINE, next), "under the line, no stop holds the watch");
        assert!(stops.settling(false, next), "and the stop's freed pages are handed back, though nothing is winding down");
        assert!(!stops.settling(false, stop + Duration::from_millis(1_010)), "a second on, the purges end");
        assert!(stops.settling(true, stop + Duration::from_millis(1_500)), "a stopped request still winding down");
        assert!(stops.settling(false, stop + Duration::from_millis(2_400)), "a second after it was last seen winding down");
        assert!(!stops.settling(false, stop + Duration::from_millis(2_600)));
    }

    /// While a stop settles, the watch looks every 5 ms near the line but hands freed pages back every 20 ms, and at once
    /// where its look may stop a query. (It looked every 20 ms then: a stopped query's frugal try, growing 5.5 GB/s, passed
    /// a 1 GB line by 86 MB before the next look, harness `hot` on CI, 12-07 and 12-08.)
    #[test]
    fn a_settling_stop_spaces_its_purges_not_its_looks() {
        let stop = at(100);
        let mut stops = Stops::default();
        stops.stopped(stop);
        let ms = |n: u64| stop + Duration::from_millis(n);
        assert!(stops.purge_due(false, ms(5)), "the first purge after the stop");
        stops.purged = Some(ms(5));
        assert!(!stops.purge_due(false, ms(10)) && !stops.purge_due(false, ms(20)), "the next looks don't purge");
        assert!(stops.purge_due(true, ms(10)), "but a look that may stop a query purges first");
        assert!(stops.purge_due(false, ms(25)), "20 ms on, the next purge");
        assert!(stops.settling(false, ms(25)) && every(LINE - MB, of_line(LINE), LINE) == Duration::from_millis(5), "and it looks every 5 ms meanwhile");
    }

    #[test]
    fn the_watch_gives_the_cache_back_past_85_hundredths_of_the_line_or_320_mb_under_a_small_one() {
        assert_eq!(of_line(20 << 30), 17 << 30);
        assert_eq!(of_line(2 << 30), (2 << 30) - (320 << 20), "320 MB under a 2 GB line: 84%");
        assert_eq!(of_line(1 << 30), (1 << 30) / 10 * 7, "never under seven tenths of the line");
    }

    // (only where the counters are: jemalloc's, on Linux with glibc; elsewhere `thread_net` is 0)
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_meter_charges_what_its_polls_keep_and_not_what_they_free() {
        let used = Arc::new(AtomicI64::new(0));
        let kept = futures::executor::block_on(Meter::new(async { vec![1u8; 64 * MB] }, used.clone())); // (allocated in its poll, and returned)
        let after_kept = used.load(Relaxed);
        assert!(after_kept >= (64 * MB) as i64, "a 64 MB Vec kept is charged at least 64 MB ({after_kept} bytes)");
        futures::executor::block_on(Meter::new(
            async {
                let scratch = vec![2u8; 64 * MB];
                std::hint::black_box(scratch.len()) // (allocated and freed within the poll)
            },
            used.clone(),
        ));
        let freed = used.load(Relaxed) - after_kept;
        assert!(freed.abs() < MB as i64, "a 64 MB Vec allocated and freed is charged under 1 MB ({freed} bytes)");
        drop(kept);
    }

    /// A query's partition task (DataFusion's) runs on the queries' runtime wherever its query runs: a poll of it that
    /// holds its thread 2 s (a big join's build on 2 vCPUs) holds back none of the node's work. On one worker, which such a
    /// poll held for its whole length (a leader's heartbeats waited behind TPC-DS q23, 12-02). Its panic still comes back
    /// to its query, and a query that goes stops it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_querys_partition_tasks_never_hold_the_nodes_runtime() {
        use datafusion::common::runtime::SpawnedTask;
        use std::time::{Duration, Instant};
        trace();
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

        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r = ran.clone();
        let stopped = SpawnedTask::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            r.fetch_add(1, Relaxed);
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stopped); // (its query went)
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(ran.load(Relaxed), 0, "a query that goes stops its partitions on the queries' runtime too");
    }
}
