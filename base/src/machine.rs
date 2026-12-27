//! What the machine a node runs on has (redesign §8, step 2): its memory (with its container's limit), its cores, the
//! process's resident memory and a disk's free room. The code below the hosts reads it here, never `/proc` or the OS:
//! the host installs the machine once, at its start (`install`; natively `os::Os`, on a page its device's), and a node's
//! state holds it (`NodeState::machine`), so a node reads its own and the sim can give each of its members one of its
//! own. What reads it with no node at hand (a setting's default, the memory watch, a query's budget) reads the process's
//! (`process`). A unit test's lakes, whose process installs none, read a fixed machine (`Testing`).
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

/// A machine, as its host reads it.
pub trait Machine: Send + Sync {
    /// The memory this process may use, if the machine says: its RAM, less where a container or a cgroup limits the
    /// process. None where it isn't read (a page, whose memory is its device's line: `line`).
    fn ram(&self) -> Option<usize>;

    /// The memory line the platform holds this process to, where it draws one itself: a page's device, since a phone's
    /// browser gives a module less than a desktop's, and the page's own (`env::PAGE_LINE`) where its device doesn't say. None
    /// natively, where the core draws the line from `ram` (`oom::line`) and the queries' share from the memory watch's
    /// (`store::root_line`). A native machine that answers Some takes the page's ways: its queries' share is the line's trim
    /// line, and the memory watch reads the process against it, so set it only for a platform that draws the line itself.
    fn line(&self) -> Option<usize> {
        None
    }

    /// Whether this process runs on one loop, with no thread or runtime to start a task on beside it (a page's): its queries
    /// plan one partition and run it in the request's task (`store::partitions_of`, `Lake::made`), no watch loop runs beside a
    /// request, so each of its polls is watched instead (`oom::start`, `panics::work`), and a batch is encoded in one slice.
    fn one_loop(&self) -> bool {
        false
    }

    /// This machine's name, as its OS says (`auth::rebinding`: a request from this machine by a name that isn't its own is
    /// refused). None where the platform has none (a page: its host is the browser's).
    fn name(&self) -> Option<&str> {
        None
    }

    /// This process's resident memory now, if the OS says (on a page, the bytes its program reads).
    fn resident(&self) -> Option<usize>;

    /// The cores this process has: every count of threads, turns or partitions starts from it.
    fn cores(&self) -> usize;

    /// Which start of the machine this is: another after a restart or a loss of power. None where the platform has none.
    fn boot(&self) -> Option<String> {
        None
    }

    /// The free and the whole bytes of the disk that holds `dir` (its nearest ancestor that exists), if the OS says.
    fn space(&self, dir: &Path) -> Option<(u64, u64)>;

    /// How many files this process may hold open at once, its sockets among them (`ulimit -n`). None where nothing limits
    /// them, or the machine doesn't say.
    fn files(&self) -> Option<usize> {
        None
    }
}

/// A machine as a node's state holds it.
pub type Mach = Arc<dyn Machine>;

/// The process's allocator's own counts and controls, where it keeps them: jemalloc's on Linux with glibc, which the
/// hosts register (`hosted.rs`, `jemalloc.rs`). Each is None where the allocator keeps none (another OS, a page, a
/// program embedding the library with its own allocator).
#[derive(Default)]
pub struct Allocator {
    /// Bytes this thread has allocated less the bytes it has freed: what a future's poll kept, as the difference across
    /// it (`oom::Meter`).
    pub thread_net: Option<fn() -> i64>,
    /// Hands the allocator's free pages back to the OS now (`oom::purge`).
    pub purge: Option<fn()>,
    /// Its own counts of what it holds, for /metrics (`metrics::allocator`).
    pub stats: Option<fn() -> Vec<(&'static str, u64)>>,
    /// Moves this thread to a pool of its memory: the one given, or (None) one of those of the node's own work (`own_work`). Gives
    /// the one it was in.
    pub pool: Option<fn(Option<u32>) -> Option<u32>>,
}

impl crate::registry::Section for Allocator {
    const NAME: &'static str = "allocator";
}

/// The process's allocator (`Allocator`): none of its counts where no host registered one.
pub fn allocator() -> &'static Allocator {
    static NONE: Allocator = Allocator { thread_net: None, purge: None, stats: None, pool: None };
    crate::registry::get().find::<Allocator>().unwrap_or(&NONE)
}

/// The least bytes of rows for which a step of a load takes its memory from the pools of the node's own work (`own_work`).
const OWN_FROM: usize = 1 << 20;

/// The least bytes of rows for which a step of a load says that it takes a while (`spawns::long_step`): about half a millisecond.
const LONG_FROM: usize = 1 << 17;

/// Runs `work`, a step of a load (a request read, logged, or written into files) on `bytes` of rows, as far as it knows, with its memory
/// from the pools of the node's own work, apart from the queries' (ADR-116). Such steps follow each other on whatever thread is free, and
/// an allocator keeps what one frees for the next ask of the same pool, one a core: a load's buffers were kept once for each core. From
/// one pool, a step takes what the last one gave back. A small step stays where it is. Others are answered meanwhile.
pub fn own_work<T>(bytes: usize, work: impl FnOnce() -> T) -> T {
    struct Back(fn(Option<u32>) -> Option<u32>, u32);
    impl Drop for Back {
        fn drop(&mut self) {
            self.0(Some(self.1));
        }
    }
    if bytes >= LONG_FROM {
        crate::spawns::long_step(); // (it holds its thread all through)
    }
    let _back = allocator().pool.filter(|_| bytes >= OWN_FROM).and_then(|pool| Some(Back(pool, pool(None)?)));
    work()
}

/// The machine of a process whose host installed none (a unit test's lakes): it reads nothing but the cores the
/// standard library sees. Memory then has its defaults for a machine that doesn't say (`store::memory_limit`).
struct Unknown;

impl Machine for Unknown {
    fn ram(&self) -> Option<usize> { None }
    fn resident(&self) -> Option<usize> { None }
    fn cores(&self) -> usize {
        #[cfg(target_arch = "wasm32")]
        return 1;
        #[cfg(not(target_arch = "wasm32"))]
        std::thread::available_parallelism().map_or(2, |n| n.get())
    }
    fn space(&self, _: &Path) -> Option<(u64, u64)> { None }
}

/// A floor's unit test's machine, when its test installed none: fixed, so no test depends on the machine it runs on. As CI's
/// runner is: 16 GB, the cores the standard library sees, and a disk with 64 GB free of 128. It reads no resident
/// memory, so no memory watch runs beside a test.
#[cfg(any(test, feature = "testing"))]
struct Testing;

#[cfg(any(test, feature = "testing"))]
impl Machine for Testing {
    fn ram(&self) -> Option<usize> { Some(16 << 30) }
    fn resident(&self) -> Option<usize> { None }
    fn cores(&self) -> usize { Unknown.cores() }
    fn space(&self, _: &Path) -> Option<(u64, u64)> { Some((64 << 30, 128 << 30)) }
}

// (the process's machine: installed once by its host, as the allocator is chosen once)
static INSTALLED: OnceLock<Mach> = OnceLock::new();

// (whether this process is a host program's, a library's: set by its first open, never by the program)
static HOSTED: AtomicBool = AtomicBool::new(false);

/// Installs the process's machine, once: a second install keeps the first, which it answers.
pub fn install(machine: Mach) -> Mach { INSTALLED.get_or_init(|| machine).clone() }

/// The process's machine: the one its host installed, else one that reads nothing (`Unknown`; a floor's unit tests',
/// `Testing`: not the integration tests', which run the library as a host does, `registry::unit_tests`).
pub fn process() -> &'static dyn Machine {
    match INSTALLED.get() {
        Some(m) => m.as_ref(),
        #[cfg(any(test, feature = "testing"))]
        None if crate::registry::unit_tests() => &Testing,
        None => &Unknown,
    }
}

/// The process's machine, to hold (`NodeState::new`).
pub fn installed() -> Mach {
    match INSTALLED.get() {
        Some(m) => m.clone(),
        #[cfg(any(test, feature = "testing"))]
        None if crate::registry::unit_tests() => Arc::new(Testing),
        None => Arc::new(Unknown),
    }
}

/// Whether this process is a host program's (a library's, from its first open): its process is the host's, so a node
/// never ends it. Its memory line is the process's, as in every form (`oom::line`).
pub fn hosted() -> bool { HOSTED.load(SeqCst) }

/// This process is a host program's from now on (`library::claim`, a library's first open).
pub fn set_hosted() { HOSTED.store(true, SeqCst) }

#[cfg(test)]
mod tests {
    use super::*;

    /// A machine that says nothing still counts its cores, and a node's state holds the process's machine.
    #[test]
    fn a_process_with_no_machine_installed_reads_nothing_but_its_cores() {
        let unknown = Unknown;
        assert!(unknown.ram().is_none() && unknown.resident().is_none() && unknown.space(Path::new(".")).is_none());
        assert!(unknown.cores() >= 1);
    }

    /// A floor's unit tests take the fixed machine when they installed none (`Testing`); the integration tests, which link
    /// the library as a host does, don't (tests/node_library.rs).
    #[test]
    fn a_floors_unit_tests_take_the_fixed_machine() {
        assert!(crate::registry::unit_tests());
        if INSTALLED.get().is_none() {
            assert_eq!(process().ram(), Some(16 << 30));
        }
    }
}
