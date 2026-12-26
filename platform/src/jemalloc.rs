//! jemalloc's controls (`mallctl`), which the hosts register as the process's allocator (`machine::Allocator`,
//! `hosted.rs`): its thread counters and purge for the memory watch (`oom.rs`), and its statistics on `/metrics`
//! (`metrics::allocator`). jemalloc is the node's allocator on Linux with glibc (`main.rs`), its options built in
//! (`.cargo/config.toml`).
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::ffi::{c_void, CStr};
use std::ptr::null_mut;

/// The process's allocator (`main.rs`, `capi/`): jemalloc, but a zeroed block from 16 KB up is cleared here. jemalloc has the kernel
/// do it, a page at a time as each is touched, and gives the pages of a block used before back first. That is dear where a page is read
/// before it is written, as a join's table of keys is filled: the read maps the kernel's one page of zeros, and the write takes a page
/// of its own and stops every core that runs the process, to forget the first (a third of TPC-H q21's time read from files, 12-25).
pub struct Cleared<A>(pub A);

/// From here up a block is whole pages of its own in jemalloc. (It clears a smaller one itself.)
const PAGES: usize = 16 << 10;

// SAFETY: every call goes to `A` as it came; a big zeroed block is one of `A`'s, written whole before anyone sees it.
unsafe impl<A: GlobalAlloc> GlobalAlloc for Cleared<A> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.0.alloc(layout)
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if layout.size() < PAGES {
            return self.0.alloc_zeroed(layout);
        }
        let block = self.0.alloc(layout);
        if !block.is_null() {
            block.write_bytes(0, layout.size());
        }
        block
    }

    #[inline]
    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        self.0.dealloc(block, layout)
    }

    #[inline]
    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        self.0.realloc(block, layout, size)
    }
}

// The request's memory (`oom::Meter`). Each thread of jemalloc keeps two counters, the bytes it has allocated and the
// bytes it has freed (`thread.allocatedp`, `thread.deallocatedp`: no stats build needed).
thread_local! {
    // This thread's two counters' addresses, read on its first poll (null where jemalloc has none).
    static POINTERS: Cell<Option<(*const u64, *const u64)>> = const { Cell::new(None) };
}

/// Bytes this thread has allocated less the bytes it has freed.
pub fn thread_net() -> i64 {
    // (the address jemalloc keeps for the counter `name`: null where it keeps none)
    let address = |name: &CStr| read::<*const u64>(name).unwrap_or(std::ptr::null());
    let (allocated, freed) = POINTERS.with(|c| match c.get() {
        Some(p) => p,
        None => {
            let p = (address(c"thread.allocatedp"), address(c"thread.deallocatedp"));
            c.set(Some(p));
            p
        }
    });
    if allocated.is_null() || freed.is_null() {
        return 0;
    }
    // SAFETY: both are this thread's own counters, which jemalloc keeps for the thread's life.
    unsafe { (*allocated as i64).wrapping_sub(*freed as i64) }
}

/// What jemalloc doesn't serve: C libraries allocate through glibc's malloc, zstd's decompressors above all (96 KB each,
/// one for every Parquet column chunk read or written and every Arrow IPC buffer of the log). glibc gives each thread that
/// asks an arena of its own, up to eight a core, and keeps what is freed there: a soak's leader on R2 (12-20) held ~100 MB in
/// 26 arenas with a few KB of them in use, and failed the soak's memory line. Two arenas, and a trim threshold set (which
/// also stops glibc raising it, and its mmap threshold, as it goes), hold it to a few MB. The program's alone (`main.rs`):
/// in the library a host's malloc is the host's. `GLIBC_TUNABLES` that name malloc's, where whoever runs it set them, win
/// (one for the CPU or the threads' stacks says nothing of malloc: the arenas stay two).
pub fn few_glibc_arenas() {
    if !std::env::var("GLIBC_TUNABLES").is_ok_and(|t| t.contains("glibc.malloc.")) {
        // SAFETY: mallopt only sets malloc's parameters, under malloc's own lock.
        unsafe {
            libc::mallopt(libc::M_ARENA_MAX, 2);
            libc::mallopt(libc::M_TRIM_THRESHOLD, 128 << 10);
        }
    }
}

/// Every arena's free pages go back to the OS (4096 is `MALLCTL_ARENAS_ALL`); the command takes no value, and a failed
/// purge leaves the pages where they were, so its return code is ignored.
pub fn purge() {
    write(c"arena.4096.purge", ());
}

/// Moves this thread to the arena `to`, or (None) to one of the node's own work (`machine::own_work`), of which there is one for each
/// eight cores, as a lock is held for each big buffer an arena gives or takes back: first the one jemalloc has for any thread's buffers
/// of 8 MB and more (`oversize_threshold`: the arena after the automatic ones), so a load's are kept once, then new ones. Gives the
/// one the thread was in, or None where it stays: jemalloc refuses, or has no threads of its own to give freed pages back, as it then
/// empties an arena whenever its last thread leaves.
pub fn pool(to: Option<u32>) -> Option<u32> {
    static OWN: std::sync::OnceLock<Vec<u32>> = std::sync::OnceLock::new();
    let was = read::<u32>(c"thread.arena")?;
    let to = to.or_else(|| {
        let own = OWN.get_or_init(|| {
            let arenas = if read(c"background_thread") == Some(true) { crate::machine::process().cores().div_ceil(8) } else { 0 };
            let big = read::<usize>(c"opt.oversize_threshold").filter(|&from| from > 0).and_then(|_| read(c"opt.narenas"));
            big.into_iter().chain(std::iter::from_fn(|| read(c"arenas.create"))).take(arenas).collect()
        });
        own.get(was as usize % own.len().max(1)).copied()
    })?;
    write(c"thread.arena", to).then_some(was)
}

/// jemalloc's count of what it holds, when it keeps one (built with its statistics: the `heap-profile` build), and in
/// every build its free pages not yet given back to the OS (`free`: dirty and muzzy, which the memory watch's purge
/// hands back, `oom::purge`). Beside the process's resident memory it says whether the heap grew or pages were held,
/// and how much of the process is outside jemalloc (C libraries' malloc, thread stacks): reviews/soak-heap-0fa48fb.md.
pub fn stats() -> Vec<(&'static str, u64)> {
    if !write(c"epoch", 1u64) {
        return vec![]; // (its statistics are a snapshot, taken when the epoch moves)
    }
    // (counted in pages over every arena, 4096 being `MALLCTL_ARENAS_ALL`, with or without its statistics)
    let pages = |name| read::<usize>(name);
    let free = (|| Some(pages(c"arenas.page")? * (pages(c"stats.arenas.4096.pdirty")? + pages(c"stats.arenas.4096.pmuzzy")?)))();
    [("allocated", c"stats.allocated"), ("active", c"stats.active"), ("resident", c"stats.resident"), ("metadata", c"stats.metadata"), ("retained", c"stats.retained")]
        .into_iter().filter_map(|(k, name)| read::<usize>(name).map(|v| (k, v as u64))).chain(free.map(|b| ("free", b as u64))).collect()
}

/// The value jemalloc keeps under `name`, or None where it keeps none.
fn read<T: Copy>(name: &CStr) -> Option<T> {
    let mut value = std::mem::MaybeUninit::<T>::uninit();
    let mut len = std::mem::size_of::<T>();
    // SAFETY: jemalloc writes at most `len` bytes, a `T`'s size, into `value`, and is given no new value.
    let rc = unsafe { tikv_jemalloc_sys::mallctl(name.as_ptr(), value.as_mut_ptr() as *mut c_void, &mut len, null_mut(), 0) };
    // SAFETY: on success jemalloc wrote the whole `T` (`len` is still its size).
    (rc == 0 && len == std::mem::size_of::<T>()).then(|| unsafe { value.assume_init() })
}

/// Gives jemalloc `value` under `name`, or runs the command `name` when `value` is `()`; true if it took it.
fn write<T>(name: &CStr, mut value: T) -> bool {
    let len = std::mem::size_of::<T>();
    let new = if len == 0 { null_mut() } else { &mut value as *mut T as *mut c_void };
    // SAFETY: jemalloc reads `len` bytes of `value` (none for a command) and writes nothing back.
    unsafe { tikv_jemalloc_sys::mallctl(name.as_ptr(), null_mut(), null_mut(), new, len) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::own_work;

    /// The program's allocator without its crate: jemalloc's own calls. (The system's won't do: the compiler knows it, and makes an
    /// allocation written over with zeros the `calloc` that `Cleared` goes round.)
    struct Jemalloc;

    // SAFETY: jemalloc's blocks, freed as they were made. (Aligned to 16, all this test asks.)
    unsafe impl GlobalAlloc for Jemalloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 { tikv_jemalloc_sys::malloc(layout.size()).cast() }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 { tikv_jemalloc_sys::calloc(1, layout.size()).cast() }
        unsafe fn dealloc(&self, block: *mut u8, _: Layout) { tikv_jemalloc_sys::free(block.cast()) }
    }

    /// A big zeroed block's pages are there once the block is: reading and then writing one asks the kernel for nothing.
    #[test]
    fn a_big_zeroed_block_has_its_pages() {
        let faults = || {
            let mut used = std::mem::MaybeUninit::<libc::rusage>::zeroed();
            // SAFETY: `getrusage` fills the struct it is given.
            unsafe { libc::getrusage(libc::RUSAGE_THREAD, used.as_mut_ptr()); used.assume_init().ru_minflt }
        };
        let (cleared, layout) = (Cleared(Jemalloc), Layout::from_size_align(64 << 20, 8).unwrap());
        // SAFETY: the block is freed as it was made, and every access is inside it.
        unsafe {
            let block = cleared.alloc_zeroed(layout);
            let before = faults();
            for at in (0..layout.size()).step_by(4096) {
                assert_eq!(block.add(at).read_volatile(), 0);
                block.add(at).write_volatile(1);
            }
            let asked = faults() - before;
            cleared.dealloc(block, layout);
            assert!(asked < 100, "{asked} page faults for a block that was cleared");
        }
    }

    /// The steps of a load, on any thread, ask one of the node's own arenas, no query's; each thread is back in its own arena after the
    /// step, one that panics too; and a small step stays where it is.
    #[test]
    fn a_loads_steps_share_the_nodes_own_arenas_and_give_their_threads_back() {
        assert!(write(c"background_thread", true)); // (as the program has it: Cargo.toml, `background_threads`)
        let here = || read::<u32>(c"thread.arena").unwrap();
        let step = move |bytes: usize| {
            let (was, inside) = (here(), own_work(bytes, || own_work(bytes, here)));
            let _ = std::panic::catch_unwind(|| own_work(bytes, || panic!("a step that fails")));
            assert_eq!(here(), was);
            (was, inside)
        };
        let threads: Vec<_> = (0..32).map(|_| std::thread::spawn(move || (step(100 << 20), step(1000)))).collect();
        let (mut own, automatic) = (std::collections::BTreeSet::new(), read::<u32>(c"opt.narenas").unwrap());
        for t in threads {
            let ((_, big), (was, small)) = t.join().unwrap();
            assert_eq!(small, was);
            assert!(was < automatic && big >= automatic, "a query's arena {was}, a load's {big} of {automatic}");
            own.insert(big);
        }
        assert!(own.len() <= crate::machine::process().cores().div_ceil(8), "{own:?}");
    }
}
