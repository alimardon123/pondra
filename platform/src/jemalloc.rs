//! jemalloc's controls (`mallctl`), which the hosts register as the process's allocator (`machine::Allocator`,
//! `hosted.rs`): its thread counters and purge for the memory watch (`oom.rs`), and its statistics on `/metrics`
//! (`metrics::allocator`). jemalloc is the node's allocator on Linux with glibc (`main.rs`), its options built in
//! (`.cargo/config.toml`).
use std::cell::Cell;
use std::ffi::{c_void, CStr};
use std::ptr::null_mut;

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
