//! This node's counters, which every form keeps (`node_metrics` reads them as entries, and `GET /metrics` says them in
//! Prometheus' text format: `prometheus`).
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// A node's own counters (`NodeState::metrics`): what `/metrics` and `/stats` say of it. Two nodes in one process count
/// apart, and a node's start begins them at 0.
#[derive(Debug, Default)]
pub struct Metrics {
    pub rows_in: AtomicU64,       // rows this node took into the log, by any door
    pub queries: AtomicU64,       // SQL queries run here (HTTP, Postgres, MCP, Flight)
    pub begun: AtomicU64,         // statements begun here, queries and key lookups: what its background work's pacer watches (`pace`)
    pub query_errors: AtomicU64,
    pub query_us: AtomicU64,      // their total time
    pub spread: AtomicU64,        // queries run across the cluster from here
    pub shuffled: AtomicU64,      // …of them with a shuffle
    pub view_runs_sent: AtomicU64, // leader: views' runs (windows, sessions, views kept by key or run whole) handed to another node, which took them
    pub view_runs_taken: AtomicU64, // views' runs this node took from its leader
    pub ranged: AtomicU64,        // …of them with their tables sliced by a key's ranges
    pub skew_splits: AtomicU64,   // hot partitions of shuffled joins shared out
    pub joins_broadcast: AtomicU64, // shuffled joins gone broadcast after all, one side come out small (step 11.7)
    pub join_filters: AtomicU64, // shuffled joins whose probe side's scans took the merged build keys' filter (step 11.8)
    pub fewer_release: AtomicU64, // statements worth spreading that left out live members running another release…
    pub fewer_planned: AtomicU64, // …and shuffles given up on because members of its release planned it apart
    pub fewer_needs: AtomicU64, // statements worth spreading that left out live members lacking a fact one of its functions needs (`needs`)
    pub streamed_failed: AtomicU64, // streamed shuffles that failed and ran again one step after another…
    pub streamed_out_of_room: AtomicU64, // …and of them those out of disk or memory (53xxx): what the SF10 gate counts
    pub steps_rerun_lost: AtomicU64, // a shuffle's steps of a member gone, run again on the member that stands in for it (step 11.5)…
    pub steps_rerun_failed: AtomicU64, // …and of live members, run again after they failed: a second try, or reading from one gone
    pub files_scanned: AtomicU64, // append-table files queries opened…
    pub files_skipped: AtomicU64, // …and skipped by their min/max
    pub hot_skipped: AtomicU64,   // batches of hot columns scans skipped by their ranges (`hot::Skip`)
    pub footers_planned: AtomicU64, // table files planned from their footers: ones written before their entries kept their columns' sizes
    pub object_writes: AtomicU64,  // object-store requests its lakes made (`store::Counted`, on each lake's open): writes…
    pub object_lists: AtomicU64,   // …lists…
    pub object_deletes: AtomicU64, // …deletes…
    pub object_reads: AtomicU64,   // …and reads (GET and HEAD)
    pub catalog_reads: AtomicU64,  // catalog records it read (a lookup, there or not, or each a scan gave)…
    pub catalog_writes: AtomicU64, // …and put or deleted (the write-set rule: designs/redesign/redesign.md §4)
    pub spilled: AtomicU64,        // shuffle bytes written to this node's disk (`spill::Spill`, with its job's node's)
    pub kept_written: AtomicU64,   // of them, kept buckets' rows written when the node's line asked for memory back (`spmd::Kept`)
    pub skew: AtomicU64,           // the worst bucket/average seen in a shuffle, x100
    pub received: AtomicU64,       // shuffle bytes this node's steps read (its share of the work)
    pub wire: AtomicU64,           // bytes other nodes sent this node, compressed as sent (shuffles, gathered results)
    pub wait_us: AtomicU64,        // time this node's steps waited for other nodes' buckets
    pub stopped_for_memory: AtomicU64, // queries the node stopped because it was nearly out of memory (`oom.rs`)
    pub readings_past_a_day: AtomicU64, // statements still reading a day on, which hold its lake's old files no longer (`readings::CAP`)
    pub merges_swapped: AtomicU64,  // merges and compactions run outside the lake's lock and swapped in (`tier::Swap::onto`)…
    pub merges_let_go: AtomicU64,   // …and let go, a file they read changed meanwhile: done again by a later round (step 11's gate, G1)…
    pub merges_under_lock: AtomicU64, // …and merges run under the lock, writers waiting: a table with struct ids to check, a CHECKPOINT's
    /// Background loops that fail without failing a request, by `JOBS`: counted here, so a stall that otherwise shows only
    /// on stderr is visible in `/metrics` and `/stats`.
    failed: [AtomicU64; JOBS.len()],
    /// Each background loop's runs, failed or not, and the time they took (µs), by `JOBS`.
    runs: [AtomicU64; JOBS.len()],
    run_us: [AtomicU64; JOBS.len()],
    /// The series each metric's samples had past its cap (`node_metrics::samples`) at its last read, by its name: set at
    /// each read, not added to, and 0 removes the metric (so it lists only the metrics cut at their last read).
    pub cut: std::sync::Mutex<std::collections::HashMap<&'static str, u64>>,
}

/// The background loops a node counts the failures of: tiering, publishing, window emission, streaming tasks, checkpoints,
/// the monitors' sweep, the telemetry pushes (`telemetry`).
pub const JOBS: [&str; 7] = ["tiering", "publish", "emission", "tasks", "checkpoint", "monitors", "telemetry"];

impl Metrics {
    pub fn job_failed(&self, job: &str) {
        if let Some(i) = JOBS.iter().position(|j| *j == job) {
            self.failed[i].fetch_add(1, Relaxed);
        }
    }

    /// A background loop's run, failed or not, and how long it took.
    pub fn job_ran(&self, job: &str, took: std::time::Duration) {
        if let Some(i) = JOBS.iter().position(|j| *j == job) {
            self.runs[i].fetch_add(1, Relaxed);
            self.run_us[i].fetch_add(took.as_micros() as u64, Relaxed);
        }
    }

    /// Each background loop and how often it failed.
    pub fn failures(&self) -> Vec<(&'static str, u64)> { JOBS.iter().zip(&self.failed).map(|(k, c)| (*k, c.load(Relaxed))).collect() }

    /// Each background loop, its runs and the seconds they took.
    pub fn runs(&self) -> Vec<(&'static str, u64, f64)> {
        JOBS.iter().zip(self.runs.iter().zip(&self.run_us)).map(|(k, (n, us))| (*k, n.load(Relaxed), us.load(Relaxed) as f64 / 1e6)).collect()
    }
}

// (these two are the process's, not a node's: a stopped node's last queries still count themselves
// down, and set back to 0 under them they would wrap)
pub static RUNNING: AtomicU64 = AtomicU64::new(0); // queries running here now, each on one of PONDRA_QUERIES' turns
pub static WAITING: AtomicU64 = AtomicU64::new(0); // queries waiting here for a turn

/// Counts what is going on now: up while this guard lives (`Now::new`), down when it is dropped.
pub struct Now(&'static AtomicU64);

impl Now {
    pub fn new(count: &'static AtomicU64) -> Self {
        count.fetch_add(1, Relaxed);
        Now(count)
    }
}

impl Drop for Now {
    fn drop(&mut self) { self.0.fetch_sub(1, Relaxed); }
}

pub fn add(c: &AtomicU64, n: u64) { c.fetch_add(n, Relaxed); }

#[cfg(any(test, feature = "testing"))]
#[cfg_attr(not(test), allow(dead_code))] // (the root crate's tests read no counter here)
fn get(c: &AtomicU64) -> u64 { c.load(Relaxed) }

/// A label's value as the Prometheus text format writes it, between its quotes: a backslash, a double quote and a line
/// break escaped. A table may be named any of them (`"a\"b"`), and one unescaped broke the whole scrape (11-08 audit L6).
pub fn label(v: &str) -> String { v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n") }

/// The allocator's count of what it holds, where it keeps one (`machine::Allocator`: jemalloc's, `jemalloc::stats`).
#[cfg(feature = "doors")]
pub fn allocator() -> Vec<(&'static str, u64)> { crate::machine::allocator().stats.map_or_else(Vec::new, |stats| stats()) }

#[cfg(test)]
mod tests {
    /// Two nodes in one process count apart: a query, a row and a failed publish on one leave the other's at 0, and a
    /// node starts at 0 whatever ran before it.
    #[test]
    fn two_nodes_count_apart() {
        let (one, other) = (crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted());
        super::add(&one.metrics.queries, 1);
        super::add(&one.metrics.rows_in, 3);
        one.metrics.job_failed("publish");
        one.metrics.job_failed("no such job");
        let (m, n) = (&one.metrics, &other.metrics);
        assert_eq!((super::get(&m.queries), super::get(&m.rows_in)), (1, 3));
        assert_eq!(m.failures().iter().filter(|(_, n)| *n > 0).collect::<Vec<_>>(), [&("publish", 1)]);
        assert_eq!((super::get(&n.queries), super::get(&n.rows_in)), (0, 0));
        assert!(n.failures().iter().all(|(_, n)| *n == 0));
        assert_eq!(super::get(&crate::node_state::NodeState::unhosted().metrics.queries), 0);
    }
}
