//! One pacer for a node's background work (R1, step 11): the merges and compactions that keep its tables' files few. Each
//! piece of that work (`slice`) is timed, and when the node's foreground ran meanwhile (a statement, rows written), paced
//! work starts again only once the work has had its share of the time since (`PONDRA_BACKGROUND_SHARE`, a quarter): a
//! slice of d owes a rest of d·(1−s)/s. An idle node runs it flat out. Work that writes wait on (a fold of the log's rows
//! into files) is never paced, nor work fallen behind (`tier::behind`: small files past twice a merge's width), so
//! compaction never falls behind the writes. A rest is no sleep: a tiering round holds the lake's lock (`App::tier_all`),
//! so a round leaves its merges to a later one while the rest runs (`due`) rather than hold the lock longer.

use crate::node_state::NodeState;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

/// The kinds of work paced (`tier::Kind`'s), as `/metrics` labels them.
pub const KINDS: [&str; 5] = ["merge", "compact", "squash", "positions", "history"];

/// The share of a node's time its background work takes while its foreground runs, unless `PONDRA_BACKGROUND_SHARE` says.
pub const SHARE: f64 = 0.25;

/// A node's pacer (`NodeState::pacer`): when paced work may start again, and what each kind ran and owed.
#[derive(Default)]
pub struct Pacer {
    until: Mutex<Option<crate::clock::Instant>>, // (no paced work starts before it)
    ran: [AtomicU64; KINDS.len()],               // µs each kind ran
    rested: [AtomicU64; KINDS.len()],            // µs of rest each kind's slices owed
}

impl Pacer {
    /// May paced work start now? Not while a slice's rest runs.
    pub fn due(&self) -> bool { lock(&self.until).is_none_or(|t| crate::clock::now() >= t) }

    /// Holds paced work back for `d`, as a slice beside the foreground would (a test's).
    #[cfg(test)]
    pub fn hold(&self, d: Duration) { *lock(&self.until) = Some(crate::clock::now() + d) }

    /// Each kind of work, with the seconds it ran and the seconds of rest its slices owed (`slice`).
    pub fn times(&self) -> Vec<(&'static str, f64, f64)> {
        KINDS.iter().enumerate().map(|(i, k)| (*k, self.ran[i].load(Relaxed) as f64 / 1e6, self.rested[i].load(Relaxed) as f64 / 1e6)).collect()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

/// The rest a slice that took `took` owes at share `share` of the node's time: took·(1−s)/s, none at a share of 1 (a
/// share is read between a hundredth and 1).
pub fn rest(took: Duration, share: f64) -> Duration {
    let share = if share.is_finite() { share.clamp(0.01, 1.0) } else { 1.0 };
    took.mul_f64((1.0 - share) / share)
}

/// What the node's foreground did so far, as one count: the statements begun and ended (queries and key lookups) and the
/// rows it took in.
fn foreground(node: &NodeState) -> u64 {
    let m = &node.metrics;
    m.begun.load(Relaxed) + m.queries.load(Relaxed) + m.rows_in.load(Relaxed)
}

/// Runs `work`, a slice of background work of kind `kind` (`KINDS`) on `node`, and times it. When the node's foreground ran
/// meanwhile (a statement began or ended, rows came in), paced work waits the rest the slice owes before it starts again
/// (`due`).
pub async fn slice<T>(node: &NodeState, kind: &str, work: impl std::future::Future<Output = T>) -> T {
    let (seen, began) = (foreground(node), crate::clock::now());
    let out = work.await;
    let took = began.elapsed();
    let (p, i) = (&node.pacer, KINDS.iter().position(|k| *k == kind).unwrap_or(0));
    p.ran[i].fetch_add(took.as_micros() as u64, Relaxed);
    if foreground(node) != seen {
        let rest = rest(took, node.settings.parse::<f64>("PONDRA_BACKGROUND_SHARE").unwrap_or(SHARE));
        p.rested[i].fetch_add(rest.as_micros() as u64, Relaxed);
        let end = crate::clock::now() + rest;
        let mut until = lock(&p.until);
        *until = Some(until.map_or(end, |u| u.max(end)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slice_owes_the_rest_its_share_leaves() {
        let ms = |n: f64| rest(Duration::from_millis(100), n).as_secs_f64() * 1000.0;
        let near = |got: f64, want: f64| (got - want).abs() < 0.001;
        assert!(near(ms(0.25), 300.0), "a quarter: three times the work's time");
        assert!(near(ms(0.5), 100.0), "a half: as long again");
        assert!(near(ms(1.0), 0.0) && near(ms(4.0), 0.0), "the whole node, or past it: none");
        assert!(near(ms(0.0), 9900.0), "none at all is read as a hundredth");
        assert!(near(ms(f64::NAN), 0.0), "a share that isn't a number: none");
    }

    /// An idle node runs its background work flat out; once its foreground ran during a slice, paced work waits the rest the
    /// slice owes, and the kind's times say what ran and what it owed.
    #[tokio::test(start_paused = true)]
    async fn paced_work_waits_only_after_the_foreground_ran() {
        let node = NodeState::unhosted();
        let p = &node.pacer;
        slice(&node, "merge", tokio::time::sleep(Duration::from_millis(100))).await;
        assert!(p.due(), "an idle node: no rest");
        slice(&node, "compact", async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            node.metrics.begun.fetch_add(1, Relaxed); // (a statement began meanwhile)
        })
        .await;
        assert!(!p.due(), "the foreground ran: paced work waits");
        tokio::time::sleep(Duration::from_millis(299)).await;
        assert!(!p.due(), "three times the slice's time, at a quarter");
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(p.due(), "and then goes again");
        let times = p.times();
        assert_eq!((times[0].0, times[0].2), ("merge", 0.0));
        assert!(times[0].1 >= 0.1 && times[1].1 >= 0.1 && (times[1].2 - 0.3).abs() < 0.01, "{times:?}");
    }
}
