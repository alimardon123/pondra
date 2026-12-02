//! The bucket requests a statement makes (the catalog's measure, his 12-02 pick: measure, fix in place, then decide):
//! its reads (a HEAD too), lists, writes and deletes, counted by the lake's store (`store::Counted`) into the statement's
//! own counter as well as its node's (`GET /metrics`, `pondra_object_requests_total`).
//!
//! A door's statement counts from `history::noted` (`pondra.history`'s `object_*` columns), and a query within it from
//! `App::run_query` (`EXPLAIN ANALYZE`'s `Bucket requests` row), each adding to the one it runs in. A counter rides with
//! the task (`counting`) and the tasks DataFusion spawns for it (`oom`'s tracer). Work a node does on its own is the
//! node's, not a statement's: a commit's log flush (the sequencer's: a group commit is many statements'), the disk tier's
//! fetches, the catalog store's own flushes and compactions, a follower's poll. The node's totals have it all.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// A request a bucket bills, by what it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Read,
    List,
    Write,
    Delete,
}

/// One statement's (or one query's) requests so far, and the counter it runs within, which each adds to as well.
#[derive(Default, Debug)]
pub struct Requests {
    counts: [AtomicU64; 4],
    within: Option<Arc<Requests>>,
}

/// What a counter counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub reads: u64,
    pub lists: u64,
    pub writes: u64,
    pub deletes: u64,
}

tokio::task_local! {
    static COUNTING: Arc<Requests>;
}

impl Requests {
    /// A counter of its own, adding to the one this task counts into, if any.
    pub fn within_current() -> Arc<Requests> { Arc::new(Requests { counts: Default::default(), within: current() }) }

    fn add(&self, kind: Kind, n: u64) {
        let mut at = Some(self);
        while let Some(r) = at {
            r.counts[kind as usize].fetch_add(n, Relaxed);
            at = r.within.as_deref();
        }
    }

    pub fn counts(&self) -> Counts {
        let [reads, lists, writes, deletes] = std::array::from_fn(|i| self.counts[i].load(Relaxed));
        Counts { reads, lists, writes, deletes }
    }
}

impl Counts {
    pub fn total(&self) -> u64 { self.reads + self.lists + self.writes + self.deletes }

    /// As EXPLAIN ANALYZE says them.
    pub fn said(&self) -> String {
        format!("{} (reads={}, lists={}, writes={}, deletes={})", self.total(), self.reads, self.lists, self.writes, self.deletes)
    }
}

/// `f`, its requests counted into `r` (and what `r` is within).
pub fn counting<F: Future>(r: Arc<Requests>, f: F) -> impl Future<Output = F::Output> { COUNTING.scope(r, f) }

/// The counter this task counts into.
pub fn current() -> Option<Arc<Requests>> { COUNTING.try_with(Arc::clone).ok() }

/// `n` requests of `kind`, into `r` when given, else this task's counter (none: the node's own work, counted only as
/// the node's).
pub fn add(r: Option<&Requests>, kind: Kind, n: u64) {
    match r {
        Some(r) => r.add(kind, n),
        None => {
            let _ = COUNTING.try_with(|r| r.add(kind, n));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A query's requests count to it and to the statement it runs in; a task outside both counts to neither.
    #[tokio::test]
    async fn a_request_counts_to_its_query_and_the_statement_it_runs_in() {
        let statement = Requests::within_current();
        assert!(statement.within.is_none(), "a statement's counter stands alone");
        let query = counting(statement.clone(), async {
            add(None, Kind::List, 1);
            let query = Requests::within_current();
            counting(query.clone(), async {
                add(None, Kind::Read, 3);
                add(None, Kind::Write, 1);
            })
            .await;
            add(Some(&query), Kind::Delete, 2); // (a stream polled later counts into the counter it was made under)
            query
        })
        .await;
        add(None, Kind::Read, 5); // (the node's own)
        assert_eq!(query.counts(), Counts { reads: 3, lists: 0, writes: 1, deletes: 2 });
        assert_eq!(statement.counts(), Counts { reads: 3, lists: 1, writes: 1, deletes: 2 });
        assert_eq!(statement.counts().said(), "7 (reads=3, lists=1, writes=1, deletes=2)");
        assert!(current().is_none());
    }
}
