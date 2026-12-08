//! The bucket requests a statement makes (the catalog's measure, his 12-02 pick: measure, fix in place, then decide):
//! its reads (a HEAD too), lists, writes and deletes, counted by the lake's store (`store::Counted`) into the statement's
//! own counter as well as its node's (`GET /metrics`, `pondra_object_requests_total`).
//!
//! A door's statement counts from `history::noted` (`pondra.history`'s `object_*` columns), and a query within it from
//! `App::run_query` (`EXPLAIN ANALYZE`'s `Bucket requests` row), each adding to the one it runs in. A counter rides with
//! the task (`counting`) and the tasks DataFusion spawns for it (`oom`'s tracer). Work a node does on its own is the
//! node's, not a statement's: a commit's log flush (the sequencer's: a group commit is many statements'), the disk tier's
//! fetches, the catalog store's own flushes and compactions, a follower's poll. The node's totals have it all.
//!
//! It also says the bytes of the lake's files the statement read, by where they came from (`From`: memory, the SSD tier,
//! the bucket), counted by `cache::CachedStore`, and how much of the SSD tier its reads filled (`admit`).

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

/// Where the bytes of a lake's file a statement read came from: this node's memory, its SSD tier, or the bucket (a miss,
/// though another statement's fetch of the same range may have brought them).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum From {
    Memory,
    Ssd,
    Bucket,
}

/// One statement's (or one query's) requests so far, and the counter it runs within, which each adds to as well.
#[derive(Default, Debug)]
pub struct Requests {
    counts: [AtomicU64; 4],
    bytes: [AtomicU64; 3],  // (by `From`)
    admitted: AtomicU64,    // (the bytes of the SSD tier this statement fills, on its outermost counter: `admit`)
    within: Option<Arc<Requests>>,
}

/// What a counter counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub reads: u64,
    pub lists: u64,
    pub writes: u64,
    pub deletes: u64,
    pub memory: u64, // (bytes, by `From`)
    pub ssd: u64,
    pub bucket: u64,
}

tokio::task_local! {
    static COUNTING: Arc<Requests>;
}

impl Requests {
    /// A counter of its own, adding to the one this task counts into, if any.
    pub fn within_current() -> Arc<Requests> { Arc::new(Requests { within: current(), ..Default::default() }) }

    /// `f` on this counter and on each one it is within (its statement's last).
    fn each(&self, f: impl Fn(&Requests)) {
        let mut at = Some(self);
        while let Some(r) = at {
            f(r);
            at = r.within.as_deref();
        }
    }

    fn add(&self, kind: Kind, n: u64) {
        self.each(|r| {
            r.counts[kind as usize].fetch_add(n, Relaxed);
        });
    }

    fn read_bytes(&self, from: From, n: u64) {
        self.each(|r| {
            r.bytes[from as usize].fetch_add(n, Relaxed);
        });
    }

    /// The outermost counter: the statement's, for a query within it.
    fn root(&self) -> &Requests {
        let mut at = self;
        while let Some(w) = at.within.as_deref() {
            at = w;
        }
        at
    }

    /// Adds `bytes` to this statement's share of the SSD tier, if the share stays at most `most`: whether it did.
    pub fn admit(&self, bytes: u64, most: u64) -> bool {
        self.root().admitted.fetch_update(Relaxed, Relaxed, |a| Some(a.saturating_add(bytes)).filter(|t| *t <= most)).is_ok()
    }

    /// Gives back `bytes` of this statement's share (a fetch that was not started after all).
    pub fn give_back(&self, bytes: u64) {
        self.root().admitted.fetch_update(Relaxed, Relaxed, |a| Some(a.saturating_sub(bytes))).ok();
    }

    /// Which statement this is: the address of its outermost counter, the same for each query within it.
    pub fn id(&self) -> usize { self.root() as *const Requests as usize }

    pub fn counts(&self) -> Counts {
        let [reads, lists, writes, deletes] = std::array::from_fn(|i| self.counts[i].load(Relaxed));
        let [memory, ssd, bucket] = std::array::from_fn(|i| self.bytes[i].load(Relaxed));
        Counts { reads, lists, writes, deletes, memory, ssd, bucket }
    }
}

impl Counts {
    pub fn total(&self) -> u64 { self.reads + self.lists + self.writes + self.deletes }

    /// As EXPLAIN ANALYZE says them.
    pub fn said(&self) -> String {
        format!("{} (reads={}, lists={}, writes={}, deletes={})", self.total(), self.reads, self.lists, self.writes, self.deletes)
    }

    /// As EXPLAIN ANALYZE says the bytes: the total, and each by where it came from.
    pub fn said_bytes(&self) -> String {
        format!("{} (memory={}, ssd={}, bucket={})", self.memory + self.ssd + self.bucket, self.memory, self.ssd, self.bucket)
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

/// `n` bytes of a lake's file read from `from`, into `r` when given, else this task's counter (none: the node's own work,
/// counted only as the node's), as `add` counts requests.
pub fn read_from(r: Option<&Requests>, from: From, n: u64) {
    match r {
        Some(r) => r.read_bytes(from, n),
        None => {
            let _ = COUNTING.try_with(|r| r.read_bytes(from, n));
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
        assert_eq!(query.counts(), Counts { reads: 3, lists: 0, writes: 1, deletes: 2, ..Default::default() });
        assert_eq!(statement.counts(), Counts { reads: 3, lists: 1, writes: 1, deletes: 2, ..Default::default() });
        assert_eq!(statement.counts().said(), "7 (reads=3, lists=1, writes=1, deletes=2)");
        assert!(current().is_none());
    }

    /// The bytes of a lake's file a query read count to it and to its statement, by where they came from; outside any
    /// statement, to neither.
    #[tokio::test]
    async fn a_read_counts_its_bytes_by_where_they_came_from() {
        let statement = Requests::within_current();
        let query = counting(statement.clone(), async {
            let query = Requests::within_current();
            counting(query.clone(), async { read_from(None, From::Ssd, 10) }).await;
            query
        })
        .await;
        read_from(None, From::Bucket, 5); // (outside any statement: the node's own)
        assert_eq!(query.counts(), Counts { ssd: 10, ..Default::default() });
        assert_eq!(statement.counts(), Counts { ssd: 10, ..Default::default() });
        assert_eq!(statement.counts().said_bytes(), "10 (memory=0, ssd=10, bucket=0)");
    }

    /// A statement's share of the SSD tier is shared by its queries; a give-back frees part of it again. Each query
    /// tells its statement from another.
    #[tokio::test]
    async fn a_statement_s_share_of_the_tier_is_shared_by_its_queries() {
        let statement = Requests::within_current();
        let (one, two) = counting(statement.clone(), async { (Requests::within_current(), Requests::within_current()) }).await;
        assert!(one.admit(6, 10));
        assert!(!two.admit(6, 10), "the statement's share is 10: the other query's 6 is past it");
        assert!(two.admit(4, 10));
        one.give_back(4);
        assert!(one.admit(4, 10), "given back, it is the statement's again");
        assert_eq!(one.id(), two.id());
        assert_ne!(one.id(), Requests::within_current().id(), "another statement");
    }
}
