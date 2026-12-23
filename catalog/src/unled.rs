//! A one-off writer that takes no term (ADR-098). All it writes is one file of the catalog's log, created only where no other
//! writer's is, so the log's own create condition decides who writes next. That holds while the log's files stay: a leader
//! folds them into the store and deletes each a minute after it was written, and the number of one that is gone is free
//! again. So a file goes out only while the writer's look at the lake is young. An older look, a long statement's or a machine's
//! that slept, claims the next term first: with that term free nobody led since, so nothing was deleted.
use crate::clock::Instant;
use crate::log::now_ms;
use crate::node_state::NodeState;
use crate::store::Store;
use crate::terms;
use anyhow::Result;
use object_store::ObjectStoreExt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// When a writer began its look at the lake, before the first request, on both of the machine's clocks: one stands still while
/// the machine sleeps, the other may be set back.
#[derive(Clone, Copy)]
pub struct Began {
    at: Instant,
    wall_ms: u64,
}

impl Began {
    pub fn now() -> Began { Began { at: Instant::now(), wall_ms: now_ms() } }

    pub(crate) fn age(&self) -> Duration { self.at.elapsed().max(Duration::from_millis(now_ms().saturating_sub(self.wall_ms))) }

    /// A look begun `d` ago, on both clocks.
    #[cfg(test)]
    pub(crate) fn ago(d: Duration) -> Began { Began { at: Instant::now() - d, wall_ms: now_ms().saturating_sub(d.as_millis() as u64) } }
}

/// A file goes out with no term while the look is younger than this.
const FRESH: Duration = Duration::from_secs(40);
/// What went out with no term is in the log when its answer came before this: the collector leaves each file a minute
/// (`kv::slate`'s `collector_of`), so its number was never another's.
const SURE: Duration = Duration::from_secs(50);
/// A statement that runs longer than this takes the term after all, so that a short one beside it doesn't cost it all its work.
const LONG: Duration = Duration::from_secs(5);

/// The first file of the log that a writer sends once it holds a term (`term`): number `id`, which was nobody's when it looked (`seen`).
/// One it sends much later may have been a one-off writer's file, which a leader has folded and deleted since. That leader
/// claimed first, so with this term the newest still nothing was deleted. Its later files need no asking: after its first, only a leader's
/// fence takes a number of its log, and fences stay.
pub(crate) struct First {
    store: Store,
    node: Arc<NodeState>,
    term: u64,
    id: u64,
    seen: Began,
}

impl First {
    /// The number of its first file is its own still, or that file is long in: else the statement, or the node, runs again.
    async fn holds(&self, id: u64, within: Duration) {
        if id == self.id && self.seen.age() >= within && !terms::newest_still(&self.store, self.term).await {
            self.node.life.restart("the lake was led since this writer looked at it", &[]);
        }
    }
}

/// When a file of the log may go out, and its answer be believed, for a writer that goes on from a look at the lake (`kv::View`).
pub(crate) enum Gate {
    Led(First),
    Unled(Arc<Unled>),
}

impl Gate {
    /// The gate of a writer that holds term `term` and looked at the lake at `seen`, where the log ended before file `id`.
    pub(crate) fn led(store: &Store, node: &Arc<NodeState>, term: u64, id: u64, seen: Began) -> Gate { Gate::Led(First { store: store.clone(), node: node.clone(), term, id, seen }) }

    /// Before file `id` goes out: may it? (`Unled::before_a_file`)
    pub(crate) async fn before_a_file(&self, id: u64) -> Result<bool> {
        match self {
            Gate::Led(first) => first.holds(id, FRESH).await,
            Gate::Unled(unled) => return unled.before_a_file(id).await,
        }
        Ok(true)
    }

    /// The bucket has file `id`: this writer's, or another's that the store asks about next (it takes its own for written).
    pub(crate) async fn after_a_file(&self, id: u64) {
        match self {
            Gate::Led(first) => first.holds(id, SURE).await,
            Gate::Unled(unled) => unled.after_a_file(id).await,
        }
    }
}

pub struct Unled {
    store: Store,
    lake: String,
    node: Arc<NodeState>,
    began: Began,
    after: u64, // the newest term, as it looked
    last: u64,  // the log's last file, as it looked
    led: Mutex<Led>,
}

enum Led {
    Not,
    Term(First),
    Over, // its end came: it claims none from here
}

impl Unled {
    pub fn new(store: &Store, at: crate::node_state::At<'_>, node: Arc<NodeState>, began: Began, (after, last): (u64, u64)) -> Arc<Unled> {
        Arc::new(Unled { store: store.clone(), lake: at.lake.to_string(), node, began, after, last, led: Mutex::new(Led::Not) })
    }

    /// Claims the term after the one it looked at, unless it has: does it lead now? Marked alive from then on, as any
    /// writer's that leads. A term someone else claimed since, or a file that is there already, sends the statement back to run again, with its job.
    pub async fn lead(&self) -> Result<bool> {
        let mut led = self.led.lock().await;
        if let Led::Not = *led {
            let seen = Began::now();
            if self.store.head(&crate::kv::wal_path(self.last + 1)).await.is_ok() {
                self.node.life.restart("another writer was first", &[]); // (before it claims a term that it could only give back)
            }
            let Some(term) = terms::claim(&self.store, self.after + 1, "", self.node.at(&self.lake)).await? else {
                self.node.life.restart("the lake was led since this writer looked at it", &[]);
            };
            let _ = terms::mark_every(&self.node.tasks, self.store.clone(), term.n);
            *led = Led::Term(First { store: self.store.clone(), node: self.node.clone(), term: term.n, id: self.last + 1, seen });
        }
        Ok(matches!(*led, Led::Term(_)))
    }

    /// `statement` run, and once it has taken `LONG`, the next term claimed beside it, with a file of its own in the log.
    pub async fn beside<T>(&self, cat: &crate::store::Catalog, statement: impl Future<Output = T>) -> T {
        let mut statement = std::pin::pin!(statement);
        if let Ok(done) = tokio::time::timeout(LONG, statement.as_mut()).await {
            return done;
        }
        let leads = async {
            if self.lead().await.is_ok_and(|leads| leads) {
                let _ = cat.begin().await;
            }
        };
        futures::join!(statement, leads).0
    }

    /// The term it claimed after all, to be given back. It claims none from here.
    pub async fn over(&self) -> Option<(Store, u64)> {
        let mut led = self.led.lock().await;
        match &*led {
            Led::Term(first) => Some((self.store.clone(), first.term)),
            _ => {
                *led = Led::Over;
                None
            }
        }
    }

    /// Before file `id` of the log goes out: may it? Not where the look is old and no term is claimed any more (`over`).
    async fn before_a_file(&self, id: u64) -> Result<bool> {
        if self.began.age() >= FRESH && !self.lead().await? {
            return Ok(false);
        }
        if let Led::Term(first) = &*self.led.lock().await {
            first.holds(id, FRESH).await;
        }
        Ok(true)
    }

    /// The bucket has file `id`. An answer too late to be believed sends the statement back to run again: its job says whether it is in.
    async fn after_a_file(&self, id: u64) {
        match &*self.led.lock().await {
            Led::Term(first) => first.holds(id, SURE).await,
            _ if self.began.age() >= SURE => self.node.life.restart("the bucket's answer came too late to tell whose file is in the log", &[]),
            _ => {}
        }
    }
}

impl std::fmt::Debug for Unled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a writer that looked at {} after term {}", self.lake, self.after) }
}

impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Gate::Led(first) => write!(f, "a writer that leads term {}", first.term),
            Gate::Unled(unled) => unled.fmt(f),
        }
    }
}
