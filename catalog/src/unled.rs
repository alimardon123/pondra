//! A one-off writer that takes no term (ADR-098), and a node that leads late (ADR-105). All it writes is one file of the catalog's
//! log, created only where no other writer's is, so the log's own create condition decides who writes next. That holds while the
//! log's files stay: a leader folds them into the store and deletes each a minute after it was written, and the number of one that
//! is gone is free again. So a file goes out only while the writer's look at the lake is young. An older look, a long statement's or
//! a machine's that slept, claims the next term first: with that term free nobody led since, so nothing was deleted.
//!
//! A node that lives and finds the lake left whole starts late (ADR-105): it answers from its look, and claims its term when a
//! request asks for it, when a second write comes, or after five seconds (`asked`). Until the claim it sends no file of its own
//! but its first, so the log's order is kept by the claim alone.
use crate::clock::Instant;
use crate::log::now_ms;
use crate::node_state::NodeState;
use crate::store::Store;
use crate::terms::{self, Term};
use anyhow::Result;
use object_store::ObjectStoreExt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Mutex, Notify};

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

    /// What the bucket said of file `id`, put as `name` (`slate::put_name`). It is there where it took it, or has one already, another's.
    pub(crate) async fn after_a_file<T>(&self, id: u64, name: Option<String>, put: &object_store::Result<T>) {
        let there = matches!(put, Ok(_) | Err(object_store::Error::AlreadyExists { .. }));
        match self {
            Gate::Led(first) if there => first.holds(id, SURE).await,
            Gate::Led(_) => {}
            Gate::Unled(unled) => unled.after_a_file(id, name, put.is_ok(), there).await,
        }
    }

    /// The store opens whole over the log, with file `id` as its fence: only for a leader, so a writer that has no term claims it first.
    pub(crate) async fn opens(&self, id: u64) -> Result<bool> {
        match self {
            Gate::Led(first) => first.holds(id, FRESH).await,
            Gate::Unled(unled) => {
                if !unled.lead().await? {
                    return Ok(false);
                }
                unled.holds(id, FRESH).await;
            }
        }
        Ok(true)
    }

    /// The writer that took no term, if this is one's.
    pub(crate) fn unled(&self) -> Option<&Arc<Unled>> {
        match self {
            Gate::Led(_) => None,
            Gate::Unled(unled) => Some(unled),
        }
    }
}

/// A statement that runs longer than this takes the term after all, so that a short one beside it doesn't cost it all its work.
const LONG: Duration = Duration::from_secs(5);
/// Reads that waited for their look only, in all, before a late node is asked to lead (`waited`).
const WAITED: u64 = 200;

pub struct Unled {
    store: Store,
    lake: String,
    node: Arc<NodeState>,
    began: Began,
    after: u64,   // the newest term, as it looked
    last: u64,    // the log's last file, as it looked
    addr: String, // the claimer's address; "" for a guest, which claims with no address (`lives`)
    /// The log's files of this writer: the last one sent, and the last one that landed. Both start at `last`. Its own, not
    /// `slate::Put`'s, since it has to wake whoever waits for a file to land.
    files: watch::Sender<(u64, u64)>,
    /// Its last file whose answer was lost, by the name of its put: it may be there all the same (`next`).
    lost: std::sync::Mutex<Option<(u64, String)>>,
    wanted: Notify,                        // someone asks for the lake to be led (`asked`, `leads`)
    ruled: watch::Sender<bool>,            // the late start is over: the lake's log is this node's whole (`rule`)
    ending: AtomicBool,                    // the node is stopping: a file of its own claims no term from here
    waited: AtomicU64,                     // ms that reads waited for their look only (`waited`)
    led: Mutex<Led>,
}

enum Led {
    Not,
    Term(Term, First),
    Over, // its end came: it claims none from here
}

/// The log's file after the last that landed (`Unled::next`): none, one of this writer's, or another writer's.
enum Next {
    Nothing,
    Own,
    Others,
}

/// How a claim ended: it won, the term was taken before, or none is claimed from here (`over`).
enum Claim {
    Won,
    Lost(&'static str),
    Over,
}

impl Unled {
    pub fn new(store: &Store, at: crate::node_state::At<'_>, node: Arc<NodeState>, began: Began, (after, last): (u64, u64), addr: &str) -> Arc<Unled> {
        Arc::new(Unled {
            store: store.clone(),
            lake: at.lake.to_string(),
            node,
            began,
            after,
            last,
            addr: addr.to_string(),
            files: watch::Sender::new((last, last)),
            lost: Default::default(),
            wanted: Notify::new(),
            ruled: watch::Sender::new(false),
            ending: AtomicBool::new(false),
            waited: AtomicU64::new(0),
            led: Mutex::new(Led::Not),
        })
    }

    /// Does this writer live: it has an address, and claims a term of its own (a node that starts late), rather than writing
    /// as a guest with none.
    pub fn lives(&self) -> bool { !self.addr.is_empty() }

    /// Is the late start over: the lake's log is whole here, and nothing waits for the claim any more (`rule`).
    pub fn is_ruled(&self) -> bool { *self.ruled.borrow() }

    /// Claims the term after the one it looked at, unless it holds it already, and says whether it leads (false: it claims none
    /// from here). The claim runs in a task of its own, so whoever asked may go away: a request cut midway would leave a term
    /// that nobody marks or gives back. A term someone else took first restarts this node, as a leader passed is started again.
    pub async fn lead(self: &Arc<Self>) -> Result<bool> {
        if matches!(*self.led.lock().await, Led::Term(..)) {
            return Ok(true);
        }
        let me = self.clone();
        match crate::spawns::untracked(async move { me.claim().await }).await?? {
            Claim::Won => Ok(true),
            Claim::Over => Ok(false),
            Claim::Lost(why) => self.node.life.restart(why, &[]),
        }
    }

    /// `lead`'s claim, under `led`: once the log's files sent have all landed, the number after the last one is looked for. One
    /// there is another writer's, unless a file of this writer reached that number meanwhile: then the look is made again.
    async fn claim(&self) -> Result<Claim> {
        let mut led = self.led.lock().await;
        loop {
            match *led {
                Led::Term(..) => return Ok(Claim::Won),
                Led::Over => return Ok(Claim::Over),
                Led::Not => {}
            }
            let (landed, seen) = (self.landed().await, Began::now());
            match self.next(landed).await? {
                Next::Own => continue,
                Next::Others => return Ok(Claim::Lost("another writer was first")),
                Next::Nothing => {}
            }
            let Some(term) = terms::claim(&self.store, self.after + 1, &self.addr, self.node.at(&self.lake)).await? else {
                return Ok(Claim::Lost("the lake was led since this writer looked at it"));
            };
            // (a guest's term is marked here, as it always was; a node that lives is marked by its `keep_alive`, once it leads)
            if !self.lives() {
                let _ = terms::mark_every(&self.node.tasks, self.store.clone(), term.n);
            }
            let first = First { store: self.store.clone(), node: self.node.clone(), term: term.n, id: landed + 1, seen };
            *led = Led::Term(term, first);
            self.wanted.notify_one(); // (whoever asked for the lake to be led, and waits for it, may go on)
            return Ok(Claim::Won);
        }
    }

    /// The number of the last file it knows to be in the log, as it is now: the one its look ended at, or one of its own since.
    pub fn last_in(&self) -> u64 { self.files.borrow().1 }

    /// The number of the log's last file this writer sent, once every file it sent has landed.
    async fn landed(&self) -> u64 {
        let mut files = self.files.subscribe();
        let landed = files.wait_for(|&(sent, landed)| sent == landed).await.map(|f| f.1);
        landed.unwrap_or(self.last)
    }

    /// Whose is the log's file after `landed`? This writer's when it was sent meanwhile (its own, once it has landed), or when it is the
    /// one whose answer was lost: the bucket took it, and no try has heard so yet. It has landed then.
    async fn next(&self, landed: u64) -> object_store::Result<Next> {
        let (id, at) = (landed + 1, crate::kv::wal_path(landed + 1));
        match self.store.head(&at).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(Next::Nothing),
            Err(e) => return Err(e),
            Ok(_) if self.files.borrow().0 > landed => return Ok(Next::Own),
            Ok(_) => {}
        }
        let lost = self.lost.lock().unwrap().clone();
        match lost {
            Some((n, name)) if n == id && crate::kv::put_as(&self.store, &at, &name).await?.is_some() => {
                self.files.send_modify(|f| *f = (f.0.max(id), f.1.max(id)));
                Ok(Next::Own)
            }
            _ => Ok(Next::Others),
        }
    }

    /// `statement` run, and once it has taken `LONG`, the next term claimed beside it, with a file of its own in the log.
    /// (A guest's: a node that lives asks for its lake to be led instead, `asked`.)
    pub async fn beside<T>(self: &Arc<Self>, cat: &crate::store::Catalog, statement: impl Future<Output = T>) -> T {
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
        if let Led::Term(t, _) = &*led {
            return Some((self.store.clone(), t.n));
        }
        *led = Led::Over;
        None
    }

    /// The term this writer claimed, if it did: what a late start leads (`cluster::leads`).
    pub async fn claimed(&self) -> Option<Term> {
        match &*self.led.lock().await {
            Led::Term(t, _) => Some(t.clone()),
            _ => None,
        }
    }

    /// Before a file of the log goes out (`id`): the claim first, when one is due, which is when the look is old, or this writer
    /// lives and the file is not its first. Only then is the file sent: nobody waits for a file that itself waits for the claim.
    /// False: a claim is due and none is made any more, so the file may not go out.
    async fn before_a_file(self: &Arc<Self>, id: u64) -> Result<bool> {
        let due = self.began.age() >= FRESH || (self.lives() && !self.ending.load(Relaxed) && id != self.last + 1);
        if due && !self.lead().await? {
            return Ok(false);
        }
        if self.began.age() >= FRESH {
            self.holds(id, FRESH).await;
        }
        self.files.send_modify(|f| f.0 = id);
        Ok(true)
    }

    /// The first file after its claim is this writer's still, if `id` is that one (`First::holds`). True: it leads. Asked only once the look is
    /// old: until then no number after it was deleted, and nothing waits for a claim that is on its way.
    async fn holds(&self, id: u64, within: Duration) -> bool {
        let led = self.led.lock().await;
        if let Led::Term(_, first) = &*led {
            first.holds(id, within).await;
        }
        matches!(*led, Led::Term(..))
    }

    /// The bucket took file `id` (`took`), or has another's there (`there`), or it isn't known to: it may or may not be in the log, and nobody
    /// waits for it (`next` tells by `name`, its put's, whose it is). An answer too late to be believed sends the statement back to run
    /// again: its job says whether it is in.
    async fn after_a_file(&self, id: u64, name: Option<String>, took: bool, there: bool) {
        if !there {
            *self.lost.lock().unwrap() = name.map(|name| (id, name));
        }
        self.files.send_modify(|f| match took {
            true => f.1 = id,
            false => f.0 = f.1,
        });
        if there && self.began.age() >= SURE && !self.holds(id, SURE).await {
            self.node.life.restart("the bucket's answer came too late to tell whose file is in the log", &[]);
        }
    }

    /// Is what this node has the lake's whole log, so that a read which began before this was asked is current? Ruled: yes. A file of
    /// this writer that has landed since: yes, as nobody else's had its number. Otherwise the number after the log's last file is
    /// looked for, once the files sent have landed: absent, and the look is young (`FRESH`) or the term is held, is yes (nobody has
    /// answered a write since the look); absent otherwise, this node claims first and looks again. Present is no.
    pub async fn current(self: &Arc<Self>) -> Result<bool> {
        let before = self.last_in();
        loop {
            if self.is_ruled() {
                return Ok(true);
            }
            let landed = self.landed().await;
            if landed > before {
                return Ok(true);
            }
            match self.next(landed).await {
                Ok(Next::Own) => continue,
                Ok(Next::Others) => return Ok(false),
                Ok(Next::Nothing) => {
                    if self.began.age() < FRESH || self.holds(landed + 1, FRESH).await {
                        return Ok(true);
                    }
                    if !self.lead().await? {
                        return Err(stopping_now());
                    }
                }
                Err(e) => return Err(crate::codes::coded("08006", format!("this node can't read its lake's bucket to see what it holds: {e}"))),
            }
        }
    }

    /// Waits until someone asks for the lake to be led (`leads`, `waited`, `ask`), `cap` at most.
    pub async fn asked(&self, cap: Duration) { let _ = tokio::time::timeout(cap, self.wanted.notified()).await; }

    /// The lake is to be led now, by whoever waits in `asked`: a node that others reach asks for it at its start.
    pub fn ask(&self) { self.wanted.notify_one(); }

    /// Asks for the lake to be led, and waits until this node rules it (`rule`): what needs a leader does this first. A node that
    /// stops or starts again meanwhile turns it away, as its door does.
    pub async fn leads(&self) -> Result<()> {
        self.ask();
        let stopping = std::pin::pin!(self.node.drain.closing());
        match futures::future::select(std::pin::pin!(self.wait_ruled()), stopping).await {
            futures::future::Either::Left(_) => Ok(()),
            futures::future::Either::Right(_) => Err(stopping_now()),
        }
    }

    /// A read was done, and only its look was still out for `ms`: past `WAITED` in all, the lake is asked to be led (`asked`).
    pub fn waited(&self, ms: u64) {
        if self.waited.fetch_add(ms, Relaxed) + ms > WAITED {
            self.wanted.notify_one();
        }
    }

    /// Waits until a file of this writer has landed, or the lake is ruled: what a log writer waits for before it gives a line.
    pub async fn wrote(&self) {
        let last = self.last;
        let landed = async {
            let mut files = self.files.subscribe();
            let _ = files.wait_for(|&(_, landed)| landed > last).await;
        };
        let _ = futures::future::select(std::pin::pin!(landed), std::pin::pin!(self.wait_ruled())).await;
    }

    /// Waits until the lake is ruled: a late node's doors that take connections wait for it (`node::late`).
    pub async fn wait_ruled(&self) {
        let mut ruled = self.ruled.subscribe();
        let _ = ruled.wait_for(|&r| r).await;
    }

    /// The node is stopping: a file of its own claims no term from here on (`before_a_file`).
    pub fn end(&self) { self.ending.store(true, Relaxed); }

    /// The late start is over: the lake is this node's to lead, and what waits for it may go on (`leads`).
    pub fn rule(&self) { let _ = self.ruled.send_replace(true); }
}

/// What waits for a node's claim is told when the node stops first: the client asks again, as it does for a restart.
fn stopping_now() -> anyhow::Error { crate::codes::coded("57P03", "this node is stopping: ask again") }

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

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    /// A read asked while this node's own file is on its way is current once that file has landed, whatever another writer put after it: the
    /// read began before that one's answer. A read asked after it is not.
    #[tokio::test]
    async fn a_read_is_current_by_its_own_nodes_file_landed_since_it_was_asked() -> Result<()> {
        let store: Store = Arc::new(InMemory::new());
        let node = NodeState::unhosted();
        let unled = Unled::new(&store, node.at("memory://t"), node.clone(), Began::now(), (1, 5), "here");
        assert!(unled.before_a_file(6).await?, "its first file takes no term");
        let asked = tokio::spawn({
            let unled = unled.clone();
            async move { unled.current().await }
        });
        tokio::task::yield_now().await; // (asked, and waiting for the file sent)
        assert!(!asked.is_finished());
        for id in [6, 7] {
            store.put(&crate::kv::wal_path(id), object_store::PutPayload::new()).await?; // (its own, and another writer's after it)
        }
        unled.after_a_file(6, None, true, true).await;
        assert!(asked.await??, "nobody else had its file's number");
        assert!(!unled.current().await?, "another writer's file is there since");
        Ok(())
    }
}
