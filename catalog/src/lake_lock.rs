//! The lake's lock (`App::lock`), with group commit's turns: see `LakeLock`. Row locks are `locks.rs`'s. And the writes whose
//! asker went away before their answer (`Left`), which the lock waits for.
use crate::landing::UnderWay;
use crate::store::Lake;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Weak};
use tokio::sync::oneshot;

/// The lake's lock (`App::lock`). What rewrites table metadata, or checks rows against what the lake holds and commits them,
/// takes it whole (`lock`), one at a time. A transaction's COMMIT of rows alone takes a turn of it instead (`turn`, group
/// commit): its checks and its flush's place in the log are one transaction's at a time, and its flush is waited for outside
/// them, so the commits of transactions that write other rows share one flush, as plain INSERTs share one in the log already.
/// The whole lock waits for the commits in flight to land, and no turn starts while it waits, so whoever holds it sees every
/// commit before it, as when each commit held the lock through its flush. A turn sees the commits in flight (`Turn::wait_rows`).
/// Whoever held it may have gone away with a write still on its way (a request's caller gone, a timeout): the next waits for
/// that write too, before it reads the lake (`settled`, invariant 531).
pub struct LakeLock {
    lake: Weak<Lake>, // (whose it is: the lake's sequencer and catalog say which writes were left)
    whole: tokio::sync::RwLock<()>,
    checks: tokio::sync::Mutex<()>,
    flying: std::sync::Mutex<(u64, Vec<(u64, Arc<Flown>)>)>, // (the last commit's number, and the commits in flight)
    landed: tokio::sync::Notify,
    owed: std::sync::Mutex<Vec<(u64, Owed)>>, // what stopped statements still owe the lake, in order (`owe`)
}

/// What a stopped statement still owes the lake (`LakeLock::owe`). It may run twice: doing it again changes nothing more.
pub type Owed = Arc<dyn Fn(Arc<Lake>) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// The rows a commit in flight writes: per table, the keys `txn::conflicts` checks (a keyed table's, an append table's row ids).
pub type Flown = BTreeMap<String, HashSet<Vec<String>>>;

/// The writes whose asker went away before their answer came: its call dropped, as a follower died, a timeout passed or a
/// client closed its connection. Such a write may land yet, but what its asker held for it is let go at once: the lake's lock,
/// a hold of a table's appends. One that took the lock then read the table as it was before that write and wrote its entry over
/// it, so files whose rows were in (and said to be, when they were sent again) went. A catalog keeps one for its writes and a
/// sequencer one for its flushes: whoever comes next waits for them first (`settle`).
#[derive(Default)]
pub struct Left {
    left: AtomicU64, // how many, since the node started
    seen: AtomicU64, // how many of them have landed, or made nothing
}

impl Left {
    /// The answer to a write that `said` brings: a write left if it is dropped before.
    pub fn answer<T>(self: &Arc<Self>, said: oneshot::Receiver<T>) -> Answer<T> { Answer { said, asked: self.asked(), way: UnderWay::default() } }

    /// An answer there already.
    pub fn answered<T>(self: &Arc<Self>, v: T) -> Answer<T> {
        let (tell, said) = oneshot::channel();
        let _ = tell.send(v);
        self.answer(said)
    }

    /// A write asked for now: left, if this is dropped before it is `heard`.
    pub fn asked(self: &Arc<Self>) -> Asked { Asked { left: self.clone(), heard: false } }

    /// How many were left that haven't been waited for.
    #[cfg(test)]
    pub(crate) fn unseen(&self) -> u64 { self.left.load(Relaxed) - self.seen.load(Relaxed) }

    /// `landed`, waited for when a write was left since the last time: true once every write asked for before it has landed.
    pub async fn settle(&self, landed: impl std::future::Future<Output = bool> + Send) {
        let left = self.left.load(Relaxed); // (its asker counted it, and then let go of what this caller now holds)
        if left > self.seen.load(Relaxed) && Box::pin(landed).await {
            self.seen.fetch_max(left, Relaxed);
        }
    }
}

/// A write asked for (`Left::asked`).
pub struct Asked {
    left: Arc<Left>,
    heard: bool,
}

impl Asked {
    /// Its answer came.
    pub fn heard(mut self) { self.heard = true }
}

impl Drop for Asked {
    fn drop(&mut self) {
        if !self.heard {
            self.left.left.fetch_add(1, Relaxed);
        }
    }
}

/// A write's answer, for whoever asked for it to await (`Left::answer`).
pub struct Answer<T> {
    said: oneshot::Receiver<T>,
    asked: Asked,
    way: UnderWay, // (until it comes; nobody's, where no statement answers for the write)
}

impl<T> Answer<T> {
    /// Nobody waits for it, and nothing was held for it: no write left on its way.
    pub fn unawaited(self) { self.asked.heard() }

    /// The write is on `way` until its answer is in: no cancel or timeout says its statement was stopped (`landing`).
    pub fn on_its_way(self, way: UnderWay) -> Self { Answer { way, ..self } }
}

/// Its error: the writer ended before it answered, as a leader does that finds another in its place, and the write may be in the
/// lake. Whoever asked hears that (40003), never a plain failure, and the locks held for it wait (`log::unanswered`).
impl<T> std::future::Future for Answer<T> {
    type Output = anyhow::Result<T>;
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let out = std::pin::Pin::new(&mut self.said).poll(cx);
        self.asked.heard |= out.is_ready();
        if let std::task::Poll::Ready(Ok(_)) = out {
            std::mem::take(&mut self.way).landed();
        }
        let unheard = |_| crate::log::Refusal { why: "this lake's leader stopped leading before it said whether this landed".into(), lost: true }.told("txn:");
        out.map(|said| said.map_err(unheard))
    }
}

impl LakeLock {
    /// `lake`'s lock.
    pub fn of(lake: &Arc<Lake>) -> LakeLock { LakeLock::on(Arc::downgrade(lake)) }

    fn on(lake: Weak<Lake>) -> LakeLock { LakeLock { lake, whole: Default::default(), checks: Default::default(), flying: Default::default(), landed: Default::default(), owed: Default::default() } }

    /// The lake it is of, while it is open.
    pub fn lake(&self) -> Option<Arc<Lake>> { self.lake.upgrade() }

    /// The whole lock: once the commits in flight have landed, and what stopped statements owe the lake is done (`owe`).
    pub async fn lock(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> { self.caught_up(self.whole.write().await).await }

    /// The whole lock as `lock` gives it, where nobody has it or waits for it.
    pub async fn free(&self) -> Option<tokio::sync::RwLockWriteGuard<'_, ()>> { Some(self.caught_up(self.try_lock().ok()?).await) }

    /// `whole`, once the lake is as its holder must find it.
    async fn caught_up<'a>(&self, whole: tokio::sync::RwLockWriteGuard<'a, ()>) -> tokio::sync::RwLockWriteGuard<'a, ()> {
        self.settled().await;
        self.paid().await;
        whole
    }

    /// What a stopped statement still has to do under this lock (an ALTER's rule, taken off again), kept from its `Drop`, which
    /// can't wait for the lock: whoever takes the whole lock next does it first, so nobody reads what it left.
    pub fn owe(&self, what: Owed) {
        let mut owed = self.owed.lock().unwrap_or_else(|e| e.into_inner());
        let id = owed.last().map_or(0, |(n, _)| n + 1); // (above every one still here)
        owed.push((id, what));
    }

    /// What is owed is done, in order, each forgotten once it is: one whose caller is cancelled midway is done again by the next.
    /// With nothing owed, as nearly always, one look at a mutex.
    async fn paid(&self) {
        loop {
            let next = self.owed.lock().unwrap_or_else(|e| e.into_inner()).first().cloned();
            let (Some((id, what)), Some(lake)) = (next, self.lake()) else { return }; // (its lake is closed: nothing is written)
            what(lake).await;
            self.owed.lock().unwrap_or_else(|e| e.into_inner()).retain(|(n, _)| *n != id);
        }
    }

    /// The writes left on their way by whoever held this lock before are in, or made nothing: the sequencer's flushes, then
    /// the catalog's writes. At once when there are none, as there nearly always are.
    async fn settled(&self) {
        let Some(lake) = self.lake() else { return }; // (its lake is closed: nothing is written)
        if let Some(crate::log::To::Local(seq)) = lake.to.get() {
            seq.settled().await;
        }
        lake.cat.settled().await;
    }

    /// The lock, if nobody holds it now: a look, for the sequencer's own waits. Whoever goes on to write under it takes `lock`, or `free`.
    pub(crate) fn try_lock(&self) -> std::result::Result<tokio::sync::RwLockWriteGuard<'_, ()>, tokio::sync::TryLockError> { self.whole.try_write() }

    /// A transaction's turn to check its rows and queue its flush.
    pub async fn turn(&self) -> Turn<'_> {
        let shared = self.whole.read().await;
        let checks = Some(self.checks.lock().await);
        self.settled().await;
        Turn { lock: self, checks, _shared: shared }
    }

    /// Waits until no commit in flight writes what `meets` says it does.
    async fn wait_until(&self, meets: impl Fn(&Flown) -> bool) {
        loop {
            let landed = self.landed.notified();
            tokio::pin!(landed);
            landed.as_mut().enable(); // (a landing from here on wakes it: none is missed between the look and the wait)
            if !self.flying.lock().unwrap().1.iter().any(|(_, f)| meets(f)) {
                return self.settled().await; // (one no longer in flight as its asker went away: its flush may not have landed)
            }
            landed.await;
        }
    }
}

/// A transaction's turn of the lake's lock (`LakeLock::turn`): its checks, then its flush queued (`fly`), then the next
/// transaction's checks (`checked`). Kept to the end of its commit, which a whole lock waits for.
pub struct Turn<'a> {
    lock: &'a LakeLock,
    checks: Option<tokio::sync::MutexGuard<'a, ()>>,
    _shared: tokio::sync::RwLockReadGuard<'a, ()>,
}

impl<'a> Turn<'a> {
    /// Waits for the commits in flight that write one of `keys` of `table`, so the checks that follow read their rows.
    pub async fn wait_rows(&self, table: &str, keys: &HashSet<Vec<String>>) {
        if !keys.is_empty() {
            self.lock.wait_until(|f| f.get(table).is_some_and(|k| k.iter().any(|k| keys.contains(k)))).await;
        }
    }

    /// Waits for the commits in flight that write `table` at all: its checks read more than its own rows' keys (a UNIQUE's
    /// values, an ON CONFLICT's targets, a keyed COPY's rows).
    pub async fn wait_table(&self, table: &str) { self.lock.wait_until(|f| f.contains_key(table)).await }

    /// Its flush is queued: in flight until the `Flight` is dropped, once it has landed (or failed).
    pub fn fly(&self, flown: Arc<Flown>) -> Flight<'a> {
        let mut flying = self.lock.flying.lock().unwrap();
        flying.0 += 1;
        let n = flying.0;
        flying.1.push((n, flown));
        Flight { lock: self.lock, n }
    }

    /// Its checks are done: the next transaction's start.
    pub fn checked(&mut self) { self.checks = None; }
}

/// A commit in flight (`Turn::fly`).
pub struct Flight<'a> {
    lock: &'a LakeLock,
    n: u64,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.lock.flying.lock().unwrap().1.retain(|(n, _)| *n != self.n);
        self.lock.landed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Flush, Sequencer};
    use std::time::Duration;

    fn flown(table: &str, keys: &[&str]) -> Flown { BTreeMap::from([(table.to_string(), keys.iter().map(|k| vec![k.to_string()]).collect())]) }

    /// Whoever takes the lock, whole or a turn, reads the lake with every write asked for under it before, though its asker
    /// went away without waiting for it: a flush still queued, a catalog write on its way (invariant 531).
    #[tokio::test]
    async fn a_write_whose_asker_went_away_is_in_before_the_next_holds_the_lock() -> anyhow::Result<()> {
        let lake = Lake::open(&format!("memory://left-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        let lock = LakeLock::of(&lake);
        let put = |key: &str| vec![(key.to_string(), b"1".to_vec())];
        for (n, turn) in [false, true, false, true].into_iter().enumerate() {
            let (flushed, written) = (format!("x/flushed-{n}"), format!("x/written-{n}"));
            let whole = lock.lock().await;
            drop(seq.enqueue(Flush { puts: put(&flushed), ..Default::default() }).await?);
            drop(lake.cat.write(put(&written), &[]).await?);
            drop(whole);
            let next = match turn {
                true => Err(lock.turn().await),
                false => Ok(lock.lock().await),
            };
            for key in [flushed, written] {
                assert!(lake.cat.get_raw(&key).await?.is_some(), "{key}: in (a turn: {turn})");
            }
            drop(next);
        }
        // (a turn already checking its rows, as another's flush that writes them is left)
        let mut a = lock.turn().await;
        let queued = seq.enqueue(Flush { puts: put("x/flown"), ..Default::default() }).await?;
        let flight = a.fly(flown("t", &["1"]).into());
        a.checked();
        let b = lock.turn().await;
        let rows: HashSet<Vec<String>> = [vec!["1".to_string()]].into();
        let mut waits = Box::pin(b.wait_rows("t", &rows));
        assert!(futures::poll!(&mut waits).is_pending(), "a row in flight");
        drop((queued, flight));
        waits.await;
        assert!(lake.cat.get_raw("x/flown").await?.is_some(), "its flush is in, though nobody waited for it");
        drop((a, b));
        // (and nothing is waited for where every asker heard its answer)
        assert_eq!(seq.left_unseen() + lake.cat.left.unseen(), 0);
        lake.cat.close().await
    }

    /// Whoever waits for the flushes left is never held up by the pause that waits for the upkeep: the upkeep's own round takes
    /// the lock, and may hold its count of the pause (`Sequencer::tiering`) as it does.
    #[tokio::test]
    async fn a_paused_sequencer_goes_on_for_whoever_waits_for_the_flushes_left() -> anyhow::Result<()> {
        let lake = Lake::open(&format!("memory://paused-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let lock = Arc::new(LakeLock::of(&lake));
        let seq = Sequencer::start(lake.clone(), Some(crate::log::Pace { rows: 0, lock: lock.clone() })).await?;
        lake.backlog.passed(u64::MAX, 1); // (writers are paused until it is tiered)
        let tiering = seq.tiering();
        drop(seq.enqueue(Flush { puts: vec![("x/left".into(), b"1".to_vec())], ..Default::default() }).await?);
        let held = tokio::time::timeout(Duration::from_secs(10), lock.lock()).await.expect("the round takes the lock");
        assert!(lake.cat.get_raw("x/left").await?.is_some(), "and the flush left is in");
        let mut next = Box::pin(seq.submit(Flush { puts: vec![("x/next".into(), b"1".to_vec())], ..Default::default() }));
        assert!(tokio::time::timeout(Duration::from_millis(200), &mut next).await.is_err(), "a writer's own waits for the round still");
        drop((held, tiering));
        lake.backlog.passed(u64::MAX, 0);
        next.await?;
        lake.cat.close().await
    }

    /// What a stopped statement owes runs at the next `lock`, before it returns; one whose lock-taker was cancelled midway is
    /// still owed, so the lock after runs it again, and then it is gone. (Its undo is written twice: once more is the same.)
    #[tokio::test]
    async fn an_owed_thing_runs_at_the_next_lock_and_again_when_cancelled_midway() -> anyhow::Result<()> {
        let lake = Lake::open(&format!("memory://owed-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let lock = LakeLock::of(&lake);
        let runs = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let counted = runs.clone();
        lock.owe(Arc::new(move |lake: Arc<Lake>| -> futures::future::BoxFuture<'static, ()> {
            let counted = counted.clone();
            Box::pin(async move {
                counted.fetch_add(1, Relaxed);
                tokio::time::sleep(Duration::from_millis(200)).await;
                let _ = lake.cat.commit(vec![("x/owed".into(), b"1".to_vec())], &[]).await;
            })
        }));
        assert!(tokio::time::timeout(Duration::from_millis(50), lock.lock()).await.is_err(), "cancelled while the owed thing runs");
        assert_eq!(runs.load(Relaxed), 1);
        drop(lock.lock().await);
        assert_eq!(runs.load(Relaxed), 2, "still owed: the next lock runs it again");
        assert!(lake.cat.get_raw("x/owed").await?.is_some(), "and it landed");
        drop(lock.lock().await);
        assert_eq!(runs.load(Relaxed), 2, "done once, it is gone");
        lake.cat.close().await
    }

    #[tokio::test]
    async fn turns_check_one_at_a_time_and_their_flushes_fly_together() {
        let lock = Arc::new(LakeLock::on(Weak::new()));
        let mut a = lock.turn().await;
        let second = tokio::spawn({
            let lock = lock.clone();
            async move { drop(lock.turn().await) }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!second.is_finished(), "a second turn waits while the first checks");
        let flight = a.fly(flown("t", &["1"]).into());
        a.checked();
        tokio::time::timeout(Duration::from_secs(5), second).await.expect("checked: the next turn goes, the first in flight").unwrap();
        drop(flight);
    }

    #[tokio::test]
    async fn a_turn_waits_for_the_flights_that_write_its_rows_or_its_table() {
        let lock = Arc::new(LakeLock::on(Weak::new()));
        let mut a = lock.turn().await;
        let flight = a.fly(flown("t", &["1", "2"]).into());
        a.checked();
        drop(a); // (its turn's end: the flight is the lock's)
        let b = lock.turn().await;
        let other: HashSet<Vec<String>> = [vec!["3".to_string()]].into();
        tokio::time::timeout(Duration::from_millis(500), b.wait_rows("t", &other)).await.expect("other rows: no wait");
        tokio::time::timeout(Duration::from_millis(500), b.wait_rows("u", &[vec!["1".to_string()]].into())).await.expect("another table: no wait");
        tokio::time::timeout(Duration::from_millis(500), b.wait_table("u")).await.expect("another table: no wait");
        let mine: HashSet<Vec<String>> = [vec!["2".to_string()]].into();
        assert!(tokio::time::timeout(Duration::from_millis(50), b.wait_rows("t", &mine)).await.is_err(), "a row in flight: it waits");
        assert!(tokio::time::timeout(Duration::from_millis(50), b.wait_table("t")).await.is_err(), "its table in flight: it waits");
        let landing = async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(flight);
        };
        let (_, waited) = tokio::join!(landing, tokio::time::timeout(Duration::from_secs(5), b.wait_rows("t", &mine)));
        waited.expect("landed: it goes on");
        b.wait_table("t").await;
    }

    #[tokio::test]
    async fn the_whole_lock_waits_for_the_flights_and_no_turn_passes_it() {
        let lock = Arc::new(LakeLock::on(Weak::new()));
        let mut a = lock.turn().await;
        let flight = a.fly(flown("t", &["1"]).into());
        a.checked();
        let whole = tokio::spawn({
            let lock = lock.clone();
            async move { drop(lock.lock().await) }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let later = tokio::spawn({
            let lock = lock.clone();
            async move { drop(lock.turn().await) }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!whole.is_finished(), "the whole lock waits for the commit in flight");
        assert!(!later.is_finished(), "a turn asked after it waits behind it");
        assert!(lock.try_lock().is_err());
        drop(flight);
        drop(a);
        tokio::time::timeout(Duration::from_secs(5), whole).await.expect("landed: the whole lock is had").unwrap();
        tokio::time::timeout(Duration::from_secs(5), later).await.expect("then the turn").unwrap();
        assert!(lock.try_lock().is_ok());
    }
}
