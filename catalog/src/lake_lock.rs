//! The lake's lock (`App::lock`), with group commit's turns: see `LakeLock`. Row locks are `locks.rs`'s.
use std::collections::{BTreeMap, HashSet};

/// The lake's lock (`App::lock`). What rewrites table metadata, or checks rows against what the lake holds and commits them,
/// takes it whole (`lock`), one at a time. A transaction's COMMIT of rows alone takes a turn of it instead (`turn`, group
/// commit): its checks and its flush's place in the log are one transaction's at a time, and its flush is waited for outside
/// them, so the commits of transactions that write other rows share one flush, as plain INSERTs share one in the log already.
/// The whole lock waits for the commits in flight to land, and no turn starts while it waits, so whoever holds it sees every
/// commit before it, as when each commit held the lock through its flush. A turn sees the commits in flight (`Turn::wait_rows`).
#[derive(Default)]
pub struct LakeLock {
    whole: tokio::sync::RwLock<()>,
    checks: tokio::sync::Mutex<()>,
    flying: std::sync::Mutex<(u64, Vec<(u64, Flown)>)>, // (the last commit's number, and the commits in flight)
    landed: tokio::sync::Notify,
}

/// The rows a commit in flight writes: per table, the keys `txn::conflicts` checks (a keyed table's, an append table's row ids).
pub type Flown = BTreeMap<String, HashSet<Vec<String>>>;

impl LakeLock {
    /// The whole lock: once the commits in flight have landed.
    pub async fn lock(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> { self.whole.write().await }

    pub fn try_lock(&self) -> std::result::Result<tokio::sync::RwLockWriteGuard<'_, ()>, tokio::sync::TryLockError> { self.whole.try_write() }

    /// A transaction's turn to check its rows and queue its flush.
    pub async fn turn(&self) -> Turn<'_> {
        let shared = self.whole.read().await;
        let checks = Some(self.checks.lock().await);
        Turn { lock: self, checks, _shared: shared }
    }

    /// Waits until no commit in flight writes what `meets` says it does.
    async fn wait_until(&self, meets: impl Fn(&Flown) -> bool) {
        loop {
            let landed = self.landed.notified();
            tokio::pin!(landed);
            landed.as_mut().enable(); // (a landing from here on wakes it: none is missed between the look and the wait)
            if !self.flying.lock().unwrap().1.iter().any(|(_, f)| meets(f)) {
                return;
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
    pub fn fly(&self, flown: Flown) -> Flight<'a> {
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
    use std::sync::Arc;
    use std::time::Duration;

    fn flown(table: &str, keys: &[&str]) -> Flown { BTreeMap::from([(table.to_string(), keys.iter().map(|k| vec![k.to_string()]).collect())]) }

    #[tokio::test]
    async fn turns_check_one_at_a_time_and_their_flushes_fly_together() {
        let lock = Arc::new(LakeLock::default());
        let mut a = lock.turn().await;
        let second = tokio::spawn({
            let lock = lock.clone();
            async move { drop(lock.turn().await) }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!second.is_finished(), "a second turn waits while the first checks");
        let flight = a.fly(flown("t", &["1"]));
        a.checked();
        tokio::time::timeout(Duration::from_secs(5), second).await.expect("checked: the next turn goes, the first in flight").unwrap();
        drop(flight);
    }

    #[tokio::test]
    async fn a_turn_waits_for_the_flights_that_write_its_rows_or_its_table() {
        let lock = Arc::new(LakeLock::default());
        let mut a = lock.turn().await;
        let flight = a.fly(flown("t", &["1", "2"]));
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
        let lock = Arc::new(LakeLock::default());
        let mut a = lock.turn().await;
        let flight = a.fly(flown("t", &["1"]));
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
