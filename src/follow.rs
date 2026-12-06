//! One follow reader (step 13-3): a table's rows as they commit, for every door that hands them on. `/watch` (NDJSON),
//! Flight's table stream and MCP's `changes` tool each keep only their own marker (`{"_after":N}`, `{"after":N}`,
//! `position`) and their wire form; what is read, from where to where, and when, is here.

use crate::store::Lake;
use datafusion::arrow::record_batch::RecordBatch;
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

/// What a follow reads of each commit: the rows it added (`query::tail`), or its changes (`change::feed`: an UPDATE's and
/// a DELETE's too, each row with its system columns and what it is).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Rows,
    Changes,
}

/// The rows of `table` committed after `after`, up to and with `upto`, as `kind` reads them.
pub async fn read(lake: &Lake, table: &str, after: u64, upto: u64, kind: Kind) -> anyhow::Result<Vec<RecordBatch>> {
    match kind {
        Kind::Rows => crate::query::tail(lake, table, after, Some(upto), false).await,
        Kind::Changes => crate::change::feed(lake, table, after, Some(upto)).await,
    }
}

fn empty(rows: &[RecordBatch]) -> bool {
    rows.iter().all(|b| b.num_rows() == 0)
}

/// A step a follow takes: the rows of the commits after `from`, up to and with `to` (the `after` to go on from).
pub struct Step {
    pub rows: Vec<RecordBatch>,
    pub from: u64,
    pub to: u64,
}

/// A step kept for the followers still to ask for it is at most this big: a bigger one is read again by each follower
/// that comes after the others have theirs, so a bulk commit isn't held in memory until the lake's next.
const KEPT_BYTES: usize = 4 << 20;

/// What followers at one position ask for at once, made once (single-flight, as `cache`'s `in_flight` fetches a file's
/// ranges once): each step's rows (`Reads`), and a door's wire form of them (`Watched`), by the table, the step's ends
/// and what is read. Each follower read and encoded every commit's rows itself: with 1,000 followers of a table, a
/// one-row commit cost the node 30 ms of CPU, 28 µs a follower, where it cost 2 ms with none (12-04, step 13's gate,
/// `tools/follow_bench.py`).
///
/// A made step lives as long as a follower that took it holds it (`Held`): until that follower takes its next step or
/// leaves. So one that comes later to the same position finds it, and once the last that took it has moved on, it goes,
/// on an idle lake too (12-05 audit M11: kept until the lake moved, steps stayed after every follower had left). One past
/// `KEPT_BYTES` is shared only while it is made. A step that fails is tried again by the next follower, as each tried
/// its own before. What the kept steps hold is charged to the lake's line (`ledger::Charged`), as its caches are.
pub struct Shared<V> {
    steps: Mutex<HashMap<(String, u64, u64, Kind), Weak<Made<V>>>>,
}

/// A step as it is made, and once made, its value and the bytes it holds.
type Made<V> = tokio::sync::OnceCell<(V, usize)>;

/// A step a follower took, kept for the followers that come after it to the same position for as long as this is held:
/// a follower holds the last it took until it takes the next, or leaves.
#[derive(Default)]
pub struct Held(Option<Arc<dyn std::any::Any + Send + Sync>>);

impl<V> Default for Shared<V> {
    fn default() -> Self {
        Shared { steps: Mutex::default() }
    }
}

impl<V: Clone + Send + Sync + 'static> Shared<V> {
    /// The step of `table` after `from` up to `to`, as `make` makes it: made once for every follower asking for it while
    /// one holds it. `bytes` is what a made one holds.
    pub async fn once<F: std::future::Future<Output = anyhow::Result<V>>>(&self, lake: &Lake, table: &str, (from, to, kind): (u64, u64, Kind), bytes: impl FnOnce(&V) -> usize, make: impl FnOnce() -> F) -> anyhow::Result<(V, Held)> {
        let key = (table.to_string(), from, to, kind);
        let step = {
            let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
            let now = lake.visible();
            steps.retain(|k, s| k.2 >= now && s.strong_count() > 0); // (steps the lake passed, or no follower holds)
            match steps.get(&key).and_then(Weak::upgrade) {
                Some(step) => step,
                None => {
                    let step = Arc::new(Made::new());
                    steps.insert(key.clone(), Arc::downgrade(&step));
                    step
                }
            }
        };
        let got = step.get_or_try_init(move || async move { make().await.map(|v| { let n = bytes(&v); (v, n) }) }).await.cloned();
        match got {
            Ok((v, n)) if n <= KEPT_BYTES => Ok((v, Held(Some(step)))),
            got => {
                let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
                if steps.get(&key).is_some_and(|s| std::ptr::eq(s.as_ptr(), Arc::as_ptr(&step))) {
                    steps.remove(&key);
                }
                got.map(|(v, _)| (v, Held::default()))
            }
        }
    }

    /// The bytes the steps followers hold now keep.
    pub(crate) fn held(&self) -> usize {
        let steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
        steps.values().filter_map(|s| s.upgrade()?.get().map(|(_, n)| *n)).sum()
    }
}

/// A lake's steps' rows, each read once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Reads(Shared<Arc<Vec<RecordBatch>>>);

impl crate::lake_state::LakeState for Reads {
    const NAME: &'static str = "follow_reads";
    const ABOUT: &'static str = "each step its followers are taking, its rows read once for all of them, while a follower holds it";
    fn make() -> Self { Reads::default() }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Reads {
    fn held(&self) -> usize { self.0.held() }
}

/// A lake's steps as `/watch` writes them (NDJSON), each written once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Watched(pub Shared<bytes::Bytes>);

impl crate::lake_state::LakeState for Watched {
    const NAME: &'static str = "follow_watched";
    const ABOUT: &'static str = "each step /watch's followers are taking, its NDJSON written once for all of them, while a follower holds it";
    fn make() -> Self { Watched::default() }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Watched {
    fn held(&self) -> usize { self.0.held() }
}

/// `read`, once for every follower asking for the same step while one holds it (`Shared`).
async fn shared_read(lake: &Lake, table: &str, after: u64, upto: u64, kind: Kind) -> anyhow::Result<(Vec<RecordBatch>, Held)> {
    let size = |rows: &Arc<Vec<RecordBatch>>| rows.iter().map(RecordBatch::get_array_memory_size).sum();
    let (rows, held) = lake.state::<Reads>()?.0.once(lake, table, (after, upto, kind), size, || async { read(lake, table, after, upto, kind).await.map(Arc::new) }).await?;
    Ok((rows.as_ref().clone(), held)) // (each batch's columns are shared, not copied)
}

/// The rows of `table` committed after `after`, each step those of the commits since the last, as they land: the lake's
/// high-water mark wakes it. Commits that hold none of the table's rows (another table's) make no step. It never ends by
/// itself: its caller ends it (its sign-in's `rights::follow_until`, its door's drain), but a read that fails is its last
/// step. Followers at one position share each step's read (`Shared`), each holding the last it took until its next.
pub fn steps(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<Step>> + Send + 'static {
    let hwm = lake.hwm.subscribe();
    futures::stream::unfold(Some((lake, hwm, after, table, Held::default())), move |state| async move {
        // (`_took`: the step this follower took last, held for the followers still to take it until it takes its next)
        let (lake, mut hwm, mut after, table, _took) = state?;
        loop {
            hwm.borrow_and_update();
            let now = lake.visible();
            if now > after {
                match shared_read(&lake, &table, after, now, kind).await {
                    Ok((rows, _)) if empty(&rows) => after = now, // (nothing of this table's: no step)
                    Ok((rows, took)) => return Some((Ok(Step { rows, from: after, to: now }), Some((lake, hwm, now, table, took)))),
                    Err(e) => return Some((Err(e), None)),
                }
                continue;
            }
            hwm.changed().await.ok()?;
        }
    })
}

/// `steps`, each the rows and the position past them.
pub fn rows(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<(Vec<RecordBatch>, u64)>> + Send + 'static {
    steps(lake, table, after, kind).map(|step| step.map(|s| (s.rows, s.to)))
}

/// The rows of `table` committed after `after` that are there now, read in steps of doubling commits until about `about`
/// rows are in hand (all of a step's are kept), and the position past them: a call that answers once and is asked again
/// from its position (MCP's `changes`).
pub async fn some(lake: &Lake, table: &str, after: Option<u64>, kind: Kind, about: usize) -> anyhow::Result<(Vec<RecordBatch>, u64)> {
    let now = lake.visible();
    let (mut at, mut step, mut got) = (after.unwrap_or(now).min(now), 16, vec![]);
    while at < now && got.iter().map(RecordBatch::num_rows).sum::<usize>() < about {
        let upto = now.min(at + step);
        got.extend(read(lake, table, at, upto, kind).await?);
        (at, step) = (upto, step * 2);
    }
    Ok((got, at))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// A step is made once for the followers that ask for it while one holds it, one that comes later too; once the
    /// last that took it lets go, it goes, though the lake didn't move (12-05 audit M11), and what is held is charged.
    /// One past `KEPT_BYTES` isn't kept.
    #[tokio::test]
    async fn a_step_is_kept_while_a_follower_holds_it_and_goes_with_the_last() {
        let lake = Lake::open(&format!("memory://follow-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let (now, shared, made) = (lake.visible(), Shared::<Vec<u8>>::default(), AtomicUsize::new(0));
        let ask = |n: usize, kind: Kind| {
            let made = &made;
            shared.once(&lake, "t", (0, now, kind), Vec::<u8>::len, move || async move {
                made.fetch_add(1, Relaxed);
                Ok::<_, anyhow::Error>(vec![0u8; n])
            })
        };
        let (a, b) = futures::join!(ask(10, Kind::Rows), ask(10, Kind::Rows));
        let ((_, a), (_, b)) = (a.unwrap(), b.unwrap());
        assert_eq!(made.load(Relaxed), 1, "two at once: made once");
        drop(a);
        let (_, c) = ask(10, Kind::Rows).await.unwrap();
        assert_eq!(made.load(Relaxed), 1, "one that comes later while another holds it finds it");
        assert_eq!(shared.held(), 10, "what the held step keeps is charged");
        drop((b, c));
        assert_eq!(shared.held(), 0, "the last let go: nothing is kept");
        let (_, d) = ask(10, Kind::Rows).await.unwrap();
        assert_eq!(made.load(Relaxed), 2, "asked again after: made again");
        drop(d);
        let (_, big) = ask(KEPT_BYTES + 1, Kind::Changes).await.unwrap();
        assert!(big.0.is_none() && shared.held() == 0, "a step past KEPT_BYTES isn't held");
        let _ = ask(1, Kind::Rows).await.unwrap(); // (each call drops the steps no one holds)
        assert_eq!(shared.steps.lock().unwrap().len(), 1, "only the step just taken is listed");
    }
}
