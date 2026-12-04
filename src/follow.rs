//! One follow reader (step 13-3): a table's rows as they commit, for every door that hands them on. `/watch` (NDJSON),
//! Flight's table stream and MCP's `changes` tool each keep only their own marker (`{"_after":N}`, `{"after":N}`,
//! `position`) and their wire form; what is read, from where to where, and when, is here.

use crate::store::Lake;
use datafusion::arrow::record_batch::RecordBatch;
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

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
/// ranges once): each step's rows (`Reads`), and a door's wire form of them (`Watched`), kept by the lake, by the table,
/// the step's ends and what is read. Each follower read and encoded every commit's rows itself: with 1,000 followers of a
/// table, a one-row commit cost the node 30 ms of CPU, 28 µs a follower, where it cost 2 ms with none (12-04, step 13's
/// gate, `tools/follow_bench.py`). A step is kept until the lake's position passes its end, when no follower asks for it
/// again, and one past `KEPT_BYTES` only while it is made; a step that fails is tried again by the next follower, as
/// each tried its own before.
pub struct Shared<V> {
    steps: Mutex<HashMap<(String, u64, u64, Kind), Arc<tokio::sync::OnceCell<V>>>>,
}

impl<V: Clone> Default for Shared<V> {
    fn default() -> Self {
        Shared { steps: Mutex::default() }
    }
}

impl<V: Clone> Shared<V> {
    /// The step of `table` after `from` up to `to`, as `make` makes it: made once for every follower asking at once.
    /// `bytes` is what a made one holds.
    pub async fn once<F: std::future::Future<Output = anyhow::Result<V>>>(&self, lake: &Lake, table: &str, (from, to, kind): (u64, u64, Kind), bytes: impl Fn(&V) -> usize, make: impl FnOnce() -> F) -> anyhow::Result<V> {
        let key = (table.to_string(), from, to, kind);
        let step = {
            let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
            let now = lake.visible();
            steps.retain(|k, _| k.2 >= now); // (steps the lake has passed: no follower asks for them)
            steps.entry(key.clone()).or_default().clone()
        };
        let got = step.get_or_try_init(make).await.cloned();
        if got.as_ref().map_or(true, |v| bytes(v) > KEPT_BYTES) {
            let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
            if steps.get(&key).is_some_and(|s| Arc::ptr_eq(s, &step)) {
                steps.remove(&key);
            }
        }
        got
    }
}

/// A lake's steps' rows, each read once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Reads(Shared<Arc<Vec<RecordBatch>>>);

impl crate::lake_state::LakeState for Reads {
    const NAME: &'static str = "follow_reads";
    const ABOUT: &'static str = "each step its followers are taking, its rows read once for all of them, until the lake passes it";
    fn make() -> Self { Reads::default() }
}

/// A lake's steps as `/watch` writes them (NDJSON), each written once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Watched(pub Shared<bytes::Bytes>);

impl crate::lake_state::LakeState for Watched {
    const NAME: &'static str = "follow_watched";
    const ABOUT: &'static str = "each step /watch's followers are taking, its NDJSON written once for all of them, until the lake passes it";
    fn make() -> Self { Watched::default() }
}

/// `read`, once for every follower asking for the same step at once (`Shared`).
async fn shared_read(lake: &Lake, table: &str, after: u64, upto: u64, kind: Kind) -> anyhow::Result<Vec<RecordBatch>> {
    let size = |rows: &Arc<Vec<RecordBatch>>| rows.iter().map(RecordBatch::get_array_memory_size).sum();
    let rows = lake.state::<Reads>()?.0.once(lake, table, (after, upto, kind), size, || async { read(lake, table, after, upto, kind).await.map(Arc::new) }).await?;
    Ok(rows.as_ref().clone()) // (each batch's columns are shared, not copied)
}

/// The rows of `table` committed after `after`, each step those of the commits since the last, as they land: the lake's
/// high-water mark wakes it. Commits that hold none of the table's rows (another table's) make no step. It never ends by
/// itself: its caller ends it (its sign-in's `rights::follow_until`, its door's drain), but a read that fails is its last
/// step. Followers at one position share each step's read (`Shared`).
pub fn steps(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<Step>> + Send + 'static {
    let hwm = lake.hwm.subscribe();
    futures::stream::unfold(Some((lake, hwm, after, table)), move |state| async move {
        let (lake, mut hwm, mut after, table) = state?;
        loop {
            hwm.borrow_and_update();
            let now = lake.visible();
            if now > after {
                match shared_read(&lake, &table, after, now, kind).await {
                    Ok(rows) if empty(&rows) => after = now, // (nothing of this table's: no step)
                    Ok(rows) => return Some((Ok(Step { rows, from: after, to: now }), Some((lake, hwm, now, table)))),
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
