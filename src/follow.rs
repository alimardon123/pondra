//! One follow reader (step 13-3): a table's rows as they commit, for every door that hands them on. `/watch` (NDJSON),
//! Flight's table stream and MCP's `changes` tool each keep only their own marker (`{"_after":N}`, `{"after":N}`,
//! `position`) and their wire form; what is read, from where to where, and when, is here.

use crate::store::Lake;
use datafusion::arrow::record_batch::RecordBatch;
use futures::Stream;
use std::sync::Arc;

/// What a follow reads of each commit: the rows it added (`query::tail`), or its changes (`change::feed`: an UPDATE's and
/// a DELETE's too, each row with its system columns and what it is).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// The rows of `table` committed after `after`, each step those of the commits since the last, as they land: the lake's
/// high-water mark wakes it. A step is the rows and the position past them (the `after` to go on from). Commits that hold
/// none of the table's rows (another table's) make no step. It never ends by itself: its caller ends it (its sign-in's
/// `rights::follow_until`, its door's drain), but a read that fails is its last step.
pub fn rows(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<(Vec<RecordBatch>, u64)>> + Send + 'static {
    let hwm = lake.hwm.subscribe();
    futures::stream::unfold(Some((lake, hwm, after, table)), move |state| async move {
        let (lake, mut hwm, mut after, table) = state?;
        loop {
            hwm.borrow_and_update();
            let now = lake.visible();
            if now > after {
                match read(&lake, &table, after, now, kind).await {
                    Ok(rows) if empty(&rows) => after = now, // (nothing of this table's: no step)
                    Ok(rows) => return Some((Ok((rows, now)), Some((lake, hwm, now, table)))),
                    Err(e) => return Some((Err(e), None)),
                }
                continue;
            }
            hwm.changed().await.ok()?;
        }
    })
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
