//! An INSERT's rows held back while they are few (ADR-156): one whose query ends with a handful goes into the log, as
//! `VALUES` does, and only a longer one is written as files. A file apiece would pile up, and each commit after it would
//! write the table's entry with them all once more.
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use std::task::Poll;

/// The most rows, and the most bytes of them, that are few: over all the streams of a query together.
const ROWS: usize = 8_192;
const BYTES: usize = 1 << 20;

/// What a query's streams came to.
pub(crate) enum Came {
    /// All of them ended first: their rows, stream by stream.
    Few(Vec<RecordBatch>),
    /// Past the most, or one failed: each hands on what was read of it, then the rest as it comes.
    Many(Vec<SendableRecordBatchStream>),
}

/// Reads `streams` side by side, as whoever writes them does, until they all ended or are known to be many together.
pub(crate) async fn came(streams: Vec<SendableRecordBatchStream>) -> Came {
    let mut read: Vec<_> = streams.into_iter().map(|rows| (vec![], rows.fuse())).collect();
    let (mut rows, mut bytes) = (0, 0);
    let few = std::future::poll_fn(|cx| {
        let mut ended = true;
        for (batches, stream) in &mut read {
            loop {
                match stream.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(b))) => {
                        rows += b.num_rows();
                        bytes += if rows > ROWS { 0 } else { crate::answer::size(&b) }; // (the rows', not the page of a string view they came in)
                        batches.push(Ok(b));
                        if rows > ROWS || bytes > BYTES {
                            return Poll::Ready(false);
                        }
                    }
                    Poll::Ready(Some(e)) => {
                        batches.push(e);
                        return Poll::Ready(false); // (its writer meets it, and says it)
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        ended = false;
                        break;
                    }
                }
            }
        }
        if ended { Poll::Ready(true) } else { Poll::Pending }
    }).await;
    match few {
        true => Came::Few(read.into_iter().flat_map(|(batches, _)| batches).filter_map(Result::ok).collect()), // (none failed)
        false => Came::Many(read.into_iter().map(|(batches, rest)| {
            let schema = rest.get_ref().schema();
            Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(batches).chain(rest))) as SendableRecordBatchStream
        }).collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, Int64Array, StringViewArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::error::{DataFusionError, Result};
    use std::sync::Arc;

    fn batch(from: i64, n: i64) -> RecordBatch { RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(from..from + n)) as _)]).unwrap() }

    fn stream(batches: Vec<Result<RecordBatch>>) -> SendableRecordBatchStream { Box::pin(RecordBatchStreamAdapter::new(batch(0, 0).schema(), futures::stream::iter(batches))) }

    fn values(batches: &[RecordBatch]) -> Vec<i64> { batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect() }

    #[tokio::test]
    async fn few_rows_are_held_and_many_go_on_in_their_order() {
        let few = async |streams| match came(streams).await {
            Came::Few(rows) => Some(values(&rows)),
            Came::Many(_) => None,
        };
        assert_eq!(few(vec![stream(vec![Ok(batch(0, 2)), Ok(batch(2, 1))]), stream(vec![]), stream(vec![Ok(batch(10, 2))])]).await.unwrap(), [0, 1, 2, 10, 11]);
        for none in [vec![], vec![stream(vec![]), stream(vec![Ok(batch(0, 0))])]] {
            assert_eq!(few(none).await.unwrap(), [0; 0], "no rows are few");
        }
        let most = ROWS as i64;
        assert!(few(vec![stream(vec![Ok(batch(0, most - 1))]), stream(vec![Ok(batch(0, 1))])]).await.is_some());
        // (one more than the most, over two streams: each hands on what was read of it, and its rest)
        let Came::Many(on) = came(vec![stream(vec![Ok(batch(0, 1)), Ok(batch(1, most - 1)), Ok(batch(most, 5))]), stream(vec![Ok(batch(0, 1))])]).await else { panic!("many") };
        let on: Vec<Vec<i64>> = futures::future::join_all(on.into_iter().map(|s| async { values(&s.map(Result::unwrap).collect::<Vec<_>>().await) })).await;
        assert_eq!(on, [(0..most + 5).collect::<Vec<_>>(), vec![0]]);
    }

    #[tokio::test]
    async fn a_failed_stream_goes_to_its_writer() {
        let Came::Many(on) = came(vec![stream(vec![Ok(batch(0, 2))]), stream(vec![Ok(batch(5, 1)), Err(DataFusionError::Execution("no".into()))])]).await else { panic!("a failure") };
        let on: Vec<Vec<Result<RecordBatch>>> = futures::future::join_all(on.into_iter().map(|s| s.collect())).await;
        assert!(on[0].len() == 1 && on[1][0].is_ok() && on[1][1].is_err());
    }

    /// Rows are counted by their own bytes: a few cut from a big page of strings are few, and a few long ones are not.
    #[tokio::test]
    async fn wide_rows_are_many_sooner() {
        let text = |n: usize, long: usize| RecordBatch::try_from_iter([("s", Arc::new(StringViewArray::from_iter_values((0..n).map(|_| "x".repeat(long)))) as _)]).unwrap();
        for (b, few) in [(text(100_000, 40).slice(500, 10), true), (text(40, 40_000), false)] {
            let rows: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(b.schema(), futures::stream::iter([Ok(b)])));
            assert_eq!(matches!(came(vec![rows]).await, Came::Few(_)), few);
        }
    }

    /// A stream that finds nothing for long holds up no other: they are many once one of them gave enough.
    #[tokio::test]
    async fn one_that_waits_holds_up_no_other() {
        let never: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(batch(0, 0).schema(), futures::stream::pending()));
        let Came::Many(on) = came(vec![never, stream(vec![Ok(batch(0, 5)), Ok(batch(5, ROWS as i64))])]).await else { panic!("many") };
        assert_eq!(on.len(), 2);
    }

    /// A statement stopped while its first rows are read lets go of them, and its parts' tasks end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stopped_one_lets_its_parts_go() {
        let held = Arc::new(());
        let part = |held: Arc<()>| {
            let rows = futures::stream::iter([Ok(batch(0, 3))]).chain(futures::stream::pending()).inspect(move |_| drop(held.clone()));
            datafusion::physical_plan::common::spawn_buffered(Box::pin(RecordBatchStreamAdapter::new(batch(0, 0).schema(), rows)), 1)
        };
        let parts = vec![part(held.clone()), part(held.clone())];
        assert_eq!(Arc::strong_count(&held), 3);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), came(parts)).await.is_err(), "they go on for ever");
        for _ in 0..500 {
            if Arc::strong_count(&held) == 1 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("a part goes on: {} hold its rows", Arc::strong_count(&held) - 1);
    }
}
