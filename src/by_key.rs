//! A keyed table's rows, one pass in the order of key and place: each row either stays (it is the table's row for its key) or
//! is let go (it goes to the table's history). The rows come in batches, as the table's files are merged by key
//! (`tier::in_key_order`) or as its log is sorted, and each batch is parted as it comes, so no table's rows are held three
//! times over (ADR-112 did this for append tables). The check of the order is here too: a rows stream that is not in order
//! is refused (`OutOfOrder`), and the caller sorts it another way.

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, UInt64Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take, LexicographicalComparator, SortColumn, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use futures::{Stream, StreamExt};
use std::cmp::Ordering;
use std::sync::Arc;

/// The column a row stays by: true where the row is live (`query::live`), NULL counted as not.
pub(crate) const STAYS: &str = "__stays";

/// What a keyed table's rows are parted by: its key, its columns (in their order, which the rows that stay keep), whether a
/// commit's last row of a key stands for the commit (the log's rows: `collapse`), and whether the versions let go are kept as
/// the table's history (`past`).
pub(crate) struct Parting {
    pub key: Vec<String>,
    pub columns: Vec<String>,
    pub collapse: bool,
    pub past: bool,
}

/// The rows are not in the order of their key and place: a key comes again after a greater one, or a key's rows fall back in
/// their place. Its rows are no table's, and the caller sorts them another way.
#[derive(Debug)]
pub(crate) struct OutOfOrder;

impl std::fmt::Display for OutOfOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("out of order: a key comes again after a greater one, or its rows fall back in their place")
    }
}

impl std::error::Error for OutOfOrder {}

/// `rows`, in the order of `by.key` then `_ord`, parted into those the table keeps and those it lets go (None without `past`).
/// A row is decided once the row after it is known, so the last one waits for the next batch; the order is checked on every
/// pair of rows that meet (`OutOfOrder`).
pub(crate) fn parted(rows: SendableRecordBatchStream, by: Parting) -> impl Stream<Item = Result<(RecordBatch, Option<RecordBatch>)>> + Send {
    futures::stream::try_unfold(Parts { rows, by, held: None, done: false }, next_parted)
}

/// `parted`'s state: its rows, what it is parted by, the last row read (not yet decided), and whether the rows have ended.
struct Parts {
    rows: SendableRecordBatchStream,
    by: Parting,
    held: Option<RecordBatch>,
    done: bool,
}

/// The next batch of rows that decides some rows, with the rows as `parted` has them.
async fn next_parted(mut st: Parts) -> Result<Option<((RecordBatch, Option<RecordBatch>), Parts)>> {
    while !st.done {
        let Some(batch) = next_batch(&mut st.rows).await? else {
            st.done = true;
            // (the last row has no row after it: decided alone)
            let Some(last) = st.held.take() else { break };
            let parted = decide(&last, &st.by, true)?;
            return Ok(Some((parted, st)));
        };
        let cur = match st.held.take() {
            Some(held) => concat_batches(&batch.schema(), [&held, &batch])?,
            None => batch,
        };
        let n = cur.num_rows();
        st.held = Some(crate::answer::compact(cur.slice(n - 1, 1))); // (its own text alone: a slice's views name every buffer read so far)
        if n > 1 {
            let parted = decide(&cur, &st.by, false)?;
            return Ok(Some((parted, st)));
        }
    }
    Ok(None)
}

/// The next batch with rows in it, or None when the rows have ended.
async fn next_batch(rows: &mut SendableRecordBatchStream) -> Result<Option<RecordBatch>> {
    while let Some(b) = rows.next().await.transpose()? {
        if b.num_rows() > 0 {
            return Ok(Some(b));
        }
    }
    Ok(None)
}

/// The decided rows of `cur` (all of it at the end, else all but its last row, whose next row is not in `cur` yet), as those
/// that stay and, where `by.past`, those let go.
fn decide(cur: &RecordBatch, by: &Parting, at_end: bool) -> Result<(RecordBatch, Option<RecordBatch>)> {
    let n = cur.num_rows();
    let m = if at_end { n } else { n.saturating_sub(1) };
    let again = same_key_next(cur, &by.key, m)?;
    let live = flags(cur, STAYS, m)?;
    let stay: Vec<bool> = (0..m).map(|i| live[i] && !again[i]).collect();
    let rows = project(cur, &by.columns)?.slice(0, m);
    let stays = crate::answer::compact(filter_record_batch(&rows, &BooleanArray::from(stay.clone()))?);
    let goes = match by.past {
        true => let_go(cur, by, &again, &stay)?,
        false => None,
    };
    Ok((stays, goes))
}

/// The rows `0..m` of `cur` that are let go, each with its `_ord` and the time and commit its next version came in (`_dead_at`,
/// `_dead_in`, or its own where it is the newest): every row that does not stay, but for one that stands for its commit (the
/// log's last row of a key in a commit: `collapse`). Named and typed as `tier::history_schema`.
fn let_go(cur: &RecordBatch, by: &Parting, again: &[bool], stay: &[bool]) -> Result<Option<RecordBatch>> {
    let m = again.len();
    let same_commit = same_version_next(cur, m)?;
    let go: Vec<bool> = (0..m).map(|i| !stay[i] && !(by.collapse && again[i] && same_commit[i])).collect();
    // (where a row's next version is, its own else: `take` picks each row's time and commit from there)
    let at = UInt64Array::from_iter_values((0..m).map(|i| (i + usize::from(again[i])) as u64));
    let base = project(cur, &by.columns)?.slice(0, m);
    let ord = column(cur, "_ord")?.slice(0, m);
    let dead_at = take(column(cur, crate::text::UPDATED)?, &at, None)?;
    let dead_in = take(column(cur, crate::text::VERSION)?, &at, None)?;
    let (mut fields, mut cols) = (base.schema().fields().to_vec(), base.columns().to_vec());
    for (name, c) in [("_ord", ord), ("_dead_at", dead_at), ("_dead_in", dead_in)] {
        fields.push(Arc::new(Field::new(name, c.data_type().clone(), true)));
        cols.push(c);
    }
    let goes = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
    let goes = crate::answer::compact(filter_record_batch(&goes, &BooleanArray::from(go))?);
    Ok((goes.num_rows() > 0).then_some(goes))
}

/// For each of the rows `0..m` of `cur`, whether the row after it has its key (`key`), and is not out of order: the same key with
/// a place not before it, or a greater key (an error). The last row of `cur` has none.
fn same_key_next(cur: &RecordBatch, key: &[String], m: usize) -> Result<Vec<bool>> {
    let n = cur.num_rows();
    let order = LexicographicalComparator::try_new(&sort_columns(cur, key)?)?;
    let ord = column(cur, "_ord")?.as_any().downcast_ref::<UInt64Array>().context("_ord is a UInt64")?;
    (0..m)
        .map(|i| -> Result<bool> {
            if i + 1 >= n {
                return Ok(false);
            }
            match order.compare(i, i + 1) {
                Ordering::Less => Ok(false),
                Ordering::Equal if ord.value(i) <= ord.value(i + 1) => Ok(true),
                _ => Err(OutOfOrder.into()),
            }
        })
        .collect()
}

/// For each of the rows `0..m` of `cur`, whether the row after it is of the same commit (`_version`).
fn same_version_next(cur: &RecordBatch, m: usize) -> Result<Vec<bool>> {
    let n = cur.num_rows();
    let version = LexicographicalComparator::try_new(&[SortColumn { values: column(cur, crate::text::VERSION)?.clone(), options: None }])?;
    Ok((0..m).map(|i| i + 1 < n && version.compare(i, i + 1) == Ordering::Equal).collect())
}

/// The sort columns of `key` in `cur`, each as the order of its SQL values (`sql_order::order_key`), nulls last as an ORDER BY has them.
fn sort_columns(cur: &RecordBatch, key: &[String]) -> Result<Vec<SortColumn>> {
    let mut out = vec![];
    for k in key {
        let i = cur.schema().index_of(k)?;
        let values = crate::sql_order::order_key(cur.schema().field(i), cur.column(i))?;
        out.push(SortColumn { values, options: Some(SortOptions { descending: false, nulls_first: false }) });
    }
    Ok(out)
}

/// The rows `0..m` of `cur` as a boolean column, NULL counted as false.
fn flags(cur: &RecordBatch, name: &str, m: usize) -> Result<Vec<bool>> {
    let b = column(cur, name)?.as_any().downcast_ref::<BooleanArray>().with_context(|| format!("{name} is a boolean"))?;
    Ok((0..m).map(|i| b.is_valid(i) && b.value(i)).collect())
}

/// `cur`'s named columns, in that order.
fn project(cur: &RecordBatch, names: &[String]) -> Result<RecordBatch> {
    let mut at = vec![];
    for name in names {
        at.push(cur.schema().index_of(name)?);
    }
    Ok(cur.project(&at)?)
}

/// `cur`'s column of that name.
fn column<'a>(cur: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    cur.column_by_name(name).with_context(|| format!("rows carry {name}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::TableMeta;
    use datafusion::arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::TryStreamExt;

    /// The versions of a keyed table as SQL says them (the oracle of `parted`): each row with its `__next` (when its key's next
    /// version came, none for the newest), `_dead_at`, `_dead_in`, and `__stays`. `collapse`: a commit's last row of a key stands
    /// for it, the others are left out.
    fn versions_sql(meta: &TableMeta, raw_table: &str, collapse: bool, stays: &str) -> String {
        let q = |c: &str| crate::text::quoted(c);
        let key = meta.key.iter().map(|k| q(k)).collect::<Vec<_>>().join(", ");
        let (u, v) = (q(crate::text::UPDATED), q(crate::text::VERSION));
        let w = format!("OVER (PARTITION BY {key} ORDER BY \"_ord\")");
        let last = if collapse { format!(" WHERE __next_in IS NULL OR __next_in <> {v}") } else { String::new() };
        format!("SELECT *, coalesce(__next, {u}) AS \"_dead_at\", coalesce(__next_in, {v}) AS \"_dead_in\" FROM (SELECT *, lead({u}) {w} AS __next, lead({v}) {w} AS __next_in, {stays} AS __stays FROM {}) AS w{last} ORDER BY {key}, \"_ord\"", q(raw_table))
    }

    /// A commit that holds a key twice stands by its last row in the table's versions (`versions_sql`): the earlier one is no
    /// version, and the one before it ended in that commit. A place past half of a commit's rows is still that commit's.
    #[tokio::test]
    async fn a_commits_last_row_of_a_key_is_its_version() -> anyhow::Result<()> {
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into()), ("_version".into(), "Int64".into()), ("_updated_at".into(), "Int64".into())]);
        meta.key = vec!["id".into()];
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        // (each row: its key, value, commit and its place there; a commit's time is ten times its number)
        let rows = [(1, "a", 1, 0), (2, "x", 1, 1), (1, "b", 2, 0), (1, "c", 2, 1), (1, "d", 2, 9_000_000), (1, "e", 3, 9_000_001), (2, "y", 4, 0), (2, "z", 4, 1)];
        let rows: Vec<String> = rows.iter().map(|(id, v, n, at)| format!("({id}, '{v}', {n}, {n}0, {})", crate::log::ord(*n, *at))).collect();
        ctx.sql(&format!("CREATE TABLE raw AS SELECT id, v, \"_version\", \"_updated_at\", arrow_cast(o, 'UInt64') AS \"_ord\" FROM (VALUES {}) AS t(id, v, \"_version\", \"_updated_at\", o)", rows.join(", "))).await?.collect().await?;
        for (collapse, want) in [(true, "a 1 20 2, d 2 30 3, e 3 30 3, x 1 40 4, z 4 40 4"), (false, "a 1 20 2, b 2 20 2, c 2 20 2, d 2 30 3, e 3 30 3, x 1 40 4, y 4 40 4, z 4 40 4")] {
            let all = ctx.sql(&versions_sql(&meta, "raw", collapse, "true")).await?.select_columns(&["v", "_version", "_dead_at", "_dead_in"])?.collect().await?;
            let mut got = vec![];
            for b in &all {
                let of: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c, &Default::default())).collect::<Result<_, _>>()?;
                got.extend((0..b.num_rows()).map(|i| of.iter().map(|f| f.value(i).to_string()).collect::<Vec<_>>().join(" ")));
            }
            assert_eq!(got.join(", "), want, "collapse {collapse}");
        }
        Ok(())
    }

    /// A tiny deterministic generator, so a failing case can be run again as it was.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    /// One row of the test's table: a key of each kind (BIGINT, VARCHAR with NULLs, INT, DOUBLE with 0.0, -0.0 and NaN), its
    /// value, a delete marker, and the commit and place its log row came in.
    struct Row {
        id: i64,
        s: Option<&'static str>,
        n: i32,
        d: f64,
        deleted: bool,
        commit: u64,
        place: u64,
    }

    /// The test's rows: `count` of them, twelve to a commit, in a random order (a log's rows come in order, the batch read from
    /// a table does not).
    fn random_rows(count: usize, rng: &mut Rng) -> Vec<Row> {
        let strings = [None, Some("a"), Some("10"), Some("9")];
        let doubles = [0.0, -0.0, f64::NAN, 2.5];
        let mut rows: Vec<Row> = (0..count)
            .map(|i| Row {
                id: rng.below(6) as i64,
                s: strings[rng.below(4) as usize],
                n: 1 + rng.below(2) as i32,
                d: doubles[rng.below(4) as usize],
                deleted: rng.below(5) == 0,
                commit: 1 + (i / 12) as u64,
                place: (i % 12) as u64,
            })
            .collect();
        for i in (1..rows.len()).rev() {
            rows.swap(i, rng.below(i as u64 + 1) as usize);
        }
        rows
    }

    /// The table `raw` as a batch: its columns, `_version` the commit and `_ord` the log's place of each row.
    fn raw_batch(rows: &[Row]) -> Result<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
            Field::new("n", DataType::Int32, false),
            Field::new("d", DataType::Float64, false),
            Field::new("v", DataType::Utf8, false),
            Field::new("_deleted", DataType::Boolean, true),
            Field::new("_version", DataType::Int64, false),
            Field::new("_updated_at", DataType::Int64, false),
            Field::new("_ord", DataType::UInt64, false),
        ]));
        let cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from(rows.iter().map(|r| r.s).collect::<Vec<_>>())),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.n))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.d))),
            Arc::new(StringArray::from_iter_values(rows.iter().enumerate().map(|(i, _)| format!("v{i}")))),
            Arc::new(BooleanArray::from(rows.iter().map(|r| r.deleted).collect::<Vec<_>>())),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.commit as i64))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.commit as i64 * 100 + r.place as i64))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| crate::log::ord(r.commit, r.place)))),
        ];
        Ok(RecordBatch::try_new(schema, cols)?)
    }

    /// `batches` as a stream of them.
    fn stream_of(schema: datafusion::arrow::datatypes::SchemaRef, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(batches.into_iter().map(Ok::<_, datafusion::error::DataFusionError>))))
    }

    /// `all` cut into batches of `size` rows.
    fn cut(all: &RecordBatch, size: usize) -> Vec<RecordBatch> {
        (0..all.num_rows()).step_by(size).map(|at| all.slice(at, size.min(all.num_rows() - at))).collect()
    }

    /// Each row of `b`, as the values of the named columns it has.
    fn rows_of(b: &RecordBatch, names: &[&str]) -> Result<Vec<String>> {
        let mut formats = vec![];
        for name in names {
            let column = b.column_by_name(name).with_context(|| format!("no {name}"))?;
            formats.push(ArrayFormatter::try_new(&**column, &FormatOptions::default())?);
        }
        Ok((0..b.num_rows()).map(|i| formats.iter().map(|f| f.value(i).to_string()).collect::<Vec<_>>().join(" ")).collect())
    }

    const NAMES: [&str; 8] = ["id", "s", "n", "d", "v", "_deleted", "_version", "_updated_at"];

    /// `parted`, cut at every size, agrees with the versions SQL says: the rows that stay are its newest live rows, and the ones let
    /// go carry the time and commit their next version came in.
    #[tokio::test]
    async fn versions_part_as_versions_sql_says() -> Result<()> {
        let mut rng = Rng(7);
        let rows = random_rows(150, &mut rng);
        let raw = raw_batch(&rows)?;
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        ctx.register_batch("raw", raw)?;
        let names: Vec<String> = NAMES.iter().map(|n| n.to_string()).collect();
        let goes_names: Vec<&str> = NAMES.iter().copied().chain(["_ord", "_dead_at", "_dead_in"]).collect();
        for key in [vec!["id".to_string()], vec!["s".to_string(), "n".to_string(), "d".to_string()]] {
            let mut meta = TableMeta::with_columns(vec![
                ("id".into(), "Int64".into()),
                ("s".into(), "Utf8".into()),
                ("n".into(), "Int32".into()),
                ("d".into(), "Float64".into()),
                ("v".into(), "Utf8".into()),
                ("_deleted".into(), "Boolean".into()),
                ("_version".into(), "Int64".into()),
                ("_updated_at".into(), "Int64".into()),
            ]);
            meta.key = key.clone();
            let order = key.iter().map(|k| format!("\"{k}\"")).chain(["\"_ord\"".to_string()]).collect::<Vec<_>>().join(", ");
            let sorted = ctx.sql(&format!("SELECT *, (\"_deleted\" IS NOT TRUE) AS __stays FROM raw ORDER BY {order}")).await?.collect().await?;
            let all = concat_batches(&sorted[0].schema(), &sorted)?;
            for (collapse, past) in [(false, false), (true, false), (false, true), (true, true)] {
                let want = ctx.sql(&versions_sql(&meta, "raw", collapse, "(\"_deleted\" IS NOT TRUE)")).await?.collect().await?;
                let (mut want_stays, mut want_goes) = (vec![], vec![]);
                for b in &want {
                    let (next, live) = (b.column_by_name("__next").context("__next")?, b.column_by_name("__stays").context("__stays")?);
                    let live = live.as_any().downcast_ref::<BooleanArray>().context("__stays is a boolean")?;
                    let stay: Vec<bool> = (0..b.num_rows()).map(|i| next.is_null(i) && live.value(i)).collect();
                    let go: Vec<bool> = stay.iter().map(|s| !s).collect();
                    want_stays.extend(rows_of(&filter_record_batch(b, &BooleanArray::from(stay))?, &NAMES)?);
                    want_goes.extend(rows_of(&filter_record_batch(b, &BooleanArray::from(go))?, &goes_names)?);
                }
                for size in [1, 2, 3, 7, 1000] {
                    let by = Parting { key: key.clone(), columns: names.clone(), collapse, past };
                    let pairs: Vec<(RecordBatch, Option<RecordBatch>)> = parted(stream_of(all.schema(), cut(&all, size)), by).try_collect().await?;
                    let (mut got_stays, mut got_goes) = (vec![], vec![]);
                    for (stays, goes) in &pairs {
                        got_stays.extend(rows_of(stays, &NAMES)?);
                        if let Some(goes) = goes {
                            got_goes.extend(rows_of(goes, &goes_names)?);
                        }
                    }
                    let case = format!("key {key:?}, collapse {collapse}, past {past}, batches of {size}");
                    assert_eq!(got_stays, want_stays, "what stays: {case}");
                    match past {
                        true => assert_eq!(got_goes, want_goes, "what goes: {case}"),
                        false => assert!(got_goes.is_empty(), "nothing goes without past: {case}"),
                    }
                }
            }
        }
        Ok(())
    }

    /// A batch of rows with the key `id`, each row's `_ord` and `__stays`, for `out_of_order_is_told`.
    fn key_rows(rows: &[(i64, u64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("_ord", DataType::UInt64, false), Field::new(STAYS, DataType::Boolean, false)]));
        let (ids, ords): (Vec<i64>, Vec<u64>) = rows.iter().copied().unzip();
        let stays = vec![true; rows.len()];
        let cols: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids)), Arc::new(UInt64Array::from(ords)), Arc::new(BooleanArray::from(stays))];
        RecordBatch::try_new(schema, cols).expect("the test's rows")
    }

    /// The row held for the next batch has its own text and no other row's: a slice of a view array names every buffer of the batch it is
    /// cut from, and putting it before the next batch passed them on, so a table's whole text stayed in memory (the 12-24 audit's M5).
    #[tokio::test]
    async fn the_row_held_has_no_other_rows_text() -> Result<()> {
        let batch = |first: i64| -> Result<RecordBatch> {
            let keys = key_rows(&(first..first + 100).map(|k| (k, k as u64)).collect::<Vec<_>>());
            let text: ArrayRef = Arc::new(datafusion::arrow::array::StringViewArray::from_iter_values((first..first + 100).map(|k| format!("{k:0>1000}"))));
            let fields: Vec<_> = keys.schema().fields().iter().cloned().chain([Arc::new(Field::new("v", DataType::Utf8View, false))]).collect();
            Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), keys.columns().iter().cloned().chain([text]).collect())?)
        };
        let batches = (0..20).map(|i| batch(i * 100)).collect::<Result<Vec<_>>>()?;
        let by = Parting { key: vec!["id".into()], columns: vec!["id".into(), "v".into()], collapse: false, past: false };
        let mut st = Parts { rows: stream_of(batches[0].schema(), batches), by, held: None, done: false };
        let mut rows = 0;
        while let Some(((stays, _), next)) = next_parted(st).await? {
            st = next;
            rows += stays.num_rows();
            let held = st.held.as_ref().map_or(0, |h| h.get_array_memory_size());
            assert!(held < 10_000, "after {rows} rows, the one held keeps {held} bytes");
        }
        assert_eq!(rows, 2_000);
        Ok(())
    }

    /// `parted` tells of rows out of order: a key that comes again after a greater one, and a key's rows with a falling `_ord`,
    /// inside a batch and across two. Rows in order pass.
    #[tokio::test]
    async fn out_of_order_is_told() -> Result<()> {
        let by = || Parting { key: vec!["id".into()], columns: vec!["id".into()], collapse: false, past: false };
        let schema = key_rows(&[(1, 1)]).schema();
        let run = async |batches: Vec<RecordBatch>| parted(stream_of(schema.clone(), batches), by()).try_collect::<Vec<_>>().await;
        // (the last row of each key but the last key's is a version that stays: 1's second, 2's second, 3's)
        let ok = run(vec![key_rows(&[(1, 1), (1, 2), (2, 1), (2, 5), (3, 0)])]).await?;
        assert_eq!(ok.iter().map(|(s, _)| s.num_rows()).sum::<usize>(), 3, "one row a key stays");
        let cases: [(&str, Vec<RecordBatch>); 4] = [
            ("a key after a greater one, in a batch", vec![key_rows(&[(1, 1), (2, 2), (1, 3)])]),
            ("a key's place falling, in a batch", vec![key_rows(&[(1, 5), (1, 3)])]),
            ("a key's place falling, across two", vec![key_rows(&[(1, 1)]), key_rows(&[(1, 0)])]),
            ("a key after a greater one, across two", vec![key_rows(&[(2, 1)]), key_rows(&[(1, 2)])]),
        ];
        for (case, batches) in cases {
            let e = run(batches).await.expect_err(case);
            assert!(e.is::<OutOfOrder>(), "{case}: {e:#}");
        }
        Ok(())
    }
}
