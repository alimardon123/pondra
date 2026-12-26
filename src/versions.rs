//! A view's versions of each key (M10b, step 11; "Keys and history, by SCD type", approved 12-02 02:11): SCD type 2 from
//! the commits that changed each key, `(PRIMARY KEY (id)) WITH (scd = 2[, track = (a, b)]) AS <any query>`, and type 0,
//! each key's first row, `WITH (scd = 0)`. A version is the key's row of type 1's answer (`rerun::Newest`: its newest
//! row, by commit or `sequence_by`; for type 0 its first) as of a commit. The view's `sql` is that answer, and its runs step through the commits
//! that moved its tables one by one (`run`), each one's answer for the keys it touched against their open versions
//! (`Fold`):
//! - type 2: a new key opens a version (`__start_at`, the commit's time); a key gone from the answer closes its open one
//!   (`__end_at`); a change to a tracked column (`track`, else any) closes it and opens another; a change to another
//!   column updates the open one in place; no change, nothing (a version only when a value changed).
//! - type 0: a new key's row goes in, a gone key's comes out, and a changed one stays as it first was, but for a row that
//!   arrives later and is earlier by `sequence_by`: that one takes its place.
//!
//! What the view holds is its own past, not a function of its query's answer now: a run never works it out again, it goes
//! on from it. A run's change is one commit, as any run's (`rerun::commit`): the open versions it closed or updated out,
//! and them closed or updated (with their ids: an update in the change feed) and the new ones in.
use crate::rerun::{self, Rerun};
use crate::store::*;
use crate::text::{CREATED, ROW_ID};
use crate::views::View;
use anyhow::{ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, TimestampMicrosecondArray, UInt32Array};
use datafusion::arrow::compute::{filter_record_batch, interleave, take, SortOptions};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// A type 2 version's first and last moments: the commits that opened and closed it (NULL while it is current).
pub use crate::table_record::{END, START};

/// At most this many commits a run steps through: its progress goes as far as it got, and the next run goes on.
const STEPS: usize = 64;

/// What a view with a key keeps of each key's past beyond its newest row (`Rerun::versions`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Versions {
    /// 2: every version; 0: the first.
    pub scd: u8,
    /// The columns whose change opens a new version (type 2); none: any column's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub track: Vec<String>,
}

impl Versions {
    /// The columns the view's table has beside its answer's.
    pub fn columns(&self) -> Vec<(String, String)> {
        match self.scd {
            2 => [START, END].map(|c| (c.to_string(), crate::answer::type_name(&crate::sys::time()))).to_vec(),
            _ => vec![],
        }
    }

    /// `WITH (…)` as `SHOW CREATE` says it, beside type 1's (`Newest::with`).
    pub fn with(&self) -> Vec<String> {
        let mut with = vec![format!("scd = {}", self.scd)];
        if !self.track.is_empty() {
            with.push(format!("track = ({})", self.track.iter().map(|c| crate::objects::ident(c)).collect::<Vec<_>>().join(", ")));
        }
        with
    }

    /// How its rows are kept, as `EXPLAIN` and `pondra.flows` say it.
    pub fn said(&self, key: &str) -> String {
        match (self.scd, self.track.is_empty()) {
            (0, _) => format!("the first row of each {key}, kept until the key leaves (scd = 0)"),
            (_, true) => format!("every version of each {key}, one from each commit that changed it (scd = 2)"),
            (_, false) => format!("every version of each {key}, one from each commit that changed {} (scd = 2)", self.track.join(", ")),
        }
    }
}

/// A version a run holds: its values (a row of `Fold::batches`), times, and whether it is written.
#[derive(Debug)]
struct Version {
    at: (usize, usize),
    start: Option<i64>,
    end: Option<i64>,
    /// Its row of the view's open versions the run read (`Fold::new`), when it is one.
    stored: Option<usize>,
    /// To be written: new, closed or updated, or (type 0) taken out (`gone`).
    moved: bool,
    gone: bool,
}

/// A run's versions as it steps through commits (`step`), from the view's open versions of the keys it touches.
pub(crate) struct Fold {
    scd: u8,
    /// The answer's columns: the view's table's, without `START` and `END`.
    schema: SchemaRef,
    key: Vec<usize>,
    /// Each batch's rows by its key, its tracked columns (type 0: `sequence_by`) and all of its columns (one converter each,
    /// so they compare).
    converters: [RowConverter; 3],
    picks: [Vec<usize>; 3],
    batches: Vec<RecordBatch>,
    rows: Vec<[Rows; 3]>,
    versions: Vec<Version>,
    open: HashMap<OwnedRow, usize>,
}

impl Fold {
    /// From `stored`, the view's open versions (its table's columns, then `_row_id`, `_created_at`, `_version`), for
    /// `answer`, the view's answer's columns, keyed as `n` says and tracking `track` (none: all).
    pub(crate) fn new(v: &Versions, answer: SchemaRef, n: &rerun::Newest, stored: &RecordBatch) -> Result<Fold> {
        let at = |c: &String| answer.index_of(c).map_err(|_| crate::codes::coded("42703", format!("{c}: not a column of the view's answer")));
        let key: Vec<usize> = n.key.iter().map(at).collect::<Result<_>>()?;
        let all: Vec<usize> = (0..answer.fields().len()).collect();
        let tracked = match (v.scd, v.track.is_empty()) {
            (0, _) => n.sequence_by.iter().map(at).collect::<Result<_>>()?,
            (_, true) => all.clone(),
            (_, false) => v.track.iter().map(at).collect::<Result<_>>()?,
        };
        // (a NULL after every value, as the answer ranks it: an earlier `sequence_by` is a lesser row)
        let last = SortOptions { descending: false, nulls_first: false };
        let converter = |cols: &[usize]| RowConverter::new(cols.iter().map(|&i| SortField::new_with_options(answer.field(i).data_type().clone(), last)).collect());
        let converters = [converter(&key)?, converter(&tracked)?, converter(&all)?];
        let mut fold = Fold { scd: v.scd, schema: answer.clone(), key: key.clone(), converters, picks: [key, tracked, all], batches: vec![], rows: vec![], versions: vec![], open: HashMap::new() };
        let values = RecordBatch::try_new(answer.clone(), stored.columns()[..answer.fields().len()].to_vec())?;
        let starts = match v.scd {
            2 => Some(stored.column_by_name(START).context("a view of versions without __start_at")?.as_any().downcast_ref::<TimestampMicrosecondArray>().context("__start_at: a time")?.clone()),
            _ => None,
        };
        let b = fold.push(values)?;
        for i in 0..stored.num_rows() {
            let start = starts.as_ref().and_then(|s| s.is_valid(i).then(|| s.value(i)));
            let k = fold.rows[b][0].row(i).owned();
            fold.versions.push(Version { at: (b, i), start, end: None, stored: Some(i), moved: false, gone: false });
            fold.open.insert(k, fold.versions.len() - 1);
        }
        Ok(fold)
    }

    fn push(&mut self, b: RecordBatch) -> Result<usize> {
        let b = crate::query::cast_as(&b, &self.schema)?;
        // (a value as `=` has it, -0.0 as 0.0 and 24 hours as a day: one key, and no new version for another spelling,
        // `order_keys::one_spelling`; an interval written another way is still put in place, as an untracked column's change is)
        let spelled = |j: usize, i: usize| if j == 2 { Ok(crate::order_keys::zeroed(b.column(i))) } else { crate::sql_order::one_spelling(self.schema.field(i), b.column(i)) };
        let rows = |j: usize| -> Result<Rows> { Ok(self.converters[j].convert_columns(&self.picks[j].iter().map(|&i| spelled(j, i)).collect::<datafusion::common::Result<Vec<_>>>()?)?) };
        let rows = [rows(0)?, rows(1)?, rows(2)?];
        self.rows.push(rows);
        self.batches.push(b);
        Ok(self.batches.len() - 1)
    }

    /// The keys of `keys` (a run's touched keys, `__k0`, … in the key's order) as this fold's.
    pub(crate) fn keys_of(&self, keys: &[RecordBatch]) -> Result<Vec<OwnedRow>> {
        let mut out = vec![];
        for b in keys {
            let cols = b.columns().iter().zip(&self.key).map(|(c, &i)| Ok(crate::sql_order::one_spelling(self.schema.field(i), &datafusion::arrow::compute::cast(c, self.schema.field(i).data_type())?)?)).collect::<Result<Vec<_>>>()?;
            let rows = self.converters[0].convert_columns(&cols)?;
            out.extend(rows.iter().map(|r| r.owned()));
        }
        Ok(out)
    }

    /// One commit at `at` (µs): `answer`, the answer then for the keys `touched` (None: every key).
    pub(crate) fn step(&mut self, answer: RecordBatch, touched: Option<&[OwnedRow]>, at: i64) -> Result<()> {
        let b = self.push(answer)?;
        let mut seen = HashSet::new();
        for i in 0..self.batches[b].num_rows() {
            let k = self.rows[b][0].row(i).owned();
            if !seen.insert(k.clone()) {
                continue; // (one row a key: the answer's first)
            }
            match self.open.get(&k).copied() {
                None => {
                    let j = self.add(b, i, at);
                    self.open.insert(k, j);
                }
                Some(j) if self.scd == 2 => {
                    let (vb, vi) = self.versions[j].at;
                    if self.rows[vb][1].row(vi) != self.rows[b][1].row(i) {
                        (self.versions[j].end, self.versions[j].moved) = (Some(at), true);
                        let n = self.add(b, i, at);
                        self.open.insert(k, n);
                    } else if self.rows[vb][2].row(vi) != self.rows[b][2].row(i) {
                        (self.versions[j].at, self.versions[j].moved) = ((b, i), true); // (an untracked column: in place)
                    }
                }
                Some(j) => {
                    let (vb, vi) = self.versions[j].at; // (type 0: its first row stays, but for one earlier by `sequence_by`)
                    if !self.picks[1].is_empty() && self.rows[b][1].row(i) < self.rows[vb][1].row(vi) {
                        (self.versions[j].at, self.versions[j].moved) = ((b, i), true);
                    }
                }
            }
        }
        let gone: Vec<OwnedRow> = match touched {
            Some(t) => t.iter().filter(|k| !seen.contains(*k) && self.open.contains_key(*k)).cloned().collect(),
            None => self.open.keys().filter(|k| !seen.contains(*k)).cloned().collect(),
        };
        for k in gone {
            let Some(j) = self.open.remove(&k) else { continue };
            let v = &mut self.versions[j];
            v.moved = true;
            match self.scd {
                2 => v.end = Some(at),
                _ => v.gone = true,
            }
        }
        Ok(())
    }

    fn add(&mut self, b: usize, i: usize, at: i64) -> usize {
        let start = (self.scd == 2).then_some(at);
        self.versions.push(Version { at: (b, i), start, end: None, stored: None, moved: true, gone: false });
        self.versions.len() - 1
    }

    /// What the run changes in the view's table (`table`: its columns), as a run's change is (`rerun::diff`): the open
    /// versions it read (`stored`) that moved, out; and every version that moved and stays, in, a stored one with its id
    /// and time.
    pub(crate) fn finish(self, table: &SchemaRef, stored: &RecordBatch) -> Result<(RecordBatch, RecordBatch)> {
        let mut moved = vec![false; stored.num_rows()];
        for v in &self.versions {
            if let Some(i) = v.stored {
                moved[i] = v.moved;
            }
        }
        let old = filter_record_batch(stored, &BooleanArray::from(moved))?;
        let ins: Vec<&Version> = self.versions.iter().filter(|v| v.moved && !v.gone).collect();
        let at: Vec<(usize, usize)> = ins.iter().map(|v| v.at).collect();
        let mut columns: Vec<ArrayRef> = vec![];
        for i in 0..self.schema.fields().len() {
            let arrays: Vec<&dyn Array> = self.batches.iter().map(|b| b.column(i).as_ref()).collect();
            columns.push(interleave(&arrays, &at)?);
        }
        if self.scd == 2 {
            let time = |f: &dyn Fn(&Version) -> Option<i64>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(ins.iter().map(|&v| f(v)).collect::<Vec<_>>()).with_timezone("UTC")) };
            columns.push(time(&|v| v.start));
            columns.push(time(&|v| v.end));
        }
        let ids = UInt32Array::from(ins.iter().map(|v| v.stored.map(|i| i as u32)).collect::<Vec<_>>());
        let mut fields = table.fields().to_vec();
        ensure!(fields.len() == columns.len(), "the view's table has {} columns, its versions {}", fields.len(), columns.len());
        let columns: Vec<ArrayRef> = columns.iter().zip(table.fields()).map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<Result<_, _>>()?;
        let mut columns = columns;
        for c in [ROW_ID, CREATED] {
            let (i, f) = stored.schema().column_with_name(c).map(|(i, f)| (i, f.clone())).with_context(|| format!("the view's rows read without {c}"))?;
            columns.push(take(stored.column(i), &ids, None)?);
            fields.push(Arc::new(f));
        }
        Ok((old, RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?))
    }
}

/// A commit's time, in µs: `n`'s, else now (a lake's first commit, not yet listed).
async fn time_of(lake: &Lake, n: u64) -> Result<i64> {
    let ms = lake.cat.segments(&seg_key(n), &seg_key(n + 1)).await?.first().map_or_else(crate::log::now_ms, |(_, s)| s.ts_ms);
    Ok(ms as i64 * 1000)
}

/// A run of view `view`'s versions (`rerun::here`) as of commit `now`, following its last run's `done`: one step for each
/// commit since that moved its tables (at most `STEPS`), each the answer as of it for the keys it touched (every key's for
/// a view run whole; for one whose tables no longer hold whole what changed, or one that came before a rename it hasn't run
/// since (`rerun::ran_before`), one step, as of `now`), folded into the view's open versions of those keys, and committed with
/// its progress as far as it got. The first run opens every key's version as of `now`. Returns the commit the run went up to,
/// None when nothing moved.
#[allow(clippy::too_many_arguments)]
/// The run's commit (`rerun::commit`), and the commit it is as of; None when no commit changed what it follows (nothing to do).
pub(crate) async fn run(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, view: &str, v: &View, r: &Rerun, vs: &Versions, done: Option<u64>, now: u64, waited: &std::sync::atomic::AtomicU64, tick: Option<u64>) -> Result<Option<(u64, crate::runs::Did)>> {
    let n = r.newest.as_ref().context("a view of versions keeps type 1's answer")?;
    let follows = rerun::follows(v);
    // (commit, its time, the keys it touched: None, every key)
    let mut steps: Vec<(u64, i64, Option<Vec<RecordBatch>>)> = vec![];
    match done {
        Some(d) if !rerun::ran_before(r, done) => {
            let mut commits = vec![];
            for (k, s) in lake.cat.segments(&seg_key(d + 1), &seg_key(now + 1)).await? {
                if follows.iter().any(|t| rerun::moved(&s, t)) {
                    commits.push((k[2..].parse::<u64>()?, s.ts_ms as i64 * 1000));
                }
            }
            let Some(&(_, at)) = commits.last() else { return Ok(None) };
            // (a table no longer holding whole what changed since, compacted: the answer now, every key, at the newest's time)
            let held = rerun::whole(lake, &follows, d, false).await?;
            let by_key = held && r.full.is_none();
            match held {
                false => steps.push((now, at, None)),
                true => {
                    let mut prev = d;
                    for (c, at) in commits.into_iter().take(STEPS) {
                        let keys = match by_key {
                            true => Some(rerun::touched(lake, v, prev, c).await?),
                            false => None,
                        };
                        steps.push((c, at, keys));
                        prev = c;
                    }
                }
            }
        }
        _ => steps.push((now, time_of(lake, now).await?, None)), // (a first run, or one from before a rename it hasn't run since)
    }
    let upto = steps.last().map_or(now, |s| s.0);
    // (the view's open versions of every key a step touches, read once: each step goes on from the last)
    let every = steps.iter().any(|s| s.2.is_none());
    let touched: Vec<RecordBatch> = steps.iter().flat_map(|s| s.2.iter().flatten()).filter(|b| b.num_rows() > 0).cloned().collect();
    let scanned = match (every, touched.is_empty()) {
        (true, _) | (_, true) => None,
        (false, false) => Some(rerun::scan(touched)?),
    };
    let seen = lake.visible();
    let before: TableMeta = lake.cat.get(&table_key(view)).await?.context("view without table")?;
    let table = before.schema()?;
    // (the answer's columns marked as the table holds them, so a jsonb key compares by value; the rows written are `table`'s)
    let typed = before.typed_schema()?;
    let answer = Arc::new(Schema::new(typed.fields().iter().filter(|f| ![START, END].contains(&f.name().as_str())).cloned().collect::<Vec<_>>()));
    let stored = match !every && scanned.is_none() {
        true => vec![], // (no step touched a key: only its progress moves)
        false => rerun::old_rows(lake, view, &n.key, scanned.as_ref(), seen).await?,
    };
    let stored = rerun::conformed(&before, &stored)?;
    let stored = match vs.scd {
        2 => {
            let end = stored.column_by_name(END).context("a view of versions without __end_at")?;
            filter_record_batch(&stored, &datafusion::arrow::compute::is_null(end)?)?
        }
        _ => stored,
    };
    let mut fold = Fold::new(vs, answer, n, &stored)?;
    for (c, at, keys) in steps {
        let (keys, cut) = match keys {
            None => (None, None),
            Some(k) if k.iter().all(|b| b.num_rows() == 0) => continue, // (it moved a table, but no key of the view)
            Some(k) => (Some(fold.keys_of(&k)?), Some(rerun::scan(k)?)),
        };
        let rows = rerun::worked_out(lake, v, c, cut.as_ref()).await?;
        let rows = match rows.is_empty() {
            true => RecordBatch::new_empty(fold.schema.clone()),
            false => datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?,
        };
        fold.step(rows, keys.as_deref(), at)?;
    }
    let (old, new) = fold.finish(&table, &stored)?;
    // (under the lake's lock, as any run's: the view still this one, and its rows as they were read)
    let _guard = rerun::waiting(waited, lock.lock()).await;
    if lake.cat.get::<View>(&crate::views::view_key(view)).await?.and_then(|v| v.rerun).is_none_or(|x| x.id != r.id) {
        return Ok(Some((upto, crate::runs::Did::Nothing)));
    }
    let meta: TableMeta = lake.cat.get(&table_key(view)).await?.context("view without table")?;
    crate::change::companion(lake, view, &meta).await?; // (its `$deleted`, which every run names)
    let meta = lake.cat.meta(&table_key(view)).await?.context("view without table")?;
    let stands = meta.columns().eq(before.columns()) && !rerun::moved_since(lake, seen, lake.visible(), &[view.to_string()]).await?;
    ensure!(stands, "materialized view {view}: its rows moved while its run worked out their versions; the next run works them out again");
    let did = rerun::commit(lake, seq, view, crate::views::job_id(view, v), &meta, vec![old], vec![new], done, upto, waited, tick, false).await?;
    Ok(Some((upto, did)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};

    fn by_id(sequence_by: Option<&str>) -> rerun::Newest { rerun::Newest { key: vec!["id".into()], sequence_by: sequence_by.map(String::from), delete_when: None } }

    fn answer() -> SchemaRef { Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("city", DataType::Utf8, true), Field::new("phone", DataType::Utf8, true)])) }

    fn rows(r: &[(i64, &str, &str)]) -> RecordBatch {
        RecordBatch::try_new(answer(), vec![Arc::new(Int64Array::from(r.iter().map(|x| x.0).collect::<Vec<_>>())), Arc::new(StringArray::from(r.iter().map(|x| x.1).collect::<Vec<_>>())), Arc::new(StringArray::from(r.iter().map(|x| x.2).collect::<Vec<_>>()))]).unwrap()
    }

    fn table(scd: u8) -> SchemaRef {
        let mut f = answer().fields().to_vec();
        if scd == 2 {
            f.extend([START, END].map(|c| Arc::new(Field::new(c, crate::sys::time(), true))));
        }
        Arc::new(Schema::new(f))
    }

    /// The view's open versions as a run reads them: the table's columns, then the row's id, time and version.
    fn stored(scd: u8, r: &[(i64, &str, &str, i64)]) -> RecordBatch {
        let b = rows(&r.iter().map(|x| (x.0, x.1, x.2)).collect::<Vec<_>>());
        let mut cols = b.columns().to_vec();
        let mut fields = table(scd).fields().to_vec();
        let n = r.len();
        let t = |v: Vec<Option<i64>>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC")) };
        if scd == 2 {
            cols.push(t(r.iter().map(|x| Some(x.3)).collect()));
            cols.push(t(vec![None; n]));
        }
        cols.push(Arc::new(Int64Array::from((0..n as i64).map(|i| 100 + i).collect::<Vec<_>>())));
        cols.push(t(vec![Some(1); n]));
        cols.push(Arc::new(Int64Array::from(vec![1; n])));
        fields.extend([Field::new(ROW_ID, DataType::Int64, true), Field::new(CREATED, crate::sys::time(), true), Field::new(crate::text::VERSION, DataType::Int64, true)].map(Arc::new));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    /// Each row of `b` as text, its columns by name (the ones given), sorted.
    fn said(b: &RecordBatch, cols: &[&str]) -> Vec<String> {
        let mut out: Vec<String> = (0..b.num_rows()).map(|i| cols.iter().map(|c| {
            let a = b.column_by_name(c).unwrap();
            match a.is_valid(i) {
                true => datafusion::arrow::util::display::array_value_to_string(a, i).unwrap(),
                false => "-".into(),
            }
        }).collect::<Vec<_>>().join(" ")).collect();
        out.sort();
        out
    }

    /// Type 2 (H1): a version only when a value changed; a gone key closes; a tracked change closes and opens, an
    /// untracked one updates in place; a version opened and closed within one run is kept whole; the stored versions that
    /// moved come out, with their ids on the rows in their place.
    #[test]
    fn a_version_opens_only_when_a_value_changed() {
        let keys = by_id(None);
        let v = Versions { scd: 2, track: vec![] };
        let s = stored(2, &[(1, "Oslo", "a", 10), (2, "Rome", "b", 10), (3, "Kyiv", "c", 10)]);
        let mut f = Fold::new(&v, answer(), &keys, &s).unwrap();
        let k = |ids: &[i64], f: &Fold| f.keys_of(&[RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("__k0", DataType::Int64, true)])), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()]).unwrap();
        // (commit at 20: 1 the same, 2 moved, 4 new; 3 untouched)
        let t = k(&[1, 2, 4], &f);
        f.step(rows(&[(1, "Oslo", "a"), (2, "Pisa", "b"), (4, "Lima", "d")]), Some(&t), 20).unwrap();
        // (commit at 30: 4 gone again, 2 back home)
        let t = k(&[2, 4], &f);
        f.step(rows(&[(2, "Rome", "b")]), Some(&t), 30).unwrap();
        let (old, new) = f.finish(&table(2), &s).unwrap();
        assert_eq!(said(&old, &["id", ROW_ID]), ["2 101"], "the one stored version that moved comes out");
        let t = |us: i64| datafusion::arrow::util::display::array_value_to_string(&(Arc::new(TimestampMicrosecondArray::from(vec![us]).with_timezone("UTC")) as ArrayRef), 0).unwrap();
        assert_eq!(said(&new, &["id", "city", START, END, ROW_ID]), [
            format!("2 Pisa {} {} -", t(20), t(30)),
            format!("2 Rome {} {} 101", t(10), t(20)),
            format!("2 Rome {} - -", t(30)),
            format!("4 Lima {} {} -", t(20), t(30)),
        ], "2 closed with its id, its two versions after it; 4 opened and closed");
        // (track = city: a phone change updates the open version in place, a city change opens one)
        let v = Versions { scd: 2, track: vec!["city".into()] };
        let mut f = Fold::new(&v, answer(), &keys, &s).unwrap();
        f.step(rows(&[(1, "Oslo", "z"), (2, "Pisa", "b"), (3, "Kyiv", "c")]), None, 20).unwrap();
        let (old, new) = f.finish(&table(2), &s).unwrap();
        assert_eq!(said(&old, &["id"]), ["1", "2"]);
        assert_eq!(said(&new, &["id", "city", "phone", START, END, ROW_ID]), [
            format!("1 Oslo z {} - 100", t(10)),
            format!("2 Pisa b {} - -", t(20)),
            format!("2 Rome b {} {} 101", t(10), t(20)),
        ], "1 updated in place (its start and id kept), 2 closed and opened, 3 the same");
        // (every key: one missing from the answer is gone)
        let mut f = Fold::new(&Versions { scd: 2, track: vec![] }, answer(), &keys, &s).unwrap();
        f.step(rows(&[(1, "Oslo", "a")]), None, 20).unwrap();
        let (old, new) = f.finish(&table(2), &s).unwrap();
        assert_eq!((said(&old, &["id"]), said(&new, &["id", END])), (vec!["2".into(), "3".into()], vec![format!("2 {}", t(20)), format!("3 {}", t(20))]));
    }

    /// Type 0: each key's first row stays through changes; a gone key's row comes out; a key new and gone within one run
    /// is never written.
    #[test]
    fn a_first_row_stays_until_its_key_leaves() {
        let keys = by_id(None);
        let v = Versions { scd: 0, track: vec![] };
        let s = stored(0, &[(1, "Oslo", "a", 0), (2, "Rome", "b", 0)]);
        let mut f = Fold::new(&v, answer(), &keys, &s).unwrap();
        f.step(rows(&[(1, "Bern", "a"), (3, "Lima", "c"), (4, "Riga", "d")]), None, 20).unwrap();
        f.step(rows(&[(1, "Bern", "a"), (3, "Kyiv", "c")]), None, 30).unwrap();
        let (old, new) = f.finish(&table(0), &s).unwrap();
        assert_eq!(said(&old, &["id"]), ["2"], "2 left");
        assert_eq!(said(&new, &["id", "city", ROW_ID]), ["3 Lima -"], "3's first row; 1 kept as it first was; 4 came and went");
        // (sequence_by = phone: a row that arrives later and is earlier takes its place, with its id; a later one doesn't)
        let mut f = Fold::new(&v, answer(), &by_id(Some("phone")), &s).unwrap();
        f.step(rows(&[(1, "Bern", "0"), (2, "Pisa", "c")]), None, 20).unwrap();
        let (old, new) = f.finish(&table(0), &s).unwrap();
        assert_eq!((said(&old, &["id"]), said(&new, &["id", "city", ROW_ID])), (vec!["1".to_string()], vec!["1 Bern 100".to_string()]));
    }
}
