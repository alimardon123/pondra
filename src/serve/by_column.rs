//! A point by another column than a key (`Point::by_column`): the rows of a keyed table that meet a statement's checks, found in
//! the columns the statement names, with no plan. It answers only where the columns it reads are held in memory (`hot`) and
//! the work is small: a plan answers anything else, and the answer here is what the plan's would be. The rows of the log
//! and of the files a check may hold are read; a row is the table's newest version of its key, which the parts newer than
//! it say (`newest`), so a row moved to another parent, deleted or written again is answered as the plan answers it.

use super::{last_matches, Against, Check, Point};
use crate::store::{DataFile, Lake, TableMeta};
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use pondra_catalog::bounds::Ranged;
use std::cmp::Ordering;
use std::sync::Arc;

/// The most comparisons it makes: the rows of the asked files and of the log, each times the values its checks compare
/// (a text's counts four), past which the plan is the cheaper.
const COMPARED: u64 = 1 << 20;

/// The most rows of the parts newer than the found rows it looks at for their keys.
const LOOKED: usize = 1 << 17;

/// The most rows it finds: more are the plan's to sort and cut.
const MOST: usize = 2_000;

/// The answer of `p` as of commit `upto`, for the rows that meet `checks`, cut by `cut` (its LIMIT and OFFSET). None where
/// the plan answers it: a table or a read this doesn't cover, a column not held, or more rows or comparisons than the
/// limits above.
pub(crate) async fn rows(lake: &Lake, p: &Point, checks: &[Check], cut: (usize, Option<usize>), upto: u64) -> Result<Option<RecordBatch>> {
    // (the files are read as of the catalog's entries: a commit past them is in the log, and one before them is not this read's)
    if !plain(lake, p, checks) || upto < p.meta.tiered {
        return Ok(None);
    }
    let mut files: Vec<&DataFile> = p.meta.files.iter().collect();
    files.sort_by_key(|f| std::cmp::Reverse(f.ord)); // (newest first)
    // (the files older than the last one that may hold a wanted row hide nothing and hold none: they are dropped)
    let last = files.iter().rposition(|f| asked_file(f, checks));
    files.truncate(last.map_or(0, |i| i + 1));
    let asked: Vec<bool> = files.iter().map(|f| asked_file(f, checks)).collect();
    let Some(log) = log_rows(lake, &p.meta, &p.table, upto).await? else { return Ok(None) };
    let per_row: u64 = checks.iter().map(compare_cost).sum();
    let asked_rows: u64 = files.iter().zip(&asked).filter(|(_, a)| **a).map(|(f, _)| f.rows).sum();
    let log_count: u64 = log.iter().map(|b| b.num_rows() as u64).sum();
    if asked_rows.saturating_mul(per_row) > COMPARED || log_count.saturating_mul(per_row) > COMPARED {
        return Ok(None);
    }
    // (no newer part can hide a row when there is one file and no log: then the keys aren't read)
    let alone = files.len() <= 1 && log_count == 0;
    let full = p.meta.reading().read_schema()?;
    let key_names: Vec<String> = p.meta.key.clone();
    let mut wanted: Vec<String> = vec![];
    let marker = full.field_with_name("_deleted").ok().map(|_| "_deleted".to_string());
    let read = p.read.fields().iter().map(|f| f.name().clone());
    let key = if alone { vec![] } else { key_names.clone() };
    for n in read.chain(key).chain(marker) {
        if !wanted.contains(&n) {
            wanted.push(n);
        }
    }
    let (Some(proj), Some(key_schema)) = (project(&full, &wanted), project(&full, &key_names)) else { return Ok(None) };
    let hot = crate::hot::of(lake);
    let mut found = Found::default();
    for (b, batch) in log.iter().enumerate() {
        if !found.add(0, b, &crate::query::conform(batch, &proj)?, checks)? {
            return Ok(None);
        }
    }
    let all_proj: Vec<usize> = (0..proj.fields().len()).collect();
    for (i, f) in files.iter().enumerate().filter(|(i, _)| asked[*i]) {
        let Some(held) = hot.whole(f, &proj) else { return Ok(None) };
        for b in 0..held.rows.len() {
            if !found.add(i + 1, b, &held.batch(&all_proj, b).whole(&proj)?, checks)? {
                return Ok(None);
            }
        }
    }
    let all = match found.rows.is_empty() {
        true => RecordBatch::new_empty(proj.clone()),
        false => concat_batches(&proj, &found.rows)?,
    };
    let rows = match alone || found.places.is_empty() {
        true => all,
        false => {
            let Some(counts) = newest(lake, p, &files, &log, &key_schema, &all, &found.places)? else { return Ok(None) };
            filter_record_batch(&all, &BooleanArray::from(counts))?
        }
    };
    Ok(Some(cut_rows(p.shaped(&rows, &[])?, cut)))
}

/// Whether `p` may be answered this way at all: a table that is in the lake's own files (not sealed, nor kept by another
/// format, nor read from outside), with hot columns on, that reads no system column, and that asks a value of a column.
fn plain(lake: &Lake, p: &Point, checks: &[Check]) -> bool {
    p.meta.sealed.is_none()
        && p.meta.kept_by().is_none()
        && p.meta.ext.is_none()
        && crate::hot::of(lake).on()
        && !p.read.fields().iter().any(|f| crate::text::NAMES.contains(&f.name().as_str()))
        && checks.iter().any(|c| matches!(c, Check::Any(..)))
}

/// The log's rows past the files up to `upto`, in the form a query reads them (`query::log_rows`); None where the plan reads them.
async fn log_rows(lake: &Lake, meta: &TableMeta, table: &str, upto: u64) -> Result<Option<Vec<RecordBatch>>> {
    crate::query::log_rows(lake, meta, table, upto).await
}

/// Can file `f` hold a row the checks want? Not where its own ranges rule a `Check::Any` out: none of its values lies within
/// the column's least and greatest. A range it can't read holds everything.
fn asked_file(f: &DataFile, checks: &[Check]) -> bool {
    checks.iter().all(|c| match c {
        Check::Null(..) => true,
        Check::Any(col, values) => match f.range(col, values.data_type()) {
            Some((lo, hi)) => (0..values.len()).any(|v| within(&lo, &hi, values, v)),
            None => true,
        },
    })
}

/// Is value `v` of `values` within `lo` and `hi`? Where the two can't be compared, it is: nothing is ruled out on a guess.
fn within(lo: &ScalarValue, hi: &ScalarValue, values: &ArrayRef, v: usize) -> bool {
    let Ok(x) = ScalarValue::try_from_array(values, v) else { return true };
    !matches!(lo.partial_cmp(&x), Some(Ordering::Greater)) && !matches!(x.partial_cmp(hi), Some(Ordering::Greater))
}

/// What one check costs per row, in comparisons (`COMPARED`): each of its values, a text's four times.
fn compare_cost(c: &Check) -> u64 {
    match c {
        Check::Null(..) => 1,
        Check::Any(_, values) => values.len() as u64 * if matches!(values.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) { 4 } else { 1 },
    }
}

/// The columns `names` of `full`, as a schema of their own, in their order. None if one is missing.
fn project(full: &SchemaRef, names: &[String]) -> Option<SchemaRef> {
    let fields = names.iter().map(|n| full.field_with_name(n).ok().map(|f| Arc::new(f.clone()))).collect::<Option<Vec<_>>>()?;
    Some(Arc::new(Schema::new(fields)))
}

/// Where a found row is: the part it is in (0 the log, then the files newest first) and its batch and row in that part.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Place {
    rank: usize,
    batch: usize,
    row: usize,
}

/// The rows found so far, as batches of the read columns, and where each is (`places`, in the order of the batches' rows).
#[derive(Default)]
struct Found {
    rows: Vec<RecordBatch>,
    places: Vec<Place>,
}

impl Found {
    /// Adds the rows of `batch` (batch `batch_no` of part `rank`) that meet `checks` and aren't deleted. False once there are
    /// more than `MOST`.
    fn add(&mut self, rank: usize, batch_no: usize, batch: &RecordBatch, checks: &[Check]) -> Result<bool> {
        let rows = met(batch, checks)?;
        if rows.is_empty() {
            return Ok(true);
        }
        let at = UInt32Array::from(rows.iter().map(|&r| r as u32).collect::<Vec<_>>());
        self.rows.push(take_record_batch(batch, &at)?);
        self.places.extend(rows.into_iter().map(|row| Place { rank, batch: batch_no, row }));
        Ok(self.places.len() <= MOST)
    }
}

/// The rows of `batch` that meet every check and aren't deleted (`_deleted` valid and true is a deleted row).
fn met(batch: &RecordBatch, checks: &[Check]) -> Result<Vec<usize>> {
    let mut met = vec![true; batch.num_rows()];
    for check in checks {
        match check {
            Check::Null(c, none) => {
                let column = batch.column_by_name(c).with_context(|| format!("no column {c}"))?;
                met.iter_mut().enumerate().for_each(|(r, met)| *met &= column.is_null(r) == *none);
            }
            Check::Any(c, values) => {
                let a = Against::new(batch, &[c.as_str()], std::slice::from_ref(values))?;
                met.iter_mut().enumerate().for_each(|(r, met)| *met &= (0..values.len()).any(|v| a.equal(r, v)));
            }
        }
    }
    if let Some(deleted) = batch.column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<BooleanArray>()) {
        met.iter_mut().enumerate().for_each(|(r, met)| *met &= !(deleted.is_valid(r) && deleted.value(r)));
    }
    Ok((0..met.len()).filter(|&r| met[r]).collect())
}

/// For each found row (`places`, in `all`'s order): whether it is the table's newest version of its key. The parts newer than
/// a row are looked at for its key, newest part first: a key's newest version is the first match, and it counts only if it is
/// the row itself. A key's own part is the last one looked at for it. None where a part newer than one of them isn't held.
fn newest(lake: &Lake, p: &Point, files: &[&DataFile], log: &[RecordBatch], key_schema: &SchemaRef, all: &RecordBatch, places: &[Place]) -> Result<Option<Vec<bool>>> {
    let names: Vec<&str> = p.meta.key.iter().map(String::as_str).collect();
    let keys: Vec<ArrayRef> = names.iter().map(|k| all.column_by_name(k).cloned().context("key column missing")).collect::<Result<_>>()?;
    let deepest = places.iter().map(|q| q.rank).max().unwrap_or(0);
    let looked = log.iter().map(|b| b.num_rows()).sum::<usize>() + files.iter().take(deepest).map(|f| f.rows as usize).sum::<usize>();
    if looked > LOOKED {
        return Ok(None);
    }
    let hot = crate::hot::of(lake);
    let key_all: Vec<usize> = (0..key_schema.fields().len()).collect();
    let mut settled: Vec<Option<Place>> = vec![None; places.len()];
    for rank in 0..=deepest {
        let parts: Vec<RecordBatch> = match rank {
            0 => log.iter().map(|b| crate::query::conform(b, key_schema)).collect::<Result<_>>()?,
            _ => {
                let Some(held) = hot.whole(files[rank - 1], key_schema) else { return Ok(None) };
                (0..held.rows.len()).map(|b| held.batch(&key_all, b).whole(key_schema)).collect::<std::result::Result<_, _>>()?
            }
        };
        // (a part's last batch first: its later rows are the newer ones)
        for (b, batch) in parts.iter().enumerate().rev() {
            let js: Vec<usize> = (0..places.len()).filter(|&j| settled[j].is_none() && places[j].rank >= rank).collect();
            if js.is_empty() {
                break;
            }
            let hits = last_matches(batch, false, &names, &keys, &js)?;
            for (&j, hit) in js.iter().zip(hits) {
                if let Some(row) = hit {
                    settled[j] = Some(Place { rank, batch: b, row });
                }
            }
        }
    }
    Ok(Some(places.iter().zip(&settled).map(|(own, newest)| *newest == Some(*own)).collect()))
}

/// `rows` sliced as a LIMIT and an OFFSET cut them (`Point::cut`).
fn cut_rows(rows: RecordBatch, (skip, at): (usize, Option<usize>)) -> RecordBatch {
    let skip = skip.min(rows.num_rows());
    let len = at.map_or(rows.num_rows() - skip, |a| a.min(rows.num_rows() - skip));
    rows.slice(skip, len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    /// A file of 10 rows whose `customer` column is `lo` to `hi` (its catalog's text ranges).
    fn file(lo: &str, hi: &str) -> DataFile {
        let stats = [("customer".to_string(), (lo.to_string(), hi.to_string()))].into_iter().collect();
        DataFile { path: "f".into(), rows: 10, stats, ..Default::default() }
    }

    fn customer(v: i64) -> Check {
        Check::Any("customer".into(), Arc::new(Int64Array::from(vec![v])))
    }

    /// A file whose range of the checked column holds none of the wanted values is not asked; one that holds a wanted value
    /// is, and so is one whose range can't be read or compared: nothing is ruled out on a guess.
    #[test]
    fn a_file_whose_range_rules_the_value_out_is_not_asked_and_one_that_holds_it_is() {
        assert!(!asked_file(&file("1", "5"), &[customer(77)]), "77 is past the file's 5: the file holds none");
        assert!(asked_file(&file("1", "100"), &[customer(77)]), "77 lies within 1 to 100");
        assert!(asked_file(&file("77", "77"), &[customer(77)]), "a range's own end is within it");
        assert!(asked_file(&file("x", "y"), &[customer(77)]), "a range that doesn't read as the column's type is asked");
        assert!(asked_file(&file("1", "5"), &[Check::Null("customer".into(), true)]), "a NULL test rules nothing out");
    }

    /// Values of another type than the range's are compared as nothing: `within` says yes.
    #[test]
    fn a_value_that_cannot_be_compared_with_the_range_is_within_it() {
        let text: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec!["b"]));
        assert!(within(&ScalarValue::Int64(Some(1)), &ScalarValue::Int64(Some(5)), &text, 0));
        let five: ArrayRef = Arc::new(Int64Array::from(vec![5]));
        assert!(!within(&ScalarValue::Int64(Some(6)), &ScalarValue::Int64(Some(9)), &five, 0), "5 is below 6");
    }
}
