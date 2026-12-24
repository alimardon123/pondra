//! Rows found by another column than the key (`Point::by_column`: a customer's last ten orders, or how many it has), read
//! from the columns held in memory (`hot`) and the log's rows a node keeps (`query::log_rows`), with no plan: planning one
//! takes ten times as long as looking through the 50,000 rows of a column it reads.
//!
//! The values asked for are compared with the columns as they are held (`met`), in the batches whose ranges may hold them,
//! and only the rows that meet them are read. A row found counts when no newer part of the table holds its key (`hidden`):
//! each file holds one row a key, a newer file's stands above an older one's, and the log's rows above both.
//!
//! It answers what a plan would, or leaves it to one (None): where a column isn't held, or the rows to look through are so
//! many that a plan, which shares them among the cores, is the faster.

use super::{in_type_of, last_matches, met, sorted_by_first, Check, Point};
use crate::hot::Held;
use crate::in_turn::Kept;
use crate::log_rows::{bounds_of, Lazy};
use crate::scan::{bounds, Bounds};
use crate::store::{DataFile, Lake};
use crate::unread::{Cell, Unread};
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, Scalar, UInt32Array};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::cmp::{gt_eq, lt_eq};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use pondra_catalog::bounds::Ranged;
use std::cmp::{Ordering, Reverse};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Arc;

/// The most comparisons it makes: each row of the batches asked, for each value it is compared with (a text's counts four).
const COMPARED: usize = 1 << 22;

/// The most rows of newer parts it looks through for the keys of the rows found.
const LOOKED: usize = 1 << 17;

/// The most rows it finds: more are a plan's to sort and cut.
const MOST: usize = 2_000;

/// The most files it looks at: a table of more is a plan's, which keeps what it knows of them.
const FILES: usize = 256;

/// The answer of `p` as of commit `upto`, of the rows that meet `checks`, cut as `cut` says (`Point::cut`: its OFFSET and its
/// LIMIT). None: a plan answers it (the module's doc).
pub(crate) async fn rows(lake: &Lake, p: &Point, checks: &[Check], (skip, most): (usize, Option<usize>), upto: u64) -> Result<Option<RecordBatch>> {
    let meta = &p.meta;
    // (files are read as of the table's entry: a commit before its mark is of files this entry no longer names, and rows that came
    // straight into files after `upto`, or left them, are a later commit's: a plan tells them apart)
    if !plain(lake, p, checks) || meta.files.len() > FILES || upto < meta.tiered || upto < meta.rows_at || upto < meta.purged() || p.rest.asleep() {
        return Ok(None);
    }
    // (newest first; those older than the last that may hold a value asked for neither hold a row nor hide one)
    let mut files: Vec<(&DataFile, bool)> = meta.files.iter().map(|f| (f, may_hold(f, checks))).collect();
    files.sort_by_key(|(f, _)| Reverse(f.ord));
    files.truncate(files.iter().rposition(|(_, asked)| *asked).map_or(0, |i| i + 1));
    let Some(log) = crate::query::log_rows(lake, meta, &p.table, upto).await? else {
        p.rest.sleep();
        return Ok(None);
    };
    let alone = log.is_empty() && files.iter().all(|(f, _)| f.ord == files[0].0.ord); // (no part is newer than another: no key is read)
    let whole = meta.reading().read_schema()?;
    let keys = if alone { 0 } else { meta.key.len() };
    let deleted = whole.field_with_name("_deleted").ok().map(|f| f.name().as_str());
    let Some(read) = columns(&whole, meta.key[..keys].iter().map(String::as_str).chain(p.named()).chain(deleted)) else { return Ok(None) };
    let hot = crate::hot::of(lake);
    let mut parts = log.iter().enumerate().map(|(i, (rows, ends))| Part::log(i, rows, ends.as_ref(), &read)).collect::<Result<Vec<_>>>()?;
    for (f, _) in files.iter().filter(|(_, asked)| *asked) {
        let Some(held) = hot.whole(f, &read) else {
            p.rest.sleep();
            return Ok(None);
        };
        parts.push(Part::file(f, held));
    }
    // (with no newer part to look in, a count needs no row, and an answer in no order only as many as it gives)
    let enough = if alone && p.order.is_empty() { most.map(|n| n.saturating_add(skip)) } else { None };
    let Some(found) = Found::of(&parts, &read, checks, alone && p.counts(), enough, &p.rest)? else { return Ok(None) };
    if alone && p.counts() {
        p.rest.wake();
        return Ok(Some(p.counted(found.count)?));
    }
    // (the log's parts, and those of the files newer than a row found, the keys alone)
    parts.truncate(log.len());
    let oldest = found.places.iter().map(|(of, _)| *of).min();
    let names = columns(&whole, meta.key.iter().map(String::as_str)).context("a key's column is missing")?;
    if !alone {
        for (f, _) in files.iter().filter(|(f, _)| oldest.is_some_and(|o| Part::place(f) > o)) {
            let Some(held) = hot.whole(f, &names) else {
                p.rest.sleep();
                return Ok(None);
            };
            parts.push(Part::file(f, held));
        }
    }
    let mut rows = concat_batches(&read, &found.rows)?;
    if !alone && rows.num_rows() > 0 {
        let Some(hidden) = hidden(&parts, &names, &rows, &found.places)? else {
            p.rest.sleep();
            return Ok(None);
        };
        rows = filter_record_batch(&rows, &BooleanArray::new(!&hidden, None))?;
    }
    p.rest.wake();
    let answer = p.looked_up(rows)?;
    let skip = skip.min(answer.num_rows());
    Ok(Some(answer.slice(skip, most.unwrap_or(usize::MAX).min(answer.num_rows() - skip))))
}

/// Whether `p` may be answered so at all: its table's files are the lake's own and all named by its entry, their columns are
/// held, it reads no system column, and it asks for a value.
fn plain(lake: &Lake, p: &Point, checks: &[Check]) -> bool {
    p.meta.sealed.is_none()
        && p.meta.ext.is_none()
        && crate::hot::of(lake).on()
        && !p.named().any(|c| crate::text::NAMES.contains(&c))
        && checks.iter().any(|c| matches!(c, Check::Any(..)))
}

/// Can file `f` hold a row that meets `checks`? Not where a column's range rules out every value asked for.
fn may_hold(f: &DataFile, checks: &[Check]) -> bool {
    checks.iter().all(|c| match c {
        Check::Null(..) | Check::Than(..) => true, // (what it asks another column to hold rules out more)
        Check::Any(c, values) => f.range(c, values.data_type()).is_none_or(|(least, most)| (0..values.len()).any(|v| within(&least, &most, values, v))),
    })
}

/// Is value `v` of `values` within `least` and `most`? One that can't be compared with them may be.
fn within(least: &ScalarValue, most: &ScalarValue, values: &ArrayRef, v: usize) -> bool {
    let Ok(value) = ScalarValue::try_from_array(values, v) else { return true };
    !matches!(least.partial_cmp(&value), Some(Ordering::Greater)) && !matches!(most.partial_cmp(&value), Some(Ordering::Less))
}

/// The columns `names` of `whole`, each once. None: one that `whole` doesn't have.
pub(super) fn columns<'a>(whole: &Schema, names: impl Iterator<Item = &'a str>) -> Option<SchemaRef> {
    let mut fields = vec![];
    for name in names {
        let field = whole.field_with_name(name).ok()?;
        if !fields.contains(field) {
            fields.push(field.clone());
        }
    }
    Some(Arc::new(Schema::new(fields)))
}

/// A part of the table, its columns as they are held (`columns`' order): a file, or a batch of the log's rows.
struct Part {
    place: (u64, usize), // how new its rows are: a file's generation, and the log's batches above them, in their order
    rows: Rows,
    ends: Vec<Option<Bounds>>, // each column's least and greatest value in each of its batches, where they are known
}

enum Rows { File(Held), Log(RecordBatch) }

/// The first of a log's batches' `Part::place`: above every file's.
const LOG: u64 = u64::MAX;

/// A log's batch of fewer rows than this is looked through whole: its ranges take longer to work out.
const SMALL: usize = 64;

impl Part {
    fn place(f: &DataFile) -> (u64, usize) { (f.ord, 0) }

    fn file(f: &DataFile, held: Held) -> Part { Part { place: Part::place(f), ends: held.ends(), rows: Rows::File(held) } }

    /// The log's `i`-th batch `rows`, whose columns' ranges are kept in `ends`: the columns of `read`.
    fn log(i: usize, rows: &RecordBatch, ends: Option<&Lazy>, read: &SchemaRef) -> Result<Part> {
        let at = read.fields().iter().map(|f| rows.schema_ref().index_of(f.name())).collect::<std::result::Result<Vec<_>, _>>()?;
        let of = |c: &usize| ends.filter(|_| rows.num_rows() >= SMALL).and_then(|ends| bounds_of(rows, ends, *c));
        Ok(Part { place: (LOG, i), ends: at.iter().map(of).collect(), rows: Rows::Log(rows.project(&at)?) })
    }

    /// How many rows each of its batches has.
    fn sizes(&self) -> Vec<usize> {
        match &self.rows {
            Rows::File(held) => held.rows.to_vec(),
            Rows::Log(rows) => vec![rows.num_rows()],
        }
    }

    /// Its batch `b`, its first `n` columns.
    fn batch(&self, b: usize, n: usize) -> Unread {
        match &self.rows {
            Rows::File(held) => held.batch(&(0..n).collect::<Vec<_>>(), b),
            Rows::Log(rows) => Unread { cells: rows.columns()[..n].iter().map(|a| Cell::from(a.clone())).collect(), rows: rows.num_rows() },
        }
    }

    /// Which of its batches may hold a value of column `c` from the least to the greatest of `asked` (`bounds`, of one batch):
    /// all of them where either isn't known.
    fn overlaps(&self, c: usize, asked: Option<&Bounds>) -> Result<Option<BooleanBuffer>> {
        let (Some(ends), Some(asked)) = (&self.ends[c], asked) else { return Ok(None) };
        let (least, most) = (Scalar::new(asked[0].clone()), Scalar::new(asked[1].clone()));
        let sure = |is: BooleanArray| match is.nulls() { Some(n) => is.values() | &!n.inner(), None => is.values().clone() };
        Ok(Some(&sure(lt_eq(&ends[0], &most)?) & &sure(gt_eq(&ends[1], &least)?)))
    }
}

/// How many of a point's next askings go to a plan at once: a look that found too many rows gives up after it compared them,
/// and the same statement's next look likely would too. One after the first such look, then twice as many after each more in
/// turn, `LONGEST` at most, and none once a look answers. One of a statement's form, whatever its values.
#[derive(Default)]
pub struct Rest { left: AtomicU32, last: AtomicU32 }

const LONGEST: u32 = 64;

impl Rest {
    /// Is this asking one of those? It is counted then.
    pub(super) fn asleep(&self) -> bool { self.left.try_update(Relaxed, Relaxed, |n| n.checked_sub(1)).is_ok() }

    pub(super) fn sleep(&self) {
        let next = (self.last.load(Relaxed) * 2).clamp(1, LONGEST);
        self.last.store(next, Relaxed);
        self.left.store(next, Relaxed);
    }

    pub(super) fn wake(&self) { self.last.store(0, Relaxed) }
}

/// The rows that meet the checks, whatever newer row of their key there may be: as batches of the columns read, where each
/// row is (its part's place and its own in that part's batch), and how many there are.
struct Found { rows: Vec<RecordBatch>, places: Vec<((u64, usize), usize)>, count: usize }

impl Found {
    /// The rows of `parts`, of the columns `read`, that meet `checks` and aren't deleted: their number alone (`counts`), or
    /// `enough` of them. None: too many to compare, or found (`rest` is told).
    fn of(parts: &[Part], read: &SchemaRef, checks: &[Check], counts: bool, enough: Option<usize>, rest: &Rest) -> Result<Option<Found>> {
        // (each column's place in `read`, the values as its type, and their ends)
        let asked = checks.iter().filter_map(|c| match c { Check::Any(c, values) => Some((c, values)), _ => None }).map(|(c, values)| {
            let at = read.index_of(c)?;
            let values = in_type_of(read.field(at).data_type(), values)?;
            Ok((at, bounds(std::slice::from_ref(&values)), Check::Any(c.clone(), values)))
        }).collect::<Result<Vec<_>>>()?;
        let checks: Vec<Check> = checks.iter().filter(|c| !matches!(c, Check::Any(..))).cloned().chain(asked.iter().map(|(_, _, c)| c.clone())).collect();
        let each: usize = checks.iter().map(cost).sum();
        let (mut batches, mut compared) = (vec![], 0);
        for part in parts {
            let may = asked.iter().map(|(at, ends, _)| part.overlaps(*at, ends.as_ref())).collect::<Result<Vec<_>>>()?;
            for (b, rows) in part.sizes().into_iter().enumerate().filter(|(b, _)| may.iter().flatten().all(|may| may.value(*b))) {
                compared += rows * each;
                batches.push((part, b));
            }
            if compared > COMPARED {
                rest.sleep();
                return Ok(None);
            }
        }
        let mut found = Found { rows: vec![], places: vec![], count: 0 };
        let deleted = read.index_of("_deleted").ok();
        for (part, b) in batches {
            let left = enough.map_or(usize::MAX, |n| n.saturating_sub(found.count));
            if left == 0 {
                break;
            }
            let mut batch = part.batch(b, read.fields().len());
            let mut is = met(&mut batch, read, &checks)?;
            if let Some(gone) = deleted.map(|d| batch.cells[d].read(None)).transpose()? {
                is = &is & &!&crate::in_turn::trues(gone.into(), batch.rows)?;
            }
            let n = is.count_set_bits().min(left);
            found.count += n;
            if counts || n == 0 {
                continue;
            }
            if found.count > MOST {
                rest.sleep();
                return Ok(None);
            }
            let at: Vec<u32> = is.set_indices_u32().take(n).collect();
            found.places.extend(at.iter().map(|&row| (part.place, row as usize)));
            found.rows.push(batch.kept(Kept::At(UInt32Array::from(at)), None)?.whole(read)?);
        }
        Ok(Some(found))
    }
}

/// What a check costs a row, in comparisons (`COMPARED`).
fn cost(c: &Check) -> usize {
    match c {
        Check::Null(..) => 1,
        Check::Any(_, values) | Check::Than(_, _, values) => values.len() * if matches!(values.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) { 4 } else { 1 },
    }
}

/// Which of the rows found (`rows`, at `places`) a newer row of their key hides: one in a newer part of `parts`, or later in
/// the same batch of the log. `names` are the key's columns, which are the first of every part's. None: too many rows to look
/// through.
fn hidden(parts: &[Part], names: &SchemaRef, rows: &RecordBatch, places: &[((u64, usize), usize)]) -> Result<Option<BooleanBuffer>> {
    let key: Vec<&str> = names.fields().iter().map(|f| f.name().as_str()).collect();
    let keys: Vec<ArrayRef> = key.iter().map(|k| rows.column_by_name(k).cloned().context("a key's column is missing")).collect::<Result<_>>()?;
    let ends = bounds(&keys[..1]);
    let mut hidden = vec![false; places.len()];
    let mut looked = 0;
    for part in parts {
        let may = part.overlaps(0, ends.as_ref())?;
        for (b, n) in part.sizes().into_iter().enumerate().filter(|(b, _)| may.as_ref().is_none_or(|may| may.value(*b))) {
            let older = |of: (u64, usize)| of < part.place || (of == part.place && of.0 == LOG);
            let js: Vec<usize> = (0..places.len()).filter(|&j| !hidden[j] && older(places[j].0)).collect();
            if js.is_empty() {
                break;
            }
            looked += n;
            if looked > LOOKED {
                return Ok(None);
            }
            let batch = part.batch(b, key.len()).whole(names)?;
            let last = last_matches(&batch, sorted_by_first(&batch, key[0])?, &key, &keys, &js)?;
            for (j, at) in js.into_iter().zip(last) {
                hidden[j] = at.is_some_and(|at| places[j] != (part.place, at));
            }
        }
    }
    Ok(Some(hidden.into_iter().collect()))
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
        assert!(!may_hold(&file("1", "5"), &[customer(77)]), "77 is past the file's 5: the file holds none");
        assert!(may_hold(&file("1", "100"), &[customer(77)]), "77 lies within 1 to 100");
        assert!(may_hold(&file("77", "77"), &[customer(77)]), "a range's own end is within it");
        assert!(may_hold(&file("x", "y"), &[customer(77)]), "a range that doesn't read as the column's type is asked");
        assert!(may_hold(&file("1", "5"), &[Check::Null("customer".into(), true)]), "a NULL test rules nothing out");
    }

    /// Values of another type than the range's are compared as nothing: `within` says yes.
    #[test]
    fn a_value_that_cannot_be_compared_with_the_range_is_within_it() {
        let text: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec!["b"]));
        assert!(within(&ScalarValue::Int64(Some(1)), &ScalarValue::Int64(Some(5)), &text, 0));
        let five: ArrayRef = Arc::new(Int64Array::from(vec![5]));
        assert!(!within(&ScalarValue::Int64(Some(6)), &ScalarValue::Int64(Some(9)), &five, 0), "5 is below 6");
    }

    /// A look that gave up lets the next askings go to a plan: one, then two, four … `LONGEST` at most; one that answers starts
    /// it over.
    #[test]
    fn a_look_that_gave_up_rests_for_longer_each_time_until_one_answers() {
        let rest = Rest::default();
        let slept = || (0..).take_while(|_| rest.asleep()).count() as u32;
        assert_eq!(slept(), 0, "a new point's first asking is a look");
        for n in [1, 2, 4, 8, 16, 32, LONGEST, LONGEST] {
            rest.sleep();
            assert_eq!(slept(), n);
        }
        rest.wake();
        rest.sleep();
        assert_eq!(slept(), 1, "one that answered starts it over");
    }

    /// The rows of a part of the log that meet the checks: all of them, their number alone, or as many as are enough; and none
    /// where they are more than it answers with.
    #[test]
    fn the_rows_found_are_all_a_number_or_as_many_as_are_enough() {
        let read: SchemaRef = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new("customer", DataType::Int64, true)]));
        let rows = RecordBatch::try_new(read.clone(), vec![Arc::new(Int64Array::from_iter_values((0..9_000).map(|i| i % 3)))]).unwrap();
        let parts = [Part::log(0, &rows, None, &read).unwrap()];
        let of = |checks: &[Check], counts: bool, enough: Option<usize>| Found::of(&parts, &read, checks, counts, enough, &Rest::default()).unwrap();
        let few = of(&[customer(1)], false, Some(5)).unwrap();
        assert_eq!((few.count, few.places.iter().map(|(_, row)| *row).collect::<Vec<_>>()), (5, vec![1, 4, 7, 10, 13]));
        let counted = of(&[customer(1)], true, None).unwrap();
        assert_eq!((counted.count, counted.rows.len()), (3_000, 0), "a count takes no row");
        assert!(of(&[customer(1)], false, None).is_none(), "3,000 rows are a plan's");
        assert_eq!(of(&[customer(7)], false, None).unwrap().count, 0);
    }
}
