//! A GROUP BY view's groups kept by a change's difference, where what stays in them shows (ADR-208, invariant 682).
//!
//! An UPDATE or a DELETE takes rows back from the groups of the views over its table. A count, and a sum of what is never
//! NULL, give them back by themselves (`views::subtracts`). A min, a max, a sum of what may be NULL and a view with no
//! `count(*)` don't always: a row taken back may have held the least value, the only one that wasn't NULL, or been its
//! group's last. Then the group is worked out again from its table (`views::rework`), which reads every row it has: three
//! groups of six million rows took a one-row UPDATE 200 ms. Mostly the row was none of these, and that shows without the table:
//!
//! 1. From the change: a group it also gives a row has one, its sum has a value where such a row gives it one, and its least
//!    value is where it was, or lower, where such a row's is at most what the old rows had.
//! 2. From the view, whose rows of the groups still open are read: they say how many rows are left, whether a sum but the old
//!    rows' part is anything, and whether the least value is less than the old rows' was. A group with no row left is gone: a
//!    marker says so (`RESET`), and nothing of it is read.
//!
//! One group neither of them settles, and the whole change is worked out from the table, as it was. A sum of DOUBLEs is never
//! settled here: what is left of it after a subtraction isn't what adding up the rows left gives.
use crate::store::{Lake, TableMeta, RESET};
use crate::views::View;
use anyhow::{Context, Result};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::kernels::cmp;
use datafusion::arrow::compute::{concat_batches, filter_record_batch, is_not_null, is_null, not, or, take};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, SchemaRef};
use std::collections::HashMap;

/// How a column of a view's partial rows takes back a change's old rows.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Column {
    Key,
    /// Its own part, negated: a count, an average's or a variance's parts.
    Whole,
    /// So does a sum. Where what it adds up may be NULL (true), only while a value is left in its group: else it is NULL, and not 0.
    Sum(bool),
    /// Nothing: a least or a greatest value is what it was while one as low (as high) is left.
    Least,
    Greatest,
}

/// The rows by which `view`'s table (`v`, `meta`) takes a write to `table`, its source or a table its query joins to it whose rows
/// say by themselves which of its rows come and go (`rules_of_change::appends_alone`): the rows the write took (`old`) and gave
/// (`new`), whole, and nothing else written with them. The new rows' part, the old rows' taken back, and a marker for each group
/// that has none left. None where a group of it may have to be worked out from its table. (Under the lake's lock, as
/// `views::rework` is: the view's rows are read as of the newest commit, and none comes between that takes rows back.) With None
/// the partial rows of the old rows and of the new, where they were worked out: their keys are the groups to work out (`rework`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rows(lake: &Lake, view: &str, v: &View, meta: &TableMeta, table: &str, old: &[RecordBatch], new: &[RecordBatch]) -> Result<(Option<RecordBatch>, Vec<RecordBatch>)> {
    let Some(columns) = takes(v, meta)? else { return Ok((None, vec![])) };
    let was = crate::views::partial_rows(lake, v, meta, table, old).await?;
    let came = crate::views::partial_rows(lake, v, meta, table, new).await?;
    let part = match crate::views::too_large(std::slice::from_ref(&was), meta) {
        true => None,
        false => shown(lake, view, v, meta, &columns, &was, &came).await?,
    };
    Ok((part, vec![was, came]))
}

/// `rows` of a change whose old rows' partial rows are `was` and whose new ones' are `came`, where they and the view's own rows show it.
async fn shown(lake: &Lake, view: &str, v: &View, meta: &TableMeta, columns: &[Column], was: &RecordBatch, came: &RecordBatch) -> Result<Option<RecordBatch>> {
    let schema = was.schema();
    let counted = meta.merge.iter().find(|(_, f)| *f == "count").map(|(c, _)| schema.index_of(c)).transpose()?; // (`query::live`'s)
    let there = beside(meta, was, came)?;
    let given = is_not_null(&there)?;
    let mut settled = match counted {
        Some(_) => BooleanArray::from(vec![true; was.num_rows()]),
        None => given,
    };
    for (i, c) in columns.iter().enumerate() {
        if let Some(told) = by_the_change(*c, was.column(i), &take(came.column(i), &there, None)?)? {
            settled = and(&settled, &told)?;
        }
    }
    let open = not(&settled)?;
    if open.true_count() == 0 {
        return parted(meta, columns, was, came);
    }
    // (a view still being filled doesn't hold the old rows' part yet, and in a transaction it is read as its statements see it)
    if crate::txn::open() || crate::views::unfilled(lake, view, v).await? {
        return Ok(None);
    }
    let asked = filter_record_batch(was, &open)?;
    let (at, scope) = crate::views::own_work(lake);
    let held = crate::rerun::parts_of(lake, view, meta, keys_of(meta, &asked)?, at, &scope).await?;
    let place = beside(meta, &asked, &held)?;
    if place.null_count() > 0 {
        return Ok(None); // (a group the view's rows don't show)
    }
    let came_there = beside(meta, &asked, came)?;
    let gone = match counted {
        Some(c) => {
            let (now, back, more) = (take(held.column(c), &place, None)?, asked.column(c), take(came.column(c), &came_there, None)?);
            let (now, back, more) = (now.as_primitive::<Int64Type>(), back.as_primitive::<Int64Type>(), more.as_primitive::<Int64Type>());
            let left: Vec<i64> = (0..asked.num_rows()).map(|i| now.value(i) - back.value(i) + if more.is_null(i) { 0 } else { more.value(i) }).collect();
            if left.iter().any(|n| *n < 0) {
                return Ok(None);
            }
            BooleanArray::from(left.iter().map(|n| *n == 0).collect::<Vec<_>>())
        }
        None => BooleanArray::from(vec![false; asked.num_rows()]),
    };
    // (settled: every column of it, and, with no count(*), one that says a row is left)
    let (mut all, mut rests) = (BooleanArray::from(vec![true; asked.num_rows()]), match counted {
        Some(_) => BooleanArray::from(vec![true; asked.num_rows()]),
        None => is_not_null(&came_there)?,
    });
    for (i, c) in columns.iter().enumerate() {
        let (back, now) = (asked.column(i), take(held.column(i), &place, None)?);
        let Some(left) = by_the_view(*c, back, &now)? else { continue };
        rests = or(&rests, &left)?;
        if let Some(told) = by_the_change(*c, back, &take(came.column(i), &came_there, None)?)? {
            all = and(&all, &or(&told, &left)?)?;
        }
    }
    let settled = or(&gone, &and(&all, &rests)?)?;
    if settled.true_count() < asked.num_rows() || (gone.true_count() > 0 && !meta.resets) {
        return Ok(None);
    }
    if gone.true_count() == 0 {
        return parted(meta, columns, was, came);
    }
    let marks = crate::views::markers(meta, &keys_of(meta, &filter_record_batch(&asked, &gone)?)?, at)?;
    let lost = {
        let (mut lost, mut each) = (vec![false; was.num_rows()], gone.iter());
        for i in (0..was.num_rows()).filter(|i| open.value(*i)) {
            lost[i] = each.next().flatten().unwrap_or(false);
        }
        BooleanArray::from(lost)
    };
    let Some(rest) = parted(meta, columns, &filter_record_batch(was, &not(&lost)?)?, came)? else { return Ok(None) };
    Ok(Some(concat_batches(&marks.schema(), &[marks.clone(), crate::query::conform(&rest, &marks.schema())?])?))
}

/// How each column of the partial rows of the view `v` (`meta`: its table) takes rows back: None where one can't here (a sum of
/// DOUBLEs, which rounds; an unsigned one, which can't go below 0; a sketch; a least value of a type with an order of its own,
/// as an interval's), or where the view keeps each group once or checks its rows.
pub(crate) fn takes(v: &View, meta: &TableMeta) -> Result<Option<Vec<Column>>> {
    use DataType::*;
    if v.once.is_some() || !v.expect.is_empty() {
        return Ok(None);
    }
    let ordered = |f: &Field| {
        !crate::sql_order::keyed(f) && matches!(f.data_type(), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float32 | Float64 | Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..)
            | Boolean | Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(..) | Utf8 | LargeUtf8 | Utf8View)
    };
    let exact = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64 | Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..));
    Ok(meta.typed_schema()?.fields().iter().map(|f| Some(match meta.merge.get(f.name()).map(String::as_str) {
        None if meta.key.contains(f.name()) => Column::Key,
        Some("count") if *f.data_type() == Int64 => Column::Whole,
        Some("sum") if exact(f.data_type()) => Column::Sum(meta.null_sums),
        Some(k) if [crate::fvar::MEAN_PARTS, crate::fvar::VAR_PARTS].contains(&k) => Column::Whole,
        Some("min") if ordered(f) => Column::Least,
        Some("max") if ordered(f) => Column::Greatest,
        _ => return None,
    })).collect())
}

/// `a AND b`, for columns with no NULLs.
fn and(a: &BooleanArray, b: &BooleanArray) -> Result<BooleanArray> { Ok(datafusion::arrow::compute::and(a, b)?) }

/// `is`, with a NULL as false.
fn surely(is: BooleanArray) -> BooleanArray {
    match is.null_count() {
        0 => is,
        _ => datafusion::arrow::compute::prep_null_mask_filter(&is),
    }
}

/// Is a DOUBLE a NaN, whose place among the others depends on who sorts them? No other type has one.
fn a_number(a: &ArrayRef) -> BooleanArray {
    use datafusion::arrow::datatypes::{Float32Type, Float64Type};
    match a.data_type() {
        DataType::Float32 => surely(BooleanArray::from_unary(a.as_primitive::<Float32Type>(), |x| !x.is_nan())),
        DataType::Float64 => surely(BooleanArray::from_unary(a.as_primitive::<Float64Type>(), |x| !x.is_nan())),
        _ => BooleanArray::from(vec![true; a.len()]),
    }
}

/// Which groups' column `c` the change settles: its old rows gave it nothing, or its new rows give it a value that stands for
/// theirs. `old` and `new`: their parts, side by side. None: a column that needs no proof.
fn by_the_change(c: Column, old: &ArrayRef, new: &ArrayRef) -> Result<Option<BooleanArray>> {
    let stands = match c {
        Column::Key | Column::Whole | Column::Sum(false) => return Ok(None),
        Column::Sum(true) => is_not_null(new)?,
        Column::Least => and(&surely(cmp::lt_eq(new, old)?), &and(&a_number(new), &a_number(old))?)?,
        Column::Greatest => and(&surely(cmp::gt_eq(new, old)?), &and(&a_number(new), &a_number(old))?)?,
    };
    Ok(Some(or(&is_null(old)?, &stands)?))
}

/// Which groups' column `c`, as the view has it (`now`), shows a row that isn't among the change's old ones (whose part is
/// `old`): a sum that isn't theirs, a value less than their least, or any where they gave it none. None: a column that shows none.
fn by_the_view(c: Column, old: &ArrayRef, now: &ArrayRef) -> Result<Option<BooleanArray>> {
    let other = match c {
        Column::Key | Column::Whole => return Ok(None),
        Column::Sum(_) => surely(cmp::neq(now, old)?),
        Column::Least => and(&surely(cmp::lt(now, old)?), &and(&a_number(now), &a_number(old))?)?,
        Column::Greatest => and(&surely(cmp::gt(now, old)?), &and(&a_number(now), &a_number(old))?)?,
    };
    Ok(Some(and(&is_not_null(now)?, &or(&is_null(old)?, &other)?)?))
}

/// `rows`' key columns, in the table's order.
fn keys_of(meta: &TableMeta, rows: &RecordBatch) -> Result<RecordBatch> {
    let at = meta.key.iter().map(|k| rows.schema().index_of(k)).collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows.project(&at)?)
}

/// Where in `there` each group of `rows` is, NULL where it isn't: both hold a group once, in the table's columns.
fn beside(meta: &TableMeta, rows: &RecordBatch, there: &RecordBatch) -> Result<UInt32Array> {
    let keys = |b: &RecordBatch| crate::views::group_bytes(&meta.typed_rows(keys_of(meta, b)?)?);
    let (rows, there) = (keys(rows)?, keys(there)?);
    let found: HashMap<Vec<u8>, u32> = there.into_iter().zip(0..).collect();
    Ok(rows.iter().map(|k| found.get(k).copied()).collect())
}

/// The part `came`, and `was` taken back: a sum and a count negated, a least and a greatest value none. None where a number has no
/// negative.
fn parted(meta: &TableMeta, columns: &[Column], was: &RecordBatch, came: &RecordBatch) -> Result<Option<RecordBatch>> {
    let schema: SchemaRef = was.schema();
    let Ok(back) = crate::views::negated(was, meta) else { return Ok(None) }; // (the least BIGINT has no negative)
    let back = back.columns().iter().zip(columns).map(|(a, c)| match c {
        Column::Least | Column::Greatest => new_null_array(a.data_type(), a.len()),
        _ => a.clone(),
    }).collect();
    Ok(Some(concat_batches(&schema, &[came.clone(), RecordBatch::try_new(schema.clone(), back)?]).context("a change's part of a view")?))
}
