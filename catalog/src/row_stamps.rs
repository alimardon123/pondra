//! System columns: every row's identity and history, as Postgres's `ctid` and `xmin`, Delta's row
//! tracking and Iceberg v3's row lineage give theirs.
//!
//! - `_row_id`: which row it is, from its INSERT on. An UPDATE or MERGE keeps it; a new row — an
//!   INSERT, and an upsert that replaces a keyed table's row — gets a new one.
//! - `_version`: the commit that wrote this version of the row (a lake-wide sequence number).
//! - `_created_at`, `_updated_at`: when its first version and this one were committed.
//!
//! `SELECT *` leaves them out; a query that names one gets them (`SELECT _row_id, * FROM t`).
//!
//! Where they come from: the node that packs a row into the log stamps its `_row_id` from a block
//! it reserved from the leader (`(block << 32) + n`: `Ids`; blocks count on their own, not with
//! the commits: ADR-029 §11), and so does a bulk INSERT as it writes its files. `_version` and
//! the times are the commit's: a log row's are its segment's, read off the catalog (`derive`);
//! tiering writes all four into the Parquet files, and a bulk INSERT writes the commit number and
//! time it reserved. Another engine's file has none: its lineage gives them (`store::Lineage`).
use crate::store::{Lineage, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::sync::Arc;
use crate::text::{CREATED, ROW_ID, UPDATED, VERSION};

pub fn time() -> DataType { DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())) }

/// The system columns, as a table's columns list them (name, type).
pub fn columns() -> Vec<(String, String)> {
    let ts = crate::answer::type_name(&time());
    vec![(ROW_ID.into(), "Int64".into()), (VERSION.into(), "Int64".into()), (CREATED.into(), ts.clone()), (UPDATED.into(), ts)]
}

/// The table with its system columns too. A merge table (a view's GROUP BY) combines them per
/// key: its first row and first commit, its last commit.
pub fn with_sys(meta: &TableMeta) -> TableMeta {
    let mut m = meta.clone();
    if m.columns().any(|(c, _)| c == ROW_ID) {
        return m;
    }
    m.append_columns(columns());
    if !m.merge.is_empty() {
        for (c, f) in [(ROW_ID, "min"), (CREATED, "min"), (VERSION, "max"), (UPDATED, "max")] {
            m.merge.insert(c.into(), f.into());
        }
    }
    m
}

/// Can a file (or manifest) with these column ranges hold one of the rows `dead` names — sorted
/// (`_row_id`, `_version`) pairs? By its `_row_id` and `_version` ranges; yes if it has none.
pub fn holds(dead: &[(i64, i64)], ranged: &dyn crate::bounds::Ranged) -> bool {
    match (ranged.longs(ROW_ID), ranged.longs(VERSION)) {
        (Some((lo, hi)), Some((vlo, vhi))) => dead[dead.partition_point(|d| d.0 < lo)..].iter().take_while(|d| d.0 <= hi).any(|d| (vlo..=vhi).contains(&d.1)),
        _ => true,
    }
}

// (A process's block of row ids is the catalog's, `store::Ids`: the log stamps a commit's rows with them.)

/// A bulk INSERT's rows with their system columns: ids from `first` on, the commit number and
/// time the writer reserved (`log::To::reserve`).
pub fn stamp_new(b: &RecordBatch, first: i64, crate::log::Reserved { version: n, ms, .. }: crate::log::Reserved) -> Result<RecordBatch> {
    let rows = b.num_rows();
    let at = || -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![(ms * 1000) as i64; rows]).with_timezone("UTC")) };
    let b = set(b, ROW_ID, Arc::new(Int64Array::from_iter_values(first..first + rows as i64)))?;
    let b = set(&b, VERSION, Arc::new(Int64Array::from(vec![n as i64; rows])))?;
    let b = set(&b, CREATED, at())?;
    set(&b, UPDATED, at())
}

/// A stream of a bulk INSERT's rows, stamped (`stamp_new`); `next` counts the rows its streams
/// have taken so far (they share the reservation).
pub fn stamp_stream(rows: datafusion::execution::SendableRecordBatchStream, next: Arc<std::sync::atomic::AtomicU64>, reserved: crate::log::Reserved) -> Result<datafusion::execution::SendableRecordBatchStream> {
    use futures::StreamExt;
    let mut fields = rows.schema().fields().to_vec();
    fields.extend(columns().iter().map(|(n, t)| Arc::new(Field::new(n, crate::answer::dtype(t).expect("a type"), true))));
    let schema = Arc::new(Schema::new(fields));
    let stamped = rows.map(move |b| {
        let b = b?;
        let at = next.fetch_add(b.num_rows() as u64, std::sync::atomic::Ordering::Relaxed);
        if at + b.num_rows() as u64 > 1 << 32 {
            return Err(datafusion::error::DataFusionError::Execution("an INSERT of more than 4,294,967,296 rows: split it in two".into()));
        }
        stamp_new(&b, ((reserved.block << 32) + at) as i64, reserved).map_err(|e| datafusion::error::DataFusionError::External(e.into()))
    });
    Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, stamped)))
}

/// `b` with a `_row_id` for every row: the ids it carries (an UPDATE's keep their row's), and new
/// ones from `first` for the rest.
pub fn stamp(b: &RecordBatch, first: i64) -> Result<RecordBatch> {
    let fresh = || Int64Array::from_iter_values(first..first + b.num_rows() as i64);
    let ids: ArrayRef = match b.column_by_name(ROW_ID) {
        Some(c) if c.null_count() == 0 => return Ok(b.clone()),
        Some(c) => {
            let old = datafusion::arrow::compute::cast(c, &DataType::Int64)?;
            Arc::new(old.as_primitive::<Int64Type>().iter().zip(fresh().iter()).map(|(o, f)| o.or(f)).collect::<Int64Array>())
        }
        None => Arc::new(fresh()),
    };
    set(b, ROW_ID, ids)
}

/// Where a batch whose `_row_id`s run on from one keeps just the first (`compact`).
const FIRST: &str = "pondra.first_row_id";

/// A batch as the log keeps it: `_row_id`s that run on from one — fresh ones, as `stamp` gives —
/// become that one number in the schema's metadata, so rows cost no more to write than before
/// they had ids (a column of them took a third off ingest: ZSTD). Carried ids, an UPDATE's, stay a
/// column. Reading the log puts the column back (`expand`).
pub fn compact(b: &RecordBatch) -> Result<RecordBatch> {
    let Some((i, _)) = b.schema().column_with_name(ROW_ID) else { return Ok(b.clone()) };
    let ids = b.column(i).as_primitive_opt::<Int64Type>().filter(|c| c.null_count() == 0 && !c.is_empty());
    let Some(ids) = ids.filter(|c| c.values().windows(2).all(|w| w[1] == w[0] + 1)) else { return Ok(b.clone()) };
    let first = ids.value(0);
    let keep: Vec<usize> = (0..b.num_columns()).filter(|&j| j != i).collect();
    let b = b.project(&keep)?;
    let mut meta = b.schema().metadata().clone();
    meta.insert(FIRST.into(), first.to_string());
    let schema = Arc::new(Schema::new_with_metadata(b.schema().fields().clone(), meta));
    Ok(b.with_schema(schema)?)
}

/// A batch as the log kept it, as it was: the `_row_id` column back (`compact`), the metadata gone. `skip`: the rows of
/// the same logged batch before this one. A big batch is logged in row slices (`log::encode_ipc`), each under the stream's
/// one schema and so the one first id: its ids run on across the slices (`log::decode_part`).
pub fn expand(b: RecordBatch, skip: i64) -> Result<RecordBatch> {
    let Some(first) = b.schema().metadata().get(FIRST).and_then(|f| f.parse::<i64>().ok()) else { return Ok(b) };
    let first = first + skip;
    let b = RecordBatch::try_new(Arc::new(Schema::new(b.schema().fields().clone())), b.columns().to_vec())?;
    set(&b, ROW_ID, Arc::new(Int64Array::from_iter_values(first..first + b.num_rows() as i64)))
}

/// A log segment's rows with a `_row_id` each: as stamped, else from their place in the log, `(segment << 32) + position` (rows
/// that another database's INSERT sent, and those logged before round 19). `pos`: the segment's rows before these.
pub fn identified(b: &RecordBatch, seg: u64, pos: u64) -> Result<RecordBatch> {
    let place = |i: usize| ((seg << 32) + pos + i as u64) as i64;
    // (a column the rows carry whole is kept as it is: no pass over it)
    let ids: ArrayRef = match b.column_by_name(ROW_ID).map(|c| datafusion::arrow::compute::cast(c, &DataType::Int64)).transpose()? {
        Some(c) if c.null_count() == 0 => c,
        Some(c) => Arc::new(c.as_primitive::<Int64Type>().iter().enumerate().map(|(i, v)| v.or(Some(place(i)))).collect::<Int64Array>()),
        None => Arc::new(Int64Array::from_iter_values((0..b.num_rows()).map(place))),
    };
    set(b, ROW_ID, ids)
}

/// A log segment's rows with their system columns: `_row_id` (`identified`), `_version` the segment,
/// the times its commit's (`_created_at` kept where the row carries it: an UPDATE's).
pub fn derive(b: &RecordBatch, seg: u64, pos: u64, ms: u64) -> Result<RecordBatch> {
    let n = b.num_rows();
    let us = (ms * 1000) as i64;
    let keep = |name: &str, dt: &DataType| b.column_by_name(name).map(|c| datafusion::arrow::compute::cast(c, dt)).transpose();
    let now: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![us; n]).with_timezone("UTC")); // (created and updated alike: one array)
    let created: ArrayRef = match keep(CREATED, &time())? {
        Some(c) if c.null_count() == 0 => c,
        Some(c) => Arc::new(c.as_primitive::<TimestampMicrosecondType>().iter().map(|v| v.or(Some(us))).collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
        None => now.clone(),
    };
    // (a version the rows carry whole is theirs: a view's filling keeps its source rows', so a
    // later change of one names the view's row too; everything else gets its segment's)
    let version: ArrayRef = match keep(VERSION, &DataType::Int64)? {
        Some(c) if c.null_count() == 0 => c,
        _ => Arc::new(Int64Array::from(vec![seg as i64; n])),
    };
    let b = set(&identified(b, seg, pos)?, VERSION, version)?;
    let b = set(&b, CREATED, created)?;
    set(&b, UPDATED, now)
}

/// Rows as of the commit `seg` (at `ms`) that changed them: its `_version` and `_updated_at`
/// (the change feed's old versions of another engine's change: `change::feed`).
pub fn at_commit(b: &RecordBatch, seg: u64, ms: u64) -> Result<RecordBatch> {
    let n = b.num_rows();
    let b = set(b, VERSION, Arc::new(Int64Array::from(vec![seg as i64; n])))?;
    set(&b, UPDATED, Arc::new(TimestampMicrosecondArray::from(vec![(ms * 1000) as i64; n]).with_timezone("UTC")))
}

/// `b` with column `name` set to `values` (replaced if it has one, else added at the end).
fn set(b: &RecordBatch, name: &str, values: ArrayRef) -> Result<RecordBatch> {
    let (mut fields, mut cols): (Vec<_>, Vec<_>) = (b.schema().fields().to_vec(), b.columns().to_vec());
    let field = Arc::new(Field::new(name, values.data_type().clone(), true));
    match b.schema().column_with_name(name) { // (not `index_of`, whose miss formats an error to throw away)
        Some((i, _)) => (fields[i], cols[i]) = (field, values),
        None => {
            fields.push(field);
            cols.push(values);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, b.schema().metadata().clone())), cols)?)
}

/// The system columns' ranges a file's lineage gives (a purge finds changed rows by them).
pub fn system_stats(l: &Lineage, rows: u64) -> crate::bounds::Values {
    let at = ScalarValue::TimestampMicrosecond(Some(l.ms as i64 * 1000), Some("UTC".into()));
    let (version, last) = (ScalarValue::Int64(Some(l.version as i64)), l.first + rows.saturating_sub(1) as i64);
    [
        (crate::text::ROW_ID, (ScalarValue::Int64(Some(l.first)), ScalarValue::Int64(Some(last)))),
        (crate::text::VERSION, (version.clone(), version)),
        (crate::text::CREATED, (at.clone(), at.clone())),
        (crate::text::UPDATED, (at.clone(), at)),
    ]
    .into_iter()
    .map(|(c, r)| (c.to_string(), r))
    .collect()
}
