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
use crate::store::TableMeta;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::record_batch::RecordBatch;
use std::borrow::Cow;
use std::sync::Arc;
use crate::text::{CREATED, NAMES, ROW_ID, UPDATED, VERSION};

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

/// Does `sql` name a system column? A word match, for an error's text (`App::query`); a statement's are its names
/// (`mentioned::columns`).
pub fn mentioned(sql: &str) -> bool {
    sql.to_lowercase().split(|c: char| !(c.is_alphanumeric() || c == '_')).any(|w| NAMES.contains(&w))
}

/// SQL as a node plans it: each ASOF JOIN as the LEFT JOIN that carries its marker (`asof::as_of`), and `*` without the
/// system columns (`hide`).
pub fn planned(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    Ok(match crate::asof::as_of(sql)? {
        Cow::Borrowed(s) => hide(s), // (and `*` without the system columns)
        Cow::Owned(s) => Cow::Owned(hide(&s).into_owned()),
    })
}

/// `*` without the system columns, in a query that names one (so they are in its tables):
/// `SELECT *, _row_id FROM t` shows the table's columns and `_row_id` once. Only a SELECT from one
/// table is rewritten; over a join, `*` shows each table's system columns too.
/// A keyed table's `_deleted` too, which reads leave out unless a query names it
/// (`query::named`): `SELECT *, _deleted FROM t` shows it once.
pub fn hide(sql: &str) -> Cow<'_, str> {
    let (system, deleted) = crate::mentioned::columns(sql); // (as the session gives the tables theirs: `query::session_reading`)
    if !system && !deleted {
        return Cow::Borrowed(sql);
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Cow::Borrowed(sql) }; // (the front's, or a look's: `parsed.rs`)
    match hide_tree(&mut stmts, system, deleted) {
        true => Cow::Owned(crate::text::text_kept(stmts)), // (kept as its parse: the engine plans from it, `parsed::keep`)
        false => Cow::Borrowed(sql),
    }
}

/// `hide` over a parse whose text names a system column (`system`) or `_deleted` (`mentioned::columns`): whether it
/// changed it.
fn hide_tree(stmts: &mut Vec<datafusion::sql::sqlparser::ast::Statement>, system: bool, deleted: bool) -> bool {
    use datafusion::sql::sqlparser::ast::*;
    use std::ops::ControlFlow;
    struct Hide {
        ctes: Vec<String>,
        changed: bool,
        names: Vec<&'static str>,
    }
    impl VisitorMut for Hide {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            self.ctes.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| c.alias.name.value.to_lowercase()));
            let SetExpr::Select(s) = q.body.as_mut() else { return ControlFlow::Continue(()) };
            let [TableWithJoins { relation: TableFactor::Table { name, .. }, joins }] = &s.from[..] else { return ControlFlow::Continue(()) };
            let cte = name.0.len() == 1 && name.0[0].as_ident().is_some_and(|i| self.ctes.contains(&i.value.to_lowercase()));
            if !joins.is_empty() || cte {
                return ControlFlow::Continue(());
            }
            for item in &mut s.projection {
                let (SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)) = item else { continue };
                if o.opt_exclude.is_none() && o.opt_except.is_none() {
                    o.opt_exclude = Some(ExcludeSelectItem::Multiple(self.names.iter().map(|n| ObjectName::from(vec![Ident::new(*n)])).collect()));
                    self.changed = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let names = NAMES.iter().copied().filter(|_| system).chain(deleted.then_some("_deleted")).collect();
    let mut v = Hide { ctes: vec![], changed: false, names };
    let _ = crate::walk::visit_mut(stmts, &mut v);
    v.changed
}

/// `planned` over the front's statement (phase 6, step 8), as a tree: the front's, or where it made none its text's parse
/// (`parsed::shared`, made once), rewritten as `planned` rewrites a text (each ASOF JOIN as its LEFT JOIN; `*` without the
/// system columns where `hide`, which `App::query_front`'s second try leaves out) and printed once, for what reads its
/// text (its history, the nodes a spread query is sent to). The tree goes down as a value: its print is kept as no
/// text's parse, so nothing finds the tree by it. A tree whose print has a fix for the reader (`- -3` as `-(-3)`: it
/// parses back to another tree) goes down as its text alone, which is parsed, as the nodes it is sent to parse it. With
/// nothing to rewrite, the statement as it came (a text the parser doesn't take too: the planner says its own words).
pub fn planned_front(front: &crate::front::Expanded, hide: bool) -> anyhow::Result<crate::front::Expanded> {
    let (system, deleted) = crate::mentioned::columns(&front.text);
    let (asof, hide) = (crate::asof::asked(&front.text), hide && (system || deleted));
    // (a front with no tree: its places `Lost`, as `planned`'s text had them; read by nothing below, which has the front's own)
    let sent = if front.tree.is_some() { front.sent } else { crate::codes::Places::Lost };
    if !asof && !hide {
        return Ok(crate::front::Expanded { sent, ..front.clone() });
    }
    // (a text past `parsed::LONGEST` that the front didn't parse: its parse held no longer than this rewrite, as
    // `parsed::keep` holds none, and the text goes down alone, parsed again by its plan, as before)
    let long = front.tree.is_none() && front.text.len() > crate::parsed::LONGEST;
    let tree = front.tree.clone().unwrap_or_else(|| crate::parsed::shared(&front.text));
    let Ok(stmts) = &*tree else { return Ok(crate::front::Expanded { sent, ..front.clone() }) };
    let mut stmts = stmts.clone();
    let changed = (asof && crate::asof::as_of_tree(&mut stmts)?) | (hide && hide_tree(&mut stmts, system, deleted));
    Ok(match changed {
        true => {
            let (text, itself) = crate::text::text_held(&stmts); // (held to its print, as `text_kept` holds a tree it keeps)
            let tree = (itself && !long).then(|| Arc::new(Ok(stmts)));
            crate::front::Expanded { text, tree, sent: sent.and(crate::codes::Places::Tree) }
        }
        false => crate::front::Expanded { text: front.text.clone(), tree: (!long).then_some(tree), sent }, // (its parse goes down all the same: none is made again)
    })
}

/// The table holding a table's replaced rows (`{t}$deleted`, with UPDATE, DELETE and MERGE on an
/// append table): the lake's own, never listed or queried by name. (`$`: no name a user gives
/// has one, and object stores take it as it is.)
pub fn deleted(table: &str) -> String { format!("{table}$deleted") }

pub fn hidden(table: &str) -> bool { table.contains('$') }

/// The name a `CREATE OR REPLACE TABLE` builds its new table under while the statement runs, until
/// `replace::replace` puts it in the old one's place (`$`: a name no user gives, as with `deleted`). It
/// depends on the job, so a statement's retry finds the table its first try made.
pub fn staged(table: &str, job: &str) -> String { format!("{table}$new-{}", &crate::users::sha256(job)[..8]) }

/// A staged table a transaction's CREATE TABLE … AS made (step 10, T8: `txn::made_as`), by its `made_by`: its job is the
/// transaction's (`txn:…`), never a statement's. Its COMMIT renames it to the name the transaction gave it
/// (`ddl::renamable`), and it is given a folder of its own (`write::table_def`), not the live table's a replace's takes.
pub fn staged_in_txn(name: &str, made_by: Option<&str>) -> bool { staged_for(name).is_some() && made_by.is_some_and(|m| m.starts_with("txn:")) }

pub use crate::text::staged_for; // (the table a staged name is for: `text.rs`, where the catalog reads it too)

/// Is a staged table left behind (a node died between its define and its replace) and old enough to
/// let go? `made_ms` is when it was made; a replace takes seconds, so `secs` (PONDRA_STAGED_SECS) is
/// far past any statement still running.
pub fn stale_staged(name: &str, made_ms: u64, now_ms: u64, ms: u64) -> bool {
    staged_for(name).is_some() && now_ms.saturating_sub(made_ms) >= ms
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `planned` writes, `*` without the system columns or an ASOF JOIN as the LEFT JOIN that carries its marker, is
    /// kept as its parse (`text::text_kept`): the engine plans from that tree and parses the text no more (step 8, 9c).
    #[test]
    fn a_planned_text_is_kept_as_its_parse() {
        crate::context::sync_scope(|| for sql in ["SELECT *, _row_id FROM t", "SELECT * FROM t WHERE _deleted", "SELECT * FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym"] {
            let out = planned(sql).unwrap();
            assert_ne!(out, sql, "rewritten");
            let kept = crate::parsed::already(&out).unwrap_or_else(|| panic!("not kept: {out}"));
            let stmts = kept.as_ref().as_ref().unwrap();
            assert_eq!(stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join(";\n"), out, "kept as what it prints");
        });
        assert!(matches!(planned("SELECT * FROM t").unwrap(), Cow::Borrowed(_)), "nothing to do: as written");
    }

    /// A door's query is rewritten as a tree (`planned_front`, step 8 phase 6): the front's, or with none its text's parse,
    /// made once. The tree it hands on is its print's parse (what the one-parse check holds its plan to), and the print is
    /// kept as no text's parse: nothing finds the tree by its text, its plan and what it names take it as a value. The
    /// second try (`hide` false) rewrites only its ASOF JOIN.
    #[test]
    fn a_doors_query_is_rewritten_as_a_tree_and_handed_on() {
        use crate::front::Expanded;
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let asof = "SELECT * FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym";
        crate::context::sync_scope(|| for sql in ["SELECT *, _row_id FROM t", "SELECT * FROM t WHERE _deleted", asof] {
            let fronts = Expanded { text: sql.into(), tree: Some(Arc::new(crate::parsed::generic(sql))), sent: crate::codes::Places::Sent };
            let out = planned_front(&Expanded::of_text(sql.into()), true).unwrap();
            assert!(crate::parsed::already(&out.text).is_none(), "its print is no text's parse: {}", out.text);
            let Some(Ok(stmts)) = out.tree.as_deref() else { panic!("a tree handed on: {sql}") };
            assert_eq!(Parser::parse_sql(&GenericDialect {}, &out.text).map(crate::parsed::signed_all).as_ref(), Ok(stmts), "its print's parse");
            let theirs = planned_front(&fronts, true).unwrap();
            assert_eq!((&theirs.text, theirs.tree.as_deref()), (&out.text, out.tree.as_deref()), "the front's tree, rewritten alike");
            assert_eq!(out.text, planned(sql).unwrap(), "as `planned` writes the text");
        });
        crate::context::sync_scope(|| {
            let again = planned_front(&Expanded::of_text("SELECT *, _row_id FROM t".into()), false).unwrap();
            assert!(again.tree.is_none() && again.text == "SELECT *, _row_id FROM t", "the second try: `*` as written");
            assert_eq!(planned_front(&Expanded::of_text(asof.into()), false).unwrap().text, crate::asof::as_of(asof).unwrap(), "its ASOF JOIN only");
            let plain = planned_front(&Expanded::of_text("SELECT * FROM t".into()), true).unwrap();
            assert!(plain.tree.is_none() && crate::parsed::already("SELECT * FROM t").is_none(), "nothing to rewrite: not parsed here");
        });
    }

    #[test]
    fn staged_names_are_per_job_and_read_back() {
        let a = staged("s.t", "job-1");
        assert_eq!(a, staged("s.t", "job-1"), "a retry finds its own staged table");
        assert_ne!(a, staged("s.t", "job-2"));
        assert_eq!(staged_for(&a), Some("s.t"));
        assert_eq!(staged_for("t"), None);
        assert_eq!(staged_for("t$new-zz"), None, "eight hex digits, as `staged` makes them");
        assert_eq!(staged_for("t$deleted"), None);
    }

    #[test]
    fn a_staged_table_is_stale_only_past_its_time() {
        let name = staged("t", "job-1");
        assert!(!stale_staged(&name, 1_000, 1_000 + 86_399_999, 86_400_000));
        assert!(stale_staged(&name, 1_000, 1_000 + 86_400_000, 86_400_000));
        assert!(!stale_staged("t", 0, u64::MAX, 86_400_000), "a table that isn't staged is never stale");
    }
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

/// A log segment's rows with their system columns: `_row_id` as stamped (rows logged before
/// round 19: from their place in the log, `(segment << 32) + position`), `_version` the segment,
/// the times its commit's (`_created_at` kept where the row carries it: an UPDATE's).
pub fn derive(b: &RecordBatch, seg: u64, pos: u64, ms: u64) -> Result<RecordBatch> {
    let n = b.num_rows();
    let us = (ms * 1000) as i64;
    let keep = |name: &str, dt: &DataType| b.column_by_name(name).map(|c| datafusion::arrow::compute::cast(c, dt)).transpose();
    // (a column the rows carry whole is kept as it is: no pass over it)
    let ids: ArrayRef = match keep(ROW_ID, &DataType::Int64)? {
        Some(c) if c.null_count() == 0 => c,
        Some(c) => Arc::new(c.as_primitive::<Int64Type>().iter().enumerate().map(|(i, v)| v.or(Some(((seg << 32) + pos + i as u64) as i64))).collect::<Int64Array>()),
        None => Arc::new(Int64Array::from_iter_values((0..n as i64).map(|i| ((seg << 32) + pos) as i64 + i))),
    };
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
    let b = set(b, ROW_ID, ids)?;
    let b = set(&b, VERSION, version)?;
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
