//! `pondra.usage` (step 12, beside `pondra.lineage`): how much each table and view is used, from the history kept
//! (`pondra.history`, `PONDRA_HISTORY_DAYS`): how many statements read it (queries and writes, not DDL) and wrote it (DML,
//! and CREATE TABLE … AS), by how many users, when last, and who reads it most. Every table and view its asker may read has a row, one nobody used with 0, so an unused object shows.
//! `since` is when the oldest statement the history keeps (to the asker) ran, failed ones included: the counts cover from
//! then on, so a 0 reads as "not since then", never as "never": history keeps a
//! week by default, and none with `PONDRA_HISTORY=off`, where `since` is null.
//! The counts are of the statements `pondra.history` shows the asker: everyone's to a superuser, else the asker's own.
use pondra_base::sorts::Sorts;
use crate::rights::Scope;
use crate::store::Lake;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use std::collections::BTreeMap;
use std::sync::Arc;

/// How many readers `top_readers` names.
const TOP: usize = 5;

/// Does `sql` name `pondra.usage`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "usage") }

/// One object's use.
#[derive(Default)]
struct Used {
    kind: &'static str,
    reads: i64,
    last_read: Option<i64>,
    by: Vec<(String, i64)>, // (each reader's statements)
    writes: i64,
    last_write: Option<i64>,
}

/// `pondra.usage` as `scope` may read it: a row per table and view `ddl::listed_for` lists to it, with the history's counts
/// (`history`, the table `pondra.history` is for this scope, when there is one).
pub(crate) async fn table(lake: &Lake, ctx: &datafusion::prelude::SessionContext, history: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    let me = crate::naming::lake_name(lake);
    let mut all: BTreeMap<String, Used> = BTreeMap::new();
    let mut since = None;
    for o in Box::pin(crate::ddl::listed_for(lake, scope)).await? { // (boxed, as the history's counts: big futures)
        let local = crate::text::join(&o.schema, &o.name);
        let name = if o.lake == me { local } else { format!("{}.{}.{}", o.lake, o.schema, o.name) }; // (another lake's, as the history names it)
        all.entry(name).or_insert_with(|| Used { kind: o.kind, ..Used::default() });
    }
    if let Some(history) = history {
        since = Box::pin(oldest(ctx, history.clone())).await?;
        let (reads, writes) = Box::pin(counted(ctx, history)).await?;
        for (name, user, n, at) in reads {
            if let Some(u) = all.get_mut(&name) {
                u.reads += n;
                u.last_read = u.last_read.max(at);
                u.by.push((user, n));
            }
        }
        for (name, _, n, at) in writes {
            if let Some(u) = all.get_mut(&name) {
                u.writes += n;
                u.last_write = u.last_write.max(at);
            }
        }
    }
    let rows: Vec<(&String, &Used)> = all.iter().collect();
    let top = |u: &Used| {
        let mut by = u.by.clone();
        by.order_by(|(a, m), (b, n)| n.cmp(m).then(a.cmp(b)));
        (!by.is_empty()).then(|| by.iter().take(TOP).map(|(who, n)| format!("{} ({n})", if who.is_empty() { "-" } else { who })).collect::<Vec<_>>().join(", "))
    };
    let int = |f: &dyn Fn(&Used) -> i64| Arc::new(rows.iter().map(|(_, u)| Some(f(u))).collect::<Int64Array>()) as ArrayRef;
    let when = |f: &dyn Fn(&Used) -> Option<i64>| Arc::new(rows.iter().map(|(_, u)| f(u)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    let batch = RecordBatch::try_from_iter(vec![
        ("name", Arc::new(rows.iter().map(|(n, _)| Some(n.as_str())).collect::<StringArray>()) as ArrayRef),
        ("kind", Arc::new(rows.iter().map(|(_, u)| Some(u.kind)).collect::<StringArray>()) as ArrayRef),
        ("reads", int(&|u| u.reads)),
        ("readers", int(&|u| u.by.len() as i64)),
        ("last_read", when(&|u| u.last_read)),
        ("top_readers", Arc::new(rows.iter().map(|(_, u)| top(u)).collect::<StringArray>()) as ArrayRef),
        ("writes", int(&|u| u.writes)),
        ("last_write", when(&|u| u.last_write)),
        ("since", when(&|_| since)),
    ])?;
    Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
}

/// The time of the oldest statement in the history (as the asker sees it): the counts cover from then on. None for an
/// empty one.
async fn oldest(ctx: &datafusion::prelude::SessionContext, history: Arc<dyn TableProvider>) -> Result<Option<i64>> {
    use datafusion::functions_aggregate::expr_fn::min;
    use datafusion::prelude::col;
    let batches = ctx.read_table(history)?.aggregate(vec![], vec![min(col("at")).alias("at")])?.collect().await?;
    let Some(b) = batches.iter().find(|b| b.num_rows() > 0) else { return Ok(None) };
    let at = datafusion::arrow::compute::cast(b.column(0), &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))?;
    Ok((!at.is_null(0)).then(|| at.as_primitive::<TimestampMicrosecondType>().value(0)))
}

/// A name's statements by one user: (name, user, statements, the last one's time).
type Count = (String, String, i64, Option<i64>);

/// The history's statements that ended well, counted by each name they read and each they wrote, and user, in one pass over
/// the history (its reads and its writes unnested side by side, and grouped by each in turn). A read is a query's or a write's,
/// not DDL's: a CREATE VIEW names what it defines and plans what it reads, and neither is a use. A write is a DML statement's,
/// or a DDL statement's that read something (CREATE TABLE … AS), not a CREATE TABLE's, which writes no row.
async fn counted(ctx: &datafusion::prelude::SessionContext, history: Arc<dyn TableProvider>) -> Result<(Vec<Count>, Vec<Count>)> {
    use datafusion::functions_aggregate::expr_fn::{count, max};
    use datafusion::logical_expr::{when, GroupingSet};
    use datafusion::prelude::{col, lit, Expr};
    let not_ddl = col("class").not_eq(lit("ddl"));
    let reads_some = datafusion::functions_nested::expr_fn::cardinality(col("reads")).gt(lit(0u64));
    let df = ctx
        .read_table(history)?
        .filter(col("outcome").eq(lit("ok")))?
        .select(vec![col("user"), col("at"), when(not_ddl.clone(), col("reads")).end()?.alias("r"), when(not_ddl.or(reads_some), col("writes")).end()?.alias("w")])?
        .unnest_columns(&["r", "w"])?
        .aggregate(
            vec![Expr::GroupingSet(GroupingSet::GroupingSets(vec![vec![col("r"), col("user")], vec![col("w"), col("user")]]))],
            vec![count(col("r")).alias("nr"), count(col("w")).alias("nw"), max(col("at")).alias("at")],
        )?;
    let (mut reads, mut writes) = (vec![], vec![]);
    for b in df.collect().await? {
        // (each column as the types below, whatever the plan made of it: a Utf8View after an unnest)
        let column = |n: &str, t: &DataType| -> Result<ArrayRef> { Ok(datafusion::arrow::compute::cast(b.column_by_name(n).ok_or_else(|| anyhow::anyhow!("no column {n}"))?, t)?) };
        let (r, w, users) = (column("r", &DataType::Utf8)?, column("w", &DataType::Utf8)?, column("user", &DataType::Utf8)?);
        let (r, w, users) = (r.as_string::<i32>(), w.as_string::<i32>(), users.as_string::<i32>());
        let (nr, nw, at) = (column("nr", &DataType::Int64)?, column("nw", &DataType::Int64)?, column("at", &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))?);
        let (nr, nw, at) = (nr.as_primitive::<Int64Type>(), nw.as_primitive::<Int64Type>(), at.as_primitive::<TimestampMicrosecondType>());
        for i in 0..b.num_rows() {
            let user = if users.is_null(i) { String::new() } else { users.value(i).to_string() };
            let at = (!at.is_null(i)).then(|| at.value(i));
            // (a row of the reads' grouping names its read, one of the writes' its write; neither is a list's padding)
            if !r.is_null(i) {
                reads.push((r.value(i).to_string(), user, nr.value(i), at));
            } else if !w.is_null(i) {
                writes.push((w.value(i).to_string(), user, nw.value(i), at));
            }
        }
    }
    Ok((reads, writes))
}
