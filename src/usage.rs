//! `pondra.usage` (step 12, beside `pondra.lineage`): how much each table and view is used, from the history kept
//! (`pondra.history`, `PONDRA_HISTORY_DAYS`): how many statements read it (queries and writes, not DDL) and wrote it (DML,
//! and CREATE TABLE … AS), by how many users, when last, and who reads it most. Every table and view its asker may read has a row, one nobody used with 0, so an unused object shows.
//! The counts are of the statements `pondra.history` shows the asker: everyone's to a superuser, else the asker's own.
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
    for o in Box::pin(crate::ddl::listed_for(lake, scope)).await? { // (boxed, as the history's counts: big futures)
        let local = crate::text::join(&o.schema, &o.name);
        let name = if o.lake == me { local } else { format!("{}.{}.{}", o.lake, o.schema, o.name) }; // (another lake's, as the history names it)
        all.entry(name).or_insert_with(|| Used { kind: o.kind, ..Used::default() });
    }
    if let Some(history) = history {
        use datafusion::prelude::{col, lit};
        let not_ddl = col("class").not_eq(lit("ddl"));
        let reads_some = datafusion::functions_nested::expr_fn::cardinality(col("reads")).gt(lit(0u64));
        for (name, user, n, at) in Box::pin(counted(ctx, history.clone(), "reads", not_ddl.clone())).await? {
            if let Some(u) = all.get_mut(&name) {
                u.reads += n;
                u.last_read = u.last_read.max(at);
                u.by.push((user, n));
            }
        }
        for (name, _, n, at) in Box::pin(counted(ctx, history, "writes", not_ddl.or(reads_some))).await? {
            if let Some(u) = all.get_mut(&name) {
                u.writes += n;
                u.last_write = u.last_write.max(at);
            }
        }
    }
    let rows: Vec<(&String, &Used)> = all.iter().collect();
    let top = |u: &Used| {
        let mut by = u.by.clone();
        by.sort_by(|(a, m), (b, n)| n.cmp(m).then(a.cmp(b)));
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
    ])?;
    Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
}

/// The history's statements that ended well, counted by each name in its `column` (`reads` or `writes`) and user: (name, user,
/// statements, the last one's time), of those `which` keeps. A read is a query's or a write's, not DDL's: a CREATE VIEW names what
/// it defines and plans what it reads, and neither is a use. A write is a DML statement's, or a DDL statement's that read
/// something (CREATE TABLE … AS), not a CREATE TABLE's, which writes no row.
async fn counted(ctx: &datafusion::prelude::SessionContext, history: Arc<dyn TableProvider>, column: &str, which: datafusion::prelude::Expr) -> Result<Vec<(String, String, i64, Option<i64>)>> {
    use datafusion::functions_aggregate::expr_fn::{count, max};
    use datafusion::prelude::{col, lit};
    let df = ctx
        .read_table(history)?
        .filter(col("outcome").eq(lit("ok")).and(which))?
        .select(vec![col("user"), col("at"), col(column)])?
        .unnest_columns(&[column])?
        .filter(col(column).is_not_null())?
        .aggregate(vec![col(column), col("user")], vec![count(lit(1)).alias("n"), max(col("at")).alias("at")])?;
    let mut out = vec![];
    for b in df.collect().await? {
        // (each column as the types below, whatever the plan made of it: a Utf8View after an unnest)
        let cast = |i: usize, t: &DataType| datafusion::arrow::compute::cast(b.column(i), t);
        let (names, users) = (cast(0, &DataType::Utf8)?, cast(1, &DataType::Utf8)?);
        let (names, users) = (names.as_string::<i32>(), users.as_string::<i32>());
        let (n, at) = (cast(2, &DataType::Int64)?, cast(3, &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))?);
        let (n, at) = (n.as_primitive::<Int64Type>(), at.as_primitive::<TimestampMicrosecondType>());
        for i in 0..b.num_rows() {
            let user = if users.is_null(i) { String::new() } else { users.value(i).to_string() };
            out.push((names.value(i).to_string(), user, n.value(i), (!at.is_null(i)).then(|| at.value(i))));
        }
    }
    Ok(out)
}
