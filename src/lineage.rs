//! `pondra.lineage` (step 12, G1): one view of the edges Pondra already records, a row per edge, from where the data comes
//! (`source`) to where it goes (`target`), with no store of its own. Three kinds of record give them:
//!
//! - the catalog's (`ddl::seen_edges`, `pondra.depends`' rows): a view, materialized view, task or function that reads an
//!   object, a task or procedure that writes a table, a share of a table; `how` is the reader's kind;
//! - the history's (`pondra.history`): a statement that read one object and wrote another (`INSERT … SELECT`, `MERGE`,
//!   `CREATE TABLE … AS`), an edge per object read and table written and user, `how` = `query`, with the user, the last
//!   time, how many statements and the version the last one read;
//! - a view's measures (`measure_views::Definition`): a measure defined from another, `how` = `measure`, the two named in
//!   `source_column` and `target_column`, so the metric tree never drifts from its definitions (Trellis T5);
//! - the workspace's files (`file_uses::Declared`): a skill, prompt or notebook that says it uses a table, view or measure,
//!   `how` = `file`, the file's path the target and a measure in `source_column` (A3).
//!
//! A row is shown where its asker may see both ends, as `pondra.depends` shows them; the history's are the asker's own
//! statements, or every user's for a superuser, as `pondra.history` shows them.
use crate::rights::{Object, Scope};
use crate::store::Lake;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use std::sync::Arc;

/// Does `sql` name `pondra.lineage`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "lineage") }

/// One row of `pondra.lineage`.
#[derive(Default, Debug, PartialEq)]
struct Edge {
    source: String,
    source_kind: Option<&'static str>,
    source_column: Option<String>,
    target: String,
    target_kind: Option<&'static str>,
    target_column: Option<String>,
    how: &'static str,
    who: Option<String>,
    at: Option<i64>,
    statements: Option<i64>,
    version: Option<i64>,
}

/// `pondra.lineage`'s columns, in order.
fn schema() -> Arc<Schema> {
    let text = |n: &str| Field::new(n, DataType::Utf8, true);
    let int = |n: &str| Field::new(n, DataType::Int64, true);
    Arc::new(Schema::new(vec![
        text("source"), text("source_kind"), text("source_column"), text("target"), text("target_kind"), text("target_column"), Field::new("how", DataType::Utf8, false), text("who"),
        Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true), int("statements"), int("version"),
    ]))
}

/// `pondra.lineage` as `scope` may read it: the catalog's edges, the measures', and the history's (`history`, the table
/// `pondra.history` is for this scope, when the lake has one).
pub(crate) async fn table(lake: &Lake, ctx: &datafusion::prelude::SessionContext, history: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    // (each part boxed: their futures hold DataFusion's plans and the catalog's walks, too big to nest in a query's)
    let mut rows = Box::pin(catalog_edges(lake, scope)).await?;
    rows.extend(Box::pin(measure_edges(lake, scope)).await?);
    rows.extend(Box::pin(file_edges(lake, scope)).await?);
    if let Some(history) = history {
        rows.extend(Box::pin(history_edges(lake, ctx, history, scope)).await?);
    }
    let text = |f: &dyn Fn(&Edge) -> Option<&str>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Edge) -> Option<i64>| Arc::new(rows.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    let columns = vec![
        text(&|e| Some(&e.source)),
        text(&|e| e.source_kind),
        text(&|e| e.source_column.as_deref()),
        text(&|e| Some(&e.target)),
        text(&|e| e.target_kind),
        text(&|e| e.target_column.as_deref()),
        text(&|e| Some(e.how)),
        text(&|e| e.who.as_deref()),
        Arc::new(rows.iter().map(|e| e.at).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef,
        int(&|e| e.statements),
        int(&|e| e.version),
    ];
    let batch = RecordBatch::try_new(schema(), columns)?;
    Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
}

/// The catalog's edges where data moves (`ddl::seen_edges`): what a view, materialized view, task or function reads (`reads`,
/// `source`), what a task or procedure writes (`writes`, `target`: the reader is the source), and what a share shares. Not a
/// task's `after`, a key's `references`, a call, an index or SQL that won't parse: no data moves along them.
async fn catalog_edges(lake: &Lake, scope: &Scope) -> Result<Vec<Edge>> {
    Ok(crate::ddl::seen_edges(lake, scope)
        .await?
        .into_iter()
        .filter_map(|e| {
            let name = e.name?;
            let how = match e.reader_kind {
                "materialized view" | "view" | "task" | "function" | "share" => e.reader_kind,
                _ => return None,
            };
            match e.how.as_str() {
                "reads" | "source" | "shares" => Some(Edge { source: name, source_kind: e.kind, target: e.reader, target_kind: Some(e.reader_kind), how, ..Edge::default() }),
                "writes" | "target" => Some(Edge { source: e.reader, source_kind: Some(e.reader_kind), target: name, target_kind: e.kind, how, ..Edge::default() }),
                _ => None,
            }
        })
        .collect())
}

/// Each measure defined from another of its view's (`revenue - cost AS MEASURE profit`: `revenue` and `cost` to `profit`), of a
/// view `scope` may read. A private measure is the view's own: neither end is one.
async fn measure_edges(lake: &Lake, scope: &Scope) -> Result<Vec<Edge>> {
    use datafusion::sql::sqlparser::ast::Expr;
    let views = crate::host::own_measure_views(lake).await?;
    let mut names: Vec<&String> = views.keys().collect();
    names.sort();
    let mut out = vec![];
    for view in names.into_iter().filter(|v| scope.sees(Object::Table(v))) {
        let d = &views[view];
        let kind = if d.stored.is_some() || lake.cat.get_raw(&crate::views::view_key(view)).await?.is_some() { "materialized view" } else { "view" };
        let shown = |m: &str| d.measures.iter().any(|(n, _)| n == m) && !d.private.iter().any(|p| p == m);
        for (measure, expr) in d.measures.iter().filter(|(m, _)| shown(m)) {
            let mut named: Vec<String> = vec![];
            let _ = crate::walk::visit_expressions(expr, |x: &Expr| {
                if let Expr::Identifier(id) = x {
                    let n = crate::text::ident(id);
                    if n != *measure && shown(&n) && !named.contains(&n) {
                        named.push(n);
                    }
                }
                std::ops::ControlFlow::<()>::Continue(())
            });
            out.extend(named.into_iter().map(|from| Edge {
                source: view.clone(),
                source_kind: Some(kind),
                source_column: Some(from),
                target: view.clone(),
                target_kind: Some(kind),
                target_column: Some(measure.clone()),
                how: "measure",
                ..Edge::default()
            }));
        }
    }
    Ok(out)
}

/// Each name a workspace file says it uses (`file_uses.rs`), from the table, view or measure to the file: shown where `scope`
/// sees the object, as the catalog's edges are (anyone who may query may list the files). A name this lake has no object of is
/// no edge.
async fn file_edges(lake: &Lake, scope: &Scope) -> Result<Vec<Edge>> {
    let mut out = vec![];
    let mut kinds = std::collections::HashMap::new();
    for (path, declared) in crate::file_uses::RECORDS.all(&lake.cat).await? {
        for u in declared.uses {
            let kind = kind_of(lake, &mut kinds, &u.name).await?;
            if kind.is_none() || !crate::ddl::seen_by(lake, scope, &u.name, kind) {
                continue;
            }
            out.push(Edge { source: u.name, source_kind: kind, source_column: u.measure, target: path.clone(), target_kind: Some("file"), how: "file", ..Edge::default() });
        }
    }
    Ok(out)
}

/// The history's edges: each statement that ended well, read an object and wrote a table, an edge per object read and table
/// written and user (a table a statement both reads and writes, an UPDATE's, is no edge; nor is a name this lake has no object
/// of: a table function's, a dropped table's), with the last time, how many statements and the version the last one read at.
/// Both ends as `scope` sees them (`ddl::seen_by`).
async fn history_edges(lake: &Lake, ctx: &datafusion::prelude::SessionContext, history: Arc<dyn TableProvider>, scope: &Scope) -> Result<Vec<Edge>> {
    use datafusion::functions_aggregate::expr_fn::{count, max};
    use datafusion::prelude::{col, lit};
    let df = ctx
        .read_table(history)?
        .filter(col("outcome").eq(lit("ok")))?
        .select(vec![col("user"), col("at"), col("version"), col("reads"), col("writes")])?
        .unnest_columns(&["writes"])?
        .unnest_columns(&["reads"])?
        .filter(col("reads").is_not_null().and(col("writes").is_not_null()).and(col("reads").not_eq(col("writes"))))?
        .aggregate(vec![col("reads"), col("writes"), col("user")], vec![max(col("at")).alias("at"), count(lit(1)).alias("statements"), max(col("version")).alias("version")])?;
    let mut out = vec![];
    let mut kinds = std::collections::HashMap::new(); // (a name in many edges: looked up once)
    for b in df.collect().await? {
        // (each column as the types below, whatever the plan made of it: a Utf8View after an unnest)
        let column = |n: &str, t: &DataType| -> Result<ArrayRef> { Ok(datafusion::arrow::compute::cast(b.column_by_name(n).ok_or_else(|| anyhow::anyhow!("no column {n}"))?, t)?) };
        let text = |n: &str| -> Result<StringArray> { Ok(column(n, &DataType::Utf8)?.as_string::<i32>().clone()) };
        let int = |n: &str| -> Result<Int64Array> { Ok(column(n, &DataType::Int64)?.as_primitive::<datafusion::arrow::datatypes::Int64Type>().clone()) };
        let (reads, writes, user) = (text("reads")?, text("writes")?, text("user")?);
        let at = column("at", &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))?.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().clone();
        let (statements, version) = (int("statements")?, int("version")?);
        for i in 0..b.num_rows() {
            let (read, written) = (reads.value(i).to_string(), writes.value(i).to_string());
            let source_kind = kind_of(lake, &mut kinds, &read).await?;
            let target_kind = kind_of(lake, &mut kinds, &written).await?;
            // (a name this lake has no object of, a table function's (`range`) or a dropped table's, is no end; another lake's is)
            let known = |name: &str, kind: Option<&str>| kind.is_some() || crate::ddl::local(lake, name).is_none();
            if !known(&read, source_kind) || !known(&written, target_kind) || !crate::ddl::seen_by(lake, scope, &read, source_kind) || !crate::ddl::seen_by(lake, scope, &written, target_kind) {
                continue;
            }
            out.push(Edge {
                source: read,
                source_kind,
                target: written,
                target_kind,
                how: "query",
                who: (!user.is_null(i)).then(|| user.value(i).to_string()),
                at: (!at.is_null(i)).then(|| at.value(i)),
                statements: Some(statements.value(i)),
                version: (!version.is_null(i)).then(|| version.value(i)),
                ..Edge::default()
            });
        }
    }
    out.sort_by(|a, b| (&a.source, &a.target, &a.who).cmp(&(&b.source, &b.target, &b.who)));
    Ok(out)
}

/// What `name` is in this lake (`ddl::relation_kind`), looked up once a statement (`kinds`).
async fn kind_of(lake: &Lake, kinds: &mut std::collections::HashMap<String, Option<&'static str>>, name: &str) -> Result<Option<&'static str>> {
    if let Some(k) = kinds.get(name) {
        return Ok(*k);
    }
    let k = crate::ddl::relation_kind(lake, name).await?;
    kinds.insert(name.to_string(), k);
    Ok(k)
}
