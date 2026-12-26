//! `pondra.health` (step 12: one rule for every health view): what is known of each table and view now, a row per fact,
//! each with the query to run to look closer, and never one score that weighs them. A view over the system tables that
//! hold the facts, so its reader sees what they show it:
//!
//! - `object`: the table or view, its kind and the rows in its files (`pondra.tables`);
//! - `newest`: a table's newest version that changed rows, when it was made and its rows (`pondra.table_metrics`);
//! - `check`: each rule, the rows that broke it, or whether a whole-table rule holds (`pondra.checks`);
//! - `anomaly`: what looks unusual about it now (`pondra.anomalies`);
//! - `tag`: its tags, and its columns' (`pondra.tags`);
//! - `key`: each key fact said NOT ENFORCED (a UNIQUE, a PRIMARY KEY, a view's FOREIGN KEY) and the rows that break it,
//!   as the monitors' sweep last counted them (`monitors::count_keys`, K1).
//!
//! MCP's `health` tool gives one table's rows: its own first, then what is wrong, then what holds.
use crate::constraints::{Constraint, Kind};
use crate::rights::Scope;
use crate::store::Lake;
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{col, lit, SessionContext};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Does `sql` name `pondra.health`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "health") }

/// The system tables `pondra.health` reads.
const READS: &str = "pondra.tables pondra.table_metrics pondra.checks pondra.anomalies pondra.tags";

/// `sql`, and when it names `pondra.health`, the system tables it reads after it, on a line of their own (past a `--`
/// comment), so each is there to read as if named.
pub(crate) fn widened(sql: &str) -> Cow<'_, str> {
    match mentioned(sql) {
        true => Cow::Owned(format!("{sql}\n{READS}")),
        false => Cow::Borrowed(sql),
    }
}

/// `pondra.health` as `scope` reads it, planned once `ctx`'s `pondra` schema holds the tables it reads; `kept`, the
/// monitors' rows as this query reads them (None: none kept yet). Only this lake's objects: an attached lake keeps its own
/// facts. Its `key` rows are a provider (`Keys`): worked out when a query reads them, for the tables its filter names.
pub(crate) async fn table(lake: &Lake, ctx: &SessionContext, kept: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    let aux = SessionContext::new_with_state(ctx.state());
    aux.register_table("__health_keys", Arc::new(Keys { lake: lake.arc(), scope: scope.clone(), kept }))?;
    Ok(crate::engine::sql(&aux, &sql(&crate::naming::lake_name(lake))).await?.into_view())
}

/// `pondra.health`'s `key` rows, worked out in `scan` (audit M7, 12-13: before, every object's key facts were read for any
/// query, `WHERE table_name = 'x'` and EXPLAIN too), for only the tables a `table_name = '…'` or `IN (…)` filter names, as
/// `pondra.anomalies` does. The filter is `Inexact`: DataFusion still applies it to the rows.
struct Keys {
    lake: Arc<Lake>,
    scope: Scope,
    kept: Option<Arc<dyn TableProvider>>, // (`pondra$monitors` as `query::table_view` reads it, when it is there)
}

impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "pondra.health keys") }
}

#[async_trait::async_trait]
impl TableProvider for Keys {
    fn schema(&self) -> SchemaRef { schema() }
    fn table_type(&self) -> TableType { TableType::Base }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> { Ok(crate::table_metrics::pushdown(filters)) }
    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let wanted = crate::table_metrics::wanted(filters); // (None: every table)
        let failed = |e: anyhow::Error| DataFusionError::External(e.into());
        let Some(sess) = state.as_any().downcast_ref::<SessionState>() else { return datafusion::common::plan_err!("pondra.health is read in a query's session") };
        let (batch, _) = Box::pin(keys(&self.lake, sess, self.kept.clone(), &self.scope, wanted.as_ref())).await.map_err(failed)?;
        let mem = MemTable::try_new(schema(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

/// `pondra.health`'s `key` rows: each NOT ENFORCED key fact (`monitors::countable`) of the tables and views `scope` sees,
/// with what the monitors last counted of it, for the tables `wanted` names (None: every one). Also the objects whose key
/// facts were read, in order (the tests' counter). A count is shown to who may read every row it counts (the object's, and
/// a FOREIGN KEY's parent's), as `pondra.checks` shows a view's.
pub(crate) async fn keys(lake: &Lake, state: &SessionState, kept: Option<Arc<dyn TableProvider>>, scope: &Scope, wanted: Option<&HashSet<String>>) -> Result<(RecordBatch, Vec<String>)> {
    let ctx = SessionContext::new_with_state(state.clone());
    // (each fact's newest row, and its newest that counted: (version, at, rows))
    type Count = (i64, i64, Option<i64>);
    let mut newest: HashMap<(String, String), (Count, Option<Count>)> = HashMap::new();
    let mut failed: HashMap<(String, String), (i64, i64, String)> = HashMap::new(); // (each fact's newest row that failed to count: its version, at, and why)
    let named_none = wanted.is_some_and(|w| w.is_empty()); // (no table named: nothing read, and no `IN ()`)
    let kept_has_note = kept.as_ref().is_some_and(|k| k.schema().field_with_name("note").is_ok());
    if let (Some(kept), false) = (kept, named_none) {
        let mut rows = ctx.read_table(kept)?.filter(col("fact").is_not_null())?;
        if let Some(w) = wanted {
            rows = rows.filter(col("table_name").in_list(w.iter().map(|t| lit(t.as_str())).collect(), false))?;
        }
        let has_note = kept_has_note; // (a monitors table from before the note column: none is kept, and none is read)
        let mut read = vec!["table_name", "fact", "version", "at", "rows"];
        read.extend(has_note.then_some("note"));
        let rows = rows.select_columns(&read)?;
        for b in rows.collect().await? {
            let text = |i: usize| datafusion::arrow::compute::cast(b.column(i), &DataType::Utf8); // (text is read as views)
            let (names, facts) = (text(0)?, text(1)?);
            let notes = if has_note { Some(text(5)?) } else { None };
            let (names, facts) = (names.as_string::<i32>(), facts.as_string::<i32>());
            let (version, at, rows) = (b.column(2).as_primitive::<Int64Type>(), b.column(3).as_primitive::<TimestampMicrosecondType>(), b.column(4).as_primitive::<Int64Type>());
            for i in (0..b.num_rows()).filter(|&i| !names.is_null(i) && !facts.is_null(i)) {
                let key = (names.value(i).to_string(), facts.value(i).to_string());
                let count: Count = (version.value(i), at.value(i), rows.is_valid(i).then(|| rows.value(i)));
                let e = newest.entry(key.clone()).or_insert((count, None));
                if (count.0, count.1) >= (e.0 .0, e.0 .1) {
                    e.0 = count; // (the newest version, and at one version the newest row: a count after a failed one)
                }
                if count.2.is_some() && e.1.is_none_or(|c| count.0 >= c.0) {
                    e.1 = Some(count);
                }
                if let Some(notes) = notes.as_ref().map(|n| n.as_string::<i32>()).filter(|n| !n.is_null(i)) {
                    if failed.get(&key).is_none_or(|(v, at, _)| (count.0, count.1) >= (*v, *at)) {
                        failed.insert(key, (count.0, count.1, notes.value(i).to_string()));
                    }
                }
            }
        }
    }
    let me = crate::naming::lake_name(lake);
    let (mut out, mut asked): (Vec<Key>, Vec<String>) = (vec![], vec![]);
    for o in Box::pin(crate::ddl::listed_named(lake, scope, wanted)).await? { // (the tables the query names, and no others, when it names some)
        if o.lake != me || !matches!(o.kind, "table" | "view" | "materialized view") {
            continue;
        }
        let name = crate::text::join(&o.schema, &o.name);
        asked.push(name.clone());
        for c in crate::facts::key_facts_in(lake, &name).await?.unwrap_or_default().into_iter().filter(crate::monitors::countable) {
            let reads = |t: &str| scope.whole() || scope.reads_all(t);
            // (a key over a column its reader may not read, or to a table or a column they may not, is in no listing: its name says it)
            let these = |t: &str, columns: &[String]| scope.columns(t).is_some_and(|c| c.is_none_or(|c| columns.iter().all(|k| c.contains(k))));
            if !these(&name, &c.columns) || c.references.as_ref().is_some_and(|(p, k)| !these(&crate::text::join(crate::text::split(p).0, crate::text::split(p).1), k)) {
                continue;
            }
            let counts = reads(&name) && c.references.as_ref().is_none_or(|(p, _)| reads(p));
            let key = (name.clone(), c.name.clone());
            let (last, count) = newest.get(&key).copied().map_or((None, None), |(last, counted)| (Some(last), counted));
            let why = failed.get(&key).filter(|(v, at, _)| last.is_some_and(|l| (l.0, l.1) == (*v, *at))); // (the newest row is a count that failed)
            let mut detail = c.def(&crate::objects::ident);
            match (last, why) {
                (_, Some((v, _, note))) => detail.push_str(&format!(": could not be counted at version {v}: {note}")),
                (None, _) => detail.push_str(": not counted yet (the monitors count it within the hour)"),
                (Some((v, ..)), _) if count.is_none_or(|n| n.0 < v) => detail.push_str(&format!(": not counted at version {v}, its count ran past {} seconds{}", crate::monitors::KEY_CAP.as_secs(),
                    count.map(|n| format!("; the rows are version {}'s", n.0)).unwrap_or_default())),
                _ => {}
            }
            let fresh = last.zip(count).is_some_and(|(l, c)| c.0 >= l.0);
            let rows = count.and_then(|c| c.2).filter(|_| counts);
            out.push(Key {
                table: name.clone(),
                name: c.name.clone(),
                detail,
                rows,
                at: count.map(|c| c.1).filter(|_| counts),
                ok: rows.filter(|_| fresh).map(|n| n == 0),
                next: rows.filter(|&n| n > 0).map(|_| next(&name, &c)),
            });
        }
    }
    if named_none {
        return Ok((RecordBatch::new_empty(schema()), asked));
    }
    let batch = RecordBatch::try_new(schema(), vec![
        Arc::new(out.iter().map(|k| Some(k.table.as_str())).collect::<StringArray>()) as ArrayRef,
        Arc::new(StringArray::new_null(out.len())),
        Arc::new(out.iter().map(|_| Some("key")).collect::<StringArray>()),
        Arc::new(out.iter().map(|k| Some(k.name.as_str())).collect::<StringArray>()),
        Arc::new(out.iter().map(|k| Some(k.detail.as_str())).collect::<StringArray>()),
        Arc::new(out.iter().map(|k| k.rows).collect::<Int64Array>()),
        Arc::new(out.iter().map(|k| k.at).collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
        Arc::new(out.iter().map(|k| k.ok).collect::<BooleanArray>()),
        Arc::new(out.iter().map(|k| k.next.as_deref()).collect::<StringArray>()),
    ])?;
    Ok((batch, asked))
}

/// The columns of `pondra.health`'s `key` rows (`keys`).
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("table_name", DataType::Utf8, true),
        Field::new("column_name", DataType::Utf8, true),
        Field::new("fact", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("detail", DataType::Utf8, true),
        Field::new("rows", DataType::Int64, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("next_action", DataType::Utf8, true),
    ]))
}

/// A `key` row of `pondra.health`.
struct Key {
    table: String,
    name: String,
    detail: String,
    rows: Option<i64>,
    at: Option<i64>,
    ok: Option<bool>,
    next: Option<String>,
}

/// The query that shows the rows breaking the key fact `c` of `object`: a UNIQUE's keys held more than once (a
/// PRIMARY KEY's, and its keys with a NULL), a FOREIGN KEY's rows whose key no parent row holds (as `violations` counts).
fn next(object: &str, c: &Constraint) -> String {
    let t = crate::objects::name_sql(object);
    let list = |of: &str, cols: &[String]| cols.iter().map(|k| format!("{of}{}", crate::objects::ident(k))).collect::<Vec<_>>();
    match (&c.kind, &c.references) {
        (Kind::ForeignKey, Some((parent, keys))) => {
            let given = list("c.", &c.columns).iter().map(|k| format!("{k} IS NOT NULL")).collect::<Vec<_>>().join(if c.full { " OR " } else { " AND " });
            let same = list("p.", keys).iter().zip(list("c.", &c.columns)).map(|(p, k)| format!("{p} = {k}")).collect::<Vec<_>>().join(" AND ");
            format!("SELECT c.* FROM {t} AS c WHERE ({given}) AND NOT EXISTS (SELECT 1 FROM {} AS p WHERE {same}) LIMIT 100", crate::objects::name_sql(parent))
        }
        (kind, _) => {
            let cols = list("", &c.columns).join(", ");
            let given = list("", &c.columns).iter().map(|k| format!("{k} IS NOT NULL")).collect::<Vec<_>>().join(" AND ");
            match kind {
                Kind::PrimaryKey => format!("SELECT {cols}, count(*) AS n FROM {t} GROUP BY {cols} HAVING count(*) > 1 OR NOT ({given}) ORDER BY n DESC LIMIT 100"),
                _ => format!("SELECT {cols}, count(*) AS n FROM {t} WHERE {given} GROUP BY {cols} HAVING count(*) > 1 ORDER BY n DESC LIMIT 100"),
            }
        }
    }
}

/// `pondra.health`'s query.
fn sql(me: &str) -> String {
    let me = crate::text::literal(me);
    // (a name as `pondra.tables` lists it, `s.t`, from a schema and a name; a value as SQL reads it back, a literal or a
    // name with each part quoted: plain SQL, so it needs no dialect's functions)
    let named = |schema: &str, n: &str| format!("CASE WHEN {schema} = 'public' THEN {n} ELSE {schema} || '.' || {n} END");
    let literal = |v: &str| format!(r#"'''' || replace({v}, '''', '''''') || ''''"#);
    let ident = |n: &str| format!(r#"'"' || replace(replace({n}, '"', '""'), '.', '"."') || '"'"#);
    let versions = |cols: &str, column: &str| format!("'SELECT {cols} FROM pondra.table_metrics WHERE table_name = ' || {} || ' AND column_name {column} ORDER BY version DESC LIMIT 48'", literal("table_name"));
    let table_versions = versions("version, at, change, rows", "IS NULL");
    let column_versions = versions("version, at, min, max, has_nulls", &format!("= ' || {} || '", literal("column_name")));
    let (object, table, column) = (ident("object"), ident("table_name"), ident("column_name"));
    let (rejects, lineage) = (format!("{} || ' AND rule = ' || {}", literal("object"), literal("rule")), literal("table_name"));
    format!(
        "SELECT table_name, CAST(NULL AS VARCHAR) AS column_name, 'newest' AS fact, last_value(change ORDER BY version) AS name, \
                'version ' || CAST(max(version) AS VARCHAR) AS detail, last_value(rows ORDER BY version) AS rows, max(at) AS at, \
                CAST(NULL AS BOOLEAN) AS ok, {table_versions} AS next_action \
           FROM pondra.table_metrics WHERE column_name IS NULL AND change <> 'rewrite' GROUP BY table_name \
         UNION ALL \
         SELECT {}, NULL, 'object', kind, NULL, CAST(rows_in_files AS BIGINT), NULL, NULL, NULL FROM pondra.tables WHERE lake = {me} \
         UNION ALL \
         SELECT object, NULL, 'check', rule, condition, failed_rows, NULL, \
                CASE WHEN failed_rows > 0 OR holds = false THEN false WHEN failed_rows = 0 OR holds THEN true END, \
                CASE WHEN failed_rows > 0 AND on_violation = 'drop' \
                       THEN 'SELECT row, time FROM pondra.rejects WHERE object = ' || {rejects} \
                     WHEN failed_rows > 0 AND on_violation = 'keep' AND condition IS NOT NULL AND NOT starts_with(condition, 'FOREIGN KEY') \
                       THEN 'SELECT * FROM ' || {object} || ' WHERE NOT (' || condition || ')' END \
           FROM pondra.checks \
         UNION ALL \
         SELECT table_name, column_name, 'anomaly', kind, what, NULL, at, false, \
                CASE WHEN kind = 'nulls' THEN 'SELECT * FROM ' || {table} || ' WHERE ' || {column} || ' IS NULL LIMIT 100' \
                     WHEN kind = 'out_of_range' THEN {column_versions} \
                     WHEN kind = 'schema' THEN 'SELECT target, target_kind, how FROM pondra.lineage WHERE source = ' || {lineage} \
                     ELSE {table_versions} END \
           FROM pondra.anomalies \
         UNION ALL \
         SELECT {}, column_name, 'tag', tag, value, NULL, NULL, NULL, NULL FROM pondra.tags \
          WHERE lake = {me} AND kind IN ('table', 'view', 'materialized view', 'external table') \
         UNION ALL \
         SELECT * FROM __health_keys",
        named("schema", "name"),
        named("schema", "object"),
    )
}

/// MCP's `health` tool (`statement::Tools`): one table's or view's rows of `pondra.health`.
#[cfg(feature = "doors")]
pub static HEALTH: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "health",
    requires: &[],
    register: |r| r.section_mut::<crate::statement::Tools>().add(crate::statement::ToolSet { listed: tools, has: |n| n == "health", asks }),
};

#[cfg(feature = "doors")]
fn tools() -> Vec<Value> {
    vec![json!({"name": "health", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"table": {"type": "string", "description": "the table or view, as SQL names it (orders, crm.orders)"}}, "required": ["table"]},
        "description": "What is known of a table or view now, before you trust its numbers: a row per fact, its own first, then what is wrong, then what holds. \
            fact: object (its kind and rows), newest (its newest version that changed rows: when, and its rows), check (a rule, \
            the rows that broke it in `rows`), key (a UNIQUE, PRIMARY KEY or FOREIGN KEY said NOT ENFORCED, and the rows that break \
            it, as counted at `at`: one that is broken doesn't hold, so don't join on it as a key), anomaly (what looks unusual \
            now: volume, freshness, out_of_range, nulls, schema) or tag (certified, deprecated, pii, …). ok: false where the data breaks a rule or looks unusual, true where a \
            check holds. next_action: a query to run with query to look closer. No rows: no table or view of that name you may \
            read. The answer has `sql`, the query it ran on pondra.health."})]
}

/// What the health tool asks: its query, shown in its answer.
#[cfg(feature = "doors")]
fn asks<'a>(_: &'a crate::statement::App, _: &'a crate::rights::Scope, _: &'a str, args: &'a Value) -> futures::future::BoxFuture<'a, Result<crate::statement::Asked>> {
    Box::pin(async move { Ok(crate::statement::Asked::Query { sql: call(args)?, shown: true }) })
}

/// The health tool's query: the table's rows of `pondra.health`, its own first, then its problems, then what holds.
fn call(args: &Value) -> Result<String> {
    let table = args["table"].as_str().ok_or_else(|| crate::codes::coded("22023", "health takes table: the table or view, as SQL names it (orders, crm.orders)"))?;
    let (schema, name) = crate::text::split(table.trim());
    Ok(format!(
        "SELECT fact, column_name, name, detail, rows, at, ok, next_action FROM pondra.health WHERE table_name = {} \
         ORDER BY CASE fact WHEN 'object' THEN 0 WHEN 'newest' THEN 1 ELSE 2 END, ok NULLS LAST, column_name NULLS FIRST, fact, name",
        crate::text::literal(&crate::text::join(schema, name))
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tool_reads_one_tables_rows_by_the_name_pondra_tables_lists() {
        let asked = |t: &str| call(&json!({"table": t})).unwrap();
        assert!(asked("orders").contains("WHERE table_name = 'orders' ORDER BY"), "{}", asked("orders"));
        assert!(asked("public.orders").contains("WHERE table_name = 'orders' ORDER BY"));
        assert!(asked("crm.it's").contains("WHERE table_name = 'crm.it''s' ORDER BY"));
        assert!(call(&json!({})).is_err());
        assert_eq!(widened("SELECT * FROM pondra.health -- all"), format!("SELECT * FROM pondra.health -- all\n{READS}"));
        assert_eq!(widened("SELECT 1"), "SELECT 1");
    }
}
