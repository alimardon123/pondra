//! `pondra.health` (step 12: one rule for every health view): what is known of each table and view now, a row per fact,
//! each with the query to run to look closer, and never one score that weighs them. A view over the system tables that
//! hold the facts, so its reader sees what they show it:
//!
//! - `object`: the table or view, its kind and the rows in its files (`pondra.tables`);
//! - `newest`: a table's newest version that changed rows, when it was made and its rows (`pondra.table_metrics`);
//! - `check`: each rule, the rows that broke it, or whether a whole-table rule holds (`pondra.checks`);
//! - `anomaly`: what looks unusual about it now (`pondra.anomalies`);
//! - `tag`: its tags, and its columns' (`pondra.tags`).
//!
//! MCP's `health` tool gives one table's rows: its own first, then what is wrong, then what holds.
use anyhow::{Context, Result};
use datafusion::catalog::TableProvider;
use serde_json::{json, Value};
use std::borrow::Cow;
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

/// `pondra.health`, planned in `ctx` once its `pondra` schema holds the tables it reads; `me`, this lake's name
/// (`pondra.tables` and `pondra.tags` list the attached lakes' objects too, which keep their own facts).
pub(crate) async fn table(ctx: &datafusion::prelude::SessionContext, me: &str) -> Result<Arc<dyn TableProvider>> {
    Ok(crate::engine::sql(ctx, &sql(me)).await?.into_view())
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
          WHERE lake = {me} AND kind IN ('table', 'view', 'materialized view', 'external table')",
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
            the rows that broke it in `rows`), anomaly (what looks unusual now: volume, freshness, out_of_range, nulls, schema) \
            or tag (certified, deprecated, pii, …). ok: false where the data breaks a rule or looks unusual, true where a \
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
    let table = args["table"].as_str().context("health takes table: the table or view, as SQL names it (orders, crm.orders)")?;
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
