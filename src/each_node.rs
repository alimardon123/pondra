//! A list read now is every member's (rst1204/N1, amending dobj1127/O3): `pondra.metrics`, and each `lists::Rows::Now`
//! list after it, answers for every live member of the lake, the member's name in a `node` column first, as Restate's
//! node_fan_out does. The member asked reads its own rows from its lake; each other answers its own at `/cluster/list`,
//! all at once. A filter on `node` (`WHERE node = 'n2'`, `node IN (…)`) is pushed down, so only the members it names are
//! asked. A member that doesn't answer in `WAIT` gives no rows, and the statement's trace names it. A node alone, a
//! program's process or a page answers its own rows, `node` empty (`Members::me`).
use crate::lists::{List, Rows};
use crate::node_state::NodeState;
use crate::store::Lake;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::Result;
use datafusion::logical_expr::{expr::InList, BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

tokio::task_local! {
    /// The members a statement's lists read now answer for (`App::run_query`): this member's name, and every live one's.
    static MEMBERS: (String, Vec<String>);
}

/// How long a member's rows are waited for.
const WAIT: Duration = Duration::from_secs(2);

/// `f`, a statement whose lists read now answer for `members` (this member's name, and every live one's), when it has
/// any: else for this member alone.
pub async fn within<F: std::future::Future>(members: Option<(String, Vec<String>)>, f: F) -> F::Output {
    match members {
        Some(m) => MEMBERS.scope(m, f).await,
        None => f.await,
    }
}

/// The lists `sql` names, as tables of the `pondra` schema read on `lake` by a reader given the whole process's rows or
/// not (`process`: `node_metrics::sees_process`): a built list's rows, the build's; a list read now, every member's.
pub fn tables(sql: &str, lake: &Lake, process: bool) -> Result<Vec<(&'static str, Arc<dyn TableProvider>)>> {
    let (me, members) = MEMBERS.try_with(Clone::clone).unwrap_or_default();
    crate::lists::mentioned(sql)
        .into_iter()
        .map(|list| {
            let rows = crate::lists::rows_on(list, lake, process);
            let table: Arc<dyn TableProvider> = match list.rows {
                Rows::Built(_) => {
                    let b = crate::lists::batch(list, &rows)?;
                    Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?)
                }
                Rows::Now(_) => Arc::new(Each {
                    list,
                    schema: crate::lists::batch(list, &[])?.schema(),
                    here: rows.into_iter().map(|r| with_node(r, &me)).collect(),
                    others: members.iter().filter(|m| **m != me).cloned().collect(),
                    me: me.clone(),
                    node: lake.node.clone(),
                    process,
                }),
            };
            Ok((list.name, table))
        })
        .collect()
}

/// A list read now, as every member answers it.
struct Each {
    list: &'static List,
    schema: SchemaRef,
    /// This member's rows, read when the statement was planned.
    here: Vec<Value>,
    me: String,
    /// The other live members, asked when the list is read.
    others: Vec<String>,
    node: Arc<NodeState>,
    process: bool,
}

impl std::fmt::Debug for Each {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Each(pondra.{})", self.list.name) }
}

#[async_trait::async_trait]
impl TableProvider for Each {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        // (each still applied above the scan: it only narrows the members asked)
        Ok(filters.iter().map(|f| if named(f).is_some() { TableProviderFilterPushDown::Inexact } else { TableProviderFilterPushDown::Unsupported }).collect())
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let names: Vec<Vec<String>> = filters.iter().filter_map(named).collect();
        let asked = |m: &str| names.iter().all(|n| n.iter().any(|x| x == m));
        let mut rows = if asked(&self.me) { self.here.clone() } else { vec![] };
        let others: Vec<&String> = self.others.iter().filter(|m| asked(m)).collect();
        let began = crate::clock::Instant::now();
        for (member, answer) in others.iter().zip(futures::future::join_all(others.iter().map(|m| self.of(m))).await) {
            match answer {
                Ok(theirs) => rows.extend(theirs),
                Err(e) => crate::history::span(format!("pondra.{}: no rows from this member, which didn't answer: {e:#}", self.list.name), member, began),
            }
        }
        let b = crate::lists::batch(self.list, &rows)?;
        MemTable::try_new(self.schema.clone(), vec![vec![b]])?.scan(state, projection, &[], limit).await
    }
}

impl Each {
    /// `member`'s rows, as it answers them at `/cluster/list`.
    async fn of(&self, member: &str) -> anyhow::Result<Vec<Value>> {
        let call = crate::calls::Call::get(format!("/cluster/list?name={}&process={}", self.list.name, self.process)).timeout(WAIT);
        let rows: Vec<Value> = self.node.dial.call(&self.node, member, call).await?.checked()?.json().await?;
        Ok(rows.into_iter().map(|r| with_node(r, member)).collect())
    }
}

/// A row with the member's name in its `node` column.
fn with_node(mut row: Value, member: &str) -> Value {
    if let Value::Object(o) = &mut row {
        o.insert("node".into(), member.into());
    }
    row
}

/// The members a filter on `node` names: `node = 'n2'`, `'n2' = node`, `node IN ('n1', 'n2')`, `node = 'n1' OR node =
/// 'n2'`. None for any other filter.
fn named(e: &Expr) -> Option<Vec<String>> {
    let text = |e: &Expr| match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => Some(s.clone()),
        _ => None,
    };
    let node = |e: &Expr| matches!(e, Expr::Column(c) if c.name == "node");
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if node(&**left) => text(&**right).map(|s| vec![s]),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if node(&**right) => text(&**left).map(|s| vec![s]),
        Expr::InList(InList { expr, list, negated: false }) if node(&**expr) => list.iter().map(text).collect(),
        // (a short IN list may come as its equalities joined by OR)
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => Some([named(left)?, named(right)?].concat()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    /// A filter on `node` names the members asked; any other filter names none (each is still applied above the scan).
    #[test]
    fn a_filter_on_node_names_the_members_asked() {
        assert_eq!(named(&col("node").eq(lit("n2"))), Some(vec!["n2".to_string()]));
        assert_eq!(named(&lit("n2").eq(col("node"))), Some(vec!["n2".to_string()]));
        assert_eq!(named(&col("node").in_list(vec![lit("n1"), lit("n3")], false)), Some(vec!["n1".to_string(), "n3".to_string()]));
        assert_eq!(named(&col("node").in_list(vec![lit("n1")], true)), None, "NOT IN names no member");
        assert_eq!(named(&col("node").eq(lit("n1")).or(col("node").eq(lit("n2")))), Some(vec!["n1".to_string(), "n2".to_string()]));
        assert_eq!(named(&col("node").eq(lit("n1")).or(col("name").eq(lit("x")))), None, "an OR of another column's");
        assert_eq!(named(&col("node").not_eq(lit("n2"))), None);
        assert_eq!(named(&col("name").eq(lit("n2"))), None);
        assert_eq!(named(&col("node").eq(col("name"))), None);
    }

    /// A list read now answers with a `node` column first: on a member alone, its own rows and its name (empty); a filter
    /// naming another member reads none; a built list has no such column.
    #[tokio::test]
    async fn a_list_read_now_says_whose_each_row_is() {
        let lake = Lake::open(&format!("memory://each-{}", uuid::Uuid::new_v4().simple()), true, false, NodeState::unhosted()).await.expect("a lake in memory");
        let ctx = datafusion::prelude::SessionContext::new();
        for (name, table) in tables("SELECT * FROM pondra.metrics, pondra.settings", &lake, true).unwrap() {
            ctx.register_table(name, table).unwrap();
        }
        let count = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
                b.iter().map(|b| b.num_rows()).sum::<usize>()
            }
        };
        let metrics = ctx.table("metrics").await.unwrap();
        assert_eq!(metrics.schema().field(0).name(), "node");
        assert!(count("SELECT * FROM metrics WHERE node = ''").await > 0, "a member alone: its own rows");
        assert_eq!(count("SELECT * FROM metrics WHERE node = 'n2'").await, 0, "another member, which isn't one");
        assert_eq!(count("SELECT * FROM metrics WHERE node IN ('n2', 'n3')").await, 0);
        assert!(ctx.table("settings").await.unwrap().schema().field_with_name(None, "node").is_err(), "a built list's rows are the build's: no node");
    }

    /// On a member of many, a list read now asks each member a filter on `node` leaves (two that answer nothing here: no
    /// rows from them, the member's own all the same).
    #[tokio::test]
    async fn a_member_of_many_asks_only_the_members_named() {
        let lake = Lake::open(&format!("memory://each-{}", uuid::Uuid::new_v4().simple()), true, false, NodeState::unhosted()).await.expect("a lake in memory");
        let members = Some(("127.0.0.1:1".to_string(), vec!["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()]));
        let rows = within(members, async {
            let ctx = datafusion::prelude::SessionContext::new();
            for (name, table) in tables("SELECT * FROM pondra.metrics", &lake, true).unwrap() {
                ctx.register_table(name, table).unwrap();
            }
            let n = |sql: &'static str| {
                let ctx = ctx.clone();
                async move { ctx.sql(sql).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>() }
            };
            (n("SELECT * FROM metrics WHERE node = '127.0.0.1:1'").await, n("SELECT * FROM metrics").await)
        })
        .await;
        assert!(rows.0 > 0 && rows.0 == rows.1, "its own rows, and none from a member that doesn't answer: {rows:?}");
    }
}
