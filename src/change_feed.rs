//! `changes(t)` in a FROM (M4): a table's changes as rows, in the change feed's words (`change::feed`: each row with its
//! system columns and `_change_type`: insert, update_preimage, update_postimage, delete; a keyed table's upsert and
//! delete), the name written bare as `rows_behind` takes it: `SELECT * FROM changes(shop.orders) WHERE _version > 41`.
//!
//! The expander names the call's table `"changes:<t>"` (`table_factor`), as `t AT (…)` is named `"at:…"`; the node reads
//! that name as a table whose scan reads the feed when the query runs (`table`), from the commit after the one a
//! `_version >` (or `>=`, `=`) in the WHERE gives, to the query's own commit, so a reader that keeps its place reads only
//! what came since. Every column of each row is read, so the caller needs SELECT on every column (as `/watch`, Kafka's
//! and MCP's `changes` do).
use anyhow::Result;
use datafusion::sql::sqlparser::ast;

/// The name a call's table is read under: `"changes:shop.orders"`.
pub(crate) const PREFIX: &str = "changes:";

const SHAPE: &str = "changes(t) takes a table's name, written bare: changes(shop.orders)";

/// Whether `sql` may call `changes(…)`: the front then expands it (`front::expand_front`).
pub(crate) fn mentioned(sql: &str) -> bool {
    static CALL: crate::text::Look = crate::text::Look::new(&["changes"], || regex::Regex::new(r"(?i)\bchanges\s*\(").expect("a regex"));
    crate::text::contains_any_ci(sql, &["changes", "change\u{17f}"]) && CALL.is_match(sql) // (the regex only on a text with the word: its Unicode `(?i)` reads `ſ` as `s`, so that spelling is looked for too)
}

/// `changes(t)` in a FROM: its table named `"changes:<t>"` (this lake's name for it), read as the function's name unless
/// it has an alias, as Postgres reads a function in a FROM. Ok(false): not one.
pub fn table_factor(lake: &str, t: &mut ast::TableFactor) -> Result<bool> {
    let ast::TableFactor::Table { name, args: Some(args), alias, .. } = t else { return Ok(false) };
    if !crate::text::object(name).eq_ignore_ascii_case("changes") {
        return Ok(false);
    }
    let a = crate::text::own_args("changes", &args.args).map_err(|_| crate::codes::coded("42601", SHAPE))?;
    let table = match (a.given.as_slice(), a.named.is_empty()) {
        ([ast::Expr::Identifier(i)], true) => crate::text::ident(i),
        ([ast::Expr::CompoundIdentifier(parts)], true) => parts.iter().map(crate::text::ident).collect::<Vec<_>>().join("."),
        ([ast::Expr::Value(v)], true) => match &v.value {
            ast::Value::SingleQuotedString(s) => s.clone(), // (`changes('shop.orders')`, as `pondra.diff` takes a name)
            _ => return Err(crate::codes::coded("42601", SHAPE)),
        },
        _ => return Err(crate::codes::coded("42601", SHAPE)),
    };
    if table.contains('"') {
        return Err(crate::codes::coded("42601", SHAPE));
    }
    let table = crate::text::local_in(lake, &table).unwrap_or(table); // (an attached lake's `l.s.t`: `table` refuses it)
    if alias.is_none() {
        *alias = Some(ast::TableAlias { explicit: true, name: ast::Ident::new("changes"), columns: vec![], at: None });
    }
    let ast::TableFactor::Table { name, args, .. } = t else { unreachable!() };
    (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', format!("{PREFIX}{table}"))]), None);
    Ok(true)
}

/// Does this (expanded) SQL read a table's changes? Such a query runs on its node alone, as one reading a past does.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub fn read(sql: &str) -> bool { sql.contains("\"changes:") || mentioned(sql) } // (expanded, or as sent)

/// The tables of changes `sql` (expanded) reads, by their names in it.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub fn names(sql: &str) -> Vec<String> {
    static NAMES: crate::text::Look = crate::text::Look::new(&["changes"], || regex::Regex::new(r#""(changes:[^"]+)""#).expect("a regex"));
    let mut out: Vec<String> = NAMES.captures_iter(sql).map(|c| c[1].to_string()).collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(feature = "lake")]
pub use node::table;
#[cfg(feature = "lake")]
pub(crate) use node::changes;

#[cfg(feature = "lake")]
mod node {
    use crate::codes::coded;
    use crate::store::{table_key, Lake, TableMeta};
    use anyhow::Result;
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::TableType;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
    use datafusion::physical_plan::{execution_plan::*, stream::RecordBatchStreamAdapter, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties};
    use std::sync::{Arc, Weak};

    /// The table `name` (`changes:t`) stands for: `t`'s changes up to `upto`, as `scope` may read them. A table it
    /// doesn't know is one that isn't there (42P01, as a plain read says); one it knows but may not read every column
    /// of is refused (42501); a view has no changes kept (0A000), nor, yet, an attached lake's table.
    pub async fn table(lake: &Lake, name: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
        let t = name.strip_prefix(super::PREFIX).unwrap_or(name);
        let (other, local) = crate::ddl::resolve(lake, t).await?;
        if other.is_some() {
            return Err(coded("0A000", format!("changes({t}): an attached lake's changes aren't read yet; read them where that lake is served")));
        }
        if !scope.knows(&local) {
            return Err(coded("42P01", format!("no table {t}")));
        }
        let Some(meta) = lake.cat.meta(&table_key(&local)).await? else {
            if lake.cat.get_raw(&crate::ddl::query_key(&local)).await?.is_some() {
                return Err(coded("0A000", format!("changes({t}): {t} is a view, run over its tables as it is read, so it keeps no changes: read changes() of its tables")));
            }
            return Err(coded("42P01", format!("no table {t}")));
        };
        if !scope.whole() && (crate::sys::hidden(&local) || !scope.reads_all(&local)) {
            return Err(coded("42501", format!("permission denied: SELECT on every column of {t} (changes({t}) gives each row whole)")));
        }
        if let Some(f) = meta.kept_by() {
            return Err(TableMeta::kept_elsewhere(t, f, "its changes aren't in Pondra's log, so changes() can't read them"));
        }
        let schema = match crate::follow::grouped(lake, &local, &meta).await? {
            true => {
                crate::view_changes::shown(t, &meta)?; // (refused here, before anything runs)
                crate::view_changes::schema(&meta)?
            }
            false => crate::change::feed_schema(&meta)?,
        };
        Ok(Arc::new(Feed { lake: Arc::downgrade(&lake.arc()), table: local, upto, schema }))
    }

    /// The changes of `table` committed in (after, upto], as of commit `at` (None: now): a live view of totals' groups that
    /// changed (`view_changes`), any other table's rows (`change::feed`). One door for `changes(t)` and every follow.
    pub(crate) async fn changes(lake: &Lake, table: &str, after: u64, upto: Option<u64>, at: Option<u64>) -> Result<Vec<RecordBatch>> {
        match lake.cat.meta(&table_key(table)).await? {
            Some(meta) if crate::follow::grouped(lake, table, &meta).await? => crate::view_changes::feed(lake, table, &meta, after, upto, at).await,
            _ => crate::change::feed(lake, table, after, upto).await,
        }
    }

    /// A table's changes, read when the query runs. It holds its lake weakly: a plan kept for later holds no lake.
    #[derive(Debug)]
    struct Feed {
        lake: Weak<Lake>,
        table: String,
        upto: Option<u64>,
        schema: SchemaRef,
    }

    /// The commits a `_version` bound in a WHERE keeps: (after, upto). A filter of any other shape keeps every one.
    fn bounds(filters: &[Expr]) -> (u64, Option<u64>) {
        let (mut after, mut upto) = (0u64, None::<u64>);
        for f in filters {
            let Expr::BinaryExpr(BinaryExpr { left, op, right }) = f else { continue };
            let (op, n) = match (left.as_ref(), right.as_ref()) {
                (Expr::Column(c), Expr::Literal(v, _)) if c.name == crate::text::VERSION => (*op, v),
                (Expr::Literal(v, _), Expr::Column(c)) if c.name == crate::text::VERSION => match op.swap() {
                    Some(o) => (o, v),
                    None => continue,
                },
                _ => continue,
            };
            let n = match n {
                ScalarValue::Int64(Some(n)) => *n,
                ScalarValue::Int32(Some(n)) => *n as i64,
                ScalarValue::UInt64(Some(n)) => *n as i64,
                _ => continue,
            };
            let below = |n: i64| u64::try_from(n).unwrap_or(0);
            match op {
                Operator::Gt => after = after.max(below(n)),
                Operator::GtEq => after = after.max(below(n - 1)),
                Operator::Eq => {
                    after = after.max(below(n - 1));
                    upto = Some(upto.map_or(below(n), |u| u.min(below(n))));
                }
                Operator::Lt => upto = Some(upto.map_or(below(n - 1), |u| u.min(below(n - 1)))),
                Operator::LtEq => upto = Some(upto.map_or(below(n), |u| u.min(below(n)))),
                _ => {}
            }
        }
        (after, upto)
    }

    #[async_trait::async_trait]
    impl TableProvider for Feed {
        fn schema(&self) -> SchemaRef { self.schema.clone() }
        fn table_type(&self) -> TableType { TableType::Temporary }
        fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters.iter().map(|_| TableProviderFilterPushDown::Inexact).collect()) // (each still applied: `bounds` only narrows the commits read)
        }
        async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let all: Vec<usize> = (0..self.schema.fields().len()).collect();
            let projected = Arc::new(self.schema.project(projection.unwrap_or(&all))?);
            let (after, upto) = bounds(filters);
            let upto = match (upto, self.upto) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let props = PlanProperties::new(datafusion::physical_expr::EquivalenceProperties::new(projected.clone()), Partitioning::UnknownPartitioning(1), EmissionType::Final, Boundedness::Bounded);
            Ok(Arc::new(FeedExec { lake: self.lake.clone(), table: self.table.clone(), after, upto, at: self.upto, schema: self.schema.clone(), projection: projection.cloned(), projected, props: Arc::new(props) }))
        }
    }

    #[derive(Debug, Clone)]
    struct FeedExec {
        lake: Weak<Lake>,
        table: String,
        after: u64,
        upto: Option<u64>,
        at: Option<u64>, // (the statement's own commit: `upto` may be a bound in its WHERE)
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
        projected: SchemaRef,
        props: Arc<PlanProperties>,
    }

    impl datafusion::physical_plan::DisplayAs for FeedExec {
        fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "ChangesExec: table={}, after={}, upto={:?}", self.table, self.after, self.upto)
        }
    }

    impl ExecutionPlan for FeedExec {
        fn name(&self) -> &str { "ChangesExec" }
        fn properties(&self) -> &Arc<PlanProperties> { &self.props }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }
        fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>) -> datafusion::error::Result<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }
        fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { Ok(self) }
        fn execute(&self, _: usize, _: Arc<TaskContext>) -> datafusion::error::Result<SendableRecordBatchStream> {
            let me = self.clone();
            let read = async move {
                let lake = Lake::of(&me.lake)?;
                let rows = changes(&lake, &me.table, me.after, me.upto, me.at).await.map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
                let out: datafusion::error::Result<Vec<RecordBatch>> = rows.iter().map(|b| {
                    let b = RecordBatch::try_new(me.schema.clone(), b.columns().to_vec())?; // (its columns are the table's now: `shape`)
                    Ok(match &me.projection {
                        Some(p) => b.project(p)?,
                        None => b,
                    })
                }).collect();
                Ok::<_, datafusion::error::DataFusionError>(futures::stream::iter(out?.into_iter().map(Ok)))
            };
            use futures::{StreamExt, TryStreamExt};
            Ok(Box::pin(RecordBatchStreamAdapter::new(self.projected.clone(), futures::stream::once(read).try_flatten().boxed())))
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use datafusion::prelude::{col, lit};

        /// A `_version` bound narrows the commits read; any other filter reads them all.
        #[test]
        fn a_version_bound_narrows_the_commits_read() {
            let v = || col(crate::text::VERSION);
            assert_eq!(bounds(&[v().gt(lit(41i64))]), (41, None));
            assert_eq!(bounds(&[v().gt_eq(lit(41i64)), v().lt(lit(50i64))]), (40, Some(49)));
            assert_eq!(bounds(&[v().eq(lit(7i64))]), (6, Some(7)));
            assert_eq!(bounds(&[lit(41i64).lt(v())]), (41, None), "41 < _version");
            assert_eq!(bounds(&[col("id").gt(lit(41i64)), v().gt(lit(-3i64))]), (0, None));
        }

        /// The feed's last two columns: `_change_type` (never null), then `_changed_by`, who made the change (W1 P4: nullable).
        #[test]
        fn the_feed_ends_with_its_change_type_and_who_made_it() {
            use datafusion::arrow::datatypes::DataType;
            let s = crate::change::feed_schema(&TableMeta::with_columns(vec![("id".into(), "Int64".into())])).unwrap();
            let n = s.fields().len();
            let (kind, by) = (s.field(n - 2), s.field(n - 1));
            assert_eq!((kind.name().as_str(), kind.is_nullable()), ("_change_type", false));
            assert_eq!((by.name().as_str(), by.data_type(), by.is_nullable()), ("_changed_by", &DataType::Utf8, true));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewritten(sql: &str) -> Result<String> {
        let mut q = crate::expander::parse_query(sql)?;
        let ast::SetExpr::Select(s) = q.body.as_mut() else { return Err(anyhow::anyhow!("a select")) };
        let t = &mut s.from[0].relation;
        table_factor("shop_lake", t)?;
        Ok(t.to_string())
    }

    /// `changes(t)` becomes its table's name, read as `changes` unless it has an alias; a name of this lake's is its
    /// own; anything but one name is refused, naming the form.
    #[test]
    fn a_call_names_its_table_of_changes() {
        assert_eq!(rewritten("SELECT * FROM changes(shop.orders)").unwrap(), "\"changes:shop.orders\" AS changes");
        assert_eq!(rewritten("SELECT * FROM changes(shop_lake.shop.orders) AS c").unwrap(), "\"changes:shop.orders\" AS c");
        assert_eq!(rewritten("SELECT * FROM changes('t')").unwrap(), "\"changes:t\" AS changes");
        assert!(format!("{:#}", rewritten("SELECT * FROM changes(t, 4)").unwrap_err()).contains("written bare"));
        assert_eq!(names("SELECT * FROM \"changes:t\" AS changes JOIN \"changes:s.u\" ON true, \"changes:t\""), ["changes:s.u", "changes:t"]);
        assert!(mentioned("select * from CHANGES (t)") && !mentioned("SELECT changes_count FROM t"));
    }
}
