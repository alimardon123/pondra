//! `changes(t)` in a FROM (M4): a table's changes as rows, in the change feed's words (`change::feed`: each row with its
//! system columns and `_change_type`: insert, update_preimage, update_postimage, delete; a keyed table's upsert and
//! delete), the name written bare as `rows_behind` takes it: `SELECT * FROM changes(shop.orders) WHERE _version > 41`.
//!
//! `changes(t, since => x)` are those a reader who has `t` as it was at `x` hasn't seen: `x` a commit's number, a time or
//! `'now'`. Left out (or 0, or NULL: a place not kept yet), they are all of it: the rows as the oldest commit kept had them,
//! then each change after it. So a reader's first read and its next one are the same statement, with the place it kept.
//!
//! The expander names the call's table `"changes:<t>"` (`table_factor`), its `since` after it as written, as `t AT (…)` is
//! named `"at:…"`; the node reads that name as a table whose scan reads the changes when the query runs (`table`,
//! `story.rs`: from the log, and from the table's files what the log has let go), from its place, and from the commit after
//! the one a `_version >` (or `>=`, `=`) in the WHERE gives, to the query's own commit. Every column of each row is read, so
//! the caller needs SELECT on every column (as `/watch`, Kafka's and MCP's `changes` do).
//!
//! `WATCH t [SINCE x]` is the same read left open: the changes since `x` (`t`'s rows as they are now, where it doesn't say),
//! and then each one as it commits, until its client goes. The front reads it as a query over `pondra_watch(t, since => x)`
//! (`watch`), whose table's name begins `"watch:"`, and its rows go to the door as the plan makes them (`query::gather`).
use anyhow::Result;
use datafusion::sql::sqlparser::{ast, dialect::Dialect, parser::{Parser, ParserError}, tokenizer::Token};
use pondra_base::dialect::{spliced, Piece, Rest};
use std::ops::ControlFlow;

/// The name a call's table is read under: `"changes:shop.orders"`.
const PREFIX: &str = "changes:";

/// The name `WATCH t`'s table is read under: `"watch:shop.orders"`.
const WATCHED: &str = "watch:";

/// What stands between the table's name and its `since` there: a name holds no blank (`naming`).
const SINCE: &str = " since ";

const SHAPE: &str = "changes(t) takes a table's name, written bare, and since => the place to go on from: changes(shop.orders), changes(shop.orders, since => 41)";

/// Whether `sql` may call `changes(…)`: the front then expands it (`front::expand_front`).
pub(crate) fn mentioned(sql: &str) -> bool {
    static CALL: crate::text::Look = crate::text::Look::new(&["changes"], || regex::Regex::new(r"(?i)\bchanges\s*\(").expect("a regex"));
    crate::text::contains_any_ci(sql, &["changes", "change\u{17f}"]) && CALL.is_match(sql) // (the regex only on a text with the word: its Unicode `(?i)` reads `ſ` as `s`, so that spelling is looked for too)
        || sql.contains(WATCH)
}

/// The function `WATCH t` is read as a call of (`watch`).
const WATCH: &str = "pondra_watch(";

const WATCH_SHAPE: &str = "WATCH takes a table's name, and SINCE the place to go on from: WATCH shop.orders, WATCH shop.orders SINCE 41";

/// The front's pass of this module: `WATCH t [SINCE x]`, read by a hook of the fallback dialect.
pub(crate) fn pass() -> crate::passes::Pass {
    use crate::passes::{Hook, Parse, Pass, Run};
    let reads = &["WATCH t", "WATCH s.t SINCE 41", "WATCH \"T\" SINCE now() - INTERVAL '1 hour'", "WATCH t SINCE $1"];
    Pass { name: "change_feed.watch", order: 13, words: vec!["watch"], marks: vec![], literals: true, run: Run::Parse(Parse { claims: "watch", reads, hook: Hook::Statement(watch) }) }
}

/// `WATCH t` read as `SELECT * FROM pondra_watch(t)`, `WATCH t SINCE x` as `SELECT * FROM pondra_watch(t, since => x)`.
fn watch(d: &dyn Dialect, p: &mut Parser) -> Option<Result<ast::Statement, ParserError>> {
    let r = Rest::of(p);
    if !r.named(0, "watch") {
        return None;
    }
    let refused = |i: usize, why: &str| Some(Err(ParserError::ParserError(format!("{why}{}", r.ends_at(i)))));
    let named = |i: usize| matches!(r.token(i), Token::Word(_));
    if !named(1) {
        return refused(1, WATCH_SHAPE);
    }
    let mut to = 2;
    while matches!(r.token(to), Token::Period) && named(to + 1) {
        to += 2;
    }
    let mut read = vec![Piece::Text(format!("SELECT * FROM {WATCH}")), Piece::Same(1, to)];
    match () {
        _ if to == r.len() => {}
        _ if r.named(to, "since") && to + 1 < r.len() => read.extend([Piece::Text(", since =>".into()), Piece::Same(to + 1, r.len())]),
        _ if r.named(to, "since") => return refused(to + 1, WATCH_SHAPE),
        _ => return refused(to, &format!("{WATCH_SHAPE}. It sends a table's changes whole: to follow a query, make it a materialized view and WATCH that")),
    }
    read.push(Piece::Text(")".into()));
    spliced(d, p, vec![r.splice(0, r.len(), read)])
}

/// `changes(t)` in a FROM: its table named `"changes:<t>"` (this lake's name for it), read as the function's name unless
/// it has an alias, as Postgres reads a function in a FROM. Ok(false): not one.
pub fn table_factor(lake: &str, t: &mut ast::TableFactor) -> Result<bool> {
    let ast::TableFactor::Table { name, args: Some(args), alias, .. } = t else { return Ok(false) };
    let (function, prefix, shape) = match crate::text::object(name) {
        n if n.eq_ignore_ascii_case("changes") => ("changes", PREFIX, SHAPE),
        n if n == WATCH[..WATCH.len() - 1] => ("watch", WATCHED, WATCH_SHAPE),
        _ => return Ok(false),
    };
    let a = crate::text::own_args("changes", &args.args).map_err(|_| crate::codes::coded("42601", shape))?;
    let since = match a.named.as_slice() {
        [] => None,
        [(name, value)] if name == "since" => Some(crate::text::print(*value)),
        [(name, _), ..] if ["net", "name"].contains(&name.as_str()) => return Err(crate::codes::coded("0A000", format!("changes(t, {name} => …) isn't there yet: use changes(t, since => x) and keep the place yourself, last_commit()"))),
        _ => return Err(crate::codes::coded("42601", shape)),
    };
    let table = match a.given.as_slice() {
        [ast::Expr::Identifier(i)] => crate::text::ident(i),
        [ast::Expr::CompoundIdentifier(parts)] => parts.iter().map(crate::text::ident).collect::<Vec<_>>().join("."),
        [ast::Expr::Value(v)] => match &v.value {
            ast::Value::SingleQuotedString(s) => s.clone(), // (`changes('shop.orders')`, as `pondra.diff` takes a name)
            _ => return Err(crate::codes::coded("42601", shape)),
        },
        _ => return Err(crate::codes::coded("42601", shape)),
    };
    if table.contains('"') {
        return Err(crate::codes::coded("42601", shape));
    }
    let table = crate::text::local_in(lake, &table).unwrap_or(table); // (an attached lake's `l.s.t`: `table` refuses it)
    if alias.is_none() {
        *alias = Some(ast::TableAlias { explicit: true, name: ast::Ident::new(function), columns: vec![], at: None });
    }
    let ast::TableFactor::Table { name, args, .. } = t else { unreachable!() };
    let asked = since.map_or_else(|| format!("{prefix}{table}"), |since| format!("{prefix}{table}{SINCE}{since}"));
    (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', asked)]), None);
    Ok(true)
}

/// The table a name `table_factor` wrote reads the changes of, and the place it asks for them since, as written.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub(crate) fn asked(name: &str) -> Option<(&str, Option<&str>)> {
    let t = name.strip_prefix(PREFIX).or_else(|| name.strip_prefix(WATCHED))?;
    Some(t.split_once(SINCE).map_or((t, None), |(t, since)| (t, Some(since))))
}

/// Is `sql`, a statement as sent, a WATCH?
#[cfg_attr(not(all(feature = "lake", feature = "doors")), allow(dead_code))] // (the Postgres door's)
pub(crate) fn watches(sql: &str) -> bool { crate::text::head(sql) == "watch" }

/// What the Postgres port says as a WATCH begins.
#[cfg_attr(not(all(feature = "lake", feature = "doors")), allow(dead_code))]
pub(crate) const ON_AND_ON: &str = "WATCH goes on until you cancel it. A client that shows a query's rows at its end shows none of these: use COPY (WATCH t) TO STDOUT, or read them as they come (a cursor, single-row mode)";

/// The place in a name `table_factor` wrote, where it holds a placeholder (`since => $1`): `put`, which puts the values in, gets
/// it as an expression, and what it leaves is written back. The name is no expression, so whatever puts values into a text the
/// front has read asks this of each of its relations (an EXECUTE's: `set::Arguments`; a request's: `routines::bind_as`).
pub(crate) fn filled<B>(name: &mut ast::ObjectName, put: impl FnOnce(&mut ast::Expr) -> ControlFlow<B>) -> ControlFlow<B> {
    let [ast::ObjectNamePart::Identifier(i)] = name.0.as_mut_slice() else { return ControlFlow::Continue(()) };
    let Some((head, since)) = i.value.split_once(SINCE).filter(|(head, since)| [PREFIX, WATCHED].iter().any(|p| head.starts_with(p)) && since.contains('$')) else { return ControlFlow::Continue(()) };
    let Ok(mut x) = crate::parsed::expression(since) else { return ControlFlow::Continue(()) };
    put(&mut x)?;
    i.value = format!("{head}{SINCE}{}", crate::text::print(&x));
    ControlFlow::Continue(())
}

/// Does this (expanded) SQL read a table's changes? Such a query runs on its node alone, as one reading a past does.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub fn read(sql: &str) -> bool { sql.contains("\"changes:") || endless(sql) || mentioned(sql) } // (expanded, or as sent)

/// Does this (expanded) SQL go on for as long as its client reads it (`WATCH t`)?
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub fn endless(sql: &str) -> bool { sql.contains("\"watch:") }

/// The tables of changes `sql` (expanded) reads, by their names in it.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's: a page keeps no changes)
pub fn names(sql: &str) -> Vec<String> {
    static NAMES: crate::text::Look = crate::text::Look::new(&["changes", "watch"], || regex::Regex::new(r#""((?:changes|watch):(?:[^"]|"")+)""#).expect("a regex"));
    let mut out: Vec<String> = NAMES.captures_iter(sql).map(|c| c[1].replace("\"\"", "\"")).collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(feature = "lake")]
mod story;
#[cfg(feature = "lake")]
pub use node::table;
#[cfg(all(feature = "lake", feature = "doors"))]
pub(crate) use story::after_time;
#[cfg(feature = "lake")]
pub(crate) use story::first_segment;

#[cfg(feature = "lake")]
mod node {
    use super::story::{self, Asked, Form, Since};
    use crate::codes::coded;
    use crate::store::{table_key, Lake, TableMeta};
    use anyhow::{Context, Result};
    use datafusion::arrow::datatypes::{DataType, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::{view::ViewTable, Session, TableProvider};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{exec_err, ScalarValue};
    use datafusion::datasource::{provider_as_source, TableType};
    use datafusion::error::{DataFusionError, Result as DfResult};
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::{BinaryExpr, ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableProviderFilterPushDown, Volatility};
    use datafusion::physical_plan::{execution_plan::*, stream::RecordBatchStreamAdapter, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties};
    use futures::{StreamExt, TryStreamExt};
    use std::sync::{Arc, LazyLock, Weak};

    /// The table `name` (`changes:t`, `changes:t since x`) stands for: `t`'s changes up to `upto`, as `scope` may read them. A
    /// table it doesn't know is one that isn't there (42P01, as a plain read says); one it knows but may not read every column
    /// of is refused (42501); a view has no changes kept (0A000), nor, yet, an attached lake's table.
    pub async fn table(lake: &Lake, name: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
        let (t, since) = super::asked(name).unwrap_or((name, None));
        let form = if name.starts_with(super::WATCHED) { Form::Watch } else { Form::Changes };
        let said = form.said(t, None::<&str>);
        let (other, local) = crate::ddl::resolve(lake, t).await?;
        if other.is_some() {
            return Err(coded("0A000", format!("{said}: an attached lake's changes aren't read yet; read them where that lake is served")));
        }
        if !scope.knows(&local) {
            return Err(coded("42P01", format!("no table {t}")));
        }
        let Some(meta) = lake.cat.meta(&table_key(&local)).await? else {
            if lake.cat.get_raw(&crate::ddl::query_key(&local)).await?.is_some() {
                return Err(coded("0A000", format!("{said}: {t} is a view, run over its tables as it is read, so it keeps no changes: make it a MATERIALIZED VIEW, or read its tables' changes")));
            }
            return Err(coded("42P01", format!("no table {t}")));
        };
        if !scope.whole() && (crate::sys::hidden(&local) || !scope.reads_all(&local)) {
            return Err(coded("42501", format!("permission denied: SELECT on every column of {t} ({said} gives each row whole)")));
        }
        if let Some(f) = meta.kept_by() {
            return Err(TableMeta::kept_elsewhere(t, f, "its changes aren't in Pondra's log, so there are none to read"));
        }
        crate::follow::refuse_grouped(lake, &local, &meta).await?; // (a GROUP BY view's partial rows: no changes of them to read)
        let feed: Arc<dyn TableProvider> = Arc::new(Feed { lake: Arc::downgrade(&lake.arc()), table: local, upto, schema: shape(&meta)?, reader: Reader(scope.clone()), form });
        let Some(since) = since else { return Ok(feed) };
        // (a filter over all of them that the feed's own read takes (`scan`), so the place is worked out as any value of the
        // statement is: with its parameters, at its moment, in its session's zone)
        let since = SINCE.call(vec![datafusion::prelude::col(crate::text::VERSION), place(lake, &form.said(t, Some(since)), since, scope).await?]);
        let read = LogicalPlanBuilder::scan("changes", provider_as_source(feed), None)?.filter(since)?.build()?;
        Ok(Arc::new(ViewTable::new(read, None)))
    }

    /// `since`'s value as the statement's plan holds it: an expression with no column, read as the rest of its query is.
    /// (`said`: the call, or the WATCH, as its refusals name it.)
    async fn place(lake: &Lake, said: &str, since: &str, scope: &crate::rights::Scope) -> Result<Expr> {
        let what = || said.to_string();
        let sql = crate::front::expand(&crate::host::Asking::of(lake, scope), &format!("SELECT ({since})"), &std::collections::HashMap::new()).await.with_context(what)?;
        // (planned where no table is: a place that read one would move with it, unseen by what keeps an answer or a view)
        let of_a_table = || coded("0A000", format!("{}: its value reads a table, which since doesn't: make it a variable first, SET VARIABLE v = (SELECT …), and give $v", what()));
        let plan = lake.session().state().create_logical_plan(&sql).await.map_err(anyhow::Error::from).map_err(|e| match crate::codes::of(&e) {
            "42P01" => of_a_table(),
            _ => e.context(what()),
        })?;
        match plan {
            LogicalPlan::Projection(p) if p.expr.len() == 1 && matches!(*p.input, LogicalPlan::EmptyRelation(_)) => {
                let value = p.expr.into_iter().next().expect("one").unalias_nested().data;
                match value.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_))))? {
                    true => Err(of_a_table()),
                    false => Ok(value),
                }
            }
            _ => Err(coded("42601", format!("{}: since takes one value", what()))),
        }
    }

    /// `pondra_since(_version, x)`: whether a change came after the place `x`. No row is ever asked: the feed's read answers it
    /// (`Feed::scan`), as it alone knows where each place is.
    static SINCE: LazyLock<ScalarUDF> = LazyLock::new(|| ScalarUDF::new_from_impl(After { signature: Signature::any(2, Volatility::Immutable) }));

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct After {
        signature: Signature,
    }

    impl ScalarUDFImpl for After {
        fn name(&self) -> &str { "pondra_since" }
        fn signature(&self) -> &Signature { &self.signature }
        fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(DataType::Boolean) }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("changes(t, since => x) was planned apart from its table") }
    }

    /// `pondra_since(_version, x)`'s place, `x`.
    fn since_of(f: &Expr) -> Option<&Expr> {
        match f {
            Expr::ScalarFunction(f) if f.func.name() == "pondra_since" => f.args.get(1),
            _ => None,
        }
    }

    /// The feed's columns: the table's, its system columns, `_change_type` and `_changed_by`, under the names SQL knows (`change::feed`).
    fn shape(meta: &TableMeta) -> Result<SchemaRef> { crate::change::feed_schema(meta) }

    /// A table's changes, read when the query runs. It holds its lake weakly: a plan kept for later holds no lake.
    #[derive(Debug)]
    struct Feed {
        lake: Weak<Lake>,
        table: String,
        upto: Option<u64>,
        schema: SchemaRef,
        reader: Reader,
        form: Form,
    }

    /// Whose read it is.
    #[derive(Clone)]
    struct Reader(crate::rights::Scope);

    impl std::fmt::Debug for Reader {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Reader") }
    }

    impl Feed {
        /// The place `since` says, worked out as `session` reads it.
        fn place(&self, session: &dyn Session, since: &Expr) -> DfResult<Since> {
            let none = datafusion::common::DFSchema::empty();
            let row = RecordBatch::try_new_with_options(Arc::new(datafusion::arrow::datatypes::Schema::empty()), vec![], &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)))?;
            let v = match session.create_physical_expr(since.clone(), &none)?.evaluate(&row)? {
                ColumnarValue::Scalar(v) => v,
                ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0)?,
            };
            Since::of(self.form, &self.table, &v, &crate::zones::session_text(session.config_options())).map_err(crate::codes::for_datafusion)
        }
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
        fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
            // (its own place is this read's to heed; any other is applied again over it: `bounds` only narrows the commits read)
            Ok(filters.iter().map(|f| if since_of(f).is_some() { TableProviderFilterPushDown::Exact } else { TableProviderFilterPushDown::Inexact }).collect())
        }
        async fn scan(&self, session: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
            let all: Vec<usize> = (0..self.schema.fields().len()).collect();
            let projected = Arc::new(self.schema.project(projection.unwrap_or(&all))?);
            let since = filters.iter().find_map(since_of).map(|x| self.place(session, x)).transpose()?.unwrap_or(Since::Nothing);
            let filters: Vec<Expr> = filters.iter().filter(|f| since_of(f).is_none()).cloned().collect();
            let (after, upto) = bounds(&filters);
            let upto = match (upto, self.upto) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let asked = Asked { form: self.form, table: self.table.clone(), since, after, upto, filters, projection: projection.cloned() };
            let (gives, ends) = match self.form == Form::Watch {
                true => (EmissionType::Incremental, Boundedness::Unbounded { requires_infinite_memory: false }),
                false => (EmissionType::Final, Boundedness::Bounded),
            };
            let props = PlanProperties::new(datafusion::physical_expr::EquivalenceProperties::new(projected.clone()), Partitioning::UnknownPartitioning(1), gives, ends);
            Ok(Arc::new(FeedExec { lake: self.lake.clone(), asked, projected, props: Arc::new(props), reader: self.reader.clone() }))
        }
    }

    #[derive(Debug, Clone)]
    struct FeedExec {
        lake: Weak<Lake>,
        asked: Asked,
        projected: SchemaRef,
        props: Arc<PlanProperties>,
        reader: Reader,
    }

    impl datafusion::physical_plan::DisplayAs for FeedExec {
        fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            let of = if self.asked.form == Form::Watch { "WatchExec" } else { "ChangesExec" };
            write!(f, "{of}: table={}, since={:?}, after={}, upto={:?}", self.asked.table, self.asked.since, self.asked.after, self.asked.upto)
        }
    }

    impl ExecutionPlan for FeedExec {
        fn name(&self) -> &str { "ChangesExec" }
        fn properties(&self) -> &Arc<PlanProperties> { &self.props }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }
        fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>) -> DfResult<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }
        fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> { Ok(self) }
        fn execute(&self, _: usize, task: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
            let (me, projected) = (self.clone(), self.projected.clone());
            let read = async move {
                let lake = Lake::of(&me.lake)?;
                // (what the statement's memory goes through is this read's too)
                let ctx = lake.session_on(task.session_config().target_partitions(), Some(&|_| task.runtime_env().memory_pool.clone()));
                let rows = match me.asked.form == Form::Watch {
                    true => story::watch(lake, ctx, me.asked, me.reader.0).await,
                    false => story::read(&lake, &ctx, &me.asked, &me.reader.0).await,
                };
                let rows = rows.map_err(crate::codes::for_datafusion)?;
                Ok::<_, DataFusionError>(rows.map(move |b| {
                    let b = b.map_err(crate::codes::for_datafusion)?;
                    // (its columns are the table's now: `shape`)
                    let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                    Ok(RecordBatch::try_new_with_options(projected.clone(), b.columns().to_vec(), &options)?)
                }))
            };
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
            let s = shape(&TableMeta::with_columns(vec![("id".into(), "Int64".into())])).unwrap();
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

    /// `WATCH t [SINCE x]` is a query over a table of its own, which only its door reads (`endless`); anything after is refused,
    /// saying what does that.
    #[test]
    fn a_watch_is_a_query_over_its_tables_changes() {
        let read = |sql: &str| crate::parsed::pondra(sql).map(|s| crate::text::text(&s));
        for (sql, call) in [
            ("WATCH t", "pondra_watch(t)"),
            ("watch shop.\"Orders\" since 41", "pondra_watch(shop.\"Orders\", since => 41)"),
            ("WATCH t SINCE now() - INTERVAL '1 hour'", "pondra_watch(t, since => now() - INTERVAL '1 hour')"),
            ("WATCH t SINCE $1", "pondra_watch(t, since => $1)"),
        ] {
            assert_eq!(read(sql).unwrap(), format!("SELECT * FROM {call}"), "{sql}");
            assert!(watches(sql) && mentioned(&read(sql).unwrap()) && !endless(sql), "{sql}");
            assert!(crate::past_names::read_at(&crate::parsed::pondra(sql).unwrap()) && crate::passes::get().wants(sql).any().unwrap(), "{sql}: the front expands it");
        }
        let name = rewritten("SELECT * FROM pondra_watch(shop.orders, since => 41)").unwrap();
        assert_eq!(name, "\"watch:shop.orders since 41\" AS watch");
        assert!(endless(&name) && super::read(&name) && !endless("\"changes:t\""));
        assert_eq!(asked(&names(&name)[0]), Some(("shop.orders", Some("41"))));
        for (sql, why) in [("WATCH", "takes a table's name"), ("WATCH t SINCE", "the place to go on from"), ("WATCH t WHERE id = 1", "make it a materialized view"), ("WATCH t, u", "make it a materialized view")] {
            let e = read(sql).unwrap_err().to_string();
            assert!(e.contains(why), "{sql}: {e}");
        }
    }

    /// `since` goes with the name, as written, and is read back from it; what isn't there yet is refused by its name.
    #[test]
    fn a_calls_place_goes_with_its_name() {
        let said = |since: &str| rewritten(&format!("SELECT * FROM changes(shop.orders, since => {since}) AS c"));
        for since in ["41", "'now'", "$1", "now() - INTERVAL '1 hour'", "'2026-12-01 10:00'::TIMESTAMP", "coalesce(NULL, \"a since b\")"] {
            let name = said(since).unwrap();
            let [read] = names(&format!("SELECT * FROM {name}")).try_into().unwrap();
            assert_eq!(asked(&read), Some(("shop.orders", Some(since))), "{name}");
        }
        assert_eq!(asked("changes:shop.orders"), Some(("shop.orders", None)));
        assert_eq!(asked("shop.orders"), None);
        // (a value put where its placeholder stands, as an EXECUTE's is; a name that holds none is left as it is)
        let given = |name: &str| {
            let mut name = ast::ObjectName::from(vec![ast::Ident::with_quote('"', name)]);
            let put = |e: &mut ast::Expr| {
                if e.to_string() == "$1" {
                    *e = crate::parsed::expression("'it''s'").unwrap();
                }
                ControlFlow::<()>::Continue(())
            };
            let _ = filled(&mut name, |x| crate::walk::visit_expressions_mut(x, put));
            name.to_string()
        };
        assert_eq!(given("changes:shop.orders since coalesce($1, 0)"), "\"changes:shop.orders since coalesce('it''s', 0)\"");
        assert_eq!([given("changes:shop.orders since 41"), given("changes:$1"), given("$1")], ["\"changes:shop.orders since 41\"", "\"changes:$1\"", "\"$1\""]);
        for (call, code, words) in [("t, name => 'n'", "0A000", "last_commit()"), ("t, net => true, since => 4", "0A000", "last_commit()"), ("t, upto => 4", "42601", "since =>"), ("since => 4", "42601", "since =>")] {
            let e = rewritten(&format!("SELECT * FROM changes({call})")).unwrap_err();
            assert_eq!((crate::codes::of(&e), format!("{e:#}").contains(words)), (code, true), "{call}: {e:#}");
        }
    }
}
