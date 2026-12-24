//! `array_agg(DISTINCT x ORDER BY x)` in the order it asks for. DataFusion reads the rows of a GROUP BY in one order for all of its
//! aggregates, and one that asks for the reverse is turned round (`reverse_expr`): it takes the rows from the back. A DISTINCT one
//! sorts its own values, by the order it was left with, so beside `array_agg(n ORDER BY x DESC, n)` its list came out backwards
//! without a word (55.1, 12-22). `upright` gives it the order it was written with, and `string_agg` goes through it too.
//!
//! One that says no order gives its values from the least to the greatest (`DistinctSorted`).
//!
//! `array_agg(x ORDER BY y)` and `string_agg(x, ',' ORDER BY y)` under a GROUP BY take their rows in order, from a sort by group
//! and then by `y` (`ListsInOrder`).
use crate::optimize::{any_exec, execs_up, wants, Looks, PhysicalLooks};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, Result, ScalarValue};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::functions_nested::{extract::array_element_udf, sort::array_sort_udf, string::array_to_string_udf};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{cast, lit, when, Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Documentation, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, Projection, ReversedUDAF, Signature};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{replace_children_if_necessary, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Registers `array_agg` under DataFusion's name for it.
pub(crate) fn register(ctx: &SessionContext) { ctx.register_udaf(lists()); }

fn lists() -> AggregateUDF { AggregateUDF::from(Lists(AggregateUDF::from(ArrayAgg::default()))) }

/// `make`'s accumulator, a DISTINCT one's order the one it was written with.
pub(crate) fn upright(args: AccumulatorArgs, make: impl FnOnce(AccumulatorArgs) -> Result<Box<dyn Accumulator>>) -> Result<Box<dyn Accumulator>> {
    if !(args.is_distinct && args.is_reversed) {
        return make(args);
    }
    let written: Vec<PhysicalSortExpr> = args.order_bys.iter().map(|o| o.reverse()).collect();
    make(AccumulatorArgs { order_bys: &written, is_reversed: false, ..args })
}

/// DataFusion's `array_agg`, its DISTINCT `upright`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Lists(AggregateUDF);

impl AggregateUDFImpl for Lists {
    fn name(&self) -> &str { self.0.name() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.return_type(types) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { self.0.state_fields(args) }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { upright(args, |args| self.0.accumulator(args)) }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { self.0.groups_accumulator_supported(args) }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> { self.0.create_groups_accumulator(args) }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.0.order_sensitivity() }
    fn with_beneficial_ordering(self: Arc<Self>, sorted: bool) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(self.0.clone().with_beneficial_ordering(sorted)?.map(|f| Arc::new(Lists(f)) as Arc<dyn AggregateUDFImpl>))
    }
    // (DataFusion's reversed `array_agg` is its own: this one, reversed, is this one)
    fn reverse_expr(&self) -> ReversedUDAF { ReversedUDAF::Reversed(Arc::new(lists())) }
    fn supports_null_handling_clause(&self) -> bool { true }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
}

/// `array_agg(DISTINCT x)` and `string_agg(DISTINCT x, ',')` that say no order give their values from the least to the
/// greatest, NULL last, as Postgres does, which sorts them to drop the repeats. DataFusion's came in its hash table's order,
/// another one from run to run once several threads fill it. The list is sorted when it is made, each group's own values: an
/// ORDER BY in the aggregate would sort every row first, and keep the repeats from being dropped by a GROUP BY.
#[derive(Debug)]
pub struct DistinctSorted;

impl Looks for DistinctSorted {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { unsorted(e).is_some() }
}

impl AnalyzerRule for DistinctSorted {
    fn name(&self) -> &str { "pondra_distinct_sorted" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        crate::optimize::plans_told(plan, &mut |p| match p {
            LogicalPlan::Aggregate(a) if wants(self, &LogicalPlan::Aggregate(a.clone()), config) => sorted(a),
            p => Ok(Transformed::no(p)),
        })
        .data()
    }
}

/// The function of `e`, a DISTINCT list or joined text that says no order.
fn unsorted(e: &Expr) -> Option<&datafusion::logical_expr::expr::AggregateFunction> {
    let Expr::AggregateFunction(f) = e else { return None };
    let separated = || matches!(f.params.args.get(1), Some(Expr::Literal(v, _)) if !v.is_null());
    let known = match f.func.name() { "array_agg" => true, "string_agg" => separated(), _ => false };
    (known && f.params.distinct && f.params.order_by.is_empty()).then_some(f)
}

/// Whether Arrow sorts values of `field` as SQL does: not a JSONB, whose text is what is held, an interval, or a value of several.
fn plain(field: &FieldRef) -> bool {
    let t = field.data_type();
    field.metadata().get(crate::type_names::MARK).is_none_or(|m| m != "jsonb")
        && (t.is_numeric() || t.is_string() || matches!(t, DataType::Boolean | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(..)))
}

/// An aggregation with each such list sorted by a projection above it, under the name it had.
fn sorted(mut a: Aggregate) -> Result<Transformed<LogicalPlan>> {
    let (was, rows) = (a.schema.clone(), a.input.schema().clone());
    let groups = was.fields().len() - a.aggr_expr.len();
    let mut above: Vec<Expr> = was.columns().into_iter().map(Expr::Column).collect();
    let mut any = false;
    for (i, e) in a.aggr_expr.iter_mut().enumerate() {
        let Some(f) = unsorted(crate::kept_order::unnamed(e)) else { continue };
        if !plain(&f.params.args[0].to_field(&rows)?.1) {
            continue;
        }
        let mut f = f.clone();
        let separator = (f.params.args.len() > 1).then(|| f.params.args.remove(1));
        if separator.is_some() {
            f.func = Arc::new(lists());
            if !f.params.args[0].get_type(&rows)?.is_string() {
                f.params.args = f.params.args.into_iter().map(|x| cast(x, DataType::Utf8)).collect();
            }
        }
        let name = format!("__pondra_distinct_{i}");
        let list = array_sort_udf().call(vec![Expr::Column(Column::from_name(&name)), lit("ASC"), lit("NULLS LAST")]);
        *e = Expr::AggregateFunction(f).alias(&name);
        let (of, field) = was.qualified_field(groups + i);
        above[groups + i] = match separator {
            None => list,
            // (NULL where every value is: the least is one then)
            Some(by) => {
                let least = array_element_udf().call(vec![list.clone(), lit(1i64)]);
                cast(when(least.is_not_null(), array_to_string_udf().call(vec![list, by])).otherwise(lit(ScalarValue::Utf8(None)))?, field.data_type().clone())
            }
        }
        .alias_qualified(of.cloned(), field.name());
        any = true;
    }
    if !any {
        return Ok(Transformed::no(LogicalPlan::Aggregate(a)));
    }
    let made = Aggregate::try_new(a.input, a.group_expr, a.aggr_expr)?;
    Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(above, Arc::new(LogicalPlan::Aggregate(made)))?)))
}

/// Each group's lists and joined texts that ask for one same order are made of rows that come in it: the rows go to their
/// group's partition, are sorted there by group and then by that order, and the aggregate, with no order of its own to keep, adds
/// each value to the end of its group's and hands a group up at its last row. DataFusion sorts each partition's rows by that
/// order alone, and keeps every value beside its place in the order, as single values, to put the partitions' lists together:
/// 30 s of CPU for 3 M rows in 460,000 groups, where DuckDB took 4.
///
/// After the rule that places the sorts and the exchanges, and only where it put a sort there: rows that came in the order
/// already need none.
#[derive(Debug)]
pub(crate) struct ListsInOrder;

impl PhysicalLooks for ListsInOrder {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| in_two_steps(p).is_some()) }
}

impl PhysicalOptimizerRule for ListsInOrder {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let one = match in_two_steps(&p) {
                Some((first, rows, exchange)) => in_one_step(first, rows, exchange)?,
                None => None,
            };
            Ok(match one {
                Some(one) if one.schema().fields() == p.schema().fields() => Transformed::yes(one),
                _ => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "lists_in_order" }

    fn schema_check(&self) -> bool { true }
}

/// Where `plan` is a GROUP BY's second step with such a list or text: its first step, the rows that has without the sort under
/// it, and the exchange between the two. Not one that hands its groups up in an order, as its rows came: a step above may count on it.
fn in_two_steps(plan: &Arc<dyn ExecutionPlan>) -> Option<(&AggregateExec, Arc<dyn ExecutionPlan>, &RepartitionExec)> {
    let last = plan.downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::FinalPartitioned && a.limit_options().is_none() && plan.output_ordering().is_none())?;
    let exchange = last.input().downcast_ref::<RepartitionExec>()?;
    let first = exchange.input().downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::Partial && a.group_expr().is_single() && !a.group_expr().is_empty())?;
    let mut ordered = first.aggr_expr().iter().filter(|a| !a.order_bys().is_empty()).peekable();
    let order = ordered.peek()?.order_bys();
    let kept = |a: &Arc<AggregateFunctionExpr>| matches!(a.fun().name(), "array_agg" | "string_agg") && !a.is_distinct() && !a.is_reversed() && a.order_bys() == order;
    // (lists that all leave rows out by a FILTER would have every row sorted for the few they keep)
    let every_row = first.aggr_expr().iter().zip(first.filter_expr()).any(|(a, filter)| !a.order_bys().is_empty() && filter.is_none());
    let rows = (ordered.all(kept) && every_row).then(|| unsorted_rows(first.input()))??;
    Some((first, rows, exchange))
}

/// `plan` without its sort, which may stand under the columns it picks.
fn unsorted_rows(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return sort.fetch().is_none().then(|| Arc::clone(sort.input()));
    }
    let picked = plan.downcast_ref::<ProjectionExec>()?;
    replace_children_if_necessary(Arc::clone(plan), vec![unsorted_rows(picked.input())?]).ok()
}

/// Whether a sort by `e` puts the rows a GROUP BY takes for one group together as equals: not where `e` draws anew each time it is
/// asked (`random()`), nor for a float, whose -0.0 and 0.0 are one group and two places in a sort, but as its key.
pub(crate) fn sorts_as_groups(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let key = e.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| f.name() == "pondra_order_key");
    !is_volatile(e) && (key || e.data_type(schema).is_ok_and(|t| !pondra_base::nested::holds(&t, &|t| t.is_floating())))
}

/// The GROUP BY of `first` in one step over its rows sorted by group and then by the order its lists ask for; None where a sort
/// by its columns would not put a group's rows together as equals.
fn in_one_step(first: &AggregateExec, rows: Arc<dyn ExecutionPlan>, exchange: &RepartitionExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let schema = first.input_schema();
    let keys = first.group_expr().input_exprs();
    if !keys.iter().all(|e| sorts_as_groups(e, &schema)) {
        return Ok(None);
    }
    let order = first.aggr_expr().iter().find(|a| !a.order_bys().is_empty()).map(|a| a.order_bys().to_vec()).unwrap_or_default();
    let Some(order) = LexOrdering::new(keys.iter().cloned().map(PhysicalSortExpr::new_default).chain(order)) else { return Ok(None) };
    let by_group = RepartitionExec::try_new(rows, Partitioning::Hash(keys, exchange.partitioning().partition_count()))?;
    let sorted = SortExec::new(order, Arc::new(by_group)).with_preserve_partitioning(true);
    let plain = |a: &Arc<AggregateFunctionExpr>| -> Result<Arc<AggregateFunctionExpr>> {
        if a.order_bys().is_empty() {
            return Ok(Arc::clone(a));
        }
        let mut made = AggregateExprBuilder::new(Arc::new(a.fun().clone()), a.expressions()).schema(Arc::clone(&schema)).alias(a.name()).with_ignore_nulls(a.ignore_nulls());
        if let Some(said) = a.human_display() {
            made = made.human_display(said).human_display_alias(a.human_display_alias().unwrap_or_default()); // (the plan's line says the order still)
        }
        Ok(Arc::new(made.build()?))
    };
    let lists = first.aggr_expr().iter().map(plain).collect::<Result<Vec<_>>>()?;
    let one = AggregateExec::try_new(AggregateMode::SinglePartitioned, first.group_expr().clone(), lists, first.filter_expr().to_vec(), Arc::new(sorted), Arc::clone(&schema))?;
    Ok(Some(Arc::new(one)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::arrow::util::display::array_value_to_string;

    /// Lists and texts of groups of rows that share places in the order, beside aggregates that ask for none: each group's rows
    /// in the order asked for, from one step over rows sorted by group; two orders in one SELECT, a DISTINCT and no GROUP BY
    /// stay as they were.
    #[tokio::test]
    async fn a_groups_lists_come_in_their_order() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new().with_target_partitions(4), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT v, nullif(v * 7919 % 211, 3) AS g, nullif(v * 104729 % 97, 5) AS o, nullif(v % 10, 4) AS d, v % 2 AS k FROM generate_series(0, 19999) x(v)";
        ctx.sql(made).await.unwrap().collect().await.unwrap();
        // (a column only WHERE reads: the sort stands under the columns that are left)
        for from in ["t", "t WHERE k < 2"] {
            let sql = format!("SELECT g, array_agg(v ORDER BY o DESC NULLS LAST, v), string_agg(d::text, ',' ORDER BY o DESC NULLS LAST, v), \
                       string_agg(v::text, '-' ORDER BY o DESC NULLS LAST, v) FILTER (WHERE d = 7), count(*), sum(v)::bigint FROM {from} GROUP BY g");
            let read = crate::engine::sql(&ctx, &sql).await.unwrap();
            let plan = datafusion::physical_plan::displayable(read.clone().create_physical_plan().await.unwrap().as_ref()).indent(false).to_string();
            assert!(plan.contains("SinglePartitioned") && !plan.contains("mode=Partial"), "{plan}");
            let mut seen = 0;
            for b in read.collect().await.unwrap() {
                for i in 0..b.num_rows() {
                    let g = b.column(0).is_valid(i).then(|| b.column(0).as_primitive::<Int64Type>().value(i));
                    let mut rows: Vec<i64> = (0..20_000).filter(|v| Some(v * 7919 % 211).filter(|g| *g != 3) == g).collect();
                    rows.sort_by_key(|v| (Some(v * 104_729 % 97).filter(|o| *o != 5).map_or(i64::MAX, |o| -o), *v));
                    let text = |at: usize| array_value_to_string(b.column(at), i).unwrap();
                    let joined = |of: Vec<String>, by: &str| of.join(by);
                    assert_eq!(text(1), format!("[{}]", joined(rows.iter().map(i64::to_string).collect(), ", ")), "{g:?}");
                    assert_eq!(text(2), joined(rows.iter().filter(|v| *v % 10 != 4).map(|v| (v % 10).to_string()).collect(), ","), "{g:?}");
                    assert_eq!(text(3), joined(rows.iter().filter(|v| *v % 10 == 7).map(i64::to_string).collect(), "-"), "{g:?}");
                    assert_eq!((text(4), text(5)), (rows.len().to_string(), rows.iter().sum::<i64>().to_string()), "{g:?}");
                    seen += rows.len();
                }
            }
            assert_eq!(seen, 20_000);
        }
        for sql in [
            "SELECT g, array_agg(v ORDER BY o), array_agg(v ORDER BY o DESC, v) FROM t GROUP BY g",
            "SELECT g, array_agg(DISTINCT d ORDER BY d) FROM t GROUP BY g",
            "SELECT g, array_agg(v ORDER BY o, v), first_value(v ORDER BY v) FROM t GROUP BY g",
            "SELECT string_agg(v::text, ',' ORDER BY o, v) FROM t",
            "SELECT g, array_agg(v ORDER BY v DESC) FROM (SELECT * FROM t ORDER BY g DESC, v LIMIT 15000) q GROUP BY g ORDER BY g DESC", // (sorted by group already)
        ] {
            let plan = crate::engine::sql(&ctx, sql).await.unwrap().create_physical_plan().await.unwrap();
            let plan = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            assert!(plan.contains("mode=Partial"), "{sql}\n{plan}");
        }
    }

    /// Two aggregates of one SELECT, one DISTINCT and in the other's reverse order: each in its own.
    #[tokio::test]
    async fn a_distinct_list_keeps_the_order_it_asks_for() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT array_agg(DISTINCT a ORDER BY a), array_agg(n ORDER BY a DESC, n) FROM (VALUES ('p', 1), ('q', 2), ('q', 3)) t(a, n)", ["[p, q]", "[2, 3, 1]"]),
            ("SELECT array_agg(DISTINCT a ORDER BY a DESC), array_agg(n ORDER BY a, n) FROM (VALUES ('p', 1), ('q', 2), ('q', 3)) t(a, n)", ["[q, p]", "[1, 2, 3]"]),
            ("SELECT string_agg(DISTINCT a, ',' ORDER BY a), string_agg(n::text, ',' ORDER BY a DESC, n) FROM (VALUES ('p', 1), ('q', 2), ('q', 3)) t(a, n)", ["p,q", "2,3,1"]),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
            let got: Vec<String> = batches[0].columns().iter().map(|c| array_value_to_string(c, 0).unwrap()).collect();
            assert_eq!(got, want, "{sql}");
        }
    }

    /// A DISTINCT list that says no order is sorted, NULL last, and its text drops the NULLs; one of nothing is NULL.
    #[tokio::test]
    async fn a_distinct_list_without_an_order_is_sorted() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT array_agg(DISTINCT n), string_agg(DISTINCT t, ',') FROM (VALUES (12, 'b'), (NULL, NULL), (3, 'a'), (12, 'B'), (5, 'a')) v(n, t)", ["[3, 5, 12, ]", "B,a,b"]),
            ("SELECT array_agg(DISTINCT n)::text, string_agg(DISTINCT t, ',') FROM (VALUES (1, NULL::text)) v(n, t)", ["[1]", ""]),
            ("SELECT string_agg(DISTINCT n, '-') FILTER (WHERE n > 2), max(n) FROM (VALUES (12), (3), (3), (1)) v(n)", ["12-3", "12"]),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
            let got: Vec<String> = batches[0].columns().iter().map(|c| array_value_to_string(c, 0).unwrap()).collect();
            assert_eq!(got, want, "{sql}");
        }
    }
}
