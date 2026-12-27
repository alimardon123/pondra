//! `array_agg(DISTINCT x ORDER BY x)` in the order it asks for. DataFusion reads the rows of a GROUP BY in one order for all of its
//! aggregates, and one that asks for the reverse is turned round (`reverse_expr`): it takes the rows from the back. A DISTINCT one
//! sorts its own values, by the order it was left with, so beside `array_agg(n ORDER BY x DESC, n)` its list came out backwards
//! without a word (55.1, 12-22). `upright` gives it the order it was written with, and `string_agg` goes through it too.
//!
//! One that says no order gives its values from the least to the greatest, and `(array_agg(x ORDER BY y))[2]`, DataFusion's
//! `nth_value`, is an item of its list under a GROUP BY (`OverLists`).
//!
//! `array_agg(x ORDER BY y)` and `string_agg(x, ',' ORDER BY y)` take their rows in order, under a GROUP BY from a sort by group
//! and then by `y` (`ListsInOrder`).
use crate::optimize::{any_exec, execs_up, wants, Looks, PhysicalLooks};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::functions::core::named_struct;
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::functions_nested::{extract::array_element_udf, sort::array_sort_udf, string::array_to_string_udf};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{cast, lit, when, Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Documentation, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, Projection, ReversedUDAF, Signature};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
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
///
/// And `nth_value(x, n ORDER BY y)`, which `(array_agg(x ORDER BY y))[n]` is to DataFusion, is item `n` of the group's list: it
/// asks for the rows in its order and can do nothing else, so two of them in one SELECT, each in its own, were refused
/// (12-24), and it keeps each group's values one by one: 26 s of CPU for 3 M rows in 950,000 groups, and the list takes half a
/// second. Alone and with no GROUP BY it stays: it holds `n` rows of all, and the list every one.
///
/// And `json_group_array(x ORDER BY y)`, `json_group_object(k, v ORDER BY y)` and Spark's `collect_list(x)` over rows in an order
/// (`kept_order`) are written from the list: they can't be turned round (`reverse_expr`), and DataFusion sorts no rows for such
/// an aggregate, nor says so (55.1, 12-26).
#[derive(Debug)]
pub struct OverLists;

impl Looks for OverLists {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { unsorted(e).is_some() || nth(e).is_some() || in_turn(e).is_some() }
}

impl AnalyzerRule for OverLists {
    fn name(&self) -> &str { "pondra_over_lists" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        crate::optimize::plans_told(plan, &mut |p| match p {
            LogicalPlan::Aggregate(a) if wants(self, &LogicalPlan::Aggregate(a.clone()), config) => over_lists(a),
            p => Ok(Transformed::no(p)),
        })
        .data()
    }
}

/// The function of `e`, a DISTINCT list or joined text that says no order.
fn unsorted(e: &Expr) -> Option<&AggregateFunction> {
    let Expr::AggregateFunction(f) = e else { return None };
    let separated = || matches!(f.params.args.get(1), Some(Expr::Literal(v, _)) if !v.is_null());
    let known = match f.func.name() { "array_agg" => true, "string_agg" => separated(), _ => false };
    (known && f.params.distinct && f.params.order_by.is_empty()).then_some(f)
}

/// The function of `e`, an `nth_value` that says its order, of a place that is known.
fn nth(e: &Expr) -> Option<&AggregateFunction> {
    let Expr::AggregateFunction(f) = e else { return None };
    let place = || matches!(f.params.args.get(1), Some(Expr::Literal(n, _)) if matches!(n.cast_to(&DataType::Int64), Ok(ScalarValue::Int64(Some(n))) if n != 0));
    (f.func.name() == "nth_value" && !f.params.order_by.is_empty() && place()).then_some(f)
}

/// The function of `e`, one that takes its rows in the order it says and is written from their list.
fn in_turn(e: &Expr) -> Option<&AggregateFunction> {
    let Expr::AggregateFunction(f) = e else { return None };
    (matches!(f.func.name(), "json_group_array" | "json_group_object" | "collect_list") && !f.params.order_by.is_empty() && !f.params.distinct).then_some(f)
}

/// `f`, an `in_turn` whose answer is of type `to`, as the list it is written from and what is written of `list`.
fn from_rows(mut f: AggregateFunction, list: Expr, rows: &DFSchema, to: &DataType) -> Result<(AggregateFunction, Expr)> {
    let args = &mut f.params.args;
    // (a value of several is written as JSON before it is an item of the list: what it holds is told where that is done, `json_inside`)
    let json = |e: &mut Expr| -> Result<bool> {
        let field = e.to_field(rows)?.1;
        let nested = field.data_type().is_nested();
        if nested {
            *e = crate::duck_json::quote().call(vec![std::mem::take(e)]);
        }
        Ok(nested || crate::pg_json_make::is_json_field(&*field))
    };
    let above = match f.func.name() {
        "json_group_array" => crate::duck_json::of_list(list, false, json(&mut args[0])?),
        "json_group_object" => {
            let of_json = json(&mut args[1])?;
            *args = vec![named_struct().call([lit("k"), args.remove(0), lit("v"), args.remove(0)].into())];
            crate::duck_json::of_list(list, true, of_json)
        }
        // (Spark's leaves a NULL out, and of no rows is an empty list)
        _ => {
            let held = args[0].clone().is_not_null();
            f.params.filter = Some(Box::new(match f.params.filter.take() {
                Some(asked) => asked.and(held),
                None => held,
            }));
            let list = cast(list, to.clone());
            when(list.clone().is_not_null(), list).otherwise(lit(ScalarValue::new_default(to)?))?
        }
    };
    f.func = Arc::new(lists());
    Ok((f, above))
}

/// Whether Arrow sorts values of `field` as SQL does: not a JSONB, whose text is what is held, an interval, or a value of several.
fn plain(field: &FieldRef) -> bool {
    let t = field.data_type();
    field.metadata().get(crate::type_names::MARK).is_none_or(|m| m != "jsonb")
        && (t.is_numeric() || t.is_string() || matches!(t, DataType::Boolean | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(..)))
}

/// An aggregation with what is over each such list in a projection above it, under the name it had.
fn over_lists(mut a: Aggregate) -> Result<Transformed<LogicalPlan>> {
    let (was, rows) = (a.schema.clone(), a.input.schema().clone());
    let groups = was.fields().len() - a.aggr_expr.len();
    let items = !a.group_expr.is_empty() || a.aggr_expr.iter().filter(|e| nth(crate::kept_order::unnamed(e)).is_some()).count() > 1;
    let mut above: Vec<Expr> = was.columns().into_iter().map(Expr::Column).collect();
    let mut any = false;
    for (i, e) in a.aggr_expr.iter_mut().enumerate() {
        let written = crate::kept_order::unnamed(e);
        if let Some(f) = in_turn(written) {
            let (of, field) = was.qualified_field(groups + i);
            let name = format!("__pondra_list_{i}");
            let (f, over) = from_rows(f.clone(), Expr::Column(Column::from_name(&name)), &rows, field.data_type())?;
            above[groups + i] = over.alias_qualified(of.cloned(), field.name());
            *e = Expr::AggregateFunction(f).alias(&name);
            any = true;
            continue;
        }
        let (mut f, item) = match (unsorted(written), nth(written)) {
            (Some(f), _) if plain(&f.params.args[0].to_field(&rows)?.1) => (f.clone(), false),
            (_, Some(f)) if items => (f.clone(), true),
            _ => continue,
        };
        let name = format!("__pondra_list_{i}");
        let list = Expr::Column(Column::from_name(&name));
        let second = (f.params.args.len() > 1).then(|| f.params.args.remove(1)); // (the text's separator, or the item's place)
        if second.is_some() {
            f.func = Arc::new(lists());
        }
        let (of, field) = was.qualified_field(groups + i);
        above[groups + i] = match second {
            Some(place) if item => crate::duck_lists::element().call(vec![list, place]),
            None => in_order(list),
            // (NULL where every value is: the least is one then)
            Some(separator) => {
                if !f.params.args[0].get_type(&rows)?.is_string() {
                    f.params.args = f.params.args.into_iter().map(|x| cast(x, DataType::Utf8)).collect();
                }
                let list = in_order(list);
                let least = array_element_udf().call(vec![list.clone(), lit(1i64)]);
                cast(when(least.is_not_null(), array_to_string_udf().call(vec![list, separator])).otherwise(lit(ScalarValue::Utf8(None)))?, field.data_type().clone())
            }
        }
        .alias_qualified(of.cloned(), field.name());
        *e = Expr::AggregateFunction(f).alias(&name);
        any = true;
    }
    if !any {
        return Ok(Transformed::no(LogicalPlan::Aggregate(a)));
    }
    let made = Aggregate::try_new(a.input, a.group_expr, a.aggr_expr)?;
    Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(above, Arc::new(LogicalPlan::Aggregate(made)))?)))
}

fn in_order(list: Expr) -> Expr { array_sort_udf().call(vec![list, lit("ASC"), lit("NULLS LAST")]) }

/// Lists and joined texts that say an order are made of rows that come in it, in one step that adds each value to the end of its
/// group's: DataFusion keeps every value beside its place in the order, as single values, to put the partitions' lists together:
/// 30 s of CPU for 3 M rows in 460,000 groups, where DuckDB took 4.
///
/// Under a GROUP BY the rows go to their group's partition and are sorted there by group and then by the order, so a group is
/// handed up at its last row. With none the partitions' sorted rows are merged. A list that says another order than the first
/// sorts its own rows (`own_order`).
///
/// After the rule that places the sorts and the exchanges, and only where it put a sort there: rows that came in the order
/// already need none.
#[derive(Debug)]
pub(crate) struct ListsInOrder;

impl PhysicalLooks for ListsInOrder {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| in_two_steps(p).is_some() || of_sorted_rows(p).is_some()) }
}

impl PhysicalOptimizerRule for ListsInOrder {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let one = match (in_two_steps(&p), of_sorted_rows(&p)) {
                (Some((first, rows, exchange)), _) => in_one_step(first, rows, exchange)?,
                (_, Some((first, rows))) => Some(over_sorted(first, first.mode(), rows)?),
                _ => None,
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

/// Whether `a` is a list or a joined text that says its order.
fn listed(a: &AggregateFunctionExpr) -> bool { matches!(a.fun().name(), "array_agg" | "string_agg") && !a.is_distinct() && !a.order_bys().is_empty() }

/// The order `a` was written with: one turned round to read rows that come the other way says that way's.
fn order(a: &AggregateFunctionExpr) -> Vec<PhysicalSortExpr> {
    let said = a.order_bys().iter();
    if a.is_reversed() { said.map(PhysicalSortExpr::reverse).collect() } else { said.cloned().collect() }
}

/// The order of the first list of `step`, where its lists can be made in one step: each aggregate that says an order is a list,
/// or finds its rows by itself, as `first_value` does. Not where lists all leave rows out by a FILTER: they would have every
/// row sorted for the few they keep.
fn first_order(step: &AggregateExec) -> Option<LexOrdering> {
    let alone = |a: &Arc<AggregateFunctionExpr>| a.order_bys().is_empty() || listed(a) || matches!(a.order_sensitivity(), AggregateOrderSensitivity::Insensitive | AggregateOrderSensitivity::Beneficial);
    let first = step.aggr_expr().iter().zip(step.filter_expr()).find(|(a, filter)| listed(a) && filter.is_none())?.0;
    step.aggr_expr().iter().all(alone).then(|| LexOrdering::new(order(first)))?
}

/// Where `plan` is a GROUP BY's second step with such a list or text: its first step, the rows that has without the sort under
/// it, and the exchange between the two. Not one that hands its groups up in an order, as its rows came: a step above may count on it.
fn in_two_steps(plan: &Arc<dyn ExecutionPlan>) -> Option<(&AggregateExec, Arc<dyn ExecutionPlan>, &RepartitionExec)> {
    let last = plan.downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::FinalPartitioned && a.limit_options().is_none() && plan.output_ordering().is_none())?;
    let exchange = last.input().downcast_ref::<RepartitionExec>()?;
    let first = exchange.input().downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::Partial && a.group_expr().is_single() && !a.group_expr().is_empty())?;
    first_order(first)?;
    Some((first, unsorted_rows(first.input())?, exchange))
}

/// Where `plan` is all of an aggregation with such a list over rows that come in its order: a step whose expressions read them,
/// and the rows, in one partition's order. With no GROUP BY the first of two steps, its partitions merged; or one step alone.
fn of_sorted_rows(plan: &Arc<dyn ExecutionPlan>) -> Option<(&AggregateExec, Arc<dyn ExecutionPlan>)> {
    let last = plan.downcast_ref::<AggregateExec>()?;
    let step = match last.mode() {
        AggregateMode::Final if last.group_expr().is_empty() => {
            last.input().downcast_ref::<CoalescePartitionsExec>()?.input().downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::Partial)?
        }
        AggregateMode::Single | AggregateMode::SinglePartitioned if last.limit_options().is_none() => last,
        _ => return None,
    };
    let (by, rows) = (first_order(step)?, step.input());
    if !rows.equivalence_properties().ordering_satisfy(by.clone()).unwrap_or(false) {
        return None;
    }
    let parts = rows.output_partitioning().partition_count();
    Some((step, if step.group_expr().is_empty() && parts > 1 { Arc::new(SortPreservingMergeExec::new(by, Arc::clone(rows))) } else { Arc::clone(rows) }))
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
    let Some(order) = first_order(first).and_then(|by| LexOrdering::new(keys.iter().cloned().map(PhysicalSortExpr::new_default).chain(by))) else { return Ok(None) };
    let by_group = RepartitionExec::try_new(rows, Partitioning::Hash(keys, exchange.partitioning().partition_count()))?;
    let sorted = SortExec::new(order, Arc::new(by_group)).with_preserve_partitioning(true);
    Ok(Some(over_sorted(first, &AggregateMode::SinglePartitioned, Arc::new(sorted))?))
}

/// The aggregation of `step` in one step over `rows`, which come in the order of its first list: that one, and those that say
/// the same, take them as they come, and a list that says another sorts its own.
fn over_sorted(step: &AggregateExec, mode: &AggregateMode, rows: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = step.input_schema();
    let by: Vec<PhysicalSortExpr> = first_order(step).into_iter().flatten().collect();
    let made = |a: &Arc<AggregateFunctionExpr>| -> Result<Arc<AggregateFunctionExpr>> {
        if !listed(a) {
            return Ok(Arc::clone(a));
        }
        let own = order(a);
        let (fun, args) = if own == by { (a.fun().clone(), a.expressions()) } else { crate::own_order::sorted(a.fun().clone(), a.expressions(), &own) };
        let mut made = AggregateExprBuilder::new(Arc::new(fun), args).schema(Arc::clone(&schema)).alias(a.name()).with_ignore_nulls(a.ignore_nulls());
        if let Some(said) = a.human_display() {
            made = made.human_display(said).human_display_alias(a.human_display_alias().unwrap_or_default()); // (the plan's line says the order still)
        }
        Ok(Arc::new(made.build()?))
    };
    let mode = if *mode == AggregateMode::Partial { AggregateMode::Single } else { *mode };
    let lists = step.aggr_expr().iter().map(made).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(AggregateExec::try_new(mode, step.group_expr().clone(), lists, step.filter_expr().to_vec(), rows, schema)?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::arrow::util::display::array_value_to_string;

    /// Lists and texts of groups of rows that share places in the order, beside aggregates that ask for none: each group's rows
    /// in the order asked for, from one step over rows sorted by group; a DISTINCT, and rows sorted by group already, stay as
    /// they were.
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
            "SELECT g, array_agg(DISTINCT d ORDER BY d) FROM t GROUP BY g",
            "SELECT g, array_agg(v ORDER BY v DESC) FROM (SELECT * FROM t ORDER BY g DESC, v LIMIT 15000) q GROUP BY g ORDER BY g DESC", // (sorted by group already)
        ] {
            let plan = crate::engine::sql(&ctx, sql).await.unwrap().create_physical_plan().await.unwrap();
            let plan = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            assert!(plan.contains("mode=Partial"), "{sql}\n{plan}");
        }
    }

    /// Lists of several orders in one SELECT, some of whose groups a FILTER leaves nothing: each in its own, in one step, with a
    /// GROUP BY and without, from one partition and from several.
    #[tokio::test]
    async fn lists_of_several_orders_sort_their_own_rows() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new().with_target_partitions(4), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT v, v * 7919 % 3001 AS g, nullif(v * 104729 % 97, 5) AS o, (v * 31 % 1009)::text AS s FROM generate_series(0, 29999) x(v)";
        ctx.sql(made).await.unwrap().collect().await.unwrap();
        let (g, o, s) = (|v: i64| v * 7919 % 3001, |v: i64| Some(v * 104_729 % 97).filter(|o| *o != 5), |v: i64| (v * 31 % 1009).to_string());
        let lists = "array_agg(v ORDER BY o, v), array_agg(v ORDER BY o DESC, v DESC), array_agg(o ORDER BY s, v), string_agg(s, ',' ORDER BY v DESC), \
                     array_agg(s ORDER BY o DESC NULLS LAST, v) FILTER (WHERE v % 7 = 0), first_value(v ORDER BY s, v), count(*), sum(v)::bigint";
        let texts = |vs: &[i64]| {
            let by = |key: &dyn Fn(i64, i64) -> std::cmp::Ordering| {
                let mut vs = vs.to_vec();
                vs.sort_by(|a, b| key(*a, *b));
                vs
            };
            let last = |v: i64| (o(v).is_none(), o(v)); // (a NULL is the greatest)
            let listed = |vs: Vec<String>| if vs.is_empty() { String::new() } else { format!("[{}]", vs.join(", ")) };
            let sevens = by(&|a, b| (o(a).is_none(), o(b), a).cmp(&(o(b).is_none(), o(a), b))).into_iter().filter(|v| v % 7 == 0).map(s).collect();
            let by_text = by(&|a, b| (s(a), a).cmp(&(s(b), b)));
            vec![
                listed(by(&|a, b| (last(a), a).cmp(&(last(b), b))).iter().map(i64::to_string).collect()),
                listed(by(&|a, b| (last(b), b).cmp(&(last(a), a))).iter().map(i64::to_string).collect()),
                listed(by_text.iter().map(|v| o(*v).map_or(String::new(), |o| o.to_string())).collect()),
                by(&|a, b| b.cmp(&a)).into_iter().map(s).collect::<Vec<_>>().join(","),
                listed(sevens),
                by_text[0].to_string(),
                vs.len().to_string(),
                vs.iter().sum::<i64>().to_string(),
            ]
        };
        for (from, only) in [("t", 30_000), ("(SELECT * FROM t ORDER BY v LIMIT 20000) q", 20_000)] {
            for group in ["g", "0"] {
                let sql = if group == "g" { format!("SELECT g, {lists} FROM {from} GROUP BY g") } else { format!("SELECT 0::bigint, {lists} FROM {from}") };
                let read = crate::engine::sql(&ctx, &sql).await.unwrap();
                let plan = datafusion::physical_plan::displayable(read.clone().create_physical_plan().await.unwrap().as_ref()).indent(false).to_string();
                assert!(plan.contains("mode=Single") && !plan.contains("mode=Partial"), "{plan}");
                let mut of: std::collections::HashMap<i64, Vec<i64>> = Default::default();
                (0..only).for_each(|v| of.entry(if group == "g" { g(v) } else { 0 }).or_default().push(v));
                let mut seen = 0;
                for b in read.collect().await.unwrap() {
                    for i in 0..b.num_rows() {
                        let key = b.column(0).as_primitive::<Int64Type>().value(i);
                        let got: Vec<String> = (1..b.num_columns()).map(|c| array_value_to_string(b.column(c), i).unwrap()).collect();
                        assert_eq!(got, texts(&of[&key]), "{key} of {sql}");
                        seen += 1;
                    }
                }
                assert_eq!(seen, of.len(), "{sql}");
            }
        }
        // (no rows: a list and a text of nothing are NULL)
        let none = crate::engine::sql(&ctx, "SELECT array_agg(v ORDER BY o), string_agg(s, ',' ORDER BY v), count(*) FROM t WHERE v < 0").await.unwrap().collect().await.unwrap();
        assert!(none[0].column(0).is_null(0) && none[0].column(1).is_null(0) && array_value_to_string(none[0].column(2), 0).unwrap() == "0");
    }

    /// `(array_agg(x ORDER BY y))[n]` twice, each in its own order, which was refused: the list's items, of a group and of all
    /// the rows, and its first and last by the aggregates that keep one row.
    #[tokio::test]
    async fn items_of_lists_of_several_orders() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let rows = "(VALUES (1, 10, 'c'), (1, 20, 'a'), (1, 30, 'b'), (2, 5, 'z'), (2, 6, 'y'), (3, 1, NULL)) t(g, v, s)";
        let items = "(array_agg(v ORDER BY v))[2], (array_agg(v ORDER BY s))[2], (array_agg(s ORDER BY v DESC))[1], (array_agg(v ORDER BY s))[-1], (array_agg(v ORDER BY s))[-2], (array_agg(v ORDER BY v))[9]";
        for (sql, want) in [
            (format!("SELECT g, {items} FROM {rows} GROUP BY g ORDER BY g"), vec!["1|20|30|b|10|30|", "2|6|5|y|5|6|", "3||||1||"]),
            (format!("SELECT 0, {items} FROM {rows}"), vec!["0|5|30|b|1|5|"]),
            // (a list that says no order takes the rows as they are sorted for the other, as Postgres's does)
            (format!("SELECT 0, (array_agg(v ORDER BY v))[2], (array_agg(v))[1] FROM {rows}"), vec!["0|5|1"]),
        ] {
            let batches = crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap();
            let line = |b: &datafusion::arrow::array::RecordBatch, i: usize| b.columns().iter().map(|c| array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join("|");
            let got: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| line(b, i))).collect();
            assert_eq!(got, want, "{sql}");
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
