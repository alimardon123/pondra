//! `array_agg(DISTINCT x ORDER BY x)` in the order it asks for. DataFusion reads the rows of a GROUP BY in one order for all of its
//! aggregates, and one that asks for the reverse is turned round (`reverse_expr`): it takes the rows from the back. A DISTINCT one
//! sorts its own values, by the order it was left with, so beside `array_agg(n ORDER BY x DESC, n)` its list came out backwards
//! without a word (55.1, 12-22). `upright` gives it the order it was written with, and `string_agg` goes through it too.
//!
//! One that says no order gives its values from the least to the greatest (`DistinctSorted`).
use crate::optimize::{wants, Looks};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::functions_nested::{extract::array_element_udf, sort::array_sort_udf, string::array_to_string_udf};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{cast, lit, when, Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Documentation, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, Projection, ReversedUDAF, Signature};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::PhysicalSortExpr;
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;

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
