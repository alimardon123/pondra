//! `array_agg(DISTINCT x ORDER BY x)` in the order it asks for. DataFusion reads the rows of a GROUP BY in one order for all of its
//! aggregates, and one that asks for the reverse is turned round (`reverse_expr`): it takes the rows from the back. A DISTINCT one
//! sorts its own values, by the order it was left with, so beside `array_agg(n ORDER BY x DESC, n)` its list came out backwards
//! without a word (55.1, 12-22). `upright` gives it the order it was written with, and `string_agg` goes through it too.
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::Result;
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, GroupsAccumulator, ReversedUDAF, Signature};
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
}
