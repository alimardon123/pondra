//! What a batch gives each group, added up once for all the aggregates that take it: its rows (a `count(*)`, an average) and each
//! column's sum (a `sum(x)`, an `avg(x)`). Each aggregate goes over a batch's rows for itself otherwise, and an average adds up the
//! sum that stands beside it a second time: TPC-H q1's four sums, three averages and its count are eleven additions a row, of five
//! columns and one count. And where most rows fall in one group, each addition waits for the one before it to be stored, so here a
//! group's rows are added up in `LANES` places, by turns, and the places at the batch's end.
//!
//! What an aggregate is then given is a partial aggregate's state, which its accumulator merges as a final one does: the answer is
//! the same, DECIMALs and counts being exact in any order (a float's sum is not, and stays the aggregate's own).
use crate::decimal_sums::fits;
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, Decimal128Array, Int64Array, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Schema};
use datafusion::common::Result;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::PhysicalExpr;
use std::collections::{BTreeSet, HashMap};
use std::iter::repeat;
use std::sync::Arc;

/// The groups up to which a batch is added up here first: past them the places of a group's sums leave the core's nearest cache.
const FEW: usize = 256;

/// The rows a group that a batch must have, or a group's state costs more than its rows save: where additions are shared, and where
/// all that is saved is an addition's wait for the one before.
const ROWS: usize = 32;
const ROWS_ALONE: usize = 2_048;

/// The places a group's rows are added up in, by turns. (Of 8,192 rows in 4 groups a DECIMAL's addition took 1.24 ns in one place
/// and 0.85 in four, in one group 2.15 and 0.95; in 256 groups 0.79 and 0.84. Eight were no quicker.)
const LANES: usize = 4;

/// What an aggregate takes of a batch, each column by its place in `BatchSums::columns`, a sum with the type its state has it in.
#[derive(Clone)]
enum Takes {
    /// A `count(*)`'s rows, or those of a column that has a value in each.
    Rows(Option<usize>),
    Sum(usize, DataType),
    /// An average's: the rows, and the sum.
    Mean(usize, DataType),
}

impl Takes {
    fn column(&self) -> Option<usize> {
        match self {
            Takes::Rows(c) => *c,
            Takes::Sum(c, _) | Takes::Mean(c, _) => Some(*c),
        }
    }

    /// Whether `x`, its column's values in a batch, can be added up there: it has no NULL, and an i128 holds its sum. (A sum of fewer
    /// than 38 digits has ten more than its values, and an average's values here have 25 at most: DataFusion adds those up unchecked too.)
    fn whole(&self, x: &ArrayRef) -> bool {
        let checked = matches!(self, Takes::Sum(_, DataType::Decimal128(38, _)));
        x.logical_null_count() == 0 && (!checked || fits(x.as_primitive()))
    }
}

/// The columns to add up for `takes`, and the rows a group that makes it worth it; None where nothing is: the aggregates go over the
/// rows once each (an average adds up both of its own in one go), and here the rows' count does and each column.
fn summed<'a>(takes: impl Iterator<Item = &'a Takes>) -> Option<(BTreeSet<usize>, usize)> {
    let (mut own, mut columns) = (0, BTreeSet::new());
    for t in takes {
        own += 1;
        if let Takes::Sum(c, _) | Takes::Mean(c, _) = t {
            columns.insert(*c);
        }
    }
    match own - columns.len() {
        0 => None,
        1 => Some((columns, ROWS_ALONE)),
        _ => Some((columns, ROWS)),
    }
}

/// What a query's aggregates take of each batch: None for one that goes over the rows with arguments, or a FILTER, of its own.
pub(crate) struct BatchSums {
    columns: Vec<Arc<dyn PhysicalExpr>>,
    aggregates: Vec<Option<Takes>>,
}

/// What a batch gives an aggregate.
pub(crate) enum Gives {
    /// A state for each group its rows fall in, to be merged.
    State(Vec<ArrayRef>),
    /// Its argument over the rows, to go over itself.
    Rows(ArrayRef),
}

impl BatchSums {
    /// Those of a partial aggregate's `aggregates` over rows of `input` (its input's own schema: DataFusion's `input_schema` lacks the
    /// columns an asynchronous function's answers come in): each with its arguments and whether it has a FILTER (none is
    /// DISTINCT or ordered). None where nothing is saved.
    pub(crate) fn of<'a>(aggregates: impl Iterator<Item = (&'a AggregateFunctionExpr, &'a [Arc<dyn PhysicalExpr>], bool)>, input: &Schema) -> Result<Option<BatchSums>> {
        let mut all = BatchSums { columns: vec![], aggregates: vec![] };
        for (aggregate, args, filtered) in aggregates {
            let takes = match args {
                [arg] if !filtered => all.takes(aggregate, arg, input)?,
                _ => None,
            };
            all.aggregates.push(takes);
        }
        Ok(summed(all.aggregates.iter().flatten()).is_some().then_some(all))
    }

    fn takes(&mut self, aggregate: &AggregateFunctionExpr, arg: &Arc<dyn PhysicalExpr>, input: &Schema) -> Result<Option<Takes>> {
        let state: Vec<DataType> = aggregate.state_fields()?.iter().map(|f| f.data_type().clone()).collect();
        let decimal = matches!(arg.data_type(input)?, DataType::Decimal128(..));
        if is_volatile(arg) {
            return Ok(None); // (`sum(random()), avg(random())` draw each its own)
        }
        Ok(match (aggregate.fun().name(), &state[..]) {
            ("count", [DataType::Int64]) => {
                let every = arg.downcast_ref::<Literal>().is_some_and(|l| !l.value().is_null());
                Some(Takes::Rows((!every).then(|| self.column(arg))))
            }
            ("sum", [sum @ DataType::Decimal128(..)]) if decimal => Some(Takes::Sum(self.column(arg), sum.clone())),
            ("avg", [DataType::UInt64, sum @ DataType::Decimal128(..)]) if decimal => Some(Takes::Mean(self.column(arg), sum.clone())),
            _ => None,
        })
    }

    fn column(&mut self, e: &Arc<dyn PhysicalExpr>) -> usize {
        self.columns.iter().position(|c| c == e).unwrap_or_else(|| {
            self.columns.push(e.clone());
            self.columns.len() - 1
        })
    }

    /// The groups the rows of `batch` fall in (`groups` has each row's, of `total` so far), and what it gives each aggregate, None for
    /// one that takes nothing of it. None where all go over it themselves.
    pub(crate) fn given(&self, batch: &RecordBatch, groups: &[usize], total: usize) -> Result<Option<(Vec<usize>, Vec<Option<Gives>>)>> {
        let rows = batch.num_rows();
        if total > FEW || rows < total * ROWS {
            return Ok(None);
        }
        let columns: Vec<ArrayRef> = self.columns.iter().map(|c| c.evaluate(batch)?.into_array(rows)).collect::<Result<_>>()?;
        let worth = |sums: Option<(BTreeSet<usize>, usize)>| sums.filter(|(_, least)| rows >= total * least);
        let any = worth(summed(self.aggregates.iter().flatten())).is_some(); // (asked before each value is looked at)
        let whole: Vec<Option<&Takes>> = self.aggregates.iter().map(|t| t.as_ref().filter(|t| any && t.column().is_none_or(|c| t.whole(&columns[c])))).collect();
        let Some((summed, _)) = worth(summed(whole.iter().flatten().copied())) else {
            let rows = |t: &Option<Takes>| t.as_ref()?.column().map(|c| Gives::Rows(columns[c].clone()));
            return Ok(Some((vec![], self.aggregates.iter().map(rows).collect())));
        };
        let tally = by_group(groups, total, repeat([1u64; LANES]), repeat(1));
        let sums: HashMap<usize, Vec<i128>> = summed
            .into_iter()
            .map(|c| {
                let (fours, rest) = columns[c].as_primitive::<Decimal128Type>().values().as_chunks::<LANES>();
                (c, by_group(groups, total, fours.iter().copied(), rest.iter().copied()))
            })
            .collect();
        let met: Vec<usize> = (0..total).filter(|g| tally[*g] > 0).collect();
        let sum = |c: usize, t: &DataType| {
            let sums = &sums[&c];
            Arc::new(Decimal128Array::from_iter_values(met.iter().map(|g| sums[*g])).with_data_type(t.clone())) as ArrayRef
        };
        let gives = self.aggregates.iter().zip(whole).map(|(t, whole)| match whole {
            Some(Takes::Rows(_)) => Some(Gives::State(vec![Arc::new(Int64Array::from_iter_values(met.iter().map(|g| tally[*g] as i64)))])),
            Some(Takes::Sum(c, t)) => Some(Gives::State(vec![sum(*c, t)])),
            Some(Takes::Mean(c, t)) => Some(Gives::State(vec![Arc::new(UInt64Array::from_iter_values(met.iter().map(|g| tally[*g]))), sum(*c, t)])),
            None => t.as_ref()?.column().map(|c| Gives::Rows(columns[c].clone())),
        });
        let gives = gives.collect();
        Ok(Some((met, gives)))
    }
}

/// The values of each group's rows added up: those of `LANES` rows at a time, and of the `rest`. (Wrapping, as an accumulator's.)
fn by_group<T: ArrowNativeTypeOp>(groups: &[usize], total: usize, values: impl Iterator<Item = [T; LANES]>, rest: impl Iterator<Item = T>) -> Vec<T> {
    let mut sums = vec![[T::ZERO; LANES]; total];
    let (rows, last) = groups.as_chunks::<LANES>();
    for (groups, values) in rows.iter().zip(values) {
        for lane in 0..LANES {
            let sum = &mut sums[groups[lane]][lane];
            *sum = sum.add_wrapping(values[lane]);
        }
    }
    for (group, value) in last.iter().zip(rest) {
        sums[*group][0] = sums[*group][0].add_wrapping(value);
    }
    sums.iter().map(|lanes| lanes.iter().fold(T::ZERO, |all, sum| all.add_wrapping(*sum))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

    /// Each group's rows and values come to what adding them one by one does, whatever is left of the last `LANES`; a sum may wrap on
    /// its way and still end right.
    #[test]
    fn a_group_has_the_sum_of_its_rows() {
        for rows in [0, 1, 3, 4, 5, 1_003] {
            let groups: Vec<usize> = (0..rows).map(|r| r * r % 7).collect();
            let values: Vec<i128> = (0..rows as i128).map(|r| if r % 2 == 0 { i128::MAX - r } else { i128::MIN + r * 3 }).collect();
            let (mut sums, mut tally) = (vec![0i128; 9], vec![0u64; 9]);
            for (g, v) in groups.iter().zip(&values) {
                sums[*g] = sums[*g].wrapping_add(*v);
                tally[*g] += 1;
            }
            let (fours, rest) = values.as_chunks::<LANES>();
            assert_eq!(by_group(&groups, 9, fours.iter().copied(), rest.iter().copied()), sums, "{rows} rows");
            assert_eq!(by_group(&groups, 9, repeat([1u64; LANES]), repeat(1)), tally, "{rows} rows");
        }
    }

    /// A batch is added up here first only where that is no more additions a row than the aggregates make themselves, and with many rows
    /// a group where it is as many.
    #[test]
    fn only_what_is_no_more_additions_is_added_up_once() {
        let sum = |c| Takes::Sum(c, DataType::Decimal128(25, 2));
        let mean = |c| Takes::Mean(c, DataType::Decimal128(25, 2));
        let columns = |takes: &[Takes]| summed(takes.iter()).map(|(c, rows)| (c.into_iter().collect::<Vec<_>>(), rows));
        assert_eq!(columns(&[sum(0), Takes::Rows(None)]), Some((vec![0], ROWS_ALONE)));
        assert_eq!(columns(&[sum(3), mean(3), mean(1), Takes::Rows(Some(2))]), Some((vec![1, 3], ROWS)));
        assert_eq!(columns(&[mean(0), mean(1), Takes::Rows(None)]), Some((vec![0, 1], ROWS_ALONE)));
        assert_eq!(columns(&[Takes::Rows(None)]), Some((vec![], ROWS_ALONE)));
        assert_eq!(columns(&[mean(0)]), None);
        assert_eq!(columns(&[sum(0)]), None);
        assert_eq!(columns(&[sum(0), sum(1)]), None);
        assert_eq!(columns(&[]), None);
    }

    /// A function that answers later, as a Python one does: twice a number.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Twice(Signature);

    impl ScalarUDFImpl for Twice {
        fn name(&self) -> &str { "twice" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> { datafusion::common::exec_err!("twice is asynchronous") }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for Twice {
        async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let numbers = args.args[0].to_array(args.number_rows)?;
            Ok(ColumnarValue::Array(Arc::new(numbers.as_primitive::<Int64Type>().unary::<_, Int64Type>(|n| n * 2))))
        }
    }

    /// An aggregate of what an asynchronous function answers reads a column that its plan's `input_schema` doesn't have.
    #[tokio::test]
    async fn what_a_later_answer_gives_is_added_up() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new().with_target_partitions(2), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(Twice(Signature::exact(vec![DataType::Int64], Volatility::Immutable)))).into_scalar_udf());
        ctx.sql("CREATE TABLE t AS SELECT v, v % 3 AS g FROM generate_series(1, 9000) x(v)").await.unwrap().collect().await.unwrap();
        for (said, want) in [("sum(twice(v))", [27009000i64, 26997000, 27003000]), ("sum(twice(v)::DECIMAL(18, 0))::BIGINT", [27009000, 26997000, 27003000]), ("avg(twice(v)::DECIMAL(18, 0))::BIGINT", [9003, 8999, 9001])] {
            let sql = format!("SELECT {said} AS s, count(*) AS n FROM t GROUP BY g ORDER BY g");
            let rows = crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap();
            let sums: Vec<i64> = rows.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
            assert_eq!(sums, want, "{said}");
        }
    }
}
