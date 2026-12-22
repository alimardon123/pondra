//! `row_number()`, `rank()` and `dense_rank()` as bigints and `ntile(n)` as an integer, as Postgres and DuckDB type them.
//! DataFusion counts them as unsigned bigints, a type Postgres hasn't: a client was told numeric, a table made of one held
//! numerics, and a division by one was no whole number's (`row_number() OVER () / 2` of the first row was 0.5, not 0).
//!
//! Each is DataFusion's own function under its own name, its answers read as signed: a partition's column of them is the
//! same bytes under the other type, copied nowhere. A cast around the call would say the same type, but the rules that look
//! for a ranking (a view's first rows, `top.rs`; a filter on a rank, `optimize.rs`) read the window's own column.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, UInt64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{Documentation, LimitEffect, PartitionEvaluator, Signature, WindowUDF, WindowUDFImpl};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::ops::Range;
use std::sync::Arc;

pub fn register(ctx: &SessionContext) {
    for (name, answers) in [("row_number", DataType::Int64), ("rank", DataType::Int64), ("dense_rank", DataType::Int64), ("ntile", DataType::Int32)] {
        let of = ctx.udwf(name).expect("DataFusion's own");
        ctx.register_udwf(WindowUDF::new_from_impl(Signed { of, answers }));
    }
}

/// `of`, a window function that answers unsigned bigints, answering `answers`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Signed {
    of: Arc<WindowUDF>,
    answers: DataType,
}

impl WindowUDFImpl for Signed {
    fn name(&self) -> &str { self.of.name() }
    fn aliases(&self) -> &[String] { self.of.aliases() }
    fn signature(&self) -> &Signature { self.of.signature() }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> { Ok(Arc::new(Field::new(args.name(), self.answers.clone(), false))) }
    fn sort_options(&self) -> Option<SortOptions> { self.of.sort_options() }
    fn documentation(&self) -> Option<&Documentation> { self.of.documentation() }
    fn limit_effect(&self, args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect { self.of.inner().limit_effect(args) }
    fn partition_evaluator(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Counts { of: self.of.partition_evaluator_factory(args)?, answers: self.answers.clone() }))
    }
}

#[derive(Debug)]
struct Counts {
    of: Box<dyn PartitionEvaluator>,
    answers: DataType,
}

impl Counts {
    fn signed(&self, counts: ArrayRef) -> Result<ArrayRef> {
        if self.answers != DataType::Int64 {
            return Ok(datafusion::arrow::compute::cast(&counts, &self.answers)?); // (an `ntile`'s, at most its argument)
        }
        let counts = counts.as_primitive::<UInt64Type>();
        Ok(Arc::new(Int64Array::new(ScalarBuffer::new(counts.values().inner().clone(), 0, counts.len()), counts.nulls().cloned())))
    }
}

impl PartitionEvaluator for Counts {
    fn is_causal(&self) -> bool { self.of.is_causal() }
    fn evaluate_all(&mut self, values: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
        let counts = self.of.evaluate_all(values, rows)?;
        self.signed(counts)
    }
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        match self.of.evaluate(values, range)? {
            ScalarValue::UInt64(n) if self.answers == DataType::Int64 => Ok(ScalarValue::Int64(n.map(|n| n as i64))),
            n => n.cast_to(&self.answers),
        }
    }
    fn evaluate_all_with_rank(&self, rows: usize, ranks: &[Range<usize>]) -> Result<ArrayRef> { self.signed(self.of.evaluate_all_with_rank(rows, ranks)?) }
    fn supports_bounded_execution(&self) -> bool { self.of.supports_bounded_execution() }
    fn include_rank(&self) -> bool { self.of.include_rank() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionConfig;

    /// Each rank's type, and its answers where a window reads its rows as they come (a rank alone), where it reads a whole
    /// partition (beside an `ntile`), and over no rows. Postgres 16's, the types and the rows.
    #[tokio::test]
    async fn a_rank_is_a_bigint_and_an_ntile_an_integer() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let read = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let df = ctx.sql(sql).await.expect(sql);
                let types: Vec<DataType> = df.schema().fields().iter().map(|f| f.data_type().clone()).collect();
                let rows = df.collect().await.expect(sql);
                let rows: Vec<String> = rows.iter().flat_map(|b| (0..b.num_rows()).map(|r| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(" ")).collect::<Vec<_>>()).collect();
                (types, rows)
            }
        };
        let (big, int) = (DataType::Int64, DataType::Int32);
        let of = "FROM (VALUES ('a', 1), ('a', 1), ('a', 2), ('b', 7)) AS t(g, x) WINDOW w AS (PARTITION BY g ORDER BY x)";
        for (sql, types, rows) in [
            (format!("SELECT row_number() OVER w, rank() OVER w, dense_rank() OVER w {of} ORDER BY g, 1"), vec![big.clone(), big.clone(), big.clone()], vec!["1 1 1", "2 1 1", "3 3 2", "1 1 1"]),
            (format!("SELECT row_number() OVER w, rank() OVER w, dense_rank() OVER w, ntile(2) OVER w {of} ORDER BY g, 1"), vec![big.clone(), big.clone(), big.clone(), int], vec!["1 1 1 1", "2 1 1 1", "3 3 2 2", "1 1 1 1"]),
            (format!("SELECT row_number() OVER w / 2, 7 / rank() OVER w {of} ORDER BY g, x, 1"), vec![big.clone(), big.clone()], vec!["0 7", "1 7", "1 2", "0 7"]),
            ("SELECT rank() OVER (ORDER BY x) FROM (VALUES (1)) AS t(x) WHERE x > 1".to_string(), vec![big], vec![]),
        ] {
            let sql: &'static str = sql.leak();
            assert_eq!(read(sql).await, (types, rows.into_iter().map(String::from).collect()), "{sql}");
        }
    }
}
