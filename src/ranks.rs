//! `row_number()`, `rank()` and `dense_rank()` as bigints and `ntile(n)` as an integer, as Postgres and DuckDB type them.
//! DataFusion counts them as unsigned bigints, a type Postgres hasn't: a client was told numeric, a table made of one held
//! numerics, and a division by one was no whole number's (`row_number() OVER () / 2` of the first row was 0.5, not 0).
//!
//! Each is DataFusion's own function under its own name, its answers read as signed (a partition's column of them is the same
//! bytes under the other type, copied nowhere), `ntile`'s written here (`Tiles`). A cast around the call would say the same type, but the rules that look
//! for a ranking (a view's first rows, `top.rs`; a filter on a rank, `optimize.rs`) read the window's own column.
use crate::windows_whole::{pieces, rows_of, spans, window, Groups, InGroups};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, Int64Array};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, UInt64Type};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{ColumnarValue, Documentation, LimitEffect, PartitionEvaluator, Signature, WindowUDF, WindowUDFImpl};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::iter::repeat_n;
use std::ops::Range;
use std::sync::Arc;

pub fn register(ctx: &SessionContext) {
    let own = |name| ctx.udwf(name).expect("DataFusion's own");
    for name in ["row_number", "rank", "dense_rank"] {
        ctx.register_udwf(WindowUDF::new_from_impl(Signed(own(name))));
    }
    ctx.register_udwf(window(Tiles(own("ntile"))));
}

/// DataFusion's window function whose unsigned bigints are answered as bigints.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Signed(Arc<WindowUDF>);

impl WindowUDFImpl for Signed {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> { Ok(Arc::new(Field::new(args.name(), DataType::Int64, false))) }
    fn sort_options(&self) -> Option<SortOptions> { self.0.sort_options() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn limit_effect(&self, args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect { self.0.inner().limit_effect(args) }
    fn partition_evaluator(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn PartitionEvaluator>> { Ok(Box::new(Counts(self.0.partition_evaluator_factory(args)?))) }
}

#[derive(Debug)]
struct Counts(Box<dyn PartitionEvaluator>);

fn signed(counts: ArrayRef) -> ArrayRef {
    let counts = counts.as_primitive::<UInt64Type>();
    Arc::new(Int64Array::new(ScalarBuffer::new(counts.values().inner().clone(), 0, counts.len()), counts.nulls().cloned()))
}

impl PartitionEvaluator for Counts {
    fn is_causal(&self) -> bool { self.0.is_causal() }
    fn evaluate_all(&mut self, values: &[ArrayRef], rows: usize) -> Result<ArrayRef> { Ok(signed(self.0.evaluate_all(values, rows)?)) }
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> { self.0.evaluate(values, range)?.cast_to(&DataType::Int64) }
    fn evaluate_all_with_rank(&self, rows: usize, ranks: &[Range<usize>]) -> Result<ArrayRef> { Ok(signed(self.0.evaluate_all_with_rank(rows, ranks)?)) }
    fn supports_bounded_execution(&self) -> bool { self.0.supports_bounded_execution() }
    fn include_rank(&self) -> bool { self.0.include_rank() }
}

/// `ntile(n)`: DataFusion's, which reads `n` and refuses what isn't one, answered many groups at a time.
#[derive(Debug)]
struct Tiles(Arc<WindowUDF>);

impl InGroups for Tiles {
    fn name(&self) -> &str { self.0.name() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> { Ok(Arc::new(Field::new(args.name(), DataType::Int32, false))) }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn groups(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn Groups>> {
        let n = args.input_exprs().first().and_then(|e| e.downcast_ref::<Literal>()).map(|l| l.value().cast_to(&DataType::UInt64));
        let tiles = self.0.partition_evaluator_factory(args).and_then(|_| match n.transpose()? {
            Some(ScalarValue::UInt64(Some(n))) if n > 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX)),
            _ => exec_err!("NTILE requires a positive integer"),
        });
        Ok(Box::new(Tiled(tiles)))
    }
}

/// So many tiles, or why not, said at the first row: each of a group's gets as many rows as the others, the first ones a row more
/// where they don't divide.
struct Tiled(Result<usize>);

impl Groups for Tiled {
    fn answer(&mut self, _: &[ColumnarValue], starts: &[usize], cuts: &[usize]) -> Result<Vec<ArrayRef>> {
        let n = std::mem::replace(&mut self.0, Ok(1))?;
        self.0 = Ok(n);
        let rows = rows_of(cuts);
        let mut tiles: Vec<i32> = Vec::with_capacity(rows);
        for (from, to) in spans(starts, rows) {
            let (each, more) = ((to - from) / n, (to - from) % n);
            (0..n.min(to - from)).for_each(|t| tiles.extend(repeat_n(t as i32 + 1, each + usize::from(t < more))));
        }
        Ok(pieces(cuts).map(|(from, to)| Arc::new(Int32Array::from(tiles[from..to].to_vec())) as ArrayRef).collect())
    }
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
