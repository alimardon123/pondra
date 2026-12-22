//! Postgres's percentile_disc and DuckDB's quantile_disc, mad: the discrete percentile (the value at index `max(ceil(p * n) - 1, 0)`
//! of the sorted non-NULL values, exact, of any type Arrow can sort) under DuckDB's names `quantile_disc` and `quantile`, and
//! DuckDB's `reservoir_quantile` (below its sample size, the value at index `floor(p * (n - 1))`, which is not the same rule),
//! the median absolute deviation (both medians interpolated, a DOUBLE), and the mode (`spark_mode`, the most frequent value).
//! `register` adds them to every session
//! (`dialect_fns::register` calls it).
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, ListArray};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{cast, concat, filter, sort_to_indices, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::common::{plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;

/// Registers `percentile_disc` (with `quantile_disc` and `quantile`), `reservoir_quantile`, `mad` and `spark_mode` in `ctx`.
pub fn register(ctx: &SessionContext) {
    let two = || Signature::any(2, Volatility::Immutable);
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "percentile_disc", aliases: vec!["quantile_disc".into(), "quantile".into()], reservoir: false, double: false, signature: two() }));
    // (DuckDB's third argument, the sample's size, is taken and not needed: every value is kept, so the answer is DuckDB's
    // below the size, and above it one DuckDB's random sample could give)
    let reservoir = Signature::one_of(vec![TypeSignature::Any(2), TypeSignature::Any(3)], Volatility::Immutable);
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "reservoir_quantile", aliases: vec![], reservoir: true, double: false, signature: reservoir }));
    // (Spark's percentile_disc, a DOUBLE of a number: Spark SQL's turn names its call this, `sparksql::functions`)
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "spark_percentile_disc", aliases: vec![], reservoir: false, double: true, signature: two() }));
    ctx.register_udaf(AggregateUDF::from(Mad(Signature::numeric(1, Volatility::Immutable))));
    ctx.register_udaf(Mode::udaf());
}

/// `percentile_disc(x, p)` (`WITHIN GROUP (ORDER BY x)` is the same call with the sort in `order_bys`): one of x's values, of
/// x's type. Its rule is Postgres's: the non-NULL values in the ORDER BY's direction (ascending without one), `n` of them, and
/// the value at index `max(ceil(p * n) - 1, 0)`. `p` is a literal number from 0 to 1 (22003 otherwise). `reservoir_quantile`
/// is the same function with DuckDB's own index for it, `floor(p * (n - 1))` (DuckDB's sample is exact below 8192 rows).
/// `double`: a number's percentile is a DOUBLE, as Spark answers it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PercentileDisc {
    name: &'static str,
    aliases: Vec<String>,
    reservoir: bool,
    double: bool,
    signature: Signature,
}

impl AggregateUDFImpl for PercentileDisc {
    fn name(&self) -> &str { self.name }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let ([t, p] | [t, p, _]) = args else { return plan_err!("{} takes a value and a percentile", self.name) };
        Ok(match p {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => DataType::List(Arc::new(Field::new_list_field(t.clone(), true))),
            _ if self.double && t.is_numeric() => DataType::Float64,
            _ => t.clone(),
        })
    }
    fn supports_within_group_clause(&self) -> bool { true }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let (percentiles, list) = percentiles_of(&args.exprs[1])?;
        let descending = args.order_bys.first().is_some_and(|sort| sort.options.descending);
        Ok(Box::new(Discrete { percentiles, list, descending, reservoir: self.reservoir, ty: args.expr_fields[0].data_type().clone(), out: args.return_field.data_type().clone(), values: vec![] }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let list = DataType::List(Arc::new(Field::new_list_field(args.input_fields[0].data_type().clone(), true)));
        Ok(vec![Arc::new(Field::new(format!("{}[values]", args.name), list, true))])
    }
}

/// The percentiles: a literal number from 0 to 1, or a list of them (DuckDB's `quantile_disc(x, [0.25, 0.75])`, a value
/// each), and whether it was a list. Anything else is refused with 22003, saying what it was.
fn percentiles_of(expr: &Arc<dyn PhysicalExpr>) -> Result<(Vec<f64>, bool)> {
    let within = |p: f64| if (0.0..=1.0).contains(&p) { Ok(p) } else { Err(refused(format!("not {p}"))) };
    match expr.downcast_ref::<Literal>().map(|l| l.value()) {
        Some(ScalarValue::List(list)) if list.len() == 1 && list.is_valid(0) => {
            let ps = cast(&list.value(0), &DataType::Float64)?;
            let ps = ps.as_primitive::<Float64Type>().iter().map(|p| p.ok_or_else(|| refused("not NULL".to_string())).and_then(within)).collect::<Result<Vec<_>>>()?;
            Ok((ps, true))
        }
        Some(v) => match v.cast_to(&DataType::Float64) {
            Ok(ScalarValue::Float64(Some(p))) => Ok((vec![within(p)?], false)),
            _ => Err(refused("not a literal number".to_string())),
        },
        None => Err(refused("not a literal number".to_string())),
    }
}

fn refused(why: String) -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("22003", format!("percentile_disc's percentile is a number from 0 to 1: {why}")))
}

/// The percentile's accumulator: the batches' non-NULL values as they came (state: one List of them, as percentile_cont
/// keeps its own), concatenated and sorted once at the end.
#[derive(Debug)]
struct Discrete {
    percentiles: Vec<f64>,
    list: bool,
    descending: bool,
    reservoir: bool,
    ty: DataType,
    out: DataType,
    values: Vec<ArrayRef>,
}

impl Discrete {
    /// Every value so far in one array (the type's empty array when there are none).
    fn joined(&self) -> Result<ArrayRef> {
        if self.values.is_empty() {
            return Ok(new_empty_array(&self.ty));
        }
        let refs: Vec<&dyn Array> = self.values.iter().map(|a| a.as_ref()).collect();
        Ok(concat(&refs)?)
    }
}

impl Accumulator for Discrete {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // (a NULL-typed column has no value to keep: its answer is NULL)
        if self.ty == DataType::Null {
            return Ok(());
        }
        let v = values[0].as_ref();
        let keep: BooleanArray = (0..v.len()).map(|i| Some(v.is_valid(i))).collect();
        self.values.push(filter(v, &keep)?);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for row in 0..lists.len() {
            if lists.is_valid(row) {
                self.values.push(lists.value(row));
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let all = self.joined()?;
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, all.len() as i32]));
        let list = ListArray::new(Arc::new(Field::new_list_field(self.ty.clone(), true)), offsets, all, None);
        Ok(vec![ScalarValue::List(Arc::new(list))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let all = self.joined()?;
        if all.is_empty() {
            return ScalarValue::try_from(&self.out);
        }
        let options = SortOptions { descending: self.descending, nulls_first: false };
        let order = sort_to_indices(all.as_ref(), Some(options), None)?;
        let n = all.len() as f64;
        let rank = |p: f64| if self.reservoir { (p * (n - 1.0)).floor() as usize } else { (p * n).ceil().max(1.0) as usize - 1 };
        let values = self.percentiles.iter().map(|&p| ScalarValue::try_from_array(all.as_ref(), order.value(rank(p)) as usize)).collect::<Result<Vec<_>>>()?;
        match self.list {
            true => Ok(ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.ty))),
            false => values.into_iter().next().expect("one percentile").cast_to(&self.out),
        }
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.values.iter().map(|a| a.get_array_memory_size()).sum::<usize>()
    }
}

/// `mad(x)`: median(|x - median(x)|), both medians interpolated (the mean of the middle two for an even count). x is
/// coerced to a DOUBLE; NULLs are left out, and no value at all is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Mad(Signature);

impl AggregateUDFImpl for Mad {
    fn name(&self) -> &str { "mad" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(MadValues::default())) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let list = DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)));
        Ok(vec![Arc::new(Field::new(format!("{}[values]", args.name), list, true))])
    }
}

#[derive(Debug, Default)]
struct MadValues {
    values: Vec<f64>,
}

/// The median of `xs` (`total_cmp` orders NaN last), the mean of the middle two for an even count; `xs` is not empty.
fn median(mut xs: Vec<f64>) -> f64 {
    xs.sort_by(|a, b| a.total_cmp(b));
    let n = xs.len();
    if n % 2 == 1 { xs[n / 2] } else { (xs[n / 2 - 1] + xs[n / 2]) / 2.0 }
}

impl Accumulator for MadValues {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = cast(values[0].as_ref(), &DataType::Float64)?;
        self.values.extend(x.as_primitive::<Float64Type>().iter().flatten());
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for row in 0..lists.len() {
            if lists.is_valid(row) {
                let inner = lists.value(row);
                self.values.extend(inner.as_primitive::<Float64Type>().iter().flatten());
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let items: Vec<ScalarValue> = self.values.iter().map(|v| ScalarValue::Float64(Some(*v))).collect();
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&items, &DataType::Float64))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Float64(None));
        }
        let m = median(self.values.clone());
        let deviations: Vec<f64> = self.values.iter().map(|x| (*x - m).abs()).collect();
        Ok(ScalarValue::Float64(Some(median(deviations))))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.values.capacity() * size_of::<f64>()
    }
}

/// `mode(x)` as `spark_mode`, Spark's and DuckDB's (`friendly` names Pondra's SQL's `mode` this, and `list_mode` is it:
/// `duck_list_aggs`; a build without Spark SQL has it too): the most frequent value of the group, NULLs passed over (NULL where there is none);
/// a tie goes to the smallest of the tied values, as Spark's `mode(x, true)` picks (its `mode(x)` may pick any of them, so
/// this one is an answer it may give too). Spark's `mode() WITHIN GROUP (ORDER BY x [DESC])` too: x is its value, and a
/// tie goes to the largest with DESC (the order is read, not sorted by: `order_sensitivity`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Mode {
    signature: Signature,
}

/// A type's name in a message: the session's language's (`set::type_name`), where there is a lake and so a session.
#[cfg(feature = "lake")]
fn type_name(t: &DataType) -> String {
    crate::set::type_name(t)
}

#[cfg(not(feature = "lake"))]
fn type_name(t: &DataType) -> String {
    crate::type_names::name(t)
}

impl Mode {
    fn udaf() -> AggregateUDF {
        AggregateUDF::new_from_impl(Mode { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for Mode {
    fn name(&self) -> &str {
        "spark_mode"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] => Ok(vec![x.clone()]),
            [x, DataType::Boolean | DataType::Null] => Ok(vec![x.clone(), DataType::Boolean]), // (Spark's `deterministic`: the smallest of a tie either way)
            [_, d] => plan_err!("mode(x, deterministic): deterministic is a boolean, not {}", type_name(d)),
            _ => plan_err!("mode takes 1 or 2 arguments: mode(x[, deterministic])"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let largest = args.order_bys.first().is_some_and(|o| o.options.descending);
        Ok(Box::new(Counts { of: args.return_field.data_type().clone(), counts: HashMap::new(), largest }))
    }
    fn supports_within_group_clause(&self) -> bool {
        true
    }
    fn order_sensitivity(&self) -> datafusion::logical_expr::utils::AggregateOrderSensitivity {
        datafusion::logical_expr::utils::AggregateOrderSensitivity::Insensitive
    }
    // (the state is the values seen and how often, as two lists)
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let of = args.return_field.data_type().clone();
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        Ok(vec![
            Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "values"), list(of), true)),
            Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "counts"), list(DataType::Int64), true)),
        ])
    }
}

/// Each value seen and how often; `largest`: whether a tie goes to the largest (WITHIN GROUP's DESC), else the smallest.
#[derive(Debug)]
struct Counts {
    of: DataType,
    counts: HashMap<ScalarValue, i64>,
    largest: bool,
}

impl Counts {
    fn add(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        let values = &crate::order_keys::zeroed(values); // (-0.0 and 0.0 are one value, as `=` has them)
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            *self.counts.entry(ScalarValue::try_from_array(values, r)?).or_insert(0) += times(r);
        }
        Ok(())
    }
}

impl Accumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, counts): (&ListArray, &ListArray) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let (v, c) = (values.value(r), counts.value(r));
            let c = c.as_primitive::<Int64Type>();
            self.add(&v, |i| c.value(i))?;
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, counts): (Vec<_>, Vec<_>) = self.counts.iter().map(|(v, c)| (v.clone(), ScalarValue::Int64(Some(*c)))).unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.of)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::Int64)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let most = self.counts.values().copied().max();
        let tied = self.counts.iter().filter(|(_, c)| Some(**c) == most).map(|(v, _)| v);
        let order = |a: &&ScalarValue, b: &&ScalarValue| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal);
        match if self.largest { tied.max_by(order) } else { tied.min_by(order) } {
            Some(v) => Ok(v.clone()),
            None => ScalarValue::try_from(&self.of),
        }
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.counts.keys().map(ScalarValue::size).sum::<usize>() + self.counts.len() * std::mem::size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The answers of `sql`, one per row (its first column), as the values DataFusion gives them.
    async fn answers(sql: &str) -> Vec<ScalarValue> {
        let ctx = SessionContext::new();
        register(&ctx);
        let mut out = vec![];
        for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            for row in 0..batch.num_rows() {
                out.push(ScalarValue::try_from_array(batch.column(0), row).unwrap());
            }
        }
        out
    }

    /// The error `sql` is refused with, whether planning or running refuses it.
    async fn refusal(sql: &str) -> DataFusionError {
        let ctx = SessionContext::new();
        register(&ctx);
        match ctx.sql(sql).await {
            Err(e) => e,
            Ok(df) => df.collect().await.unwrap_err(),
        }
    }

    /// Postgres's percentile_disc and DuckDB's quantile_disc, as DuckDB 2.0 answers them (1..4, 1..5, 'b' 'a' 'c', NULLs
    /// left out, the grouped rows (1,1),(1,5),(1,9),(2,4), DESC), and DuckDB's reservoir_quantile on 1..4.
    #[tokio::test]
    async fn discrete_percentiles_are_the_values_duckdb_picks() {
        let four = "FROM (VALUES (1), (2), (3), (4)) AS t(x)";
        for (p, want) in [("0.5", 2), ("0.25", 1), ("0.6", 3), ("0.1", 1), ("0.9", 4), ("1.0", 4), ("0.0", 1)] {
            assert_eq!(answers(&format!("SELECT percentile_disc(x, {p}) {four}")).await, vec![ScalarValue::Int64(Some(want))], "p {p}");
        }
        assert_eq!(answers(&format!("SELECT quantile_disc(x, 0.5) {four}")).await, vec![ScalarValue::Int64(Some(2))]);
        assert_eq!(answers(&format!("SELECT quantile(x, 0.25) {four}")).await, vec![ScalarValue::Int64(Some(1))]);
        assert_eq!(answers(&format!("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) {four}")).await, vec![ScalarValue::Int64(Some(2))]);
        assert_eq!(answers(&format!("SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x DESC) {four}")).await, vec![ScalarValue::Int64(Some(4))]);
        assert_eq!(answers(&format!("SELECT reservoir_quantile(x, 0.5) {four}")).await, vec![ScalarValue::Int64(Some(2))]);
        assert_eq!(answers(&format!("SELECT reservoir_quantile(x, 0.9) {four}")).await, vec![ScalarValue::Int64(Some(3))]);
        // (Spark's: a DOUBLE of a number, as Spark answers `percentile_disc(0.25) WITHIN GROUP (ORDER BY col)`; NULL for no value)
        assert_eq!(answers(&format!("SELECT spark_percentile_disc(0.25) WITHIN GROUP (ORDER BY x) {four}")).await, vec![ScalarValue::Float64(Some(1.0))]);
        assert_eq!(answers("SELECT spark_percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (CAST(NULL AS INT))) AS t(x)").await, vec![ScalarValue::Float64(None)]);
        let five = "FROM (VALUES (1), (2), (3), (4), (5)) AS t(x)";
        assert_eq!(answers(&format!("SELECT percentile_disc(x, 0.5) {five}")).await, vec![ScalarValue::Int64(Some(3))]);
        assert_eq!(answers(&format!("SELECT percentile_disc(x, 0.6) {five}")).await, vec![ScalarValue::Int64(Some(3))]);
        assert_eq!(answers("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES ('b'), ('a'), ('c')) AS t(x)").await, vec![ScalarValue::Utf8(Some("b".into()))]);
        assert_eq!(answers("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (CAST(NULL AS BIGINT)), (3), (1), (CAST(NULL AS BIGINT)), (2)) AS t(x)").await, vec![ScalarValue::Int64(Some(2))]);
        assert_eq!(answers("SELECT percentile_disc(x, 0.5) FROM (VALUES (CAST(NULL AS BIGINT)), (CAST(NULL AS BIGINT))) AS t(x)").await, vec![ScalarValue::Int64(None)]);
        // (DuckDB's list of percentiles: a value each, in a list; none for no value)
        let list = |xs: &[i64]| ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|&x| ScalarValue::Int64(Some(x))).collect::<Vec<_>>(), &DataType::Int64));
        assert_eq!(answers(&format!("SELECT quantile_disc(x, [0.25, 0.75]) {four}")).await, vec![list(&[1, 3])]);
        assert_eq!(answers("SELECT quantile_disc(x, [0.5]) FROM (VALUES (CAST(NULL AS BIGINT))) AS t(x)").await, vec![ScalarValue::try_from(&DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)))).unwrap()]);
        let grouped = "FROM (VALUES (1, 1), (1, 5), (1, 9), (2, 4)) AS t(g, x) GROUP BY g ORDER BY g";
        assert_eq!(answers(&format!("SELECT percentile_disc(x, 0.5) {grouped}")).await, vec![ScalarValue::Int64(Some(5)), ScalarValue::Int64(Some(4))]);
    }

    /// mad as DuckDB 2.0 answers it: 1..4 and 1.5, 2.5, 10.0 are 1.0; grouped as above, 4.0 and 0.0; NULL-only is NULL.
    #[tokio::test]
    async fn mad_is_the_median_of_the_deviations_from_the_median() {
        assert_eq!(answers("SELECT mad(x) FROM (VALUES (1), (2), (3), (4)) AS t(x)").await, vec![ScalarValue::Float64(Some(1.0))]);
        assert_eq!(answers("SELECT mad(x) FROM (VALUES (1.5), (2.5), (10.0)) AS t(x)").await, vec![ScalarValue::Float64(Some(1.0))]);
        assert_eq!(answers("SELECT mad(x) FROM (VALUES (1, 1), (1, 5), (1, 9), (2, 4)) AS t(g, x) GROUP BY g ORDER BY g").await, vec![ScalarValue::Float64(Some(4.0)), ScalarValue::Float64(Some(0.0))]);
        assert_eq!(answers("SELECT mad(x) FROM (VALUES (CAST(NULL AS DOUBLE)), (CAST(NULL AS DOUBLE))) AS t(x)").await, vec![ScalarValue::Float64(None)]);
    }

    /// A percentile outside 0 to 1, or not a literal, is refused with 22003 and says what it is.
    #[tokio::test]
    async fn a_percentile_out_of_range_is_refused_with_22003() {
        let e = refusal("SELECT percentile_disc(1.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1)) AS t(x)").await;
        assert!(e.to_string().contains("percentile_disc's percentile is a number from 0 to 1: not 1.5"), "{e}");
        assert_eq!(crate::codes::of(&anyhow::Error::new(e)), "22003");
        let e = refusal("SELECT quantile_disc(x, [0.5, 2]) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(e.to_string().contains("percentile_disc's percentile is a number from 0 to 1: not 2"), "{e}");
        let e = refusal("SELECT quantile_disc(x, x) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(e.to_string().contains("percentile_disc's percentile is a number from 0 to 1: not a literal number"), "{e}");
    }
}
