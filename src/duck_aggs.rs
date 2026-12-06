//! DuckDB's aggregates Pondra lacks: `approx_quantile` (DataFusion's t-digest, rounded as DuckDB rounds an integer), `approx_top_k`
//! (the values seen most often), `histogram_exact` (a MAP of how many x equal each bin), `sem` (the standard error of the mean,
//! by Welford's update) and `lttb` (Largest-Triangle-Three-Buckets downsampling). `register` adds them to every session
//! (`dialect_fns::register` calls it last).
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, Float64Array, ListArray, MapArray, StructArray, UInt64Array};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{cast, concat, filter};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Float64Type, UInt64Type};
use datafusion::common::{plan_err, DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::approx_percentile_cont::ApproxPercentileAccumulator;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;

/// Registers `approx_quantile`, `approx_top_k`, `histogram_exact`, `sem` and `lttb` in `ctx`.
pub fn register(ctx: &SessionContext) {
    let two = || Signature::any(2, Volatility::Immutable);
    ctx.register_udaf(AggregateUDF::from(ApproxQuantile(two())));
    ctx.register_udaf(AggregateUDF::from(ApproxTopK(two())));
    ctx.register_udaf(AggregateUDF::from(HistogramExact(two())));
    ctx.register_udaf(AggregateUDF::from(Sem(Signature::numeric(1, Volatility::Immutable))));
    ctx.register_udaf(AggregateUDF::from(Lttb(Signature::any(3, Volatility::Immutable))));
}

/// The error `code` (a SQLSTATE) names, with `message`, as DataFusion carries it (`codes::for_datafusion`).
fn refuse(code: &'static str, message: impl Into<String>) -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded(code, message))
}

/// The literal at `expr`: the value of an argument that must be one (`what` names it in the refusal, 0A000).
fn literal(expr: &Arc<dyn PhysicalExpr>, what: &str) -> Result<ScalarValue> {
    match expr.downcast_ref::<Literal>() {
        Some(l) => Ok(l.value().clone()),
        None => Err(refuse("0A000", format!("{what} must be a literal"))),
    }
}

/// The values an accumulator keeps, NULLs left out: its state is one List of them, as quantiles.rs keeps its values.
#[derive(Debug)]
struct Kept {
    ty: DataType,
    values: Vec<ArrayRef>,
}

impl Kept {
    fn update(&mut self, x: &ArrayRef) -> Result<()> {
        let keep: BooleanArray = (0..x.len()).map(|i| Some(x.is_valid(i))).collect();
        self.values.push(filter(x, &keep)?);
        Ok(())
    }

    fn merge(&mut self, states: &[ArrayRef]) {
        let lists = states[0].as_list::<i32>();
        self.values.extend((0..lists.len()).filter(|&r| lists.is_valid(r)).map(|r| lists.value(r)));
    }

    /// Every kept value in one array (the type's empty one for none).
    fn joined(&self) -> Result<ArrayRef> {
        if self.values.is_empty() {
            return Ok(new_empty_array(&self.ty));
        }
        let refs: Vec<&dyn Array> = self.values.iter().map(|a| a.as_ref()).collect();
        Ok(concat(&refs)?)
    }

    fn state(&self) -> Result<Vec<ScalarValue>> {
        let all = self.joined()?;
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, all.len() as i32]));
        let list = ListArray::new(Arc::new(Field::new_list_field(self.ty.clone(), true)), offsets, all, None);
        Ok(vec![ScalarValue::List(Arc::new(list))])
    }

    fn size(&self) -> usize {
        self.values.iter().map(|a| a.get_array_memory_size()).sum()
    }
}

/// The one state field of kept values of `ty`.
fn kept_field(name: &str, ty: DataType) -> Vec<FieldRef> {
    vec![Arc::new(Field::new(format!("{name}[values]"), DataType::List(Arc::new(Field::new_list_field(ty, true))), true))]
}

/// `approx_quantile(x, p)`: DuckDB's approximate quantile of x's type, from DataFusion's t-digest (`approx_percentile_cont`).
/// DuckDB rounds an integer's answer to the nearest, half to even (`1..4` at 0.5 is 2, the digest's 2.5), and a DATE's is its
/// day. A list of percentiles answers a list. Numbers and DATEs (42883 for others); `p` a literal from 0 to 1 (22003 otherwise).
#[derive(Debug, PartialEq, Eq, Hash)]
struct ApproxQuantile(Signature);

impl AggregateUDFImpl for ApproxQuantile {
    fn name(&self) -> &str {
        "approx_quantile"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [t, p] = args else { return plan_err!("approx_quantile takes a value and a percentile") };
        if !(t.is_numeric() || *t == DataType::Date32) {
            return Err(refuse("42883", format!("approx_quantile takes a number or a DATE, not {t}")));
        }
        Ok(match p {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => DataType::List(Arc::new(Field::new_list_field(t.clone(), true))),
            _ => t.clone(),
        })
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let ty = args.expr_fields[0].data_type().clone();
        let (ps, list) = match literal(&args.exprs[1], "approx_quantile's percentile")? {
            ScalarValue::List(l) if l.len() == 1 && l.is_valid(0) => {
                let ps = cast(&l.value(0), &DataType::Float64)?;
                (ps.as_primitive::<Float64Type>().iter().collect::<Vec<_>>(), true)
            }
            v => match v.cast_to(&DataType::Float64) {
                Ok(ScalarValue::Float64(p)) => (vec![p], false),
                _ => return Err(refuse("22003", "approx_quantile's percentile is a number from 0 to 1: not a literal number")),
            },
        };
        let mut percentiles = vec![];
        for p in ps {
            match p {
                Some(p) if (0.0..=1.0).contains(&p) => percentiles.push(p),
                Some(p) => return Err(refuse("22003", format!("approx_quantile's percentile is a number from 0 to 1: not {p}"))),
                None => return Err(refuse("22003", "approx_quantile's percentile is a number from 0 to 1: not NULL")),
            }
        }
        Ok(Box::new(Approx { kept: Kept { ty: DataType::Float64, values: vec![] }, percentiles, list, ty, out: args.return_field.data_type().clone() }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(kept_field(args.name, DataType::Float64))
    }
}

/// `approx_quantile`'s accumulator: the values as Float64 (a DATE's day), kept until the end, where each percentile is
/// DataFusion's t-digest over them. `ty` is x's type (the answer's), `out` the return type.
#[derive(Debug)]
struct Approx {
    kept: Kept,
    percentiles: Vec<f64>,
    list: bool,
    ty: DataType,
    out: DataType,
}

impl Accumulator for Approx {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = if values[0].data_type() == &DataType::Date32 { cast(&values[0], &DataType::Int32)? } else { values[0].clone() };
        let x = cast(&x, &DataType::Float64)?;
        self.kept.update(&x)
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        Ok(self.kept.merge(states))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.kept.state()
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let all = self.kept.joined()?;
        if all.is_empty() {
            return ScalarValue::try_from(&self.out);
        }
        let mut answers = Vec::with_capacity(self.percentiles.len());
        for &p in &self.percentiles {
            let mut digest = ApproxPercentileAccumulator::new(p, DataType::Float64);
            digest.update_batch(std::slice::from_ref(&all))?;
            let q = match digest.evaluate()? {
                ScalarValue::Float64(Some(q)) => q,
                _ => return ScalarValue::try_from(&self.out),
            };
            answers.push(match &self.ty {
                DataType::Date32 => ScalarValue::Date32(Some(q.round_ties_even() as i32)),
                t if t.is_integer() => ScalarValue::Float64(Some(q.round_ties_even())).cast_to(t)?,
                t => ScalarValue::Float64(Some(q)).cast_to(t)?,
            });
        }
        if self.list {
            Ok(ScalarValue::List(ScalarValue::new_list_nullable(&answers, &self.ty)))
        } else {
            Ok(answers.remove(0))
        }
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.kept.size()
    }
}

/// `approx_top_k(x, k)`: the k values seen most often, the most frequent first, as a list of x's type. The count is exact,
/// so an approximate answer agrees with DuckDB's sketch where that is exact (up to three distinct values); ties come in the
/// order of their last appearance, the earliest first. NULLs are left out, and no value at all is NULL. `k` a literal from 1
/// (22023 otherwise).
#[derive(Debug, PartialEq, Eq, Hash)]
struct ApproxTopK(Signature);

impl AggregateUDFImpl for ApproxTopK {
    fn name(&self) -> &str {
        "approx_top_k"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [t, _] = args else { return plan_err!("approx_top_k takes a value and k") };
        Ok(DataType::List(Arc::new(Field::new_list_field(t.clone(), true))))
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = match literal(&args.exprs[1], "approx_top_k's k")?.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(k)) if k >= 1 => k as usize,
            _ => return Err(refuse("22023", "approx_top_k's k is a whole number from 1")),
        };
        let ty = args.expr_fields[0].data_type().clone();
        Ok(Box::new(TopK { k, kept: Kept { ty, values: vec![] }, out: args.return_field.data_type().clone() }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(kept_field(args.name, args.input_fields[0].data_type().clone()))
    }
}

/// `approx_top_k`'s accumulator: the values kept, `k`, and the answer's type for an empty input.
#[derive(Debug)]
struct TopK {
    k: usize,
    kept: Kept,
    out: DataType,
}

impl Accumulator for TopK {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.kept.update(&values[0])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        Ok(self.kept.merge(states))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.kept.state()
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let all = self.kept.joined()?;
        if all.is_empty() {
            return ScalarValue::try_from(&self.out);
        }
        // Each value's count, and its last place (the tie order).
        let mut seen: HashMap<ScalarValue, (u64, usize)> = HashMap::new();
        for i in 0..all.len() {
            let slot = seen.entry(ScalarValue::try_from_array(&all, i)?).or_insert((0, i));
            *slot = (slot.0 + 1, i);
        }
        let mut ranked: Vec<(u64, usize, ScalarValue)> = seen.into_iter().map(|(v, (n, last))| (n, last, v)).collect();
        ranked.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let top: Vec<ScalarValue> = ranked.into_iter().take(self.k).map(|(_, _, v)| v).collect();
        Ok(ScalarValue::List(ScalarValue::new_list_nullable(&top, &self.kept.ty)))
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.kept.size()
    }
}

/// The entries of a `histogram_exact` MAP: a key of `key`'s type and a UBIGINT count.
fn pair(key: &DataType) -> Fields {
    Fields::from(vec![Field::new("key", key.clone(), false), Field::new("value", DataType::UInt64, true)])
}

fn entries(key: &DataType) -> FieldRef {
    Arc::new(Field::new("entries", DataType::Struct(pair(key)), false))
}

/// The largest value of `t`, the key of the values in no bin (DuckDB's: INTEGER 2147483647, text '', DATE 9999-12-31); a type
/// without one is refused (42883).
fn largest(t: &DataType) -> Result<ScalarValue> {
    Ok(match t {
        DataType::Int8 => ScalarValue::Int8(Some(i8::MAX)),
        DataType::Int16 => ScalarValue::Int16(Some(i16::MAX)),
        DataType::Int32 => ScalarValue::Int32(Some(i32::MAX)),
        DataType::Int64 => ScalarValue::Int64(Some(i64::MAX)),
        DataType::UInt8 => ScalarValue::UInt8(Some(u8::MAX)),
        DataType::UInt32 => ScalarValue::UInt32(Some(u32::MAX)),
        DataType::UInt64 => ScalarValue::UInt64(Some(u64::MAX)),
        DataType::Float64 => ScalarValue::Float64(Some(f64::INFINITY)),
        DataType::Date32 => ScalarValue::Date32(Some(2_932_896)),
        DataType::Utf8 => ScalarValue::Utf8(Some(String::new())),
        DataType::Utf8View => ScalarValue::Utf8View(Some(String::new())),
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(String::new())),
        _ => return Err(refuse("42883", format!("histogram_exact takes a whole number, a DOUBLE, a DATE or text, not {t}"))),
    })
}

/// `histogram_exact(x, bins)`: a MAP of x's type to UBIGINT, from each bin (a literal list, in the bins' order) to how many x
/// equal it, and one more entry for the values in no bin, keyed by `largest`, when there are any. NULLs are left out and no
/// value at all is NULL. The bins must be distinct (22023) and not NULL (22004).
#[derive(Debug, PartialEq, Eq, Hash)]
struct HistogramExact(Signature);

impl AggregateUDFImpl for HistogramExact {
    fn name(&self) -> &str {
        "histogram_exact"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [t, _] = args else { return plan_err!("histogram_exact takes a value and its bins") };
        largest(t)?;
        Ok(DataType::Map(entries(t), false))
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let key = args.expr_fields[0].data_type().clone();
        let column = match literal(&args.exprs[1], "histogram_exact's bins")? {
            ScalarValue::List(l) if l.len() == 1 && l.is_valid(0) => cast(&l.value(0), &key)?,
            _ => return Err(refuse("22023", "histogram_exact's bins must be a literal list")),
        };
        if column.null_count() > 0 {
            return Err(refuse("22004", "histogram_exact's bin cannot be NULL"));
        }
        let bins: Vec<ScalarValue> = (0..column.len()).map(|i| ScalarValue::try_from_array(&column, i)).collect::<Result<_>>()?;
        let index: HashMap<ScalarValue, usize> = bins.iter().cloned().zip(0..).collect();
        if index.len() != bins.len() {
            return Err(refuse("22023", "histogram_exact's bins must be distinct"));
        }
        Ok(Box::new(Bins { counts: vec![0; bins.len() + 1], other: largest(&key)?, index, bins, key }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format!("{}[counts]", args.name), DataType::List(Arc::new(Field::new_list_field(DataType::UInt64, true))), true))])
    }
}

/// `histogram_exact`'s accumulator: how many values fell in each bin, and in no bin (the last count; its key is `other`).
#[derive(Debug)]
struct Bins {
    key: DataType,
    bins: Vec<ScalarValue>,
    index: HashMap<ScalarValue, usize>,
    other: ScalarValue,
    counts: Vec<u64>,
}

impl Accumulator for Bins {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = &values[0];
        for i in (0..x.len()).filter(|&i| x.is_valid(i)) {
            let slot = self.index.get(&ScalarValue::try_from_array(x, i)?).copied().unwrap_or(self.bins.len());
            self.counts[slot] += 1;
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for row in (0..lists.len()).filter(|&r| lists.is_valid(r)) {
            let counts = lists.value(row);
            for (c, n) in self.counts.iter_mut().zip(counts.as_primitive::<UInt64Type>().values().iter()) {
                *c += *n;
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let items: Vec<ScalarValue> = self.counts.iter().map(|n| ScalarValue::UInt64(Some(*n))).collect();
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&items, &DataType::UInt64))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let n = self.bins.len();
        if self.counts.iter().all(|c| *c == 0) {
            return ScalarValue::try_from(&DataType::Map(entries(&self.key), false));
        }
        let mut tally: Vec<(ScalarValue, u64)> = self.bins.iter().cloned().zip(self.counts.iter().copied()).collect();
        if self.counts[n] > 0 {
            tally.push((self.other.clone(), self.counts[n]));
        }
        let len = tally.len() as i32;
        let (keys, counts): (Vec<ScalarValue>, Vec<u64>) = tally.into_iter().unzip();
        let columns: Vec<ArrayRef> = vec![ScalarValue::iter_to_array(keys)?, Arc::new(UInt64Array::from(counts))];
        let pairs = StructArray::try_new(pair(&self.key), columns, None)?;
        let map = MapArray::try_new(entries(&self.key), OffsetBuffer::new(vec![0, len].into()), pairs, None, false)?;
        Ok(ScalarValue::Map(Arc::new(map)))
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.bins.iter().map(|b| b.size()).sum::<usize>() + self.counts.len() * size_of::<u64>()
    }
}

/// `sem(x)`: the standard error of the mean, `stddev_pop(x) / sqrt(count(x))`, a DOUBLE (0.0 for one value, NULL for none).
/// The mean and the sum of squared deviations are Welford's update (one value at a time), merged as Chan et al. merge them.
/// NULLs are left out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sem(Signature);

impl AggregateUDFImpl for Sem {
    fn name(&self) -> &str {
        "sem"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Welford::default()))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(["n", "mean", "m2"].iter().map(|s| Arc::new(Field::new(format!("{}[{s}]", args.name), DataType::Float64, true))).collect())
    }
}

/// `sem`'s state: the count, the mean and the sum of squared deviations from it.
#[derive(Debug, Default)]
struct Welford {
    n: f64,
    mean: f64,
    m2: f64,
}

impl Welford {
    /// Folds in a group of `n` values with this mean and sum of squared deviations (a single value is `(1, x, 0)`).
    fn merge(&mut self, n: f64, mean: f64, m2: f64) {
        if n == 0.0 {
            return;
        }
        let total = self.n + n;
        let delta = mean - self.mean;
        self.mean += delta * n / total;
        self.m2 += m2 + delta * delta * self.n * n / total;
        self.n = total;
    }
}

impl Accumulator for Welford {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = cast(&values[0], &DataType::Float64)?;
        for v in x.as_primitive::<Float64Type>().iter().flatten() {
            self.merge(1.0, v, 0.0);
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (n, mean, m2) = (states[0].as_primitive::<Float64Type>(), states[1].as_primitive::<Float64Type>(), states[2].as_primitive::<Float64Type>());
        for row in 0..n.len() {
            self.merge(n.value(row), mean.value(row), m2.value(row));
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(Some(self.n)), ScalarValue::Float64(Some(self.mean)), ScalarValue::Float64(Some(self.m2))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64((self.n > 0.0).then(|| (self.m2 / self.n).sqrt() / self.n.sqrt())))
    }
    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// The struct {x, y} of an `lttb` point, DOUBLEs.
fn pair_fields() -> Fields {
    Fields::from(vec![Field::new("x", DataType::Float64, true), Field::new("y", DataType::Float64, true)])
}

fn points_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Struct(pair_fields()), true)))
}

/// `lttb(x, y, n ORDER BY x)`: Largest-Triangle-Three-Buckets downsampling of the points (x, y), as a list of n structs {x, y}.
/// The first and last points are kept, and each bucket between them gives the point that makes the largest triangle with the
/// last pick and the next bucket's average. Rows where x or y is NULL are left out. Without ORDER BY the points keep the input's
/// order; ORDER BY x (either way) sorts them by x first, and any other ORDER BY is refused (0A000). Fewer points than n are all
/// kept. `n` is a literal from 2 (22023 otherwise).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Lttb(Signature);

impl AggregateUDFImpl for Lttb {
    fn name(&self) -> &str {
        "lttb"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(points_type())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let n = match literal(&args.exprs[2], "lttb's number of points")?.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(n)) if n >= 2 => n as usize,
            _ => return Err(refuse("22023", "lttb: the number of points must be at least 2")),
        };
        let by_x = args.exprs[0].to_string();
        let sort = match args.order_bys.first() {
            None => None,
            Some(order) if order.expr.to_string() == by_x => Some(order.options.descending),
            Some(_) => return Err(refuse("0A000", "lttb sorts its points by x: its ORDER BY is x")),
        };
        Ok(Box::new(Points { n, sort, points: vec![] }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let list = |name: &str| Arc::new(Field::new(format!("{}[{name}]", args.name), DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true))), true));
        Ok(vec![list("xs"), list("ys")])
    }
}

/// `lttb`'s accumulator: the points kept (NULL pairs left out), `n`, and the sort (`Some(descending)` for ORDER BY x).
#[derive(Debug)]
struct Points {
    n: usize,
    sort: Option<bool>,
    points: Vec<(f64, f64)>,
}

impl Accumulator for Points {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (xs, ys) = (cast(&values[0], &DataType::Float64)?, cast(&values[1], &DataType::Float64)?);
        let (x, y) = (xs.as_primitive::<Float64Type>(), ys.as_primitive::<Float64Type>());
        self.points.extend(x.iter().zip(y.iter()).filter_map(|(a, b)| Some((a?, b?))));
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (xs, ys) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for row in (0..xs.len()).filter(|&r| xs.is_valid(r)) {
            let (x, y) = (xs.value(row), ys.value(row));
            let (x, y) = (x.as_primitive::<Float64Type>(), y.as_primitive::<Float64Type>());
            self.points.extend(x.values().iter().copied().zip(y.values().iter().copied()));
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (xs, ys): (Vec<f64>, Vec<f64>) = self.points.iter().copied().unzip();
        let list = |v: Vec<f64>| {
            let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, v.len() as i32]));
            let values: ArrayRef = Arc::new(Float64Array::from(v));
            ScalarValue::List(Arc::new(ListArray::new(Arc::new(Field::new_list_field(DataType::Float64, true)), offsets, values, None)))
        };
        Ok(vec![list(xs), list(ys)])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut points = self.points.clone();
        if let Some(descending) = self.sort {
            points.sort_by(|a, b| if descending { b.0.total_cmp(&a.0) } else { a.0.total_cmp(&b.0) });
        }
        let (len, n) = (points.len(), self.n);
        let picks = if len <= n {
            points
        } else if n == 2 {
            vec![points[0], points[len - 1]]
        } else {
            // The n - 2 buckets of `every` points between the first and last; each picks its largest triangle.
            let every = (len - 2) as f64 / (n - 2) as f64;
            let mut picks = vec![points[0]];
            let mut last = 0;
            for i in 0..n - 2 {
                let next = ((i + 1) as f64 * every) as usize + 1..(((i + 2) as f64 * every) as usize + 1).min(len);
                let (sx, sy) = points[next.clone()].iter().fold((0.0, 0.0), |(sx, sy), p| (sx + p.0, sy + p.1));
                let count = next.len() as f64;
                let (ax, ay) = (sx / count, sy / count);
                let (px, py) = points[last];
                let mut best = (-1.0, 0);
                for j in (i as f64 * every) as usize + 1..((i + 1) as f64 * every) as usize + 1 {
                    let (x, y) = points[j];
                    let area = ((px - ax) * (y - py) - (px - x) * (ay - py)).abs();
                    if area > best.0 {
                        best = (area, j);
                    }
                }
                picks.push(points[best.1]);
                last = best.1;
            }
            picks.push(points[len - 1]);
            picks
        };
        if picks.is_empty() {
            return ScalarValue::try_from(&points_type());
        }
        let fields = pair_fields();
        let (xs, ys): (Vec<f64>, Vec<f64>) = picks.iter().copied().unzip();
        let count = xs.len() as i32;
        let columns: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(xs)), Arc::new(Float64Array::from(ys))];
        let pairs = StructArray::try_new(fields.clone(), columns, None)?;
        let list = ListArray::new(Arc::new(Field::new_list_field(DataType::Struct(fields), true)), OffsetBuffer::new(vec![0, count].into()), Arc::new(pairs), None);
        Ok(ScalarValue::List(Arc::new(list)))
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.points.len() * size_of::<(f64, f64)>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    /// The values of `sql`'s first column, one per row, as DataFusion gives them.
    async fn answers(sql: &str) -> Vec<ScalarValue> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let mut out = vec![];
        for batch in crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap() {
            for row in 0..batch.num_rows() {
                out.push(ScalarValue::try_from_array(batch.column(0), row).unwrap());
            }
        }
        out
    }

    /// The (x, y) rows of `sql`, as f64s.
    async fn points(sql: &str) -> Vec<(f64, f64)> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let mut out = vec![];
        for batch in crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap() {
            for row in 0..batch.num_rows() {
                let f = |c: usize| match ScalarValue::try_from_array(batch.column(c), row).unwrap() {
                    ScalarValue::Float64(Some(v)) => v,
                    other => panic!("not a DOUBLE: {other}"),
                };
                out.push((f(0), f(1)));
            }
        }
        out
    }

    /// The error `sql` is refused with, whether planning or running refuses it.
    async fn refusal(sql: &str) -> anyhow::Error {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        match crate::engine::sql(&ctx, sql).await {
            Err(e) => e,
            Ok(df) => anyhow::Error::new(df.collect().await.unwrap_err()),
        }
    }

    fn ints(xs: &[i64]) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|&x| ScalarValue::Int64(Some(x))).collect::<Vec<_>>(), &DataType::Int64))
    }

    fn int32s(xs: &[i32]) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|&x| ScalarValue::Int32(Some(x))).collect::<Vec<_>>(), &DataType::Int32))
    }

    fn texts(xs: &[&str]) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|x| ScalarValue::Utf8(Some(x.to_string()))).collect::<Vec<_>>(), &DataType::Utf8))
    }

    /// DuckDB 2.0's answers for 1..4 (INTEGER and DOUBLE), [0.25, 0.75] and the DATEs 01-01 to 01-03; NULL for no value.
    #[tokio::test]
    async fn approx_quantile_answers_in_x_s_type() {
        let four = "FROM (VALUES (1), (2), (3), (4)) AS t(x)";
        assert_eq!(answers(&format!("SELECT approx_quantile(x, 0.5) {four}")).await, vec![ScalarValue::Int64(Some(2))]);
        assert_eq!(answers(&format!("SELECT approx_quantile(x, [0.25, 0.75]) {four}")).await, vec![ints(&[2, 4])]);
        assert_eq!(answers("SELECT approx_quantile(CAST(x AS DOUBLE), 0.5) FROM (VALUES (1.0), (2.0), (3.0), (4.0)) AS t(x)").await, vec![ScalarValue::Float64(Some(2.5))]);
        assert_eq!(
            answers("SELECT approx_quantile(x, 0.5) FROM (VALUES (DATE '2020-01-01'), (DATE '2020-01-02'), (DATE '2020-01-03')) AS t(x)").await,
            vec![ScalarValue::Date32(Some(18263))]
        );
        assert_eq!(answers("SELECT approx_quantile(x, 0.5) FROM (VALUES (CAST(NULL AS INT))) AS t(x)").await, vec![ScalarValue::Int32(None)]);
    }

    #[tokio::test]
    async fn approx_quantile_refuses_a_percentile_outside_0_to_1_and_a_text_value() {
        let e = refusal("SELECT approx_quantile(x, 1.5) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(format!("{e:#}").contains("approx_quantile's percentile is a number from 0 to 1: not 1.5"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22003");
        let e = refusal("SELECT approx_quantile(x, 0.5) FROM (VALUES ('a'), ('b')) AS t(x)").await;
        assert!(format!("{e:#}").contains("approx_quantile takes a number or a DATE, not Utf8"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "42883");
    }

    /// Most frequent first; ties by the last appearance (earliest first); NULLs left out; no value is NULL.
    #[tokio::test]
    async fn approx_top_k_is_the_most_frequent_first() {
        assert_eq!(answers("SELECT approx_top_k(x, 3) FROM (VALUES ('b'), ('a'), ('c'), ('a'), ('b')) AS t(x)").await, vec![texts(&["a", "b", "c"])]);
        assert_eq!(answers("SELECT approx_top_k(x, 2) FROM (VALUES ('b'), ('a')) AS t(x)").await, vec![texts(&["b", "a"])]);
        assert_eq!(answers("SELECT approx_top_k(x, 2) FROM (VALUES (1), (2)) AS t(x)").await, vec![ints(&[1, 2])]);
        assert_eq!(answers("SELECT approx_top_k(x, 2) FROM (VALUES (1), (2), (2), (NULL)) AS t(x)").await, vec![ints(&[2, 1])]);
        let null = ScalarValue::try_from(&DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true)))).unwrap();
        assert_eq!(answers("SELECT approx_top_k(x, 2) FROM (VALUES (CAST(NULL AS INT))) AS t(x)").await, vec![null]);
        let e = refusal("SELECT approx_top_k(x, 0) FROM (VALUES (1)) AS t(x)").await;
        assert!(format!("{e:#}").contains("approx_top_k's k is a whole number from 1"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22023");
    }

    /// DuckDB's `histogram_exact(x, [0, 1, 2])` over 1, 2, 2, 5, NULL: the counts 0, 1, 2 and 1 for the value in no bin, keyed by
    /// INTEGER's largest value.
    #[tokio::test]
    async fn histogram_exact_counts_each_bin_and_the_rest() {
        let sql = "FROM (SELECT CAST(x AS INT) AS x FROM (VALUES (1), (2), (2), (5), (NULL)) AS v(x)) AS t";
        assert_eq!(answers(&format!("SELECT map_keys(histogram_exact(x, [0, 1, 2])) {sql}")).await, vec![int32s(&[0, 1, 2, 2147483647])]);
        let counts = ScalarValue::List(ScalarValue::new_list_nullable(&[0, 1, 2, 1].map(|n| ScalarValue::UInt64(Some(n))), &DataType::UInt64));
        assert_eq!(answers(&format!("SELECT map_values(histogram_exact(x, [0, 1, 2])) {sql}")).await, vec![counts]);
        let e = refusal("SELECT histogram_exact(x, [1, 1]) FROM (VALUES (1)) AS t(x)").await;
        assert!(format!("{e:#}").contains("histogram_exact's bins must be distinct"), "{e:#}");
    }

    /// DuckDB's sem over 1, 2, 4 and one value (0.0); NULL for no value.
    #[tokio::test]
    async fn sem_is_the_standard_error_of_the_mean() {
        assert_eq!(answers("SELECT sem(x) FROM (VALUES (1), (2), (4)) AS t(x)").await, vec![ScalarValue::Float64(Some(0.7200822998230956))]);
        assert_eq!(answers("SELECT sem(x) FROM (VALUES (1)) AS t(x)").await, vec![ScalarValue::Float64(Some(0.0))]);
        assert_eq!(answers("SELECT sem(x) FROM (VALUES (CAST(NULL AS DOUBLE))) AS t(x)").await, vec![ScalarValue::Float64(None)]);
    }

    /// DuckDB's lttb: the first and last kept, the largest triangles between; the input's order without ORDER BY, x's with it.
    #[tokio::test]
    async fn lttb_picks_the_largest_triangles() {
        let lttb = |args: &str, from: &str| format!("SELECT p.x, p.y FROM (SELECT unnest(lttb({args})) AS p {from}) AS u");
        let five = "FROM (VALUES (1, 1), (2, 5), (3, 2), (4, 8), (5, 3)) AS t(x, y)";
        assert_eq!(points(&lttb("x, y, 3 ORDER BY x", five)).await, vec![(1.0, 1.0), (4.0, 8.0), (5.0, 3.0)]);
        let three = "FROM (VALUES (1, 1), (2, 5), (3, 2)) AS t(x, y)";
        assert_eq!(points(&lttb("x, y, 2 ORDER BY x", three)).await, vec![(1.0, 1.0), (3.0, 2.0)]);
        assert_eq!(points(&lttb("x, y, 10 ORDER BY x", three)).await, vec![(1.0, 1.0), (2.0, 5.0), (3.0, 2.0)]);
        let shuffled = "FROM (VALUES (3, 1), (1, 5), (2, 2), (4, 2), (0, 7)) AS t(x, y)";
        assert_eq!(points(&lttb("x, y, 3", shuffled)).await, vec![(3.0, 1.0), (4.0, 2.0), (0.0, 7.0)]);
        assert_eq!(points(&lttb("x, y, 3 ORDER BY x", shuffled)).await, vec![(0.0, 7.0), (2.0, 2.0), (4.0, 2.0)]);
        assert_eq!(points(&lttb("x, y, 3 ORDER BY x DESC", shuffled)).await, vec![(4.0, 2.0), (2.0, 2.0), (0.0, 7.0)]);
        let gap = "FROM (VALUES (1, 1), (2, NULL), (3, 2), (4, 8), (5, 3)) AS t(x, y)";
        assert_eq!(points(&lttb("x, y, 3 ORDER BY x", gap)).await, vec![(1.0, 1.0), (4.0, 8.0), (5.0, 3.0)]);
        let e = refusal("SELECT lttb(x, y, 1 ORDER BY x) FROM (VALUES (1, 1), (2, 2)) AS t(x, y)").await;
        assert!(format!("{e:#}").contains("lttb: the number of points must be at least 2"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22023");
    }
}
