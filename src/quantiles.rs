//! Postgres's percentile_disc and DuckDB's quantile_disc, mad: the discrete percentile (the value at index `max(ceil(p * n) - 1, 0)`
//! of the sorted non-NULL values, exact, of any type Arrow can sort) under DuckDB's names `quantile_disc` and `quantile`, and
//! DuckDB's `reservoir_quantile` (below its sample size, the value at index `floor(p * (n - 1))`, which is not the same rule),
//! the median absolute deviation (both medians interpolated, a DOUBLE), and the mode (`spark_mode`, the most frequent value).
//! Postgres's percentile_cont and median (`Continuous`) keep DataFusion's answers for a number with one fraction, and answer
//! an interval, a date, a timestamp or a time, or a list of fractions, here.
//! `register` adds them to every session
//! (`dialect_fns::register` calls it).
use std::collections::HashMap;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, PrimitiveArray, PrimitiveBuilder};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{cast, concat, filter, partition, sort_to_indices, take, SortOptions};
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Field, FieldRef, Float32Type, Float64Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit};
use datafusion::common::{internal_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::median::median_udaf;
use datafusion::functions_aggregate::percentile_cont::percentile_cont_udaf;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, Expr, GroupsAccumulator, ReversedUDAF, Signature, TypeSignature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;

/// Registers `percentile_disc` (with `quantile_disc` and `quantile`), `reservoir_quantile`, `mad` and `spark_mode` in `ctx`,
/// and `percentile_cont` (with `quantile_cont`) and `median` over DataFusion's, as `Continuous`.
pub fn register(ctx: &SessionContext) {
    let two = || Signature::any(2, Volatility::Immutable);
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "percentile_disc", aliases: vec![], reservoir: false, duck: false, double: false, signature: two() }));
    // (DuckDB's quantile_disc, and `quantile` its alias, take DuckDB's index: `Rule::Duck`)
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "quantile_disc", aliases: vec!["quantile".into()], reservoir: false, duck: true, double: false, signature: two() }));
    // (DuckDB's third argument, the sample's size, is taken and not needed: every value is kept, so the answer is DuckDB's
    // below the size, and above it one DuckDB's random sample could give)
    let reservoir = Signature::one_of(vec![TypeSignature::Any(2), TypeSignature::Any(3)], Volatility::Immutable);
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "reservoir_quantile", aliases: vec![], reservoir: true, duck: false, double: false, signature: reservoir }));
    // (Spark's percentile_disc, a DOUBLE of a number: Spark SQL's turn names its call this, `sparksql::functions`)
    ctx.register_udaf(AggregateUDF::from(PercentileDisc { name: "spark_percentile_disc", aliases: vec![], reservoir: false, duck: false, double: true, signature: two() }));
    ctx.register_udaf(AggregateUDF::from(Mad(Signature::numeric(1, Volatility::Immutable))));
    ctx.register_udaf(Mode::udaf());
    // (percentile_cont answers a DOUBLE for a REAL; DuckDB's quantile_cont, its alias, keeps the REAL, so it is registered apart)
    ctx.register_udaf(Continuous::udaf(percentile_cont_udaf(), "percentile_cont", vec![], true));
    ctx.register_udaf(Continuous::udaf(percentile_cont_udaf(), "quantile_cont", vec![], false));
    let median = median_udaf();
    let aliases = median.aliases().to_vec();
    ctx.register_udaf(Continuous::udaf(median, "median", aliases, false));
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
    duck: bool,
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
        let (percentiles, list) = percentiles_of(&args.exprs[1], self.name)?;
        let descending = args.order_bys.first().is_some_and(|sort| sort.options.descending);
        let rule = match (self.reservoir, self.duck) {
            (true, _) => Rule::Reservoir,
            (_, true) => Rule::Duck,
            _ => Rule::Nearest,
        };
        Ok(Box::new(Discrete { percentiles, list, descending, rule, distinct: args.is_distinct, field: args.expr_fields[0].clone(), ty: args.expr_fields[0].data_type().clone(), out: args.return_field.data_type().clone(), values: vec![], bytes: 0 }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![values_state(args.name, args.input_fields[0].data_type())])
    }
}

/// The state of a percentile that keeps its values: one List of them, of their type.
pub(crate) fn values_state(name: &str, ty: &DataType) -> FieldRef {
    let list = DataType::List(Arc::new(Field::new_list_field(ty.clone(), true)));
    Arc::new(Field::new(format!("{name}[values]"), list, true))
}

/// The percentiles: a literal number from 0 to 1, or a list of them (DuckDB's `quantile_disc(x, [0.25, 0.75])`, a value
/// each), and whether it was a list. A NULL in a list answers NULL there; a NULL alone is refused. Anything else is refused
/// with 22003, saying what it was, as `name`'s.
fn percentiles_of(expr: &Arc<dyn PhysicalExpr>, name: &str) -> Result<(Vec<Option<f64>>, bool)> {
    let within = |p: f64| if (0.0..=1.0).contains(&p) { Ok(p) } else { Err(refused(name, format!("not {p}"))) };
    match expr.downcast_ref::<Literal>().map(|l| l.value()) {
        Some(ScalarValue::List(list)) if list.len() == 1 && list.is_valid(0) => {
            let ps = cast(&list.value(0), &DataType::Float64)?;
            let ps = ps.as_primitive::<Float64Type>().iter().map(|p| p.map(within).transpose()).collect::<Result<Vec<_>>>()?;
            Ok((ps, true))
        }
        Some(v) => match v.cast_to(&DataType::Float64) {
            Ok(ScalarValue::Float64(Some(p))) => Ok((vec![Some(within(p)?)], false)),
            // (a NULL fraction answers NULL)
            Ok(ScalarValue::Float64(None)) => Ok((vec![None], false)),
            _ => Err(refused(name, "not a literal number".to_string())),
        },
        None => Err(refused(name, "not a literal number".to_string())),
    }
}

/// The percentiles an aggregate call asks for, and whether they are a list. A median asks for 0.5 (it has no second argument).
fn percentiles_in(args: &AccumulatorArgs, name: &str) -> Result<(Vec<Option<f64>>, bool)> {
    match args.exprs.get(1) {
        Some(expr) => percentiles_of(expr, name),
        None => Ok((vec![Some(0.5)], false)),
    }
}

fn refused(name: &str, why: String) -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("22003", format!("{name}'s percentile is a number from 0 to 1: {why}")))
}

/// How a percentile picks from the sorted values: the discrete rules (`Nearest`, DuckDB's `reservoir_quantile` as `Reservoir`,
/// DuckDB's `quantile_disc` as `Duck`), or Postgres's continuous one, which interpolates between two values (`Between`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Nearest,
    Duck,
    Reservoir,
    Between,
}

/// The percentile's accumulator: the batches' non-NULL values as they came (state: one List of them, as percentile_cont
/// keeps its own), concatenated and sorted once at the end. Its values are sorted by their keys (`sql_order::order_key` of
/// `field`, which knows a jsonb), the order SQL has. Equal keys are one value, answered as the first one seen; with `distinct`
/// each is one row.
#[derive(Debug)]
struct Discrete {
    percentiles: Vec<Option<f64>>,
    list: bool,
    descending: bool,
    rule: Rule,
    distinct: bool,
    field: FieldRef,
    ty: DataType,
    out: DataType,
    values: Vec<ArrayRef>,
    /// What `values` hold, counted as they come: it is asked for after every batch.
    bytes: usize,
}

impl Discrete {
    fn hold(&mut self, a: ArrayRef) {
        // (a merged state's value is a slice of its batch's buffer, which the groups share: its own length is what it holds)
        self.bytes += a.to_data().get_slice_memory_size().unwrap_or(0);
        self.values.push(a);
    }

    /// Every value so far in one array (the type's empty array when there are none).
    fn joined(&self) -> Result<ArrayRef> {
        if self.values.is_empty() {
            return Ok(new_empty_array(&self.ty));
        }
        let refs: Vec<&dyn Array> = self.values.iter().map(|a| a.as_ref()).collect();
        Ok(concat(&refs)?)
    }
}

/// The value at `p` of the sorted values `picks` (indices into `all`, in order), by `rule`; `keys` are the keys they sort by,
/// where two equal keys are one value (`Between` takes the lower one for them).
fn pick(rule: Rule, all: &ArrayRef, keys: &ArrayRef, picks: &[usize], p: f64) -> Result<ScalarValue> {
    let n = picks.len() as f64;
    let value = |i: usize| ScalarValue::try_from_array(all.as_ref(), i);
    match rule {
        Rule::Nearest => value(picks[(p * n).ceil().max(1.0) as usize - 1]),
        // (DuckDB's index `max(n - floor(n - n * p), 1) - 1`; the floor takes a product a rounding left just under a whole number
        // as that whole number, as DuckDB has it: 55 at 0.55 of 100)
        Rule::Duck => value(picks[((n - (n - n * p + 1e-9).floor()).max(1.0) as usize) - 1]),
        Rule::Reservoir => value(picks[(p * (n - 1.0)).floor() as usize]),
        Rule::Between => {
            let at = p * (n - 1.0);
            let (lo, hi) = (at.floor() as usize, at.ceil() as usize);
            let (a, b) = (picks[lo], picks[hi]);
            // (two infinities would interpolate to NaN, so equal keys take the lower value)
            let same = lo == hi || ScalarValue::try_from_array(keys.as_ref(), a)? == ScalarValue::try_from_array(keys.as_ref(), b)?;
            if same {
                value(a)
            } else {
                between(all, a, b, at - lo as f64)
            }
        }
    }
}

/// Postgres's percentile_cont between the values at `a` and `b` (indices into `all`, `a` the lower): `a` plus `f` of the way to
/// `b`. A float's is `a + f * (b - a)`; an interval's is worked per field, the difference and the sum per field and the product
/// by `scale` (as Postgres's interval_mul does); a timestamp's or a time's is its number in its unit, `lerp_whole` of it.
fn between(all: &ArrayRef, a: usize, b: usize, f: f64) -> Result<ScalarValue> {
    match all.data_type() {
        DataType::Float64 => {
            let x = all.as_primitive::<Float64Type>();
            Ok(ScalarValue::Float64(Some(x.value(a) + f * (x.value(b) - x.value(a)))))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let x = all.as_primitive::<IntervalMonthDayNanoType>();
            let (lo, hi) = (x.value(a), x.value(b));
            let step = crate::interval_math::scale(per_field(hi, lo, false)?, f)?;
            Ok(ScalarValue::IntervalMonthDayNano(Some(per_field(lo, step, true)?)))
        }
        t @ (DataType::Timestamp(..) | DataType::Time64(_)) => {
            let number = |i: usize| Ok::<i64, DataFusionError>(cast(&all.slice(i, 1), &DataType::Int64)?.as_primitive::<Int64Type>().value(0));
            let (x, y) = (number(a)?, number(b)?);
            // (a TIME has no digit past the microsecond, though its type counts nanoseconds)
            let per = if matches!(t, DataType::Time64(TimeUnit::Nanosecond)) { 1_000 } else { 1 };
            let at = Int64Array::from(vec![lerp_whole(x / per, y / per, f)? * per]);
            ScalarValue::try_from_array(&cast(&at, t)?, 0)
        }
        t => internal_err!("percentile_cont between values of {t}"),
    }
}

/// `x` plus `f` of the way to `y`, in whole units, half away from zero of that result (DuckDB's rounding of a time's percentile; a
/// step rounded on its own gives another answer for a negative `x`). Exact in integers: `f` is taken as the binary fraction it is,
/// `g / 2^k` with `g` a whole number, and the sum is `x + floor(g * (y - x) / 2^k)` with the rest of the division to round.
fn lerp_whole(x: i64, y: i64, f: f64) -> Result<i64> {
    let (mut g, mut k) = (f, 0u32);
    while g.fract() != 0.0 && k < 120 {
        g *= 2.0;
        k += 1;
    }
    let (num, denom) = (g as i128 * (i128::from(y) - i128::from(x)), 1i128 << k);
    let base = i128::from(x) + num.div_euclid(denom);
    let twice_rest = num.rem_euclid(denom) * 2;
    // (the result is negative exactly when its whole part is, the rest being less than one)
    let up = if base >= 0 { twice_rest >= denom } else { twice_rest > denom };
    i64::try_from(base + i128::from(up)).map_err(|_| crate::codes::refused("22008", "timestamp out of range"))
}

/// An interval's fields added or taken away (`plus` or not), each checked (22008 past its field).
fn per_field(a: IntervalMonthDayNano, b: IntervalMonthDayNano, plus: bool) -> Result<IntervalMonthDayNano> {
    let (m, d, n) = if plus {
        (a.months.checked_add(b.months), a.days.checked_add(b.days), a.nanoseconds.checked_add(b.nanoseconds))
    } else {
        (a.months.checked_sub(b.months), a.days.checked_sub(b.days), a.nanoseconds.checked_sub(b.nanoseconds))
    };
    match (m, d, n) {
        (Some(m), Some(d), Some(n)) => Ok(IntervalMonthDayNano::new(m, d, n)),
        _ => Err(crate::codes::refused("22008", "interval out of range")),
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
        self.hold(filter(v, &keep)?);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for row in 0..lists.len() {
            if lists.is_valid(row) {
                self.hold(lists.value(row));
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
        let elem = match &self.out {
            DataType::List(f) => f.data_type().clone(),
            t => t.clone(),
        };
        let keys = crate::sql_order::order_key(&self.field, &all)?;
        let options = SortOptions { descending: self.descending, nulls_first: false };
        let order = sort_to_indices(keys.as_ref(), Some(options), None)?;
        let mut picks: Vec<usize> = order.values().iter().map(|&i| i as usize).collect();
        // (a run of equal keys is one value: it is answered as its first row, and with `distinct` it is one row)
        if self.distinct || !Arc::ptr_eq(&keys, &all) {
            let sorted = take(keys.as_ref(), &order, None)?;
            let runs = partition(&[sorted])?.ranges();
            let first = |r: &std::ops::Range<usize>| picks[r.clone()].iter().copied().min().unwrap_or(0);
            picks = match self.distinct {
                true => runs.iter().map(|r| first(r)).collect(),
                false => runs.iter().flat_map(|r| std::iter::repeat(first(r)).take(r.len())).collect(),
            };
        }
        let mut values = Vec::with_capacity(self.percentiles.len());
        for p in &self.percentiles {
            values.push(match p {
                Some(p) => pick(self.rule, &all, &keys, &picks, *p)?,
                None => ScalarValue::try_from(&elem)?,
            });
        }
        match self.list {
            true => Ok(ScalarValue::List(ScalarValue::new_list_nullable(&values, &elem))),
            false => values.into_iter().next().expect("one percentile").cast_to(&self.out),
        }
    }

    /// Takes one held value out for each row of `values` that equals it by key (a row that is not held is no change).
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.ty == DataType::Null || self.values.is_empty() {
            return Ok(());
        }
        let v = &values[0];
        let gone_keys = crate::sql_order::order_key(&self.field, v)?;
        let mut gone: HashMap<ScalarValue, usize> = HashMap::new();
        for r in (0..v.len()).filter(|&r| v.is_valid(r)) {
            *gone.entry(ScalarValue::try_from_array(&gone_keys, r)?).or_insert(0) += 1;
        }
        if gone.is_empty() {
            return Ok(());
        }
        let held = self.joined()?;
        let held_keys = crate::sql_order::order_key(&self.field, &held)?;
        let mut keep = Vec::with_capacity(held.len());
        for r in 0..held.len() {
            let drop = match gone.get_mut(&ScalarValue::try_from_array(&held_keys, r)?) {
                Some(n) if *n > 0 => {
                    *n -= 1;
                    true
                }
                _ => false,
            };
            keep.push(!drop);
        }
        if keep.iter().all(|k| *k) {
            return Ok(());
        }
        (self.values, self.bytes) = (vec![], 0);
        self.hold(filter(held.as_ref(), &BooleanArray::from(keep))?);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn size(&self) -> usize { size_of::<Self>() + self.values.capacity() * size_of::<ArrayRef>() + self.bytes }
}

/// `percentile_cont` and `median` (DataFusion's, under the same names): a number with one fraction is DataFusion's, as it was.
/// The rest is `Discrete` with `Rule::Between`: an interval, a date (a timestamp of microseconds, as its median is one), a
/// timestamp or a time, and any value at a list of fractions (a list of percentiles, a value each, DuckDB's `quantile_cont`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Continuous {
    inner: Arc<AggregateUDF>,
    name: String,
    aliases: Vec<String>,
    signature: Signature,
    /// Whether a REAL argument is a DOUBLE here (percentile_cont), as its answer is.
    double: bool,
}

/// The arguments' types take the values here (`ours`): a median of one of the kinds below, or a percentile of one or of any
/// value at a list of fractions. `median` is the one-argument function, a percentile the two-argument one.
fn ours(median: bool, types: &[DataType]) -> bool {
    let kind = |t: &DataType| matches!(t, DataType::Interval(_) | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Time32(_) | DataType::Time64(_));
    match types {
        [t] => median && kind(t),
        [t, f] => !median && (kind(t) || matches!(f, DataType::List(_))),
        _ => false,
    }
}

/// The type a value takes here: an interval is MonthDayNano, a date a microsecond timestamp, a time a nanosecond time as every
/// TIME of a session is (`between` answers its whole microseconds), a timestamp
/// as it is (a nanosecond one keeps its nanoseconds), a number (or NULL) a DOUBLE. None for any other type.
fn value_type(t: &DataType) -> Option<DataType> {
    Some(match t {
        DataType::Interval(_) => DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::Date32 | DataType::Date64 => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Nanosecond),
        DataType::Timestamp(..) => t.clone(),
        DataType::Null => DataType::Float64,
        t if t.is_numeric() => DataType::Float64,
        _ => return None,
    })
}

/// The type a fraction takes here: a number (or NULL) a DOUBLE, a list of them a list of DOUBLEs. None for any other type.
fn fraction_type(t: &DataType) -> Option<DataType> {
    match t {
        DataType::List(f) if f.data_type().is_numeric() || f.data_type().is_null() => Some(DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)))),
        t if t.is_numeric() || t.is_null() => Some(DataType::Float64),
        _ => None,
    }
}

/// The argument types of a call, as DataFusion coerced them.
fn types_of(args: &AccumulatorArgs) -> Vec<DataType> {
    args.expr_fields.iter().map(|f| f.data_type().clone()).collect()
}

impl Continuous {
    fn udaf(inner: Arc<AggregateUDF>, name: &str, aliases: Vec<String>, double: bool) -> AggregateUDF {
        // (the named arguments DataFusion's have keep working)
        let signature = Signature { parameter_names: inner.signature().parameter_names.clone(), ..Signature::user_defined(Volatility::Immutable) };
        AggregateUDF::new_from_impl(Continuous { name: name.to_string(), aliases, inner, signature, double })
    }

    fn is_median(&self) -> bool {
        self.inner.name() == "median"
    }
}

impl AggregateUDFImpl for Continuous {
    fn name(&self) -> &str {
        &self.name
    }
    fn aliases(&self) -> &[String] {
        &self.aliases
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        // (a REAL value is cast to a DOUBLE first where the answer is one)
        if self.double && types.first() == Some(&DataType::Float32) {
            let mut widened = types.to_vec();
            widened[0] = DataType::Float64;
            return self.coerce_types(&widened);
        }
        let coerced = match types {
            [t] if ours(self.is_median(), types) => value_type(t).map(|v| vec![v]),
            [t, f] if ours(self.is_median(), types) => value_type(t).zip(fraction_type(f)).map(|(v, f)| vec![v, f]),
            _ => None,
        };
        match coerced {
            Some(c) => Ok(c),
            None => {
                let fields = types.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect::<Vec<FieldRef>>();
                Ok(fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
            }
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        if !ours(self.is_median(), types) {
            return self.inner.inner().return_type(types);
        }
        Ok(match types.get(1) {
            Some(DataType::List(_)) => DataType::List(Arc::new(Field::new_list_field(types[0].clone(), true))),
            _ => types[0].clone(),
        })
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let (percentiles, list) = percentiles_in(&args, self.inner.name())?;
        let types = types_of(&args);
        if !ours(self.is_median(), &types) {
            if null_fraction(&percentiles) {
                // (DataFusion refuses a NULL fraction: its accumulator takes 0.5 instead, and the answer is NULL)
                let half: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Float64(Some(0.5))));
                let mut exprs = args.exprs.to_vec();
                exprs[1] = half;
                let inner = self.inner.inner().accumulator(AccumulatorArgs { exprs: &exprs, ..args.clone() })?;
                return Ok(Box::new(NullAnswer { inner, out: args.return_field.data_type().clone() }));
            }
            let inner = self.inner.inner().accumulator(args.clone())?;
            // (a median of a DOUBLE or a REAL is the fraction 0.5 of one, answered in full precision as well)
            return exact(inner, &args);
        }
        let descending = descending_of(&args);
        Ok(Box::new(Discrete { percentiles, list, descending, rule: Rule::Between, distinct: args.is_distinct, field: args.expr_fields[0].clone(), ty: types[0].clone(), out: args.return_field.data_type().clone(), values: vec![], bytes: 0 }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let types: Vec<DataType> = args.input_fields.iter().map(|f| f.data_type().clone()).collect();
        if !ours(self.is_median(), &types) {
            return self.inner.inner().state_fields(args);
        }
        Ok(vec![values_state(args.name, &types[0])])
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        let (percentiles, _) = percentiles_in(&args, self.inner.name()).unwrap_or((vec![], false));
        !ours(self.is_median(), &types_of(&args)) && !null_fraction(&percentiles) && self.inner.inner().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        percentiles_in(&args, self.inner.name())?;
        let inner = self.inner.inner().create_groups_accumulator(args.clone())?;
        exact_groups(inner, &args)
    }
    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        // (DataFusion's turns a percentile at 0 or 1 into min or max: kept for numbers, not for what is ours, nor a NULL fraction)
        let inner = self.inner.inner().simplify()?;
        let median = self.is_median();
        Some(Box::new(move |f: AggregateFunction, info: &SimplifyContext| {
            let types = f.params.args.iter().map(|x| info.get_data_type(x)).collect::<Result<Vec<_>>>()?;
            let null_fraction = matches!(f.params.args.get(1), Some(Expr::Literal(v, _)) if v.is_null());
            if ours(median, &types) || null_fraction {
                return Ok(Expr::AggregateFunction(f));
            }
            inner(f, info)
        }))
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }
    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.inner().reverse_expr()
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
}

/// Whether a call's percentiles are one NULL fraction (`percentile_cont(NULL)`).
fn null_fraction(percentiles: &[Option<f64>]) -> bool {
    matches!(percentiles, [None])
}

/// A percentile of a NULL fraction: `inner`, which took 0.5 in its place (its state is its own, so partial states merge), and
/// NULL for every answer.
#[derive(Debug)]
struct NullAnswer {
    inner: Box<dyn Accumulator>,
    out: DataType,
}

impl Accumulator for NullAnswer {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(values)
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::try_from(&self.out)
    }
    fn size(&self) -> usize {
        self.inner.size() + size_of::<Self>()
    }
}

/// Whether the ORDER BY of an aggregate sorts descending (none sorts ascending).
fn descending_of(args: &AccumulatorArgs) -> bool {
    args.order_bys.first().is_some_and(|sort| sort.options.descending)
}

/// DataFusion's percentile_cont accumulator (`inner`), answered in full precision (`Exact`) for a DOUBLE or a REAL with one
/// fraction: DataFusion cuts the weight between the two values to six digits. Any other call keeps `inner` as it is.
pub(crate) fn exact(inner: Box<dyn Accumulator>, args: &AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
    let Some(at) = one_fraction(args)? else { return Ok(inner) };
    let distinct = args.is_distinct;
    Ok(match args.expr_fields[0].data_type() {
        DataType::Float32 => Box::new(Exact::<Float32Type> { inner, at, distinct, held: None }),
        DataType::Float64 => Box::new(Exact::<Float64Type> { inner, at, distinct, held: None }),
        _ => inner,
    })
}

/// `exact` for the groups accumulator (`inner`), answered group by group (`ExactGroups`).
pub(crate) fn exact_groups(inner: Box<dyn GroupsAccumulator>, args: &AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
    let Some(at) = one_fraction(args)? else { return Ok(inner) };
    Ok(match args.expr_fields[0].data_type() {
        DataType::Float32 => Box::new(ExactGroups::<Float32Type> { inner, groups: 0, at, kind: PhantomData }),
        DataType::Float64 => Box::new(ExactGroups::<Float64Type> { inner, groups: 0, at, kind: PhantomData }),
        _ => inner,
    })
}

/// Where a percentile_cont's or a median's value is: its fraction, whether its sort is descending, and whether it is a median, whose
/// two infinities have themselves in their middle (DuckDB's; Postgres, which has no median, gives percentile_cont's as NaN).
#[derive(Debug, Clone, Copy)]
struct At {
    fraction: f64,
    descending: bool,
    median: bool,
}

/// The one fraction of a call. None for a list of fractions.
fn one_fraction(args: &AccumulatorArgs) -> Result<Option<At>> {
    let (percentiles, list) = percentiles_in(args, "percentile_cont")?;
    Ok(match percentiles.as_slice() {
        [Some(p)] if !list => Some(At { fraction: *p, descending: descending_of(args), median: args.exprs.len() < 2 }),
        _ => None,
    })
}

/// The two float types percentile_cont is answered in: a value as an f64, and back to its type.
trait Real: ArrowPrimitiveType + Debug {
    fn wide(v: Self::Native) -> f64;
    fn made(v: f64) -> Self::Native;
}

impl Real for Float32Type {
    fn wide(v: f32) -> f64 {
        f64::from(v)
    }
    fn made(v: f64) -> f32 {
        v as f32
    }
}

impl Real for Float64Type {
    fn wide(v: f64) -> f64 {
        v
    }
    fn made(v: f64) -> f64 {
        v
    }
}

/// Postgres's percentile_cont over `values` (their order is changed). With n values the place is `fraction * (n - 1)`; when
/// that is one place, the value there, else a step between the two places either side, `lo + (at - first) * (hi - lo)` in
/// f64 (as Postgres's float8_lerp does). Descending, the places are counted from the greatest value. NaN sorts last, of
/// either sign. None for no values.
fn between_floats<T: Real>(values: &mut [T::Native], At { fraction, descending, median }: At) -> Option<T::Native> {
    let n = values.len();
    if n == 0 {
        return None;
    }
    let at = fraction * (n - 1) as f64;
    let (first, second) = (at.floor() as usize, at.ceil() as usize);
    let a = if descending { n - 1 - second } else { first };
    let order = |x: &T::Native, y: &T::Native| {
        let (x, y) = (T::wide(*x), T::wide(*y));
        x.partial_cmp(&y).unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
    };
    let (_, at_a, rest) = values.select_nth_unstable_by(a, order);
    let low = *at_a;
    if first == second {
        return Some(low);
    }
    // (the place after `a` is `b`, so it is the least of the values after it)
    let high = rest.iter().copied().min_by(order).unwrap_or(low);
    let (lo, hi) = if descending { (high, low) } else { (low, high) };
    let (lo, hi) = (T::wide(lo), T::wide(hi));
    let step = at - first as f64;
    Some(T::made(if step == 0.5 && (median || lo != hi) { midpoint(lo, hi) } else { lo + step * (hi - lo) }))
}

/// The offsets and the values of a list of primitives. The values come out of the list without a copy when the caller
/// holds the only handle to it: `list` is taken by value, and its values are copied only where another handle is left.
fn unpack<T: Real>(list: ListArray) -> (Vec<usize>, Vec<T::Native>) {
    let (_, offsets, array, _) = list.into_parts();
    let offsets: Vec<usize> = offsets.iter().map(|&o| o as usize).collect();
    let prim = array.as_primitive::<T>().clone();
    drop(array);
    let (_, buffer, _) = prim.into_parts();
    let values = buffer.into_inner().into_vec::<T::Native>().unwrap_or_else(|buffer| buffer.typed_data::<T::Native>().to_vec());
    (offsets, values)
}

/// `percentile_cont` of a DOUBLE or a REAL with one fraction (`exact`). The state is `inner`'s: a list of the values. Its
/// values are kept in `held` while they are read, so a query that asks once copies nothing; a call that changes the values
/// gives them back to `inner` first (`back`), a copy once a row for a window. A DISTINCT `inner` keeps its own values.
#[derive(Debug)]
struct Exact<T: Real> {
    inner: Box<dyn Accumulator>,
    at: At,
    distinct: bool,
    held: Option<Vec<T::Native>>,
}

impl<T: Real> Exact<T> {
    /// Gives `held` back to `inner` (a DISTINCT one has them still, so `held` is only dropped).
    fn back(&mut self) -> Result<()> {
        let Some(values) = self.held.take() else { return Ok(()) };
        if self.distinct {
            return Ok(());
        }
        let array: ArrayRef = Arc::new(PrimitiveArray::<T>::new(ScalarBuffer::from(values), None));
        self.inner.update_batch(&[array])
    }

    /// The values `inner` holds, taken out of it.
    fn taken(&mut self) -> Result<Vec<T::Native>> {
        let list = match self.inner.state()?.pop() {
            Some(ScalarValue::List(list)) => Arc::unwrap_or_clone(list),
            other => return internal_err!("percentile_cont's state is {other:?}"),
        };
        Ok(unpack::<T>(list).1)
    }
}

impl<T: Real> Accumulator for Exact<T> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.back()?;
        self.inner.update_batch(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.back()?;
        self.inner.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.back()?;
        self.inner.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut values = match self.held.take() {
            Some(values) => values,
            None => self.taken()?,
        };
        let answer = between_floats::<T>(&mut values, self.at);
        self.held = Some(values);
        ScalarValue::new_primitive::<T>(answer, &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        self.inner.size() + size_of::<Self>() + self.held.as_ref().map_or(0, |v| v.capacity() * size_of::<T::Native>())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.back()?;
        self.inner.retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }
}

/// How many parts a groups accumulator's values are answered in, so that they are not all held at once.
const PARTS: usize = 16;

/// `percentile_cont` of a DOUBLE or a REAL with one fraction, for groups (`exact_groups`). The values of the groups are
/// answered in parts of at most `PARTS`, one group after another.
struct ExactGroups<T: Real> {
    inner: Box<dyn GroupsAccumulator>,
    groups: usize,
    at: At,
    kind: PhantomData<fn() -> T>,
}

/// The groups that stay once `emit_to` has emitted its share of `groups`.
fn left(groups: usize, emit_to: EmitTo) -> usize {
    match emit_to {
        EmitTo::All => 0,
        EmitTo::First(n) => groups.saturating_sub(n),
    }
}

impl<T: Real> GroupsAccumulator for ExactGroups<T> {
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> Result<()> {
        self.inner.update_batch(values, group_indices, opt_filter, total_num_groups)?;
        self.groups = total_num_groups;
        Ok(())
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> Result<()> {
        self.inner.merge_batch(values, group_indices, total_num_groups)?;
        self.groups = total_num_groups;
        Ok(())
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.groups = left(self.groups, emit_to);
        self.inner.state(emit_to)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let rest = left(self.groups, emit_to);
        let mut todo = self.groups - rest;
        self.groups = rest;
        let per_part = todo.div_ceil(PARTS);
        let mut answers = PrimitiveBuilder::<T>::with_capacity(todo);
        while todo > 0 {
            let take = per_part.min(todo);
            todo -= take;
            let array = self.inner.state(EmitTo::First(take))?.swap_remove(0);
            let list = array.as_list::<i32>().clone();
            drop(array);
            let (offsets, mut values) = unpack::<T>(list);
            for group in 0..take {
                match between_floats::<T>(&mut values[offsets[group]..offsets[group + 1]], self.at) {
                    Some(v) => answers.append_value(v),
                    None => answers.append_null(),
                }
            }
        }
        Ok(Arc::new(answers.finish()))
    }

    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        // (the fraction is not one of the inner's arguments: it takes the value alone)
        self.inner.convert_to_state(&values[..1], opt_filter)
    }

    fn size(&self) -> usize {
        self.inner.size() + size_of::<Self>()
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

/// The middle of `a` and `b`, halfway between them. Two of one sign are `a + (b - a) / 2`, two of different signs `a / 2 + b / 2`:
/// the sum of two near the type's end overflows, and so does the difference of two of different signs. Two alike are that value,
/// an infinity too.
pub(crate) fn midpoint(a: f64, b: f64) -> f64 {
    if a == b { a } else if (a < 0.0) == (b < 0.0) { a + (b - a) / 2.0 } else { a / 2.0 + b / 2.0 }
}

/// The median of `xs` (`total_cmp` orders NaN last), the middle of the middle two for an even count; `xs` is not empty.
fn median(mut xs: Vec<f64>) -> f64 {
    xs.sort_by(|a, b| a.total_cmp(b));
    let n = xs.len();
    if n % 2 == 1 { xs[n / 2] } else { midpoint(xs[n / 2 - 1], xs[n / 2]) }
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
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { pondra_base::extremes::of_its_kind(self, args) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let largest = args.order_bys.first().is_some_and(|o| o.options.descending);
        Ok(Box::new(Counts { of: args.return_field.data_type().clone(), field: args.expr_fields[0].clone(), counts: HashMap::new(), largest }))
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

/// Each value seen and how often, by its key (`sql_order::order_key` of `field`: `1 month` and `30 days` are one value, as are
/// `0.0` and `-0.0`), with the first value seen of the key; `largest`: whether a tie goes to the largest (WITHIN GROUP's DESC),
/// else the smallest, by the keys.
#[derive(Debug)]
struct Counts {
    of: DataType,
    field: FieldRef,
    counts: HashMap<ScalarValue, (ScalarValue, i64)>,
    largest: bool,
}

impl Counts {
    /// Takes `times(r)` off the count of each non-NULL value of `values` at row `r`, under the row's key; a count at 0 goes.
    fn take(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        let keys = crate::sql_order::order_key(&self.field, values)?;
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let key = ScalarValue::try_from_array(&keys, r)?;
            let gone = match self.counts.get_mut(&key) {
                Some((_, count)) => {
                    *count -= times(r);
                    *count <= 0
                }
                None => false,
            };
            if gone {
                self.counts.remove(&key);
            }
        }
        Ok(())
    }

    /// Adds `times(r)` to the count of each non-NULL value of `values` at row `r`, under the row's key.
    fn add(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        let keys = crate::sql_order::order_key(&self.field, values)?;
        let same = Arc::ptr_eq(&keys, values); // (a key that is the value is not held twice)
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let key = ScalarValue::try_from_array(&keys, r)?;
            let n = times(r);
            if let Some((_, count)) = self.counts.get_mut(&key) {
                *count += n;
            } else {
                let value = if same { key.clone() } else { ScalarValue::try_from_array(values, r)? };
                self.counts.insert(key, (value, n));
            }
        }
        Ok(())
    }
}

impl Accumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.take(&values[0], |_| 1)
    }
    fn supports_retract_batch(&self) -> bool {
        true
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
        let (values, counts): (Vec<_>, Vec<_>) = self.counts.values().map(|(v, c)| (v.clone(), ScalarValue::Int64(Some(*c)))).unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.of)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::Int64)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let most = self.counts.values().map(|(_, c)| *c).max();
        let tied = self.counts.iter().filter(|(_, (_, c))| Some(*c) == most).map(|(key, (value, _))| (key, value));
        let order = |a: &(&ScalarValue, &ScalarValue), b: &(&ScalarValue, &ScalarValue)| a.0.partial_cmp(b.0).unwrap_or(std::cmp::Ordering::Equal);
        match if self.largest { tied.max_by(order) } else { tied.min_by(order) } {
            Some((_, value)) => Ok(value.clone()),
            None => ScalarValue::try_from(&self.of),
        }
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.counts.iter().map(|(k, (v, _))| k.size() + v.size()).sum::<usize>() + self.counts.len() * std::mem::size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionConfig;

    /// The answers of `sql`, one per row (its first column), as the values DataFusion gives them.
    async fn answers(sql: &str) -> Vec<ScalarValue> {
        answers_in(&SessionContext::new(), sql).await
    }

    /// `answers` in the session `ctx` (registered here).
    async fn answers_in(ctx: &SessionContext, sql: &str) -> Vec<ScalarValue> {
        register(ctx);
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
        assert!(e.to_string().contains("quantile_disc's percentile is a number from 0 to 1: not 2"), "{e}");
        let e = refusal("SELECT quantile_disc(x, x) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(e.to_string().contains("quantile_disc's percentile is a number from 0 to 1: not a literal number"), "{e}");
    }

    /// percentile_cont of a list of fractions, as Postgres 16 answers it: each fraction interpolated, a NULL where it is NULL,
    /// `[]` for an empty list, NULL with no rows at all; percentile_disc's list keeps its NULL too.
    #[tokio::test]
    async fn a_list_of_fractions_is_answered_a_value_each() {
        let four = "FROM (VALUES (1), (2), (3), (4)) AS t(x)";
        let floats = |xs: &[Option<f64>]| ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|x| ScalarValue::Float64(*x)).collect::<Vec<_>>(), &DataType::Float64));
        assert_eq!(answers(&format!("SELECT percentile_cont(ARRAY[0.25, 0.5]) WITHIN GROUP (ORDER BY x) {four}")).await, vec![floats(&[Some(1.75), Some(2.5)])]);
        assert_eq!(answers(&format!("SELECT quantile_cont(x, [0.25, 0.5]) {four}")).await, vec![floats(&[Some(1.75), Some(2.5)])]);
        assert_eq!(answers(&format!("SELECT percentile_cont(ARRAY[0.25, NULL, 0.5]) WITHIN GROUP (ORDER BY x) {four}")).await, vec![floats(&[Some(1.75), None, Some(2.5)])]);
        assert_eq!(answers(&format!("SELECT percentile_cont(CAST(ARRAY[] AS DOUBLE[])) WITHIN GROUP (ORDER BY x) {four}")).await, vec![floats(&[])]);
        let no_rows = answers("SELECT percentile_cont(CAST(ARRAY[] AS DOUBLE[])) WITHIN GROUP (ORDER BY x) FROM (VALUES (1)) AS t(x) WHERE x > 5").await;
        assert_eq!(no_rows, vec![ScalarValue::try_from(&DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)))).unwrap()]);
        let ints = |xs: &[Option<i64>]| ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|x| ScalarValue::Int64(*x)).collect::<Vec<_>>(), &DataType::Int64));
        assert_eq!(answers(&format!("SELECT percentile_disc(ARRAY[0.25, NULL, 0.5]) WITHIN GROUP (ORDER BY x) {four}")).await, vec![ints(&[Some(1), None, Some(2)])]);
        // (a number's answer with one fraction is DataFusion's, as before: a DOUBLE)
        assert_eq!(answers(&format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) {four}")).await, vec![ScalarValue::Float64(Some(2.5))]);
    }

    /// DISTINCT is honoured: its equal values are one, for percentile_disc too (`quantile_disc(DISTINCT x, 0.6)` over 1,1,1,4 is 4).
    #[tokio::test]
    async fn distinct_percentiles_take_each_value_once() {
        let ones = "FROM (VALUES (1), (1), (1), (4)) AS t(x)";
        assert_eq!(answers(&format!("SELECT quantile_disc(DISTINCT x, 0.6) {ones}")).await, vec![ScalarValue::Int64(Some(4))]);
        assert_eq!(answers(&format!("SELECT quantile_cont(DISTINCT x, [0.5, 1.0]) {ones}")).await, vec![ScalarValue::List(ScalarValue::new_list_nullable(&[ScalarValue::Float64(Some(2.5)), ScalarValue::Float64(Some(4.0))], &DataType::Float64))]);
    }

    /// Intervals: a percentile interpolates each field, as Postgres does (`1 month` and `3 days`, at 0.3: `12 days -21:36:00`),
    /// over DESC too; a median of two, and of `1 month` (30 days), 40 days and 50 days, is 40 days.
    #[tokio::test]
    async fn percentiles_and_medians_of_intervals_are_intervals() {
        let iv = |m: i32, d: i32, ns: i64| ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(m, d, ns)));
        let month_and_days = "FROM (VALUES (INTERVAL '1 month'), (INTERVAL '3 days')) AS t(x)";
        assert_eq!(answers(&format!("SELECT percentile_cont(0.3) WITHIN GROUP (ORDER BY x) {month_and_days}")).await, vec![iv(0, 12, -77_760_000_000_000)]);
        let days = "FROM (VALUES (INTERVAL '1 day'), (INTERVAL '3 days'), (CAST(NULL AS INTERVAL))) AS t(x)";
        let list = ScalarValue::List(ScalarValue::new_list_nullable(&[iv(0, 3, 0), iv(0, 3, -51_840_000_000_000), iv(0, 1, 0)], &DataType::Interval(IntervalUnit::MonthDayNano)));
        assert_eq!(answers(&format!("SELECT percentile_cont(ARRAY[0, 0.3, 1]) WITHIN GROUP (ORDER BY x DESC) {days}")).await, vec![list]);
        assert_eq!(answers("SELECT median(x) FROM (VALUES (INTERVAL '1 day'), (INTERVAL '3 days')) AS t(x)").await, vec![iv(0, 2, 0)]);
        assert_eq!(answers("SELECT median(x) FROM (VALUES (INTERVAL '1 month'), (INTERVAL '40 days'), (INTERVAL '50 days')) AS t(x)").await, vec![iv(0, 40, 0)]);
    }

    /// Dates, timestamps and times: a date's median is a timestamp at noon, a timestamp keeps its type and its zone, and
    /// a time keeps its type; two timestamps 3 µs apart give the first + 2 µs (1.5 rounded up).
    #[tokio::test]
    async fn medians_of_dates_timestamps_and_times_keep_their_kind() {
        let noon = "TIMESTAMP '2024-01-01 12:00:00'";
        assert_eq!(answers(&format!("SELECT median(x) = {noon} FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) AS t(x)")).await, vec![ScalarValue::Boolean(Some(true))]);
        assert_eq!(answers(&format!("SELECT quantile_cont(x, 0.5) = {noon} FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) AS t(x)")).await, vec![ScalarValue::Boolean(Some(true))]);
        assert_eq!(answers("SELECT median(x) = TIMESTAMP '2024-01-01 10:30:00' FROM (VALUES (TIMESTAMP '2024-01-01 10:00:00'), (TIMESTAMP '2024-01-01 11:00:00')) AS t(x)").await, vec![ScalarValue::Boolean(Some(true))]);
        let utc = "Timestamp(Microsecond, Some(\"UTC\"))";
        let zoned = format!("SELECT median(x) = arrow_cast(TIMESTAMP '2024-01-01 10:30:00', '{utc}') FROM (VALUES (arrow_cast(TIMESTAMP '2024-01-01 10:00:00', '{utc}')), (arrow_cast(TIMESTAMP '2024-01-01 11:00:00', '{utc}'))) AS t(x)");
        assert_eq!(answers(&zoned).await, vec![ScalarValue::Boolean(Some(true))]);
        assert_eq!(answers("SELECT median(x) = TIME '10:30:00' FROM (VALUES (TIME '10:00:00'), (TIME '11:00:00')) AS t(x)").await, vec![ScalarValue::Boolean(Some(true))]);
        let micro = "Timestamp(Microsecond, None)";
        let three_us = format!("SELECT quantile_cont(x, 0.5) = arrow_cast(TIMESTAMP '2024-01-01 00:00:00.000002', '{micro}') FROM (VALUES (arrow_cast(TIMESTAMP '2024-01-01 00:00:00', '{micro}')), (arrow_cast(TIMESTAMP '2024-01-01 00:00:00.000003', '{micro}'))) AS t(x)");
        assert_eq!(answers(&three_us).await, vec![ScalarValue::Boolean(Some(true))]);
    }

    /// A median of dates is one per group: two groups, the second all NULL (NULL); `median(d, 0.3)` over dates is refused.
    #[tokio::test]
    async fn grouped_medians_of_dates_are_one_each_and_all_null_is_null() {
        let grouped = "SELECT median(x) FROM (VALUES (1, DATE '2024-01-01'), (1, DATE '2024-01-02'), (2, CAST(NULL AS DATE))) AS t(g, x) GROUP BY g ORDER BY g";
        assert_eq!(answers(grouped).await, vec![ScalarValue::TimestampMicrosecond(Some(1_704_110_400_000_000), None), ScalarValue::TimestampMicrosecond(None, None)]);
        refusal("SELECT median(x, 0.3) FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) AS t(x)").await;
    }

    /// FILTER takes the rows of its condition only: the median of the 1-day and 3-day rows, unfiltered, the median of three.
    #[tokio::test]
    async fn a_filtered_median_of_intervals_takes_its_rows_only() {
        let rows = "FROM (VALUES (1, INTERVAL '1 day'), (1, INTERVAL '3 days'), (2, INTERVAL '10 days')) AS t(g, x)";
        assert_eq!(answers(&format!("SELECT median(x) FILTER (WHERE g = 1) {rows}")).await, vec![ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 2, 0)))]);
        assert_eq!(answers(&format!("SELECT median(x) {rows}")).await, vec![ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 3, 0)))]);
    }

    /// Partial states merge: 20 values in 2 groups over 4 partitions, in batches of 2 (the evens 2..20 give 6.5 and 11.0 at
    /// 0.25 and 0.5, the odds 1..19 give 5.5 and 10.0).
    #[tokio::test]
    async fn partial_states_of_a_list_of_fractions_merge() {
        let config = SessionConfig::new().with_target_partitions(4).with_batch_size(2);
        let values = (1..=20).map(|x| format!("({x})")).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT percentile_cont(ARRAY[0.25, 0.5]) WITHIN GROUP (ORDER BY x), g FROM (SELECT x % 2 AS g, x FROM (VALUES {values}) AS v(x)) GROUP BY g ORDER BY g");
        let floats = |xs: &[f64]| ScalarValue::List(ScalarValue::new_list_nullable(&xs.iter().map(|x| ScalarValue::Float64(Some(*x))).collect::<Vec<_>>(), &DataType::Float64));
        assert_eq!(answers_in(&SessionContext::new_with_config(config), &sql).await, vec![floats(&[6.5, 11.0]), floats(&[5.5, 10.0])]);
    }

    /// A fraction of 1.5 is refused with 22003 for a number too, alone or in a list.
    #[tokio::test]
    async fn a_continuous_fraction_out_of_range_is_refused_with_22003() {
        let e = refusal("SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(e.to_string().contains("percentile_cont's percentile is a number from 0 to 1: not 1.5"), "{e}");
        assert_eq!(crate::codes::of(&anyhow::Error::new(e)), "22003");
        let e = refusal("SELECT quantile_cont(x, [0.5, 1.5]) FROM (VALUES (1), (2)) AS t(x)").await;
        assert!(e.to_string().contains("percentile_cont's percentile is a number from 0 to 1: not 1.5"), "{e}");
    }

    /// A text is refused, as before (the words are not tested): a median of text, a list of fractions over text.
    #[tokio::test]
    async fn a_text_is_refused_by_the_median_and_the_percentile() {
        refusal("SELECT median(x) FROM (VALUES ('a'), ('b')) AS t(x)").await;
        refusal("SELECT percentile_cont(ARRAY[0.5]) WITHIN GROUP (ORDER BY x) FROM (VALUES ('a'), ('b')) AS t(x)").await;
    }

    /// A value as text: a float as Rust writes its shortest text that reads back (`5.8999999999999995`), NULL as NULL.
    fn text(v: &ScalarValue) -> String {
        match v {
            ScalarValue::Float64(Some(x)) => x.to_string(),
            ScalarValue::Float32(Some(x)) => x.to_string(),
            _ if v.is_null() => "NULL".to_string(),
            other => other.to_string(),
        }
    }

    /// Every row of `sql` in `ctx`, each column as `text`.
    async fn texts_in(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
        register(ctx);
        let mut out = vec![];
        for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            for row in 0..batch.num_rows() {
                out.push((0..batch.num_columns()).map(|c| text(&ScalarValue::try_from_array(batch.column(c), row).unwrap())).collect());
            }
        }
        out
    }

    /// `texts_in` in a new session.
    async fn texts(sql: &str) -> Vec<Vec<String>> {
        texts_in(&SessionContext::new(), sql).await
    }

    /// `FROM (VALUES (CAST(x AS ty)), …) AS t(x)` for the numbers `xs`.
    fn column(xs: impl Iterator<Item = i64>, ty: &str) -> String {
        let rows = xs.map(|x| format!("(CAST({x} AS {ty}))")).collect::<Vec<_>>().join(", ");
        format!("FROM (VALUES {rows}) AS t(x)")
    }

    /// Postgres 16's answers, as text: DataFusion cuts the weight to six digits, which gives 5.899999 and 36.149999 here.
    #[tokio::test]
    async fn percentile_cont_keeps_every_digit_of_the_weight() {
        let one_to_eight = column(1..=8, "BIGINT");
        let cases = [
            (format!("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {one_to_eight}"), "5.8999999999999995"),
            (format!("SELECT quantile_cont(x, 0.7) {one_to_eight}"), "5.8999999999999995"),
            (format!("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x DESC) {one_to_eight}"), "3.1000000000000005"),
            ("SELECT quantile_cont(DISTINCT x, 0.7) FROM (VALUES (1), (1), (2), (2), (3), (3), (4), (4), (5), (5), (6), (6), (7), (7), (8), (8)) AS t(x)".to_string(), "5.8999999999999995"),
            (format!("SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY x) {}", column(1..=38, "DOUBLE")), "36.15"),
            (format!("SELECT percentile_cont(0.07) WITHIN GROUP (ORDER BY x) {}", column((1..=101).map(|i| i * 1000), "BIGINT")), "8000.000000000001"),
            (format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) {}", column([1i64, 2].into_iter(), "BIGINT")), "1.5"),
            (format!("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {}", column(std::iter::once(3i64), "BIGINT")), "3"),
            ("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x) FROM (VALUES (CAST(NULL AS BIGINT))) AS t(x)".to_string(), "NULL"),
            ("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (2)) AS t(x) WHERE x > 5".to_string(), "NULL"),
            (format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY NULL) {}", column(1..=2, "BIGINT")), "NULL"),
            ("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (CAST(NULL AS BIGINT)), (2)) AS t(x)".to_string(), "1.5"),
        ];
        for (sql, want) in cases {
            let got: Vec<String> = answers(&sql).await.iter().map(text).collect();
            assert_eq!(got, vec![want.to_string()], "{sql}");
        }
    }

    /// A sliding frame and a running one: each row is the answer over the rows in its frame, the running third row is 2.4
    /// and its eighth 5.8999999999999995.
    #[tokio::test]
    async fn windows_answer_each_frame_in_full_precision() {
        let eight = column(1..=8, "BIGINT");
        let sliding = texts(&format!("SELECT x, quantile_cont(x, 0.7) OVER (ORDER BY x ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) {eight} ORDER BY x")).await;
        let running = texts(&format!("SELECT x, quantile_cont(x, 0.7) OVER (ORDER BY x) {eight} ORDER BY x")).await;
        for x in 1..=8i64 {
            let want = texts(&format!("SELECT quantile_cont(x, 0.7) {}", column((x - 3).max(1)..=x, "BIGINT"))).await;
            assert_eq!(sliding[x as usize - 1][1], want[0][0], "sliding row {x}");
            let want = texts(&format!("SELECT quantile_cont(x, 0.7) {}", column(1..=x, "BIGINT"))).await;
            assert_eq!(running[x as usize - 1][1], want[0][0], "running row {x}");
        }
        assert_eq!(running[2][1], "2.4");
        assert_eq!(running[7][1], "5.8999999999999995");
    }

    /// 40 groups answer each as the same query over that group alone, with the values in parts; a FILTER that leaves
    /// some groups empty gives those NULL, beside a max of the same groups.
    #[tokio::test]
    async fn grouped_percentile_cont_is_each_groups_own_answer() {
        let rows = (1..=2000i64).map(|x| format!("({}, CAST({x} AS DOUBLE))", x % 40)).collect::<Vec<_>>().join(", ");
        let all = format!("FROM (VALUES {rows}) AS t(g, x)");
        let grouped = texts(&format!("SELECT g, percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {all} GROUP BY g ORDER BY g")).await;
        assert_eq!(grouped.len(), 40);
        for (g, row) in grouped.iter().enumerate() {
            let alone = texts(&format!("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {all} WHERE g = {g}")).await;
            assert_eq!(row[1], alone[0][0], "group {g}");
        }
        let filtered = texts(&format!("SELECT g, quantile_cont(x, 0.5) FILTER (WHERE g < 20), max(x) {all} GROUP BY g ORDER BY g")).await;
        for (g, row) in filtered.iter().enumerate() {
            assert_eq!(row[1] == "NULL", g >= 20, "group {g}");
            assert_ne!(row[2], "NULL", "group {g}");
        }
    }

    /// 20,000 rows in 40 groups over 4 partitions: the partial states merge, and each group is its own answer.
    #[tokio::test]
    async fn grouped_percentile_cont_merges_partial_states() {
        let rows = (1..=20_000i64).map(|x| format!("({}, CAST({x} AS DOUBLE))", x % 40)).collect::<Vec<_>>().join(", ");
        let all = format!("FROM (VALUES {rows}) AS t(g, x)");
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        let grouped = texts_in(&ctx, &format!("SELECT g, percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {all} GROUP BY g ORDER BY g")).await;
        assert_eq!(grouped.len(), 40);
        for (g, row) in grouped.iter().enumerate() {
            let alone = texts(&format!("SELECT percentile_cont(0.7) WITHIN GROUP (ORDER BY x) {all} WHERE g = {g}")).await;
            assert_eq!(row[1], alone[0][0], "group {g}");
        }
    }

    /// A REAL keeps its type through quantile_cont, alone and in groups (a DOUBLE through percentile_cont, as before).
    #[tokio::test]
    async fn a_real_keeps_its_type_through_quantile_cont() {
        let got = answers("SELECT quantile_cont(x, 0.5) FROM (VALUES (CAST(1.5 AS REAL)), (CAST(2.5 AS REAL))) AS t(x)").await;
        assert!(matches!(got[0], ScalarValue::Float32(Some(v)) if v == 2.0), "{got:?}");
        let got = answers("SELECT quantile_cont(x, 0.5) FROM (VALUES (CAST(1.5 AS REAL)), (CAST(2.5 AS REAL))) AS t(x) GROUP BY x").await;
        assert_eq!(got.len(), 2);
        assert!(got.iter().all(|v| matches!(v, ScalarValue::Float32(_))), "{got:?}");
        let got = answers("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (CAST(1.5 AS REAL)), (CAST(2.5 AS REAL))) AS t(x)").await;
        assert!(matches!(got[0], ScalarValue::Float64(Some(v)) if v == 2.0), "{got:?}");
    }

    /// `between_floats` alone: an infinity in one place gives it, two infinities in two places give NaN, a NaN of either sign
    /// sorts last, descending counts from the greatest, and no values give None.
    #[test]
    fn between_floats_follows_postgres_on_infinities_and_nans() {
        let inf = f64::INFINITY;
        let at = |fraction, descending| At { fraction, descending, median: false };
        assert_eq!(between_floats::<Float64Type>(&mut [1.0, inf], at(0.5, false)), Some(inf));
        assert!(between_floats::<Float64Type>(&mut [inf, inf], at(0.5, false)).unwrap().is_nan());
        assert_eq!(between_floats::<Float64Type>(&mut [inf, 1.0], at(0.0, false)), Some(1.0));
        assert_eq!(between_floats::<Float64Type>(&mut [inf, inf], At { median: true, ..at(0.5, false) }), Some(inf));
        let nan = f64::NAN;
        let values = [-nan, 3.0, nan, 1.0];
        assert_eq!(between_floats::<Float64Type>(&mut values.clone(), at(0.0, false)), Some(1.0));
        assert!(between_floats::<Float64Type>(&mut values.clone(), at(1.0, false)).unwrap().is_nan());
        assert!(between_floats::<Float64Type>(&mut values.clone(), at(0.0, true)).unwrap().is_nan());
        assert_eq!(between_floats::<Float64Type>(&mut [1.0, 2.0, 3.0, 4.0], at(0.25, true)), Some(3.25));
        assert_eq!(between_floats::<Float32Type>(&mut [1.0f32, 2.0], at(0.5, false)), Some(1.5));
        assert_eq!(between_floats::<Float64Type>(&mut Vec::<f64>::new(), at(0.5, false)), None);
    }

    /// DataFusion's percentile_cont over 150,000 groups of two values, in 4 partitions: each group's answer is its own, so the
    /// count is 150,000 (the groups are too many for the partial step, which `convert_to_state` takes the value alone for).
    #[tokio::test]
    async fn quantile_cont_over_many_groups_takes_its_value_alone() {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        let got = answers_in(&ctx, "SELECT count(q) FROM (SELECT quantile_cont(i, 0.5) q FROM generate_series(1,300000) s(i) GROUP BY i % 150000) z").await;
        assert_eq!(got, vec![ScalarValue::Int64(Some(150_000))]);
    }

    /// The middle of two doubles at the type's ends is 0, not an overflow (DuckDB's answer; Postgres answers infinity here).
    #[tokio::test]
    async fn the_median_of_doubles_at_the_ends_is_halfway() {
        let ends = "FROM (VALUES (CAST(-1.7e308 AS DOUBLE)), (CAST(1.7e308 AS DOUBLE))) AS t(x)";
        assert_eq!(answers(&format!("SELECT median(x) {ends}")).await, vec![ScalarValue::Float64(Some(0.0))]);
        assert_eq!(answers(&format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) {ends}")).await, vec![ScalarValue::Float64(Some(0.0))]);
    }

    /// A median of times and timestamps is in whole microseconds, rounded half away from zero of the result, as DuckDB rounds it:
    /// `10:00:00` and `10:00:00.000003` give `.000002`, and on both sides of 1970 the answer is the same rule (`.000001` for
    /// 1960 and `.000003` after it, which is `.000001` at the half: the whole part is negative there).
    #[tokio::test]
    async fn medians_of_times_round_the_result_to_whole_microseconds() {
        assert_eq!(answers("SELECT median(x) = TIME '10:00:00.000002' FROM (VALUES (TIME '10:00:00'), (TIME '10:00:00.000003')) AS t(x)").await, vec![ScalarValue::Boolean(Some(true))]);
        let micro = "Timestamp(Microsecond, None)";
        for (lo, hi, want) in [
            ("1960-01-01 00:00:00", "1960-01-01 00:00:00.000003", "1960-01-01 00:00:00.000001"),
            ("1960-01-01 00:00:00.000001", "1960-01-01 00:00:00.000004", "1960-01-01 00:00:00.000002"),
            ("1969-12-31 23:59:59.999999", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000001"),
        ] {
            let sql = format!("SELECT quantile_cont(x, 0.5) = arrow_cast(TIMESTAMP '{want}', '{micro}') FROM (VALUES (arrow_cast(TIMESTAMP '{lo}', '{micro}')), (arrow_cast(TIMESTAMP '{hi}', '{micro}'))) AS t(x)");
            assert_eq!(answers(&sql).await, vec![ScalarValue::Boolean(Some(true))], "{lo} and {hi}");
        }
    }

    /// Values that are one by their key are one value: `1 month` and `30 days` are 30 days, so the percentile_disc of `1 month`,
    /// `30 days` and `1 day` at 0.5 is `1 month`, the first seen of the key (Postgres's answer).
    #[tokio::test]
    async fn percentile_disc_counts_values_by_their_key() {
        let rows = "FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days'), (INTERVAL '1 day')) AS t(x)";
        let month = ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(1, 0, 0)));
        assert_eq!(answers(&format!("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) {rows}")).await, vec![month]);
    }

    /// quantile_disc takes DuckDB's index, which is one above Postgres's at 0.55 of 100 (the product is a whisker under 55).
    #[tokio::test]
    async fn quantile_disc_takes_duckdbs_index() {
        let hundred = column(1..=100, "BIGINT");
        assert_eq!(answers(&format!("SELECT quantile_disc(x, 0.55) {hundred}")).await, vec![ScalarValue::Int64(Some(55))]);
        assert_eq!(answers(&format!("SELECT quantile_disc(x, 0.56) {hundred}")).await, vec![ScalarValue::Int64(Some(56))]);
    }

    /// A sliding frame takes the rows that leave it back out: over 1..5 with the row before each, `quantile_disc(DISTINCT x, 0.6)`
    /// is the greater of two values (DuckDB's index), and `spark_mode` the smaller of a tie.
    #[tokio::test]
    async fn sliding_frames_retract_their_rows() {
        let five = column(1..=5, "BIGINT");
        let frame = "OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
        let second = |rows: Vec<Vec<String>>| rows.into_iter().map(|r| r[1].clone()).collect::<Vec<String>>();
        let got = second(texts(&format!("SELECT x, quantile_disc(DISTINCT x, 0.6) {frame} {five} ORDER BY x")).await);
        assert_eq!(got, ["1", "2", "3", "4", "5"]);
        let got = second(texts(&format!("SELECT x, spark_mode(x) {frame} {five} ORDER BY x")).await);
        assert_eq!(got, ["1", "1", "2", "3", "4"]);
        // (a median of dates slides too: each frame's answer is the median of its own dates)
        let dates = "FROM (VALUES (1, DATE '2024-01-01'), (2, DATE '2024-01-03')) AS t(x, d)";
        let got = second(texts(&format!("SELECT x, median(d) {frame} {dates} ORDER BY x")).await);
        let (one, both) = (texts(&format!("SELECT median(d) {dates} WHERE x = 1")).await, texts(&format!("SELECT median(d) {dates}")).await);
        assert_eq!(got, vec![one[0][0].clone(), both[0][0].clone()]);
    }

    /// A NULL fraction answers NULL, of numbers and of intervals (Postgres's answers).
    #[tokio::test]
    async fn a_null_fraction_answers_null() {
        let rows = "FROM (VALUES (1.0), (2.0)) AS t(x)";
        assert_eq!(answers(&format!("SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY x) {rows}")).await, vec![ScalarValue::Float64(None)]);
        assert_eq!(answers(&format!("SELECT percentile_disc(NULL) WITHIN GROUP (ORDER BY x) {rows}")).await, vec![ScalarValue::Float64(None)]);
        assert_eq!(answers("SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY x) FROM (VALUES (INTERVAL '1 day')) AS t(x)").await, vec![ScalarValue::IntervalMonthDayNano(None)]);
    }
}

#[cfg(test)]
mod real_percentiles {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s first row as text, or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    #[tokio::test]
    async fn a_real_percentile_cont_is_a_double_and_quantile_cont_keeps_the_real() {
        let values = "FROM (VALUES (CAST(1.9 AS REAL))) AS t(x)";
        assert_eq!(row(&format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) {values}")).await.unwrap(), ["1.899999976158142"]);
        assert_eq!(row(&format!("SELECT quantile_cont(x, 0.5) {values}")).await.unwrap(), ["1.9"]);
    }
}
