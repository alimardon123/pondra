//! DuckDB's aggregates Pondra lacks: `approx_quantile` (Pondra's percentile sketch, rounded as DuckDB rounds an integer), `approx_top_k`
//! (the values seen most often), `histogram_exact` (a MAP of how many x equal each bin), `sem` (the standard error of the mean,
//! by Welford's update) and `lttb` (Largest-Triangle-Three-Buckets downsampling). `register` adds them to every session
//! (`dialect_fns::register` calls it last).
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, ListArray, MapArray, StructArray, UInt64Array};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Float64Type, UInt64Type};
use datafusion::common::{plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;

use crate::quantile_sketch::{merge_states, Quantiles, Rank};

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

/// `approx_quantile(x, p)`: DuckDB's approximate quantile of x's type, from Pondra's percentile sketch (`quantile_sketch`: exact
/// up to 1,024 values, within 0.5% past that), read at DuckDB's rank (`Rank::Mid`: its t-digest's, so 1 to 4 at 0.75 is 3.5,
/// where percentile_cont's is 3.25). DuckDB rounds an integer's answer to the nearest, half to even (`1..4` at 0.5 is
/// 2, the answer 2.5), and a DATE's is its day. A list of percentiles answers a list. Numbers and DATEs (42883 for others); `p`
/// a literal from 0 to 1 (22003 otherwise). The state is one sketch, kept as the values arrive and merged across parts; each
/// percentile is read from it at the end.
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
        let mut checked = vec![];
        for p in ps {
            match p {
                Some(p) if (0.0..=1.0).contains(&p) => checked.push(p),
                Some(p) => return Err(refuse("22003", format!("approx_quantile's percentile is a number from 0 to 1: not {p}"))),
                None => return Err(refuse("22003", "approx_quantile's percentile is a number from 0 to 1: not NULL")),
            }
        }
        Ok(Box::new(Approx { sketch: Quantiles::new(), ps: checked, list, ty, out: args.return_field.data_type().clone() }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "sketch"), DataType::Binary, false))])
    }
}

/// `approx_quantile`'s accumulator: one sketch fed the values (as Float64: a DATE's day), whose state is the state; each of
/// `ps` is read from it at the end. `ty` is x's type (the answer's), `out` the return type.
#[derive(Debug)]
struct Approx {
    sketch: Quantiles,
    ps: Vec<f64>,
    list: bool,
    ty: DataType,
    out: DataType,
}

impl Accumulator for Approx {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = if values[0].data_type() == &DataType::Date32 { cast(&values[0], &DataType::Int32)? } else { values[0].clone() };
        let x = cast(&x, &DataType::Float64)?;
        let xs = x.as_primitive::<Float64Type>();
        match xs.nulls() {
            None => self.sketch.add_all(xs.values()),
            Some(_) => {
                let kept: Vec<f64> = xs.iter().flatten().collect();
                self.sketch.add_all(&kept);
            }
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        merge_states(&mut self.sketch, states[0].as_ref())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::new();
        self.sketch.encode(&mut out);
        Ok(vec![ScalarValue::Binary(Some(out))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut answers = Vec::with_capacity(self.ps.len());
        for &p in &self.ps {
            let q = match self.sketch.quantile_by(p, Rank::Mid) {
                Some(q) => q,
                None => return ScalarValue::try_from(&self.out),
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
        size_of::<Self>() - size_of::<Quantiles>() + self.sketch.size() + self.ps.capacity() * size_of::<f64>()
    }
}

/// The largest `k` `approx_top_k` takes: its table holds 4k values, so a bigger k is refused rather than kept.
const APPROX_TOP_K_MAX_K: i64 = 1_000_000;

/// `approx_top_k(x, k)`: the k values seen most often, the most frequent first, as a list of x's type. The counts are Metwally's
/// space-saving sketch over at most max(64, 4k) values, so the answer is exact while there are no more distinct values than that
/// (and the k most frequent of up to three distinct values agree with DuckDB's sketch); ties come in the order of their last
/// appearance, the earliest first. NULLs are left out, and no value at all is NULL. `k` a literal from 1 to 1000000 (22023 otherwise).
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
            ScalarValue::Int64(Some(k)) if (1..=APPROX_TOP_K_MAX_K).contains(&k) => k as usize,
            _ => return Err(refuse("22023", format!("approx_top_k's k is a whole number from 1 to {APPROX_TOP_K_MAX_K}"))),
        };
        let ty = args.expr_fields[0].data_type().clone();
        let cap = k.saturating_mul(4).max(64);
        Ok(Box::new(TopK::new(k, cap, args.expr_fields[0].clone(), ty, args.return_field.data_type().clone())))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let ty = args.input_fields[0].data_type().clone();
        let list = |name: &str, item: DataType| Arc::new(Field::new(format!("{}[{name}]", args.name), DataType::List(Arc::new(Field::new_list_field(item, true))), true));
        Ok(vec![list("values", ty), list("counts", DataType::UInt64), list("errors", DataType::UInt64)])
    }
}

/// One value's entry in `approx_top_k`'s table: its count, the most it may be over by (the count of the value it replaced), `last`,
/// the running number of its last appearance (the tie order), and `id`, a number no other entry has (it makes `order`'s keys unique).
#[derive(Debug, Clone, Copy)]
struct Counter {
    count: u64,
    error: u64,
    last: u64,
    id: u64,
}

/// `approx_top_k`'s accumulator: a space-saving table of at most `cap` values, `k`, `seen` (the non-NULL values so far: the row
/// number each entry's `last` takes), `next_id` (the next entry's id), `order` (the same entries keyed by (count, last, id), so the
/// smallest is the first key), x's type `ty`, and the answer's type `out` for an empty input. Each value is held once, shared by
/// the table and `order` (12-09 audit L8). The table counts a value by its key (`sql_order::order_key` of `field`: `1 month` and
/// `30 days` are one value), and `names` holds the first value seen of a key that is not its own value.
#[derive(Debug)]
struct TopK {
    k: usize,
    cap: usize,
    seen: u64,
    next_id: u64,
    table: HashMap<Arc<ScalarValue>, Counter>,
    order: BTreeMap<(u64, u64, u64), Arc<ScalarValue>>,
    names: HashMap<Arc<ScalarValue>, Arc<ScalarValue>>,
    field: FieldRef,
    ty: DataType,
    out: DataType,
}

/// Where a new entry's value is: the row `i` of the array `values`, or the key itself when the key is the value.
type Source<'a> = Option<(&'a ArrayRef, usize)>;

impl TopK {
    fn new(k: usize, cap: usize, field: FieldRef, ty: DataType, out: DataType) -> Self {
        TopK { k, cap, seen: 0, next_id: 0, table: HashMap::new(), order: BTreeMap::new(), names: HashMap::new(), field, ty, out }
    }

    /// The value an entry's key answers for: the first one seen of the key.
    fn value_of<'a>(names: &'a HashMap<Arc<ScalarValue>, Arc<ScalarValue>>, key: &'a Arc<ScalarValue>) -> &'a ScalarValue {
        names.get(key).map_or(&**key, |v| &**v)
    }

    /// Puts `key` in the table with these numbers, and in `order`; its value is `from`'s row when the key is not the value.
    fn insert(&mut self, key: ScalarValue, from: Source<'_>, count: u64, error: u64, last: u64) -> Result<()> {
        self.next_id += 1;
        let (c, key) = (Counter { count, error, last, id: self.next_id }, Arc::new(key));
        if let Some((values, i)) = from {
            self.names.insert(key.clone(), Arc::new(ScalarValue::try_from_array(values, i)?));
        }
        self.order.insert((c.count, c.last, c.id), key.clone());
        self.table.insert(key, c);
        Ok(())
    }

    /// Adds `count` and `error` to `v`'s entry where the table has it, its last appearance now `last`: its numbers changed
    /// in place and only its key in `order` moved. Whether it had one.
    fn add(&mut self, v: &ScalarValue, count: u64, error: u64, last: u64) -> bool {
        let Some(c) = self.table.get_mut(v) else { return false };
        let held = self.order.remove(&(c.count, c.last, c.id)).expect("an entry of the table is in its order");
        (c.count, c.error, c.last) = (c.count + count, c.error + error, last);
        self.order.insert((c.count, c.last, c.id), held);
        true
    }

    /// Counts one more `v`: a value not in a full table takes the place of the smallest count (the oldest on a tie), and
    /// inherits that count as its error.
    fn offer(&mut self, key: ScalarValue, from: Source<'_>) -> Result<()> {
        self.seen += 1;
        let last = self.seen;
        if self.add(&key, 1, 0, last) {
            return Ok(());
        }
        if self.table.len() < self.cap {
            self.insert(key, from, 1, 0, last)?;
        } else if let Some(((count, _, _), evicted)) = self.order.pop_first() {
            self.table.remove(&*evicted);
            self.names.remove(&*evicted);
            self.insert(key, from, count + 1, count, last)?;
        }
        Ok(())
    }

    /// Keeps the `cap` entries with the largest counts (the earliest last appearance first on a tie), once the table is past cap.
    fn trim(&mut self) {
        if self.table.len() <= self.cap {
            return;
        }
        let mut all: Vec<(Arc<ScalarValue>, Counter)> = self.table.drain().collect();
        all.sort_by(|a, b| b.1.count.cmp(&a.1.count).then(a.1.last.cmp(&b.1.last)));
        all.truncate(self.cap);
        self.order.clear();
        for (v, c) in all {
            self.order.insert((c.count, c.last, c.id), v.clone());
            self.table.insert(v, c);
        }
        let table = &self.table;
        self.names.retain(|k, _| table.contains_key(k));
    }
}

impl Accumulator for TopK {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // (a key that is the value takes no second array: the values are their keys then)
        let x = &crate::sql_order::order_key(&self.field, &values[0])?;
        let same = Arc::ptr_eq(x, &values[0]);
        for i in (0..x.len()).filter(|&i| x.is_valid(i)) {
            let from = if same { None } else { Some((&values[0], i)) };
            self.offer(ScalarValue::try_from_array(x, i)?, from)?;
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, counts, errors) = (states[0].as_list::<i32>(), states[1].as_list::<i32>(), states[2].as_list::<i32>());
        for row in (0..values.len()).filter(|&r| values.is_valid(r)) {
            let (vs, cs, es) = (values.value(row), counts.value(row), errors.value(row));
            let (cs, es) = (cs.as_primitive::<UInt64Type>(), es.as_primitive::<UInt64Type>());
            let keys = crate::sql_order::order_key(&self.field, &vs)?;
            let same = Arc::ptr_eq(&keys, &vs);
            for i in 0..vs.len() {
                self.seen += 1;
                let (count, error, last) = (cs.value(i), es.value(i), self.seen);
                let key = ScalarValue::try_from_array(&keys, i)?;
                if !self.add(&key, count, error, last) {
                    let from = if same { None } else { Some((&vs, i)) };
                    self.insert(key, from, count, error, last)?;
                }
            }
            self.trim();
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut entries: Vec<(&ScalarValue, Counter)> = self.table.iter().map(|(k, c)| (Self::value_of(&self.names, k), *c)).collect();
        entries.sort_by_key(|(_, c)| c.last);
        let values: Vec<ScalarValue> = entries.iter().map(|(v, _)| (*v).clone()).collect();
        let counts: Vec<ScalarValue> = entries.iter().map(|(_, c)| ScalarValue::UInt64(Some(c.count))).collect();
        let errors: Vec<ScalarValue> = entries.iter().map(|(_, c)| ScalarValue::UInt64(Some(c.error))).collect();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.ty)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::UInt64)),
            ScalarValue::List(ScalarValue::new_list_nullable(&errors, &DataType::UInt64)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.table.is_empty() {
            return ScalarValue::try_from(&self.out);
        }
        // The most frequent first; ties by the last appearance, the earliest first.
        let mut ranked: Vec<(&ScalarValue, Counter)> = self.table.iter().map(|(k, c)| (Self::value_of(&self.names, k), *c)).collect();
        ranked.sort_by(|a, b| b.1.count.cmp(&a.1.count).then(a.1.last.cmp(&b.1.last)));
        let top: Vec<ScalarValue> = ranked.into_iter().take(self.k).map(|(v, _)| v.clone()).collect();
        Ok(ScalarValue::List(ScalarValue::new_list_nullable(&top, &self.ty)))
    }
    fn size(&self) -> usize {
        // The two maps' allocations, and each value once, in its shared allocation (its size and the Arc's two counts).
        let held: usize = self.table.keys().map(|v| v.size() + 2 * size_of::<usize>()).sum();
        let named: usize = self.names.values().map(|v| v.size() + 2 * size_of::<usize>()).sum();
        size_of::<Self>() + self.table.capacity() * size_of::<(Arc<ScalarValue>, Counter)>() + self.order.len() * size_of::<((u64, u64, u64), Arc<ScalarValue>)>() + held + named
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
pub(crate) fn largest(t: &DataType) -> Result<ScalarValue> {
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

/// The bins a histogram aggregate reads from the literal list its second argument is, as the list's own values (`who` names
/// the aggregate in the refusals): a list that is not a literal, or is NULL, is refused (22023).
pub(crate) fn literal_bins(args: &AccumulatorArgs, who: &str) -> Result<ArrayRef> {
    match literal(&args.exprs[1], &format!("{who}'s bins"))? {
        ScalarValue::List(l) if l.len() == 1 && l.is_valid(0) => Ok(l.value(0)),
        _ => Err(refuse("22023", format!("{who}'s bins must be a literal list"))),
    }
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
        let field = args.expr_fields[0].clone();
        let column = cast(&literal_bins(&args, "histogram_exact")?, &key)?;
        if column.null_count() > 0 {
            return Err(refuse("22004", "histogram_exact's bin cannot be NULL"));
        }
        let bins: Vec<ScalarValue> = (0..column.len()).map(|i| ScalarValue::try_from_array(&column, i)).collect::<Result<_>>()?;
        // (bins are one by their keys: `1 month` and `30 days` are one bin, and -0.0 is 0.0)
        let keys = crate::sql_order::order_key(&field, &column)?;
        let index: HashMap<ScalarValue, usize> = (0..keys.len()).map(|i| ScalarValue::try_from_array(&keys, i).map(|k| (k, i))).collect::<Result<_>>()?;
        if index.len() != bins.len() {
            return Err(refuse("22023", "histogram_exact's bins must be distinct"));
        }
        Ok(Box::new(Bins { counts: vec![0; bins.len() + 1], other: largest(&key)?, index, bins, key, field }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format!("{}[counts]", args.name), DataType::List(Arc::new(Field::new_list_field(DataType::UInt64, true))), true))])
    }
}

/// `histogram_exact`'s accumulator: how many values fell in each bin, and in no bin (the last count; its key is `other`).
#[derive(Debug)]
struct Bins {
    key: DataType,
    /// The bins' column, whose values are counted by their keys (`sql_order::order_key` of `field`).
    field: FieldRef,
    bins: Vec<ScalarValue>,
    index: HashMap<ScalarValue, usize>,
    other: ScalarValue,
    counts: Vec<u64>,
}

impl Accumulator for Bins {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = &crate::sql_order::order_key(&self.field, &values[0])?;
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
        Ok(ScalarValue::Float64((self.n > 0.0).then(|| crate::fsum::one_nan((self.m2 / self.n).sqrt() / self.n.sqrt()))))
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
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::Int64Type;

    /// The field of an Int64 column, which the top-k and bins tests give their accumulators.
    fn int_field() -> FieldRef {
        Arc::new(Field::new("x", DataType::Int64, true))
    }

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
        assert!(format!("{e:#}").contains("approx_top_k's k is a whole number from 1 to 1000000"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22023");
        let e = refusal("SELECT approx_top_k(x, 1000001) FROM (VALUES (1)) AS t(x)").await;
        assert!(format!("{e:#}").contains("approx_top_k's k is a whole number from 1 to 1000000"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22023");
        assert_eq!(answers("SELECT approx_top_k(x, 1000000) FROM (VALUES (1), (1)) AS t(x)").await, vec![ints(&[1])]);
    }

    /// With k 2 and cap 4 the table evicts three times. Offers 1,2,3,4,5,6,1,5,4,7 get row numbers 1 to 10. Each entry is
    /// value (count, last): 1, 2, 3, 4 fill the table as (1,1), (1,2), (1,3), (1,4). Offer 5 (row 5) evicts the smallest, 1 (1,1),
    /// and takes (2,5). Offer 6 (row 6) evicts 2 (1,2) and takes (2,6). Offer 1 (row 7) evicts 3 (1,3) and takes (2,7).
    /// Offer 5 (row 8) is a hit: (3,8). Offer 4 (row 9) is a hit: (2,9). Offer 7 (row 10) evicts the smallest of 6 (2,6),
    /// 1 (2,7) and 4 (2,9), which is 6, and takes (3,10). The table is then 1 (2,7), 5 (3,8), 4 (2,9), 7 (3,10), and the
    /// two most frequent, the earliest last appearance first on a tie, are 5 then 7.
    #[test]
    fn approx_top_k_eviction_matches_the_old_scan() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6, 1, 5, 4, 7]));
        let mut top = TopK::new(2, 4, int_field(), DataType::Int64, DataType::Int64);
        top.update_batch(&[col]).unwrap();
        assert_eq!(top.table.len(), 4);
        assert_eq!(top.order.len(), 4);
        assert!(top.table.keys().all(|v| Arc::strong_count(v) == 2), "(each value held once, by the table and its order: 12-09 audit L8)");
        assert_eq!(top.evaluate().unwrap(), ints(&[5, 7]));
    }

    /// Feeds `from`'s state into `into`, as a partial aggregate ships it.
    fn merge_state(into: &mut dyn Accumulator, from: &mut dyn Accumulator) {
        let arrays: Vec<ArrayRef> = from.state().unwrap().iter().map(|s| s.to_array().unwrap()).collect();
        into.merge_batch(&arrays).unwrap();
    }

    /// `approx_quantile` over 100000 rows is within 1% of the true quantiles (its sketch is bounded, not the rows).
    #[tokio::test]
    async fn approx_quantile_is_within_one_percent_over_many_rows() {
        let ints_of = |s: &ScalarValue| match s {
            ScalarValue::List(l) => l.value(0).as_primitive::<Int64Type>().values().to_vec(),
            other => panic!("not a list: {other}"),
        };
        let median = answers("SELECT approx_quantile(x, 0.5) FROM range(1, 100001) AS t(x)").await;
        let ScalarValue::Int64(Some(m)) = median[0] else { panic!("{:?}", median[0]) };
        assert!((m - 50000).abs() <= 500, "median {m}");
        let tails = answers("SELECT approx_quantile(x, [0.1, 0.9]) FROM range(1, 100001) AS t(x)").await;
        let got = ints_of(&tails[0]);
        assert!((got[0] - 10000).abs() <= 100 && (got[1] - 90000).abs() <= 900, "{got:?}");
    }

    /// `approx_top_k` over 100000 rows, where value v is seen 1000 * (10 - v) times, names the three heaviest: 0, 1 and 2.
    #[tokio::test]
    async fn approx_top_k_finds_the_heaviest_values_over_many_rows() {
        let sql = "SELECT approx_top_k(x, 3) FROM (SELECT i % 10 AS x FROM range(100000) AS t(i) WHERE (i / 10) % 10 < 10 - i % 10) AS u";
        assert_eq!(answers(sql).await, vec![ints(&[0, 1, 2])]);
    }

    /// Both accumulators stay under 64 KB after 100000 distinct values (the sketch and the table are bounded).
    #[test]
    fn approx_accumulators_stay_bounded_in_size() {
        let xs: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100_000));
        let mut quantile = Approx { sketch: Quantiles::new(), ps: vec![0.5], list: false, ty: DataType::Int64, out: DataType::Int64 };
        quantile.update_batch(std::slice::from_ref(&xs)).unwrap();
        assert!(quantile.size() < 64 * 1024, "approx_quantile is {} bytes", quantile.size());
        let mut top = TopK::new(3, 64, int_field(), DataType::Int64, DataType::Int64);
        top.update_batch(std::slice::from_ref(&xs)).unwrap();
        assert!(top.size() < 64 * 1024, "approx_top_k is {} bytes", top.size());
    }

    /// Two accumulators fed halves, one's state merged into the other, answer what one fed everything does (fewer than cap values).
    #[test]
    fn approx_top_k_merged_halves_answer_as_one_pass() {
        let col = |xs: &[i64]| -> ArrayRef { Arc::new(Int64Array::from(xs.to_vec())) };
        let fresh = || TopK::new(3, 64, int_field(), DataType::Int64, DataType::Int64);
        let (mut a, mut b, mut all) = (fresh(), fresh(), fresh());
        a.update_batch(&[col(&[1, 2, 3, 1])]).unwrap();
        b.update_batch(&[col(&[1, 2, 1, 3, 2])]).unwrap();
        all.update_batch(&[col(&[1, 2, 3, 1, 1, 2, 1, 3, 2])]).unwrap();
        merge_state(&mut a, &mut b);
        assert_eq!(a.evaluate().unwrap(), ints(&[1, 2, 3]));
        assert_eq!(all.evaluate().unwrap(), ints(&[1, 2, 3]));
    }

    /// The same for `approx_quantile`: the merged sketch answers what one sketch fed everything does.
    #[test]
    fn approx_quantile_merged_halves_answer_as_one_pass() {
        let col = |xs: &[i64]| -> ArrayRef { Arc::new(Int64Array::from(xs.to_vec())) };
        let fresh = || Approx { sketch: Quantiles::new(), ps: vec![0.5], list: false, ty: DataType::Int64, out: DataType::Int64 };
        let (mut a, mut b, mut all) = (fresh(), fresh(), fresh());
        a.update_batch(&[col(&[1, 2, 3, 4])]).unwrap();
        b.update_batch(&[col(&[5, 6, 7, 8])]).unwrap();
        all.update_batch(&[col(&[1, 2, 3, 4, 5, 6, 7, 8])]).unwrap();
        merge_state(&mut a, &mut b);
        assert_eq!(a.evaluate().unwrap(), all.evaluate().unwrap());
    }

    /// `approx_quantile` over 5,000 values reads all three percentiles from one sketch: each is the sketch's answer, rounded
    /// as the rules say (an integer's to the nearest, half to even).
    #[tokio::test]
    async fn approx_quantile_reads_each_percentile_from_one_sketch() {
        let got = answers("SELECT approx_quantile(x, [0.25, 0.5, 0.75]) FROM range(1, 5001) AS t(x)").await;
        let mut q = Quantiles::new();
        q.add_all(&(1..=5000).map(|i| i as f64).collect::<Vec<_>>());
        let want: Vec<i64> = [0.25, 0.5, 0.75].iter().map(|&p| q.quantile_by(p, Rank::Mid).unwrap().round_ties_even() as i64).collect();
        let ScalarValue::List(l) = &got[0] else { panic!("{:?}", got[0]) };
        assert_eq!(l.value(0).as_primitive::<Int64Type>().values().to_vec(), want);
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
