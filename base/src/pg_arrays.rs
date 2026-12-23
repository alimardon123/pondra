//! Postgres's array functions that answered wrongly or were missing: `array_position`, `array_positions`, `array_remove`,
//! `array_replace`, `array_append`, `array_prepend`, `array_length`, `array_ndims`, `array_dims`, `trim_array` and
//! `pondra_array_fill` (the engine's `array_fill`). Each argument is coerced first, as Postgres coerces it: a list's items and
//! the scalar meet at the one type that holds both (`meet`), and a NULL array is a list of that type. A body works on whole
//! columns: one comparison (`same`) over every item, then one `zip` or `filter` and new offsets. Floats and intervals are compared as normalised copies (-0.0 is 0.0, every NaN is one NaN, an interval is its
//! total time with 30 days a month), so the items come out as they went in. A sliced list is compacted first (its values
//! cut at its first offset, its offsets shifted), and a NULL row hides its values, which no function gives out.

use crate::codes::{coded, for_datafusion, refused};
use crate::columnar;
use datafusion::arrow::array::{
    make_comparator, Array, ArrayRef, AsArray, BooleanArray, FixedSizeListArray, Int32Array, Int32Builder, Int64Array, ListArray, Scalar, StringBuilder, StructArray, UInt32Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::kernels::cmp::not_distinct;
use datafusion::arrow::compute::{filter, take};
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
};
use datafusion::arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::utils::list_ndims;
use datafusion::common::Result as DfResult;
use datafusion::functions_nested::concat::{ArrayAppend, ArrayPrepend};
use crate::united::united;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::fmt::Write as _;
use std::sync::Arc;

/// Postgres's most dimensions of an array, and its most items in one (`MaxArraySize`).
const MAX_DIMS: usize = 6;
const MAX_ITEMS: i64 = 134_217_727;
const MAX_SIZE_WORDS: &str = "array size exceeds the maximum allowed (134217727)";

type Body = dyn Fn(&[ArrayRef], usize) -> anyhow::Result<ArrayRef> + Send + Sync;
type Coerce = fn(&[DataType]) -> anyhow::Result<Vec<DataType>>;

/// One of these functions: its argument types coerced, its answer's type from them, and its body over whole columns.
struct Arr {
    name: &'static str,
    signature: Signature,
    coerce: Coerce,
    returns: fn(&[DataType]) -> DataType,
    body: Arc<Body>,
}

impl std::fmt::Debug for Arr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Arr({})", self.name) }
}
impl PartialEq for Arr {
    fn eq(&self, o: &Self) -> bool { self.name == o.name }
}
impl Eq for Arr {}
impl std::hash::Hash for Arr {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name.hash(h) }
}

impl ScalarUDFImpl for Arr {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> { (self.coerce)(types).map_err(for_datafusion) }
    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        // (from the coerced types, as DataFusion calls it with them; coercing again is idempotent)
        let c = (self.coerce)(types).map_err(for_datafusion)?;
        Ok((self.returns)(&c))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        columnar::answered(args, |args| (self.body)(&columnar::arrays(&args)?, args.number_rows).map_err(for_datafusion))
    }
}

fn udf(
    name: &'static str,
    coerce: Coerce,
    returns: fn(&[DataType]) -> DataType,
    body: impl Fn(&[ArrayRef], usize) -> anyhow::Result<ArrayRef> + Send + Sync + 'static,
) -> ScalarUDF {
    ScalarUDF::new_from_impl(Arr { name, signature: Signature::user_defined(Volatility::Immutable), coerce, returns, body: Arc::new(body) })
}

/// The functions of this module, for the engine to register.
pub fn functions() -> Vec<ScalarUDF> {
    vec![
        udf("array_position", coerce_position, |_| DataType::Int32, |a, _| body_position(a)),
        udf("array_positions", coerce_positions, |_| DataType::new_list(DataType::Int32, true), |a, _| body_positions(a)),
        udf("array_remove", coerce_remove, first_type, |a, _| body_remove(a)),
        udf("array_replace", coerce_replace, first_type, |a, _| body_replace(a)),
        udf("array_append", coerce_append, first_type, |a, n| body_push(a, n, false)),
        udf("array_prepend", coerce_prepend, second_type, |a, n| body_push(a, n, true)),
        udf("array_length", coerce_length, length_type, body_length),
        udf("array_ndims", coerce_one_list, |_| DataType::Int32, |a, n| body_ndims(&a[0], n)),
        udf("array_dims", coerce_one_list, |_| DataType::Utf8, |a, n| body_dims(&a[0], n)),
        udf("pondra_array_fill", coerce_fill, fill_type, body_fill),
        udf("trim_array", coerce_trim, first_type, |a, _| body_trim(a)),
    ]
}

// --- types -------------------------------------------------------------------------------------------------------------

fn is_list(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)) }

/// A list as Pondra's `List` of its items, each item a list the same way: a `LargeList` or a `FixedSizeList` is a `List`,
/// and a NULL is a list of NULLs. None for anything else.
fn listy(t: &DataType) -> Option<DataType> {
    let item = match t {
        DataType::Null => return Some(DataType::new_list(DataType::Null, true)),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => f.data_type(),
        _ => return None,
    };
    Some(DataType::new_list(elem_of(item), true))
}

/// An item's type as `listy` gives it: a list's items are lists of the same kind, anything else is as it is (a NULL item too).
fn elem_of(t: &DataType) -> DataType {
    if is_list(t) { listy(t).unwrap_or_else(|| t.clone()) } else { t.clone() }
}

/// The items' type of a list type (from `listy`).
fn item_of(t: &DataType) -> DataType {
    match t {
        DataType::List(f) => f.data_type().clone(),
        _ => DataType::Null,
    }
}

/// The innermost items' type.
fn leaf_of(t: &DataType) -> DataType {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => leaf_of(f.data_type()),
        _ => t.clone(),
    }
}

/// `t` with its innermost items of type `u`.
fn with_leaf(t: &DataType, u: &DataType) -> DataType {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => DataType::new_list(with_leaf(f.data_type(), u), true),
        _ => u.clone(),
    }
}

/// The one type that holds all of `ts` (a NULL holds none): the arguments meet there, as Postgres's rules have them.
fn union(ts: &[DataType]) -> anyhow::Result<DataType> {
    united(ts).ok_or_else(|| {
        let names: Vec<String> = ts.iter().map(|t| t.to_string()).collect();
        coded("42804", format!("types {} cannot be matched", names.join(" and ")))
    })
}

/// The one type an array's items, of type `e`, and what is looked for or put among them meet at. A text beside items of
/// another type is one of them written out (`array_append(dates, '2024-02-29')`): Postgres gives an untyped text their type.
fn meet(e: &DataType, xs: &[DataType]) -> anyhow::Result<DataType> {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let own = !text(e) && !e.is_null() && !is_list(e);
    let ts: Vec<DataType> = std::iter::once(e).chain(xs.iter().filter(|x| !(own && text(x)))).cloned().collect();
    union(&ts)
}

fn arity<const N: usize>(t: &[DataType], name: &str) -> anyhow::Result<[DataType; N]> {
    <[DataType; N]>::try_from(t.to_vec()).map_err(|_| coded("42883", format!("function {name} takes {N} arguments here, not {}", t.len())))
}

/// A list argument's type, or the error Postgres says for a function that takes no such.
fn list_type(t: &DataType, name: &str, all: &[DataType]) -> anyhow::Result<DataType> {
    listy(t).ok_or_else(|| {
        let names: Vec<String> = all.iter().map(|t| t.to_string()).collect();
        coded("42883", format!("function {name}({}) does not exist", names.join(", ")))
    })
}

/// The types of an array and the item searched for in it. An array of arrays is searched for an array, as DuckDB's is, and for
/// nothing else, in Postgres's words (it refuses every array of arrays).
fn searched(a: &DataType, x: &DataType, name: &str, doing: &str, all: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let e = item_of(&list_type(a, name, all)?);
    if is_list(&e) && !is_list(x) && !x.is_null() {
        return Err(coded("0A000", format!("{doing} multidimensional arrays is not supported")));
    }
    let u = meet(&e, std::slice::from_ref(x))?;
    Ok(vec![DataType::new_list(u.clone(), true), u])
}

fn coerce_remove(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a, x] = arity::<2>(t, "array_remove")?;
    searched(&a, &x, "array_remove", "removing elements from", t)
}

/// `array_position(a, x[, start])`.
fn coerce_position(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let (a, x, start) = match t {
        [a, x] => (a, x, None),
        [a, x, start] => (a, x, Some(start)),
        _ => return Err(coded("42883", format!("function array_position takes 2 or 3 arguments, not {}", t.len()))),
    };
    let mut out = searched(a, x, "array_position", "searching for elements in", t)?;
    if let Some(start) = start {
        whole(start, "array_position", t)?;
        out.push(DataType::Int64);
    }
    Ok(out)
}

fn coerce_positions(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a, x] = arity::<2>(t, "array_positions")?;
    searched(&a, &x, "array_positions", "searching for elements in", t)
}

/// A count or a bound must be a whole number: an integer, or an untyped NULL or text (which reads as one). Anything else
/// is refused as Postgres refuses a call with no such function (42883), so `1.5` is not rounded to 2.
fn whole(t: &DataType, name: &str, all: &[DataType]) -> anyhow::Result<()> {
    if t.is_null() || t.is_integer() || matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
        return Ok(());
    }
    let names: Vec<String> = all.iter().map(|t| t.to_string()).collect();
    Err(coded("42883", format!("function {name}({}) does not exist", names.join(", "))))
}

fn coerce_trim(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a, n] = arity::<2>(t, "trim_array")?;
    whole(&n, "trim_array", t)?;
    Ok(vec![list_type(&a, "trim_array", t)?, DataType::Int64])
}

fn coerce_replace(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a, x, y] = arity::<3>(t, "array_replace")?;
    let a = list_type(&a, "array_replace", t)?;
    let u = meet(&leaf_of(&a), &[x, y])?;
    Ok(vec![with_leaf(&a, &u), u.clone(), u])
}

/// The items' type of an array of `e` with `x` put to it: an array takes an array of the same kind as an item, as DuckDB's
/// does, and nothing else.
fn pushed(e: DataType, x: DataType) -> anyhow::Result<DataType> {
    if is_list(&e) && !is_list(&x) && !x.is_null() {
        return Err(coded("22000", "argument must be empty or one-dimensional array"));
    }
    meet(&e, &[x])
}

fn coerce_append(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a, x] = arity::<2>(t, "array_append")?;
    let a = list_type(&a, "array_append", t)?;
    let u = pushed(item_of(&a), x)?;
    Ok(vec![DataType::new_list(u.clone(), true), u])
}

fn coerce_prepend(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [x, a] = arity::<2>(t, "array_prepend")?;
    let a = list_type(&a, "array_prepend", t)?;
    let u = pushed(item_of(&a), x)?;
    Ok(vec![u.clone(), DataType::new_list(u, true)])
}

/// Each array is a list, and a NULL one a list of NULLs; the optional `d` is an integer (Int64 here).
fn coerce_length(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    match t {
        [a] => Ok(vec![list_type(a, "array_length", t)?]),
        [a, n] => {
            whole(n, "array_length", t)?;
            Ok(vec![list_type(a, "array_length", t)?, DataType::Int64])
        }
        _ => Err(coded("42883", format!("function array_length takes 1 or 2 arguments, not {}", t.len()))),
    }
}

fn coerce_one_list(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    let [a] = arity::<1>(t, "array")?;
    Ok(vec![list_type(&a, "array", t)?])
}

/// `pondra_array_fill(v, n[, m, …])`: integers, one dimension each; or `(v, list)`, the list holding ONE dimension.
fn coerce_fill(t: &[DataType]) -> anyhow::Result<Vec<DataType>> {
    if t.len() < 2 {
        return Err(coded("42883", "function array_fill takes at least 2 arguments"));
    }
    let v = if t[0] == DataType::Null { DataType::Utf8 } else { t[0].clone() };
    if t.len() == 2 && is_list(&t[1]) {
        return Ok(vec![v, DataType::new_list(DataType::Int64, true)]);
    }
    let mut out = vec![v];
    for d in &t[1..] {
        whole(d, "array_fill", t)?;
        out.push(DataType::Int64);
    }
    Ok(out)
}

fn first_type(t: &[DataType]) -> DataType { t[0].clone() }
fn second_type(t: &[DataType]) -> DataType { t[1].clone() }
fn length_type(t: &[DataType]) -> DataType { if t.len() == 2 { DataType::Int32 } else { DataType::Int64 } }
fn fill_type(t: &[DataType]) -> DataType {
    let mut out = t[0].clone();
    for _ in 1..t.len() {
        out = DataType::new_list(out, true);
    }
    out
}

// --- helpers over columns ----------------------------------------------------------------------------------------------

fn list_arg(a: &ArrayRef) -> anyhow::Result<&ListArray> {
    a.as_list_opt::<i32>().ok_or_else(|| coded("42883", format!("expected a list, got {}", a.data_type())))
}

fn item_field(values: &ArrayRef) -> FieldRef { Arc::new(Field::new_list_field(values.data_type().clone(), true)) }

/// `values` with the given offsets, and NULLs, as a list (its item type is `values`').
fn list_from(offsets: Vec<i32>, values: ArrayRef, nulls: Option<NullBuffer>) -> anyhow::Result<ArrayRef> {
    Ok(Arc::new(ListArray::try_new(item_field(&values), OffsetBuffer::new(offsets.into()), values, nulls)?))
}

/// A list cut to its items (from its first offset to its last), its offsets from 0 and its NULLs kept: what the bodies read.
fn compact(l: &ListArray) -> anyhow::Result<ListArray> {
    let o = l.value_offsets();
    let first = o.first().copied().unwrap_or(0);
    let last = o.last().copied().unwrap_or(0);
    let values = l.values().slice(first as usize, (last - first) as usize);
    let offsets: Vec<i32> = o.iter().map(|&x| x - first).collect();
    Ok(ListArray::try_new(item_field(&values), OffsetBuffer::new(offsets.into()), values, l.nulls().cloned())?)
}

/// The row each item of a compact list's offsets belongs to.
fn rows_of(offsets: &[i32]) -> Vec<u32> {
    let mut rows = Vec::with_capacity(offsets.last().map_or(0, |&e| e as usize));
    for (row, w) in offsets.windows(2).enumerate() {
        rows.extend(std::iter::repeat(row as u32).take((w[1] - w[0]) as usize));
    }
    rows
}

/// The offsets of the items `keep` leaves, per row of `offsets` (a compact list's).
fn kept_offsets(offsets: &[i32], keep: &BooleanArray) -> Vec<i32> {
    let mut out = Vec::with_capacity(offsets.len());
    out.push(0i32);
    let mut acc = 0i32;
    for w in offsets.windows(2) {
        for k in w[0] as usize..w[1] as usize {
            acc += keep.value(k) as i32;
        }
        out.push(acc);
    }
    out
}

/// `a` with `rows` expanded: the value of each row, once per item of that row.
fn pick(a: &ArrayRef, rows: &[u32]) -> anyhow::Result<ArrayRef> { Ok(take(a.as_ref(), &UInt32Array::from(rows.to_vec()), None)?) }

/// `f` with `values`' type.
fn of_type(f: &FieldRef, values: &ArrayRef) -> FieldRef { Arc::new(f.as_ref().clone().with_data_type(values.data_type().clone())) }

/// `a` read as the comparison wants it: a float's -0.0 is 0.0 and every NaN is one NaN; an interval is one number, its
/// total time in nanoseconds with 30 days a month and 24 hours a day (Postgres's own rule), a Decimal128. A list's items and
/// a struct's fields are read so too. A type with none of these is `a` itself.
pub fn normal(a: &ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Float64 => Arc::new(a.as_primitive::<Float64Type>().unary::<_, Float64Type>(|x| if x.is_nan() { f64::NAN } else { x + 0.0 })),
        DataType::Float32 => Arc::new(a.as_primitive::<Float32Type>().unary::<_, Float32Type>(|x| if x.is_nan() { f32::NAN } else { x + 0.0 })),
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let total = |v: IntervalMonthDayNano| (v.months as i128 * 30 + v.days as i128) * 86_400_000_000_000 + v.nanoseconds as i128;
            Arc::new(a.as_primitive::<IntervalMonthDayNanoType>().unary::<_, Decimal128Type>(total).with_data_type(DataType::Decimal128(38, 0)))
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            let values = normal(l.values());
            if Arc::ptr_eq(&values, l.values()) {
                return a.clone();
            }
            Arc::new(ListArray::new(of_type(f, &values), l.offsets().clone(), values, l.nulls().cloned()))
        }
        DataType::FixedSizeList(f, size) => {
            let l = a.as_fixed_size_list();
            let values = normal(l.values());
            if Arc::ptr_eq(&values, l.values()) {
                return a.clone();
            }
            Arc::new(FixedSizeListArray::new(of_type(f, &values), *size, values, l.nulls().cloned()))
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let columns: Vec<ArrayRef> = s.columns().iter().map(normal).collect();
            if columns.iter().zip(s.columns()).all(|(new, old)| Arc::ptr_eq(new, old)) {
                return a.clone();
            }
            let fields: Vec<FieldRef> = fields.iter().zip(&columns).map(|(f, c)| of_type(f, c)).collect();
            Arc::new(StructArray::new(fields.into(), columns, s.nulls().cloned()))
        }
        _ => a.clone(),
    }
}

/// Whether each item of `vals` is the value of its row of `x`, `rows[i]` (two NULLs are: IS NOT DISTINCT FROM).
pub fn same(vals: &ArrayRef, x: &ArrayRef, rows: &[u32]) -> anyhow::Result<BooleanArray> {
    if vals.is_empty() {
        return Ok(BooleanArray::from(Vec::<bool>::new()));
    }
    if vals.data_type().is_null() {
        let null = x.logical_nulls();
        return Ok(rows.iter().map(|&r| Some(null.as_ref().is_some_and(|n| n.is_null(r as usize)))).collect());
    }
    let (vals, x) = (normal(vals), normal(x));
    if !vals.data_type().is_nested() {
        // (one value for every row, as a constant is, is compared as one)
        let each = make_comparator(&x, &x, SortOptions::default())?;
        if (1..x.len()).all(|i| each(0, i).is_eq()) {
            return Ok(not_distinct(&vals, &Scalar::new(x.slice(0, 1)))?);
        }
        if x.data_type().is_primitive() {
            return Ok(not_distinct(&vals, &pick(&x, rows)?)?);
        }
    }
    let cmp = make_comparator(&vals, &x, SortOptions::default())?;
    Ok(rows.iter().enumerate().map(|(i, &r)| Some(cmp(i, r as usize).is_eq())).collect())
}

// --- array_position, array_positions -----------------------------------------------------------------------------------

/// Where the item is first, from 1, at `start` or after it (below 1 is 1, and none is past the end); NULL where it isn't.
fn body_position(args: &[ArrayRef]) -> anyhow::Result<ArrayRef> {
    let top = compact(list_arg(&args[0])?)?;
    let found = same(top.values(), &args[1], &rows_of(top.value_offsets()))?;
    let start = args.get(2).map(|s| s.as_primitive::<Int64Type>());
    let mut out = Int32Builder::with_capacity(top.len());
    for (i, w) in top.value_offsets().windows(2).enumerate() {
        if top.is_null(i) {
            out.append_null();
            continue;
        }
        let len = i64::from(w[1] - w[0]);
        let from = match start {
            Some(s) if s.is_null(i) => return Err(coded("22004", "initial position must not be null")),
            Some(s) => s.value(i).clamp(1, len + 1) - 1,
            None => 0,
        };
        let rest = found.values().slice(w[0] as usize + from as usize, (len - from) as usize);
        out.append_option(rest.set_indices().next().map(|k| (from as usize + k + 1) as i32));
    }
    Ok(Arc::new(out.finish()))
}

/// Every place the item is at, from 1.
fn body_positions(args: &[ArrayRef]) -> anyhow::Result<ArrayRef> {
    let top = compact(list_arg(&args[0])?)?;
    let found = same(top.values(), &args[1], &rows_of(top.value_offsets()))?;
    let mut places = Vec::new();
    let mut offsets = vec![0i32];
    for (i, w) in top.value_offsets().windows(2).enumerate() {
        if top.is_valid(i) {
            places.extend(found.values().slice(w[0] as usize, (w[1] - w[0]) as usize).set_indices().map(|k| k as i32 + 1));
        }
        offsets.push(places.len() as i32);
    }
    list_from(offsets, Arc::new(Int32Array::from(places)), top.nulls().cloned())
}

// --- array_remove, array_replace ---------------------------------------------------------------------------------------

fn body_remove(args: &[ArrayRef]) -> anyhow::Result<ArrayRef> {
    let top = compact(list_arg(&args[0])?)?;
    let rows = rows_of(top.value_offsets());
    let eq = same(top.values(), &args[1], &rows)?;
    // (a NULL row's items go: they are not the row's)
    let keep: BooleanArray = rows.iter().enumerate().map(|(k, &r)| Some(!eq.value(k) && top.is_valid(r as usize))).collect();
    let values = filter(top.values().as_ref(), &keep)?;
    list_from(kept_offsets(top.value_offsets(), &keep), values, top.nulls().cloned())
}

/// `values` with every item equal to `x` (by row) replaced by `y`, in an array of arrays the innermost items. A NULL row's
/// items are replaced too: nothing gives them out.
fn replace_values(vals: &ArrayRef, rows: &[u32], x: &ArrayRef, y: &ArrayRef) -> anyhow::Result<ArrayRef> {
    if let DataType::List(_) = vals.data_type() {
        let inner = compact(list_arg(vals)?)?;
        let inner_rows = rows_of(inner.value_offsets());
        let leaf_rows: Vec<u32> = inner_rows.iter().map(|&m| rows[m as usize]).collect();
        let leaves = replace_values(inner.values(), &leaf_rows, x, y)?;
        return list_from(inner.value_offsets().to_vec(), leaves, inner.nulls().cloned());
    }
    let eq = same(vals, x, rows)?;
    let ye = pick(y, rows)?;
    Ok(zip(&eq, &ye, vals)?)
}

fn body_replace(args: &[ArrayRef]) -> anyhow::Result<ArrayRef> {
    let top = compact(list_arg(&args[0])?)?;
    let rows = rows_of(top.value_offsets());
    let values = replace_values(top.values(), &rows, &args[1], &args[2])?;
    list_from(top.value_offsets().to_vec(), values, top.nulls().cloned())
}

// --- array_append, array_prepend ---------------------------------------------------------------------------------------

/// `list` with the items of its NULL rows left out: DataFusion's append copies a row's range without asking if it is NULL.
fn drop_hidden(l: &ListArray) -> anyhow::Result<ListArray> {
    if !(0..l.len()).any(|i| l.is_null(i) && l.value_length(i) > 0) {
        return Ok(l.clone());
    }
    let top = compact(l)?;
    let rows = rows_of(top.value_offsets());
    let keep: BooleanArray = rows.iter().map(|&r| Some(top.is_valid(r as usize))).collect();
    let values = filter(top.values().as_ref(), &keep)?;
    Ok(ListArray::try_new(item_field(&values), OffsetBuffer::new(kept_offsets(top.value_offsets(), &keep).into()), values, top.nulls().cloned())?)
}

/// DataFusion's `array_append` (`prepend` false) or `array_prepend`, given a list whose NULL rows are empty.
fn body_push(args: &[ArrayRef], n: usize, prepend: bool) -> anyhow::Result<ArrayRef> {
    let (list, x) = if prepend { (&args[1], &args[0]) } else { (&args[0], &args[1]) };
    let list: ArrayRef = Arc::new(drop_hidden(list_arg(list)?)?);
    let ordered: Vec<ArrayRef> = if prepend { vec![x.clone(), list] } else { vec![list, x.clone()] };
    let fields: Vec<FieldRef> = ordered.iter().map(|a| Arc::new(Field::new("", a.data_type().clone(), true))).collect();
    let args = ScalarFunctionArgs {
        args: ordered.into_iter().map(ColumnarValue::Array).collect(),
        arg_fields: fields.clone(),
        number_rows: n,
        return_field: Arc::new(Field::new("", DataType::Null, true)), // (replaced below)
        config_options: Arc::new(ConfigOptions::default()),
    };
    let out = if prepend {
        let rf = ArrayPrepend::new().return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &[None, None] })?;
        datafusion::logical_expr::ScalarUDFImpl::invoke_with_args(&ArrayPrepend::new(), ScalarFunctionArgs { return_field: rf, ..args })?
    } else {
        let rf = ArrayAppend::new().return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &[None, None] })?;
        datafusion::logical_expr::ScalarUDFImpl::invoke_with_args(&ArrayAppend::new(), ScalarFunctionArgs { return_field: rf, ..args })?
    };
    Ok(out.to_array(n)?)
}

// --- array_length, array_ndims, array_dims -----------------------------------------------------------------------------

/// The length of dimension `d` (1 first) of row `row`, by its first items; None where the row has no such dimension
/// (NULL, empty, or not nested so deep).
fn dim(l: &ListArray, row: usize, d: usize) -> Option<usize> {
    if l.is_null(row) {
        return None;
    }
    let o = l.value_offsets();
    let (s, e) = (o[row] as usize, o[row + 1] as usize);
    if s == e {
        return None;
    }
    if d == 1 {
        return Some(e - s);
    }
    dim(l.values().as_list_opt::<i32>()?, s, d - 1)
}

/// The deepest dimension a row has, of the list's type.
fn depth_of(l: &ListArray) -> usize { list_ndims(l.data_type()) as usize }

/// Whether row `row` has a dimension at every depth up to `depth`. An array with an empty item at some depth has none
/// (Postgres's zero-dimensional array), so its length, dimensions and count are NULL.
fn complete(l: &ListArray, row: usize, depth: usize) -> bool { (1..=depth).all(|d| dim(l, row, d).is_some()) }

fn body_length(args: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let l = list_arg(&args[0])?;
    if args.len() == 1 {
        // (DuckDB's: the outer list's length, 0 for an empty one)
        return Ok(Arc::new((0..n).map(|i| (!l.is_null(i)).then(|| l.value_length(i) as i64)).collect::<Int64Array>()));
    }
    let d = args[1].as_primitive::<Int64Type>();
    let depth = depth_of(l);
    let out: Int32Array = (0..n)
        .map(|i| {
            if l.is_null(i) || d.is_null(i) || d.value(i) < 1 {
                return None;
            }
            let dv = usize::try_from(d.value(i)).ok()?;
            dim(l, i, dv).filter(|_| complete(l, i, depth)).and_then(|v| i32::try_from(v).ok())
        })
        .collect();
    Ok(Arc::new(out))
}

/// The list without its last items, as many as the second argument says: fewer than none, or more than it has, is refused.
fn body_trim(args: &[ArrayRef]) -> anyhow::Result<ArrayRef> {
    let (top, cut) = (compact(list_arg(&args[0])?)?, args[1].as_primitive::<Int64Type>());
    let nulls = NullBuffer::union(top.nulls(), cut.nulls());
    let mut keep = Vec::with_capacity(top.values().len());
    for (i, w) in top.value_offsets().windows(2).enumerate() {
        let len = i64::from(w[1] - w[0]);
        let left = match nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
            true => len - Some(cut.value(i)).filter(|c| (0..=len).contains(c)).ok_or_else(|| coded("2202E", format!("number of elements to trim must be between 0 and {len}")))?,
            false => 0,
        };
        keep.extend((0..len).map(|k| k < left));
    }
    let keep = BooleanArray::from(keep);
    list_from(kept_offsets(top.value_offsets(), &keep), filter(top.values().as_ref(), &keep)?, nulls)
}

fn body_ndims(a: &ArrayRef, n: usize) -> anyhow::Result<ArrayRef> {
    let l = list_arg(a)?;
    let depth = depth_of(l);
    let out: Int32Array = (0..n).map(|i| complete(l, i, depth).then_some(depth as i32)).collect();
    Ok(Arc::new(out))
}

fn body_dims(a: &ArrayRef, n: usize) -> anyhow::Result<ArrayRef> {
    let l = list_arg(a)?;
    let depth = depth_of(l);
    let mut out = StringBuilder::new();
    let mut s = String::new();
    for i in 0..n {
        if !complete(l, i, depth) {
            out.append_null();
            continue;
        }
        s.clear();
        for d in 1..=depth {
            if let Some(len) = dim(l, i, d) {
                let _ = write!(s, "[1:{len}]");
            }
        }
        out.append_value(&s);
    }
    Ok(Arc::new(out.finish()))
}

// --- pondra_array_fill -------------------------------------------------------------------------------------------------

/// The most a function that builds its answer from a number it is given (`repeat`, `lpad`, `space`, `range`, …) may build
/// in one call, all its rows' answers together: 1 GB, Postgres's limit for one value. Its list offsets are 32 bits, which
/// this keeps it well under.
pub const MOST: u64 = 1 << 30;

/// The refusal (54000) of a call whose answers would take more than `MOST`.
pub fn too_large(name: &str) -> datafusion::error::DataFusionError {
    refused("54000", format!("{name}: the answer would take more than 1 GB (Postgres's limit for one value): ask for less, or fewer rows at once"))
}

/// `v` filled to the dimensions of each row: a list of depth k, with v in its innermost items. Dimensions of 0 give `{}`,
/// and a NULL v gives NULLs; all the rows' items must fit a list's i32 offsets, and all the rows' answers together `MOST`.
fn body_fill(args: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let list_form = is_list(args[1].data_type());
    let k = if list_form { 1 } else { args.len() - 1 };
    if k > MAX_DIMS {
        return Err(coded("54000", format!("number of array dimensions ({k}) exceeds the maximum allowed ({MAX_DIMS})")));
    }
    // (each row's dimensions, k to a row, read as Postgres reads each: a NULL is an error, and so is a negative one)
    let mut dims = vec![0i64; n * k];
    if list_form {
        let l = list_arg(&args[1])?;
        let vals = l.values().as_primitive::<Int64Type>();
        for i in 0..n {
            if l.is_null(i) {
                return Err(coded("22004", "dimension array or low bound array cannot be null"));
            }
            match l.value_length(i) {
                0 => {}
                1 => {
                    let s = l.value_offsets()[i] as usize;
                    if vals.is_null(s) {
                        return Err(coded("22004", "dimension values cannot be null"));
                    }
                    dims[i] = vals.value(s);
                }
                len => return Err(coded("0A000", format!("a list of dimensions holds one dimension per row, and this row's holds {len}"))),
            }
        }
    } else {
        for (j, a) in args[1..].iter().enumerate() {
            let a = a.as_primitive::<Int64Type>();
            for i in 0..n {
                if a.is_null(i) {
                    return Err(coded("22004", "dimension values cannot be null"));
                }
                dims[i * k + j] = a.value(i);
            }
        }
    }
    // (a value's bytes: its type's width where it has one, else its own size, row by row)
    let fixed = args[0].data_type().primitive_width();
    let mut total: u64 = 0;
    for i in 0..n {
        let row = &mut dims[i * k..(i + 1) * k];
        if row.iter().any(|&d| d < 0) {
            return Err(coded("54000", MAX_SIZE_WORDS));
        }
        if row.contains(&0) {
            // (a dimension of 0 leaves the row empty, `{}`; but a dimension of i32's max still fails its lower bound, as Postgres's)
            if row.iter().any(|&d| d >= i32::MAX as i64) {
                return Err(coded("54000", "array lower bound is too large: 1"));
            }
            row[0] = 0;
            continue;
        }
        let mut size: i64 = 1;
        for &d in row.iter() {
            size = size.checked_mul(d).filter(|&s| s <= MAX_ITEMS).ok_or_else(|| coded("54000", MAX_SIZE_WORDS))?;
        }
        // (what the row takes: at each of the k levels an offset and an index for each of its items, and one value of its own)
        let width = match fixed {
            Some(w) => w as u64,
            None => crate::answer::values_size(&args[0].slice(i, 1)) as u64,
        };
        let next = (size as u64).checked_mul(4 * k as u64 + width).and_then(|b| total.checked_add(b)).filter(|&b| b <= MOST);
        total = next.ok_or_else(|| anyhow::Error::from(too_large("array_fill")))?;
    }
    // Level by level: the entries of one level are the lists of the next, each of its row's dimension long.
    let mut entries: Vec<u32> = (0..n as u32).collect();
    let mut levels: Vec<Vec<i32>> = Vec::with_capacity(k);
    for j in 0..k {
        let mut offsets = Vec::with_capacity(entries.len() + 1);
        offsets.push(0i32);
        let mut next = Vec::new();
        let mut total: i64 = 0;
        for &r in &entries {
            let d = dims[r as usize * k + j];
            total += d;
            if total > i32::MAX as i64 {
                return Err(coded("54000", MAX_SIZE_WORDS));
            }
            next.extend(std::iter::repeat(r).take(d as usize));
            offsets.push(total as i32);
        }
        levels.push(offsets);
        entries = next;
    }
    let mut child = pick(&args[0], &entries)?;
    while let Some(offsets) = levels.pop() {
        child = list_from(offsets, child, None)?;
    }
    Ok(child)
}

// --- tests -------------------------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::array::{Float64Array, StringArray};
    use datafusion::common::ScalarValue;
    use datafusion::arrow::datatypes::DataType as T;

    /// Calls the function as DataFusion does: arguments cast to the coerced types, the answer's type from them.
    fn call(name: &str, args: Vec<ArrayRef>) -> anyhow::Result<ArrayRef> {
        let f = functions().into_iter().find(|f| f.name() == name).expect("a function of this module");
        let types: Vec<DataType> = args.iter().map(|a| a.data_type().clone()).collect();
        let coerced = f.coerce_types(&types)?;
        // (the rows are the first column's: the one argument that isn't a scalar; a one-row argument is a scalar, as the planner passes a constant)
        let n = args.iter().map(|a| a.len()).find(|&l| l != 1).unwrap_or(1);
        let cast: Vec<ArrayRef> = args.iter().zip(&coerced).map(|(a, t)| datafusion::arrow::compute::cast(a, t)).collect::<Result<_, _>>()?;
        let ret = f.return_type(&types)?;
        let fields: Vec<FieldRef> = cast.iter().map(|a| Arc::new(Field::new("", a.data_type().clone(), true))).collect();
        let values = cast
            .iter()
            .map(|a| {
                if a.len() == 1 && n != 1 {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(a, 0)?))
                } else {
                    Ok(ColumnarValue::Array(a.clone()))
                }
            })
            .collect::<DfResult<Vec<_>>>()?;
        let out = f.invoke_with_args(ScalarFunctionArgs {
            args: values,
            arg_fields: fields,
            number_rows: n,
            return_field: Arc::new(Field::new("", ret, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        Ok(out.to_array(n)?)
    }

    /// Postgres's text of each row of `a` (NULL for a NULL row), as the comparison writes it.
    fn text(a: &ArrayRef) -> Vec<Option<String>> { (0..a.len()).map(|i| if a.is_null(i) { None } else { Some(cell(a, i)) }).collect() }

    fn cell(a: &ArrayRef, i: usize) -> String {
        match a.data_type() {
            T::List(_) => {
                let l = a.as_list::<i32>();
                let v = l.value(i);
                let items: Vec<String> = (0..v.len()).map(|k| if v.is_null(k) { "NULL".into() } else { cell(&v, k) }).collect();
                format!("{{{}}}", items.join(","))
            }
            T::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
            T::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
            T::Float64 => a.as_primitive::<Float64Type>().value(i).to_string(),
            T::Utf8 => {
                let s = a.as_string::<i32>().value(i);
                if s.is_empty() || s.eq_ignore_ascii_case("null") || s.chars().any(|c| ",{}\"\\ ".contains(c)) {
                    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
                } else {
                    s.to_string()
                }
            }
            other => panic!("the test's text: {other}"),
        }
    }

    fn ints(rows: &[Option<&[Option<i32>]>]) -> ArrayRef {
        let v: Vec<Option<Vec<Option<i32>>>> = rows.iter().map(|r| r.map(|x| x.to_vec())).collect();
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(v))
    }

    fn int(v: i32) -> ArrayRef { Arc::new(Int32Array::from(vec![v])) }

    fn check(name: &str, args: Vec<ArrayRef>, want: &[Option<&str>]) {
        let got = call(name, args).unwrap_or_else(|e| panic!("{name}: {e:#}"));
        let got = text(&got);
        let want: Vec<Option<String>> = want.iter().map(|w| w.map(str::to_string)).collect();
        assert_eq!(got, want, "{name}");
    }

    fn refused(name: &str, args: Vec<ArrayRef>, code: &str, words: &str) {
        let e = call(name, args).expect_err(name);
        let said = format!("{e:#}");
        assert!(said.contains(words), "{name}: {said}");
        let coded = match e.downcast_ref::<datafusion::error::DataFusionError>() {
            Some(datafusion::error::DataFusionError::External(b)) => b.downcast_ref::<crate::codes::Coded>().map(|c| c.0),
            _ => None,
        };
        assert!(coded.is_none() || coded == Some(code), "{name}: {code} expected, got {coded:?}");
    }

    #[test]
    fn a_search_finds_its_places() {
        let rows = ints(&[Some(&[Some(9)]), Some(&[Some(1), Some(2), Some(1), None]), None, Some(&[]), Some(&[Some(2), Some(1)])]).slice(1, 4);
        let null = || Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef;
        check("array_position", vec![rows.clone(), int(1)], &[Some("1"), None, None, Some("2")]);
        check("array_position", vec![rows.clone(), null()], &[Some("4"), None, None, None]);
        check("array_positions", vec![rows.clone(), int(1)], &[Some("{1,3}"), None, Some("{}"), Some("{2}")]);
        // (an item of its own for each row, and a start: below 1 is 1, and past the end finds nothing)
        let each = Arc::new(Int32Array::from(vec![2, 1, 1, 2])) as ArrayRef;
        check("array_position", vec![rows.clone(), each.clone()], &[Some("2"), None, None, Some("1")]);
        check("array_position", vec![rows.clone(), int(1), Arc::new(Int32Array::from(vec![2, 9, 9, -3]))], &[Some("3"), None, None, Some("2")]);
        refused("array_position", vec![rows.clone(), int(1), null()], "22004", "initial position must not be null");
        refused("array_position", vec![rows, int(1), Arc::new(Float64Array::from(vec![1.5]))], "42883", "does not exist");
        // (-0.0 is 0, and one NaN is another; a text is one of the array's numbers written out)
        let floats = || Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(vec![Some(1.5), Some(-f64::NAN), Some(-0.0)])])) as ArrayRef;
        check("array_position", vec![floats(), Arc::new(Float64Array::from(vec![0.0]))], &[Some("3")]);
        check("array_position", vec![floats(), Arc::new(Float64Array::from(vec![f64::NAN]))], &[Some("2")]);
        check("array_position", vec![floats(), Arc::new(StringArray::from(vec!["1.5"]))], &[Some("1")]);
        // (an array of arrays is searched for an array only)
        let deep = || Arc::new(ListArray::new(item_field(&ints(&[Some(&[])])), OffsetBuffer::new(vec![0, 2].into()), ints(&[Some(&[Some(1)]), Some(&[Some(2)])]), None)) as ArrayRef;
        check("array_position", vec![deep(), ints(&[Some(&[Some(2)])])], &[Some("2")]);
        refused("array_position", vec![deep(), int(2)], "0A000", "searching for elements in multidimensional arrays is not supported");
    }

    #[test]
    fn array_remove_takes_every_item_equal_and_keeps_nulls_out_of_the_match() {
        // Postgres: array_remove(ARRAY[1,2,1,NULL,3], 1) is {2,NULL,3}
        let a = ints(&[Some(&[Some(1), Some(2), Some(1), None, Some(3)])]);
        check("array_remove", vec![a, int(1)], &[Some("{2,NULL,3}")]);
        // Postgres: array_remove(ARRAY[1,2,NULL,3,NULL], NULL) is {1,2,3}: NULL matches NULL
        let a = ints(&[Some(&[Some(1), Some(2), None, Some(3), None])]);
        let null = Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef;
        check("array_remove", vec![a, null], &[Some("{1,2,3}")]);
    }

    #[test]
    fn array_remove_reads_a_slice_and_hides_nothing_of_a_null_row() {
        // a sliced list: its first offset isn't 0 (rows 2..5 of a six-row array)
        let all = ints(&[
            Some(&[Some(9)]),
            Some(&[Some(1), Some(5), Some(1)]),
            Some(&[Some(2)]),
            Some(&[Some(1), Some(1)]),
            None,
            Some(&[Some(7), Some(1)]),
            Some(&[]),
        ]);
        let s = all.slice(2, 3);
        check("array_remove", vec![s.clone(), int(1)], &[Some("{2}"), Some("{}"), None]);
        // a NULL row whose range still holds a 1: it hides the 1, and gives no item out
        let hidden = all.slice(3, 3);
        check("array_remove", vec![hidden, int(1)], &[Some("{}"), None, Some("{7}")]);
    }

    #[test]
    fn a_null_row_that_hides_values_gives_none_of_them_out() {
        // row 1 is NULL but its range still holds 7 and 1: the answers are NULL there, and nothing of the hidden items shows
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 5, 1, 7, 1, 9, 1]));
        let hid: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(T::Int32, true)),
            OffsetBuffer::new(vec![0, 3, 5, 7].into()),
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        ));
        // Postgres, row by row: array_remove(ARRAY[1,5,1], 1) is {5}; the NULL row is NULL; array_remove(ARRAY[9,1], 1) is {9}
        check("array_remove", vec![hid.clone(), int(1)], &[Some("{5}"), None, Some("{9}")]);
        // Postgres: array_replace(ARRAY[1,5,1], 1, 0) is {0,5,0}; array_replace(ARRAY[9,1], 1, 0) is {9,0}
        check("array_replace", vec![hid.clone(), int(1), int(0)], &[Some("{0,5,0}"), None, Some("{9,0}")]);
        // Postgres: array_append(ARRAY[1,5,1], 2) is {1,5,1,2}; array_append(NULL::int[], 2) is {2}; the hidden items are not kept
        check("array_append", vec![hid, int(2)], &[Some("{1,5,1,2}"), Some("{2}"), Some("{9,1,2}")]);
    }

    #[test]
    fn trim_array_cuts_the_last_items() {
        // Postgres: trim_array(ARRAY[1,2,3], 2) is {1}, trim_array(ARRAY[4], 1) is {}, and a NULL count is NULL
        let rows = ints(&[Some(&[Some(9)]), Some(&[Some(1), Some(2), None]), Some(&[Some(4)]), None, Some(&[Some(5), Some(6)])]).slice(1, 4);
        let cut: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(7), None]));
        check("trim_array", vec![rows.clone(), cut], &[Some("{1,2}"), Some("{}"), None, None]);
        for n in [-1, 4] {
            refused("trim_array", vec![rows.slice(0, 1), Arc::new(Int64Array::from(vec![n]))], "2202E", "number of elements to trim must be between 0 and 3");
        }
    }

    #[test]
    fn one_argument_array_length_is_the_outer_length_and_0_for_empty() {
        // (DuckDB's array_length(list): 0 for an empty list, NULL for a NULL one; the two-argument form is Postgres's)
        let rows = ints(&[Some(&[Some(1), Some(2)]), None, Some(&[])]);
        let out = call("array_length", vec![rows]).unwrap();
        assert_eq!(out.data_type(), &DataType::Int64);
        assert_eq!(text(&out), vec![Some("2".to_string()), None, Some("0".to_string())]);
    }

    #[test]
    fn zero_rows_answer_an_empty_array_of_the_type() {
        let empty = ints(&[]);
        let out = call("array_remove", vec![empty, int(1)]).unwrap();
        assert_eq!(out.len(), 0);
        assert_eq!(out.data_type(), &DataType::new_list(DataType::Int32, true));
        assert_eq!(call("array_length", vec![ints(&[]), int(1)]).unwrap().len(), 0);
    }

    #[test]
    fn array_remove_coerces_the_element_and_the_scalar_to_one_type() {
        // Postgres: array_remove(ARRAY[1.5,2], 2) is {1.5}; array_remove(ARRAY[1,2], 2.0) is {1}
        let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(1.5), Some(2.0)])]));
        let two = Arc::new(Int32Array::from(vec![2])) as ArrayRef;
        check("array_remove", vec![a, two], &[Some("{1.5}")]);
        let b = ints(&[Some(&[Some(1), Some(2)])]);
        check("array_remove", vec![b, Arc::new(Float64Array::from(vec![2.0])) as ArrayRef], &[Some("{1}")]);
    }

    #[test]
    fn floats_compare_as_postgres_does_and_keep_their_own_bits() {
        // Postgres: array_remove(ARRAY[0.0, -0.0], -0.0) is {}; array_remove(ARRAY['NaN', 1], 'NaN') is {1}
        let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
            Some(vec![Some(0.0), Some(-0.0)]),
            Some(vec![Some(f64::NAN), Some(1.0)]),
        ]));
        let x: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, f64::NAN]));
        check("array_remove", vec![a, x], &[Some("{}"), Some("{1}")]);
    }

    #[test]
    fn intervals_compare_by_their_total_time() {
        // Postgres: array_remove(ARRAY[interval '1 day', interval '24 hours'], interval '1 day') is {}
        let iv = |m: i32, d: i32, ns: i64| IntervalMonthDayNano::new(m, d, ns);
        let items = vec![iv(0, 1, 0), iv(0, 0, 24 * 3_600_000_000_000)];
        let arr = Arc::new(datafusion::arrow::array::IntervalMonthDayNanoArray::from(items)) as ArrayRef;
        let list: ArrayRef = Arc::new(ListArray::new(item_field(&arr), OffsetBuffer::new(vec![0, 2].into()), arr, None));
        let x: ArrayRef = Arc::new(datafusion::arrow::array::IntervalMonthDayNanoArray::from(vec![iv(0, 1, 0)]));
        let out = call("array_remove", vec![list, x]).unwrap();
        assert_eq!(text(&out), vec![Some("{}".to_string())]);
    }

    #[test]
    fn array_replace_replaces_every_item_and_matches_null() {
        // Postgres: array_replace(ARRAY[1,NULL,3,NULL], NULL, 0) is {1,0,3,0}
        let a = ints(&[Some(&[Some(1), None, Some(3), None])]);
        check("array_replace", vec![a, Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef, int(0)], &[Some("{1,0,3,0}")]);
        // Postgres: array_replace(ARRAY[1,2], 1, NULL) is {NULL,2}
        let a = ints(&[Some(&[Some(1), Some(2)])]);
        check("array_replace", vec![a, int(1), Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef], &[Some("{NULL,2}")]);
    }

    #[test]
    fn array_replace_in_an_array_of_arrays_replaces_the_innermost_items() {
        // Postgres: array_replace(ARRAY[[1,2],[3,1]], 1, 9) is {{9,2},{3,9}}
        let inner = ints(&[Some(&[Some(1), Some(2)]), Some(&[Some(3), Some(1)])]);
        let nested: ArrayRef = Arc::new(ListArray::new(item_field(&inner), OffsetBuffer::new(vec![0, 2].into()), inner, None));
        check("array_replace", vec![nested, int(1), int(9)], &[Some("{{9,2},{3,9}}")]);
    }

    #[test]
    fn array_replace_on_a_sliced_list_and_a_scalar_argument() {
        let all = ints(&[Some(&[Some(0)]), Some(&[Some(1), Some(1)]), Some(&[Some(5), Some(1)]), None, Some(&[Some(1)])]);
        let s = all.slice(1, 3);
        // the scalars go to every row: a call with scalar arguments
        let out = call("array_replace", vec![s, int(1), int(4)]).unwrap();
        assert_eq!(text(&out), vec![Some("{4,4}".to_string()), Some("{5,4}".to_string()), None]);
    }

    #[test]
    fn array_remove_refuses_an_array_of_arrays_in_postgres_words() {
        let inner = ints(&[Some(&[Some(1), Some(2)])]);
        let nested: ArrayRef = Arc::new(ListArray::new(item_field(&inner), OffsetBuffer::new(vec![0, 1].into()), inner, None));
        refused("array_remove", vec![nested, int(1)], "0A000", "removing elements from multidimensional arrays is not supported");
    }

    #[test]
    fn array_append_and_prepend_fill_a_null_row_and_coerce_the_element() {
        // Postgres: array_append(NULL::int[], 1) is {1}; array_append(ARRAY[1], NULL) is {1,NULL}
        let a = ints(&[None, Some(&[Some(1)])]);
        check("array_append", vec![a, int(1)], &[Some("{1}"), Some("{1,1}")]);
        // Postgres: array_append(ARRAY[1.5], 2) is {1.5,2}; array_prepend(2, ARRAY[1.5]) is {2,1.5}
        let f: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(1.5)])]));
        check("array_append", vec![f.clone(), int(2)], &[Some("{1.5,2}")]);
        check("array_prepend", vec![int(2), f], &[Some("{2,1.5}")]);
    }

    #[test]
    fn array_append_hides_nothing_of_a_null_row_on_a_slice() {
        let all = ints(&[Some(&[Some(8)]), None, Some(&[Some(2), Some(3)]), Some(&[Some(4)])]);
        let s = all.slice(1, 2); // a NULL row, then a row of 2 items
        check("array_append", vec![s, int(7)], &[Some("{7}"), Some("{2,3,7}")]);
    }

    #[test]
    fn array_append_refuses_an_array_of_arrays_in_postgres_words() {
        let inner = ints(&[Some(&[Some(1)])]);
        let nested: ArrayRef = Arc::new(ListArray::new(item_field(&inner), OffsetBuffer::new(vec![0, 1].into()), inner, None));
        refused("array_append", vec![nested, int(2)], "22000", "argument must be empty or one-dimensional array");
    }

    #[test]
    fn length_dims_and_ndims_read_the_first_items() {
        // Postgres: array_length(ARRAY[[1,2],[3,4],[5,6]], 2) is 2; array_dims of it is [1:3][1:2]; its ndims is 2
        let two = ints(&[Some(&[Some(1), Some(2)])]);
        let inner = ints(&[Some(&[Some(1), Some(2)]), Some(&[Some(3), Some(4)]), Some(&[Some(5), Some(6)])]);
        let grid: ArrayRef = Arc::new(ListArray::new(item_field(&inner), OffsetBuffer::new(vec![0, 3].into()), inner, None));
        let d2 = Arc::new(Int64Array::from(vec![2])) as ArrayRef;
        check("array_length", vec![grid.clone(), d2], &[Some("2")]);
        check("array_dims", vec![grid.clone()], &[Some("[1:3][1:2]")]);
        check("array_ndims", vec![grid], &[Some("2")]);
        // Postgres: array_length(ARRAY[1,2,3], 2) is NULL; array_length('{}'::int[], 1) is NULL; array_ndims('{}') is NULL
        check("array_length", vec![two.clone(), int(2)], &[None]);
        check("array_ndims", vec![ints(&[Some(&[])])], &[None]);
        check("array_dims", vec![ints(&[None])], &[None]);
    }

    #[test]
    fn fill_builds_its_dimensions_and_refuses_the_rest_as_postgres_does() {
        // Postgres: array_fill(7, ARRAY[2,2]) is {{7,7},{7,7}}; array_fill(7, ARRAY[0]) is {}; array_fill(NULL::int, ARRAY[2]) is {NULL,NULL}
        let two = int(2);
        let seven = int(7);
        check("pondra_array_fill", vec![seven.clone(), two.clone(), two.clone()], &[Some("{{7,7},{7,7}}")]);
        check("pondra_array_fill", vec![seven.clone(), int(0)], &[Some("{}")]);
        check("pondra_array_fill", vec![Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef, two.clone()], &[Some("{NULL,NULL}")]);
        refused("pondra_array_fill", vec![seven.clone(), int(-1)], "54000", MAX_SIZE_WORDS);
        refused("pondra_array_fill", vec![seven.clone(), int(0), int(-1)], "54000", MAX_SIZE_WORDS);
        refused("pondra_array_fill", vec![seven.clone(), int(134_217_728)], "54000", MAX_SIZE_WORDS);
        refused("pondra_array_fill", vec![seven.clone(), int(16384), int(16384)], "54000", MAX_SIZE_WORDS);
        let seven_dims = vec![seven.clone(), int(1), int(1), int(1), int(1), int(1), int(1), int(1)];
        refused("pondra_array_fill", seven_dims, "54000", "number of array dimensions (7) exceeds the maximum allowed (6)");
        let null_dim = Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef;
        refused("pondra_array_fill", vec![seven.clone(), null_dim], "22004", "dimension values cannot be null");
    }

    #[test]
    fn fill_with_a_list_holding_one_dimension_per_row() {
        let dims = ints(&[Some(&[Some(2)]), Some(&[]), Some(&[Some(0)])]);
        // (`dims` is one dimension per row: a row with more is refused, a row of none is {})
        let out = call("pondra_array_fill", vec![Arc::new(Int32Array::from(vec![7, 7, 7])) as ArrayRef, dims]).unwrap();
        assert_eq!(text(&out), vec![Some("{7,7}".to_string()), Some("{}".to_string()), Some("{}".to_string())]);
        let more = ints(&[Some(&[Some(1), Some(2)])]);
        refused("pondra_array_fill", vec![int(7), more], "0A000", "holds one dimension");
        let nulls = ints(&[None]);
        refused("pondra_array_fill", vec![int(7), nulls], "22004", "dimension array or low bound array cannot be null");
    }

    #[test]
    fn fill_refuses_what_its_rows_would_take_past_1_gb_before_building_it() {
        // (worked out only: nothing this big is built here)
        let dims = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(130_000_000i64)]); 16])) as ArrayRef;
        refused("pondra_array_fill", vec![Arc::new(Int32Array::from(vec![7; 16])) as ArrayRef, dims], "54000", "array_fill: the answer would take more than 1 GB");
        refused("pondra_array_fill", vec![int(7), int(100_000_000), int(1), int(1), int(1), int(1), int(1)], "54000", "array_fill: the answer would take more than 1 GB");
        // (one row of 100 items of a text is as it was: a value of its own size, not a type's width)
        let text = format!("{{{}}}", vec!["x"; 100].join(","));
        check("pondra_array_fill", vec![Arc::new(StringArray::from(vec!["x"])) as ArrayRef, int(100)], &[Some(text.as_str())]);
    }

    #[test]
    fn strings_and_nulls_in_a_text_array() {
        let t: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(T::Utf8, true)),
            OffsetBuffer::new(vec![0, 3].into()),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])) as ArrayRef,
            None,
        ));
        check("array_remove", vec![t, Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef], &[Some("{NULL,b}")]);
    }
    // Postgres 16's answers, row by row, to calls of these functions (or its SQLSTATE and words for a refusal).
    #[derive(Clone, Copy)]
    enum A {
        Col(&'static [Option<&'static str>], &'static str, usize),
        Sc(Option<&'static str>, &'static str, usize),
    }
    enum Out {
        Rows(&'static [Option<&'static str>]),
        Err(&'static str, &'static str),
    }
    struct Case {
        f: &'static str,
        args: &'static [A],
        out: Out,
    }
    const INT_ROWS: &[Option<&str>] = &[
        Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{-1,0,1}"),
        Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{1,2,3}"), Some("{7,1}"), None,
    ];
    const FLOAT_ROWS: &[Option<&str>] = &[
        Some("{1.5,2,NULL}"), Some("{0,-0.0}"), Some("{NaN,1}"), Some("{1.5}"), Some("{-0.0,0.0,0}"), Some("{}"), None,
    ];
    const TEXT_ROWS: &[Option<&str>] = &[
        Some("{a,b,a}"), Some("{\"\",a,NULL}"), Some("{NULL,\"NULL\"}"), Some("{\"a,b\",c}"), Some("{é,日本,é}"),
        Some("{\"a b\",a}"), Some("{}"), None,
    ];
    const TWO_ROWS: &[Option<&str>] = &[
        Some("{{1,2},{3,4}}"), Some("{{1},{2}}"), Some("{{1,1},{1,1}}"), Some("{}"), None,
    ];
    const CASES: &[Case] = &[
        Case {
            f: "array_remove",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{}"), Some("{2}"), Some("{NULL}"), Some("{NULL,2,NULL}"), Some("{-1,0}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{2,3}"), Some("{7}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("-1"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{0,1}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{1,2,3}"), Some("{7,1}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("2147483647"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{-1,0,1}"),
                Some("{-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{1,2,3}"), Some("{7,1}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("5"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{-1,0,1}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{6,7,8,9,10}"), Some("{1,2,3}"), Some("{7,1}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(Some("0"), "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{1.5,2,NULL}"), Some("{}"), Some("{NaN,1}"), Some("{1.5}"), Some("{}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(None, "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{1.5,2}"), Some("{0,-0}"), Some("{NaN,1}"), Some("{1.5}"), Some("{-0,0,0}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some(""), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a}"), Some("{a,NULL}"), Some("{NULL,\"NULL\"}"), Some("{\"a,b\",c}"), Some("{é,日本,é}"),
                Some("{\"a b\",a}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("é"), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a}"), Some("{\"\",a,NULL}"), Some("{NULL,\"NULL\"}"), Some("{\"a,b\",c}"), Some("{日本}"),
                Some("{\"a b\",a}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(None, "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a}"), Some("{\"\",a}"), Some("{\"NULL\"}"), Some("{\"a,b\",c}"), Some("{é,日本,é}"),
                Some("{\"a b\",a}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_remove",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("2.0"), "num", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,1}"), Some("{NULL}"), Some("{1,NULL,NULL}"), Some("{-1,0,1}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{1,3}"), Some("{7,1}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("9"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{9}"), Some("{9,2,9}"), Some("{NULL}"), Some("{9,NULL,2,NULL}"), Some("{-1,0,9}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{9,2,3}"), Some("{7,9}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("-1"), "int4", 0),
                A::Sc(Some("9"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{9,0,1}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{1,2,3}"), Some("{7,1}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("9"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{1}"), Some("{1,2,1}"), Some("{NULL}"), Some("{1,NULL,2,NULL}"), Some("{-1,0,1}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,9,8,9,10}"), Some("{1,2,3}"), Some("{9,1}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"), Some("{0}"), Some("{0,2,0}"), Some("{NULL}"), Some("{0,NULL,2,NULL}"), Some("{-1,0,0}"),
                Some("{2147483647,-2147483648}"), Some("{0,0}"), Some("{5,6,7,8,9,10}"), Some("{0,2,3}"), Some("{7,0}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(Some("0"), "float8", 0),
                A::Sc(Some("2.5"), "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{1.5,2,NULL}"), Some("{2.5,2.5}"), Some("{NaN,1}"), Some("{1.5}"), Some("{2.5,2.5,2.5}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(None, "float8", 0),
                A::Sc(Some("2.5"), "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{1.5,2,2.5}"), Some("{0,-0}"), Some("{NaN,1}"), Some("{1.5}"), Some("{-0,0,0}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("-0.0"), "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{-0,2,NULL}"), Some("{0,-0}"), Some("{NaN,1}"), Some("{-0}"), Some("{-0,0,0}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("NULL"), "text", 0),
                A::Sc(Some("z"), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a}"), Some("{\"\",a,NULL}"), Some("{NULL,z}"), Some("{\"a,b\",c}"), Some("{é,日本,é}"),
                Some("{\"a b\",a}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(None, "text", 0),
                A::Sc(Some("z"), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a}"), Some("{\"\",a,z}"), Some("{z,\"NULL\"}"), Some("{\"a,b\",c}"), Some("{é,日本,é}"),
                Some("{\"a b\",a}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_replace",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("a"), "text", 0),
                A::Sc(Some("NULL"), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{\"NULL\",b,\"NULL\"}"), Some("{\"\",\"NULL\",NULL}"), Some("{NULL,\"NULL\"}"), Some("{\"a,b\",c}"),
                Some("{é,日本,é}"), Some("{\"a b\",\"NULL\"}"), Some("{}"), None,
            ]),
        },
        Case {
            f: "array_append",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{1}"), Some("{1,1}"), Some("{1,2,1,1}"), Some("{NULL,1}"), Some("{1,NULL,2,NULL,1}"), Some("{-1,0,1,1}"),
                Some("{2147483647,-2147483648,1}"), Some("{0,0,1}"), Some("{5,6,7,8,9,10,1}"), Some("{1,2,3,1}"),
                Some("{7,1,1}"), Some("{1}"),
            ]),
        },
        Case {
            f: "array_append",
            args: &[
                A::Col(FLOAT_ROWS, "float8", 1),
                A::Sc(Some("1.5"), "float8", 0),
            ],
            out: Out::Rows(&[
                Some("{1.5,2,NULL,1.5}"), Some("{0,-0,1.5}"), Some("{NaN,1,1.5}"), Some("{1.5,1.5}"), Some("{-0,0,0,1.5}"),
                Some("{1.5}"), Some("{1.5}"),
            ]),
        },
        Case {
            f: "array_append",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("a"), "text", 0),
            ],
            out: Out::Rows(&[
                Some("{a,b,a,a}"), Some("{\"\",a,NULL,a}"), Some("{NULL,\"NULL\",a}"), Some("{\"a,b\",c,a}"), Some("{é,日本,é,a}"),
                Some("{\"a b\",a,a}"), Some("{a}"), Some("{a}"),
            ]),
        },
        Case {
            f: "array_append",
            args: &[
                A::Col(TWO_ROWS, "int4", 2),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Err("22000", "argument must be empty or one-dimensional array"),
        },
        Case {
            f: "array_prepend",
            args: &[
                A::Sc(Some("1"), "int4", 0),
                A::Col(INT_ROWS, "int4", 1),
            ],
            out: Out::Rows(&[
                Some("{1}"), Some("{1,1}"), Some("{1,1,2,1}"), Some("{1,NULL}"), Some("{1,1,NULL,2,NULL}"), Some("{1,-1,0,1}"),
                Some("{1,2147483647,-2147483648}"), Some("{1,0,0}"), Some("{1,5,6,7,8,9,10}"), Some("{1,1,2,3}"),
                Some("{1,7,1}"), Some("{1}"),
            ]),
        },
        Case {
            f: "array_prepend",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Col(FLOAT_ROWS, "float8", 1),
            ],
            out: Out::Rows(&[
                Some("{1.5,1.5,2,NULL}"), Some("{1.5,0,-0}"), Some("{1.5,NaN,1}"), Some("{1.5,1.5}"), Some("{1.5,-0,0,0}"),
                Some("{1.5}"), Some("{1.5}"),
            ]),
        },
        Case {
            f: "array_prepend",
            args: &[
                A::Sc(Some("a"), "text", 0),
                A::Col(TEXT_ROWS, "text", 1),
            ],
            out: Out::Rows(&[
                Some("{a,a,b,a}"), Some("{a,\"\",a,NULL}"), Some("{a,NULL,\"NULL\"}"), Some("{a,\"a,b\",c}"), Some("{a,é,日本,é}"),
                Some("{a,\"a b\",a}"), Some("{a}"), Some("{a}"),
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Rows(&[
                None, Some("1"), Some("3"), Some("1"), Some("4"), Some("3"), Some("2"), Some("2"), Some("6"), Some("3"),
                Some("2"), None,
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                None, None, None, None, None, None, None, None, None, None, None, None,
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(TWO_ROWS, "int4", 2),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("2"), Some("2"), Some("2"), None, None,
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(TWO_ROWS, "int4", 2),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                None, None, None, None, None,
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("3"), Some("3"), Some("2"), Some("2"), Some("3"), Some("2"), None, None,
            ]),
        },
        Case {
            f: "array_length",
            args: &[
                A::Col(TEXT_ROWS, "text", 1),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                None, None, None, None, None, None, None, None,
            ]),
        },
        Case {
            f: "array_ndims",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
            ],
            out: Out::Rows(&[
                None, Some("1"), Some("1"), Some("1"), Some("1"), Some("1"), Some("1"), Some("1"), Some("1"), Some("1"),
                Some("1"), None,
            ]),
        },
        Case {
            f: "array_ndims",
            args: &[
                A::Col(TWO_ROWS, "int4", 2),
            ],
            out: Out::Rows(&[
                Some("2"), Some("2"), Some("2"), None, None,
            ]),
        },
        Case {
            f: "array_dims",
            args: &[
                A::Col(INT_ROWS, "int4", 1),
            ],
            out: Out::Rows(&[
                None, Some("[1:1]"), Some("[1:3]"), Some("[1:1]"), Some("[1:4]"), Some("[1:3]"), Some("[1:2]"), Some("[1:2]"),
                Some("[1:6]"), Some("[1:3]"), Some("[1:2]"), None,
            ]),
        },
        Case {
            f: "array_dims",
            args: &[
                A::Col(TWO_ROWS, "int4", 2),
            ],
            out: Out::Rows(&[
                Some("[1:2][1:2]"), Some("[1:2][1:1]"), Some("[1:2][1:2]"), None, None,
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{{{7,7},{7,7}},{{7,7},{7,7}}}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("3"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(None, "int4", 0),
            ],
            out: Out::Err("22004", "dimension values cannot be null"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(Some("{2}"), "int4", 1),
            ],
            out: Out::Rows(&[
                Some("{7,7}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("7"), "int4", 0),
                A::Sc(None, "int4", 1),
            ],
            out: Out::Err("22004", "dimension array or low bound array cannot be null"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(None, "int4", 0),
                A::Sc(Some("0"), "int4", 0),
                A::Sc(Some("-1"), "int4", 0),
            ],
            out: Out::Err("54000", "array size exceeds the maximum allowed (134217727)"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(None, "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Err("54000", "number of array dimensions (7) exceeds the maximum allowed (6)"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(None, "int4", 0),
                A::Sc(Some("0"), "int4", 0),
                A::Sc(Some("2147483647"), "int4", 0),
            ],
            out: Out::Err("54000", "array lower bound is too large: 1"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(None, "int4", 0),
                A::Sc(Some("1000"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(None, "int4", 0),
                A::Sc(Some("{}"), "int4", 1),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("2"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{{{ab,ab},{ab,ab}},{{ab,ab},{ab,ab}}}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(Some("3"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(Some("2"), "int4", 0),
                A::Sc(None, "int4", 0),
            ],
            out: Out::Err("22004", "dimension values cannot be null"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(Some("{2}"), "int4", 1),
            ],
            out: Out::Rows(&[
                Some("{ab,ab}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("ab"), "text", 0),
                A::Sc(None, "int4", 1),
            ],
            out: Out::Err("22004", "dimension array or low bound array cannot be null"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("0"), "int4", 0),
                A::Sc(Some("-1"), "int4", 0),
            ],
            out: Out::Err("54000", "array size exceeds the maximum allowed (134217727)"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
                A::Sc(Some("1"), "int4", 0),
            ],
            out: Out::Err("54000", "number of array dimensions (7) exceeds the maximum allowed (6)"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("0"), "int4", 0),
                A::Sc(Some("2147483647"), "int4", 0),
            ],
            out: Out::Err("54000", "array lower bound is too large: 1"),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("1000"), "int4", 0),
                A::Sc(Some("0"), "int4", 0),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
        Case {
            f: "pondra_array_fill",
            args: &[
                A::Sc(Some("1.5"), "float8", 0),
                A::Sc(Some("{}"), "int4", 1),
            ],
            out: Out::Rows(&[
                Some("{}"),
            ]),
        },
    ];

    // (Postgres's array text read back into nodes, and the arrays it makes: each column built from its rows' text)
    #[derive(Clone)]
    enum N {
        Null,
        Leaf(String),
        List(Vec<N>),
    }
    fn parse_lit(s: &str) -> N {
        let b: Vec<char> = s.chars().collect();
        fn elem(b: &[char], i: &mut usize) -> N {
            if b[*i] == '{' {
                *i += 1;
                let mut items = Vec::new();
                if b[*i] == '}' {
                    *i += 1;
                    return N::List(items);
                }
                loop {
                    items.push(elem(b, i));
                    match b[*i] {
                        ',' => *i += 1,
                        '}' => {
                            *i += 1;
                            break;
                        }
                        c => panic!("table literal: {c}"),
                    }
                }
                N::List(items)
            } else if b[*i] == '"' {
                *i += 1;
                let mut s = String::new();
                while b[*i] != '"' {
                    s.push(b[*i]);
                    *i += 1;
                }
                *i += 1;
                N::Leaf(s)
            } else {
                let st = *i;
                while b[*i] != ',' && b[*i] != '}' {
                    *i += 1;
                }
                let w: String = b[st..*i].iter().collect();
                if w == "NULL" {
                    N::Null
                } else {
                    N::Leaf(w)
                }
            }
        }
        let mut i = 0;
        elem(&b, &mut i)
    }
    fn build(rows: &[Option<N>], depth: usize, leaf: &DataType) -> anyhow::Result<ArrayRef> {
        if depth == 0 {
            let v: Vec<Option<String>> = rows
                .iter()
                .map(|r| match r {
                    Some(N::Leaf(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            let s: ArrayRef = Arc::new(StringArray::from(v));
            return Ok(datafusion::arrow::compute::cast(&s, leaf)?);
        }
        let mut offs = vec![0i32];
        let mut nulls = Vec::with_capacity(rows.len());
        let mut kids: Vec<Option<N>> = Vec::new();
        for r in rows {
            match r {
                Some(N::List(items)) => {
                    nulls.push(true);
                    kids.extend(items.iter().map(|x| Some(x.clone())));
                }
                _ => nulls.push(false),
            }
            offs.push(kids.len() as i32);
        }
        let vals = build(&kids, depth - 1, leaf)?;
        list_from(offs, vals, Some(NullBuffer::from(nulls)))
    }
    fn leaf_type(leaf: &str) -> DataType {
        match leaf {
            "int4" => DataType::Int32,
            "int8" => DataType::Int64,
            "float8" | "num" => DataType::Float64,
            _ => DataType::Utf8,
        }
    }
    fn build_arg(a: &A) -> anyhow::Result<ArrayRef> {
        match a {
            A::Col(rows, leaf, depth) => {
                let nodes: Vec<Option<N>> = rows.iter().map(|r| r.map(parse_lit)).collect();
                build(&nodes, *depth, &leaf_type(leaf))
            }
            A::Sc(lit, leaf, depth) => {
                let node = lit.map(|s| if *depth == 0 { N::Leaf(s.to_string()) } else { parse_lit(s) });
                build(&[node], *depth, &leaf_type(leaf))
            }
        }
    }
    fn code_of(e: &anyhow::Error) -> Option<&'static str> {
        match e.downcast_ref::<datafusion::error::DataFusionError>() {
            Some(datafusion::error::DataFusionError::External(b)) => b.downcast_ref::<crate::codes::Coded>().map(|c| c.0),
            _ => None,
        }
    }
    #[test]
    fn answers_as_postgres_gives_them() {
        let mut bad = Vec::new();
        for (k, c) in CASES.iter().enumerate() {
            let args: Vec<ArrayRef> = c.args.iter().map(build_arg).collect::<anyhow::Result<_>>().unwrap();
            let got = call(c.f, args);
            let what = format!("#{k} {}", c.f);
            match (&c.out, got) {
                (Out::Rows(want), Ok(arr)) => {
                    let got = text(&arr);
                    let want: Vec<Option<String>> = want.iter().map(|w| w.map(str::to_string)).collect();
                    if got != want {
                        bad.push(format!("{what}: postgres {want:?}, pondra {got:?}"));
                    }
                }
                (Out::Err(code, msg), Err(e)) => {
                    let said = format!("{e:#}");
                    if !said.contains(msg) {
                        bad.push(format!("{what}: postgres {code} {msg:?}, pondra {said:?}"));
                    } else if code_of(&e) != Some(code) {
                        bad.push(format!("{what}: sqlstate postgres {code}, pondra {:?} ({said})", code_of(&e)));
                    }
                }
                (Out::Err(code, msg), Ok(arr)) => {
                    bad.push(format!("{what}: postgres refuses {code} {msg:?}, pondra answers {:?}", text(&arr)));
                }
                (Out::Rows(want), Err(e)) => {
                    bad.push(format!("{what}: postgres {want:?}, pondra refuses {e:#}"));
                }
            }
        }
        assert!(bad.is_empty(), "{} calls differ from Postgres:\n{}", bad.len(), bad.join("\n"));
    }
}
