//! Spark's sketches. Its HyperLogLog sketches: `hll_sketch_agg(x[, lgConfigK])`, `hll_union_agg(sketch[, allowDifferentLgConfigK])`,
//! `hll_union(a, b[, allowDifferentLgConfigK])` and `hll_sketch_estimate(sketch)`, as `spark_hll_sketch_agg`,
//! `spark_hll_union_agg`, `spark_hll_union` and `spark_hll_sketch_estimate` (Pondra's own SQL keeps the names free; Spark
//! SQL's and `F.hll_*` are these, through `Spark::names`).
//!
//! A sketch is Apache DataSketches' HLL image, as Spark's is: an HLL_8 sketch of 2^lgConfigK registers (12 by default), a
//! value hashed as Spark's DataSketches hashes it (an INT or a BIGINT as a long, text as its UTF-8 bytes, an empty text or
//! empty bytes passed over). So a sketch Spark wrote is read here, and one written here is read by Spark. Spark writes the
//! updatable image and this the compact one: the same sketch, in fewer bytes.
//!
//! And its count-min sketch, `count_min_sketch(x, eps, confidence, seed)` as `spark_count_min_sketch`: Spark's own
//! (`CountMinSketchImpl`), its bytes Spark's to the byte.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datasketches::hash::value::raw_bytes;
use datasketches::hll::{HllSketch, HllType, HllUnion};
use std::sync::Arc;

/// Spark's default `lgConfigK`: 2^12 registers, an error of about 1.6%.
const LG_K: i64 = 12;

/// The sketch Spark's `hll_sketch_agg` keeps, and what its unions give.
const KIND: HllType = HllType::Hll8;

fn sketch_type(t: &DataType) -> Option<DataType> {
    match t {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null => Some(DataType::Binary),
        _ => None,
    }
}

fn flag_type(t: &DataType) -> Option<DataType> {
    matches!(t, DataType::Boolean | DataType::Null).then_some(DataType::Boolean)
}

/// `bytes` read as a sketch, or Spark's error naming `name`, the call that read them.
fn read(bytes: &[u8], name: &str) -> Result<HllSketch> {
    HllSketch::deserialize(bytes).map_err(|_| {
        DataFusionError::Execution(format!("{name}: these bytes aren't an HLL sketch; a sketch is what hll_sketch_agg, hll_union_agg or hll_union gives"))
    })
}

fn different(name: &str, a: u8, b: u8) -> DataFusionError {
    DataFusionError::Execution(format!(
        "{name}: the sketches' lgConfigK values differ, {a} and {b}; with allowDifferentLgConfigK true the union is at the smaller"
    ))
}

/// The constant argument `i` of an aggregate's call, or `default` where the call leaves it out.
fn constant(args: &AccumulatorArgs, i: usize, default: ScalarValue, call: &str) -> Result<ScalarValue> {
    match args.exprs.get(i) {
        None => Ok(default),
        Some(e) => match e.downcast_ref::<Literal>() {
            Some(l) => Ok(l.value().clone()),
            None => plan_err!("{call}: the argument is a constant here, as Spark's is"),
        },
    }
}

/// Spark's `hll_sketch_agg(x[, lgConfigK])` as `spark_hll_sketch_agg`: the sketch of the group's values (an INT, BIGINT,
/// STRING or BINARY), NULLs passed over; a group with none gives an empty sketch, as Spark's does.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkHllSketchAgg {
    signature: Signature,
}

impl SparkHllSketchAgg {
    pub(super) fn udaf() -> AggregateUDF {
        AggregateUDF::new_from_impl(SparkHllSketchAgg { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for SparkHllSketchAgg {
    fn name(&self) -> &str {
        "spark_hll_sketch_agg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let x = match types.first() {
            Some(Int32 | Int64 | Null) => Int64, // (Spark hashes an INT as the long it widens to)
            Some(t @ (Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView)) => t.clone(),
            Some(t) => return plan_err!("hll_sketch_agg(x): x is an INT, BIGINT, STRING or BINARY, as Spark's is, not {}", super::functions::spark_type(t)),
            None => return plan_err!("hll_sketch_agg takes 1 or 2 arguments: hll_sketch_agg(x[, lgConfigK])"),
        };
        match &types[1..] {
            [] => Ok(vec![x]),
            [Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32] => Ok(vec![x, Int64]),
            [k] => plan_err!("hll_sketch_agg(x, lgConfigK): lgConfigK is a whole number, not {}", super::functions::spark_type(k)),
            _ => plan_err!("hll_sketch_agg takes 1 or 2 arguments: hll_sketch_agg(x[, lgConfigK])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = match constant(&args, 1, ScalarValue::Int64(Some(LG_K)), "hll_sketch_agg(x, lgConfigK)")? {
            ScalarValue::Int64(Some(k)) if (4..=21).contains(&k) => k as u8,
            k => return exec_err!("hll_sketch_agg(x, lgConfigK): lgConfigK is from 4 to 21, as Spark's is, not {k}"),
        };
        Ok(Box::new(Sketching { sketch: HllSketch::new(k, KIND).map_err(|e| DataFusionError::Execution(e.to_string()))? }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "sketch"), DataType::Binary, true))])
    }
}

#[derive(Debug)]
struct Sketching {
    sketch: HllSketch,
}

impl Sketching {
    fn add_bytes<'a>(&mut self, values: impl Iterator<Item = Option<&'a [u8]>>) {
        for v in values.flatten().filter(|v| !v.is_empty()) {
            self.sketch.update(raw_bytes::from_slice(v));
        }
    }
}

impl Accumulator for Sketching {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = &values[0];
        match x.data_type() {
            DataType::Int64 => x.as_primitive::<Int64Type>().iter().flatten().for_each(|v| self.sketch.update(v)),
            DataType::Utf8 => self.add_bytes(x.as_string::<i32>().iter().map(|v| v.map(str::as_bytes))),
            DataType::LargeUtf8 => self.add_bytes(x.as_string::<i64>().iter().map(|v| v.map(str::as_bytes))),
            DataType::Utf8View => self.add_bytes(x.as_string_view().iter().map(|v| v.map(str::as_bytes))),
            DataType::Binary => self.add_bytes(x.as_binary::<i32>().iter()),
            DataType::LargeBinary => self.add_bytes(x.as_binary::<i64>().iter()),
            DataType::BinaryView => self.add_bytes(x.as_binary_view().iter()),
            other => return exec_err!("hll_sketch_agg of {other} isn't hashed here"),
        }
        Ok(())
    }
    // (as Spark's merge: a union at this sketch's lgConfigK, its result of this sketch's kind)
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in states[0].as_binary::<i32>().iter().flatten() {
            let other = read(bytes, "hll_sketch_agg")?;
            let mut union = HllUnion::new(self.sketch.lg_config_k()).map_err(|e| DataFusionError::Execution(e.to_string()))?;
            union.update(&self.sketch);
            union.update(&other);
            self.sketch = union.to_sketch(KIND);
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.serialize())))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.estimated_size()
    }
}

/// Spark's `hll_union_agg(sketch[, allowDifferentLgConfigK])` as `spark_hll_union_agg`: the union of the group's sketches,
/// at the first one's lgConfigK (with allowDifferentLgConfigK, at the smallest), NULLs passed over; NULL where there is
/// none. Sketches of different lgConfigK are an error unless it is true, as Spark's are.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkHllUnionAgg {
    signature: Signature,
}

impl SparkHllUnionAgg {
    pub(super) fn udaf() -> AggregateUDF {
        AggregateUDF::new_from_impl(SparkHllUnionAgg { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for SparkHllUnionAgg {
    fn name(&self) -> &str {
        "spark_hll_union_agg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [s] | [s, _] if sketch_type(s).is_none() => plan_err!("hll_union_agg(sketch): sketch is a BINARY sketch, as hll_sketch_agg gives, not {}", super::functions::spark_type(s)),
            [_] => Ok(vec![DataType::Binary]),
            [_, a] if flag_type(a).is_some() => Ok(vec![DataType::Binary, DataType::Boolean]),
            [_, a] => plan_err!("hll_union_agg(sketch, allowDifferentLgConfigK): allowDifferentLgConfigK is a boolean, not {}", super::functions::spark_type(a)),
            _ => plan_err!("hll_union_agg takes 1 or 2 arguments: hll_union_agg(sketch[, allowDifferentLgConfigK])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let allow = match constant(&args, 1, ScalarValue::Boolean(Some(false)), "hll_union_agg(sketch, allowDifferentLgConfigK)")? {
            ScalarValue::Boolean(allow) => allow.unwrap_or(false),
            other => return exec_err!("hll_union_agg(sketch, allowDifferentLgConfigK): allowDifferentLgConfigK is a boolean, not {other}"),
        };
        Ok(Box::new(Uniting { allow, union: None }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "union"), DataType::Binary, true))])
    }
}

#[derive(Debug)]
struct Uniting {
    allow: bool,
    union: Option<HllUnion>,
}

impl Uniting {
    fn add(&mut self, bytes: &[u8]) -> Result<()> {
        let sketch = read(bytes, "hll_union_agg")?;
        let union = match self.union.take() {
            Some(union) => union,
            None => HllUnion::new(sketch.lg_config_k()).map_err(|e| DataFusionError::Execution(e.to_string()))?, // (at the first sketch's lgConfigK, as Spark's)
        };
        let union = self.union.insert(union);
        if !self.allow && union.lg_config_k() != sketch.lg_config_k() {
            return Err(different("hll_union_agg", union.lg_config_k(), sketch.lg_config_k()));
        }
        union.update(&sketch);
        Ok(())
    }
}

impl Accumulator for Uniting {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        values[0].as_binary::<i32>().iter().flatten().try_for_each(|b| self.add(b))
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(self.union.as_ref().map(|u| u.to_sketch(KIND).serialize())))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.union.as_ref().map_or(0, HllUnion::estimated_size)
    }
}

/// Spark's `hll_union(a, b[, allowDifferentLgConfigK])` as `spark_hll_union`: the union of two sketches, at the smaller
/// lgConfigK; NULL where either is. Sketches of different lgConfigK are an error unless it is true, as Spark's are.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkHllUnion {
    signature: Signature,
}

impl SparkHllUnion {
    pub(super) fn new() -> SparkHllUnion {
        SparkHllUnion { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkHllUnion {
    fn name(&self) -> &str {
        "spark_hll_union"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let sketch = |t: &DataType| match sketch_type(t) {
            Some(t) => Ok(t),
            None => plan_err!("hll_union(a, b): a and b are BINARY sketches, as hll_sketch_agg gives, not {}", super::functions::spark_type(t)),
        };
        match types {
            [a, b] => Ok(vec![sketch(a)?, sketch(b)?]),
            [a, b, f] if flag_type(f).is_some() => Ok(vec![sketch(a)?, sketch(b)?, DataType::Boolean]),
            [_, _, f] => plan_err!("hll_union(a, b, allowDifferentLgConfigK): allowDifferentLgConfigK is a boolean, not {}", super::functions::spark_type(f)),
            _ => plan_err!("hll_union takes 2 or 3 arguments: hll_union(a, b[, allowDifferentLgConfigK])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (a, b) = (arrays[0].as_binary::<i32>(), arrays[1].as_binary::<i32>());
        let allow = arrays.get(2).map(|f| f.as_boolean().clone());
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            if a.is_null(i) || b.is_null(i) || allow.as_ref().is_some_and(|f| f.is_null(i)) {
                out.push(None);
                continue;
            }
            let (a, b) = (read(a.value(i), "hll_union")?, read(b.value(i), "hll_union")?);
            if !allow.as_ref().is_some_and(|f| f.value(i)) && a.lg_config_k() != b.lg_config_k() {
                return Err(different("hll_union", a.lg_config_k(), b.lg_config_k()));
            }
            let mut union = HllUnion::new(a.lg_config_k().min(b.lg_config_k())).map_err(|e| DataFusionError::Execution(e.to_string()))?;
            union.update(&a);
            union.update(&b);
            out.push(Some(union.to_sketch(KIND).serialize()));
        }
        Ok(ColumnarValue::Array(Arc::new(BinaryArray::from_iter(out))))
    }
}

/// Spark's `hll_sketch_estimate(sketch)` as `spark_hll_sketch_estimate`: the sketch's estimate of how many distinct values
/// it saw, rounded to a BIGINT as Spark's `Math.round` rounds it (half up).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkHllSketchEstimate {
    signature: Signature,
}

impl SparkHllSketchEstimate {
    pub(super) fn new() -> SparkHllSketchEstimate {
        SparkHllSketchEstimate { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkHllSketchEstimate {
    fn name(&self) -> &str {
        "spark_hll_sketch_estimate"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [s] => match sketch_type(s) {
                Some(t) => Ok(vec![t]),
                None => plan_err!("hll_sketch_estimate(sketch): sketch is a BINARY sketch, as hll_sketch_agg gives, not {}", super::functions::spark_type(s)),
            },
            _ => plan_err!("hll_sketch_estimate takes 1 argument: hll_sketch_estimate(sketch)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let sketches = args.args[0].to_array(args.number_rows)?;
        let out = sketches.as_binary::<i32>().iter().map(|b| b.map(|b| read(b, "hll_sketch_estimate").map(|s| estimate(&s))).transpose());
        Ok(ColumnarValue::Array(Arc::new(out.collect::<Result<Int64Array>>()?)))
    }
}

/// A sketch's estimate as Spark gives it: Java's `Math.round`, the long nearest, a half up.
fn estimate(sketch: &HllSketch) -> i64 {
    (sketch.estimate() + 0.5).floor() as i64
}

/// Spark's `count_min_sketch(x, eps, confidence, seed)` as `spark_count_min_sketch`: Spark's count-min sketch of the
/// group's values (a whole number, text or bytes; NULLs passed over), the bytes its `CountMinSketchImpl` writes: the
/// version (1), the count, the depth and width, each row's hash factor, and the rows' counters, big-endian. The width is
/// ceil(2 / eps), the depth ceil(-log2(1 - confidence)), the factors Java's `Random(seed)`'s (the seed's low 32 bits, as
/// Spark takes a BIGINT's), a whole number hashed as Spark's `(a * x) mod (2^31 - 1)` and text or bytes by its Murmur3.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkCountMinSketch {
    signature: Signature,
}

impl SparkCountMinSketch {
    pub(super) fn udaf() -> AggregateUDF {
        AggregateUDF::new_from_impl(SparkCountMinSketch { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

/// The most counters a count-min sketch holds here (128 MB of them): a smaller eps or a higher confidence only fills memory.
const MOST_COUNTERS: f64 = (1u64 << 24) as f64;

impl AggregateUDFImpl for SparkCountMinSketch {
    fn name(&self) -> &str {
        "spark_count_min_sketch"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let [x, eps, confidence, seed] = types else {
            return plan_err!("count_min_sketch takes 4 arguments: count_min_sketch(x, eps, confidence, seed)");
        };
        let x = match x {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | Null => Int64,
            Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView => x.clone(),
            t => return plan_err!("count_min_sketch(x, …): x is a whole number, STRING or BINARY, as Spark's is, not {}", super::functions::spark_type(t)),
        };
        let real = |t: &DataType, what: &str| match t {
            t if t.is_numeric() || *t == Null => Ok(Float64),
            t => plan_err!("count_min_sketch(x, eps, confidence, seed): {what} is a DOUBLE, not {}", super::functions::spark_type(t)),
        };
        let seed = match seed {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 => Int64,
            t => return plan_err!("count_min_sketch(x, eps, confidence, seed): seed is an INT or BIGINT, not {}", super::functions::spark_type(t)),
        };
        Ok(vec![x, real(eps, "eps")?, real(confidence, "confidence")?, seed])
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        const CALL: &str = "count_min_sketch(x, eps, confidence, seed)";
        let real = |i: usize| match constant(&args, i, ScalarValue::Null, CALL)? {
            ScalarValue::Float64(Some(v)) => Ok(v),
            other => exec_err!("{CALL}: eps and confidence are numbers, not {other}"),
        };
        let (eps, confidence) = (real(1)?, real(2)?);
        let seed = match constant(&args, 3, ScalarValue::Null, CALL)? {
            ScalarValue::Int64(Some(seed)) => seed as i32, // (its low 32 bits, as Spark's `intValue`)
            other => return exec_err!("{CALL}: seed is a whole number, not {other}"),
        };
        if !(eps > 0.0) {
            return exec_err!("{CALL}: eps is above 0, as Spark's is, not {eps}");
        }
        if !(confidence > 0.0 && confidence < 1.0) {
            return exec_err!("{CALL}: confidence is above 0 and below 1, as Spark's is, not {confidence}");
        }
        let (width, depth) = ((2.0 / eps).ceil(), (-(-confidence).ln_1p() / std::f64::consts::LN_2).ceil());
        if width * depth > MOST_COUNTERS {
            return exec_err!("{CALL}: eps {eps} and confidence {confidence} ask for {width} by {depth} counters; at most {MOST_COUNTERS} are kept here");
        }
        Ok(Box::new(CountMin::new(depth as usize, width as usize, seed)))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "sketch"), DataType::Binary, true))])
    }
}

/// Spark's `CountMinSketchImpl`: `depth` rows of `width` counters, each row's hash factor from Java's `Random(seed)`.
#[derive(Debug)]
struct CountMin {
    width: usize,
    factors: Vec<i64>,
    counters: Vec<i64>, // (row after row)
    count: i64,
}

/// Java's `new Random(seed)`, as far as `nextInt(bound)` needs it.
struct JavaRandom(i64);

impl JavaRandom {
    fn new(seed: i64) -> JavaRandom {
        JavaRandom((seed ^ 0x5DEECE66D) & ((1 << 48) - 1))
    }
    fn next(&mut self, bits: u32) -> i32 {
        self.0 = (self.0.wrapping_mul(0x5DEECE66D).wrapping_add(0xB)) & ((1 << 48) - 1);
        (self.0 >> (48 - bits)) as i32
    }
    fn next_int(&mut self, bound: i32) -> i32 {
        let m = bound - 1;
        let mut u = self.next(31);
        loop {
            let r = u % bound;
            if u.wrapping_sub(r).wrapping_add(m) >= 0 {
                return r;
            }
            u = self.next(31);
        }
    }
}

impl CountMin {
    fn new(depth: usize, width: usize, seed: i32) -> CountMin {
        let mut random = JavaRandom::new(i64::from(seed));
        let factors = (0..depth).map(|_| i64::from(random.next_int(i32::MAX))).collect();
        CountMin { width, factors, counters: vec![0; depth * width], count: 0 }
    }
    fn add_long(&mut self, item: i64) {
        const PRIME: i64 = (1 << 31) - 1;
        for (row, a) in self.factors.iter().enumerate() {
            let mut h = a.wrapping_mul(item);
            h = h.wrapping_add(h >> 32);
            h &= PRIME;
            self.counters[row * self.width + (h as i32 % self.width as i32) as usize] += 1;
        }
        self.count += 1;
    }
    fn add_bytes(&mut self, item: &[u8]) {
        let h1 = super::hash::hash_bytes(item, 0) as i32;
        let h2 = super::hash::hash_bytes(item, h1 as u32) as i32;
        for row in 0..self.factors.len() {
            let at = (h1.wrapping_add((row as i32).wrapping_mul(h2)) % self.width as i32).unsigned_abs() as usize;
            self.counters[row * self.width + at] += 1;
        }
        self.count += 1;
    }
    fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(20 + 8 * (self.factors.len() + self.counters.len()));
        out.extend(1i32.to_be_bytes());
        out.extend(self.count.to_be_bytes());
        out.extend((self.factors.len() as i32).to_be_bytes());
        out.extend((self.width as i32).to_be_bytes());
        self.factors.iter().chain(&self.counters).for_each(|v| out.extend(v.to_be_bytes()));
        out
    }
    /// Another's counters added to these, as Spark's `mergeInPlace` (the same depth, width and factors: one call's).
    fn merge(&mut self, bytes: &[u8]) -> Result<()> {
        let longs = |at: usize| bytes.get(at..at + 8).map(|b| i64::from_be_bytes(b.try_into().unwrap_or_default()));
        let (depth, width) = (self.factors.len(), self.width);
        let same = bytes.len() == 20 + 8 * (depth + depth * width)
            && bytes[12..16] == (depth as i32).to_be_bytes() && bytes[16..20] == (width as i32).to_be_bytes()
            && (0..depth).all(|i| longs(20 + 8 * i) == Some(self.factors[i]));
        if !same {
            return exec_err!("count_min_sketch: a part's sketch isn't this one's shape");
        }
        self.count += longs(4).unwrap_or(0);
        for (i, c) in self.counters.iter_mut().enumerate() {
            *c += longs(20 + 8 * (depth + i)).unwrap_or(0);
        }
        Ok(())
    }
}

impl Accumulator for CountMin {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = &values[0];
        let mut bytes = |values: &mut dyn Iterator<Item = Option<&[u8]>>| values.flatten().for_each(|v| self.add_bytes(v));
        match x.data_type() {
            DataType::Int64 => x.as_primitive::<Int64Type>().iter().flatten().for_each(|v| self.add_long(v)),
            DataType::Utf8 => bytes(&mut x.as_string::<i32>().iter().map(|v| v.map(str::as_bytes))),
            DataType::LargeUtf8 => bytes(&mut x.as_string::<i64>().iter().map(|v| v.map(str::as_bytes))),
            DataType::Utf8View => bytes(&mut x.as_string_view().iter().map(|v| v.map(str::as_bytes))),
            DataType::Binary => bytes(&mut x.as_binary::<i32>().iter()),
            DataType::LargeBinary => bytes(&mut x.as_binary::<i64>().iter()),
            DataType::BinaryView => bytes(&mut x.as_binary_view().iter()),
            other => return exec_err!("count_min_sketch of {other} isn't hashed here"),
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        states[0].as_binary::<i32>().iter().flatten().try_for_each(|b| self.merge(b))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bytes())))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + 8 * (self.factors.len() + self.counters.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sketch(values: impl IntoIterator<Item = i64>, k: u8) -> HllSketch {
        let mut s = HllSketch::new(k, KIND).unwrap();
        values.into_iter().for_each(|v| s.update(v));
        s
    }

    #[test]
    fn sketches_are_spark_s() {
        // (Spark 4.0.1's hll_sketch_agg of the INTs 1, 2, 2, 3: its updatable image, which holds these coupons)
        let spark = hex("0201070C030003082BF2FB06862FF90D758166070000000000000000000000000000000000000000");
        let theirs = HllSketch::deserialize(&spark).unwrap();
        assert_eq!(estimate(&theirs), 3);
        let ours = sketch([1, 2, 2, 3], 12);
        assert_eq!(ours.serialize()[8..], spark[8..20]); // (the same three coupons, in the same order)
        // (Spark's sketch of range(1000) at lgConfigK 10 estimates 1031)
        assert_eq!(estimate(&sketch(0..1000, 10)), 1031);
        // (text: Spark's sketch of 'a', 'b', '' and NULL holds two coupons)
        let spark = hex("0201070C030002082F823B040AFF8004000000000000000000000000000000000000000000000000");
        let mut ours = Sketching { sketch: HllSketch::new(12, KIND).unwrap() };
        ours.add_bytes([Some(&b"a"[..]), Some(b"b"), Some(b""), None].into_iter());
        assert_eq!(ours.sketch.serialize()[8..], spark[8..16]);
        // (a union at the smaller lgConfigK)
        let mut union = HllUnion::new(10).unwrap();
        union.update(&sketch([1], 10));
        union.update(&sketch([2], 12));
        assert_eq!(estimate(&union.to_sketch(KIND)), 2);
        assert!(read(&[0], "hll_sketch_estimate").is_err());
    }

    #[test]
    fn count_min_sketches_are_spark_s() {
        // (Spark 4.0.1's bytes: count_min_sketch of range(100) at eps 3.0, confidence 0.1, seed 1; at 0.5, 0.9 and seed 7)
        let mut cms = CountMin::new(1, 1, 1);
        (0..100).for_each(|v| cms.add_long(v));
        assert_eq!(cms.bytes(), hex("0000000100000000000000640000000100000001000000005D8D6AB90000000000000064"));
        let mut cms = CountMin::new(4, 4, 7);
        (0..100).for_each(|v| cms.add_long(v));
        assert_eq!(cms.bytes(), hex(concat!("0000000100000000000000640000000400000004000000005D878BCC0000000051BB9A0C000000005FE4CA2D00000000013B859C",
            "000000000000001C000000000000001B0000000000000017000000000000001600000000000000190000000000000018000000000000001A0000000000000019",
            "000000000000001A0000000000000019000000000000001900000000000000180000000000000064000000000000000000000000000000000000000000000000")));
        // (a BIGINT seed's low 32 bits: 1111111111111111111 at eps 1.5, confidence 0.2)
        assert_eq!(CountMin::new(1, 2, 1111111111111111111i64 as i32).factors, vec![0x44078BA1]);
        // (text by its UTF-8 bytes, an empty one counted: 'a', 'b', '', 'héllo wörld' at 0.5, 0.9, seed 3)
        let mut cms = CountMin::new(4, 4, 3);
        ["a", "b", "", "héllo wörld"].iter().for_each(|t| cms.add_bytes(t.as_bytes()));
        assert_eq!(cms.bytes(), hex(concat!("0000000100000000000000040000000400000004000000005D9349A60000000047FD02CC000000000916444200000000671273F5",
            "0000000000000001000000000000000100000000000000010000000000000001000000000000000200000000000000000000000000000002000000000000000",
            "0000000000000000100000000000000010000000000000001000000000000000100000000000000040000000000000000000000000000000000000000000000",
            "00")));
        // (a part's sketch merged in)
        let mut a = CountMin::new(4, 4, 7);
        let mut b = CountMin::new(4, 4, 7);
        (0..50).for_each(|v| a.add_long(v));
        (50..100).for_each(|v| b.add_long(v));
        a.merge(&b.bytes()).unwrap();
        assert_eq!(a.bytes(), cms_of_100_seed_7());
        assert!(a.merge(&CountMin::new(4, 4, 8).bytes()).is_err());
    }

    fn cms_of_100_seed_7() -> Vec<u8> {
        let mut cms = CountMin::new(4, 4, 7);
        (0..100).for_each(|v| cms.add_long(v));
        cms.bytes()
    }

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }
}
