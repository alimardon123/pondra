//! Spark's `hash(…)` and `regexp_extract_all(…)`, as `spark_hash` and `spark_regexp_extract_all` (Pondra's own SQL keeps
//! the names free; Spark SQL's `hash` and `F.hash` are these, through `Spark::names`), and `spark_replacement`, which its
//! `regexp_replace` reads its third argument by.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, ListBuilder, StringBuilder, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use pondra_base::columnar;
use std::sync::Arc;

/// Spark's seed for `hash`.
const SEED: u32 = 42;

fn mix_k1(k: u32) -> u32 {
    k.wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593)
}

fn mix_h1(h: u32, k: u32) -> u32 {
    (h ^ k).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64)
}

fn fmix(mut h: u32, len: u32) -> u32 {
    h ^= len;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// Spark's `Murmur3_x86_32.hashInt`.
fn hash_int(v: i32, seed: u32) -> u32 {
    fmix(mix_h1(seed, mix_k1(v as u32)), 4)
}

/// Spark's `Murmur3_x86_32.hashLong`: the low word, then the high.
fn hash_long(v: i64, seed: u32) -> u32 {
    let h = mix_h1(seed, mix_k1(v as u32));
    fmix(mix_h1(h, mix_k1((v >> 32) as u32)), 8)
}

/// Spark's `Murmur3_x86_32.hashUnsafeBytes`: whole words little-endian, then each byte left over as a word of its own,
/// sign-extended (Spark's, not the reference Murmur3's tail), so a text's hash is Spark's.
fn hash_bytes(b: &[u8], seed: u32) -> u32 {
    let whole = b.len() - b.len() % 4;
    let mut h = seed;
    for w in b[..whole].chunks_exact(4) {
        h = mix_h1(h, mix_k1(u32::from_le_bytes([w[0], w[1], w[2], w[3]])));
    }
    for &x in &b[whole..] {
        h = mix_h1(h, mix_k1(x as i8 as i32 as u32));
    }
    fmix(h, b.len() as u32)
}

/// A DECIMAL's unscaled value as Java's `BigInteger.toByteArray`: big-endian two's complement in the fewest bytes.
fn big_integer_bytes(v: i128) -> Vec<u8> {
    let b = v.to_be_bytes();
    let mut at = 0;
    while at < 15 && ((b[at] == 0 && b[at + 1] & 0x80 == 0) || (b[at] == 0xff && b[at + 1] & 0x80 != 0)) {
        at += 1;
    }
    b[at..].to_vec()
}

/// Whether Spark's `hash` takes a value of this type here: an array of one that it takes, too.
fn hashable(t: &DataType) -> bool {
    use DataType::*;
    match t {
        List(f) => hashable(f.data_type()),
        t => matches!(t, Null | Boolean | Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | Date32 | Timestamp(..) | Decimal128(..)),
    }
}

/// Each row's `seeds` hashed on by the column's value, as Spark's `Murmur3Hash` does a column: a NULL leaves the seed.
fn hash_column(a: &ArrayRef, seeds: &mut [u32]) -> datafusion::common::Result<()> {
    use datafusion::arrow::datatypes::*;
    let rows = 0..a.len();
    let live = |r: usize| !a.is_null(r);
    match a.data_type() {
        DataType::Null => {}
        DataType::Boolean => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_int(a.as_boolean().value(r) as i32, seeds[r])),
        DataType::Int8 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_int(a.as_primitive::<Int8Type>().value(r) as i32, seeds[r])),
        DataType::Int16 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_int(a.as_primitive::<Int16Type>().value(r) as i32, seeds[r])),
        DataType::Int32 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_int(a.as_primitive::<Int32Type>().value(r), seeds[r])),
        DataType::Date32 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_int(a.as_primitive::<Date32Type>().value(r), seeds[r])),
        DataType::Int64 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_long(a.as_primitive::<Int64Type>().value(r), seeds[r])),
        DataType::Float32 => rows.filter(|&r| live(r)).for_each(|r| {
            let v = a.as_primitive::<Float32Type>().value(r);
            let bits = if v.is_nan() { 0x7fc0_0000 } else if v == 0.0 { 0 } else { v.to_bits() }; // (Java's floatToIntBits; -0.0 is 0.0, as Spark makes it)
            seeds[r] = hash_int(bits as i32, seeds[r]);
        }),
        DataType::Float64 => rows.filter(|&r| live(r)).for_each(|r| {
            let v = a.as_primitive::<Float64Type>().value(r);
            let bits = if v.is_nan() { 0x7ff8_0000_0000_0000 } else if v == 0.0 { 0 } else { v.to_bits() };
            seeds[r] = hash_long(bits as i64, seeds[r]);
        }),
        DataType::Timestamp(unit, _) => {
            let per = |v: i64| match unit {
                TimeUnit::Second => v.checked_mul(1_000_000),
                TimeUnit::Millisecond => v.checked_mul(1_000),
                TimeUnit::Microsecond => Some(v),
                TimeUnit::Nanosecond => Some(v.div_euclid(1_000)),
            };
            let micros = datafusion::arrow::compute::cast(a, &DataType::Int64)?;
            let micros = micros.as_primitive::<Int64Type>();
            for r in rows.filter(|&r| live(r)) {
                let us = per(micros.value(r)).ok_or_else(|| datafusion::common::DataFusionError::Execution("hash: a timestamp past Spark's microseconds".into()))?;
                seeds[r] = hash_long(us, seeds[r]); // (Spark's timestamps are microseconds)
            }
        }
        DataType::Decimal128(p, _) => {
            let d = a.as_primitive::<Decimal128Type>();
            for r in rows.filter(|&r| live(r)) {
                let v = d.value(r);
                seeds[r] = if *p <= 18 { hash_long(v as i64, seeds[r]) } else { hash_bytes(&big_integer_bytes(v), seeds[r]) }; // (Spark's: the unscaled long, or BigInteger's bytes)
            }
        }
        DataType::Utf8 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_string::<i32>().value(r).as_bytes(), seeds[r])),
        DataType::LargeUtf8 => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_string::<i64>().value(r).as_bytes(), seeds[r])),
        DataType::Utf8View => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_string_view().value(r).as_bytes(), seeds[r])),
        DataType::Binary => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_binary::<i32>().value(r), seeds[r])),
        DataType::LargeBinary => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_binary::<i64>().value(r), seeds[r])),
        DataType::BinaryView => rows.filter(|&r| live(r)).for_each(|r| seeds[r] = hash_bytes(a.as_binary_view().value(r), seeds[r])),
        // (an array's elements in turn, each hashed from the hash so far, a NULL passed over: one step of each row's
        // elements at a time, so the rows that have one hash it together)
        DataType::List(_) => {
            let l = a.as_list::<i32>();
            let (offsets, values) = (l.value_offsets(), l.values());
            let len = |r: usize| (offsets[r + 1] - offsets[r]) as usize;
            for k in 0..rows.clone().filter(|&r| live(r)).map(len).max().unwrap_or(0) {
                let at: Vec<usize> = rows.clone().filter(|&r| live(r) && len(r) > k && !values.is_null(offsets[r] as usize + k)).collect();
                if at.is_empty() {
                    continue;
                }
                let idx = UInt32Array::from_iter_values(at.iter().map(|&r| (offsets[r] as usize + k) as u32));
                let elements = datafusion::arrow::compute::take(values, &idx, None)?;
                let mut hashed: Vec<u32> = at.iter().map(|&r| seeds[r]).collect();
                hash_column(&elements, &mut hashed)?;
                for (h, &r) in hashed.into_iter().zip(&at) {
                    seeds[r] = h;
                }
            }
        }
        other => return datafusion::common::exec_err!("hash of {other} isn't written here"),
    }
    Ok(())
}

/// Spark's `hash(col, …)` as `spark_hash`: a 32-bit Murmur3 of the values in turn, from seed 42, each column's value
/// hashed on from the hash so far and a NULL passed over, so the INT is the one Spark gives the same row (a partition or a
/// bucket that agrees with Spark's). Numbers, booleans, text, bytes, dates, timestamps and DECIMALs, and arrays of them
/// (each element in turn); a struct or a map is refused by name.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkHash {
    signature: Signature,
}

impl SparkHash {
    pub(super) fn new() -> SparkHash {
        SparkHash { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkHash {
    fn name(&self) -> &str {
        "spark_hash"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        if types.is_empty() {
            return datafusion::common::plan_err!("hash takes one value or more: hash(col, …)");
        }
        match types.iter().find(|t| !hashable(t)) {
            Some(t) => datafusion::common::plan_err!("hash of {} isn't written here: hash takes numbers, booleans, text, bytes, dates, timestamps, DECIMALs and arrays of them", super::functions::spark_type(t)),
            None => Ok(types.to_vec()),
        }
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let n = args.number_rows;
        let mut seeds = vec![SEED; n];
        for a in &args.args {
            hash_column(&a.to_array(n)?, &mut seeds)?;
        }
        Ok(ColumnarValue::Array(Arc::new(Int32Array::from_iter_values(seeds.into_iter().map(|h| h as i32)))))
    }
}

/// Spark's `regexp_extract_all(str, regexp[, idx])` as `spark_regexp_extract_all`: the `idx`th group (1 without one; 0 is
/// the whole match) of every match of `regexp` in `str`, as an array of text, a group that took no part ''. A NULL
/// argument is NULL; an `idx` past the pattern's groups, or below 0, is an error, as Spark's.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct RegexpExtractAll {
    signature: Signature,
}

impl RegexpExtractAll {
    pub(super) fn new() -> RegexpExtractAll {
        RegexpExtractAll { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for RegexpExtractAll {
    fn name(&self) -> &str {
        "spark_regexp_extract_all"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        match types.len() {
            2 => Ok(vec![DataType::Utf8, DataType::Utf8]),
            3 => Ok(vec![DataType::Utf8, DataType::Utf8, DataType::Int64]),
            n => datafusion::common::plan_err!("regexp_extract_all takes 2 or 3 arguments: regexp_extract_all(str, regexp[, idx]), not {n}"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::Int64Type;
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let (texts, patterns) = (arrays[0].as_string::<i32>(), arrays[1].as_string::<i32>());
        let groups = arrays.get(2).map(|a| a.as_primitive::<Int64Type>());
        let mut out = ListBuilder::new(StringBuilder::new());
        let mut compiled: Option<(String, regex::Regex)> = None; // (the last pattern: a literal one is compiled once)
        for r in 0..n {
            if texts.is_null(r) || patterns.is_null(r) || groups.is_some_and(|g| g.is_null(r)) {
                out.append_null();
                continue;
            }
            let pattern = patterns.value(r);
            if compiled.as_ref().is_none_or(|(p, _)| p != pattern) {
                let re = regex::Regex::new(pattern).map_err(|e| datafusion::common::DataFusionError::Execution(format!("regexp_extract_all: the pattern {pattern:?} isn't one here: {e}")))?;
                compiled = Some((pattern.to_string(), re));
            }
            let re = &compiled.as_ref().expect("compiled above").1;
            let idx = groups.map_or(1, |g| g.value(r));
            let count = re.captures_len() as i64 - 1;
            if idx < 0 || idx > count {
                return datafusion::common::exec_err!("regexp_extract_all: the pattern has {count} groups, so the group index {idx} isn't one of them");
            }
            for caps in re.captures_iter(texts.value(r)) {
                out.values().append_value(caps.get(idx as usize).map_or("", |m| m.as_str())); // (a group that took no part: '', as Spark's)
            }
            out.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}

/// `spark_replacement(r)`: a replacement as Java's `replaceAll` reads it, in `regexp_replace`'s own spelling, Postgres's:
/// `$1` is `\1`, `$0` is `\&`, and a character after a backslash stands for itself.
pub(super) fn replacement() -> ScalarUDF {
    columnar::function("spark_replacement", Signature::string(1, Volatility::Immutable), |_| DataType::Utf8, |a, _| {
        let texts = columnar::text_arg(&a[0])?;
        Ok(columnar::texts_out(texts.into_iter().map(|t| t.map(|t| of_java(&t)).transpose()).collect::<datafusion::common::Result<Vec<_>>>()?))
    })
}

fn of_java(r: &str) -> datafusion::common::Result<String> {
    let mut out = String::with_capacity(r.len());
    let mut chars = r.chars();
    while let Some(c) = chars.next() {
        match (c, if matches!(c, '$' | '\\') { chars.next() } else { None }) {
            ('$', Some('0')) => out.push_str("\\&"),
            ('$', Some(d @ '1'..='9')) => out.extend(['\\', d]),
            ('$', _) => return datafusion::common::exec_err!("regexp_replace: a $ in the replacement {r:?} names a group by its number, $1 to $9 ($0 is the whole match); write \\$ for the sign itself"),
            ('\\', None) => return datafusion::common::exec_err!("regexp_replace: the replacement {r:?} ends in a backslash with no character after it; write \\\\ for a backslash"),
            ('\\', Some('\\')) => out.push_str("\\\\"),
            ('\\', Some(c)) | (c, _) => out.push(c),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replacement_is_java_s() {
        let of = |r: &str| of_java(r).map_err(|e| e.to_string());
        assert_eq!(of("<$1>-$0").unwrap(), r"<\1>-\&");
        assert_eq!(of("$1$2x").unwrap(), r"\1\2x");
        assert_eq!(of(r"\$5 & \\ \a é").unwrap(), r"$5 & \\ a é");
        assert!(of("$x").unwrap_err().contains("by its number"));
        assert!(of("cost: $").unwrap_err().contains("by its number"));
        assert!(of("a\\").unwrap_err().contains("ends in a backslash"));
    }

    #[test]
    fn a_hash_of_an_array_chains_its_elements_from_the_hash_so_far() {
        // (hash('Spark', array(123), 2) = -1321691492, as PySpark's docstring: the INTs 123 and 2 each hashed from the last)
        let h = hash_bytes(b"Spark", SEED);
        let h = hash_int(123, h);
        assert_eq!(hash_int(2, h) as i32, -1_321_691_492);
    }

    #[test]
    fn a_hash_is_spark_s() {
        let abc = hash_bytes(b"ABC", SEED);
        assert_eq!(abc as i32, -757_602_832); // (PySpark's docstring: hash('ABC'))
        assert_eq!(hash_bytes(b"DEF", abc) as i32, 599_895_104); // (hash('ABC', 'DEF'))
        assert_eq!(big_integer_bytes(0), vec![0]);
        assert_eq!(big_integer_bytes(128), vec![0, 128]);
        assert_eq!(big_integer_bytes(-1), vec![0xff]);
        assert_eq!(big_integer_bytes(-129), vec![0xff, 0x7f]);
    }
}
