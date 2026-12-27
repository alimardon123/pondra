//! A logged batch's numbers, packed. The log keeps a write's rows as one ZSTD-compressed Arrow stream, and a DECIMAL(15,2) is 16
//! bytes a value there where 1 to 4 hold it: a bulk load spent 32% of its CPU packing those streams and 13% unpacking them.
//! So each column that `narrow` holds in fewer bytes is kept as its distances from the batch's least (`narrow`, which
//! the batches in memory use too), and the type and the base it had go in its field's metadata (`HELD`), so `unpack`
//! puts the batch back as it was. Measured on 500,000 line items' numbers: 119 ms and 8.7 MB as they were, 17 ms and 7.9 MB
//! packed. A node that doesn't know the format (`format::PACKED`) would read the distances as the numbers, so a log is
//! packed only once every node knows it.
use crate::narrow::{self, Base};
use anyhow::{Context, Result};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// The field metadata key a packed column's mark is kept under.
const HELD: &str = "pondra.held";

/// A packed column's mark: its own type (`DataType::to_string`, read back as the same type) and the base its distances are from.
#[derive(Serialize, Deserialize)]
struct Held {
    of: String,
    from: From,
}

/// The base of a packed column. A whole number's least is decimal text (an i128 doesn't fit a JSON number); a double's `least` and
/// `by` are their bits, so they come back the very doubles.
#[derive(Serialize, Deserialize)]
enum From {
    Least(String),
    Counts(u64, u64),
}

/// `b` with each column that holds in fewer bytes as its distances, marked with its own type and base; `b` itself when none does.
pub fn pack(b: RecordBatch) -> Result<RecordBatch> {
    let (mut arrays, mut fields, mut any) = (vec![], vec![], false);
    for (field, a) in b.schema().fields().iter().zip(b.columns()) {
        match pack_column(field, a)? {
            Some((array, packed)) => {
                any = true;
                arrays.push(array);
                fields.push(packed);
            }
            None => {
                arrays.push(a.clone());
                fields.push(field.as_ref().clone());
            }
        }
    }
    if !any {
        return Ok(b);
    }
    rebuilt(&b, fields, arrays)
}

/// `b` as `pack` took it: each marked column wide again, its type and its metadata but the mark put back. `b` itself when no
/// column is marked. A mark that can't be read is an error.
pub fn unpack(b: RecordBatch) -> Result<RecordBatch> {
    if !b.schema().fields().iter().any(|f| f.metadata().contains_key(HELD)) {
        return Ok(b);
    }
    let (mut arrays, mut fields) = (vec![], vec![]);
    for (field, a) in b.schema().fields().iter().zip(b.columns()) {
        match field.metadata().get(HELD) {
            Some(mark) => {
                let (array, wide) = unpack_column(field, a, mark)?;
                arrays.push(array);
                fields.push(wide);
            }
            None => {
                arrays.push(a.clone());
                fields.push(field.as_ref().clone());
            }
        }
    }
    rebuilt(&b, fields, arrays)
}

/// A column as its distances and its field marked, or None when it holds in no fewer bytes, or its type doesn't read back as
/// it was (then the mark would be a lie).
fn pack_column(field: &Field, a: &ArrayRef) -> Result<Option<(ArrayRef, Field)>> {
    let of = a.data_type().to_string();
    if of.parse::<DataType>().ok().as_ref() != Some(a.data_type()) {
        return Ok(None);
    }
    let (mut held, mut from) = narrow::narrow(vec![a.clone()], crate::scan::bounds(std::slice::from_ref(a)).as_ref());
    let (Some(array), Some(base)) = (held.pop(), from.pop()) else { return Ok(None) };
    let from = match base {
        Base::Itself => return Ok(None),
        Base::Least(least) => From::Least(least.to_string()),
        Base::Counts { least, by } => From::Counts(least.to_bits(), by.to_bits()),
    };
    let mut meta = field.metadata().clone();
    meta.insert(HELD.into(), serde_json::to_string(&Held { of, from })?);
    let packed = Field::new(field.name(), array.data_type().clone(), field.is_nullable()).with_metadata(meta);
    Ok(Some((array, packed)))
}

/// A marked column as it was: its values wide again, its field with its type and without the mark.
fn unpack_column(field: &Field, a: &ArrayRef, mark: &str) -> Result<(ArrayRef, Field)> {
    let held: Held = crate::from_json::read(mark).with_context(|| format!("column {}: its {HELD} mark isn't read", field.name()))?;
    let of = held.of.parse::<DataType>().with_context(|| format!("column {}: its {HELD} mark's type isn't read", field.name()))?;
    let from = match held.from {
        From::Least(least) => Base::Least(least.parse::<i128>().with_context(|| format!("column {}: its {HELD} mark's least isn't read", field.name()))?),
        From::Counts(least, by) => Base::Counts { least: f64::from_bits(least), by: f64::from_bits(by) },
    };
    let array = narrow::wide(a, &of, from).with_context(|| format!("column {}: its {HELD} mark doesn't fit its values", field.name()))?;
    let mut meta = field.metadata().clone();
    meta.remove(HELD);
    Ok((array, Field::new(field.name(), of, field.is_nullable()).with_metadata(meta)))
}

/// `b`'s schema metadata (the log keeps the first row id there) with these fields and columns.
fn rebuilt(b: &RecordBatch, fields: Vec<Field>, arrays: Vec<ArrayRef>) -> Result<RecordBatch> {
    let schema = Schema::new_with_metadata(fields, b.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray, TimestampMicrosecondArray, UInt64Array};
    use datafusion::arrow::datatypes::{Float64Type, Int64Type};
    use std::collections::HashMap;

    /// A batch of these columns, all nullable, with the schema's and a field's metadata as the log keeps them.
    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = columns.iter().map(|(name, a)| Field::new(*name, a.data_type().clone(), true).with_metadata([("unit".to_string(), name.len().to_string())].into_iter().collect())).collect();
        let meta: HashMap<String, String> = [("first".to_string(), "7".to_string())].into_iter().collect();
        RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, meta)), columns.into_iter().map(|(_, a)| a).collect()).unwrap()
    }

    /// Equal as batches: schemas with their metadata, and each column's values, a double's by its bits (NaN is no double equal
    /// to itself, and -0.0 is not 0.0 to a bit).
    fn same(a: &RecordBatch, b: &RecordBatch) -> bool {
        a.schema() == b.schema()
            && a.num_rows() == b.num_rows()
            && a.columns().iter().zip(b.columns()).all(|(x, y)| match x.as_primitive_opt::<Float64Type>() {
                Some(x) => x.iter().map(|v| v.map(f64::to_bits)).eq(y.as_primitive::<Float64Type>().iter().map(|v| v.map(f64::to_bits))),
                None => x == y,
            })
    }

    /// Each type comes back as it was, from the batch, with NULLs, all NULL, one row and a slice of a longer one; and the keys,
    /// the prices, the dates and the times did get narrower types (or a silent "not packed" would pass).
    #[test]
    fn every_type_comes_back_as_it_was() {
        let decimal = |v: Vec<Option<i128>>, scale: i8| Arc::new(Decimal128Array::from(v).with_precision_and_scale(15, scale).unwrap()) as ArrayRef;
        let n = 10_000i64;
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>((0..n).map(|i| (i % 4 != 0).then(|| vec![Some(i), None])));
        let b = batch(vec![
            ("key", Arc::new(Int64Array::from_iter_values(1..=n))),
            ("small", Arc::new(Int16Array::from_iter_values((0..n).map(|i| (i % 300) as i16 - 150)))),
            ("i32", Arc::new(Int32Array::from_iter_values((0..n).map(|i| 2_000_000_000 - (i as i32 * 5))))),
            ("u64", Arc::new(UInt64Array::from_iter_values((0..n as u64).map(|i| 1_000_000_000_000 + i)))),
            ("day", Arc::new(Date32Array::from_iter_values((0..n).map(|i| 8_000 + (i as i32 % 3_000))))),
            ("at", Arc::new(TimestampMicrosecondArray::from_iter_values((0..n).map(|i| 1_700_000_000_000_000 + i * 1_000)))),
            ("at_utc", Arc::new(TimestampMicrosecondArray::from_iter_values((0..n).map(|i| 1_700_000_000_000_000 + i * 1_000)).with_timezone("UTC"))),
            ("price", decimal((0..n).map(|i| (i % 7 != 3).then_some(90_000 + i as i128 * 37)).collect(), 2)),
            ("rate", decimal((0..n).map(|i| Some(i as i128 * 3)).collect(), 4)),
            ("cents", Arc::new(Float64Array::from_iter((0..n).map(|i| (i % 5 != 2).then_some((i * 13 % 100_000) as f64 / 100.0))))),
            ("thirds", Arc::new(Float64Array::from_iter_values((0..n).map(|i| i as f64 / 3.0)))),
            ("odd", Arc::new(Float64Array::from_iter((0..n).map(|i| match i % 4 {
                0 => Some(-0.0),
                1 => Some(f64::NAN),
                2 => Some(0.25),
                _ => None,
            })))),
            ("text", Arc::new(StringArray::from_iter((0..n).map(|i| (i % 6 != 0).then(|| format!("row {i}")))))),
            ("flag", Arc::new(BooleanArray::from_iter((0..n).map(|i| (i % 3 != 0).then_some(i % 2 == 0))))),
            ("list", Arc::new(list)),
        ]);
        let nulls = batch(vec![("key", Arc::new(Int64Array::from(vec![None::<i64>; 3]))), ("price", decimal(vec![None; 3], 2))]);
        for b in [b.clone(), b.slice(0, 1), b.slice(4_000, 2_500), nulls] {
            let packed = pack(b.clone()).unwrap();
            assert!(same(&unpack(packed).unwrap(), &b), "{:?}", b.schema());
        }
        let packed = pack(b.clone()).unwrap();
        let type_of = |name: &str| packed.schema().field_with_name(name).unwrap().data_type().clone();
        assert_eq!(type_of("key"), DataType::UInt16, "BIGINT keys 1..10000 are two bytes a row");
        for name in ["price", "rate", "cents", "at", "at_utc", "day", "i32"] {
            assert_ne!(type_of(name), b.schema().field_with_name(name).unwrap().data_type().clone(), "{name} packed");
        }
        assert_eq!(type_of("thirds"), DataType::Float64, "thirds are no decimals: as they were");
    }

    /// A batch with nothing to pack comes back as it is, the same batch: a text, a flag and a list.
    #[test]
    fn a_batch_with_nothing_to_pack_is_itself() {
        let b = batch(vec![("text", Arc::new(StringArray::from(vec!["a", "b"]))), ("flag", Arc::new(BooleanArray::from(vec![true, false])))]);
        assert!(Arc::ptr_eq(&pack(b.clone()).unwrap().schema(), &b.schema()));
        assert!(Arc::ptr_eq(&unpack(b.clone()).unwrap().schema(), &b.schema()));
    }

    /// A mark that doesn't read, or names a type that isn't one, is an error that says so, not a panic.
    #[test]
    fn a_wrong_mark_is_an_error() {
        let b = pack(batch(vec![("key", Arc::new(Int64Array::from_iter_values(1..=300)))])).unwrap();
        let remark = |text: &str| {
            let fields: Vec<Field> = b.schema().fields().iter().map(|f| f.as_ref().clone().with_metadata([(HELD.to_string(), text.to_string())].into_iter().collect())).collect();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec()).unwrap()
        };
        assert!(unpack(remark("not a mark")).is_err());
        assert!(unpack(remark(r#"{"of":"Int99","from":{"Least":"1"}}"#)).is_err());
        assert!(unpack(remark(r#"{"of":"Int64","from":{"Least":"one"}}"#)).is_err());
        assert!(same(&unpack(b.clone()).unwrap(), &batch(vec![("key", Arc::new(Int64Array::from_iter_values(1..=300)))])));
    }
}
