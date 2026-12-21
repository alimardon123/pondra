//! A struct's NULLs pushed into its fields. Arrow lets a struct's child hold any value where the struct is NULL, and
//! arrow-rs's Parquet reader leaves a REQUIRED child under a NULL-able struct with arbitrary values there (a NULL-able
//! child is clean: its NULLs come from the definition levels). A read of the child as it is (DataFusion's `get_field`,
//! its struct `unnest`, a cast that makes the child NULL-able) reads those values. `pushed` clears them; the engine's
//! `struct_nulls` rule calls it where a plan reads such a child, and the catalog's Iceberg scan where a file requires a
//! field its table has since made optional (`scan::ById`).

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use std::sync::Arc;

/// `a` with each struct's NULLs pushed into its fields, at every depth (a list's or a map's structs too): wherever a
/// struct is NULL, each of its fields is NULL as well. Its type is exactly `a`'s: a required field may hold NULLs where
/// its struct is NULL, so nothing above sees a new type or nullability.
pub fn pushed(a: &ArrayRef) -> Result<ArrayRef> {
    Ok(match a.data_type() {
        DataType::Struct(_) => {
            let s = a.as_struct();
            let nulls = s.nulls().filter(|n| n.null_count() > 0);
            let columns = s.columns().iter().map(|c| {
                let c = match nulls { Some(n) => under(c, n)?, None => c.clone() };
                pushed(&c) // (a struct field passes its NULLs, now its struct's too, to its own fields)
            }).collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(s.fields().clone(), columns, s.nulls().cloned())?)
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), pushed(l.values())?, l.nulls().cloned())?)
        }
        DataType::LargeList(f) => {
            let l = a.as_list::<i64>();
            Arc::new(LargeListArray::try_new(f.clone(), l.offsets().clone(), pushed(l.values())?, l.nulls().cloned())?)
        }
        DataType::FixedSizeList(f, size) => {
            let l = a.as_fixed_size_list();
            Arc::new(FixedSizeListArray::try_new(f.clone(), *size, pushed(l.values())?, l.nulls().cloned())?)
        }
        DataType::Map(f, sorted) => {
            let m = a.as_map();
            let entries = pushed(&(Arc::new(m.entries().clone()) as ArrayRef))?;
            Arc::new(MapArray::try_new(f.clone(), m.offsets().clone(), entries.as_struct().clone(), m.nulls().cloned(), *sorted)?)
        }
        DataType::Dictionary(_, v) if matches!(v.as_ref(), DataType::Struct(_)) => {
            let d = a.as_any_dictionary();
            d.with_values(pushed(d.values())?) // (the keys' NULLs are a reader's own)
        }
        _ => a.clone(),
    })
}

/// `c` NULL wherever `n` (its struct's NULLs) is; as it is when it already is, or has no NULLs of its own to hold them.
fn under(c: &ArrayRef, n: &NullBuffer) -> Result<ArrayRef> {
    if matches!(c.data_type(), DataType::Null | DataType::RunEndEncoded(..) | DataType::Union(..)) || c.nulls().is_some_and(|m| m.contains(n)) {
        return Ok(c.clone());
    }
    Ok(datafusion::arrow::compute::nullif(c.as_ref(), &BooleanArray::new(!n.inner(), None))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{DictionaryArray, Float64Array, Int32Array};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Field, Fields, Float64Type, Int32Type};

    /// A NULL-able struct of REQUIRED lat and lon, NULL in rows 2 and 4, their values there any (valid Arrow).
    fn structs() -> ArrayRef {
        let fields = Fields::from(vec![Field::new("lat", DataType::Float64, false), Field::new("lon", DataType::Float64, false)]);
        let children = vec![Arc::new(Float64Array::from(vec![40.7128, 99.0, 51.5074, 0.0])) as ArrayRef, Arc::new(Float64Array::from(vec![-74.006, 99.0, -0.1278, 0.0]))];
        Arc::new(StructArray::try_new(fields, children, Some(NullBuffer::from(vec![true, false, true, false]))).unwrap())
    }

    fn lat(a: &ArrayRef) -> Vec<Option<f64>> {
        a.as_struct().column(0).as_primitive::<Float64Type>().iter().collect()
    }

    #[test]
    fn a_structs_nulls_are_pushed_into_its_fields() {
        let s = structs();
        let p = pushed(&s).unwrap();
        assert_eq!(p.data_type(), s.data_type(), "its type as it was: the fields stay required");
        assert_eq!(p.as_struct().nulls(), s.as_struct().nulls(), "its own NULLs as they were");
        assert_eq!(lat(&p), vec![Some(40.7128), None, Some(51.5074), None]);
        assert_eq!(lat(&pushed(&s.slice(1, 2)).unwrap()), vec![None, Some(51.5074)], "a slice");

        let flat = Arc::new(StructArray::try_new(s.as_struct().fields().clone(), s.as_struct().columns().to_vec(), None).unwrap()) as ArrayRef;
        assert_eq!(lat(&pushed(&flat).unwrap()), vec![Some(40.7128), Some(99.0), Some(51.5074), Some(0.0)], "no NULLs: as they were");

        let x = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef;
        let cf = Fields::from(vec![Field::new("x", DataType::Float64, false)]);
        let c = Arc::new(StructArray::try_new(cf.clone(), vec![x], None).unwrap()) as ArrayRef;
        let outer = Arc::new(StructArray::try_new(Fields::from(vec![Field::new("c", DataType::Struct(cf), false)]), vec![c], Some(NullBuffer::from(vec![true, false, true, false]))).unwrap()) as ArrayRef;
        let p = pushed(&outer).unwrap();
        let c = p.as_struct().column(0);
        assert_eq!((c.is_null(0), c.is_null(1), c.is_null(2), c.is_null(3)), (false, true, false, true), "c NULL where s is");
        let x = c.as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(x, vec![Some(1.0), None, Some(3.0), None], "x NULL where s is");

        let values = StructArray::try_new(Fields::from(vec![Field::new("lat", DataType::Float64, false)]), vec![Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef], Some(NullBuffer::from(vec![true, false]))).unwrap();
        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1, 1]), Arc::new(values)).unwrap()) as ArrayRef;
        let p = pushed(&dict).unwrap();
        assert_eq!(p.data_type(), dict.data_type());
        let lat = p.as_dictionary::<Int32Type>().values().as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(lat, vec![Some(1.0), None], "a dictionary's values pushed; its keys as they were");
    }

    #[test]
    fn a_lists_and_a_maps_structs_are_pushed_too() {
        let s = structs();
        let item = Arc::new(Field::new("item", s.data_type().clone(), true));
        let list = Arc::new(ListArray::try_new(item.clone(), OffsetBuffer::from_lengths([3, 1]), s.clone(), None).unwrap()) as ArrayRef;
        let p = pushed(&list).unwrap();
        assert_eq!(p.data_type(), list.data_type());
        assert_eq!(lat(p.as_list::<i32>().values()), vec![Some(40.7128), None, Some(51.5074), None], "a list's NULL structs");

        let fixed = Arc::new(FixedSizeListArray::try_new(item, 2, s.clone(), None).unwrap()) as ArrayRef;
        assert_eq!(lat(pushed(&fixed).unwrap().as_fixed_size_list().values()), vec![Some(40.7128), None, Some(51.5074), None], "a fixed-size list's");

        let keys = Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef;
        let kv = Fields::from(vec![Field::new("key", DataType::Int32, false), Field::new("value", s.data_type().clone(), true)]);
        let entries = StructArray::try_new(kv.clone(), vec![keys, s], None).unwrap();
        let map = Arc::new(MapArray::try_new(Arc::new(Field::new("entries", DataType::Struct(kv), false)), OffsetBuffer::from_lengths([2, 2]), entries, None, false).unwrap()) as ArrayRef;
        let p = pushed(&map).unwrap();
        assert_eq!(p.data_type(), map.data_type());
        assert_eq!(lat(p.as_map().values()), vec![Some(40.7128), None, Some(51.5074), None], "a map's NULL struct values");
    }
}
