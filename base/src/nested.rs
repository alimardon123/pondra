//! Nested arrays rebuilt child by child (`rebuilt`): the one walk over a struct's, list's and map's children, which each
//! change of a nested value goes through.
//!
//! `nulls_pushed` pushes a struct's NULLs into its fields. Arrow lets a struct's child hold any value where the struct is
//! NULL, and arrow-rs's Parquet reader leaves a REQUIRED child under a NULL-able struct with arbitrary values there (a
//! NULL-able child is clean: its NULLs come from the definition levels). A read of the child as it is (DataFusion's
//! `get_field`, its struct `unnest`, a cast that makes the child NULL-able) reads those values. The engine's `struct_nulls`
//! rule calls it where a plan reads such a child, and the catalog's Iceberg scan where a file requires a field its table
//! has since made optional (`scan::ById`).

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
use datafusion::arrow::array::OffsetSizeTrait;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::Result;
use std::sync::Arc;

/// `a`, a nested array, as `to`, a type of its shape: each child as `child` makes it for its type in `to`, `a`'s own NULLs
/// and offsets as they are. Any other array comes back as it is.
pub fn rebuilt(a: &ArrayRef, to: &DataType, child: &dyn Fn(&ArrayRef, &DataType) -> Result<ArrayRef>) -> Result<ArrayRef> {
    Ok(match (a.data_type(), to) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let s = a.as_struct();
            let columns = s.columns().iter().zip(fields).map(|(c, f)| child(c, f.data_type())).collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new_with_length(fields.clone(), columns, s.nulls().cloned(), s.len())?) // (its length by itself: a struct may have no fields)
        }
        (DataType::List(_), DataType::List(f)) => {
            let l = a.as_list::<i32>();
            let (values, offsets) = reached(l.values(), l.offsets());
            Arc::new(ListArray::try_new(f.clone(), offsets, child(&values, f.data_type())?, l.nulls().cloned())?)
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let l = a.as_list::<i64>();
            let (values, offsets) = reached(l.values(), l.offsets());
            Arc::new(LargeListArray::try_new(f.clone(), offsets, child(&values, f.data_type())?, l.nulls().cloned())?)
        }
        (DataType::FixedSizeList(..), DataType::FixedSizeList(f, size)) => {
            let l = a.as_fixed_size_list();
            Arc::new(FixedSizeListArray::try_new_with_length(f.clone(), *size, child(l.values(), f.data_type())?, l.nulls().cloned(), l.len())?)
        }
        (DataType::Map(..), DataType::Map(f, sorted)) => {
            let m = a.as_map();
            let (entries, offsets) = reached(&(Arc::new(m.entries().clone()) as ArrayRef), m.offsets());
            let entries = child(&entries, f.data_type())?;
            Arc::new(MapArray::try_new(f.clone(), offsets, entries.as_struct().clone(), m.nulls().cloned(), *sorted)?)
        }
        (DataType::Dictionary(..), DataType::Dictionary(_, v)) => {
            let d = a.as_any_dictionary();
            d.with_values(child(d.values(), v)?)
        }
        _ => a.clone(),
    })
}

/// The children a list's or a map's offsets reach, and the offsets less their first: a slice hands over only its own rows.
fn reached<O: OffsetSizeTrait>(values: &ArrayRef, offsets: &OffsetBuffer<O>) -> (ArrayRef, OffsetBuffer<O>) {
    let (start, end) = (offsets[0].as_usize(), offsets[offsets.len() - 1].as_usize());
    if start == 0 && end == values.len() {
        return (values.clone(), offsets.clone());
    }
    let rebased = offsets.iter().map(|o| O::usize_as(o.as_usize() - start)).collect::<Vec<_>>();
    (values.slice(start, end - start), OffsetBuffer::new(ScalarBuffer::from(rebased)))
}

/// `a` with each struct's NULLs pushed into its fields, at every depth (a list's or a map's structs too): wherever a
/// struct is NULL, each of its fields is NULL as well. Its type is exactly `a`'s: a required field may hold NULLs where
/// its struct is NULL, so nothing above sees a new type or nullability.
pub fn nulls_pushed(a: &ArrayRef) -> Result<ArrayRef> {
    if !holds(a.data_type(), &|t| matches!(t, DataType::Struct(_))) {
        return Ok(a.clone());
    }
    let nulls = a.as_struct_opt().and_then(|s| s.nulls()).filter(|n| n.null_count() > 0);
    // (a struct field passes its NULLs, now its struct's too, to its own fields; a dictionary's keys' are a reader's own)
    rebuilt(a, a.data_type(), &|c, _| nulls_pushed(&match nulls { Some(n) => under(c, n)?, None => c.clone() }))
}

/// Whether `leaf` holds of `t`, or of a value inside it at any depth (a map's entries are none of its own).
pub fn holds(t: &DataType, leaf: &dyn Fn(&DataType) -> bool) -> bool {
    leaf(t)
        || match t {
            DataType::Struct(fields) => fields.iter().any(|f| holds(f.data_type(), leaf)),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => holds(f.data_type(), leaf),
            DataType::Map(entries, _) => matches!(entries.data_type(), DataType::Struct(kv) if kv.iter().any(|f| holds(f.data_type(), leaf))),
            DataType::Dictionary(_, v) => holds(v, leaf),
            _ => false,
        }
}

/// `t` with each type `leaf` gives another for as that one, at any depth `rebuilt` goes to: what a value's items are rebuilt as.
pub fn retyped(t: &DataType, leaf: &dyn Fn(&DataType) -> Option<DataType>) -> DataType {
    if let Some(t) = leaf(t) {
        return t;
    }
    let part = |f: &FieldRef| -> FieldRef { Arc::new(f.as_ref().clone().with_data_type(retyped(f.data_type(), leaf))) };
    match t {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(part).collect()),
        DataType::List(f) => DataType::List(part(f)),
        DataType::LargeList(f) => DataType::LargeList(part(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(part(f), *n),
        DataType::Map(f, sorted) => DataType::Map(part(f), *sorted),
        DataType::Dictionary(k, v) => DataType::Dictionary(k.clone(), Box::new(retyped(v, leaf))),
        t => t.clone(),
    }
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
        let p = nulls_pushed(&s).unwrap();
        assert_eq!(p.data_type(), s.data_type(), "its type as it was: the fields stay required");
        assert_eq!(p.as_struct().nulls(), s.as_struct().nulls(), "its own NULLs as they were");
        assert_eq!(lat(&p), vec![Some(40.7128), None, Some(51.5074), None]);
        assert_eq!(lat(&nulls_pushed(&s.slice(1, 2)).unwrap()), vec![None, Some(51.5074)], "a slice");

        let flat = Arc::new(StructArray::try_new(s.as_struct().fields().clone(), s.as_struct().columns().to_vec(), None).unwrap()) as ArrayRef;
        assert_eq!(lat(&nulls_pushed(&flat).unwrap()), vec![Some(40.7128), Some(99.0), Some(51.5074), Some(0.0)], "no NULLs: as they were");

        let x = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef;
        let cf = Fields::from(vec![Field::new("x", DataType::Float64, false)]);
        let c = Arc::new(StructArray::try_new(cf.clone(), vec![x], None).unwrap()) as ArrayRef;
        let outer = Arc::new(StructArray::try_new(Fields::from(vec![Field::new("c", DataType::Struct(cf), false)]), vec![c], Some(NullBuffer::from(vec![true, false, true, false]))).unwrap()) as ArrayRef;
        let p = nulls_pushed(&outer).unwrap();
        let c = p.as_struct().column(0);
        assert_eq!((c.is_null(0), c.is_null(1), c.is_null(2), c.is_null(3)), (false, true, false, true), "c NULL where s is");
        let x = c.as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(x, vec![Some(1.0), None, Some(3.0), None], "x NULL where s is");

        let values = StructArray::try_new(Fields::from(vec![Field::new("lat", DataType::Float64, false)]), vec![Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef], Some(NullBuffer::from(vec![true, false]))).unwrap();
        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1, 1]), Arc::new(values)).unwrap()) as ArrayRef;
        let p = nulls_pushed(&dict).unwrap();
        assert_eq!(p.data_type(), dict.data_type());
        let lat = p.as_dictionary::<Int32Type>().values().as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(lat, vec![Some(1.0), None], "a dictionary's values pushed; its keys as they were");

        let none = Arc::new(StructArray::new_empty_fields(4, None)) as ArrayRef;
        let fields = Fields::from(vec![Field::new("none", none.data_type().clone(), true)]);
        let outer = Arc::new(StructArray::try_new(fields, vec![none], Some(NullBuffer::from(vec![true, false, true, false]))).unwrap()) as ArrayRef;
        let p = nulls_pushed(&outer).unwrap();
        assert_eq!((p.len(), p.as_struct().column(0).null_count()), (4, 2), "a struct of no fields keeps its length");
    }

    #[test]
    fn a_slice_of_a_list_hands_over_only_its_own_children() {
        let s = structs();
        let item = Arc::new(Field::new("item", s.data_type().clone(), true));
        let list = Arc::new(ListArray::try_new(item, OffsetBuffer::from_lengths([3, 1]), s, None).unwrap()) as ArrayRef;
        let seen = std::cell::RefCell::new(vec![]);
        let child = |c: &ArrayRef, _: &DataType| -> Result<ArrayRef> {
            seen.borrow_mut().push(c.len());
            Ok(c.clone())
        };
        let out = rebuilt(&list.slice(1, 1), list.data_type(), &child).unwrap();
        assert_eq!(seen.borrow().as_slice(), &[1], "one row's children, not all four");
        assert_eq!(out.as_list::<i32>().value(0).len(), 1);
        assert_eq!(lat(out.as_list::<i32>().values()), vec![Some(0.0)], "row 1's one child: the fourth of the structs");
    }

    #[test]
    fn a_lists_and_a_maps_structs_are_pushed_too() {
        let s = structs();
        let item = Arc::new(Field::new("item", s.data_type().clone(), true));
        let list = Arc::new(ListArray::try_new(item.clone(), OffsetBuffer::from_lengths([3, 1]), s.clone(), None).unwrap()) as ArrayRef;
        let p = nulls_pushed(&list).unwrap();
        assert_eq!(p.data_type(), list.data_type());
        assert_eq!(lat(p.as_list::<i32>().values()), vec![Some(40.7128), None, Some(51.5074), None], "a list's NULL structs");

        let fixed = Arc::new(FixedSizeListArray::try_new(item, 2, s.clone(), None).unwrap()) as ArrayRef;
        assert_eq!(lat(nulls_pushed(&fixed).unwrap().as_fixed_size_list().values()), vec![Some(40.7128), None, Some(51.5074), None], "a fixed-size list's");

        let keys = Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef;
        let kv = Fields::from(vec![Field::new("key", DataType::Int32, false), Field::new("value", s.data_type().clone(), true)]);
        let entries = StructArray::try_new(kv.clone(), vec![keys, s], None).unwrap();
        let map = Arc::new(MapArray::try_new(Arc::new(Field::new("entries", DataType::Struct(kv), false)), OffsetBuffer::from_lengths([2, 2]), entries, None, false).unwrap()) as ArrayRef;
        let p = nulls_pushed(&map).unwrap();
        assert_eq!(p.data_type(), map.data_type());
        assert_eq!(lat(p.as_map().values()), vec![Some(40.7128), None, Some(51.5074), None], "a map's NULL struct values");
        assert!(!holds(&DataType::Map(Arc::new(Field::new("entries", DataType::Struct(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Int32, true)].into()), false)), false), &|t| matches!(t, DataType::Struct(_))), "a map of plain values comes back as it is");
    }
}
