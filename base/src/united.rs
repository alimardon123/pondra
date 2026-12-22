//! The one type that values of several types take where they become one column or one list, or meet in a list's search
//! (`united`): DataFusion's, with a DOUBLE or a REAL where it meets a DECIMAL, as in Postgres and DuckDB. DataFusion took a
//! DECIMAL(30, 15) there, which rounds a small float to 15 places and refuses NaN and a large one.
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use std::sync::Arc;

/// The type `types` unite as, None where they don't.
pub fn united(types: &[DataType]) -> Option<DataType> {
    type_union_resolution(types).map(|t| floated(&t, &types.iter().collect::<Vec<_>>()))
}

/// A list's and a value's types where the value is one of its items, or is looked for among them: a list of the type the
/// two unite as, and that type. None for no list, or two that don't unite.
pub fn listed(list: &DataType, item: &DataType) -> Option<[DataType; 2]> {
    let one = united(&[items(list)?.data_type().clone(), item.clone()])?;
    Some([DataType::new_list(one.clone(), true), one])
}

/// A list type's items' field.
pub fn items(t: &DataType) -> Option<&FieldRef> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f),
        _ => None,
    }
}

/// `united`, the type `types` unite as, with each DECIMAL where a float is among `types` (or at the same place inside their
/// lists, structs or maps) the widest of those floats.
pub fn floated(united: &DataType, types: &[&DataType]) -> DataType {
    let part = |f: &FieldRef, types: Vec<&DataType>| -> FieldRef { Arc::new(f.as_ref().clone().with_data_type(floated(f.data_type(), &types))) };
    let list = |f: &FieldRef| part(f, types.iter().filter_map(|t| items(t)).map(|f| f.data_type()).collect());
    match united {
        t if t.is_decimal() => types.iter().filter(|t| t.is_floating()).max_by_key(|t| t.primitive_width()).map_or_else(|| t.clone(), |f| (*f).clone()),
        DataType::List(f) => DataType::List(list(f)),
        DataType::LargeList(f) => DataType::LargeList(list(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(list(f), *n),
        DataType::Struct(fields) => {
            let structs: Vec<&Fields> = types.iter().filter_map(|t| match t { DataType::Struct(fs) => Some(fs), _ => None }).collect();
            DataType::Struct(fields.iter().enumerate().map(|(i, f)| part(f, structs.iter().filter_map(|fs| placed(fs, f, i)).collect())).collect::<Fields>())
        }
        DataType::Map(entries, sorted) => DataType::Map(part(entries, types.iter().filter_map(|t| match t { DataType::Map(e, _) => Some(e.data_type()), _ => None }).collect()), *sorted),
        t => t.clone(),
    }
}

/// The type of the field of `fields` that goes with `f`, the one at `i`: the one of its name, or at its place.
fn placed<'a>(fields: &'a Fields, f: &Field, i: usize) -> Option<&'a DataType> {
    fields.iter().find(|g| g.name() == f.name()).or_else(|| fields.get(i)).map(|g| g.data_type())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_float_wins_over_a_decimal_at_any_depth() {
        let decimal = DataType::Decimal128(2, 1);
        let one = |a: DataType, b: DataType| united(&[a, b]).unwrap();
        let list = |t: &DataType| DataType::new_list(t.clone(), true);
        let row = |t: &DataType| DataType::Struct(Fields::from(vec![Field::new("a", t.clone(), true), Field::new("b", DataType::Utf8, true)]));
        assert_eq!(one(DataType::Float64, decimal.clone()), DataType::Float64);
        assert_eq!(one(decimal.clone(), DataType::Float32), DataType::Float32);
        assert_eq!(one(list(&DataType::Float64), list(&decimal)), list(&DataType::Float64));
        assert_eq!(one(row(&DataType::Float64), row(&decimal)), row(&DataType::Float64));
        assert_eq!(one(list(&row(&decimal)), list(&row(&DataType::Float64))), list(&row(&DataType::Float64)));
        assert_eq!(one(decimal.clone(), DataType::Decimal128(3, 2)), DataType::Decimal128(3, 2));
        assert_eq!(listed(&list(&DataType::Float64), &decimal), Some([list(&DataType::Float64), DataType::Float64]));
        assert_eq!(listed(&list(&decimal), &DataType::Float64), Some([list(&DataType::Float64), DataType::Float64]));
        assert_eq!(listed(&DataType::Int64, &decimal), None, "no list");
    }
}
