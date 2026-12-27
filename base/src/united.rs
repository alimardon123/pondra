//! The one type that values of several types take where they become one column or one list, or meet in a list's search
//! (`united`): DataFusion's, with a DOUBLE or a REAL where it meets a DECIMAL, and a TIMESTAMP where it meets a DATE, as in
//! Postgres and DuckDB (`won`). DataFusion took a DECIMAL(30, 15) for the first, which rounds a small float to 15 places and
//! refuses NaN and a large one, and a TIMESTAMP in nanoseconds with no zone for the second (`moment`). `beside`: what each
//! of them is cast to where they are compared.
use datafusion::arrow::datatypes::{DataType, FieldRef, Fields};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use std::sync::Arc;

/// The type `types` unite as, None where they don't. (Values of one type and untyped NULLs are of that type: DataFusion finds
/// none for a bytea and a NULL.)
pub fn united(types: &[DataType]) -> Option<DataType> {
    let mut known = types.iter().filter(|t| !t.is_null());
    match known.next() {
        Some(one) if known.all(|t| t == one) => Some(one.clone()),
        _ => type_union_resolution(types).map(|t| widest(&t, &types.iter().collect::<Vec<_>>())),
    }
}

/// The type `types` unite as where it isn't DataFusion's own, a text beside a TIMESTAMP too: DataFusion unites them where a CASE's or a
/// UNION's values are coerced, in nanoseconds, though `type_union_resolution` has no type for them.
pub fn won(types: &[DataType]) -> Option<DataType> {
    let Some(theirs) = type_union_resolution(types) else {
        let read = |t: &DataType| said(t) || t.is_null() || matches!(t, DataType::Timestamp(..));
        return moment(types.iter()).filter(|_| types.iter().all(read));
    };
    Some(widest(&theirs, &types.iter().collect::<Vec<_>>())).filter(|ours| *ours != theirs)
}

/// `won` for the values of a UNION's column or a CASE, where a number that meets a text inside lists, STRUCTs or MAPs is its text.
pub fn column(types: &[DataType]) -> Option<DataType> {
    match won(types) {
        Some(one) => Some(texts(one, types)),
        None if types.iter().any(DataType::is_nested) => {
            let theirs = type_union_resolution(types)?;
            Some(texts(theirs.clone(), types)).filter(|ours| *ours != theirs)
        }
        None => None,
    }
}

/// The type `types`, a column's values', unite as where they aren't one already: the planner says the first one's of it. None
/// where a text is among others, which type coercion reads as it does: a number beside one is its text, and so it is inside a
/// list, a STRUCT or a MAP.
pub fn mixed(types: &[DataType]) -> Option<DataType> {
    let known = || types.iter().filter(|t| !t.is_null());
    let text = |t: &DataType| t.is_string();
    let first = types.first()?;
    if types.iter().all(|t| t == first) || known().any(text) && !known().all(text) {
        return None;
    }
    united(types).map(|t| texts(t, types))
}

/// `united`, the type `types` unite as, with the text's type for each number inside it that meets a text there: DataFusion takes the
/// number, and refuses a text that is none.
fn texts(united: DataType, types: &[DataType]) -> DataType {
    if !united.is_nested() {
        return united;
    }
    let text = |t: &DataType, types: &[&DataType]| types.iter().find(|of| t.is_numeric() && of.is_string()).map(|of| (*of).clone());
    each(&united, &types.iter().collect::<Vec<_>>(), &text)
}

/// What a value of each type is cast to where it is compared with values of the others among `types`, or added to one: a
/// DECIMAL beside a float to a DOUBLE, a DATE or a text beside a TIMESTAMP to that (`moment`), and a list, a struct or a map to the
/// type they are one in (`won`). None: as it is.
pub fn beside(types: &[DataType]) -> impl Fn(&DataType) -> Option<DataType> {
    let one = if types.iter().any(DataType::is_nested) { won(types) } else { None };
    let float = types.iter().any(DataType::is_floating);
    let moment = moment(types.iter());
    move |t| match t {
        t if one.is_some() => one.clone().filter(|one| one != t && !t.is_null()),
        t if t.is_decimal() && float => Some(DataType::Float64),
        t if said(t) => moment.clone(),
        _ => None,
    }
}

/// Whether a value of type `t` wins over another's type where the two meet, or holds one that does: a float over a DECIMAL,
/// a TIMESTAMP over a DATE.
pub fn wins(t: &DataType) -> bool {
    let wins = |t: &DataType| t.is_floating() || matches!(t, DataType::Timestamp(..));
    wins(t) || t.is_nested() && crate::nested::holds(t, &wins)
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

/// `united`, the type DataFusion unites `types` as, with each DECIMAL where a float is among `types` (or at the same place inside
/// their lists, structs or maps) the widest of those floats, and each TIMESTAMP where a DATE is among them their `moment`.
pub fn widest(united: &DataType, types: &[&DataType]) -> DataType {
    each(united, types, &|t, types| match t {
        t if t.is_decimal() => types.iter().filter(|t| t.is_floating()).max_by_key(|t| t.primitive_width()).map(|f| (*f).clone()),
        DataType::Timestamp(..) => moment(types.iter().copied()),
        _ => None,
    })
}

/// `united`, the type `types` unite as, with what `other` gives for each type in it that holds no more of them, and for the types
/// that `types` have at the same place.
fn each(united: &DataType, types: &[&DataType], other: &dyn Fn(&DataType, &[&DataType]) -> Option<DataType>) -> DataType {
    let part = |f: &FieldRef, types: Vec<&DataType>| -> FieldRef { Arc::new(f.as_ref().clone().with_data_type(each(f.data_type(), &types, other))) };
    let list = |f: &FieldRef| part(f, types.iter().filter_map(|t| items(t)).map(|f| f.data_type()).collect());
    match united {
        DataType::List(f) => DataType::List(list(f)),
        DataType::LargeList(f) => DataType::LargeList(list(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(list(f), *n),
        DataType::Struct(fields) => {
            let structs: Vec<&Fields> = types.iter().filter_map(|t| match t { DataType::Struct(fs) => Some(fs), _ => None }).collect();
            DataType::Struct(fields.iter().enumerate().map(|(i, f)| part(f, structs.iter().filter_map(|fs| placed(fs, fields, i)).collect())).collect::<Fields>())
        }
        DataType::Map(entries, sorted) => DataType::Map(part(entries, types.iter().filter_map(|t| match t { DataType::Map(e, _) => Some(e.data_type()), _ => None }).collect()), *sorted),
        t => other(t, types).unwrap_or_else(|| t.clone()),
    }
}

/// The type a DATE or a text is read as beside the TIMESTAMPs of `types`: of the finest unit among them, in the zone of the one
/// that has one. DataFusion took nanoseconds, which end at 1677 and 2262, so `valid_to > day` and `valid_to = '9999-12-31'`, an
/// open version's end, were refused. None where there is neither among them, or no TIMESTAMP.
fn moment<'a>(types: impl Iterator<Item = &'a DataType> + Clone) -> Option<DataType> {
    types.clone().find(|t| said(t))?;
    let stamps = types.filter_map(|t| match t { DataType::Timestamp(u, z) => Some((*u, z)), _ => None });
    Some(DataType::Timestamp(stamps.clone().map(|(u, _)| u).max()?, stamps.into_iter().find_map(|(_, z)| z.clone())))
}

/// Is `t` a type whose values are read as a moment beside one: a DATE, or a text that says it?
fn said(t: &DataType) -> bool { matches!(t, DataType::Date32 | DataType::Date64) || t.is_string() }

/// The type of the field of `fields` that goes with the one at `i` of `united`, as type coercion pairs them: a ROW's by its place in a
/// STRUCT of other names, else the one of its name, in other letters' case where neither has it as written.
fn placed<'a>(fields: &'a Fields, united: &Fields, i: usize) -> Option<&'a DataType> {
    let row = |fields: &Fields| fields.iter().enumerate().all(|(i, f)| *f.name() == format!("c{i}"));
    let of = |name: &str| fields.iter().find(|g| g.name() == name);
    let name = united[i].name();
    let found = match row(fields) && !row(united) {
        true => fields.get(i),
        false => of(name).or_else(|| fields.iter().find(|g| g.name().eq_ignore_ascii_case(name) && !united.iter().any(|f| f.name() == g.name()))),
    };
    found.map(|g| g.data_type())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, TimeUnit};

    #[test]
    fn a_date_or_a_text_beside_a_timestamp_takes_its_unit_and_its_zone() {
        use DataType::Date32;
        let at = |u, zone: Option<&str>| DataType::Timestamp(u, zone.map(Into::into));
        let micros = at(TimeUnit::Microsecond, None);
        let one = |types: &[DataType]| united(types).unwrap();
        assert_eq!(one(&[micros.clone(), Date32]), micros);
        assert_eq!(one(&[Date32, at(TimeUnit::Second, None), at(TimeUnit::Millisecond, None)]), at(TimeUnit::Millisecond, None));
        assert_eq!(one(&[at(TimeUnit::Microsecond, Some("UTC")), Date32]), at(TimeUnit::Microsecond, Some("UTC")));
        assert_eq!(one(&[at(TimeUnit::Nanosecond, None), Date32]), at(TimeUnit::Nanosecond, None));
        assert_eq!(one(&[Date32, Date32]), Date32);
        let list = |t: &DataType| DataType::new_list(t.clone(), true);
        assert_eq!(one(&[list(&Date32), list(&micros)]), list(&micros));
        let cast = beside(&[Date32, micros.clone(), DataType::Int64]);
        assert_eq!([cast(&Date32), cast(&micros), cast(&DataType::Int64)], [Some(micros.clone()), None, None]);
        assert_eq!(beside(&[Date32, DataType::Int64])(&Date32), None);
        for text in [DataType::Utf8, DataType::Utf8View] {
            assert_eq!([won(&[micros.clone(), text.clone(), DataType::Null]), beside(&[micros.clone(), text.clone()])(&text)], [Some(micros.clone()), Some(micros.clone())]);
            assert_eq!([won(&[text.clone(), DataType::Utf8]), won(&[micros.clone(), text.clone(), DataType::Int64])], [None, None]);
            assert_eq!([beside(&[Date32, text.clone()])(&text), beside(&[text.clone(), DataType::Int64])(&text)], [None, None]);
        }
        assert_eq!(beside(&[DataType::Float32, DataType::Decimal128(5, 2)])(&DataType::Decimal128(5, 2)), Some(DataType::Float64));
        assert_eq!(beside(&[list(&Date32), list(&micros), DataType::Null])(&list(&Date32)), Some(list(&micros)));
    }

    #[test]
    fn a_column_of_several_types_takes_the_one_they_fit() {
        use DataType::{Boolean, Decimal128, Float64, Int32, Int64, Null, Utf8};
        for (types, want) in [
            (&[Int32, Int64][..], Some(Int64)),
            (&[Int64, Decimal128(2, 1)], Some(Decimal128(21, 1))),
            (&[Int32, Decimal128(2, 1), Float64], Some(Float64)),
            (&[Null, Int32], Some(Int32)),
            (&[Int64, Int64], None),
            (&[Null, Null], None),
            (&[Utf8, Int64], None),
            (&[Boolean, Int64], None),
        ] {
            assert_eq!(mixed(types), want, "{types:?}");
        }
        // (a number beside a text is its text inside a value too: of the text's own type)
        let row = |a: &DataType, b: &DataType| DataType::Struct(Fields::from(vec![Field::new("a", a.clone(), true), Field::new("b", b.clone(), true)]));
        let list = |t: &DataType| DataType::new_list(t.clone(), true);
        assert_eq!(mixed(&[row(&Int32, &Int32), row(&DataType::Utf8View, &Int64)]), Some(row(&DataType::Utf8View, &Int64)));
        // (a field that one of them lacks has the other's type, whatever stands at its place)
        let one = |name: &str, t: &DataType| DataType::Struct(Fields::from(vec![Field::new("a", Int32, true), Field::new(name, t.clone(), true)]));
        let all = Fields::from(vec![Field::new("a", Int32, true), Field::new("b", Int32, true), Field::new("c", Utf8, true)]);
        assert_eq!(mixed(&[one("b", &Int32), one("c", &Utf8)]), Some(DataType::Struct(all)));
        assert_eq!(mixed(&[list(&row(&Utf8, &Int64)), Null, list(&row(&Float64, &Int32))]), Some(list(&row(&Utf8, &Int64))));
        // (where another field's float wins too; in a list literal or compared, the number stays one)
        let floats = [row(&Int64, &Decimal128(2, 1)), row(&Utf8, &Float64)];
        assert_eq!([column(&floats), mixed(&floats), won(&floats)], [Some(row(&Utf8, &Float64)), Some(row(&Utf8, &Float64)), Some(row(&Int64, &Float64))]);
        assert_eq!([column(&[list(&Int64), list(&Utf8)]), column(&[Int64, Utf8]), won(&[list(&Int64), list(&Utf8)])], [Some(list(&Utf8)), None, None]);
        // (a name in other letters' case is the same field's, and a ROW's fields go by place whatever a STRUCT calls its own)
        let of = |fields: &[(&str, &DataType)]| DataType::Struct(fields.iter().map(|(n, t)| Field::new(*n, (*t).clone(), true)).collect::<Vec<_>>().into());
        assert_eq!(mixed(&[of(&[("b", &Int64), ("a", &Int64)]), of(&[("A", &Utf8)])]), Some(of(&[("b", &Int64), ("a", &Utf8)])));
        assert_eq!(mixed(&[of(&[("c0", &Utf8), ("c1", &Int64)]), of(&[("c1", &Int64), ("x", &Int64)])]), Some(of(&[("c1", &Utf8), ("x", &Int64)])));
    }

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
