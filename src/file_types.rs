//! The type a column is read as where the files of one table give it several: whole numbers in January's file, decimals in
//! February's, a TIMESTAMP with and without a part of a second. Arrow's `Schema::try_merge` refuses any two types that differ.
//!
//! A CSV's and a JSON file's types are guesses, so theirs is what one file with the rows of them all would have been given
//! (`guessed`): a DOUBLE for the first, a text for what nothing else holds, which any value there is read as. A Parquet and an Arrow
//! file say their types, so only what keeps each value is made one (`stored`): numbers (a DOUBLE where any file has one), moments
//! with a zone or without, times of day, texts, and lists and structs of such. A column that is a number here and a text there is refused, by the names of both files.
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use pondra_base::united::{items, united};
use std::sync::Arc;

/// What each of two types is read as, None where that is for the caller to say no to.
type One = dyn Fn(&DataType, &DataType) -> Option<DataType>;

/// The columns of text files, each as its own rows were guessed.
pub(crate) fn guessed(each: Vec<Schema>) -> Schema {
    let mut fields: Vec<FieldRef> = vec![];
    for f in each.iter().flat_map(|s| s.fields()) {
        _ = add(&mut fields, f, &|a, b| Some(guess(a, b)));
    }
    Schema::new_with_metadata(fields, each.into_iter().next().map(|s| s.metadata).unwrap_or_default())
}

/// The columns of a table's files.
pub struct Columns {
    pub schema: SchemaRef,
    /// Those whose type isn't every file's own: what a file's statistics say of them is of another type.
    pub differ: Vec<String>,
    /// Why they can't be read as `schema`: two files' types that none holds both of. No matter where the columns' types are declared.
    pub apart: Option<anyhow::Error>,
}

impl From<SchemaRef> for Columns {
    fn from(schema: SchemaRef) -> Self { Columns { schema, differ: vec![], apart: None } }
}

/// The columns of files that say their types, each file beside its name.
pub(crate) fn stored(each: &[(String, Schema)]) -> Columns {
    let (mut fields, mut differ, mut apart): (Vec<FieldRef>, Vec<String>, _) = (vec![], vec![], None);
    let of = |name: &str, t: &DataType| each.iter().find(|(_, s)| s.field_with_name(name).is_ok_and(|f| f.data_type() == t)).map_or("", |(file, _)| file);
    for (file, schema) in each {
        for f in schema.fields() {
            let was = fields.iter().find(|g| g.name() == f.name()).map(|g| g.data_type().clone());
            if let (None, Some(was), None) = (add(&mut fields, f, &kept), &was, &apart) {
                let [t, theirs] = [was, f.data_type()].map(|t| crate::set::type_name(t));
                let at = Some(of(f.name(), was)).filter(|a| !a.is_empty()).map_or_else(|| "the files before it".into(), String::from);
                apart = Some(crate::codes::coded("42804", format!("{} is {t} in {at} and {theirs} in {file}: no type holds both. Read the files apart, or say each column's type, columns => {{'{}': 'VARCHAR', …}}", f.name(), f.name())));
            }
            if was.is_some_and(|was| was != *f.data_type()) && !differ.contains(f.name()) {
                differ.push(f.name().clone());
            }
        }
    }
    Columns { schema: Arc::new(Schema::new(fields)), differ, apart }
}

/// `f` put among `fields`: at its end, or as one with the field of its name. None where no type is `one` of both.
fn add(fields: &mut Vec<FieldRef>, f: &FieldRef, one: &One) -> Option<()> {
    let Some(g) = fields.iter_mut().find(|g| g.name() == f.name()) else {
        fields.push(f.clone());
        return Some(());
    };
    if g.data_type() != f.data_type() || g.is_nullable() != f.is_nullable() {
        *g = Arc::new(Field::new(g.name(), both(g.data_type(), f.data_type(), one)?, g.is_nullable() || f.is_nullable()));
    }
    Some(())
}

/// The type both `a` and `b` are read as: a list's items and a struct's fields each by itself, a field that one lacks kept.
fn both(a: &DataType, b: &DataType, one: &One) -> Option<DataType> {
    use DataType::*;
    match (a, b) {
        _ if a == b => Some(a.clone()),
        (Null, t) | (t, Null) => Some(t.clone()),
        (Struct(x), Struct(y)) => {
            let mut fields = x.to_vec();
            y.iter().try_for_each(|f| add(&mut fields, f, one))?;
            Some(Struct(Fields::from(fields)))
        }
        _ => match (items(a), items(b)) {
            (Some(x), Some(y)) => {
                let mut item = vec![x.clone()];
                add(&mut item, &Arc::new(y.as_ref().clone().with_name(x.name())), one)?;
                Some(List(item.remove(0)))
            }
            _ => one(a, b),
        },
    }
}

/// Two guesses' type. A number's is Arrow's own of one file with both, a moment's too: the finer unit, a DATE as its midnight.
fn guess(a: &DataType, b: &DataType) -> DataType {
    use DataType::*;
    match (a, b) {
        (Int64 | Float64, Int64 | Float64) => Float64,
        (Timestamp(u, x), Timestamp(v, y)) if x == y => Timestamp(*u.max(v), x.clone()),
        (Date32, t @ Timestamp(_, None)) | (t @ Timestamp(_, None), Date32) => t.clone(),
        _ => Utf8,
    }
}

/// The type that holds every value of two that files say, None where none does. A REAL or DOUBLE beside a whole number or a DECIMAL
/// is a DOUBLE, as a UNION ALL of the two is: a number of more than 15 digits is then the DOUBLE nearest to it.
fn kept(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    let binary = |t: &DataType| matches!(t, Binary | LargeBinary | BinaryView);
    match (a, b) {
        (Dictionary(_, v), t) | (t, Dictionary(_, v)) => both(v, t, &kept),
        (Timestamp(u, x), Timestamp(v, y)) if x == y => Some(Timestamp(*u.max(v), x.clone())),
        // (instants, whichever zone each file's writer named; two times of day, in the finer unit)
        (Timestamp(u, Some(_)), Timestamp(v, Some(_))) => Some(Timestamp(*u.max(v), Some("+00:00".into()))),
        (Time32(u) | Time64(u), Time32(v) | Time64(v)) => Some(match *u.max(v) {
            unit @ (TimeUnit::Second | TimeUnit::Millisecond) => Time32(unit),
            unit => Time64(unit),
        }),
        (Date32 | Date64, t @ Timestamp(_, None)) | (t @ Timestamp(_, None), Date32 | Date64) => Some(t.clone()),
        _ if a.is_floating() && b.is_floating() => Some(if a.primitive_width() > b.primitive_width() { a.clone() } else { b.clone() }),
        _ if a.is_numeric() && b.is_numeric() && (a.is_floating() || b.is_floating()) => Some(Float64),
        _ if a.is_numeric() && b.is_numeric() => united(&[a.clone(), b.clone()]).filter(|t| [a, b].iter().all(|from| whole(from, t))),
        _ if a.is_string() && b.is_string() => united(&[a.clone(), b.clone()]),
        _ if binary(a) && binary(b) => Some(LargeBinary),
        (Date32, Date64) | (Date64, Date32) => Some(Date64),
        _ => None,
    }
}

/// Whether every number of `from`, whole ones or a DECIMAL's, is one of `to`: as many digits before the point, and after it.
fn whole(from: &DataType, to: &DataType) -> bool {
    let digits = |t: &DataType| match t {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => Some((i32::from(*p) - i32::from(*s), i32::from(*s))),
        _ => None,
    };
    let Some((before, after)) = digits(to) else { return true };
    let (b, a) = digits(from).unwrap_or_else(|| (from.primitive_width().map_or(39, |w| [3, 5, 10, 20][w.trailing_zeros().min(3) as usize]), 0));
    b <= before && a <= after
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::TimeUnit::{Microsecond, Millisecond, Second};
    use DataType::*;

    fn of(t: DataType) -> Schema { Schema::new(vec![Field::new("k", Int64, true), Field::new("a", t, true)]) }
    fn st(name: &str, t: DataType) -> DataType { Struct(vec![Field::new(name, t, true)].into()) }

    #[test]
    fn a_guess_holds_what_every_file_has() {
        let list = |t| DataType::new_list(t, true);
        let two = Struct(vec![Field::new("p", Float64, true), Field::new("q", Utf8, true)].into());
        for (a, b, want) in [
            (Int64, Float64, Float64),
            (Int64, Utf8, Utf8),
            (Boolean, Int64, Utf8),
            (Null, Int64, Int64),
            (Timestamp(Second, None), Timestamp(Millisecond, None), Timestamp(Millisecond, None)),
            (Date32, Timestamp(Second, None), Timestamp(Second, None)),
            (Date32, Utf8, Utf8),
            (Timestamp(Second, None), Timestamp(Second, Some("+00:00".into())), Utf8),
            (list(Int64), list(Float64), list(Float64)),
            (list(Null), list(Int64), list(Int64)),
            (list(Int64), Int64, Utf8),
            (st("p", Int64), st("p", Float64), st("p", Float64)),
            (st("p", Int64), Struct(vec![Field::new("p", Float64, true), Field::new("q", Utf8, true)].into()), two.clone()),
            (st("p", Int64), Int64, Utf8),
        ] {
            for (x, y) in [(&a, &b), (&b, &a)] {
                let got = guessed(vec![of(x.clone()), of(y.clone())]);
                assert_eq!(got.fields().len(), 2);
                assert_eq!(got.field(1).data_type(), &want, "{x} and {y}");
            }
        }
        // (a column only one of them has is kept, in its place)
        let more = Schema::new(vec![Field::new("a", Int64, true), Field::new("z", Utf8, true)]);
        assert_eq!(guessed(vec![of(Int64), more]).fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["k", "a", "z"]);
    }

    #[test]
    fn a_files_own_types_are_one_where_nothing_is_lost() {
        let one = |a: &DataType, b: &DataType| stored(&[("x.parquet".into(), of(a.clone())), ("y.parquet".into(), of(b.clone()))]);
        for (a, b, want) in [
            (Int32, Int64, Int64),
            (Int8, UInt8, Int16),
            (Int64, UInt64, Decimal128(20, 0)),
            (Float32, Float64, Float64),
            (Binary, LargeBinary, LargeBinary),
            (Date32, Date64, Date64),
            (Float32, Int32, Float64),
            (Decimal128(10, 2), Float32, Float64),
            (Decimal128(10, 2), Decimal128(12, 4), Decimal128(12, 4)),
            (Decimal128(10, 2), Decimal128(5, 4), Decimal128(12, 4)),
            (Decimal128(10, 2), Int64, Decimal128(22, 2)),
            (Timestamp(Millisecond, None), Timestamp(Microsecond, None), Timestamp(Microsecond, None)),
            (Date32, Timestamp(Microsecond, None), Timestamp(Microsecond, None)),
            (Timestamp(Millisecond, Some("Asia/Tokyo".into())), Timestamp(Microsecond, Some("UTC".into())), Timestamp(Microsecond, Some("+00:00".into()))),
            (Time32(Millisecond), Time64(Microsecond), Time64(Microsecond)),
            (Time32(Second), Time32(Millisecond), Time32(Millisecond)),
            (Utf8, Utf8View, Utf8View),
            (Dictionary(Box::new(Int8), Box::new(Utf8)), Dictionary(Box::new(Int32), Box::new(Utf8)), Utf8),
            (Dictionary(Box::new(Int8), Box::new(Utf8)), Utf8, Utf8),
            (st("p", Int32), st("p", Int64), st("p", Int64)),
        ] {
            for (x, y) in [(&a, &b), (&b, &a)] {
                let got = one(x, y);
                assert_eq!((got.schema.field(1).data_type(), &got.differ[..]), (&want, &["a".to_string()][..]), "{x} and {y}");
                assert!(got.apart.is_none(), "{x} and {y}");
            }
        }
        for (a, b) in [
            (Int64, Utf8),
            (Boolean, Int64),
            (Timestamp(Microsecond, None), Timestamp(Microsecond, Some("+00:00".into()))),
            (Decimal128(38, 0), Decimal128(38, 10)),
            (Decimal128(38, 30), Int64),
            (st("p", Int64), Int64),
            (st("p", Int64), st("p", Utf8)),
            (Binary, Utf8),
        ] {
            for (x, y) in [(&a, &b), (&b, &a)] {
                let e = one(x, y).apart.expect("no type of both");
                assert_eq!(crate::codes::of(&e), "42804", "{x} and {y}");
                assert!(e.to_string().contains("in x.parquet and ") && e.to_string().contains(" in y.parquet: "), "{e}");
            }
        }
        assert!(one(&Int64, &Int64).differ.is_empty());
    }
}
