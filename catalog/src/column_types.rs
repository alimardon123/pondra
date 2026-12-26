//! Column types (step 5, the every-data-kind review's E1; l2-wip/step5-types-section.md): each type a column may be that
//! Arrow's own types don't say is an entry here, so a type is one entry and one register line, and what a door does with
//! a column of it asks the entry. The first are Postgres's types the lake holds as text, `uuid`, `json` and `jsonb`
//! (`pg_column_types`, the postgres extension's). An entry says what its files hold and the values a write refuses;
//! VECTOR is Arrow's own (FixedSizeList), and step 15 opens the section to installed packages.
//!
//! A column of one is marked on its Arrow field (`mark`, the only writer of the mark): the Postgres port sends it as that
//! type, and a function's answer of one carries it on (`pg_functions`).
//!
//! A type whose storage isn't its text (INET's bytes, `inet`; FILE's struct of a path, a version and a content type, `file`)
//! says how its values are read from text and shown as text (`parse`, `show`), and each door asks it: a write fits text to
//! it (`parsed`), a text answer shows it (`show_of`; a JSON answer shows a struct as its object), and SQL casts to it and
//! from it and compares a string with it (the engine's `column_sql`).
pub mod file;
pub mod inet;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use std::sync::Arc;

pub use file::FILE;
pub use inet::INET;

/// The field metadata that marks a column with its type's entry (`uuid`, `json`, `jsonb`): the Postgres port sends that
/// type, and every answer's header names it (`type_names::of_field`, whose key it is).
pub const MARK: &str = crate::type_names::MARK;

/// A column type: what a column of it is, beside its Arrow type.
pub struct ColumnType {
    /// Its name, as a column's record keeps it (`Col::held`) and the mark says it, lower case.
    pub name: &'static str,
    /// Its Arrow extension name: Arrow's canonical one where its storage is the canonical one's (`arrow.json`), else
    /// `pondra.<name>`. `mark` writes it beside the mark.
    pub extension: &'static str,
    /// What its files hold, of its parameters (none yet). (Read once the column record keeps the full type, 5-TY-b.)
    #[allow(dead_code)]
    pub storage: fn(&[u64]) -> DataType,
    /// Why a write refuses a value of a column of it, named `column`: the message and its SQLSTATE; None when it is
    /// taken (`rules::typed`, at every door that writes rows).
    pub refusal: Option<fn(column: &str, value: &str) -> Option<(String, &'static str)>>,
    /// Its values read from their text (Utf8), for a type whose storage isn't text: the batch refused in the type's own words
    /// when a value isn't one (22P02). None for a type held as its text.
    pub parse: Option<fn(&ArrayRef) -> anyhow::Result<ArrayRef>>,
    /// Its values' text (Utf8), for a type whose storage isn't text: what a JSON or CSV answer and `x::text` show. None for a
    /// type held as its text.
    pub show: Option<fn(&ArrayRef) -> anyhow::Result<ArrayRef>>,
}

/// The registry's column types section.
#[derive(Default)]
pub struct ColumnTypes(Vec<&'static ColumnType>);

impl crate::registry::Section for ColumnTypes {
    const NAME: &'static str = "column types";

    /// A type's name is lower case and no other's, and so is its Arrow extension name, Arrow's or Pondra's.
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let (mut names, mut extensions) = (std::collections::HashSet::new(), std::collections::HashSet::new());
        for t in &self.0 {
            if t.name != t.name.to_ascii_lowercase() || !names.insert(t.name) {
                return Err(format!("{}: a column type's name is lower case and no other type's", t.name));
            }
            if !t.extension.starts_with("arrow.") && t.extension != format!("pondra.{}", t.name) {
                return Err(format!("{}: its Arrow extension name is Arrow's canonical one or pondra.{}, not {}", t.name, t.name, t.extension));
            }
            if !extensions.insert(t.extension) {
                return Err(format!("{}: its Arrow extension name, {}, is another column type's", t.name, t.extension));
            }
        }
        Ok(())
    }
}

impl ColumnTypes {
    pub fn add(&mut self, t: &'static ColumnType) { self.0.push(t) }
}

/// Every column type the registry has.
pub fn all() -> impl Iterator<Item = &'static ColumnType> { crate::registry::get().find::<ColumnTypes>().into_iter().flat_map(|s| s.0.iter().copied()) }

/// The column type `name` names (a column record's `held`, a mark), if one does.
pub fn named(name: &str) -> Option<&'static ColumnType> { all().find(|t| t.name == name) }

/// The column type a field is of, if any: the one it is marked with (`mark`), or the one its storage says (`own`).
pub fn of(field: &Field) -> Option<&'static ColumnType> { field.metadata().get(MARK).and_then(|n| named(n)).or_else(|| own(field.data_type())) }

/// The column type that a value held as `t` is of, whatever its field says: INET, whose 17 bytes no other type has. So an
/// address is one in a list, a struct or a map, and out of a function that keeps no mark: `max(ip)`, `array_agg(ip)`.
pub fn own(t: &DataType) -> Option<&'static ColumnType> { matches!(t, DataType::FixedSizeBinary(crate::type_names::INET_BYTES)).then_some(&INET) }

/// `field` marked (`mark`) as the type its storage says (`own`), where it has no mark.
pub fn marked(field: &Field) -> Option<Field> { own(field.data_type()).filter(|_| field.metadata().get(MARK).is_none()).map(|t| mark(field.clone(), t)) }

/// The columns of a file that isn't Pondra's, each of 17 fixed bytes that no mark says are an address (`own`) as the bytea it is.
pub fn outside(schema: SchemaRef) -> SchemaRef {
    fn as_read(f: &Field) -> bool {
        f.metadata().get(MARK).is_none()
            && match f.data_type() {
                DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => as_read(f),
                DataType::Struct(fields) => fields.iter().any(|f| as_read(f)),
                t => own(t).is_some(),
            }
    }
    let bytes = |t: &DataType| own(t).map(|_| DataType::Binary);
    if !schema.fields().iter().any(|f| as_read(f)) {
        return schema;
    }
    let fields = schema.fields().iter().map(|f| match as_read(f) {
        true => Arc::new(f.as_ref().clone().with_data_type(crate::nested::retyped(f.data_type(), &bytes))),
        false => f.clone(),
    });
    Arc::new(Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone()))
}

/// Whether `t` is a type `own` names, or holds one at any depth.
pub fn holds_own(t: &DataType) -> bool { crate::nested::holds(t, &|t| own(t).is_some()) }

/// What a column of the type `held` names keeps in its files, where that isn't its text (INET's FixedSizeBinary(17)): None
/// for a type held as text (uuid, json, varchar(n)) and for a name that is no type's.
pub fn stored(held: &str) -> Option<DataType> { named(held).filter(|t| t.parse.is_some()).map(|t| (t.storage)(&[])) }

/// Text given for a column of `field`, read as its type where the field is marked with one whose storage isn't text
/// (`parse`); None for any other column, or values that aren't text (a write's `fit::strict` takes those).
pub fn parsed(c: &ArrayRef, field: &Field) -> Option<anyhow::Result<ArrayRef>> {
    let parse = of(field)?.parse?;
    let text = matches!(c.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null);
    text.then(|| parse(&datafusion::arrow::compute::cast(c, &DataType::Utf8)?))
}

/// Each of `fields` of one of these types, by name and that type's name: what a table made from a query's columns holds them as
/// (`CREATE TABLE … AS`, a materialized view's table), so it keeps their type: a view's `max(doc)` of a jsonb goes on by value.
pub fn held_in(fields: &datafusion::arrow::datatypes::Fields) -> impl Iterator<Item = (String, String)> + '_ {
    fields.iter().filter_map(|f| of(f).filter(|t| t.parse.is_some() || f.data_type().is_string()).map(|t| (f.name().clone(), t.name.to_string())))
}

/// How a column of `field` shows in a text answer (`answer::Shown`), where that isn't as it is: a type's own text where its
/// storage isn't text (`show`), and a list, a struct or a map that holds addresses with each of them as its text (`shown`).
pub fn show_of(field: &Field) -> Option<fn(&ArrayRef) -> anyhow::Result<ArrayRef>> {
    match of(field) {
        Some(t) => t.show,
        None => (field.data_type().is_nested() && holds_own(field.data_type())).then_some(shown),
    }
}

/// `a` with each value inside it of a type `own` names as its text.
fn shown(a: &ArrayRef) -> anyhow::Result<ArrayRef> {
    fn each(a: &ArrayRef, to: &DataType) -> datafusion::common::Result<ArrayRef> {
        match own(a.data_type()).and_then(|t| t.show) {
            Some(show) => show(a).map_err(crate::codes::for_datafusion),
            None => crate::nested::rebuilt(a, to, &each),
        }
    }
    Ok(each(a, &crate::nested::retyped(a.data_type(), &|t| own(t).map(|_| DataType::Utf8)))?)
}

/// `schema` with each column whose type `held` names (by the column's name) marked as one (`mark`): what a query, a CHECK or
/// a SET is planned over where it reads a table's rows outside its scan (a scan's is `TableMeta::read_schema`), so a jsonb
/// compares as one there too. The same schema when it has none.
pub fn typed<'a>(schema: SchemaRef, held: impl Fn(&str) -> Option<&'a str>) -> SchemaRef { marking(schema, |f| held(f.name()).and_then(named)) }

/// `typed` for the columns whose storage isn't text alone: the schema a write's rows are read into from text (`parsed`, in `fit`).
pub fn parsing<'a>(schema: SchemaRef, held: impl Fn(&str) -> Option<&'a str>) -> SchemaRef { marking(schema, |f| held(f.name()).and_then(named).filter(|t| t.parse.is_some())) }

fn marking(schema: SchemaRef, typed: impl Fn(&Field) -> Option<&'static ColumnType>) -> SchemaRef {
    if !schema.fields().iter().any(|f| typed(f).is_some()) {
        return schema;
    }
    let fields: Vec<Field> = schema.fields().iter().map(|f| match typed(f) {
        Some(t) => mark(f.as_ref().clone(), t),
        None => f.as_ref().clone(),
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The field metadata Arrow names an extension type by (`arrow_schema::extension::EXTENSION_TYPE_NAME_KEY`): Parquet,
/// IPC and Flight keep it, and pyarrow and DuckDB read a canonical one (`arrow.json`) as its type.
pub const EXTENSION: &str = "ARROW:extension:name";

/// `field` marked as a column of `t`, by its name (`MARK`) and its Arrow extension name (`EXTENSION`), its other metadata
/// kept: so a file or an answer a marked column goes out in says its type to other readers too.
pub fn mark(field: Field, t: &ColumnType) -> Field {
    let mut meta = field.metadata().clone();
    meta.insert(MARK.into(), t.name.into());
    meta.insert(EXTENSION.into(), t.extension.into());
    field.with_metadata(meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{BuiltIn, Registry};

    fn text(_: &[u64]) -> DataType { DataType::Utf8 }

    #[test]
    fn a_type_is_named_once_and_so_is_its_extension() {
        static A: ColumnType = ColumnType { name: "a", extension: "pondra.a", storage: text, refusal: None, parse: None, show: None };
        static UPPER: ColumnType = ColumnType { name: "B", extension: "pondra.b", storage: text, refusal: None, parse: None, show: None };
        static SAME: ColumnType = ColumnType { name: "c", extension: "pondra.a", storage: text, refusal: None, parse: None, show: None };
        for (two, said) in [([&A, &A], "a: a column type's name"), ([&A, &UPPER], "B: a column type's name"), ([&A, &SAME], "c: its Arrow extension name")] {
            let built = std::panic::catch_unwind(|| {
                static TWO: std::sync::Mutex<Vec<&'static ColumnType>> = std::sync::Mutex::new(vec![]);
                *TWO.lock().unwrap() = two.to_vec();
                Registry::build(&[&BuiltIn { name: "x", requires: &[], register: |r| TWO.lock().unwrap().iter().for_each(|t| r.section_mut::<ColumnTypes>().add(*t)) }])
            });
            let e = built.err().and_then(|e| e.downcast_ref::<String>().cloned()).unwrap_or_default();
            assert!(e.contains(said), "{said}: {e}");
        }
    }

}
