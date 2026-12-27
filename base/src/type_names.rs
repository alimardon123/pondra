//! The one vocabulary of a column's type (step 8): every door names a type as Postgres does, in `format_type`'s words and
//! case (`integer`, `double precision`, `text`, `numeric(10,2)`, `timestamp(3) without time zone`), and a type Postgres
//! lacks by DuckDB's word (`tinyint`, `utinyint`, `struct(a integer)`, `map(text, bigint)`) or pgvector's (`vector(3)`).
//! One table and one reading of an Arrow type:
//!
//! - `TYPES`: Postgres's types as its door has them (oid, typname, `format_type`'s words, length, category, array), which
//!   `pg_typeof` (`pg_casts.rs`) and the catalog (`pg_catalog.rs`) read;
//! - `NAMES`: each Arrow type's row: its name and the oid the Postgres door sends it as; `of` finds an Arrow type's row,
//!   `name` writes its name (a list's, a struct's and a map's from their parts'), `pg_of` its oid and typmod.
//!
//! Every door names a type by `name`: an answer's header (agent, MCP), `DESCRIBE` and `SUMMARIZE`, `SHOW COLUMNS`,
//! `information_schema.columns`, `SHOW CREATE`, and the errors that name a type. Three keep their own words on purpose:
//! `typeof`, DuckDB's function, DuckDB's (`duck_types::duck_name`: Postgres has no `typeof`, so a ported query's
//! `typeof(x) = 'VARCHAR'` answers as in DuckDB); Spark's door, its API's (`sparksql::functions::spark_type`); and the
//! statements Pondra writes for itself, which a plain DataFusion session reads (`answer::cast_name`).

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, Result, ScalarValue};
use datafusion::logical_expr::{lit, ColumnarValue, DescribeTable, Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::sync::{Arc, LazyLock};
/// A Postgres type: oid, name, how `format_type` says it, length, category, its array's oid (or,
/// for an array, its element's).
pub struct PgType(pub u32, pub &'static str, pub &'static str, pub i16, pub char, pub u32);

/// pgvector's `vector`, and its array. pgvector's types have no oid of their own: each database gets one when CREATE
/// EXTENSION runs, in the schema it names, public by default. Pondra's are fixed, in public (`schema`), above the oids
/// the catalog gives the lake's objects (`pg_catalog::oid`: 16384 up to 2,000,016,384), so none lands on one, and below
/// 2^31 for the drivers that hold an oid as a signed int. A VECTOR(n) column is still sent as `real[]`, which every
/// driver reads as a list; the type is here for the drivers that look `vector` up to send one (pgvector's
/// `register_vector`), so a parameter of it is read (`pg_values`). `bit` is there for the same call, which looks up both.
pub const VECTOR: u32 = 2_100_000_001;
pub const VECTORS: u32 = 2_100_000_002;

/// Postgres's `inet`: an INET column (`column_types::inet`) is sent as one.
pub const INET: u32 = 869;

/// The bytes an INET is held in (`column_types::inet`), a width that no other type has: a value of `FixedSizeBinary(17)` is an
/// address wherever it is, inside a list or out of a function that keeps no mark. A column of that width in a file of
/// another program's is read as a bytea (`column_types::outside`).
pub const INET_BYTES: i32 = 17;

/// A type's schema: pg_catalog's (11), or public's (2200) for pgvector's.
pub fn schema(oid: u32) -> u32 { if oid == VECTOR || oid == VECTORS { 2200 } else { 11 } }

pub const TYPES: &[PgType] = &[
    PgType(16, "bool", "boolean", 1, 'B', 1000), PgType(17, "bytea", "bytea", -1, 'U', 1001), PgType(18, "char", "\"char\"", 1, 'Z', 1002),
    PgType(19, "name", "name", 64, 'S', 1003), PgType(20, "int8", "bigint", 8, 'N', 1016), PgType(21, "int2", "smallint", 2, 'N', 1005),
    PgType(22, "int2vector", "int2vector", -1, 'A', 1006), PgType(23, "int4", "integer", 4, 'N', 1007), PgType(24, "regproc", "regproc", 4, 'N', 1008),
    PgType(25, "text", "text", -1, 'S', 1009), PgType(26, "oid", "oid", 4, 'N', 1028), PgType(30, "oidvector", "oidvector", -1, 'A', 1013),
    PgType(114, "json", "json", -1, 'U', 199), PgType(700, "float4", "real", 4, 'N', 1021), PgType(701, "float8", "double precision", 8, 'N', 1022),
    PgType(1042, "bpchar", "character", -1, 'S', 1014), PgType(1043, "varchar", "character varying", -1, 'S', 1015), PgType(1082, "date", "date", 4, 'D', 1182),
    PgType(1083, "time", "time without time zone", 8, 'D', 1183), PgType(1114, "timestamp", "timestamp without time zone", 8, 'D', 1115),
    PgType(1184, "timestamptz", "timestamp with time zone", 8, 'D', 1185), PgType(1186, "interval", "interval", 16, 'T', 1187),
    PgType(1700, "numeric", "numeric", -1, 'N', 1231), PgType(2205, "regclass", "regclass", 4, 'N', 2210), PgType(2206, "regtype", "regtype", 4, 'N', 2211),
    PgType(2950, "uuid", "uuid", 16, 'U', 2951), PgType(3802, "jsonb", "jsonb", -1, 'U', 3807), PgType(2278, "void", "void", 4, 'P', 0),
    PgType(2249, "record", "record", -1, 'P', 2287), PgType(1560, "bit", "bit", -1, 'V', 1561), PgType(VECTOR, "vector", "vector", -1, 'U', VECTORS),
    PgType(INET, "inet", "inet", -1, 'I', 1041),
];

pub fn arrays() -> impl Iterator<Item = (u32, String, String, u32)> {
    TYPES.iter().filter(|t| t.5 != 0).map(|t| (t.5, format!("_{}", t.1), format!("{}[]", t.2), t.0))
}

/// A column's type as the Postgres door sends it, and so as the catalog and `pg_typeof` say it: (its oid, its typmod).
/// What the door sends is read here (`pg::pg_type`), so a Describe, a RowDescription and the catalog say one type.
pub fn pg_of(t: &DataType) -> (u32, i32) {
    match t {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => (1700, ((*p as i32) << 16 | (*s as i32 & 0xffff)) + 4),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) | DataType::LargeListView(f) => (array_of(f.data_type()).unwrap_or(1043), -1),
        DataType::Dictionary(_, values) => pg_of(values),
        DataType::RunEndEncoded(_, values) => pg_of(values.data_type()),
        // (its row's: Pondra's one string type has no length, which is Postgres's text, pg_type keeping varchar for casts;
        // what has no Postgres equal, a varchar)
        t => (of(t).map_or(1043, |n| n.oid), -1),
    }
}

/// The Postgres array that holds a list of `item`s: its item type's own, which is also what a list of lists of one length
/// goes as, in two dimensions (`array_agg(v)` of a `VECTOR(3)`, whose type says the length). None where a list goes as its
/// text (`casts::nested_text`): one of structs or maps, which Postgres has no type for, and one of lists of any length,
/// whose type can't say that each row is as even as an array has to be (`[[1], [2, 3]]`).
fn array_of(item: &DataType) -> Option<u32> {
    match item {
        DataType::FixedSizeList(f, _) => array_of(f.data_type()),
        item => TYPES.iter().find(|t| t.0 != 1043 && t.0 == pg_of(item).0).map(|t| t.5),
    }
}

/// `pg_typeof(x)`: the name of the Postgres type a value of this Arrow type is sent as.
pub fn type_of(t: &DataType) -> String {
    match t {
        DataType::Null => "unknown".into(), // (an untyped NULL, as Postgres says of one)
        t => format_type(pg_of(t).0, -1).unwrap_or_else(|| "text".into()),
    }
}

/// `format_type(oid, typmod)`.
pub fn format_type(oid: u32, typmod: i32) -> Option<String> {
    // (the pseudo-types an operator class takes, of which no value is: psql's `\dAc` names them)
    let pseudo = || [(2277, "anyarray"), (3500, "anyenum")].iter().find(|t| t.0 == oid).map(|t| t.1.to_string());
    let name = TYPES.iter().find(|t| t.0 == oid).map(|t| t.2.to_string()).or_else(|| arrays().find(|a| a.0 == oid).map(|a| a.2)).or_else(pseudo)?;
    Some(match (oid, typmod) {
        (1700, m) if m >= 4 => format!("numeric({},{})", (m - 4) >> 16, (m - 4) & 0xffff),
        (1043, m) if m >= 4 => format!("character varying({})", m - 4), // (a VARCHAR(n) column: n + 4, as Postgres keeps it)
        (1042, m) if m >= 4 => format!("character({})", m - 4),
        (VECTOR | 1560, m) if m >= 1 => format!("{name}({m})"), // (pgvector keeps a vector's dimensions as they are, and bit(n) its n)
        // (a moment's digits, as a held column's typmod keeps them: `TIMESTAMP(3)` reads back as `timestamp(3) without time zone`)
        (1114, m) if (0..=6).contains(&m) => format!("timestamp({m}) without time zone"),
        (1184, m) if (0..=6).contains(&m) => format!("timestamp({m}) with time zone"),
        (1083, m) if (0..=6).contains(&m) => format!("time({m}) without time zone"),
        _ => name,
    })
}

/// An Arrow type's row: the name every door gives it (Postgres's `format_type`'s words, or DuckDB's or pgvector's for a
/// type Postgres lacks), and the oid the Postgres door sends it as (`pg_of`; one Postgres lacks goes as the nearest that
/// holds its values).
#[derive(Debug, PartialEq)]
pub struct TypeName {
    pub name: &'static str,
    pub oid: u32,
}

/// Each Arrow type's row (`of`), Postgres's first. A list, a struct and a map are named from their parts' (`name`).
pub const NAMES: &[TypeName] = &[
    TypeName { name: "boolean", oid: 16 },
    TypeName { name: "smallint", oid: 21 },
    TypeName { name: "integer", oid: 23 },
    TypeName { name: "bigint", oid: 20 },
    TypeName { name: "real", oid: 700 },
    TypeName { name: "double precision", oid: 701 },
    TypeName { name: "numeric", oid: 1700 },
    TypeName { name: "text", oid: 25 },
    TypeName { name: "bytea", oid: 17 },
    TypeName { name: "date", oid: 1082 },
    TypeName { name: "time without time zone", oid: 1083 },
    TypeName { name: "timestamp without time zone", oid: 1114 },
    TypeName { name: "timestamp with time zone", oid: 1184 },
    TypeName { name: "interval", oid: 1186 },
    TypeName { name: "inet", oid: INET },
    // (Postgres lacks these: DuckDB's names, sent as the Postgres type that holds their values)
    TypeName { name: "tinyint", oid: 21 },
    TypeName { name: "utinyint", oid: 21 },
    TypeName { name: "usmallint", oid: 23 },
    TypeName { name: "uinteger", oid: 26 },
    TypeName { name: "ubigint", oid: 1700 },
    TypeName { name: "struct", oid: 1043 },
    TypeName { name: "map", oid: 1043 },
    // (pgvector's, a list of n reals)
    TypeName { name: "vector", oid: VECTOR },
    // (an untyped NULL, as Postgres says of one; it sends a column of it as text)
    TypeName { name: "unknown", oid: 25 },
];

/// `t`'s row in `NAMES` (a list's is its item's; a dictionary's and a run-end encoding's their values'); None for an Arrow
/// type no row names (a union, a list view of a list: Arrow's own text names it).
pub fn of(t: &DataType) -> Option<&'static TypeName> {
    use DataType as D;
    let name = match t {
        D::Boolean => "boolean",
        D::Int8 => "tinyint",
        D::Int16 => "smallint",
        D::Int32 => "integer",
        D::Int64 => "bigint",
        D::UInt8 => "utinyint",
        D::UInt16 => "usmallint",
        D::UInt32 => "uinteger",
        D::UInt64 => "ubigint",
        D::Float16 | D::Float32 => "real",
        D::Float64 => "double precision",
        D::Decimal32(..) | D::Decimal64(..) | D::Decimal128(..) | D::Decimal256(..) => "numeric",
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "text",
        D::FixedSizeBinary(INET_BYTES) => "inet",
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "bytea",
        D::Date32 | D::Date64 => "date",
        D::Time32(_) | D::Time64(_) => "time without time zone",
        D::Timestamp(_, None) => "timestamp without time zone",
        D::Timestamp(_, Some(_)) => "timestamp with time zone",
        D::Interval(_) | D::Duration(_) => "interval",
        D::FixedSizeList(f, _) if *f.data_type() == D::Float32 => "vector",
        D::List(f) | D::LargeList(f) | D::FixedSizeList(f, _) | D::ListView(f) | D::LargeListView(f) => return of(f.data_type()),
        D::Struct(_) => "struct",
        D::Map(..) => "map",
        D::Dictionary(_, v) => return of(v),
        D::RunEndEncoded(_, v) => return of(v.data_type()),
        D::Null => "unknown",
        _ => return None,
    };
    NAMES.iter().find(|n| n.name == name)
}

/// `t`'s name, as every door gives it: its row's, with its precision (`numeric(10,2)`, `timestamp(3) without time zone`:
/// seconds 0, milliseconds 3, microseconds 6, nanoseconds 9; none for the unit the bare word makes, a timestamp's
/// microseconds as Postgres's, a time's nanoseconds as DataFusion's TIME) and its parts' (`integer[]`, `integer[3]`,
/// `vector(3)`, `struct(a integer, "Big name" text)`, `map(text, bigint)`). An Arrow type no row names is written as
/// Arrow writes it.
pub fn name(t: &DataType) -> String {
    use datafusion::arrow::datatypes::TimeUnit as U;
    use DataType as D;
    let precise = |u: &U, bare: U, n: &str| match u {
        u if *u == bare => n.to_string(),
        U::Second => n.replacen(' ', "(0) ", 1),
        U::Millisecond => n.replacen(' ', "(3) ", 1),
        U::Microsecond => n.replacen(' ', "(6) ", 1),
        U::Nanosecond => n.replacen(' ', "(9) ", 1),
    };
    let Some(row) = of(t) else { return t.to_string() };
    match t {
        D::Decimal32(p, s) | D::Decimal64(p, s) => format!("numeric({p},{s})"),
        D::Decimal128(p, s) | D::Decimal256(p, s) => format!("numeric({p},{s})"),
        D::Timestamp(u, _) => precise(u, U::Microsecond, row.name),
        D::Time32(u) | D::Time64(u) => precise(u, U::Nanosecond, row.name),
        D::FixedSizeList(_, n) if row.name == "vector" => format!("vector({n})"),
        D::FixedSizeList(f, n) => format!("{}[{n}]", name(f.data_type())),
        D::List(f) | D::LargeList(f) | D::ListView(f) | D::LargeListView(f) => format!("{}[]", name(f.data_type())),
        D::Dictionary(_, v) => name(v),
        D::RunEndEncoded(_, v) => name(v.data_type()),
        D::Struct(fields) => {
            let named = |n: &str| if crate::text::plain(n) { n.to_string() } else { format!("\"{}\"", n.replace('"', "\"\"")) };
            format!("struct({})", fields.iter().map(|f| format!("{} {}", named(f.name()), name(f.data_type()))).collect::<Vec<_>>().join(", "))
        }
        D::Map(entries, _) => match entries.data_type() {
            D::Struct(kv) if kv.len() == 2 => format!("map({}, {})", name(kv[0].data_type()), name(kv[1].data_type())),
            d => d.to_string(),
        },
        _ => row.name.to_string(),
    }
}

/// An Arrow type's text (as the lake records it, `answer::type_name`, and DataFusion's information_schema writes it) by its
/// `name`; a text that isn't one stays as it is, so a name read twice reads the same.
pub fn named(t: &str) -> String { crate::answer::dtype(t).map_or_else(|_| t.to_string(), |d| name(&d)) }

/// The field metadata that marks an answer's column with its column type (`uuid`, `json`, `jsonb`, `inet`, `file`: core's
/// `column_types`): the Postgres door's trace marks it (`pg_types::typed`) and sends that type; every answer's header names it
/// (`of_field`).
pub const MARK: &str = "pg_type";

/// What `f`'s metadata tells of its values' type beside the Arrow type, for a column that holds the same values: its mark, and
/// the name Arrow knows it by (`column_types::EXTENSION`), which go out together in an answer.
pub fn kind(f: &datafusion::arrow::datatypes::Field) -> std::collections::HashMap<String, String> {
    f.metadata().iter().filter(|(k, _)| *k == MARK || k.starts_with("ARROW:extension:")).map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// A column's one name in an answer's header (`answer::typed`'s `sql`, an agent answer's `type`): its column type's, as
/// `declared` says it, when the field is marked with one (`MARK`); else its Arrow type's (`name`).
pub fn of_field(f: &datafusion::arrow::datatypes::Field) -> String {
    match f.metadata().get(MARK) {
        Some(t) => match t.strip_prefix(ENUM_MARK) {
            Some(enum_type) => enum_type.to_string(), // (a named enum type's column: the type's name, as `pg_type` has it)
            None => declared(t),
        },
        None => name(f.data_type()),
    }
}

/// What `MARK` says before a named enum type's name (the Postgres port's trace marks a column of one so: `pg_trace::Ty`).
/// No column type's name, nor `varchar(n)`, starts so.
pub const ENUM_MARK: &str = "enum:";

/// A held type's one name (`Col::held`, as SHOW CREATE writes it: `varchar(3)`, `uuid`): `format_type`'s words, so
/// `varchar(n)` is `character varying(n)`, `timestamp(3)` is `timestamp(3) without time zone`; the column types' own names
/// (`uuid`, `json`, `jsonb`, `inet`, `file`) as they are.
pub fn declared(held: &str) -> String {
    if let Some((word, p)) = places(held) {
        return match word {
            "timestamptz" => format!("timestamp({p}) with time zone"),
            "timestamp" => format!("timestamp({p}) without time zone"),
            _ => format!("time({p}) without time zone"),
        };
    }
    match length(held) {
        Some(n) => format!("character varying({n})"),
        None => held.to_lowercase(),
    }
}

/// A moment's held type, as `Col::held` keeps it: the plain type's word and its digits past the second (`timestamp(3)` is
/// `("timestamp", 3)`, `timestamptz(2)` is `("timestamptz", 2)`, `time(2)` is `("time", 2)`). 0 to 6 digits are held so: 6 is
/// said back as it was written (Rails writes it, and reads a plain TIMESTAMP as another type). None for any other name.
pub fn places(held: &str) -> Option<(&str, u32)> {
    let (word, rest) = held.split_once('(')?;
    let p: u32 = rest.strip_suffix(')')?.parse().ok()?;
    let word = match word {
        "timestamp" | "timestamptz" | "time" => word,
        _ => return None,
    };
    (p <= 6).then_some((word, p))
}

/// The word `places` says for a column stored as `t` (a TIMESTAMP is kept in microseconds): None for no moment.
pub fn moment(t: &DataType) -> Option<&'static str> {
    use datafusion::arrow::datatypes::TimeUnit;
    match t {
        DataType::Timestamp(TimeUnit::Microsecond, zone) => Some(if zone.is_some() { "timestamptz" } else { "timestamp" }),
        DataType::Time64(_) => Some("time"),
        _ => None,
    }
}

/// The DECIMAL of scale 0 that holds every value of `t`, a DECIMAL of a negative scale: files, and other databases, have no such
/// scale. None for any other type.
pub fn whole_type(t: &DataType) -> Option<DataType> {
    let (DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = t else { return None };
    let digits = u32::from(*p) + u32::from(s.unsigned_abs());
    (*s < 0).then(|| if digits <= 38 { DataType::Decimal128(digits as u8, 0) } else { DataType::Decimal256(digits.min(76) as u8, 0) })
}

/// The digits past the second a column held so rounds its values to as they are written. None where nothing is rounded: a
/// timestamp of 6 digits is kept in microseconds, which hold no more (a TIME is kept in nanoseconds), and any other type.
pub fn rounded_to(held: &str) -> Option<u32> { places(held).filter(|&(word, p)| p < 6 || word == "time").map(|(_, p)| p) }

/// The most characters a `varchar(n)` column's values have (its held type's `n`), or None for any other type: the one place that
/// reads a length, which the rules over a column's values and a table's entry (`TableMeta::held_to`) both use.
pub fn length(t: &str) -> Option<usize> {
    t.strip_prefix("varchar(")?.strip_suffix(')')?.parse().ok()
}

/// What lays the one names over DataFusion's tables of columns.
#[derive(Debug)]
pub struct SqlNames;

impl AnalyzerRule for SqlNames {
    fn name(&self) -> &str { "pondra_sql_names" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(|p| match p {
            LogicalPlan::DescribeTable(d) => described(&d).map(|rows| Transformed::yes(rows.unwrap_or(LogicalPlan::DescribeTable(d)))),
            LogicalPlan::TableScan(s) if s.table_name.schema() == Some("information_schema") && s.table_name.table() == "columns" => {
                let scan = LogicalPlan::TableScan(s);
                let exprs = scan.schema().columns().into_iter().map(|c| match c.name.as_str() {
                    "data_type" => NAMED.call(vec![Expr::Column(c.clone())]).alias_qualified(c.relation.clone(), "data_type"),
                    _ => Expr::Column(c),
                });
                Ok(Transformed::yes(LogicalPlanBuilder::from(scan).project(exprs)?.build()?))
            }
            p => Ok(Transformed::no(p)),
        })
        .data()
    }
}

/// A `DESCRIBE`'s rows as DataFusion's are (a column's name, its type, `YES` or `NO`), each type by its `name`. None for
/// a table of no columns (no rows to write: DataFusion's own answer, which has none either).
fn described(d: &DescribeTable) -> Result<Option<LogicalPlan>> {
    if d.schema.fields().is_empty() {
        return Ok(None);
    }
    let rows = d.schema.fields().iter().map(|f| vec![lit(f.name().as_str()), lit(name(f.data_type())), lit(if f.is_nullable() { "YES" } else { "NO" })]).collect();
    let values = LogicalPlanBuilder::values(rows)?.build()?;
    let names = d.output_schema.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let exprs = values.schema().columns().into_iter().zip(names).map(|(c, n)| Expr::Column(Column::from_name(c.name)).alias(n));
    Ok(Some(LogicalPlanBuilder::from(values).project(exprs)?.build()?))
}

/// `information_schema.columns`' `data_type` (Arrow's text, as DataFusion writes it) by its `name` (`named`).
static NAMED: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(datafusion::logical_expr::create_udf("pondra_sql_type", vec![DataType::Utf8], DataType::Utf8, Volatility::Immutable, Arc::new(|args: &[ColumnarValue]| {
        Ok(match &args[0] {
            ColumnarValue::Scalar(s) => ColumnarValue::Scalar(ScalarValue::Utf8(match s {
                ScalarValue::Utf8(t) | ScalarValue::Utf8View(t) | ScalarValue::LargeUtf8(t) => t.as_deref().map(named),
                _ => None,
            })),
            ColumnarValue::Array(a) => {
                let a = datafusion::arrow::compute::cast(a, &DataType::Utf8)?;
                ColumnarValue::Array(Arc::new(a.as_string::<i32>().iter().map(|t| t.map(named)).collect::<StringArray>()) as ArrayRef)
            }
        })
    })))
});

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, IntervalUnit, TimeUnit};

    /// The Postgres door's oids are each type's row's: a type Postgres lacks goes as the one that holds its values, a list as
    /// its items' array, and what no Postgres type holds as a varchar.
    #[test]
    fn each_type_is_sent_as_its_rows_oid() {
        use DataType as D;
        let list = |t: D| D::List(Arc::new(Field::new_list_field(t, true)));
        let row = || D::Struct(vec![Field::new("a", D::Int32, true)].into());
        for (t, oid) in [
            (D::Boolean, 16), (D::Int8, 21), (D::Int16, 21), (D::UInt8, 21), (D::Int32, 23), (D::UInt16, 23), (D::Int64, 20), (D::UInt64, 1700),
            (D::UInt32, 26), (D::Float16, 700), (D::Float32, 700), (D::Float64, 701), (D::Decimal128(10, 2), 1700), (D::Utf8View, 25),
            (D::Binary, 17), (D::FixedSizeBinary(16), 17), (D::FixedSizeBinary(INET_BYTES), 869), (D::Date32, 1082), (D::Time64(TimeUnit::Microsecond), 1083),
            (D::Timestamp(TimeUnit::Microsecond, None), 1114), (D::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), 1184),
            (D::Interval(IntervalUnit::MonthDayNano), 1186), (D::Duration(TimeUnit::Second), 1186), (list(D::Int64), 1016), (list(D::Utf8), 1009),
            (row(), 1043), (D::Null, 25), (D::Dictionary(Box::new(D::Int32), Box::new(D::Utf8)), 25), (D::Decimal64(10, 2), 1700),
            (list(D::Date32), 1182), (list(D::Decimal128(10, 2)), 1231), (list(D::UInt64), 1231), (list(D::Time64(TimeUnit::Nanosecond)), 1183),
            (list(D::Timestamp(TimeUnit::Microsecond, None)), 1115), (list(D::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))), 1185),
            (list(D::Interval(IntervalUnit::MonthDayNano)), 1187), (list(D::Binary), 1001), (list(D::Null), 1009),
            (D::FixedSizeList(Arc::new(Field::new_list_field(D::Float32, true)), 3), 1021),
            (list(D::FixedSizeList(Arc::new(Field::new_list_field(D::Float32, true)), 3)), 1021), (list(list(D::Int32)), 1043), (list(row()), 1043),
        ] {
            assert_eq!(pg_of(&t).0, oid, "{t}");
        }
        assert_eq!(pg_of(&D::Decimal128(10, 2)), (1700, (10 << 16 | 2) + 4));
        assert_eq!(type_of(&D::Float64), "double precision");
        assert_eq!(type_of(&D::Null), "unknown");
        assert_eq!(type_of(&list(D::Date32)), "date[]");
    }

    /// One name for each type: Postgres's, as `format_type` writes it, or DuckDB's or pgvector's for one Postgres lacks.
    #[test]
    fn a_type_has_one_name() {
        use DataType as D;
        let field = |n: &str, t: D| Arc::new(Field::new(n, t, true));
        for (t, name_) in [
            (D::Int32, "integer"),
            (D::Float64, "double precision"),
            (D::Utf8View, "text"),
            (D::Dictionary(Box::new(D::Int32), Box::new(D::Utf8)), "text"),
            (D::Decimal128(10, 2), "numeric(10,2)"),
            (D::Binary, "bytea"),
            (D::UInt8, "utinyint"),
            (D::Timestamp(TimeUnit::Microsecond, None), "timestamp without time zone"),
            (D::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), "timestamp(3) with time zone"),
            (D::Time64(TimeUnit::Nanosecond), "time without time zone"),
            (D::Time64(TimeUnit::Microsecond), "time(6) without time zone"),
            (D::Timestamp(TimeUnit::Nanosecond, None), "timestamp(9) without time zone"),
            (D::LargeList(field("item", D::Int64)), "bigint[]"),
            (D::FixedSizeList(field("item", D::Int32), 3), "integer[3]"),
            (D::FixedSizeList(field("item", D::Float32), 3), "vector(3)"),
            (D::Struct(vec![field("a", D::Int32), field("Big name", D::Utf8)].into()), "struct(a integer, \"Big name\" text)"),
            (D::Map(Arc::new(Field::new("entries", D::Struct(vec![Field::new("key", D::Utf8, false), Field::new("value", D::Int64, true)].into()), false)), false), "map(text, bigint)"),
            (D::Null, "unknown"),
        ] {
            assert_eq!(name(&t), name_, "{t}");
        }
        assert_eq!(named("Decimal128(10, 2)"), "numeric(10,2)");
        assert_eq!(named("Int64[]"), "bigint[]");
        assert_eq!(named("integer"), "integer", "a name read twice reads the same");
        // (each row once)
        let mut said: Vec<&str> = NAMES.iter().map(|n| n.name).collect();
        said.sort();
        said.dedup();
        assert_eq!(said.len(), NAMES.len(), "a name names two rows");
        // (Postgres's own rows, first, are its catalog's words)
        let postgres = NAMES.iter().take_while(|n| n.name != "tinyint").collect::<Vec<_>>();
        assert_eq!(postgres.len(), 15);
        for n in postgres {
            assert_eq!(format_type(n.oid, -1).as_deref(), Some(n.name), "{}", n.name);
        }
    }

    /// A held type is named by `format_type`'s words: `varchar(n)` as `character varying(n)`, the column types by their names.
    #[test]
    fn a_held_type_has_postgres_s_name() {
        for (held, named) in [("varchar(3)", "character varying(3)"), ("uuid", "uuid"), ("json", "json"), ("jsonb", "jsonb"), ("inet", "inet"), ("file", "file")] {
            assert_eq!(declared(held), named, "{held}");
        }
        for (held, named) in [("timestamp(3)", "timestamp(3) without time zone"), ("timestamptz(2)", "timestamp(2) with time zone"), ("time(2)", "time(2) without time zone"), ("timestamp(0)", "timestamp(0) without time zone")] {
            assert_eq!(declared(held), named, "{held}");
        }
    }

    /// A moment's held type reads as its word and digits, and a name that isn't a moment's has none.
    #[test]
    fn a_moment_is_held_with_its_places() {
        assert_eq!(places("timestamp(3)"), Some(("timestamp", 3)));
        assert_eq!(places("timestamptz(2)"), Some(("timestamptz", 2)));
        assert_eq!(places("time(2)"), Some(("time", 2)));
        assert_eq!(places("timestamp(0)"), Some(("timestamp", 0)));
        assert_eq!(places("time(5)"), Some(("time", 5)));
        assert_eq!(places("timestamp(6)"), Some(("timestamp", 6)));
        assert_eq!(["timestamp(6)", "timestamptz(6)", "time(6)", "timestamp(3)"].map(rounded_to), [None, None, Some(6), Some(3)], "a timestamp's storage is its six digits");
        assert_eq!(places("timestamp(9)"), None, "nanoseconds are a type of their own");
        assert_eq!(places("timestamp"), None);
        assert_eq!(places("varchar(3)"), None);
        assert_eq!(places("timestamp(x)"), None);
        assert_eq!(places("timestamp(3"), None);
        assert_eq!(places("date(3)"), None);
    }
}
