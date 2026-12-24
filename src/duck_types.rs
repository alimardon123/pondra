//! DuckDB's functions that are scalar functions of their own (`register`): `typeof(x)`, the name of a value's type as DuckDB
//! writes it (`duck_name`), and `strip_accents(s)` and `nfc_normalize(s)`, the text in Unicode's NFD without its combining
//! marks, and in NFC. Each is NULL for a NULL.
use crate::answer::cast_name;
use datafusion::arrow::array::{AsArray, StringArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use pondra_base::columnar;
use std::sync::Arc;
use unicode_normalization::char::is_combining_mark;
use unicode_normalization::UnicodeNormalization;

/// The functions of this module, in a session.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(TypeOf(Signature::any(1, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(StripAccents(Signature::string(1, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(NfcNormalize(Signature::string(1, Volatility::Immutable))));
}

/// `typeof(x)`: the name of `x`'s type, the same in every row (a scalar where `x` is one).
#[derive(Debug, PartialEq, Eq, Hash)]
struct TypeOf(Signature);

impl ScalarUDFImpl for TypeOf {
    fn name(&self) -> &str { "typeof" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [x] = &args.args[..] else { return exec_err!("typeof takes one value") };
        let name = Some(duck_name(&x.data_type()));
        columnar::answered(args, |args| Ok(ScalarValue::Utf8(name).to_array_of_size(args.number_rows)?))
    }
}

/// `strip_accents(s)`: `s` in NFD, its combining marks left out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct StripAccents(Signature);

impl ScalarUDFImpl for StripAccents {
    fn name(&self) -> &str { "strip_accents" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { each_text(args, strip_accents) }
}

/// `nfc_normalize(s)`: `s` in NFC.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NfcNormalize(Signature);

impl ScalarUDFImpl for NfcNormalize {
    fn name(&self) -> &str { "nfc_normalize" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { each_text(args, nfc) }
}

/// `f` of each text of the one argument, NULL where the text is; a scalar where the argument is one.
fn each_text(args: ScalarFunctionArgs, f: fn(&str) -> String) -> Result<ColumnarValue> {
    columnar::answered(args, |args| {
        let [s] = &args.args[..] else { return exec_err!("this function takes one string") };
        let array = s.cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?;
        let out: StringArray = array.as_string::<i32>().iter().map(|text| text.map(f)).collect();
        Ok(Arc::new(out))
    })
}

/// `s` with its accents taken off: each letter with a mark is its base letter (`é` is `e`, `Å` is `A`).
fn strip_accents(s: &str) -> String { s.nfd().filter(|c| !is_combining_mark(*c)).collect() }

/// `s` composed (`e` and a combining acute are `é`).
fn nfc(s: &str) -> String { s.nfc().collect() }

/// The name DuckDB gives an Arrow type, for `typeof`, DuckDB's function: DuckDB's words, not the one name every door gives
/// a column's type (`type_names::name`), on purpose: Postgres has no `typeof`, so it answers as DuckDB's does (D1), and a
/// ported `typeof(x) = 'VARCHAR'` answers as it did. `cast_name`'s upper-case words, where DuckDB writes it another way
/// (INTEGER for INT, BLOB for BYTEA, `DECIMAL(10,2)` with no space, the unsigned integers and the second,
/// millisecond and nanosecond timestamps by their own names, `"NULL"` for the untyped NULL, `STRUCT(a INTEGER)` in
/// parentheses), and the same inside a list, a struct or a map. The one word that differs: a REAL is `REAL` here, not DuckDB's
/// `FLOAT`, since FLOAT is Postgres's DOUBLE in Pondra, so a `typeof` that said FLOAT would name a DOUBLE.
fn duck_name(t: &DataType) -> String {
    match t {
        DataType::Null => "\"NULL\"".to_string(),
        DataType::Int32 => "INTEGER".to_string(),
        DataType::UInt8 => "UTINYINT".to_string(),
        DataType::UInt16 => "USMALLINT".to_string(),
        DataType::UInt32 => "UINTEGER".to_string(),
        DataType::UInt64 => "UBIGINT".to_string(),
        DataType::Float16 | DataType::Float32 => "REAL".to_string(),
        DataType::FixedSizeBinary(crate::type_names::INET_BYTES) => "INET".to_string(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => "BLOB".to_string(),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("DECIMAL({p},{s})"),
        DataType::Timestamp(unit, None) => match unit {
            TimeUnit::Second => "TIMESTAMP_S".to_string(),
            TimeUnit::Millisecond => "TIMESTAMP_MS".to_string(),
            TimeUnit::Microsecond => "TIMESTAMP".to_string(),
            TimeUnit::Nanosecond => "TIMESTAMP_NS".to_string(),
        },
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP WITH TIME ZONE".to_string(), // (DuckDB's one, in microseconds)
        DataType::List(f) | DataType::LargeList(f) => format!("{}[]", duck_name(f.data_type())),
        DataType::Struct(fields) => {
            let named = |n: &str| if crate::text::plain(n) { n.to_string() } else { format!("\"{}\"", n.replace('"', "\"\"")) };
            let fields: Vec<String> = fields.iter().map(|f| format!("{} {}", named(f.name()), duck_name(f.data_type()))).collect();
            format!("STRUCT({})", fields.join(", "))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!("MAP({}, {})", duck_name(kv[0].data_type()), duck_name(kv[1].data_type())),
            _ => cast_name(t),
        },
        _ => cast_name(t),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// The one answer of `sql` as text, None where it is NULL, or the error's words.
    async fn text(sql: &str) -> Option<String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = match crate::engine::sql(&ctx, sql).await {
            Ok(df) => df.collect().await.map_err(anyhow::Error::from),
            Err(e) => Err(e),
        };
        let batches = match batches {
            Ok(b) => b,
            Err(e) => return Some(format!("error: {e}")),
        };
        let column = batches[0].column(0).as_string::<i32>();
        (!column.is_null(0)).then(|| column.value(0).to_string())
    }

    #[tokio::test]
    async fn typeof_names_a_type_as_duckdb_does() {
        // (each answer DuckDB 2.0 gives for `typeof(CAST(1 AS …))`; Pondra's literal 1 is a BIGINT, so a cast says it)
        let cases = [
            ("TINYINT", "CAST(1 AS TINYINT)"),
            ("SMALLINT", "CAST(1 AS SMALLINT)"),
            ("INTEGER", "CAST(1 AS INTEGER)"),
            ("BIGINT", "CAST(1 AS BIGINT)"),
            ("REAL", "CAST(1 AS REAL)"),
            ("DOUBLE", "CAST(1 AS FLOAT)"),
            ("DOUBLE", "CAST(1 AS DOUBLE)"),
            ("DECIMAL(10,2)", "CAST(1 AS DECIMAL(10,2))"),
            ("VARCHAR", "CAST('a' AS VARCHAR)"),
            ("BOOLEAN", "CAST(true AS BOOLEAN)"),
            ("DATE", "CAST('2020-01-01' AS DATE)"),
            ("TIMESTAMP", "to_timestamp_micros(1577836800000000)"), // (Pondra's TIMESTAMP; a bare session's CAST is DataFusion's, in ns)
            ("TIMESTAMP_NS", "to_timestamp_nanos(0)"),
            ("TIMESTAMP WITH TIME ZONE", "arrow_cast(0, 'Timestamp(Microsecond, Some(\"UTC\"))')"), // (a bare session's TIMESTAMPTZ has no zone)
            ("TIME", "CAST('10:00' AS TIME)"),
            ("INTERVAL", "INTERVAL '1' DAY"),
            ("BLOB", "CAST('a' AS BYTEA)"), // (the front writes BLOB as BYTEA)
            ("INTEGER[]", "CAST([1] AS INTEGER[])"),
            ("INTEGER[][]", "CAST([[1]] AS INTEGER[][])"),
            ("MAP(VARCHAR, INTEGER)", "map(['a'], [CAST(1 AS INTEGER)])"),
            ("STRUCT(a INTEGER, b VARCHAR)", "named_struct('a', CAST(1 AS INTEGER), 'b', CAST('x' AS VARCHAR))"),
            ("\"NULL\"", "NULL"),
            ("INTEGER", "CAST(NULL AS INTEGER)"),
        ];
        let mut wrong = Vec::new();
        for (want, value) in cases {
            let got = text(&format!("SELECT typeof({value})")).await;
            if got.as_deref() != Some(want) {
                wrong.push(format!("typeof({value}): {got:?}, not {want}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        assert_eq!(text("SELECT typeof(1)").await.as_deref(), Some("BIGINT"), "a literal's type is Pondra's");
    }

    #[tokio::test]
    async fn strip_accents_and_nfc_normalize_as_duckdb_do() {
        assert_eq!(text("SELECT strip_accents('Ångström façade')").await.as_deref(), Some("Angstrom facade"));
        assert_eq!(text("SELECT strip_accents('éàü')").await.as_deref(), Some("eau"));
        assert_eq!(text("SELECT strip_accents(NULL)").await, None);
        assert_eq!(text("SELECT nfc_normalize('e\u{301}')").await.as_deref(), Some("\u{e9}"));
        assert_eq!(text("SELECT nfc_normalize(NULL)").await, None);
    }
}
