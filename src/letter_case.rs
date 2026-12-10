//! `upper`, `lower` and `initcap` that map each character on its own, as Postgres and DuckDB do: `upper('straße')` is `STRAßE`,
//! `lower('İ')` is `i`, and `upper('ﬁ')` stays `ﬁ` (DataFusion's full Unicode mapping would expand them). ASCII text goes through
//! DataFusion's own kernels. Spark SQL keeps the full mapping, under the names `spark_upper`, `spark_lower` and `spark_initcap`.
use datafusion::arrow::array::{ArrayRef, AsArray, LargeStringArray, StringArray, StringViewArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Which of the three case functions a wrapper is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Upper,
    Lower,
    Initcap,
}

impl Kind {
    /// `s` mapped by this function's rule.
    fn apply(self, s: &str) -> String {
        match self {
            Kind::Upper => upper_text(s),
            Kind::Lower => lower_text(s),
            Kind::Initcap => initcap_text(s),
        }
    }
}

/// `s` with each character upper-cased on its own (a character whose upper case is more than one character stays as it is).
pub fn upper_text(s: &str) -> String {
    if s.is_ascii() {
        return s.to_ascii_uppercase();
    }
    s.chars().map(simple_upper).collect()
}

/// `s` with each character lower-cased on its own (`İ` becomes `i`, and a character whose lower case is more than one
/// character stays as it is).
pub fn lower_text(s: &str) -> String {
    if s.is_ascii() {
        return s.to_ascii_lowercase();
    }
    s.chars().map(simple_lower).collect()
}

/// `s` with each word's first letter upper-cased and the rest lower-cased, as Postgres's `initcap`: a character right after
/// an alphanumeric one is lower-cased, and any other is upper-cased.
pub fn initcap_text(s: &str) -> String {
    let ascii = s.is_ascii();
    let mut out = String::with_capacity(s.len());
    let mut after_alnum = false;
    for c in s.chars() {
        let mapped = match (after_alnum, ascii) {
            (true, true) => c.to_ascii_lowercase(),
            (true, false) => simple_lower(c),
            (false, true) => c.to_ascii_uppercase(),
            (false, false) => simple_upper(c),
        };
        out.push(mapped);
        after_alnum = c.is_alphanumeric();
    }
    out
}

/// `c` upper-cased when that is one character, else `c` itself.
fn simple_upper(c: char) -> char {
    let mut up = c.to_uppercase();
    match (up.next(), up.next()) {
        (Some(u), None) => u,
        _ => c,
    }
}

/// `c` lower-cased when that is one character, else `c` itself (`İ` is `i`).
fn simple_lower(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    let mut low = c.to_lowercase();
    match (low.next(), low.next()) {
        (Some(l), None) => l,
        _ => c,
    }
}

/// Whether one argument holds only ASCII text (a NULL, or a value that isn't text, counts as ASCII).
fn is_ascii_arg(a: &ColumnarValue) -> bool {
    match a {
        ColumnarValue::Scalar(v) => match v {
            ScalarValue::Utf8(s) | ScalarValue::LargeUtf8(s) | ScalarValue::Utf8View(s) => s.as_deref().is_none_or(|t| t.is_ascii()),
            _ => true,
        },
        ColumnarValue::Array(arr) => match arr.data_type() {
            DataType::Utf8 => arr.as_string::<i32>().iter().flatten().all(|t| t.is_ascii()),
            DataType::LargeUtf8 => arr.as_string::<i64>().iter().flatten().all(|t| t.is_ascii()),
            DataType::Utf8View => arr.as_string_view().iter().flatten().all(|t| t.is_ascii()),
            _ => true,
        },
    }
}

/// One of DataFusion's `upper`, `lower` or `initcap`, mapping each letter on its own. Its name and aliases are the inner
/// function's; an all-ASCII argument goes to the inner function unchanged.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Case {
    inner: Arc<ScalarUDF>,
    kind: Kind,
}

impl ScalarUDFImpl for Case {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &Signature { self.inner.signature() }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.inner.coerce_types(types) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { self.inner.return_field_from_args(args) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let text = matches!(args.args.first().map(|a| a.data_type()), Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
        if args.args.len() != 1 || !text || args.args.iter().all(is_ascii_arg) {
            return self.inner.invoke_with_args(args);
        }
        let ret = args.return_field.data_type().clone();
        let kind = self.kind;
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(v) => {
                let mapped = match v {
                    ScalarValue::Utf8(s) => ScalarValue::Utf8(s.as_deref().map(|t| kind.apply(t))),
                    ScalarValue::LargeUtf8(s) => ScalarValue::LargeUtf8(s.as_deref().map(|t| kind.apply(t))),
                    ScalarValue::Utf8View(s) => ScalarValue::Utf8View(s.as_deref().map(|t| kind.apply(t))),
                    other => other.clone(),
                };
                ColumnarValue::Scalar(mapped.cast_to(&ret)?)
            }
            ColumnarValue::Array(arr) => {
                let mapped: ArrayRef = match arr.data_type() {
                    DataType::LargeUtf8 => Arc::new(arr.as_string::<i64>().iter().map(|s| s.map(|t| kind.apply(t))).collect::<LargeStringArray>()) as ArrayRef,
                    DataType::Utf8View => Arc::new(arr.as_string_view().iter().map(|s| s.map(|t| kind.apply(t))).collect::<StringViewArray>()) as ArrayRef,
                    _ => Arc::new(arr.as_string::<i32>().iter().map(|s| s.map(|t| kind.apply(t))).collect::<StringArray>()) as ArrayRef,
                };
                ColumnarValue::Array(if mapped.data_type() == &ret { mapped } else { cast(&mapped, &ret)? })
            }
        })
    }
}

/// Registers `upper`, `lower` and `initcap` in `ctx`, each wrapped so that it maps each letter on its own.
pub fn register(ctx: &SessionContext) {
    for (name, kind) in [("upper", Kind::Upper), ("lower", Kind::Lower), ("initcap", Kind::Initcap)] {
        if let Ok(inner) = ctx.udf(name) {
            ctx.register_udf(ScalarUDF::new_from_impl(Case { inner, kind }));
        }
    }
}

/// DataFusion's own `upper`, `lower` and `initcap` under the names `spark_upper`, `spark_lower` and `spark_initcap` (no
/// aliases), Spark SQL's: Java's full Unicode mapping (`spark_upper('straße')` is `STRASSE`).
#[cfg(feature = "spark")]
pub fn originals() -> [ScalarUDF; 3] {
    use crate::duck_lists::alone;
    use datafusion::functions::{string, unicode};
    [alone(string::upper(), "spark_upper"), alone(string::lower(), "spark_lower"), alone(unicode::initcap(), "spark_initcap")]
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    #[test]
    fn each_letter_maps_on_its_own() {
        // (Postgres's answers for the table's rows)
        assert_eq!(upper_text("straße"), "STRAßE");
        assert_eq!(lower_text("İ"), "i");
        assert_eq!(upper_text("ŉ"), "ŉ");
        assert_eq!(lower_text("ΑΣ"), "ασ");
        assert_eq!(upper_text("ﬁ"), "ﬁ");
        assert_eq!(initcap_text("ßa"), "ßa");
        assert_eq!(upper_text("é"), "É");
        assert_eq!(lower_text("ẞ"), "ß");
        assert_eq!(lower_text("ÀÉ"), "àé");
        assert_eq!(initcap_text("hello WORLD-foo 1st"), "Hello World-Foo 1st");
        assert_eq!(initcap_text("élan vital"), "Élan Vital");
        assert_eq!(upper_text(""), "");
        assert_eq!(lower_text(""), "");
        assert_eq!(initcap_text(""), "");
        assert_eq!(upper_text("abc 123"), "ABC 123");
        assert_eq!(lower_text("MiXeD 123"), "mixed 123");
        assert_eq!(initcap_text("hello WORLD"), "Hello World");
    }

    /// The text of each row of `sql`'s first column, a NULL as `None`.
    async fn column(ctx: &SessionContext, sql: &str) -> Result<Vec<Option<String>>> {
        let mut out = Vec::new();
        for b in ctx.sql(sql).await?.collect().await? {
            let col = b.column(0);
            for row in 0..b.num_rows() {
                out.push(if col.is_null(row) { None } else { Some(array_value_to_string(col, row)?) });
            }
        }
        Ok(out)
    }

    #[tokio::test]
    async fn a_session_maps_each_letter() -> Result<()> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        assert_eq!(column(&ctx, "SELECT upper('straße')").await?, vec![Some("STRAßE".to_string())]);
        assert_eq!(column(&ctx, "SELECT lower('ΑΣ')").await?, vec![Some("ασ".to_string())]);
        assert_eq!(column(&ctx, "SELECT initcap('ßa')").await?, vec![Some("ßa".to_string())]);
        assert_eq!(
            column(&ctx, "SELECT upper(x) FROM (VALUES ('a'), ('ß'), (NULL)) v(x)").await?,
            vec![Some("A".to_string()), Some("ß".to_string()), None]
        );
        assert_eq!(column(&ctx, "SELECT upper(arrow_cast('straße', 'Utf8View'))").await?, vec![Some("STRAßE".to_string())]);
        assert_eq!(column(&ctx, "SELECT arrow_typeof(upper(arrow_cast('ß', 'LargeUtf8')))").await?, vec![Some("LargeUtf8".to_string())]);
        Ok(())
    }
}
