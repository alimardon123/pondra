//! Spark's functions in every session (the `spark` extension's function set), beside the Spark SQL it reads
//! (`sparksql.rs`, a language of the registry's).
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::IntervalUnit;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Spark's functions whose names DataFusion doesn't have (`format_string`, `pmod`, `parse_url`,
/// `sha2`, `collect_list`, …: PySpark's vocabulary in SQL), in every session, as an extension. Where both have a name,
/// DataFusion's stays, so no answer changes, and Spark's is there under a name of its own (`spark_floor`):
/// `spark_sql('…')` calls it where Spark SQL names `floor`. First in the build's list (`crate::built_in`), so where a
/// function of Pondra's has a name only Spark's has too, Pondra's is added after it and stays.
pub static SPARK: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "spark",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::engine::Functions>().add("spark", add);
        r.section_mut::<crate::passes::Passes>().add(crate::sparksql::pass());
        r.section_mut::<crate::front::Trees>().add(crate::sparksql::tree_pass());
        r.section_mut::<crate::languages::Languages>().add(&crate::sparksql::LANGUAGE);
    },
};

fn add(ctx: SessionContext) -> SessionContext {
    let more = spark_functions();
    more.scalar.iter().chain(&more.shared).for_each(|f| { ctx.register_udf(f.clone()); });
    more.aggregate.iter().for_each(|f| { ctx.register_udaf(f.clone()); });
    ctx.register_udf(crate::divide::spark().as_ref().clone()); // (Spark SQL's `/`, as the turn writes it)
    ctx.register_udf(ScalarUDF::new_from_impl(TypeOf { signature: Signature::any(1, Volatility::Immutable) }));
    FIELDS.iter().for_each(|&(name, field)| ctx.register_udf(ScalarUDF::new_from_impl(DateField::new(name, field))));
    ctx.register_udf(ScalarUDF::new_from_impl(Mask::new()));
    [false, true].into_iter().for_each(|lenient| ctx.register_udf(ScalarUDF::new_from_impl(ToBinary::new(lenient))));
    ["spark_try_element_at", "spark_element_at"].into_iter().for_each(|name| ctx.register_udf(ScalarUDF::new_from_impl(TryElementAt::new(name))));
    AFFIXES.iter().for_each(|&name| ctx.register_udf(ScalarUDF::new_from_impl(Affix::new(name))));
    ctx
}

pub struct Spark {
    scalar: Vec<datafusion::logical_expr::ScalarUDF>,
    aggregate: Vec<datafusion::logical_expr::AggregateUDF>,
    shared: Vec<datafusion::logical_expr::ScalarUDF>, // (Spark's of the names both have, renamed)
    pub names: std::collections::HashMap<String, String>, // a name both have (or its alias) → Spark's here
}

static FUNCTIONS: std::sync::OnceLock<Spark> = std::sync::OnceLock::new();

/// Spark's functions as every session has them, worked out once against DataFusion's names alone (a session with
/// nothing added), wherever Spark's set is in the build's list.
pub fn spark_functions() -> &'static Spark {
    FUNCTIONS.get_or_init(|| spark_of(&SessionContext::new()))
}

fn spark_of(ctx: &SessionContext) -> Spark {
    use datafusion::execution::FunctionRegistry;
    let new = |name: &str, aliases: &[String]| std::iter::once(name).chain(aliases.iter().map(String::as_str)).all(|n| ctx.udf(n).is_err() && ctx.udaf(n).is_err() && ctx.udwf(n).is_err());
    let (scalar, shared): (Vec<_>, Vec<_>) = datafusion_spark::all_default_scalar_functions().into_iter().partition(|f| new(f.name(), f.aliases()));
    let aggregate = datafusion_spark::all_default_aggregate_functions().into_iter().filter(|f| new(f.name(), f.aliases()));
    let mut names: std::collections::HashMap<String, String> = shared.iter().flat_map(|f| std::iter::once(f.name().to_string()).chain(f.aliases().iter().cloned()).map(|n| (n, format!("spark_{}", f.name())))).collect();
    names.insert("typeof".into(), TYPEOF.into()); // (Spark SQL's typeof is Spark's own: `TypeOf`)
    names.extend(FIELDS.iter().map(|(name, _)| (name.to_string(), format!("spark_{name}")))); // (and its date fields: `DateField`)
    names.extend(["mask", "to_binary", "try_to_binary", "try_element_at", "element_at"].into_iter().chain(AFFIXES).map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `Mask`, `ToBinary`, `TryElementAt`, `Affix`)
    Spark {
        scalar: scalar.iter().map(|f| f.as_ref().clone()).collect(),
        aggregate: aggregate.map(|f| f.as_ref().clone()).collect(),
        shared: shared.iter().map(renamed).collect(),
        names,
    }
}

/// Spark's version of a function DataFusion has too, under a name of its own (`spark_floor`):
/// everything as Spark's, but the name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Renamed {
    name: String,
    inner: Arc<ScalarUDF>,
}

fn renamed(f: &Arc<ScalarUDF>) -> ScalarUDF {
    ScalarUDF::new_from_impl(Renamed { name: format!("spark_{}", f.name()), inner: f.clone() })
}

impl ScalarUDFImpl for Renamed {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        self.inner.return_type(types)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::common::Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        self.inner.coerce_types(types)
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }
    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }
    fn output_ordering(&self, inputs: &[ExprProperties]) -> datafusion::common::Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let f = Arc::new(self.inner.inner().with_updated_config(config)?);
        Some(ScalarUDF::new_from_impl(Renamed { name: self.name.clone(), inner: f }))
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Spark's `typeof`, as `spark_typeof` (Pondra's own SQL keeps the name `typeof` free): the name Spark gives the type of
/// what it is given (`int`, `string`, `array<bigint>`, `decimal(10,2)`), the type and not the value, so a NULL in an `int`
/// column is `int`. Spark SQL's `typeof` is this one (`Spark::names`), and so is `pondra.spark`'s `F.typeof`.
const TYPEOF: &str = "spark_typeof";

#[derive(Debug, PartialEq, Eq, Hash)]
struct TypeOf {
    signature: Signature,
}

impl ScalarUDFImpl for TypeOf {
    fn name(&self) -> &str {
        TYPEOF
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let name = spark_type(args.arg_fields[0].data_type());
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))),
            ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(StringArray::from(vec![name; args.number_rows]))),
        })
    }
}

/// Spark's functions of a date's fields, each by Spark's name (`year(d)`, `quarter(d)`), and the field of Spark's
/// `date_part` it is; `dayname` is the day's short name (`Wed`).
const FIELDS: &[(&str, &str)] = &[
    ("year", "year"), ("quarter", "quarter"), ("month", "month"), ("day", "day"), ("dayofmonth", "day"), ("dayofyear", "doy"),
    ("weekofyear", "week"), ("dayofweek", "dayofweek"), ("dayname", "dayname"),
];

/// Spark's function of a date's field (`FIELDS`), as `spark_<name>` (Pondra's own SQL keeps the names free): of a date,
/// a timestamp or text of one, as Spark reads text as a date, Spark's `date_part` of its field (an `int`; Sunday is
/// day 1 of a week, and a week is ISO's), and `dayname` the day's short name. Spark SQL's `year` is this
/// (`Spark::names`), and so is `pondra.spark`'s `F.year`: one definition, Spark's `date_part`'s.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateField {
    name: String,
    field: &'static str,
    signature: Signature,
}

impl DateField {
    fn new(name: &str, field: &'static str) -> DateField {
        DateField { name: format!("spark_{name}"), field, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for DateField {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        use DataType::*;
        let name = &self.name["spark_".len()..];
        match types {
            [Date32 | Date64 | Timestamp(..)] => Ok(types.to_vec()),
            [Utf8 | LargeUtf8 | Utf8View | Null] => Ok(vec![Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)]), // (text: Spark reads it as a date or a timestamp)
            [t] => datafusion::common::plan_err!("{name}({}): Spark's {name} takes a date, a timestamp or text of one", spark_type(t)),
            _ => datafusion::common::plan_err!("{name} takes one argument, a date: {name}(d)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(if self.field == "dayname" { DataType::Utf8 } else { DataType::Int32 })
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        datafusion::common::internal_err!("{} runs as Spark's date_part, which it is simplified to", self.name)
    }
    fn simplify(&self, args: Vec<Expr>, _: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        use datafusion::logical_expr::{cast, expr::ScalarFunction, lit};
        let [d] = <[Expr; 1]>::try_from(args).map_err(|_| datafusion::common::DataFusionError::Plan(format!("{} takes one argument", self.name)))?;
        let call = |f: Arc<ScalarUDF>, args: Vec<Expr>| Expr::ScalarFunction(ScalarFunction::new_udf(f, args));
        Ok(ExprSimplifyResult::Simplified(match self.field {
            "dayname" => cast(call(datafusion::functions::datetime::to_char(), vec![d, lit("%a")]), DataType::Utf8),
            field => cast(call(datafusion_spark::function::datetime::date_part(), vec![lit(field), d]), DataType::Int32),
        }))
    }
}

/// Spark's `mask(str[, upperChar[, lowerChar[, digitChar[, otherChar]]]])` as `spark_mask` (Pondra's own SQL keeps the name
/// free): each upper-case letter becomes `upperChar` ('X' by default), each lower-case one `lowerChar` ('x'), each digit
/// `digitChar` ('n'), and each other character `otherChar`, which is kept by default. A NULL replacement keeps the characters
/// it stands for, and a NULL string is NULL. A replacement is one character.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Mask {
    signature: Signature,
}

/// `mask`'s replacements for an upper-case letter, a lower-case one, a digit and any other character, when none is given.
const MASK_DEFAULTS: [Option<char>; 4] = [Some('X'), Some('x'), Some('n'), None];

impl Mask {
    fn new() -> Mask {
        Mask { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for Mask {
    fn name(&self) -> &str {
        "spark_mask"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        if !(1..=5).contains(&types.len()) {
            return datafusion::common::plan_err!("mask takes 1 to 5 arguments: mask(str[, upperChar[, lowerChar[, digitChar[, otherChar]]]]), not {}", types.len());
        }
        Ok(vec![DataType::Utf8; types.len()]) // (every argument is text: Spark casts a number to its text)
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray};
        const NAMES: [&str; 4] = ["upperChar", "lowerChar", "digitChar", "otherChar"];
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let texts: Vec<&StringArray> = arrays.iter().map(|a| a.as_string::<i32>()).collect();
        let out = (0..n).map(|r| -> datafusion::common::Result<Option<String>> {
            if texts[0].is_null(r) {
                return Ok(None);
            }
            let mut reps = MASK_DEFAULTS;
            for (k, rep) in reps.iter_mut().enumerate() {
                if let Some(t) = texts.get(k + 1) {
                    *rep = if t.is_null(r) {
                        None // (a NULL replacement keeps the characters it stands for)
                    } else {
                        let mut cs = t.value(r).chars();
                        match (cs.next(), cs.next()) {
                            (Some(c), None) => Some(c),
                            _ => return datafusion::common::exec_err!("mask's {} is one character, not '{}'", NAMES[k], t.value(r)),
                        }
                    };
                }
            }
            let [up, low, dig, other] = reps;
            Ok(Some(texts[0].value(r).chars().map(|c| {
                let picked = if c.is_uppercase() { up } else if c.is_lowercase() { low } else if c.is_numeric() { dig } else { other };
                picked.unwrap_or(c)
            }).collect()))
        }).collect::<datafusion::common::Result<Vec<Option<String>>>>()?;
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// Spark's `to_binary(str[, fmt])` as `spark_to_binary`, and `try_to_binary` as `spark_try_to_binary`: the bytes of a text
/// read in `fmt`, which is 'hex' (the default: an odd number of digits has a 0 before the first, as Spark's `unhex`), 'utf-8'
/// or 'utf8' (the text's own bytes), or 'base64', in any case. Malformed input is an error, or NULL in `try_`; an unknown
/// format is an error in both, and a NULL text or format is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToBinary {
    name: String,
    lenient: bool,
    signature: Signature,
}

impl ToBinary {
    fn new(lenient: bool) -> ToBinary {
        let name = if lenient { "spark_try_to_binary" } else { "spark_to_binary" };
        ToBinary { name: name.into(), lenient, signature: Signature::user_defined(Volatility::Immutable) }
    }
    fn short(&self) -> &str {
        &self.name["spark_".len()..]
    }
}

impl ScalarUDFImpl for ToBinary {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        match types.len() {
            1 | 2 => Ok(vec![DataType::Utf8; types.len()]),
            n => datafusion::common::plan_err!("{0} takes 1 or 2 arguments: {0}(str[, fmt]), not {n}", self.short()),
        }
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Binary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, BinaryBuilder};
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let text = arrays[0].as_string::<i32>();
        let fmts = arrays.get(1).map(|a| a.as_string::<i32>());
        let short = self.short();
        let mut out = BinaryBuilder::new();
        for r in 0..n {
            let raw: &str = match fmts {
                None => "hex",
                Some(f) if f.is_null(r) => {
                    out.append_null();
                    continue;
                }
                Some(f) => f.value(r),
            };
            let kind = raw.to_ascii_lowercase();
            if !matches!(kind.as_str(), "hex" | "utf-8" | "utf8" | "base64") {
                return datafusion::common::exec_err!("{short}: unknown format '{raw}'; it takes 'hex', 'utf-8' or 'base64'");
            }
            if text.is_null(r) {
                out.append_null();
                continue;
            }
            let s = text.value(r);
            let bytes = match kind.as_str() {
                "hex" => unhex(s),
                "base64" => unbase64(s),
                _ => Some(s.as_bytes().to_vec()),
            };
            match bytes {
                Some(b) => out.append_value(b),
                None if self.lenient => out.append_null(),
                None => {
                    let label = if kind == "hex" { "hex" } else { "base64" };
                    return datafusion::common::exec_err!("{short}('{s}', '{raw}'): '{s}' is not valid {label}");
                }
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// Spark's `unhex`: the bytes of digit pairs, with a 0 before an odd count's first digit; None for anything but hex digits.
fn unhex(s: &str) -> Option<Vec<u8>> {
    let digits = if s.len() % 2 == 1 { format!("0{s}") } else { s.to_string() };
    digits.as_bytes().chunks(2).map(|p| Some((((p[0] as char).to_digit(16)? as u8) << 4) | ((p[1] as char).to_digit(16)? as u8))).collect()
}

/// Spark's `unbase64`: the base64 text's bytes, its white space left out; None where it isn't base64.
fn unbase64(s: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    base64::engine::general_purpose::STANDARD.decode(clean).ok()
}

/// Spark's `try_element_at(collection, extraction)` as `spark_try_element_at`: of an array, the element at a 1-based index
/// (a negative one counts from the end), NULL where there is none (0 and out of range); of a map, the value at the key, NULL
/// when the key is absent. Simplified to DataFusion's `array_element`, and of a map to `map_extract` then `array_element`
/// at 1 (which gives NULL for an empty list), as `DateField` is simplified to `date_part`. Spark's `element_at` is the same
/// one as `spark_element_at`, Spark's answer without ANSI (NULL past the end), but for index 0, NULL here where Spark raises.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TryElementAt {
    name: &'static str,
    signature: Signature,
}

impl TryElementAt {
    fn new(name: &'static str) -> TryElementAt {
        TryElementAt { name, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// A map's key and value types, from its entries' struct.
fn map_types(entries: &datafusion::arrow::datatypes::FieldRef) -> Option<(DataType, DataType)> {
    match entries.data_type() {
        DataType::Struct(kv) if kv.len() == 2 => Some((kv[0].data_type().clone(), kv[1].data_type().clone())),
        _ => None,
    }
}

impl ScalarUDFImpl for TryElementAt {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        let short = &self.name["spark_".len()..];
        use DataType::*;
        match types {
            [Null, _] => Ok(vec![Null, Int64]),
            [List(_) | LargeList(_), Null | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64] => Ok(vec![types[0].clone(), Int64]),
            [List(_) | LargeList(_), other] => datafusion::common::plan_err!("{short}(array, index): the index is an integer, not {}", spark_type(other)),
            [Map(entries, _), _] => match map_types(entries) {
                Some((key, _)) => Ok(vec![types[0].clone(), key]),
                None => datafusion::common::plan_err!("{short}: a map's entries are a struct of its key and value"),
            },
            [other, _] => datafusion::common::plan_err!("{short}(collection, extraction) takes an array or a map, not {}", spark_type(other)),
            _ => datafusion::common::plan_err!("{short} takes two arguments: {short}(collection, extraction)"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        let short = &self.name["spark_".len()..];
        match &types[0] {
            DataType::Null => Ok(DataType::Null),
            DataType::List(f) | DataType::LargeList(f) => Ok(f.data_type().clone()),
            DataType::Map(entries, _) => match map_types(entries) {
                Some((_, value)) => Ok(value),
                None => datafusion::common::plan_err!("{short}: a map's entries are a struct of its key and value"),
            },
            other => datafusion::common::plan_err!("{short} takes an array or a map, not {}", spark_type(other)),
        }
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        datafusion::common::internal_err!("{} runs as array_element or map_extract, which it is simplified to", self.name)
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        let short = &self.name["spark_".len()..];
        use datafusion::logical_expr::{cast, expr::ScalarFunction, lit};
        let [collection, extraction] = <[Expr; 2]>::try_from(args).map_err(|_| datafusion::common::DataFusionError::Plan(format!("{short} takes two arguments")))?;
        let call = |f: Arc<ScalarUDF>, args: Vec<Expr>| Expr::ScalarFunction(ScalarFunction::new_udf(f, args));
        let element = datafusion::functions_nested::extract::array_element_udf();
        Ok(ExprSimplifyResult::Simplified(match info.get_data_type(&collection)? {
            DataType::List(_) | DataType::LargeList(_) => call(element, vec![collection, cast(extraction, DataType::Int64)]),
            DataType::Map(entries, _) => {
                let (key, _) = map_types(&entries).ok_or_else(|| datafusion::common::DataFusionError::Plan(format!("{short}: a map's entries are a struct of its key and value")))?;
                let found = call(datafusion::functions_nested::map_extract::map_extract_udf(), vec![collection, cast(extraction, key)]);
                call(element, vec![found, lit(1i64)]) // (the value at the key, or NULL from the empty list)
            }
            _ => lit(ScalarValue::Null),
        }))
    }
}

/// Spark's `startswith`, `endswith` and `contains` as `spark_startswith`, `spark_endswith` and `spark_contains`: whether the
/// first text starts with, ends with or holds the second, or, where either is binary, the first's bytes the second's (the
/// node's `starts_with`, `ends_with` and `contains` take text only). Text is simplified to those; NULL in either is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Affix {
    name: &'static str,
    signature: Signature,
}

/// Spark's names for `Affix`, each with the node's function for text.
const AFFIXES: [&str; 3] = ["startswith", "endswith", "contains"];

impl Affix {
    fn new(name: &'static str) -> Affix {
        Affix { name, signature: Signature::user_defined(Volatility::Immutable) }
    }
    /// Whether `hay` starts with, ends with or holds `needle`, as Spark's function of that name answers.
    fn holds(&self, hay: &[u8], needle: &[u8]) -> bool {
        match self.name {
            "startswith" => hay.starts_with(needle),
            "endswith" => hay.ends_with(needle),
            _ => needle.is_empty() || hay.windows(needle.len()).any(|w| w == needle),
        }
    }
}

fn binary(t: &DataType) -> bool {
    matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_))
}

impl ScalarUDFImpl for Affix {
    fn name(&self) -> &str {
        match self.name {
            "startswith" => "spark_startswith",
            "endswith" => "spark_endswith",
            _ => "spark_contains",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        if types.len() != 2 {
            return datafusion::common::plan_err!("{0} takes two arguments: {0}(left, right), not {1}", self.name, types.len());
        }
        Ok(vec![if types.iter().any(binary) { DataType::Binary } else { DataType::Utf8 }; 2]) // (Spark casts the rest to text)
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, BooleanArray};
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let bytes = |a: &dyn Array, r: usize| -> Option<Vec<u8>> {
            match a.data_type() {
                DataType::Binary => (!a.is_null(r)).then(|| a.as_binary::<i32>().value(r).to_vec()),
                _ => (!a.is_null(r)).then(|| a.as_string::<i32>().value(r).as_bytes().to_vec()),
            }
        };
        let out: BooleanArray = (0..n).map(|r| Some(self.holds(&bytes(arrays[0].as_ref(), r)?, &bytes(arrays[1].as_ref(), r)?))).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        use datafusion::logical_expr::expr::ScalarFunction;
        if args.iter().map(|a| info.get_data_type(a)).collect::<datafusion::common::Result<Vec<_>>>()?.iter().any(binary) {
            return Ok(ExprSimplifyResult::Original(args)); // (bytes: `invoke_with_args`)
        }
        let text = match self.name {
            "startswith" => datafusion::functions::string::starts_with(),
            "endswith" => datafusion::functions::string::ends_with(),
            _ => datafusion::functions::string::contains(),
        };
        Ok(ExprSimplifyResult::Simplified(Expr::ScalarFunction(ScalarFunction::new_udf(text, args))))
    }
}

/// A type's name as Spark writes it (`DataType.simpleString`), as `pondra.spark`'s `_spark_type` writes a column's: a
/// timestamp is Spark's `timestamp`, with a zone or without. A type Spark has no name for is Arrow's.
fn spark_type(t: &DataType) -> String {
    use DataType::*;
    match t {
        Null => "void".into(),
        Boolean => "boolean".into(),
        Int8 => "tinyint".into(),
        Int16 => "smallint".into(),
        Int32 => "int".into(),
        Int64 => "bigint".into(),
        Float32 => "float".into(),
        Float64 => "double".into(),
        Decimal128(p, s) | Decimal256(p, s) => format!("decimal({p},{s})"),
        Utf8 | LargeUtf8 | Utf8View => "string".into(),
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => "binary".into(),
        Date32 | Date64 => "date".into(),
        Timestamp(..) => "timestamp".into(), // (Pondra's one TIMESTAMP is Spark's, read in the session's zone: `pondra.spark`)
        Interval(IntervalUnit::YearMonth) => "interval year to month".into(),
        Interval(IntervalUnit::DayTime) | Duration(_) => "interval day to second".into(),
        Interval(IntervalUnit::MonthDayNano) => "interval".into(),
        List(f) | LargeList(f) | FixedSizeList(f, _) => format!("array<{}>", spark_type(f.data_type())),
        Map(f, _) => match f.data_type() {
            Struct(kv) if kv.len() == 2 => format!("map<{},{}>", spark_type(kv[0].data_type()), spark_type(kv[1].data_type())),
            other => spark_type(other),
        },
        Struct(fields) => format!("struct<{}>", fields.iter().map(|f| format!("{}:{}", f.name(), spark_type(f.data_type()))).collect::<Vec<_>>().join(",")),
        Dictionary(_, v) => spark_type(v),
        other => other.to_string().to_lowercase(),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
    use std::sync::Arc;

    #[test]
    fn a_type_is_named_as_spark_names_it() {
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let row = DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Utf8, true)]));
        let map = DataType::Map(Arc::new(Field::new("entries", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Float64, true)])), false)), false);
        let named = [DataType::Null, DataType::Int32, DataType::Utf8View, DataType::Decimal128(10, 2), DataType::Timestamp(TimeUnit::Microsecond, None),
                     DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), list, row, map].map(|t| super::spark_type(&t));
        assert_eq!(named, ["void", "int", "string", "decimal(10,2)", "timestamp", "timestamp", "array<bigint>", "struct<a:int,b:string>", "map<string,double>"]);
    }

    /// Spark's date fields, of a date, a timestamp or text of one, as Spark answers them: 2015-04-08 was a Wednesday, day 4
    /// of Spark's week (Sunday is 1), in ISO's week 15. Anything else is refused by name.
    #[tokio::test]
    async fn a_date_field_is_spark_s() {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::Int32Type;
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let got = ctx.sql("SELECT spark_year('2015-04-08'), spark_quarter(DATE '2015-04-08'), spark_month(TIMESTAMP '2015-04-08 13:08:15'), spark_day('2015-04-08'), \
                           spark_dayofmonth('2015-04-08 13:08:15'), spark_dayofyear('2015-04-08'), spark_weekofyear('2015-04-08'), spark_dayofweek('2015-04-08'), \
                           spark_dayname('2015-04-08'), spark_year(NULL)").await.unwrap().collect().await.unwrap();
        let b = &got[0];
        let ints: Vec<i32> = (0..8).map(|i| b.column(i).as_primitive::<Int32Type>().value(0)).collect();
        assert_eq!(ints, [2015, 2, 4, 8, 8, 98, 15, 4]);
        assert_eq!(datafusion::arrow::compute::cast(b.column(8), &DataType::Utf8).unwrap().as_string::<i32>().value(0), "Wed");
        assert!(b.column(9).is_null(0));
        let refused = ctx.sql("SELECT spark_year(1)").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused.contains("year(bigint): Spark's year takes a date, a timestamp or text of one"), "{refused}");
    }

    /// The first value of a query's first column as text (`NULL` where it is NULL).
    async fn text_of(ctx: &datafusion::prelude::SessionContext, sql: &str) -> datafusion::common::Result<String> {
        use datafusion::arrow::array::Array;
        let batches = ctx.sql(sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { "NULL".into() } else { datafusion::arrow::util::display::array_value_to_string(c, 0)? })
    }

    /// The first value of a query's first column, as bytes (None where it is NULL).
    async fn bytes_of(ctx: &datafusion::prelude::SessionContext, sql: &str) -> datafusion::common::Result<Option<Vec<u8>>> {
        use datafusion::arrow::array::{Array, AsArray};
        let batches = ctx.sql(sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { None } else { Some(c.as_binary::<i32>().value(0).to_vec()) })
    }

    /// Spark's `mask`, `to_binary`, `try_to_binary` and `try_element_at`, as Spark answers them (the PySpark docstrings'
    /// examples, NULLs and the refusals too). Pondra's own SQL has none of the names.
    #[tokio::test]
    async fn a_mask_a_binary_and_an_element_are_spark_s() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let masks = [
            ("spark_mask('AbCD123-@$#')", "XxXXnnn-@$#"),
            ("spark_mask('abcd-EFGH-8765-4321')", "xxxx-XXXX-nnnn-nnnn"),
            ("spark_mask('AbCD123-@$#', 'Y')", "YxYYnnn-@$#"),
            ("spark_mask('AbCD123-@$#', 'Y', 'y')", "YyYYnnn-@$#"),
            ("spark_mask('AbCD123-@$#', 'Y', 'y', 'd')", "YyYYddd-@$#"),
            ("spark_mask('AbCD123-@$#', 'Y', 'y', 'd', '*')", "YyYYddd****"),
            ("spark_mask('abcd-EFGH-8765-4321', 'Y', 'y', 'd', '*')", "yyyy*YYYY*dddd*dddd"),
            ("spark_mask('AbC1', NULL)", "AxCn"), // (a NULL replacement keeps its characters)
            ("spark_mask(NULL)", "NULL"),
            ("spark_mask(12)", "nn"),
        ];
        for (sql, want) in masks {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), want, "{sql}");
        }
        let refused = text_of(&ctx, "SELECT spark_mask('a', 'XY')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused.contains("mask's upperChar is one character, not 'XY'"), "{refused}");

        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary('414243')").await.unwrap(), Some(b"ABC".to_vec()));
        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary('abc', 'utf-8')").await.unwrap(), Some(b"abc".to_vec()));
        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary('abc', 'UTF8')").await.unwrap(), Some(b"abc".to_vec()));
        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary('YWJj', 'BASE64')").await.unwrap(), Some(b"abc".to_vec()));
        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary('414', 'Hex')").await.unwrap(), Some(vec![0x04, 0x14])); // (an odd count: a 0 first)
        assert_eq!(bytes_of(&ctx, "SELECT spark_try_to_binary('414243', 'hex')").await.unwrap(), Some(b"ABC".to_vec()));
        assert_eq!(bytes_of(&ctx, "SELECT spark_to_binary(NULL)").await.unwrap(), None);
        assert_eq!(bytes_of(&ctx, "SELECT spark_try_to_binary('malformed')").await.unwrap(), None);
        assert_eq!(bytes_of(&ctx, "SELECT spark_try_to_binary('malformed', NULL)").await.unwrap(), None);
        let malformed = bytes_of(&ctx, "SELECT spark_to_binary('malformed', 'hex')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(malformed.contains("to_binary('malformed', 'hex'): 'malformed' is not valid hex"), "{malformed}");
        for sql in ["SELECT spark_to_binary('abc', 'nope')", "SELECT spark_try_to_binary('abc', 'nope')"] {
            let unknown = bytes_of(&ctx, sql).await.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(unknown.contains("unknown format 'nope'"), "{sql}: {unknown}");
        }

        let array = "make_array('a', 'b', 'c')";
        let elements = [(format!("{array}, 1"), "a"), (format!("{array}, -1"), "c"), (format!("{array}, 4"), "NULL"),
                        (format!("{array}, 0"), "NULL"), (format!("{array}, -4"), "NULL")];
        for (args, want) in elements {
            assert_eq!(text_of(&ctx, &format!("SELECT spark_try_element_at({args})")).await.unwrap(), want, "{args}");
        }
        let map = "map(make_array('a', 'b'), make_array(1.0, 2.0))";
        assert_eq!(text_of(&ctx, &format!("SELECT spark_try_element_at({map}, 'a')")).await.unwrap(), "1.0");
        assert_eq!(text_of(&ctx, &format!("SELECT spark_try_element_at({map}, 'c')")).await.unwrap(), "NULL");
        assert_eq!(text_of(&ctx, &format!("SELECT spark_element_at({array}, 2)")).await.unwrap(), "b"); // (Spark's element_at, the same lookup)
        assert_eq!(text_of(&ctx, &format!("SELECT spark_element_at({map}, 'b')")).await.unwrap(), "2.0");
        let named = text_of(&ctx, "SELECT spark_element_at(1, 1)").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(named.contains("element_at(collection, extraction) takes an array or a map, not bigint") && !named.contains("try_"), "{named}");
        let not_a_collection = text_of(&ctx, "SELECT spark_try_element_at(1, 1)").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(not_a_collection.contains("try_element_at(collection, extraction) takes an array or a map, not bigint"), "{not_a_collection}");
        let affixes = [("spark_startswith(spark_to_binary('414243'), spark_to_binary('4142'))", "true"),
                       ("spark_endswith(spark_to_binary('414243'), spark_to_binary('4243'))", "true"),
                       ("spark_endswith(spark_to_binary('4243'), spark_to_binary('414243'))", "false"),
                       ("spark_contains(spark_to_binary('414243'), spark_to_binary('42'))", "true"),
                       ("spark_contains(spark_to_binary('1234'), spark_to_binary('23'))", "false"), // (bytes, not their hex)
                       ("spark_contains(spark_to_binary('42'), spark_to_binary(''))", "true"),
                       ("spark_startswith('Spark SQL', 'Spark')", "true"), ("spark_endswith('Spark SQL', 'Spark')", "false"),
                       ("spark_contains('Spark SQL', NULL)", "NULL")];
        for (sql, want) in affixes {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), want, "{sql}");
        }
        let refused = ctx.sql("SELECT mask('a')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused.contains("mask"), "Pondra's own SQL has no plain mask: {refused}");
    }
}
