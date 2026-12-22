//! Spark's functions in every session (the `spark` extension's function set), beside the Spark SQL it reads
//! (`sparksql.rs`, a language of the registry's).
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::{ConfigOptions, MapKeyDedupPolicy};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::arrow::array::{Array, ArrayRef, StringArray};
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
        r.section_mut::<crate::passes::Passes>().add(super::rules::pass()); // (Spark's functions that are Pondra's SQL: `rules.rs`)
        r.section_mut::<crate::front::Trees>().add(super::rules::tree_pass());
        r.section_mut::<crate::passes::Passes>().add(super::generate::pass()); // (a generator's columns, by its source's type: `generate.rs`)
        r.section_mut::<crate::front::Trees>().add(super::generate::tree_pass());
        r.section_mut::<crate::passes::Passes>().add(crate::sparksql::schemas_pass());
        r.section_mut::<crate::front::Trees>().add(crate::sparksql::schemas_tree_pass());
        r.section_mut::<crate::languages::Languages>().add(&crate::sparksql::LANGUAGE);
        r.section_mut::<crate::optimize::Analyzers>().0.push(Arc::new(super::zones::Zoned)); // (a session zone's marked values, read where coercion casts them: `zones::Zoned`)
    },
};

pub(super) fn add(ctx: SessionContext) -> SessionContext {
    // (what one value built whole outside the pool may hold, as string_agg's group: sequence's arrays, an XML document's
    // nodes; 12-02 audit M8)
    let cap = crate::string_agg::cap(ctx.state_ref().read().config());
    let more = spark_functions();
    more.scalar.iter().chain(&more.shared).for_each(|f| { ctx.register_udf(f.clone()); });
    for (name, up) in [("spark_ceil", true), ("spark_floor", false)] {
        if let Some(inner) = more.scalar.iter().chain(&more.shared).find(|f| f.name() == name) {
            ctx.register_udf(ScalarUDF::new_from_impl(super::round::CeilFloor::new(name, up, Arc::new(ScalarUDF::clone(inner))))); // (with a scale too: `round::CeilFloor`, one argument as before)
        }
    }
    if let Some(inner) = more.shared.iter().find(|f| f.name() == "spark_round") {
        ctx.register_udf(ScalarUDF::new_from_impl(super::round::RoundDecimal::new(Arc::new(ScalarUDF::clone(inner))))); // (a DECIMAL rounded to fewer places is Spark's type: `round::RoundDecimal`)
    }
    for (name, op) in [("spark_abs", super::intervals::Op::Abs), ("spark_date_part", super::intervals::Op::Field)] {
        if let Some(inner) = more.scalar.iter().chain(&more.shared).find(|f| f.name() == name) {
            ctx.register_udf(ScalarUDF::new_from_impl(super::intervals::IntervalAware::new(name, op, Some(Arc::new(ScalarUDF::clone(inner)))))); // (an interval's answer, else the function's: `intervals.rs`)
        }
    }
    ctx.register_udf(ScalarUDF::new_from_impl(super::intervals::IntervalAware::new("spark_sign", super::intervals::Op::Sign, None))); // (a DOUBLE: `signum` of a number, the sign of an interval)
    ctx.register_udf(ScalarUDF::new_from_impl(super::intervals::IntervalDiv::new())); // (Spark's `div` of two intervals, as the turn writes it: `intervals::IntervalDiv`)
    for name in ["spark_factorial", "space", "add_months", "date_add", "date_sub"] {
        if let Some(inner) = more.scalar.iter().chain(&more.shared).find(|f| f.name() == name) {
            let inner = if name == "space" { crate::duck_lists::sized(ScalarUDF::clone(inner)) } else { ScalarUDF::clone(inner) }; // (its spaces held to 1 GB before they are built)
            ctx.register_udf(ScalarUDF::new_from_impl(IntArg { inner: Arc::new(inner), signature: Signature::user_defined(Volatility::Immutable) }));
        }
    }
    if let Some(inner) = more.shared.iter().find(|f| f.name() == "spark_array_repeat") {
        ctx.register_udf(crate::duck_lists::sized(ScalarUDF::clone(inner))); // (its lists held to 1 GB before they are built)
    }
    more.aggregate.iter().for_each(|f| { ctx.register_udaf(f.clone()); });
    ctx.register_udf(crate::divide::spark().as_ref().clone()); // (Spark SQL's `/`, as the turn writes it)
    ctx.register_udf(ScalarUDF::new_from_impl(TypeOf { signature: Signature::any(1, Volatility::Immutable) }));
    FIELDS.iter().for_each(|&(name, field)| ctx.register_udf(ScalarUDF::new_from_impl(DateField::new(name, field))));
    ctx.register_udf(ScalarUDF::new_from_impl(Mask::new()));
    crate::letter_case::originals().into_iter().for_each(|f| ctx.register_udf(f)); // (Spark's upper, lower and initcap: Java's full mapping, `STRASSE`)
    // (Spark's array_intersect keeps a NULL both hold, as DataFusion's does; Pondra's SQL's is DuckDB's, `list_intersect`)
    ctx.register_udf(crate::duck_lists::alone(datafusion::functions_nested::set_ops::array_intersect_udf(), "spark_array_intersect"));
    [false, true].into_iter().for_each(|lenient| ctx.register_udf(ScalarUDF::new_from_impl(ToBinary::new(lenient))));
    ["spark_try_element_at", "spark_element_at", "spark_subscript"].into_iter().for_each(|name| ctx.register_udf(ScalarUDF::new_from_impl(TryElementAt::new(name))));
    [false, true].into_iter().for_each(|zero_based| ctx.register_udf(ScalarUDF::new_from_impl(SparkIndex::new(zero_based))));
    AFFIXES.iter().for_each(|&name| ctx.register_udf(ScalarUDF::new_from_impl(Affix::new(name))));
    [TryOp::Add, TryOp::Subtract, TryOp::Multiply, TryOp::Divide].into_iter().for_each(|op| { ctx.register_udf(ScalarUDF::new_from_impl(TryArith::new(op))); });
    [TryOp::Add, TryOp::Subtract, TryOp::Multiply].into_iter().for_each(|op| { ctx.register_udf(ScalarUDF::new_from_impl(TryArith::strict(op))); }); // (Spark's `+`, `-`, `*`)
    ctx.register_udaf(super::sums::udaf()); // (Spark's `sum`, `sums.rs`)
    ctx.register_udaf(TryAvg::udaf());
    ctx.register_udaf(super::intervals::Percentile::udaf(datafusion::functions_aggregate::percentile_cont::percentile_cont_udaf().as_ref().clone())); // (Spark's `percentile_cont`, `spark_percentile_cont`: of an interval column too, `intervals::Percentile`)
    ctx.register_udaf(super::intervals::Percentile::udaf(datafusion::functions_aggregate::median::median_udaf().as_ref().clone())); // (and `median`, `spark_median`)
    ctx.register_udf(ScalarUDF::new_from_impl(super::arrays::SparkArrayInsert::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::arrays::SparkSequence::new(cap)));
    ctx.register_udf(ScalarUDF::new_from_impl(super::dates::SparkMonthsBetween::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::csv::SparkToCsv::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::csv::SparkFromCsv::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::csv::SparkSchemaOfCsv::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::csv::SparkCastText::new())); // (a cast to text: a nested value as Spark writes it, `csv::SparkCastText`)
    ctx.register_udf(ScalarUDF::new_from_impl(super::json::SparkFromJson::new(false))); // (`json`: Spark's JSON, as its functions of the text)
    ctx.register_udf(ScalarUDF::new_from_impl(super::json::SparkFromJson::new(true))); // (and under the LAST_WIN map key policy)
    ctx.register_udf(ScalarUDF::new_from_impl(super::json::SparkToJson::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::json::SparkSchemaOfJson::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::json::SparkJsonText::new())); // (a JSON value's text as Spark's writer gives it: `json_tuple`, `get_json_object`)
    super::dates::MAKE_TIMESTAMPS.iter().for_each(|&(name, strict, zoned)| { ctx.register_udf(ScalarUDF::new_from_impl(super::dates::SparkMakeTimestamp::new(name, strict, zoned))); });
    super::zones::ZONES.iter().for_each(|&(name, way)| ctx.register_udf(ScalarUDF::new_from_impl(super::zones::SparkZone::new(name, way)))); // (spark_wall, spark_instant, spark_timestamp: the session's zone)
    ctx.register_udf(ScalarUDF::new_from_impl(super::timewindows::SparkWindows::new())); // (Spark's time windows: `timewindows`)
    ctx.register_udf(ScalarUDF::new_from_impl(super::timewindows::SparkSessionWindow::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::timewindows::SparkWindowTime::new()));
    ctx.register_udwf(datafusion::logical_expr::WindowUDF::new_from_impl(super::timewindows::SparkSessions::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::zones::SparkCompared::new())); // (spark_compared: text or a date compared with a TIMESTAMP, in the zone)
    ctx.register_udf(ScalarUDF::new_from_impl(super::zones::SparkStored::new())); // (spark_stored: a written value, its text or date read in the zone)
    ctx.register_udf(ScalarUDF::new_from_impl(super::zones::SparkStored::zoned())); // (spark_zoned: a value a query's types may read as a TIMESTAMP, in the zone)
    ctx.register_udf(ScalarUDF::new_from_impl(super::SparkSqlText::new())); // (spark_sql_text: a write's text, in the zone)
    ctx.register_udf(ScalarUDF::new_from_impl(super::hash::SparkHash::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::hash::RegexpExtractAll::new()));
    ctx.register_udf(super::hash::replacement());
    ctx.register_udf(ScalarUDF::new_from_impl(super::round::SparkBround::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::round::SparkFormatNumber::new()));
    super::aes::SparkAes::all().into_iter().for_each(|f| ctx.register_udf(ScalarUDF::new_from_impl(f)));
    ctx.register_udf(ScalarUDF::new_from_impl(super::generate::SparkGenerate::new())); // (spark_generate: explode's and inline's rows, `generate.rs`)
    super::raise::SparkRaise::all().into_iter().for_each(|f| ctx.register_udf(ScalarUDF::new_from_impl(f)));
    ctx.register_udf(ScalarUDF::new_from_impl(super::sentences::SparkSentences::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkReverse::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkConcat::new())); // (in place of datafusion_spark's, renamed: arrays too)
    ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkDecode::new()));
    ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkEncode::new()));
    [false, true].into_iter().for_each(|lenient| { ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkValidateUtf8::new(lenient))); });
    ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkConv::new()));
    [true, false].into_iter().for_each(|left| { ctx.register_udf(ScalarUDF::new_from_impl(super::text::SparkPad::new(left))); }); // (lpad and rpad of bytes; of text, DataFusion's)
    super::moments::MOMENTS.iter().for_each(|&(_, m)| ctx.register_udaf(super::moments::SparkMoment::udaf(m)));
    super::bitmaps::NAMES.iter().for_each(|&(_, a)| { ctx.register_udaf(super::bitmaps::BitmapAgg::udaf(a)); }); // (Spark's bitmap aggregates: `bitmaps.rs`)
    ctx.register_udaf(super::moments::SparkProduct::udaf());
    super::xpath::XPATHS.iter().for_each(|&(n, a)| { ctx.register_udf(ScalarUDF::new_from_impl(super::xpath::SparkXPath::new(n, a, cap))); });
    ctx.register_udf(ScalarUDF::new_from_impl(super::xml::SparkFromXml::new(cap)));
    ctx.register_udf(ScalarUDF::new_from_impl(super::xml::SparkSchemaOfXml::new(cap)));
    ctx.register_udf(ScalarUDF::new_from_impl(super::xml::SparkToXml::new()));
    [false, true].into_iter().for_each(|lenient| { ctx.register_udf(ScalarUDF::new_from_impl(super::numformat::SparkToNumber::new(lenient))); });
    ctx.register_udf(ScalarUDF::new_from_impl(super::numformat::SparkToChar::new()));
    ctx
}

/// Spark's functions that build a map, which a key given twice makes raise, as Spark's default map key policy, EXCEPTION,
/// does; each is also `last_win`'s, under the LAST_WIN policy (`sparksql::statements_set`).
pub(crate) const MAP_BUILDERS: [&str; 3] = ["map_from_arrays", "map_from_entries", "str_to_map"];

/// The name of a map builder (`MAP_BUILDERS`) that keeps a key given twice at its first place with its last value, as Spark's
/// does under `spark.sql.mapKeyDedupPolicy` LAST_WIN: `spark_map_from_arrays_last_win`.
pub(crate) fn last_win(builder: &str) -> String {
    format!("spark_{builder}_last_win")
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
    let ours = |n: &str| matches!(n, "monthname" | "url_encode" | "url_decode" | "weekday" | "bit_count"); // (Pondra's SQL's are DuckDB's: `April`, `%20`, 0 for Sunday, a TINYINT bit count; Spark's `Apr`, `+`, 0 for Monday, an INT)
    let (scalar, shared): (Vec<_>, Vec<_>) = datafusion_spark::all_default_scalar_functions().into_iter().partition(|f| new(f.name(), f.aliases()) && !ours(f.name()));
    let aggregate = datafusion_spark::all_default_aggregate_functions().into_iter().filter(|f| new(f.name(), f.aliases()));
    let mut names: std::collections::HashMap<String, String> = shared.iter().flat_map(|f| std::iter::once(f.name().to_string()).chain(f.aliases().iter().cloned()).map(|n| (n, format!("spark_{}", f.name())))).collect();
    names.insert("typeof".into(), TYPEOF.into()); // (Spark SQL's typeof is Spark's own: `TypeOf`)
    names.extend(FIELDS.iter().map(|(name, _)| (name.to_string(), format!("spark_{name}")))); // (and its date fields: `DateField`)
    names.extend(["mask", "to_binary", "try_to_binary", "try_element_at", "element_at"].into_iter().chain(AFFIXES).map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `Mask`, `ToBinary`, `TryElementAt`, `Affix`)
    names.extend(["try_add", "try_subtract", "try_multiply", "try_divide", "try_avg"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `TryArith`, `TryAvg`)
    names.extend(["array_insert", "sequence", "months_between", "to_csv", "from_csv", "schema_of_csv"].into_iter().chain(super::dates::MAKE_TIMESTAMPS.map(|(n, ..)| n)).map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `arrays::SparkArrayInsert`, `SparkSequence`, `dates::SparkMonthsBetween`, `SparkMakeTimestamp`, `csv::SparkToCsv`, `SparkFromCsv`, `SparkSchemaOfCsv`)
    names.extend(["hash", "regexp_extract_all"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `hash::SparkHash`, `hash::RegexpExtractAll`)
    names.insert("window_time".into(), "spark_window_time".into()); // (and this: `timewindows::SparkWindowTime`; window and session_window are the turn's, `sparksql::time_windows`)
    names.extend(["bround", "mode", "format_number"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `round::SparkBround`, `quantiles::Mode`, the core's, `round::SparkFormatNumber`)
    names.extend(["aes_encrypt", "aes_decrypt", "try_aes_decrypt"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `aes::SparkAes`)
    names.extend(["raise_error", "assert_true"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `raise::SparkRaise`)
    names.extend([("upper", "spark_upper"), ("ucase", "spark_upper"), ("lower", "spark_lower"), ("lcase", "spark_lower"), ("initcap", "spark_initcap")].map(|(n, s)| (n.to_string(), s.to_string()))); // (and these: `letter_case::originals`)
    names.insert("sentences".into(), "spark_sentences".into()); // (and this: `sentences::SparkSentences`)
    names.insert("array_intersect".into(), "spark_array_intersect".into()); // (and this: DataFusion's, `add`)
    names.extend(["percentile_cont", "median"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `intervals::Percentile`)
    names.insert("instr".into(), "strpos".into()); // (and this: strpos, an INTEGER as Spark's is; DuckDB's `instr` is a BIGINT)
    names.extend(["reverse", "decode", "encode", "validate_utf8", "try_validate_utf8", "conv", "lpad", "rpad"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `text`, `SparkPad`)
    names.extend(super::moments::MOMENTS.map(|(n, _)| (n.to_string(), format!("spark_{n}")))); // (and these: `moments::SparkMoment`)
    names.extend(super::bitmaps::NAMES.map(|(n, _)| (n.to_string(), format!("spark_{n}")))); // (and these: `bitmaps::BitmapAgg`)
    names.insert("product".into(), "spark_product".into()); // (and this: `moments::SparkProduct`)
    names.insert("percentile_disc".into(), "spark_percentile_disc".into()); // (and this: a DOUBLE of a number, `quantiles`)
    names.insert("sum".into(), super::sums::NAME.into()); // (and this: `sums`, `checked::sum` in Spark's words)
    names.extend(super::xpath::XPATHS.map(|(n, _)| (n.to_string(), format!("spark_{n}")))); // (and these: `xpath::SparkXPath`)
    names.extend(super::rules::names()); // (and Spark's functions that are Pondra's SQL around their arguments: `rules.rs`)
    names.extend(["from_xml", "schema_of_xml", "to_xml"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `xml`)
    names.extend(["from_json", "to_json", "schema_of_json"].map(|n| (n.to_string(), format!("spark_{n}")))); // (and these: `json`)
    names.extend([("to_number", "spark_to_number"), ("try_to_number", "spark_try_to_number"), ("to_char", "spark_to_char"), ("to_varchar", "spark_to_char")].map(|(n, s)| (n.to_string(), s.to_string()))); // (and these: `numformat`)
    Spark {
        scalar: scalar.iter().map(|f| ScalarUDF::new_from_impl(Renamed { name: f.name().to_string(), inner: f.clone(), last_win: false }))
            .chain(scalar.iter().filter(|f| MAP_BUILDERS.contains(&f.name())).map(|f| ScalarUDF::new_from_impl(Renamed { name: last_win(f.name()), inner: f.clone(), last_win: true })))
            .collect(), // (as Spark 4 runs them: `Renamed`; and the map builders under LAST_WIN, `last_win`)
        aggregate: aggregate.map(|f| f.as_ref().clone()).collect(),
        shared: shared.iter().map(renamed).collect(),
        names,
    }
}

/// Spark's version of a function DataFusion has too, under a name of its own (`spark_floor`), and each of Spark's others
/// under its own: everything as Spark's, but the name, run as Spark 4 runs it by default, with ANSI mode on (PySpark
/// 4.0.1's `spark.sql.ansi.enabled` is `true`): `elt` past its values raises, as do `abs`, `mod`, `pmod`, `negative` and
/// `round` where they overflow, and `size` of NULL is NULL (its -1 is Spark's legacy, with ANSI off). The session's own
/// setting is DataFusion's, for Pondra's SQL, and stays off.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Renamed {
    name: String,
    inner: Arc<ScalarUDF>,
    last_win: bool, // (a map builder run under the LAST_WIN map key policy: `last_win`)
}

/// Spark's `size`, whose NULL `Renamed` keeps.
const SIZE: &str = "size";

fn renamed(f: &Arc<ScalarUDF>) -> ScalarUDF {
    ScalarUDF::new_from_impl(Renamed { name: format!("spark_{}", f.name()), inner: f.clone(), last_win: false })
}

/// datafusion-spark's ANSI errors as Spark names them: an index past `elt`'s values is `[INVALID_ARRAY_INDEX]` and an
/// overflow (`abs`, `negative`, `mod`…) `[ARITHMETIC_OVERFLOW]`, both SQLSTATE 22003, as PySpark 4.0.1's are.
fn spark_error(e: datafusion::common::DataFusionError) -> datafusion::common::DataFusionError {
    let m = e.message().into_owned();
    let m = m.strip_prefix("Compute error: ").unwrap_or(&m); // (Arrow's kind of error, not Spark's words)
    let said = if m.starts_with('[') {
        return e;
    } else if m.contains(" is out of bounds. The array has ") {
        format!("[INVALID_ARRAY_INDEX] {m} Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.")
    } else if m.to_lowercase().contains("overflow") {
        format!("[ARITHMETIC_OVERFLOW] {m}")
    } else {
        return e;
    };
    datafusion::common::DataFusionError::External(Box::new(crate::codes::Coded("22003", said)))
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
    fn aliases(&self) -> &[String] {
        if self.name == self.inner.name() { self.inner.aliases() } else { &[] } // (a renamed one is reached by Spark's names: `Spark::names`)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::common::Result<FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        Ok(match self.inner.name() == SIZE && !field.is_nullable() {
            true => Arc::new(field.as_ref().clone().with_nullable(true)), // (NULL of NULL)
            false => field,
        })
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let policy = if self.last_win { MapKeyDedupPolicy::LastWin } else { MapKeyDedupPolicy::Exception };
        if !args.config_options.execution.enable_ansi_mode || args.config_options.spark.map_key_dedup_policy != policy {
            let mut ansi = args.config_options.as_ref().clone();
            ansi.execution.enable_ansi_mode = true;
            ansi.spark.map_key_dedup_policy = policy; // (Spark's default, whatever the session's own setting, but under LAST_WIN)
            args.config_options = Arc::new(ansi);
        }
        if self.inner.name() != SIZE {
            return self.inner.invoke_with_args(args).map_err(spark_error);
        }
        let (of, n) = (args.args[0].clone(), args.number_rows);
        let sizes = self.inner.invoke_with_args(args).map_err(spark_error)?.to_array(n)?;
        let of = of.to_array(n)?;
        let nulls = datafusion::arrow::buffer::NullBuffer::union(sizes.nulls(), of.logical_nulls().as_ref());
        let sizes = sizes.to_data().into_builder().nulls(nulls).build()?;
        Ok(ColumnarValue::Array(datafusion::arrow::array::make_array(sizes)))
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
        Some(ScalarUDF::new_from_impl(Renamed { name: self.name.clone(), inner: f, last_win: self.last_win }))
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Spark's `factorial`, `space`, `add_months`, `date_add` and `date_sub`, which take an INT: an integer of any width given
/// them is cast to it (`factorial(5)`'s BIGINT literal, `add_months(d, 1)`'s), as Spark casts it; the rest as they are.
/// `inner` is the function as it was, which runs as it is.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IntArg {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for IntArg {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases() // (each name the function was reached by is this one's: `dateadd` too, so a session built again keeps it)
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        if types.is_empty() {
            return Err(crate::codes::refused("42883", format!("{} takes a value", self.name()))); // (`space()` was a panic)
        }
        Ok(types.iter().map(|t| if t.is_integer() { DataType::Int32 } else { t.clone() }).collect())
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        self.inner.return_type(types)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::common::Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        self.inner.simplify(args, info) // (`add_months` is written out as the date plus months there)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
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
/// format is an error too, or NULL in `try_`; a NULL text or format is NULL.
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
                if self.lenient {
                    out.append_null(); // (try_to_binary: a format it doesn't know is NULL, as malformed text is)
                    continue;
                }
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
/// at 1 (which gives NULL for an empty list), as `DateField` is simplified to `date_part`. Spark's `element_at` is
/// `spark_element_at`, and its `a[i]` `spark_subscript` (an array's index from 0): each an error past an array's end (and
/// at `element_at`'s 0), as Spark's in ANSI mode, its default (`SparkIndex`); of a map, the same lookup.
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
            DataType::List(_) | DataType::LargeList(_) if self.name == "spark_try_element_at" => call(element, vec![collection, cast(extraction, DataType::Int64)]),
            DataType::List(_) | DataType::LargeList(_) => {
                let size = cast(call(datafusion::functions_nested::cardinality::cardinality_udf(), vec![collection.clone()]), DataType::Int64);
                let index = Arc::new(ScalarUDF::new_from_impl(SparkIndex::new(self.name == "spark_subscript")));
                call(element, vec![collection, call(index, vec![size, cast(extraction, DataType::Int64)])])
            }
            DataType::Map(entries, _) => {
                let (key, _) = map_types(&entries).ok_or_else(|| datafusion::common::DataFusionError::Plan(format!("{short}: a map's entries are a struct of its key and value")))?;
                let found = call(datafusion::functions_nested::map_extract::map_extract_udf(), vec![collection, cast(extraction, key)]);
                call(element, vec![found, lit(1i64)]) // (the value at the key, or NULL from the empty list)
            }
            _ => lit(ScalarValue::Null),
        }))
    }
}

/// An array's index as Spark's ANSI mode takes it, as the 1-based one `array_element` takes (`spark_index(size, index)`):
/// `element_at`'s (`spark_element_index`), from 1 and from the end where negative, and `a[i]`'s (`spark_subscript_index`),
/// from 0. Past either end, or `element_at`'s 0, an error with Spark's words (22003, as Spark's SQLSTATE); NULL in, NULL out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkIndex {
    zero_based: bool,
    signature: Signature,
}

impl SparkIndex {
    fn new(zero_based: bool) -> SparkIndex {
        SparkIndex { zero_based, signature: Signature::exact(vec![DataType::Int64, DataType::Int64], Volatility::Immutable) }
    }

    /// The 1-based index of `i` into `n` elements, or Spark's error.
    fn index(&self, n: i64, i: i64) -> std::result::Result<i64, String> {
        match (self.zero_based, i) {
            (true, i) if (0..n).contains(&i) => Ok(i + 1),
            (true, i) => Err(format!("[INVALID_ARRAY_INDEX] The index {i} is out of bounds. The array has {n} elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.")),
            (false, 0) => Err("[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1).".into()),
            (false, i) if i.unsigned_abs() <= n.unsigned_abs() => Ok(i),
            (false, i) => Err(format!("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index {i} is out of bounds. The array has {n} elements. Use `try_element_at` to tolerate accessing element at invalid index and return NULL instead.")),
        }
    }
}

impl ScalarUDFImpl for SparkIndex {
    fn name(&self) -> &str {
        if self.zero_based { "spark_subscript_index" } else { "spark_element_index" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{AsArray, Int64Array};
        use datafusion::arrow::datatypes::Int64Type;
        let rows = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(rows)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let (sizes, indexes) = (arrays[0].as_primitive::<Int64Type>(), arrays[1].as_primitive::<Int64Type>());
        let out: Int64Array = sizes.iter().zip(indexes.iter())
            .map(|(n, i)| n.zip(i).map(|(n, i)| self.index(n, i)).transpose())
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(crate::codes::Coded("22003", e))))?;
        Ok(ColumnarValue::Array(Arc::new(out)))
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

/// Spark's `try_add`, `try_subtract`, `try_multiply` and `try_divide` as `spark_try_add`, … (Pondra's own SQL keeps the names
/// free): the arithmetic of two numbers, of a date and days, of a date or timestamp and an interval, and of intervals, and NULL
/// where it overflows, or where `/`'s divisor is 0. Integers of one type give that type, and an overflow of it is NULL, checked
/// row by row (`checked_ints`); a date plus days is a date, NULL past the range of dates. A DECIMAL or a DOUBLE, and an interval,
/// is DataFusion's own operator on the types: a DECIMAL that overflows is DataFusion's error, not Spark's NULL. `/` is Spark's
/// (`divide::spark`, fractional) and is NULL for a zero divisor, as the simplified `CASE` says. Spark SQL's `try_add(a, b)` is
/// this one (`Spark::names`), and so is `pondra.spark`'s `F.try_add`.
///
/// Spark's `+`, `-` and `*` are the strict forms, `spark_add`, `spark_subtract` and `spark_multiply` (the Spark front and
/// F's operators write them): the same, but an integer that overflows raises 22003 with Spark's words, as Spark 4's ANSI
/// mode does, where DataFusion's operators would wrap round (12-04 audit M5). A pair of types no `try_` form takes is
/// DataFusion's own operator on them, as Spark's `+` was here before.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TryArith {
    op: TryOp,
    strict: bool,
    signature: Signature,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TryOp {
    Add,
    Subtract,
    Multiply,
    Divide,
}

impl TryOp {
    fn spark_name(self) -> &'static str {
        match self {
            TryOp::Add => "spark_try_add",
            TryOp::Subtract => "spark_try_subtract",
            TryOp::Multiply => "spark_try_multiply",
            TryOp::Divide => "spark_try_divide",
        }
    }
    /// The strict form's name (no `/`: Spark's is `divide::spark`).
    fn strict_name(self) -> &'static str {
        match self {
            TryOp::Add => "spark_add",
            TryOp::Subtract => "spark_subtract",
            TryOp::Multiply => "spark_multiply",
            TryOp::Divide => crate::divide::SPARK_NAME,
        }
    }
    fn operator(self) -> datafusion::logical_expr::Operator {
        use datafusion::logical_expr::Operator;
        match self {
            TryOp::Add => Operator::Plus,
            TryOp::Subtract => Operator::Minus,
            TryOp::Multiply => Operator::Multiply,
            TryOp::Divide => Operator::Divide,
        }
    }
}

impl TryArith {
    fn new(op: TryOp) -> TryArith {
        TryArith { op, strict: false, signature: Signature::user_defined(Volatility::Immutable) }
    }
    /// Spark's `+`, `-` or `*` (above).
    fn strict(op: TryOp) -> TryArith {
        TryArith { op, strict: true, signature: Signature::user_defined(Volatility::Immutable) }
    }
    fn short(&self) -> &str {
        &self.name()["spark_".len()..]
    }
    /// A pair no `try_` form takes: refused there, and DataFusion's own operator's types in a strict form.
    fn other_pair(&self, a: &DataType, b: &DataType) -> datafusion::common::Result<Vec<DataType>> {
        use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
        if !self.strict {
            return refuse_pair(self.short(), a, b);
        }
        let (l, r) = BinaryTypeCoercer::new(a, &self.op.operator(), b).get_input_types()?;
        Ok(vec![l, r])
    }
}

/// The width of a signed integer type, in bits (Spark has no unsigned ones: Pondra's are refused as a pair's types).
fn int_bits(t: &DataType) -> Option<u8> {
    use DataType::*;
    Some(match t {
        Int8 => 8,
        Int16 => 16,
        Int32 => 32,
        Int64 => 64,
        _ => return None,
    })
}

fn is_decimal(t: &DataType) -> bool {
    matches!(t, DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..))
}

/// A number Spark has: a signed integer, a float or a DECIMAL.
fn is_number(t: &DataType) -> bool {
    int_bits(t).is_some() || matches!(t, DataType::Float32 | DataType::Float64) || is_decimal(t)
}

/// The refusal of a pair of types that no Spark answer is written for here, named as Spark writes them.
fn refuse_pair(name: &str, a: &DataType, b: &DataType) -> datafusion::common::Result<Vec<DataType>> {
    datafusion::common::plan_err!(
        "{name}({}, {}) is not written here: {name} takes two numbers, a date and days, a date or timestamp and an interval, or two intervals",
        spark_type(a),
        spark_type(b)
    )
}

impl ScalarUDFImpl for TryArith {
    fn name(&self) -> &str {
        if self.strict { self.op.strict_name() } else { self.op.spark_name() }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        use DataType::*;
        let name = self.short();
        let [a, b] = types else { return datafusion::common::plan_err!("{name} takes two arguments: {name}(a, b), not {}", types.len()) };
        let op = self.op;
        match (a, b) {
            (x, y) if is_number(x) && is_number(y) => {
                if op == TryOp::Divide {
                    Ok(types.to_vec()) // (`/` is Spark's, `divide::spark`, which takes any two numbers)
                } else if int_bits(x).is_some() && int_bits(y).is_some() {
                    let w = if int_bits(x) >= int_bits(y) { x } else { y };
                    Ok(vec![w.clone(), w.clone()]) // (the wider of the two: int with bigint is bigint)
                } else if matches!(x, Float32 | Float64) || matches!(y, Float32 | Float64) {
                    if is_decimal(x) || is_decimal(y) {
                        return self.other_pair(a, b);
                    }
                    let t = if matches!(x, Float64) || matches!(y, Float64) { Float64 } else { Float32 }; // (Spark's: a float with a double is a double)
                    Ok(vec![t.clone(), t])
                } else {
                    Ok(types.to_vec()) // (a DECIMAL with an integer or a DECIMAL: DataFusion's coercion)
                }
            }
            (Date32, y) if matches!(op, TryOp::Add | TryOp::Subtract) && int_bits(y).is_some() => Ok(vec![Date32, Int64]), // (days)
            (x, Date32) if op == TryOp::Add && int_bits(x).is_some() => Ok(vec![Int64, Date32]),
            (x, Interval(_)) if matches!(x, Date32 | Timestamp(..)) && matches!(op, TryOp::Add | TryOp::Subtract) => Ok(types.to_vec()),
            (Interval(_), y) if matches!(y, Date32 | Timestamp(..)) && op == TryOp::Add => Ok(types.to_vec()),
            (Interval(_), Interval(_)) if matches!(op, TryOp::Add | TryOp::Subtract) => Ok(types.to_vec()),
            (Interval(_), y) if is_number(y) && matches!(op, TryOp::Multiply | TryOp::Divide) => Ok(vec![Interval(IntervalUnit::MonthDayNano), Float64]), // (`interval_scaled`)
            (x, Interval(_)) if is_number(x) && op == TryOp::Multiply => Ok(vec![Float64, Interval(IntervalUnit::MonthDayNano)]),
            _ => self.other_pair(a, b),
        }
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
        use DataType::*;
        let name = self.short();
        let [a, b] = types else { return datafusion::common::plan_err!("{name} takes two arguments: {name}(a, b), not {}", types.len()) };
        if matches!((a, b), (Interval(_), Float64) | (Float64, Interval(_))) {
            return Ok(Interval(IntervalUnit::MonthDayNano)); // (an interval times or over a number: `interval_scaled`)
        }
        if self.op == TryOp::Divide && !matches!(a, Interval(_)) {
            let divide = crate::divide::spark();
            return divide.return_type(&divide.coerce_types(types)?); // (a quotient, as `/` gives it)
        }
        if int_bits(a).is_some() && int_bits(b).is_some() {
            return Ok(if int_bits(a) >= int_bits(b) { a.clone() } else { b.clone() });
        }
        if matches!(a, Date32) != matches!(b, Date32) {
            return Ok(Date32); // (a date and days, or an interval; two dates are DataFusion's, in a strict form)
        }
        let op = self.op.operator();
        let coercer = BinaryTypeCoercer::new(a, &op, b);
        coercer.get_result_type()
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let [a, b] = &arrays[..] else { return datafusion::common::internal_err!("{} takes two arguments", self.short()) };
        // (only what `simplify` keeps comes here, and a call of literals before it: anything else fails, so it is simplified)
        let out = match (self.op, a.data_type(), b.data_type()) {
            // (a date and days only: two dates, or a date and an interval, run as the operator `simplify` gives them)
            (TryOp::Add | TryOp::Subtract, DataType::Date32, y) if int_bits(y).is_some() => date_plus(self.op == TryOp::Subtract, a, b)?,
            (TryOp::Add, x, DataType::Date32) if int_bits(x).is_some() => date_plus(false, b, a)?,
            (TryOp::Add | TryOp::Subtract | TryOp::Multiply, x, y) if int_bits(x).is_some() && x == y => {
                let out = checked_ints(self.op, a, b)?;
                if self.strict && out.null_count() > 0 {
                    overflowed(self.op, a, b, &out)?;
                }
                out
            }
            (TryOp::Multiply | TryOp::Divide, DataType::Interval(_), DataType::Float64) => interval_scaled(self.op == TryOp::Divide, a, b)?,
            (TryOp::Multiply, DataType::Float64, DataType::Interval(_)) => interval_scaled(false, b, a)?,
            (_, x, y) => return datafusion::common::internal_err!("{}({x}, {y}) runs as the expression it is simplified to", self.short()),
        };
        Ok(ColumnarValue::Array(out))
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
        use datafusion::logical_expr::{binary_expr, cast, expr::ScalarFunction, lit, when};
        use DataType::*;
        let name = self.short();
        let [a, b] = <[Expr; 2]>::try_from(args).map_err(|_| datafusion::common::DataFusionError::Plan(format!("{name} takes two arguments")))?;
        let (Ok(ta), Ok(tb)) = (info.get_data_type(&a), info.get_data_type(&b)) else { return Ok(ExprSimplifyResult::Original(vec![a, b])) }; // (a parameter not typed yet: as it is)
        // (the expressions made here are past type coercion, so each operand is cast to the type the operation takes)
        let typed = |e: Expr, from: &DataType, to: &DataType| if from == to { e } else { cast(e, to.clone()) };
        let operation = |a: Expr, b: Expr| -> datafusion::common::Result<Expr> {
            let op = self.op.operator();
            let (l, r) = BinaryTypeCoercer::new(&ta, &op, &tb).get_input_types()?;
            Ok(binary_expr(typed(a, &ta, &l), op, typed(b, &tb, &r)))
        };
        if matches!((&ta, &tb), (Interval(_), Float64) | (Float64, Interval(_))) {
            return Ok(ExprSimplifyResult::Original(vec![a, b])); // (an interval times or over a number: `interval_scaled`)
        }
        if self.op == TryOp::Divide {
            // (Spark's quotient, or an interval's by a number, and NULL where the divisor is 0)
            let to = self.return_type(&[ta.clone(), tb.clone()])?;
            let quotient = if matches!(ta, Interval(_)) {
                operation(a, b.clone())?
            } else {
                let divide = crate::divide::spark();
                let [l, r] = <[DataType; 2]>::try_from(divide.coerce_types(&[ta.clone(), tb.clone()])?)
                    .map_err(|_| datafusion::common::DataFusionError::Plan(format!("{name} takes two arguments")))?;
                Expr::ScalarFunction(ScalarFunction::new_udf(divide, vec![typed(a, &ta, &l), typed(b.clone(), &tb, &r)]))
            };
            let none = lit(ScalarValue::try_from(&to)?);
            return Ok(ExprSimplifyResult::Simplified(when(b.eq(typed(lit(0i64), &Int64, &tb)), none).otherwise(quotient)?));
        }
        if (int_bits(&ta).is_some() && int_bits(&tb).is_some()) || matches!((&ta, &tb), (Date32, Int64) | (Int64, Date32)) {
            return Ok(ExprSimplifyResult::Original(vec![a, b])); // (checked per row in `invoke_with_args`)
        }
        Ok(ExprSimplifyResult::Simplified(operation(a, b)?)) // (DataFusion's own operator, on DECIMALs, floats and intervals)
    }
}

/// Each row's `a op b` for two signed integers of one type, checked: NULL where it overflows the type (or either is NULL).
fn checked_ints(op: TryOp, a: &ArrayRef, b: &ArrayRef) -> datafusion::common::Result<ArrayRef> {
    use datafusion::arrow::array::{ArrowNativeTypeOp, AsArray, PrimitiveArray};
    use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int64Type, Int8Type};
    macro_rules! on {
        ($t:ty) => {{
            let out: PrimitiveArray<$t> = a.as_primitive::<$t>().iter().zip(b.as_primitive::<$t>().iter())
                .map(|(x, y)| {
                    let (Some(x), Some(y)) = (x, y) else { return None };
                    let r = match op {
                        TryOp::Add => x.add_checked(y),
                        TryOp::Subtract => x.sub_checked(y),
                        _ => x.mul_checked(y),
                    };
                    r.ok()
                })
                .collect();
            let arr: ArrayRef = Arc::new(out);
            arr
        }};
    }
    Ok(match a.data_type() {
        DataType::Int8 => on!(Int8Type),
        DataType::Int16 => on!(Int16Type),
        DataType::Int32 => on!(Int32Type),
        DataType::Int64 => on!(Int64Type),
        other => return datafusion::common::internal_err!("try arithmetic on integers of one type, not {other}"),
    })
}

/// A strict form's refusal of the first row where `out` is NULL and neither `a` nor `b` is: an overflow, in Spark's words
/// (an INT's or a BIGINT's `[ARITHMETIC_OVERFLOW]`, a TINYINT's or a SMALLINT's `[BINARY_ARITHMETIC_OVERFLOW]`), 22003.
fn overflowed(op: TryOp, a: &ArrayRef, b: &ArrayRef, out: &ArrayRef) -> datafusion::common::Result<()> {
    let Some(r) = (0..out.len()).find(|&r| out.is_null(r) && a.is_valid(r) && b.is_valid(r)) else { return Ok(()) };
    let try_name = &op.spark_name()["spark_".len()..];
    let said = match a.data_type() {
        DataType::Int32 | DataType::Int64 => {
            let kind = if a.data_type() == &DataType::Int32 { "integer" } else { "long" };
            format!("[ARITHMETIC_OVERFLOW] {kind} overflow. Use '{try_name}' to tolerate overflow and return NULL instead.")
        }
        _ => {
            let value = |x: &ArrayRef| datafusion::common::ScalarValue::try_from_array(x, r).map(|v| v.to_string());
            let sign = match op {
                TryOp::Add => "+",
                TryOp::Subtract => "-",
                _ => "*",
            };
            format!("[BINARY_ARITHMETIC_OVERFLOW] {}S {sign} {}S caused overflow. Use `{try_name}` to ignore overflow problem and return NULL.", value(a)?, value(b)?)
        }
    };
    Err(datafusion::common::DataFusionError::External(Box::new(crate::codes::Coded("22003", said))))
}

/// Each row's interval times (or over) its number, as Spark's `multiply` and `divide` of an interval answer: each of its
/// months, days and microseconds times (over) the number as a DOUBLE, the months and days cut to whole ones and the days'
/// fraction carried into the microseconds, rounded (`IntervalUtils.fromDoubles`). NULL where a part passes its type, where
/// the number is 0 for `/`, or where either is NULL.
fn interval_scaled(divide: bool, intervals: &ArrayRef, numbers: &ArrayRef) -> datafusion::common::Result<ArrayRef> {
    use datafusion::arrow::array::{AsArray, IntervalMonthDayNanoArray};
    use datafusion::arrow::datatypes::{Float64Type, IntervalMonthDayNano, IntervalMonthDayNanoType};
    let numbers = datafusion::arrow::compute::cast(numbers, &DataType::Float64)?;
    let out: IntervalMonthDayNanoArray = intervals
        .as_primitive::<IntervalMonthDayNanoType>()
        .iter()
        .zip(numbers.as_primitive::<Float64Type>().iter())
        .map(|(i, n)| {
            let (i, n) = (i?, n?);
            if divide && n == 0.0 {
                return None;
            }
            let by = |x: f64| if divide { x / n } else { x * n };
            let whole = |x: f64| (x.is_finite() && x.abs() < 2_147_483_648.0).then(|| x.trunc() as i32);
            let (months, days) = (by(f64::from(i.months)), by(f64::from(i.days)));
            let micros = (by((i.nanoseconds / 1_000) as f64) + 86_400_000_000.0 * days.fract()).round();
            let micros = (micros.is_finite() && micros.abs() < 9.2e15).then_some(micros as i64)?; // (nanoseconds within an i64)
            Some(IntervalMonthDayNano::new(whole(months)?, whole(days)?, micros * 1_000))
        })
        .collect();
    Ok(Arc::new(out))
}

/// Each row's date plus (or minus) its days, a date: NULL where the days are NULL or the date passes the range of a date.
fn date_plus(subtract: bool, dates: &ArrayRef, days: &ArrayRef) -> datafusion::common::Result<ArrayRef> {
    use datafusion::arrow::array::{AsArray, PrimitiveArray};
    use datafusion::arrow::datatypes::{Date32Type, Int64Type};
    let days = datafusion::arrow::compute::cast(days, &DataType::Int64)?;
    let out: PrimitiveArray<Date32Type> = dates
        .as_primitive::<Date32Type>()
        .iter()
        .zip(days.as_primitive::<Int64Type>().iter())
        .map(|(d, n)| {
            let (Some(d), Some(n)) = (d, n) else { return None };
            let r = if subtract { (d as i64).checked_sub(n) } else { (d as i64).checked_add(n) };
            r.and_then(|r| i32::try_from(r).ok())
        })
        .collect();
    Ok(Arc::new(out))
}

/// Spark's `try_avg(x)` as `spark_try_avg` (Pondra's own SQL keeps the name free). Of an integer or a float, the average as a
/// DOUBLE, Spark's `avg` (`datafusion_spark`'s `SparkAvg`). Of a DECIMAL(p, s), a DECIMAL(p + 4, s + 4), at most 38 digits as
/// Spark bounds it: the sum over the count rounded half up, and NULL where the sum passes its DECIMAL(p + 10, s) or the
/// average its type, where `avg` would fail (`DecimalMean`). Spark SQL's `try_avg` is this one (`Spark::names`), and so is
/// `pondra.spark`'s `F.try_avg`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TryAvg {
    inner: datafusion_spark::function::aggregate::avg::SparkAvg,
    signature: Signature,
}

impl TryAvg {
    fn udaf() -> datafusion::logical_expr::AggregateUDF {
        let inner = datafusion_spark::function::aggregate::avg::SparkAvg::new();
        datafusion::logical_expr::AggregateUDF::new_from_impl(TryAvg { inner, signature: Signature::user_defined(Volatility::Immutable) })
    }
}

/// A DECIMAL's precision and scale, as a DECIMAL128 holds it (one of more than 38 digits isn't one).
fn decimal128(t: &DataType) -> Option<(u8, i8)> {
    match t {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => Some((*p, *s)),
        DataType::Decimal256(p, s) if *p <= 38 => Some((*p, *s)),
        _ => None,
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for TryAvg {
    fn name(&self) -> &str {
        "spark_try_avg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        use DataType::*;
        match types {
            [Null | Float32 | Float64 | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64] => Ok(vec![Float64]),
            [Interval(IntervalUnit::MonthDayNano)] => Ok(vec![Interval(IntervalUnit::MonthDayNano)]),
            [d] if decimal128(d).is_some() => Ok(decimal128(d).map(|(p, s)| vec![Decimal128(p, s)]).unwrap_or_default()),
            [other] => datafusion::common::plan_err!("try_avg(x) takes a number, not {}", spark_type(other)),
            _ => datafusion::common::plan_err!("try_avg takes one argument: try_avg(x)"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        if types.first().is_some_and(super::intervals::is_interval) {
            return Ok(DataType::Interval(IntervalUnit::MonthDayNano));
        }
        Ok(match types.first().and_then(decimal128) {
            Some((p, s)) => DataType::Decimal128((p + 4).min(38), (s + 4).min(38)),
            None => DataType::Float64,
        })
    }
    fn accumulator(&self, args: datafusion::logical_expr::function::AccumulatorArgs) -> datafusion::common::Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        if args.expr_fields.first().is_some_and(|f| super::intervals::is_interval(f.data_type())) {
            return Ok(Box::new(super::intervals::IntervalMean::default()));
        }
        match (args.expr_fields.first().and_then(|f| decimal128(f.data_type())), args.return_field.data_type()) {
            (Some((p, s)), DataType::Decimal128(rp, rs)) => Ok(Box::new(DecimalMean::new(p, s, (*rp, *rs)))),
            _ => self.inner.accumulator(args),
        }
    }
    fn state_fields(&self, args: datafusion::logical_expr::function::StateFieldsArgs) -> datafusion::common::Result<Vec<FieldRef>> {
        use datafusion::arrow::datatypes::Field;
        if args.input_fields.first().is_some_and(|f| super::intervals::is_interval(f.data_type())) {
            return Ok(super::intervals::mean_fields(args.name));
        }
        match args.input_fields.first().and_then(|f| decimal128(f.data_type())) {
            Some((_, s)) => Ok(vec![
                Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "sum"), DataType::Decimal128(38, s), true)),
                Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "count"), DataType::Int64, true)),
            ]),
            None => self.inner.state_fields(args),
        }
    }
    fn groups_accumulator_supported(&self, args: datafusion::logical_expr::function::AccumulatorArgs) -> bool {
        args.expr_fields.first().and_then(|f| decimal128(f.data_type())).is_none() && !args.expr_fields.first().is_some_and(|f| super::intervals::is_interval(f.data_type())) && self.inner.groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: datafusion::logical_expr::function::AccumulatorArgs) -> datafusion::common::Result<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }
    fn default_value(&self, data_type: &DataType) -> datafusion::common::Result<ScalarValue> {
        ScalarValue::try_from(data_type)
    }
}

/// `try_avg` of a DECIMAL(p, s): the sum in DECIMAL(p + 10, s) (at most 38 digits), past which it is NULL, as Spark's try
/// sum is, and the count; the average is the sum over the count in the result's places, rounded half up, NULL where it
/// passes the result's precision. Its state is the sum, NULL once it has passed, and the count.
#[derive(Debug)]
struct DecimalMean {
    sum: Option<i128>,
    count: i64,
    most: i128,
    scale: i8,
    to: (u8, i8),
}

impl DecimalMean {
    fn new(precision: u8, scale: i8, to: (u8, i8)) -> DecimalMean {
        DecimalMean { sum: Some(0), count: 0, most: 10i128.pow(u32::from((precision + 10).min(38))) - 1, scale, to }
    }
    fn add(&mut self, x: i128) {
        self.sum = self.sum.and_then(|s| s.checked_add(x)).filter(|s| s.unsigned_abs() <= self.most.unsigned_abs());
    }
    fn mean(&self) -> Option<i128> {
        use datafusion::arrow::datatypes::i256;
        let sum = self.sum.filter(|_| self.count > 0)?;
        let places = u32::try_from(self.to.1 - self.scale).ok()?;
        let up = i256::from_i128(10).checked_pow(places)?;
        let scaled = i256::from_i128(sum).checked_mul(up)?;
        let count = i256::from_i128(i128::from(self.count));
        let (q, r) = (scaled.checked_div(count)?, scaled.checked_rem(count)?);
        let half_up = r.wrapping_abs().checked_mul(i256::from_i128(2))? >= count; // (half away from zero, as Spark rounds)
        let q = if !half_up { q } else if scaled.is_negative() { q.checked_sub(i256::ONE)? } else { q.checked_add(i256::ONE)? };
        q.to_i128().filter(|q| q.unsigned_abs() < 10u128.pow(u32::from(self.to.0)))
    }
}

impl datafusion::logical_expr::Accumulator for DecimalMean {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> datafusion::common::Result<()> {
        use datafusion::arrow::array::AsArray;
        for x in values[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>().iter().flatten() {
            self.count += 1;
            self.add(x);
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> datafusion::common::Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        let (sums, counts) = (states[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>(), states[1].as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        for r in (0..sums.len()).filter(|&r| counts.is_valid(r)) {
            self.count += counts.value(r);
            if sums.is_valid(r) { self.add(sums.value(r)) } else { self.sum = None } // (a part whose sum passed)
        }
        Ok(())
    }
    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Decimal128(self.sum, 38, self.scale), ScalarValue::Int64(Some(self.count))])
    }
    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(ScalarValue::Decimal128(self.mean(), self.to.0, self.to.1))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// A type's name as Spark writes it (`DataType.simpleString`), as `pondra.spark`'s `_spark_type` writes a column's: a
/// timestamp is Spark's `timestamp`, with a zone or without. A type Spark has no name for is Arrow's.
pub(super) fn spark_type(t: &DataType) -> String {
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

    /// Spark's functions run as Spark 4 runs them, with ANSI mode on (`Renamed`): `elt` past its values and `abs` of the
    /// least INT raise, as PySpark 4.0.1's do; `size` of NULL is NULL, of an array its length; the rest are as they were.
    #[tokio::test]
    async fn spark_s_functions_run_with_ansi_on() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        for (sql, said) in [
            ("SELECT elt(4, 'a', 'b')", "[INVALID_ARRAY_INDEX] The index 4 is out of bounds. The array has 2 elements. Use the SQL function `get()`"),
            ("SELECT spark_abs(CAST(-2147483648 AS INT))", "[ARITHMETIC_OVERFLOW] Int32 overflow on abs"),
        ] {
            let e = text_of(&ctx, sql).await.err().map(|e| anyhow::anyhow!(e)).unwrap_or_else(|| anyhow::anyhow!(""));
            assert!(e.to_string().contains(said), "{sql}: {e}");
            assert_eq!(crate::codes::of(&e), "22003", "{sql}: Spark's SQLSTATE");
        }
        for (sql, said) in [
            ("SELECT elt(2, 'a', 'b')", "b"),
            ("SELECT size(CAST(NULL AS INT[]))", "NULL"),
            ("SELECT size(make_array(1, 2))", "2"),
            ("SELECT size(map(['a'], [1]))", "1"),
            ("SELECT spark_abs(-3)", "3"),
        ] {
            assert_eq!(text_of(&ctx, sql).await.unwrap(), said, "{sql}");
        }
    }

    /// `spark_wall` reads a timestamp's wall-clock time in a zone, and leaves anything else as it was: a date, text, and a
    /// number that a cast to text reads (`CAST(n AS STRING)` in a session zone, through F or Spark SQL's text).
    #[tokio::test]
    async fn a_wall_clock_time_is_a_timestamp_s_only() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        for (sql, said) in [
            ("SELECT CAST(spark_wall(TIMESTAMP '2024-01-02 07:00:00', 'America/Los_Angeles') AS VARCHAR)", "2024-01-01T23:00:00"),
            ("SELECT CAST(spark_wall(5, 'America/Los_Angeles') AS VARCHAR)", "5"),
            ("SELECT spark_wall(DATE '2024-01-02', 'PST')", "2024-01-02"),
            ("SELECT spark_wall('2024-01-02 07:00', 'PST')", "2024-01-02 07:00"),
            ("SELECT spark_wall(true, 'PST')", "true"),
        ] {
            assert_eq!(text_of(&ctx, sql).await.unwrap(), said, "{sql}");
        }
    }

    /// A text or a date compared with a TIMESTAMP is read in the session's zone (`spark_compared`, simplified away as the query
    /// is planned: the filter below compares with a literal). Los Angeles is UTC-8 on 2024-03-01, so its midnight is 08:00 UTC:
    /// row 1 is 07:30 UTC, row 2 is 08:30 UTC on 03-01 with date 03-02.
    #[tokio::test]
    async fn text_or_a_date_compared_with_a_timestamp_reads_the_zone() -> anyhow::Result<()> {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (TIMESTAMP '2024-03-01 07:30:00', DATE '2024-03-01', 'x'), (TIMESTAMP '2024-03-01 08:30:00', DATE '2024-03-02', 'y')) AS v(ts, d, s)").await?.collect().await?;
        let z = "'America/Los_Angeles'";
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM t WHERE spark_compared(ts, '2024-03-01', {z}) >= spark_compared('2024-03-01', ts, {z})")).await?, "1", "(07:30 is before LA's midnight, 08:30 after)");
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM t WHERE spark_compared(ts, DATE '2024-03-01', {z}) >= spark_compared(DATE '2024-03-01', ts, {z})")).await?, "1", "(a date, as text)");
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM t WHERE ts >= spark_compared(d, ts, {z})")).await?, "0", "(row 1 is 07:30 before 03-01's 08:00 UTC; row 2 is 03-01 08:30, before 03-02's midnight)");
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM t WHERE spark_compared(s, 'x', {z}) = spark_compared('x', s, {z})")).await?, "1", "(text with text stays text)");
        let plan = ctx.sql(&format!("EXPLAIN SELECT count(*) FROM t WHERE spark_compared(ts, '2024-03-01', {z}) >= spark_compared('2024-03-01', ts, {z})")).await?.collect().await?;
        let mut physical = String::new();
        for b in &plan {
            use datafusion::arrow::array::AsArray;
            let (kinds, plans) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
            for r in (0..b.num_rows()).filter(|&r| kinds.value(r).starts_with("physical_plan")) {
                physical.push_str(plans.value(r));
            }
        }
        assert!(!physical.is_empty(), "a physical plan");
        assert!(!physical.contains("spark_compared") && !physical.contains("spark_timestamp"), "{physical}");
        Ok(())
    }

    /// What a Spark session's write in its zone put into a TIMESTAMP column, a date as the zone's midnight, is found by its
    /// joins, `IN` a query's rows and comparisons with a query's value too (12-06 audit H2): the front marks two columns
    /// (`spark_compared`) and a query's item with the side it is compared with (`spark_zoned`), and a cast type coercion
    /// makes of a marked date or text to a TIMESTAMP reads it in the zone (`Zoned`). Los Angeles's 2024-01-02 midnight is
    /// 08:00 UTC; text '2024-01-01 10:00:00' there is 18:00 UTC. Without a zone, as before (UTC); no mark is left to run.
    #[tokio::test]
    async fn a_join_or_a_query_s_rows_compare_in_the_zone_as_the_write_stored() -> anyhow::Result<()> {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        ctx.add_analyzer_rule(std::sync::Arc::new(super::super::zones::Zoned));
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, TIMESTAMP '2024-01-02 08:00:00'), (2, TIMESTAMP '2024-01-01 18:00:00'), (3, TIMESTAMP '2024-01-02 00:00:00')) AS v(id, ts)").await?.collect().await?;
        ctx.sql("CREATE TABLE dates AS SELECT * FROM (VALUES (DATE '2024-01-02', '2024-01-01 10:00:00')) AS v(d, s)").await?.collect().await?;
        let spark = |sql: &str, zone: Option<&str>| {
            let stmts = match zone {
                Some(z) => crate::sparksql::statements_set(sql, &[Some(z)]),
                None => crate::sparksql::statements(sql),
            };
            stmts.unwrap().iter().map(|s| s.to_string()).collect::<String>()
        };
        let la = Some("America/Los_Angeles");
        for (sql, zone, want) in [
            ("SELECT min(id) FROM t JOIN dates ON t.ts = dates.d", la, "1"),
            ("SELECT min(id) FROM t JOIN dates ON dates.d = t.ts", la, "1"),
            ("SELECT min(id) FROM t, dates WHERE t.ts <= dates.d AND t.ts > dates.s", la, "1"),
            ("SELECT min(id) FROM t WHERE ts IN (SELECT d FROM dates)", la, "1"),
            ("SELECT min(id) FROM t WHERE ts NOT IN (SELECT d FROM dates)", la, "2"),
            ("SELECT min(id) FROM t WHERE ts = (SELECT max(d) AS m FROM dates)", la, "1"),
            ("SELECT min(id) FROM t WHERE (SELECT max(d) FROM dates) = ts", la, "1"),
            ("SELECT min(id) FROM t WHERE ts IN (SELECT s FROM dates)", la, "2"),
            ("SELECT count(*) FROM dates WHERE d IN (SELECT ts FROM t)", la, "1"),
            ("SELECT count(*) FROM dates WHERE d IN (SELECT d FROM dates)", la, "1"),
            ("SELECT count(*) FROM dates WHERE s IN (SELECT s FROM dates)", la, "1"),
            ("SELECT min(id) FROM t JOIN dates ON t.ts = dates.d", None, "3"),
            ("SELECT min(id) FROM t WHERE ts IN (SELECT d FROM dates)", None, "3"),
        ] {
            let read = spark(sql, zone);
            assert_eq!(text_of(&ctx, &read).await?, want, "{sql} in {zone:?}: {read}");
        }
        let plan = ctx.sql(&format!("EXPLAIN {}", spark("SELECT min(id) FROM t JOIN dates ON t.ts = dates.d", la))).await?.collect().await?;
        let mut physical = String::new();
        for b in &plan {
            use datafusion::arrow::array::AsArray;
            let (kinds, plans) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
            for r in (0..b.num_rows()).filter(|&r| kinds.value(r).starts_with("physical_plan")) {
                physical.push_str(plans.value(r));
            }
        }
        assert!(physical.contains("HashJoinExec") && !physical.contains("NestedLoopJoinExec") && !physical.contains("spark_compared"), "a join on its keys, no mark left: {physical}");
        Ok(())
    }

    /// In a Spark session's zone every cast type coercion makes of a date or text to a TIMESTAMP reads it there, whatever
    /// makes it (12-07 audit H4): `coalesce`, `CASE`, `greatest`, `IS NOT DISTINCT FROM`, a UNION's column, beside the
    /// comparisons and `IN` the turn marks. A query's zone is what it names (pondra.spark collects `WHERE spark_zoned(TRUE,
    /// zone)` around a frame) or the query around it names; Pondra's statement around a Spark view reads as it did. Los
    /// Angeles's 2024-01-01 and 2024-01-02 midnights are 08:00 UTC. A comparison with a literal keeps it one.
    #[tokio::test]
    async fn every_cast_of_a_date_or_text_to_a_timestamp_reads_the_zone() -> anyhow::Result<()> {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        ctx.add_analyzer_rule(std::sync::Arc::new(super::super::zones::Zoned));
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, TIMESTAMP '2024-01-02 08:00:00'), (2, TIMESTAMP '2024-01-02 00:00:00')) AS v(id, ts)").await?.collect().await?;
        ctx.sql("CREATE TABLE dates AS SELECT * FROM (VALUES (DATE '2024-01-02', '2024-01-02 00:00:00')) AS v(d, s)").await?.collect().await?;
        let la = "America/Los_Angeles";
        // (as pondra.spark collects spark.sql's query in its zone: a CTE of it, and the mark)
        let spark = |sql: &str, zone: Option<&str>| match zone {
            Some(z) => {
                let read = crate::sparksql::statements_set(sql, &[Some(z)]).unwrap().iter().map(|s| s.to_string()).collect::<String>();
                format!("WITH q AS ({read}) SELECT * FROM q WHERE spark_zoned(TRUE, '{z}')")
            }
            None => crate::sparksql::statements(sql).unwrap().iter().map(|s| s.to_string()).collect::<String>(),
        };
        for (sql, in_la, in_utc) in [
            ("SELECT coalesce(CAST(NULL AS TIMESTAMP), DATE '2024-01-01') AS x", "2024-01-01T08:00:00", "2024-01-01T00:00:00"),
            ("SELECT min(id) AS x FROM t, dates WHERE t.ts IS NOT DISTINCT FROM dates.s", "1", "2"),
            ("SELECT CASE WHEN id = 1 THEN d ELSE ts END AS x FROM t, dates WHERE id = 1", "2024-01-02T08:00:00", "2024-01-02T00:00:00"),
            ("SELECT greatest(d, TIMESTAMP '2000-01-01 00:00:00') AS x FROM dates", "2024-01-02T08:00:00", "2024-01-02T00:00:00"),
            ("SELECT max(x) AS x FROM (SELECT ts AS x FROM t WHERE id = 2 UNION ALL SELECT d FROM dates)", "2024-01-02T08:00:00", "2024-01-02T00:00:00"),
            ("SELECT min(id) AS x FROM t JOIN dates ON t.ts IS NOT DISTINCT FROM dates.d", "1", "2"),
            ("SELECT min(id) AS x FROM t WHERE ts IS NOT DISTINCT FROM DATE '2024-01-02'", "1", "2"),
            ("SELECT min(id) AS x FROM t JOIN dates ON coalesce(dates.d, t.ts) = t.ts", "1", "2"),
        ] {
            for (zone, want) in [(Some(la), in_la), (None, in_utc)] {
                let read = spark(sql, zone);
                assert_eq!(text_of(&ctx, &read).await?, want, "{sql} in {zone:?}: {read}");
            }
        }
        // (a Spark view in Pondra's statement: the view's casts in its zone, the statement's own as they were)
        let view = spark("SELECT coalesce(CAST(NULL AS TIMESTAMP), DATE '2024-01-01') AS x", Some(la));
        let both = format!("SELECT arrow_cast(coalesce(CAST(NULL AS TIMESTAMP), DATE '2024-01-01'), 'Utf8') || ' ' || arrow_cast(v.x, 'Utf8') FROM ({view}) AS v");
        assert_eq!(text_of(&ctx, &both).await?, "2024-01-01T00:00:00 2024-01-01T08:00:00");
        // (a literal compared stays a literal, which a scan's filter takes)
        let plan = ctx.sql(&format!("EXPLAIN {}", spark("SELECT min(id) FROM t WHERE ts IS NOT DISTINCT FROM DATE '2024-01-02'", Some(la)))).await?.collect().await?;
        let mut physical = String::new();
        for b in &plan {
            use datafusion::arrow::array::AsArray;
            let (kinds, plans) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
            for r in (0..b.num_rows()).filter(|&r| kinds.value(r).starts_with("physical_plan")) {
                physical.push_str(plans.value(r));
            }
        }
        assert!(!physical.is_empty() && !physical.contains("spark_"), "no zone's call left to run: {physical}");
        Ok(())
    }

    /// `spark_sql_text` reads a Spark statement as Pondra's SQL text in the zone where one is given, so a write's TIMESTAMP
    /// text reads there as its queries do; Pondra's own statements are as written; a zone that isn't one is 22023.
    #[tokio::test]
    async fn a_spark_statement_reads_as_pondra_s_text_in_the_zone() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let zoned = text_of(&ctx, "SELECT spark_sql_text('INSERT INTO t VALUES (TIMESTAMP ''2024-01-01 10:00:00'')', 'America/Los_Angeles') AS t").await.unwrap();
        assert!(zoned.contains("spark_timestamp('2024-01-01 10:00:00', 'America/Los_Angeles')"), "{zoned}");
        let plain = text_of(&ctx, "SELECT spark_sql_text('INSERT INTO t VALUES (TIMESTAMP ''2024-01-01 10:00:00'')') AS t").await.unwrap();
        assert!(!plain.contains("spark_timestamp"), "{plain}"); // (no zone: as the literal is)
        assert_eq!(text_of(&ctx, "SELECT spark_sql_text('SHOW TABLES')").await.unwrap(), "SHOW TABLES"); // (Pondra's own statement, as written)
        let refused = text_of(&ctx, "SELECT spark_sql_text('SELECT 1', 'Mars/Olympus')").await.err().map(|e| anyhow::anyhow!(e)).unwrap_or_else(|| anyhow::anyhow!(""));
        assert!(refused.to_string().contains("isn't a time zone"), "{refused}");
        assert_eq!(crate::codes::of(&refused), "22023", "a zone that isn't one");
        // (and in the map key policy, a NULL zone left as it is: `statements_set`)
        let last = text_of(&ctx, "SELECT spark_sql_text('INSERT INTO t SELECT map(1, ''a'', 1, ''b'')', NULL, 'LAST_WIN') AS t").await.unwrap();
        assert!(last.contains("spark_map_from_arrays_last_win(make_array(1, 1), make_array('a', 'b'))"), "{last}");
    }

    /// Spark's map key policy (`sparksql::statements_set`): under EXCEPTION, its default, a map given a key twice raises
    /// `[DUPLICATED_MAP_KEY]`, `map_concat`'s too (DuckDB's map_concat would keep the last value quietly); under LAST_WIN,
    /// the key keeps its first place and its last value, as Spark's map builder does (PySpark 4.0.1's examples). NULL where a
    /// map is; a policy that isn't one is 22023.
    #[tokio::test]
    async fn a_map_given_a_key_twice_raises_or_keeps_its_last_value() -> anyhow::Result<()> {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let spark = |sql: &str, policy: &str| crate::sparksql::statements_set(sql, &[None, Some(policy)]).map(|s| s.iter().map(|s| s.to_string()).collect::<String>());
        for (sql, last_win) in [
            ("SELECT map(1, 'a', 1, 'b')", "{1: b}"),
            ("SELECT map_concat(map(1, 'a', 2, 'b'), map(2, 'c', 3, 'd'))", "{1: a, 2: c, 3: d}"),
            ("SELECT map_from_arrays(array(1, 2, 1), array('a', 'b', 'c'))", "{1: c, 2: b}"),
            ("SELECT map_from_entries(array(struct(1, 'a'), struct(1, 'b')))", "{1: b}"),
            ("SELECT str_to_map('a:1,b:2,a:3')", "{a: 3, b: 2}"),
        ] {
            let raised = text_of(&ctx, &spark(sql, "EXCEPTION")?).await.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(raised.contains("DUPLICATED_MAP_KEY") || raised.contains("map key must be unique"), "{sql}: {raised}");
            assert_eq!(text_of(&ctx, &spark(sql, "last_win")?).await?, last_win, "{sql}");
        }
        for policy in ["EXCEPTION", "LAST_WIN"] {
            assert_eq!(text_of(&ctx, &spark("SELECT map_concat(map(1, 'a'), map(2, 'b'))", policy)?).await?, "{1: a, 2: b}");
            assert_eq!(text_of(&ctx, &spark("SELECT map_concat(map(1, 'a'), map())", policy)?).await?, "{1: a}");
            assert_eq!(text_of(&ctx, &spark("SELECT map_concat(map(1, 'a'), CASE WHEN 1 = 0 THEN map(2, 'b') END)", policy)?).await?, "NULL");
            assert_eq!(text_of(&ctx, &spark("SELECT map_concat(map(1, 'a'))", policy)?).await?, "{1: a}");
        }
        // (from_json into a MAP: under EXCEPTION a key given twice makes the text a malformed record, NULL, as Spark's
        // PERMISSIVE reader gives one; under LAST_WIN the key keeps its first place and its last value)
        let json = r#"SELECT from_json('{"a":1,"b":2,"a":3}', 'MAP<STRING,INT>')"#;
        assert_eq!(text_of(&ctx, &spark(json, "EXCEPTION")?).await?, "NULL");
        assert_eq!(text_of(&ctx, &spark(json, "LAST_WIN")?).await?, "{a: 3, b: 2}");
        let refused = spark("SELECT 1", "FIRST_WIN").unwrap_err();
        assert_eq!(crate::codes::of(&refused), "22023", "{refused}");
        Ok(())
    }

    /// A Spark session's write reads text and a date given for a TIMESTAMP column in its zone (12-05 audit H3): values marked
    /// with it (`spark_stored`, as `zones::written` marks an INSERT's) keep the mark through a VALUES, a query of one and the
    /// query an INSERT's rows are built with (`rows::rows_for`), and the write's cast reads them there (`casts::zoned`), as a
    /// comparison with the column does (`spark_compared`). A text column keeps its text; an unmarked value is read as before.
    /// Los Angeles is UTC-8 in January: its 10:00 is 18:00 UTC, its midnight 08:00 UTC.
    #[tokio::test]
    async fn a_write_in_a_zone_reads_its_text_and_dates_there() -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{Field, Schema, TimeUnit, TimestampMicrosecondType};
        use datafusion::execution::FunctionRegistry;
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let target = std::sync::Arc::new(Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true), Field::new("s", DataType::Utf8, true)]));
        let utc = |text: &str| chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros();
        let written = |sql: String| {
            let (ctx, target) = (&ctx, &target);
            async move {
                let batches = ctx.sql(&sql).await?.collect().await?;
                let rows = datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
                let fitted = crate::rules::fit::fit(target, &rows)?;
                let ts = fitted.column(0).as_primitive::<TimestampMicrosecondType>().iter().collect::<Vec<_>>();
                let s = fitted.column(1).as_string::<i32>().iter().map(|s| s.map(str::to_string)).collect::<Vec<_>>();
                anyhow::Ok((ts, s))
            }
        };
        let z = "'America/Los_Angeles'";
        let (ts, s) = written(format!("VALUES (spark_stored('2024-01-01 10:00:00', {z}), spark_stored('2024-01-01 10:00:00', {z})), (spark_stored(NULL, {z}), spark_stored(NULL, {z}))")).await?;
        assert_eq!((ts, s), (vec![Some(utc("2024-01-01 18:00:00")), None], vec![Some("2024-01-01 10:00:00".to_string()), None]), "(text in the zone; a text column keeps it)");
        let cols = ["ts".to_string(), "s".to_string()];
        let mixed = format!("VALUES (spark_stored('2024-01-01 10:00:00', {z}), spark_stored('a', {z})), (spark_stored(DEFAULT, {z}), spark_stored(DEFAULT, {z}))");
        let built = crate::rules::rows::rows_for("t", &cols, &cols, &mixed, &|c| (c == "s").then(|| "('b')".to_string()), &crate::rights::Scope::everything())?;
        let (ts, s) = written(built).await?;
        assert_eq!((ts, s), (vec![Some(utc("2024-01-01 18:00:00")), None], vec![Some("a".to_string()), Some("b".to_string())]), "(a DEFAULT among a column's values: its default, or NULL, in their mark: 12-06 audit M3)");
        let (ts, _) = written(format!("SELECT __pondra_q.c0 AS ts, __pondra_q.c1 AS s FROM (SELECT spark_stored(d, {z}), spark_stored(s, {z}) FROM (VALUES (DATE '2024-01-02', 'x')) AS v(d, s)) AS __pondra_q(c0, c1)")).await?;
        assert_eq!(ts, vec![Some(utc("2024-01-02 08:00:00"))], "(a date: the zone's midnight, through rows_for's query)");
        let (ts, _) = written(format!("VALUES (spark_stored('2024-01-01 10:00:00+02:00', {z}), 'x')")).await?;
        assert_eq!(ts, vec![Some(utc("2024-01-01 08:00:00"))], "(text naming its own offset: that instant)");
        let (ts, _) = written("VALUES ('2024-01-01 10:00:00', 'x')".to_string()).await?;
        assert_eq!(ts, vec![Some(utc("2024-01-01 10:00:00"))], "(unmarked: UTC, as Pondra's own write reads it)");
        let refused = written(format!("VALUES (spark_stored('not a time', {z}), 'x')")).await.err().map(|e| crate::codes::of(&e).to_string());
        assert_eq!(refused.as_deref(), Some("22007"), "(text that is no timestamp, refused)");
        // (the comparison it matches: the row written at LA's 10:00 is found by that text)
        ctx.sql("CREATE TABLE w AS SELECT TIMESTAMP '2024-01-01 18:00:00' AS ts").await?.collect().await?;
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM w WHERE ts = spark_compared('2024-01-01 10:00:00', ts, {z})")).await?, "1");
        // (spark_compared, where nothing simplifies it away (an expression run alone): as what it would be, 12-05 audit M9)
        let udf = ctx.udf("spark_compared")?;
        let alone = datafusion::logical_expr::ScalarFunctionArgs {
            args: vec![datafusion::logical_expr::ColumnarValue::from(datafusion::common::ScalarValue::from("2024-01-01 10:00:00")), datafusion::logical_expr::ColumnarValue::from(datafusion::common::ScalarValue::TimestampMicrosecond(Some(0), None)), datafusion::logical_expr::ColumnarValue::from(datafusion::common::ScalarValue::from("America/Los_Angeles"))],
            arg_fields: vec![std::sync::Arc::new(Field::new("x", DataType::Utf8, true)), std::sync::Arc::new(Field::new("o", DataType::Timestamp(TimeUnit::Microsecond, None), true)), std::sync::Arc::new(Field::new("z", DataType::Utf8, true))],
            number_rows: 1,
            return_field: std::sync::Arc::new(Field::new("r", DataType::Timestamp(TimeUnit::Microsecond, None), true)),
            config_options: std::sync::Arc::new(datafusion::config::ConfigOptions::default()),
        };
        let read = udf.invoke_with_args(alone)?.into_array(1)?;
        assert_eq!(read.as_primitive::<TimestampMicrosecondType>().value(0), utc("2024-01-01 18:00:00"));
        Ok(())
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
        let unknown = bytes_of(&ctx, "SELECT spark_to_binary('abc', 'nope')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(unknown.contains("unknown format 'nope'"), "{unknown}");
        // (try_to_binary: an unknown format is NULL, as Spark's answer is, `try_to_binary('abc', 'invalidFormat')`)
        assert_eq!(bytes_of(&ctx, "SELECT spark_try_to_binary('abc', 'invalidFormat')").await.unwrap(), None);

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
        // (element_at past an array's end, or at 0, and a[i] from 0, past either end: errors, as Spark's in ANSI mode, its
        // default; a map's missing key is NULL either way; a NULL array NULL)
        let error = |sql: String| {
            let ctx = &ctx;
            async move { text_of(ctx, &sql).await.err().map(|e| e.to_string()).unwrap_or_default() }
        };
        assert!(error(format!("SELECT spark_element_at({array}, 4)")).await.contains("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index 4 is out of bounds. The array has 3 elements."));
        assert!(error(format!("SELECT spark_element_at({array}, 0)")).await.contains("[INVALID_INDEX_OF_ZERO]"));
        assert_eq!(text_of(&ctx, &format!("SELECT spark_element_at({array}, -3)")).await.unwrap(), "a");
        assert_eq!(text_of(&ctx, &format!("SELECT spark_subscript({array}, 0)")).await.unwrap(), "a");
        assert_eq!(text_of(&ctx, &format!("SELECT spark_subscript({array}, 2)")).await.unwrap(), "c");
        assert!(error(format!("SELECT spark_subscript({array}, 3)")).await.contains("[INVALID_ARRAY_INDEX] The index 3 is out of bounds. The array has 3 elements."));
        assert!(error(format!("SELECT spark_subscript({array}, -1)")).await.contains("[INVALID_ARRAY_INDEX] The index -1"));
        assert_eq!(text_of(&ctx, &format!("SELECT spark_subscript({map}, 'c')")).await.unwrap(), "NULL");
        assert_eq!(text_of(&ctx, "SELECT spark_subscript(CAST(NULL AS INT[]), 5)").await.unwrap(), "NULL");
        assert_eq!(text_of(&ctx, &format!("SELECT spark_try_element_at({array}, 4)")).await.unwrap(), "NULL");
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

    /// Spark's `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_avg`, as Spark answers them (the PySpark
    /// docstrings' examples, the overflows NULL, a zero divisor NULL, a date and days, an interval). Pondra's own SQL has
    /// none of the plain names.
    #[tokio::test]
    async fn a_try_arithmetic_is_spark_s() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let answers = [
            ("spark_try_add(CAST(1982 AS INT), CAST(15 AS INT))", "1997"),
            ("spark_try_subtract(CAST(1982 AS INT), CAST(15 AS INT))", "1967"),
            ("spark_try_multiply(CAST(6000 AS INT), CAST(15 AS INT))", "90000"),
            ("spark_try_multiply(CAST(1990 AS INT), CAST(2 AS INT))", "3980"),
            ("spark_try_add(CAST(2147483647 AS INT), CAST(1 AS INT))", "NULL"), // (an int's overflow is NULL at int's width)
            ("spark_try_divide(6000, 15)", "400.0"),
            ("spark_try_divide(1234, 0)", "NULL"),
            ("spark_try_divide(CAST(1234 AS INT), CAST(0 AS BIGINT))", "NULL"),
            ("spark_try_add(9223372036854775807, 9223372036854775807)", "NULL"),
            ("spark_try_subtract(-9223372036854775807, 9223372036854775807)", "NULL"),
            ("spark_try_multiply(9223372036854775807, 9223372036854775807)", "NULL"),
            ("spark_try_add(DATE '2015-09-30', 1)", "2015-10-01"),
            ("spark_try_subtract(DATE '2015-10-01', 1)", "2015-09-30"),
            ("spark_try_add(DATE '2015-09-30', 2147483647)", "NULL"), // (past the range of dates)
            ("spark_try_add(DATE '2015-09-30', INTERVAL '1 year')", "2016-09-30"),
            ("spark_try_subtract(DATE '2015-09-30', INTERVAL '1 year')", "2014-09-30"),
            ("spark_try_add(CAST(1.5 AS DECIMAL(10, 2)), CAST(1 AS DECIMAL(10, 0)))", "2.50"),
        ];
        for (sql, want) in answers {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), want, "{sql}");
        }
        // (intervals: equal to the interval Spark gives, the docstrings' year-month ones)
        for sql in [
            "spark_try_add(INTERVAL '1 year', INTERVAL '2 year') = INTERVAL '3 year'",
            "spark_try_subtract(INTERVAL '1 year', INTERVAL '2 year') = INTERVAL '-1 year'",
            "spark_try_multiply(INTERVAL '2 year 3 month', 2) = INTERVAL '4 year 6 month'",
            "spark_try_divide(INTERVAL '1 year', 2) = INTERVAL '6 month'",
            "spark_try_divide(INTERVAL '1 year', 0) IS NULL",
        ] {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), "true", "{sql}");
        }

        assert_eq!(text_of(&ctx, "SELECT spark_try_avg(x) FROM (VALUES (8), (9)) AS t(x)").await.unwrap(), "8.5");
        let means = [(&["1", "2", "2"][..], "DECIMAL(3, 2)", "1.666667"), // (DECIMAL(7, 6), half up)
                     (&["-1", "-2", "-2"][..], "DECIMAL(3, 2)", "-1.666667"),
                     (&["'11111111111111111111111111111111111111'", "0"][..], "DECIMAL(38, 0)", "NULL"), // (past DECIMAL(38, 4))
                     (&["'99999999999999999999999999999999999999'", "1"][..], "DECIMAL(38, 0)", "NULL")]; // (a sum past 38 digits)
        for (values, kind, want) in means {
            let rows = values.iter().map(|v| format!("(CAST({v} AS {kind}))")).collect::<Vec<_>>().join(", ");
            assert_eq!(text_of(&ctx, &format!("SELECT spark_try_avg(x) FROM (VALUES {rows}) AS t(x)")).await.unwrap(), want, "{rows}");
        }
        let text = text_of(&ctx, "SELECT spark_try_avg('a')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(text.contains("try_avg(x) takes a number, not string"), "{text}");
        let pair = text_of(&ctx, "SELECT spark_try_add('a', 1)").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(pair.contains("try_add(string, bigint) is not written here"), "{pair}");

        for sql in ["SELECT try_add(1, 2)", "SELECT try_subtract(1, 2)", "SELECT try_multiply(1, 2)", "SELECT try_divide(1, 2)", "SELECT try_avg(x) FROM (VALUES (1)) AS t(x)"] {
            let plain = text_of(&ctx, sql).await.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(!plain.is_empty(), "Pondra's own SQL has no plain name: {sql}");
        }
    }

    /// A query's error as its SQLSTATE (`codes::of`) and its text, or None where it answers.
    async fn raised(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Option<(&'static str, String)> {
        let e = anyhow::anyhow!(text_of(ctx, sql).await.err()?);
        Some((crate::codes::of(&e), e.to_string()))
    }

    /// Spark's `+`, `-` and `*` as Spark 4 runs them with ANSI on (`TryArith::strict`, which `spark_add`… name): a whole number
    /// that overflows its type raises 22003 with Spark's words (the try form's name follows the op; a BIGINT or an INT says
    /// `[ARITHMETIC_OVERFLOW]`, a SMALLINT or a TINYINT `[BINARY_ARITHMETIC_OVERFLOW]` with its values), also written with
    /// literals; one step inside the edge is the number; NULL is NULL; a column raises where one row overflows; a date and
    /// days, and a DECIMAL with an integer, are as Spark answers them; two dates are DataFusion's own `-`.
    #[tokio::test]
    async fn spark_s_arithmetic_raises_where_whole_numbers_overflow() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        for (sql, said) in [
            ("SELECT spark_add(9223372036854775807, 1)", "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead."),
            ("SELECT spark_subtract(-9223372036854775807, 2)", "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_subtract' to tolerate overflow and return NULL instead."),
            ("SELECT spark_multiply(9223372036854775807, 2)", "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_multiply' to tolerate overflow and return NULL instead."),
            ("SELECT spark_add(CAST(2147483647 AS INT), CAST(1 AS INT))", "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_add' to tolerate overflow and return NULL instead."),
            ("SELECT spark_subtract(CAST(-2147483648 AS INT), CAST(1 AS INT))", "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_subtract' to tolerate overflow and return NULL instead."),
            ("SELECT spark_multiply(CAST(65536 AS INT), CAST(32768 AS INT))", "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_multiply' to tolerate overflow and return NULL instead."),
            ("SELECT spark_add(CAST(32767 AS SMALLINT), CAST(1 AS SMALLINT))", "[BINARY_ARITHMETIC_OVERFLOW] 32767S + 1S caused overflow. Use `try_add` to ignore overflow problem and return NULL."),
            ("SELECT spark_subtract(CAST(-32768 AS SMALLINT), CAST(1 AS SMALLINT))", "[BINARY_ARITHMETIC_OVERFLOW] -32768S - 1S caused overflow. Use `try_subtract` to ignore overflow problem and return NULL."),
            ("SELECT spark_add(CAST(127 AS TINYINT), CAST(1 AS TINYINT))", "[BINARY_ARITHMETIC_OVERFLOW] 127S + 1S caused overflow. Use `try_add` to ignore overflow problem and return NULL."),
            ("SELECT spark_multiply(CAST(-128 AS TINYINT), CAST(-1 AS TINYINT))", "[BINARY_ARITHMETIC_OVERFLOW] -128S * -1S caused overflow. Use `try_multiply` to ignore overflow problem and return NULL."),
            ("SELECT spark_add(x, 1) FROM (VALUES (1), (9223372036854775807), (3)) AS t(x)", "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead."),
        ] {
            let (code, text) = raised(&ctx, sql).await.unwrap_or_else(|| panic!("{sql} answers, where Spark's raises"));
            assert_eq!(code, "22003", "{sql}: Spark's SQLSTATE");
            assert!(text.contains(said), "{sql}: {text}");
        }
        for (sql, want) in [
            ("SELECT spark_add(9223372036854775806, 1)", "9223372036854775807"),
            ("SELECT spark_subtract(-9223372036854775807, 1)", "-9223372036854775808"),
            ("SELECT spark_multiply(4611686018427387903, 2)", "9223372036854775806"),
            ("SELECT spark_add(CAST(2147483646 AS INT), CAST(1 AS INT))", "2147483647"),
            ("SELECT spark_multiply(CAST(65535 AS INT), CAST(32768 AS INT))", "2147450880"),
            ("SELECT spark_add(CAST(32766 AS SMALLINT), CAST(1 AS SMALLINT))", "32767"),
            ("SELECT spark_subtract(CAST(-127 AS TINYINT), CAST(1 AS TINYINT))", "-128"),
            ("SELECT spark_multiply(CAST(-64 AS TINYINT), CAST(2 AS TINYINT))", "-128"),
            ("SELECT spark_add(CAST(NULL AS BIGINT), 9223372036854775807)", "NULL"),
            ("SELECT spark_subtract(CAST(NULL AS INT), CAST(1 AS INT))", "NULL"),
            ("SELECT spark_add(x, 1) FROM (VALUES (CAST(NULL AS BIGINT)), (9223372036854775806)) AS t(x)", "NULL"),
            ("SELECT spark_add(DATE '2024-01-01', 1)", "2024-01-02"),
            ("SELECT spark_add(1.5, 2)", "3.5"),
        ] {
            assert_eq!(text_of(&ctx, sql).await.unwrap(), want, "{sql}");
        }
        let dates = text_of(&ctx, "SELECT spark_subtract(DATE '2024-03-01', DATE '2024-01-01')").await.unwrap();
        assert_eq!(dates, text_of(&ctx, "SELECT DATE '2024-03-01' - DATE '2024-01-01'").await.unwrap(), "two dates: DataFusion's own `-`");
    }

    /// Spark's `sum` as `spark_sum` (`sums.rs`) runs it: DataFusion's, but a BIGINT sum past its range raises 22003 with
    /// Spark's words, plain, grouped (over 100 groups, one of them overflowing) and as a running window; a sum that fits is
    /// DataFusion's answer, with NULLs too, and all NULL is NULL; a sum of INTs is a BIGINT; DISTINCT, DOUBLEs and DECIMALs
    /// are DataFusion's own, of the same type and value.
    #[tokio::test]
    async fn spark_s_sum_raises_where_a_bigint_overflows() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let words = "[ARITHMETIC_OVERFLOW] long overflow";
        let grouped_overflow = "SELECT k, spark_sum(x) FROM (SELECT value % 100 AS k, CASE WHEN value = 5 THEN 9223372036854775807 ELSE 1 END AS x FROM range(10000)) AS t GROUP BY k";
        for sql in [
            "SELECT spark_sum(x) FROM (VALUES (9223372036854775807), (1)) AS t(x)",
            "SELECT k, spark_sum(x) FROM (VALUES (1, 1), (2, 9223372036854775807), (2, 1), (3, 5)) AS t(k, x) GROUP BY k",
            grouped_overflow,
            "SELECT spark_sum(x) OVER (ORDER BY y) FROM (VALUES (1, 9223372036854775807), (2, 1)) AS t(y, x)",
        ] {
            let (code, text) = raised(&ctx, sql).await.unwrap_or_else(|| panic!("{sql} answers, where Spark's raises"));
            assert_eq!(code, "22003", "{sql}: Spark's SQLSTATE");
            assert!(text.contains(words), "{sql}: {text}");
        }
        // (100 groups of 100 rows, each group's sum by `spark_sum` and by `sum`: all 100 the same)
        let grouped = "SELECT k, spark_sum(x) AS s, sum(x) AS d FROM (SELECT value % 100 AS k, value AS x FROM range(10000)) AS t GROUP BY k";
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM ({grouped}) AS g")).await.unwrap(), "100");
        assert_eq!(text_of(&ctx, &format!("SELECT count(*) FROM ({grouped}) AS g WHERE s = d")).await.unwrap(), "100");
        for (sql, want) in [
            ("SELECT spark_sum(x) FROM (VALUES (1), (NULL), (2)) AS t(x)", "3"),
            ("SELECT spark_sum(x) FROM (VALUES (9223372036854775806), (1)) AS t(x)", "9223372036854775807"),
            ("SELECT spark_sum(x) FROM (VALUES (CAST(NULL AS BIGINT)), (CAST(NULL AS BIGINT))) AS t(x)", "NULL"),
            ("SELECT s FROM (SELECT k, spark_sum(x) AS s FROM (VALUES (1, 1), (1, NULL), (2, 2)) AS t(k, x) GROUP BY k) AS g ORDER BY k", "1"),
            ("SELECT spark_sum(x) FROM (VALUES (CAST(2147483647 AS INT)), (CAST(1 AS INT))) AS t(x)", "2147483648"),
            ("SELECT arrow_typeof(spark_sum(x)) FROM (VALUES (CAST(1 AS INT))) AS t(x)", "Int64"),
        ] {
            assert_eq!(text_of(&ctx, sql).await.unwrap(), want, "{sql}");
        }
        // (DataFusion's own `sum` for a DOUBLE, a DECIMAL, a BIGINT that fits and an INT: the same value and the same type)
        for values in [
            "(VALUES (CAST(1.5 AS DOUBLE)), (CAST(2.25 AS DOUBLE)), (NULL)) AS t(x)",
            "(VALUES (CAST(1.5 AS DECIMAL(10, 2))), (CAST(2.25 AS DECIMAL(10, 2)))) AS t(x)",
            "(VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT))) AS t(x)",
            "(VALUES (CAST(1 AS INT)), (CAST(2 AS INT))) AS t(x)",
            "(VALUES (CAST(1.5 AS DOUBLE)), (CAST(1.5 AS DOUBLE)), (CAST(2.25 AS DOUBLE))) AS t(x)",
        ] {
            for (ours, theirs) in [("spark_sum(x)", "sum(x)"), ("arrow_typeof(spark_sum(x))", "arrow_typeof(sum(x))"), ("spark_sum(DISTINCT x)", "sum(DISTINCT x)")] {
                let a = text_of(&ctx, &format!("SELECT {ours} FROM {values}")).await.unwrap();
                let b = text_of(&ctx, &format!("SELECT {theirs} FROM {values}")).await.unwrap();
                assert_eq!(a, b, "{ours} of {values}");
            }
        }
    }

    /// `spark_sum(DISTINCT x)` over BIGINTs is checked like `spark_sum(x)` (audit 12-06 L5): the distinct values raise 22003
    /// with Spark's words where their sum is past a BIGINT (DataFusion's would wrap), in a window's frame and beside another
    /// DISTINCT too; a sum that fits is the number; none is NULL.
    #[tokio::test]
    async fn spark_s_distinct_sum_raises_where_a_bigint_overflows() {
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        for sql in [
            "SELECT spark_sum(DISTINCT x) FROM (VALUES (9223372036854775807), (1), (1)) AS t(x)",
            "SELECT spark_sum(DISTINCT x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (9223372036854775807, 1), (1, 2)) AS t(x, y) ORDER BY y DESC",
            // (beside another DISTINCT, the plan keeps the distinct sum: a lone one becomes a sum over a GROUP BY, `Total`)
            "SELECT spark_sum(DISTINCT x), count(DISTINCT y) FROM (VALUES (9223372036854775807, 1), (1, 2), (1, 3)) AS t(x, y)",
        ] {
            let (code, text) = raised(&ctx, sql).await.unwrap_or_else(|| panic!("{sql} answers, where Spark's raises"));
            assert_eq!(code, "22003", "{sql}: Spark's SQLSTATE");
            assert!(text.contains("[ARITHMETIC_OVERFLOW] long overflow"), "{sql}: {text}");
        }
        for (sql, want) in [
            ("SELECT spark_sum(DISTINCT x) FROM (VALUES (1), (1), (2)) AS t(x)", "3"),
            ("SELECT spark_sum(DISTINCT x), count(DISTINCT y) FROM (VALUES (1, 1), (1, 2), (2, 2)) AS t(x, y)", "3"),
            ("SELECT spark_sum(DISTINCT x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (2, 1), (2, 2), (5, 3)) AS t(x, y) ORDER BY y DESC", "7"),
            ("SELECT spark_sum(DISTINCT x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (2, 1), (2, 2), (5, 3)) AS t(x, y) ORDER BY y LIMIT 2 OFFSET 1", "2"),
            ("SELECT spark_sum(DISTINCT x) FROM (VALUES (CAST(NULL AS BIGINT)), (CAST(NULL AS BIGINT))) AS t(x)", "NULL"),
            ("SELECT spark_sum(DISTINCT x) FROM (VALUES (CAST(1 AS BIGINT)), (CAST(1 AS BIGINT))) AS t(x) WHERE x > 5", "NULL"),
        ] {
            assert_eq!(text_of(&ctx, sql).await.unwrap(), want, "{sql}");
        }
    }

    /// The names a session has as functions (scalar, aggregate, window and table), lower-cased and sorted.
    fn function_names(ctx: &datafusion::prelude::SessionContext) -> std::collections::BTreeSet<String> {
        let state = ctx.state();
        state.scalar_functions().keys().chain(state.aggregate_functions().keys()).chain(state.window_functions().keys())
            .chain(state.table_functions().keys()).map(|n| n.to_lowercase()).collect()
    }

    /// The names `add` registers beyond a plain session's are the spark set's, and `kept::SPARK_NAMES` is them: the lean build
    /// refuses each by name (`kept::spark_function`), so the list must stay the spark set's own. A mismatch prints the new names
    /// as a Rust array literal, to paste into kept.rs.
    #[test]
    fn spark_names_are_listed() {
        use datafusion::prelude::SessionContext;
        let plain = function_names(&SessionContext::new());
        let added: Vec<String> = function_names(&super::add(SessionContext::new())).difference(&plain).cloned().collect();
        let listed = crate::kept::SPARK_NAMES.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let literal = added.iter().map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", ");
        assert_eq!(added, listed, "kept::SPARK_NAMES is out of date; the spark set adds: &[{literal}]");
    }
}
