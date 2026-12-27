//! Postgres's functions that BI tools and drivers send through every door, not only in catalog queries:
//! array bounds (Grafana, pgjdbc), `format` (Metabase), `quote_*` and `parse_ident` (Grafana),
//! `to_char`, `to_date` and `to_timestamp` with Postgres's templates (Superset, Metabase), and
//! `generate_series` over any integers and numerics (DataFusion's takes only BIGINT). Registered in every session
//! (`engine::session`); the catalog's own are `pg_catalog.rs`'s. The text and templates follow Postgres 16
//! (`pg_text.rs`, `pg_formats.rs`); this file is only how they meet DataFusion.

use crate::pg_json::is_text;
use crate::codes::refused;
use crate::moment_format::{Format, Formats};
use crate::{pg_formats, pg_text};
use datafusion::arrow::array::builder::{ListBuilder, StringBuilder};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, IntervalMonthDayNanoType, IntervalUnit, Schema, TimeUnit};
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{exec_err, Result, ScalarValue, UnnestOptions};
use datafusion::config::ConfigOptions;
use datafusion::datasource::{MemTable, ViewTable};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, Expr, LogicalPlanBuilder, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast;
use std::ops::ControlFlow;
use std::sync::Arc;

// ---------------------------------------------------------------- the builder
// (how a function meets DataFusion: every Postgres function the core registers is made with these)
use pondra_base::columnar;
pub(crate) use pondra_base::columnar::{function, int_arg, text_arg, texts_out};

/// The field metadata that marks an answer's column with its Postgres type (`uuid`, `json`, `jsonb`): the port reads it, other
/// doors pass it by. The column types section's (`column_types::MARK`).
pub use crate::column_types::MARK;

/// `function`, whose answers are JSON text marked `mark` ("json" or "jsonb"): the column they make is sent as that type.
pub(crate) fn marked(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, mark: Option<&'static str>, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    // (the mark rides on the field the function returns, so a projection of it keeps it: the port sends json as json)
    pondra_base::columnar::with_field(name, signature, returns, move |f, _| as_marked(f, mark), body)
}

/// `function`, whose answers are JSON exactly when its first argument is (`doc -> 'a'` of a JSON column is JSON, of a
/// text one text, as Postgres has the operator for JSON only): the mark is the first argument's, if it is JSON's.
pub(crate) fn follows_json(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    pondra_base::columnar::with_field(name, signature, returns, |f, args| as_marked(f, args.first().and_then(json_mark)), body)
}

/// A field marked with a Postgres type, where it has one.
fn as_marked(field: Field, mark: Option<&str>) -> Field {
    match mark.map(|m| (m, crate::column_types::named(m))) {
        Some((_, Some(t))) => crate::column_types::mark(field, t),
        // (no column's type: a catalog query's `regclass`, an oid that is shown by name, `pg_catalog::Shown`)
        Some((m, None)) => field.with_metadata(std::collections::HashMap::from([(MARK.to_string(), m.to_string())])),
        None => field,
    }
}

/// A field's JSON mark, if it has one (`json` or `jsonb`).
fn json_mark(f: &FieldRef) -> Option<&str> { f.metadata().get(MARK).map(String::as_str).filter(|m| matches!(*m, "json" | "jsonb")) }

/// Postgres's functions in every session, a page's too, as the `postgres` extension's function set: its JSON (operators
/// planned ahead of the others, `pg_json::planned`), what its clients send (`format()`, `array_upper()`,
/// `to_char(ts, 'YYYY-MM')`, below) and its casts' functions (`gen_random_uuid()`, `uuidv7()`, `pg_typeof(x)`).
pub static POSTGRES: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "postgres",
    requires: &["engine"],
    register: |r| {
        [&crate::pg_column_types::UUID, &crate::pg_column_types::JSON, &crate::pg_column_types::JSONB].into_iter().for_each(|t| r.section_mut::<crate::column_types::ColumnTypes>().add(t));
        r.section_mut::<crate::engine::Functions>().add("postgres", |ctx| {
            let ctx = crate::pg_json::planned(ctx);
            register(&ctx);
            crate::pg_casts::register(&ctx);
            ctx
        });
        r.section_mut::<crate::passes::Passes>().add(crate::pg_casts::types_pass()); // (whether a statement may name a type of one's own, a jsonb document or a JSON set function)
        r.section_mut::<crate::passes::Passes>().add(crate::pg_casts::placed_pass()); // (a compared placeholder whose value would be read written there)
        r.section_mut::<crate::front::Trees>().add(crate::pg_casts::tree_pass()); // (its casts and JSON set functions in a statement's tree)
        r.section_mut::<crate::casts::CastReaders>().0.push(crate::casts::CastReader { takes: crate::pg_bytea::to_bytes, read: crate::pg_bytea::read }); // (a text cast to a bytea read as Postgres's, or DuckDB's where Postgres refuses it)
        r.section_mut::<crate::casts::CastReaders>().0.push(crate::casts::CastReader { takes: crate::pg_bytea::may_meet, read: crate::pg_bytea::beside }); // (and a quoted text that meets a bytea)
        r.section_mut::<crate::casts::CastReaders>().0.extend([crate::jsonb_order::CHOSEN, crate::jsonb_order::INTEGERS]); // (a CASE or a COALESCE of jsonb is one; a JSON number cast to an integer)
        #[cfg(feature = "lake")]
        r.section_mut::<crate::statement::Stamps>().add(crate::pg_types::stamp); // (an answer's uuid and json columns named so at every door: `statement::stamp`)
        #[cfg(feature = "lake")]
        r.section_mut::<crate::lake_state::Registered>().add::<crate::pg_catalog::Listed>(); // (the sessions' functions as listed, for information_schema's routines and parameters)
    },
};

pub fn register(ctx: &SessionContext) {
    for name in ["generate_series", "range"] {
        if let Ok(f) = ctx.table_function(name) {
            ctx.register_udtf(name, Arc::new(Series { name, inner: f.function().clone() }));
        }
    }
    let pure = |n: usize| Signature::any(n, Volatility::Immutable);
    ctx.register_udf(function("array_lower", pure(2), |_| DataType::Int32, |a, n| bound(a, n, "array_lower")));
    ctx.register_udf(function("array_upper", pure(2), |_| DataType::Int32, |a, n| bound(a, n, "array_upper")));
    ctx.register_udf(format_udf());
    // (width_bucket takes four numbers, or an operand and an array of thresholds: one name, so one function, by its count)
    let two_or_four = Signature::one_of(vec![TypeSignature::Any(2), TypeSignature::Any(4)], Volatility::Immutable);
    let numbers = Arc::new(function("width_bucket", two_or_four, |_| DataType::Int32, |a, n| match a.len() {
        4 => pondra_base::pg_numbers::width_bucket(a, n),
        _ => pondra_base::pg_numbers::width_bucket_in(a, n),
    }));
    // (the function that was there, DataFusion's, takes three intervals or durations: ours refuses them)
    let kernel = match ctx.udf("width_bucket") {
        Ok(had) => match had.inner().downcast_ref::<WidthBucket>() {
            Some(ours) => ours.kernel.clone(), // (a session made from one that has ours)
            None => Some(had.clone()),
        },
        Err(_) => None,
    };
    ctx.register_udf(WidthBucket::udf(numbers, kernel));
    ctx.register_udf(function("scale", pure(1), |_| DataType::Int32, pondra_base::pg_numbers::scale));
    ctx.register_udf(function("min_scale", pure(1), |_| DataType::Int32, pondra_base::pg_numbers::min_scale));
    ctx.register_udf(function("quote_ident", pure(1), |_| DataType::Utf8, |a, _| each(&a[0], |s| Some(pg_text::quote_ident(s)))));
    ctx.register_udf(function("quote_literal", pure(1), |_| DataType::Utf8, |a, _| Ok(texts_out(quoted_arg(&a[0])?.into_iter().map(|v| v.map(|s| pg_text::quote_literal(&s)))))));
    ctx.register_udf(function("quote_nullable", pure(1), |_| DataType::Utf8, |a, _| {
        Ok(texts_out(quoted_arg(&a[0])?.into_iter().map(|v| Some(v.map_or_else(|| "NULL".into(), |s| pg_text::quote_literal(&s))))))
    }));
    let one_or_two = Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable);
    ctx.register_udf(function("parse_ident", one_or_two, |_| DataType::new_list(DataType::Utf8, true), parse_ident));
    ctx.register_udf(function("pondra_options", pure(2), |_| DataType::new_list(DataType::Utf8, true), options));
    ctx.register_udtf("pg_partition_tree", Arc::new(PartitionTree)); // (nothing here is partitioned: see `PartitionTree`)
    ctx.register_udf(crate::similar_to::udf().as_ref().clone()); // (Postgres's own name for it: `similar_to` rewrites SIMILAR TO with it)
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Sleep(Signature::any(1, Volatility::Volatile)))).into_scalar_udf());
    for (name, kind) in [("to_char", Kind::Char), ("to_date", Kind::Date), ("to_timestamp", Kind::Timestamp)] {
        if let Ok(inner) = ctx.udf(name) {
            ctx.register_udf(templated(inner, kind, crate::zones::elsewhere(ctx.copied_config().options())));
        }
    }
    if let Ok(inner) = ctx.udf("date_trunc") {
        ctx.register_udf(pondra_base::date_trunc::over(inner));
    }
    pondra_base::date_diff::functions().into_iter().for_each(|f| ctx.register_udf(f));
    // (DataFusion's `to_char` is `date_format` too, and stays so under that name alone: a session built again from this
    // one registers each function under all its names, so left as it was it took `to_char` back in some sessions)
    if let Ok(date_format) = ctx.udf("date_format") {
        ctx.register_udf(crate::duck_lists::alone(date_format, "date_format"));
    }
    // (over DataFusion's of the same names, under every alias they had, so a session built again from this one keeps them)
    let whole = pondra_base::pg_arrays::functions().into_iter().chain(pondra_base::interval_math::functions()).chain(pondra_base::pg_matches::functions()).chain([pondra_base::pg_numbers::to_number()]);
    for f in whole {
        let aliases = ctx.udf(f.name()).map(|had| had.aliases().to_vec()).unwrap_or_default();
        let name = f.name().to_string();
        ctx.register_udf(crate::duck_lists::with_aliases(Arc::new(f), &name, aliases));
    }
    // (Spark's kernel answers NULL for a part that doesn't fit an interval: Postgres refuses it, and `try_make_interval` keeps the
    // NULL under the name `sparksql::rules` writes it as)
    if let Ok(kernel) = ctx.udf("make_interval") {
        let kernel = kernel.inner().downcast_ref::<Interval>().map_or(kernel.clone(), |ours| ours.kernel.clone()); // (a session made from one that has ours)
        ctx.register_udf(Interval::udf("make_interval", kernel.clone(), true));
        ctx.register_udf(Interval::udf("pondra_try_make_interval", kernel, false));
    }
    crate::pg_bytea::register(ctx);
    // (DataFusion's strpos goes by `instr` too, which DuckDB has as a BIGINT of its own: `pg_bytea` registers strpos with
    // that alias, so here strpos is made again under `position` alone, an INTEGER still, and `instr` is made over it)
    let strpos = crate::pg_bytea::strpos();
    ctx.register_udf(crate::duck_lists::with_aliases(strpos.clone(), "strpos", vec!["position".into()]));
    ctx.register_udf(crate::duck_lists::bigint(strpos, "instr"));
}

/// `generate_series(1, array_upper(…, 1))`: DataFusion's series take only BIGINT literals, and Postgres's
/// clients pass INTEGER ones (pgjdbc's type cache, Grafana's schema lookups), so any integer literal is
/// taken as a BIGINT (and a NULL of one as NULL: no rows, as in Postgres). Its timestamps take only nanoseconds,
/// so a timestamp literal of any other unit is taken as a nanosecond one of the same zone. What it hasn't is the list the
/// function of the same name makes, a row an item (`listed`): numerics (`generate_series(1.1, 4, 1.3)`), a step by an
/// interval of parts both ways (`1 day -01:00`), which it took as one going back and gave no rows, and dates and times past
/// what nanoseconds hold (1677 to 2262).
#[derive(Debug)]
struct Series {
    name: &'static str,
    inner: Arc<dyn TableFunctionImpl>,
}

impl Series {
    /// The rows of the list that the function of this name makes of `args`; none where it is NULL.
    fn listed(&self, args: Vec<Expr>, session: &dyn datafusion::catalog::Session) -> Result<Arc<dyn TableProvider>> {
        let Some(list) = session.scalar_functions().get(self.name) else { return exec_err!("{} takes no such arguments in a FROM", self.name) };
        let row = LogicalPlanBuilder::empty(true).project([list.call(args).alias("value")])?;
        let rows = row.unnest_column_with_options("value", UnnestOptions::new().with_preserve_nulls(false))?.build()?;
        Ok(Arc::new(ViewTable::new(rows, None))) // (its plan is read in its place)
    }
}

impl TableFunctionImpl for Series {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        // (a day too many for nanoseconds: 2^63 of them are 106,751.99 days)
        let far = args.exprs().iter().any(|e| match e {
            Expr::Literal(v, _) if matches!(v.data_type(), DataType::Date32 | DataType::Timestamp(..)) => {
                matches!(v.cast_to(&DataType::Date32), Ok(ScalarValue::Date32(Some(d))) if d.unsigned_abs() > 106_750)
            }
            _ => false,
        });
        let widened = args.exprs().iter().map(|e| match e {
            Expr::Literal(v, _) if v.data_type().is_integer() && (v.is_null() || v.data_type() != DataType::Int64) => {
                Ok(Expr::Literal(if v.is_null() { ScalarValue::Null } else { v.cast_to(&DataType::Int64)? }, None))
            }
            Expr::Literal(v, _) if !far && matches!(v.data_type(), DataType::Timestamp(unit, _) if unit != TimeUnit::Nanosecond) => {
                let DataType::Timestamp(_, zone) = v.data_type() else { unreachable!("a timestamp, by the guard") };
                Ok(Expr::Literal(v.cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, zone))?, None))
            }
            e => Ok(e.clone()),
        }).collect::<Result<Vec<_>>>()?;
        let step = match widened.get(2) {
            Some(Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(v)), _)) => [v.months.into(), v.days.into(), v.nanoseconds],
            Some(Expr::Literal(ScalarValue::Int64(Some(n)), _)) => [0, 0, *n],
            _ => [0, 0, 1], // (none, a NULL, or one the function reads itself)
        };
        if step == [0; 3] {
            return Err(crate::duck_lists::no_step());
        }
        let both_ways = step.iter().any(|n| *n < 0) && step.iter().any(|n| *n > 0);
        if both_ways || far || widened.iter().any(|e| matches!(e, Expr::Literal(v, _) if v.data_type().is_decimal())) {
            // (a FROM's series over DATEs is of TIMESTAMPs, where the list is of DATEs)
            let dated = widened.into_iter().map(|e| match e {
                Expr::Literal(v, _) if v.data_type() == DataType::Date32 => Ok(Expr::Literal(v.cast_to(&DataType::Timestamp(TimeUnit::Microsecond, None))?, None)),
                e => Ok(e),
            });
            return self.listed(dated.collect::<Result<Vec<_>>>()?, args.session());
        }
        self.inner.call_with_args(TableFunctionArgs::new(&widened, args.session()))
    }
}

/// `array_lower(a, d)` and `array_upper(a, d)`: an array's bounds in its `d`th dimension, from 1 to its
/// length (Postgres's arrays here always start at 1); NULL for an empty or NULL array, or a dimension it
/// doesn't have. A dimension past the first is its first element's, as Postgres's arrays are rectangular.
fn bound(a: &[ArrayRef], n: usize, name: &str) -> Result<ArrayRef> {
    if !matches!(a[0].data_type(), DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) | DataType::Null) {
        return exec_err!("{name} takes an array, not {}", a[0].data_type());
    }
    let dims = int_arg(&a[1])?;
    let upper = name == "array_upper";
    Ok(Arc::new(Int32Array::from_iter((0..n).map(|i| {
        let len = length(&a[0], i, dims[i]?)?;
        (len > 0).then_some(if upper { len as i32 } else { 1 })
    }))))
}

/// The length of row `i`'s list in dimension `dim`.
fn length(a: &ArrayRef, i: usize, dim: i64) -> Option<usize> {
    if dim < 1 || a.is_null(i) {
        return None;
    }
    let items = list_at(a, i)?;
    match dim {
        1 => Some(items.len()),
        _ if items.is_empty() => None,
        _ => length(&items, 0, dim - 1),
    }
}

/// Row `i` of a list column, as an array of its items (None when it isn't a list).
fn list_at(a: &ArrayRef, i: usize) -> Option<ArrayRef> {
    match a.data_type() {
        DataType::List(_) => Some(a.as_list::<i32>().value(i)),
        DataType::LargeList(_) => Some(a.as_list::<i64>().value(i)),
        DataType::FixedSizeList(..) => Some(a.as_fixed_size_list().value(i)),
        _ => None,
    }
}

/// `format`, as Postgres writes a value's text: `format('%s', true)` is `t`. `casts::joined` reads a boolean of `concat` with it.
pub(crate) fn format_udf() -> ScalarUDF { function("format", Signature::variadic_any(Volatility::Immutable), |_| DataType::Utf8, format) }

/// `format('%s.%I', a, b)`: each argument as Postgres writes it as text.
fn format(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let template = text_arg(&a[0])?;
    let args = a[1..].iter().map(as_text).collect::<Result<Vec<_>>>()?;
    let rows = (0..n).map(|i| {
        let Some(f) = &template[i] else { return Ok(None) };
        let row: Vec<Option<&str>> = args.iter().map(|c| c[i].as_deref()).collect();
        pg_text::format(f, &row).map(Some).map_err(|e| refused(if e.starts_with("null values") { "22004" } else { "22023" }, format!("format: {e}")))
    });
    Ok(texts_out(rows.collect::<Result<Vec<_>>>()?))
}

/// `make_interval` over a kernel that answers NULL for an interval out of range. Postgres refuses one (22008, as the interval
/// its own parts make is out of range); `refuse` says so, and the try form keeps the NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Interval {
    name: &'static str,
    kernel: Arc<ScalarUDF>,
    refuse: bool,
    signature: Signature,
}

impl Interval {
    fn udf(name: &'static str, kernel: Arc<ScalarUDF>, refuse: bool) -> ScalarUDF {
        let signature = kernel.signature().clone();
        ScalarUDF::new_from_impl(Interval { name, kernel, refuse, signature })
    }
}

impl ScalarUDFImpl for Interval {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.kernel.return_type(types) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::Array as _;
        if !self.refuse {
            return self.kernel.invoke_with_args(args);
        }
        let rows = args.number_rows;
        let inputs = args.args.iter().map(|a| a.to_array(rows)).collect::<Result<Vec<_>>>()?;
        let out = self.kernel.invoke_with_args(args)?.to_array(rows)?;
        // (a NULL answer to non-NULL arguments is a part out of range)
        if (0..rows).any(|i| out.is_null(i) && inputs.iter().all(|a| a.is_valid(i))) {
            return Err(refused("22008", "interval out of range"));
        }
        Ok(ColumnarValue::Array(out))
    }
}

/// `width_bucket`: four numbers, or an operand and thresholds, are ours; three intervals or durations go to `kernel`, the
/// function that was there, which takes them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct WidthBucket {
    numbers: Arc<ScalarUDF>,
    kernel: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

impl WidthBucket {
    fn udf(numbers: Arc<ScalarUDF>, kernel: Option<Arc<ScalarUDF>>) -> ScalarUDF {
        let signature = numbers.signature().clone();
        ScalarUDF::new_from_impl(WidthBucket { numbers, kernel, signature })
    }

    /// Whether the arguments are the bounds and count that the kernel takes: three intervals or durations, then a count.
    fn takes_kernel(types: &[DataType]) -> bool {
        types.len() == 4
            && types[..3].iter().all(|t| matches!(t, DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano) | DataType::Duration(TimeUnit::Microsecond)))
    }
}

impl ScalarUDFImpl for WidthBucket {
    fn name(&self) -> &str { "width_bucket" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match &self.kernel {
            Some(kernel) if Self::takes_kernel(types) => kernel.return_type(types),
            _ => Ok(DataType::Int32),
        }
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types: Vec<DataType> = args.args.iter().map(|a| a.data_type()).collect();
        match &self.kernel {
            Some(kernel) if Self::takes_kernel(&types) => {
                // (the kernel takes the count as a BIGINT)
                args.args[3] = args.args[3].cast_to(&DataType::Int64, None)?;
                kernel.invoke_with_args(args)
            }
            _ => self.numbers.invoke_with_args(args),
        }
    }
}

/// `parse_ident('crm."Sales"')`: the parts of a qualified name, unquoted.
fn parse_ident(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let list = DataType::new_list(DataType::Utf8, true);
    if n == 0 {
        return Ok(datafusion::arrow::array::new_empty_array(&list));
    }
    let names = text_arg(&a[0])?;
    let strict = match a.get(1) {
        Some(b) => cast(b, &DataType::Boolean)?.as_boolean().iter().collect(),
        None => vec![Some(true); n],
    };
    let rows = (0..n).map(|i| match (&names[i], strict[i]) {
        (Some(name), Some(strict)) => {
            let parts = pg_text::parse_ident(name, strict).map_err(|e| refused("22023", format!("parse_ident: {e}")))?;
            let parts: Vec<ScalarValue> = parts.into_iter().map(|p| ScalarValue::Utf8(Some(p))).collect();
            Ok(ScalarValue::List(ScalarValue::new_list_nullable(&parts, &DataType::Utf8)))
        }
        _ => ScalarValue::try_from(&list),
    });
    ScalarValue::iter_to_array(rows.collect::<Result<Vec<_>>>()?)
}

/// `pg_sleep(seconds)`, which tools, tests and health checks call: waits each row's seconds in turn, as Postgres does
/// (`pg_sleep(x) FROM t` waits their sum; a NULL, a negative or a NaN waits nothing), and answers Postgres's `void` as the
/// empty text it sends (NULL for NULL). Asynchronous, so a wait holds no thread; a statement stopped while it waits (its
/// statement_timeout, a cancel, a client that went: `pg::messages`' `gone`) drops the wait with its plan. Postgres, whose
/// `client_connection_check_interval` is off by default, lets a `pg_sleep('infinity')` from a client gone wait on, and so
/// did this door, on one of its node's turns (12-20 audit L7). A page waits on the page's timer.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sleep(Signature);

impl ScalarUDFImpl for Sleep {
    fn name(&self) -> &str { "pg_sleep" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> { exec_err!("pg_sleep is asynchronous") }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Sleep {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let seconds = args.args[0].to_array(args.number_rows)?;
        let strict = datafusion::arrow::compute::CastOptions { safe: false, ..Default::default() }; // ('soon' is refused, not NULL)
        let seconds = datafusion::arrow::compute::cast_with_options(&seconds, &DataType::Float64, &strict)?;
        let seconds = seconds.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        let wait: f64 = seconds.iter().flatten().filter(|s| *s > 0.0).sum();
        let answer = texts_out(seconds.iter().map(|s| s.map(|_| String::new())));
        if wait > 0.0 {
            // (past what a Duration holds, or infinite: until the statement is stopped, as Postgres waits)
            tokio::time::sleep(std::time::Duration::try_from_secs_f64(wait).unwrap_or(std::time::Duration::MAX)).await;
        }
        Ok(ColumnarValue::Array(answer))
    }
}

/// A text function of one argument, NULL where it is.
fn each(a: &ArrayRef, f: impl Fn(&str) -> Option<String>) -> Result<ArrayRef> {
    Ok(texts_out(as_text(a)?.into_iter().map(|v| v.and_then(|s| f(&s)))))
}

/// What `quote_literal` and `quote_nullable` quote: a boolean as `true` or `false`, as Postgres quotes it. Elsewhere a boolean
/// is `t` or `f` (`as_text`, which `format` and `concat_ws` write), so this is the quoting's own.
fn quoted_arg(a: &ArrayRef) -> Result<Vec<Option<String>>> {
    match a.data_type() {
        DataType::Boolean => Ok(a.as_boolean().iter().map(|v| v.map(|b| b.to_string())).collect()),
        _ => as_text(a),
    }
}

/// A value as Postgres writes it as text: booleans as `t` and `f`, timestamps with a space, not a `T`, a list as `{1,2}`.
fn as_text(a: &ArrayRef) -> Result<Vec<Option<String>>> {
    Ok(match a.data_type() {
        DataType::Boolean => a.as_boolean().iter().map(|v| v.map(|b| if b { "t" } else { "f" }.to_string())).collect(),
        DataType::Timestamp(..) => text_arg(a)?.into_iter().map(|v| v.map(|s| s.replacen('T', " ", 1))).collect(),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
            let text = |i: usize| (!a.is_null(i)).then(|| crate::casts::array_out(&crate::duck_lists::items_of(a, i))).transpose();
            (0..a.len()).map(text).collect::<Result<_>>()?
        }
        _ => text_arg(a)?,
    })
}

/// What a templated function answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Char,
    Date,
    Timestamp,
}

/// `to_char(ts, 'YYYY-MM-DD')`, `to_date(text, 'DD Mon YYYY')`, `to_timestamp(text, 'HH24:MI')`: a format
/// with no `%` is a Postgres template, read as Postgres 16 reads it; one with `%` (chrono's) is DataFusion's,
/// and so is every other call (`to_timestamp(epoch)`, several formats). A number to `to_char` is `pg_numbers::to_char`'s.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Templated {
    inner: Arc<ScalarUDF>,
    signature: Signature,
    kind: Kind,
    /// The session's zone where it isn't UTC: a template writes a zoned timestamp's wall clock there, and reads one.
    zone: Option<String>,
}

/// `inner`, reading Postgres's templates on `zone`'s clock.
fn templated(inner: Arc<ScalarUDF>, kind: Kind, zone: Option<String>) -> ScalarUDF {
    let signature = Signature::user_defined(inner.signature().volatility);
    ScalarUDF::new_from_impl(Templated { inner, signature, kind, zone })
}

impl ScalarUDFImpl for Templated {
    fn name(&self) -> &str { self.inner.name() }
    fn signature(&self) -> &Signature { &self.signature }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [t, _] if self.kind == Kind::Char && t.is_numeric() => Ok(vec![t.clone(), DataType::Utf8]),
            [t, f] if self.kind == Kind::Char && is_span(t) && (is_text(f) || f.is_null()) => {
                let whole = match t {
                    DataType::Interval(_) => DataType::Interval(IntervalUnit::MonthDayNano),
                    DataType::Duration(_) => DataType::Duration(TimeUnit::Microsecond),
                    _ => DataType::Time64(TimeUnit::Microsecond),
                };
                Ok(vec![whole, DataType::Utf8])
            }
            // (a NULL template reads as a text, whose answer is NULL)
            [t, DataType::Null] => crate::duck_lists::coerced(&self.inner, &[t.clone(), DataType::Utf8]),
            _ => crate::duck_lists::coerced(&self.inner, types),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { self.inner.return_field_from_args(args) }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(config).map_or_else(|| self.inner.clone(), Arc::new);
        Some(templated(inner, self.kind, crate::zones::elsewhere(config)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.kind == Kind::Char && args.args[0].data_type().is_numeric() {
            return columnar::answered(args, |args| pondra_base::pg_numbers::to_char(&args.args[0].to_array(args.number_rows)?, &args.args[1].to_array(args.number_rows)?));
        }
        // (Postgres's signatures: `to_char(timestamp, text)`, `to_date(text, text)`, `to_timestamp(text, text)`;
        // a number, or a format that isn't text, is DataFusion's call: `to_timestamp(123.5, name)` ignores
        // its format there, and `to_date(x, 12345)` is refused)
        let templates = match args.args.as_slice() {
            [value, f] if is_text(&f.data_type()) && if self.kind == Kind::Char { is_moment(&value.data_type()) || is_span(&value.data_type()) } else { is_text(&value.data_type()) } => Formats::of(f, Read::of)?,
            [value] | [value, _] if self.kind == Kind::Timestamp => {
                if let Some(moments) = moments(value, args.return_field.data_type())? {
                    return Ok(moments);
                }
                None
            }
            _ => None,
        };
        let Some(templates) = templates else {
            return match self.kind == Kind::Char {
                true => self.by_codes(args),
                false => self.inner.invoke_with_args(args),
            };
        };
        let want = args.return_field.data_type().clone();
        let values = args.args[0].to_array(args.number_rows)?;
        let out = match self.kind {
            Kind::Char if is_span(values.data_type()) => span_to_char(&values, &templates)?,
            Kind::Char => to_char(&values, &templates, self.zone.as_deref())?,
            Kind::Date => read(&values, &templates, |s, t| Ok(pg_formats::to_date(s, t)?.and_time(chrono::NaiveTime::MIN)), DataType::Date32)?,
            Kind::Timestamp => {
                let read = read(&values, &templates, pg_formats::to_timestamp, want.clone())?;
                match &self.zone {
                    // (what a template with no TZH reads is the session's clock, as in Postgres)
                    Some(z) if !templates.each().iter().any(|t| crate::zones::names_zone(&t.text)) => {
                        let clock = cast(&read, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
                        crate::zones::given_in(&clock, z, &want)?
                    }
                    _ => read,
                }
            }
        };
        let out = ColumnarValue::Array(out);
        if out.data_type() == want { Ok(out) } else { out.cast_to(&want, None) }
    }
}

impl Templated {
    /// `to_char` by chrono's codes (`strftime`'s), which DataFusion's reads again for each value: a format of digits, names and
    /// plain text is written here.
    fn by_codes(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (format, one) = match &args.args[..] {
            [x, ColumnarValue::Scalar(f)] => (f.try_as_str().flatten().and_then(Format::chrono), matches!(x, ColumnarValue::Scalar(_))),
            _ => (None, false),
        };
        let (Some(format), Some(x)) = (format, args.args.first()) else { return self.inner.invoke_with_args(args) };
        let values = &x.to_array(if one { 1 } else { args.number_rows })?;
        let own = |i: usize| {
            let one = ScalarFunctionArgs { args: vec![ColumnarValue::Scalar(ScalarValue::try_from_array(values, i)?), args.args[1].clone()], number_rows: 1, ..args.clone() };
            let text = self.inner.invoke_with_args(one)?.to_array(1)?;
            Ok(text.as_string::<i32>().value(0).to_string())
        };
        match format.write(values, &own)? {
            Some(texts) if one => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&texts, 0)?)),
            Some(texts) => Ok(ColumnarValue::Array(texts)),
            None => self.inner.invoke_with_args(args),
        }
    }
}

/// A template of Postgres's, read.
struct Read {
    text: String,
    template: pg_formats::Template,
    /// The same, where it is digits, names and plain text.
    plain: Option<Format>,
    /// Whether a text of all its digits is read by `plain`.
    reads: bool,
}

impl Read {
    /// None where the format is chrono's.
    fn of(text: &str) -> Option<Read> {
        pg_formats::is_template(text).then(|| {
            let template = pg_formats::Template::read(text);
            let plain = Format::template(&template);
            Read { text: text.into(), reads: plain.as_ref().is_some_and(Format::reads), plain, template }
        })
    }
}

/// A date or a timestamp, which Postgres's `to_char` templates write.
fn is_moment(t: &DataType) -> bool { matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) }

/// `to_char` over dates and timestamps: a zoned one as its clock in the session's zone (`zone`, where it isn't UTC) and that
/// clock's offset (OF, TZH, TZM, TZ), and a DATE there as its midnight's, which is a TIMESTAMPTZ to Postgres's `to_char`.
fn to_char(values: &ArrayRef, templates: &Formats<Read>, zone: Option<&str>) -> Result<ArrayRef> {
    use datafusion::arrow::datatypes::TimestampMicrosecondType;
    let instants = DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()));
    let there = match zone {
        Some(z) if !matches!(values.data_type(), DataType::Timestamp(_, None)) => Some((cast(&crate::zones::given_in(values, z, &instants)?, &instants)?, crate::zones::offsets(z)?)),
        _ => None,
    };
    let micros = crate::zones::clock(there.as_ref().map_or(values, |(at, _)| at), zone)?;
    let counts = micros.as_primitive::<TimestampMicrosecondType>();
    let utc = if matches!(values.data_type(), DataType::Timestamp(_, None)) { "" } else { "UTC" }; // (a TIMESTAMP has no zone to name)
    let text = |i: usize, t: &Read| {
        let Some(at) = chrono::DateTime::from_timestamp_micros(counts.value(i)) else { return exec_err!("to_char: a time out of range") };
        let offset = || there.as_ref().map_or_else(|| (0, utc.to_string()), |(at, offset)| offset(at.as_primitive::<TimestampMicrosecondType>().value(i)));
        pg_formats::to_char(at.naive_utc(), &t.template, &offset).or_else(|e| exec_err!("to_char: {e}"))
    };
    if let Some((t, plain)) = templates.one().and_then(|t| Some((t, t.plain.as_ref()?))) {
        if let Some(texts) = plain.write(&micros, &|i| text(i, t))? {
            return Ok(texts);
        }
    }
    let rows = (0..values.len()).map(|i| templates.at(i).filter(|_| counts.is_valid(i)).map(|t| text(i, t)).transpose());
    Ok(texts_out(rows.collect::<Result<Vec<_>>>()?))
}

/// An interval, the time between two timestamps, or a time of day, which Postgres's `to_char` reads as an interval.
fn is_span(t: &DataType) -> bool { matches!(t, DataType::Interval(_) | DataType::Duration(_) | DataType::Time32(_) | DataType::Time64(_)) }

/// `to_char` over intervals and times (`is_span`'s types as `coerce_types` leaves them).
fn span_to_char(values: &ArrayRef, templates: &Formats<Read>) -> Result<ArrayRef> {
    const DAY: i64 = 86_400_000_000;
    let spans: Vec<Option<pg_formats::Span>> = match values.data_type() {
        DataType::Interval(_) => values.as_primitive::<IntervalMonthDayNanoType>().iter().map(|v| v.map(|v| pg_formats::Span { months: v.months, days: v.days, micros: v.nanoseconds / 1000 })).collect(),
        // (the time between two timestamps is whole days and the time left, as Postgres's `-` makes it)
        DataType::Duration(_) => cast(values, &DataType::Int64)?.as_primitive::<Int64Type>().iter().map(|v| v.map(|v| pg_formats::Span { months: 0, days: (v / DAY) as i32, micros: v % DAY })).collect(),
        _ => cast(values, &DataType::Int64)?.as_primitive::<Int64Type>().iter().map(|v| v.map(|micros| pg_formats::Span { micros, ..Default::default() })).collect(),
    };
    let rows = spans.into_iter().enumerate().map(|(i, span)| match (span, templates.at(i)) {
        (Some(s), Some(t)) => pg_formats::span_to_char(s, &t.template).map(Some).map_err(|e| refused(pg_formats::code(&e), format!("to_char: {e}"))),
        _ => Ok(None),
    });
    Ok(texts_out(rows.collect::<Result<Vec<_>>>()?))
}

/// `to_timestamp(n)`, in `want` (None: `value` holds no numbers): whole seconds as they are, any other number the nearest microsecond,
/// counted as a DOUBLE from the year 2000, as Postgres counts it. DataFusion counted nanoseconds, more digits than a DOUBLE has
/// (`1706696130.25::float8` was `.249999872`), cut a NUMERIC's further digits (`0.9999999` was no whole second), and took a NaN as
/// 1970 and a DOUBLE past the year 2262 as that year's last moment: both are refused, as every other number past it is.
fn moments(value: &ColumnarValue, want: &DataType) -> Result<Option<ColumnarValue>> {
    use datafusion::arrow::datatypes::{Float64Type, Int64Type, TimestampNanosecondType};
    let DataType::Timestamp(TimeUnit::Nanosecond, zone) = want else { return Ok(None) };
    let number = value.data_type();
    if !number.is_numeric() {
        return Ok(None);
    }
    const Y2000: i64 = 946_684_800;
    let far = |s: &dyn std::fmt::Display| refused("22008", format!("timestamp out of range: {s} seconds after 1970 are outside the years to_timestamp holds here (1677 to 2262)"));
    let numbers = value.to_array(1)?;
    let moments = match number.is_integer() {
        true => cast(&numbers, &DataType::Int64)?.as_primitive::<Int64Type>().try_unary::<_, TimestampNanosecondType, _>(|s| s.checked_mul(1_000_000_000).ok_or_else(|| far(&s)))?,
        false => cast(&numbers, &DataType::Float64)?.as_primitive::<Float64Type>().try_unary::<_, TimestampNanosecondType, _>(|s| {
            if s.is_nan() {
                return Err(refused("22008", "timestamp cannot be NaN"));
            }
            let micros = ((s - Y2000 as f64) * 1e6).round_ties_even() as i64;
            micros.checked_add(Y2000 * 1_000_000).and_then(|m| m.checked_mul(1000)).ok_or_else(|| far(&s))
        })?,
    };
    let moments: ArrayRef = Arc::new(moments.with_timezone_opt(zone.clone()));
    Ok(Some(match value {
        ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&moments, 0)?),
        ColumnarValue::Array(_) => ColumnarValue::Array(moments),
    }))
}

/// `to_date` and `to_timestamp`: each text as `f` reads it by its template, of type `want`.
fn read(values: &ArrayRef, templates: &Formats<Read>, f: impl Fn(&str, &pg_formats::Template) -> Result<chrono::NaiveDateTime, String>, want: DataType) -> Result<ArrayRef> {
    let texts = cast(values, &DataType::Utf8)?;
    let rows = texts.as_string::<i32>().iter().enumerate().map(|(i, s)| match (s, templates.at(i)) {
        (Some(s), Some(t)) => {
            let plain = t.plain.as_ref().filter(|_| t.reads).and_then(|p| p.read(s)).and_then(chrono::DateTime::from_timestamp_micros);
            let at = match plain {
                Some(at) => Ok(at.naive_utc()),
                None => f(s, &t.template),
            };
            at.and_then(|at| stamp(at, &want)).map(Some).map_err(|e| refused(pg_formats::code(&e), e))
        }
        _ => Ok(None),
    });
    let numbers: ArrayRef = Arc::new(Int64Array::from(rows.collect::<Result<Vec<_>>>()?));
    let numbers = if want == DataType::Date32 { cast(&numbers, &DataType::Int32)? } else { numbers };
    Ok(cast(&numbers, &want)?)
}

/// A timestamp as a number of the unit `want` counts in, or why it doesn't fit (a nanosecond count holds
/// the years 1677 to 2262; Postgres's year 1, a template's default, doesn't).
fn stamp(t: chrono::NaiveDateTime, want: &DataType) -> Result<i64, String> {
    let t = t.and_utc();
    let n = match want {
        DataType::Date32 => Some(t.timestamp().div_euclid(86_400)),
        DataType::Timestamp(TimeUnit::Second, _) => Some(t.timestamp()),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Some(t.timestamp_millis()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Some(t.timestamp_micros()),
        _ => t.timestamp_nanos_opt(),
    };
    n.ok_or_else(|| format!("timestamp out of range: {} is outside the years to_timestamp holds here (1677 to 2262)", t.naive_utc()))
}

/// `pondra_options(opts, 'name')` and `pondra_options(opts, 'value')`: the two columns of `pg_options_to_table(opts)` (a `text[]`
/// of `name=value` options), which `from_calls` unnests side by side. Each element is split at its first `=`: its name is the
/// text before it (the whole element when there is none), its value the text after it (NULL when there is none). A NULL list
/// or element is NULL. The part is `name` or `value`, and nothing else.
fn options(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    if n == 0 {
        return Ok(datafusion::arrow::array::new_empty_array(&DataType::new_list(DataType::Utf8, true)));
    }
    let part = text_arg(&a[1])?.into_iter().next().flatten();
    let name = match part.as_deref() {
        Some("name") => true,
        Some("value") => false,
        _ => return exec_err!("pondra_options takes 'name' or 'value', not {part:?}"),
    };
    let mut out = ListBuilder::new(StringBuilder::new());
    for i in 0..n {
        let Some(items) = list_at(&a[0], i).filter(|_| !a[0].is_null(i)) else {
            out.append(false);
            continue;
        };
        for item in text_arg(&items)? {
            let part = item.and_then(|s| match s.split_once('=') {
                Some((key, value)) => {
                    let text = if name { key } else { value };
                    Some(text.to_string())
                }
                None => name.then(|| s.clone()),
            });
            out.values().append_option(part);
        }
        out.append(true);
    }
    let arr: ArrayRef = Arc::new(out.finish());
    Ok(arr)
}

/// `pg_partition_tree(regclass)`: a relation's partition tree, as Postgres answers it, `(relid, parentrelid, isleaf, level)`.
/// Nothing here is partitioned, so every relation's tree is empty, as Postgres's is for a table that is neither a partition
/// nor partitioned. Its argument is dropped (`from_calls`), so a relation that doesn't exist answers no rows too, where
/// Postgres refuses it 42P01: what a client's catalog read needs, not a check that the name is there.
#[derive(Debug)]
struct PartitionTree;

impl TableFunctionImpl for PartitionTree {
    fn call_with_args(&self, _: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("relid", DataType::UInt32, true),
            Field::new("parentrelid", DataType::UInt32, true),
            Field::new("isleaf", DataType::Boolean, true),
            Field::new("level", DataType::Int32, true),
        ]));
        let table: Arc<dyn TableProvider> = Arc::new(MemTable::try_new(schema, vec![vec![]])?);
        Ok(table)
    }
}

/// The set functions of Postgres's that `from_calls` writes (JSON's and a text's are `pg_json_sets`'): the one list of them.
pub(crate) const FROM_CALLS: &[&str] = &["generate_series", "unnest", "generate_subscripts", "pg_options_to_table", "pg_partition_tree"];

/// Whether a function of Postgres's set (one of `pg_json_sets`', or of the FROM calls `from_calls` writes) is named `n`.
fn postgres_set(n: &str) -> bool { crate::pg_json_sets::is_set_name(n) || FROM_CALLS.iter().any(|f| f.eq_ignore_ascii_case(n)) }

/// Whether the function `n` (in lower case) has an answer that isn't a value for each row: an aggregate, or a set function.
pub(crate) fn apart(n: &str) -> bool { crate::measure_views::is_aggregate(n) || postgres_set(n) }

/// Rewrites the calls in a statement's FROM that DataFusion would plan under other names, or refuse, into the forms it plans,
/// in place (before the passes that read bare names and `UNNEST`). Five steps, each for a call of one of Postgres's set
/// functions, in a FROM item, the LATERAL form too:
/// 1. `pg_catalog.f(…)` is `f(…)`: DataFusion reads the first name part as the function's, so a schema is refused.
/// 2. `unnest(…)` with plain arguments is sqlparser's own `UNNEST`: a function named `unnest` is a table function DataFusion
///    doesn't have, and `UNNEST` is planned as its own, LATERAL when it reads a column (`lateral::functions`).
/// 3. `pg_partition_tree(x)` takes no argument: its answer is the same for every relation, so nothing reads `x`.
/// 4. `pg_options_to_table(x)` is an `UNNEST` of `pondra_options(x, 'name')` and `pondra_options(x, 'value')`, its two
///    columns side by side (named `option_name` and `option_value` unless the alias names its columns); `WITH ORDINALITY`
///    numbers its rows as it numbers unnest's lists (`lateral::functions`), in a column named `ordinality`.
/// 5. `generate_subscripts(x, 1)` is the places of `x`'s elements (`subscripts`).
///
/// Another argument count stays as written. A lambda's `regexp_matches` is no set (`friendly::lambda_matches`), which
/// `pg_json_sets`, next, would read it as; `jsonb '…'` is a cast (`pg_casts::typed_constant`). Whether anything changed.
pub(crate) fn from_calls(s: &mut ast::Statement) -> bool {
    struct FromCalls {
        changed: bool,
    }
    impl ast::VisitorMut for FromCalls {
        type Break = ();

        fn pre_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
            if let Some(new) = rewritten(f) {
                *f = new;
                self.changed = true;
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
            self.changed |= crate::friendly::lambda_matches(e) | crate::pg_casts::typed_constant(e);
            ControlFlow::Continue(())
        }
    }
    let mut v = FromCalls { changed: false };
    let _ = crate::walk::visit_mut(s, &mut v);
    v.changed
}

/// `generate_subscripts(x, 1)` in a FROM as an `UNNEST` of the numbers it gives, one for each element of `x`: from 1, or from 0 where
/// `x` is a catalog's vector (`vector`: `pg_catalog.rs`). Its column is named as Postgres names it: by the alias, or by the function
/// where it has none. Another dimension than the first, or an order, stays as written.
pub(crate) fn subscripts(f: &ast::TableFactor, vector: impl Fn(&ast::Expr) -> bool) -> Option<ast::TableFactor> {
    let (name, args, alias, with_ordinality) = match f {
        ast::TableFactor::Table { name, args: Some(a), alias, with_ordinality, .. } => (name, &a.args, alias, *with_ordinality),
        ast::TableFactor::Function { name, args, alias, with_ordinality, .. } => (name, args, alias, *with_ordinality),
        _ => return None,
    };
    if !["generate_subscripts", "pg_catalog.generate_subscripts"].contains(&name.to_string().to_lowercase().as_str()) {
        return None;
    }
    let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(list)), dimension] = args.as_slice() else { return None };
    if crate::text::print(dimension) != "1" {
        return None;
    }
    let number = |n: &str| ast::Expr::value(ast::Value::Number(n.into(), false));
    // (the length of its first dimension: `cardinality` counts a nested list's innermost elements)
    let count = Box::new(crate::text::function("array_length", vec![list.clone(), number("1")]));
    let count = ast::Expr::Cast { kind: ast::CastKind::Cast, expr: count, data_type: ast::DataType::BigInt(None), array: false, format: None };
    let places = match vector(list) {
        true => vec![number("0"), ast::Expr::BinaryOp { left: Box::new(count), op: ast::BinaryOperator::Minus, right: Box::new(number("1")) }],
        false => vec![number("1"), count],
    };
    let mut alias = alias.clone().unwrap_or(ast::TableAlias { explicit: true, name: ast::Ident::new("generate_subscripts"), columns: vec![], at: None });
    if alias.columns.is_empty() {
        alias.columns = vec![ast::TableAliasColumnDef { name: alias.name.clone(), data_type: None }];
    }
    let array_exprs = vec![crate::text::function("generate_series", places)];
    Some(ast::TableFactor::UNNEST { alias: Some(alias), array_exprs, with_offset: false, with_offset_alias: None, with_ordinality })
}

/// The FROM item `f` becomes under `from_calls`, when one of its steps applies.
fn rewritten(f: &ast::TableFactor) -> Option<ast::TableFactor> {
    // (5. first: it says its own name whole)
    if let Some(places) = subscripts(f, |_| false) {
        return Some(places);
    }
    let (name, mut args, alias, with_ordinality, function) = match f {
        ast::TableFactor::Table { name, args: Some(a), alias, with_ordinality, .. } => (name, a.args.clone(), alias.clone(), *with_ordinality, false),
        ast::TableFactor::Function { name, args, alias, with_ordinality, .. } => (name, args.clone(), alias.clone(), *with_ordinality, true),
        _ => return None,
    };
    // (1. the schema goes, when the name is a Postgres set function's)
    let short = match name.0.as_slice() {
        [ast::ObjectNamePart::Identifier(schema), ast::ObjectNamePart::Identifier(last)] if schema.value.eq_ignore_ascii_case("pg_catalog") && postgres_set(&last.value) => Some(last.clone()),
        _ => None,
    };
    let stripped = short.is_some();
    let name = match short {
        Some(last) => ast::ObjectName::from(vec![last]),
        None => name.clone(),
    };
    let called = match name.0.as_slice() {
        [ast::ObjectNamePart::Identifier(one)] => one.value.to_lowercase(),
        _ => String::new(),
    };
    let plain: Option<Vec<ast::Expr>> = args
        .iter()
        .map(|arg| match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
            _ => None,
        })
        .collect();
    // (2. unnest, as the FROM's own UNNEST)
    if called == "unnest" && (stripped || function) {
        if let Some(array_exprs) = &plain {
            return Some(ast::TableFactor::UNNEST { alias, array_exprs: array_exprs.clone(), with_offset: false, with_offset_alias: None, with_ordinality });
        }
    }
    let mut changed = stripped;
    // (3. the partition tree takes no argument)
    if called == "pg_partition_tree" && args.len() == 1 {
        args.clear();
        changed = true;
    }
    // (4. the options as UNNEST of their two parts, side by side)
    if called == "pg_options_to_table" {
        if let Some([list]) = plain.as_deref() {
            let option = |part: &str| crate::text::function("pondra_options", vec![list.clone(), ast::Expr::value(ast::Value::SingleQuotedString(part.to_string()))]);
            let columns = vec![ast::TableAliasColumnDef::from_name("option_name"), ast::TableAliasColumnDef::from_name("option_value")];
            let alias = match alias {
                Some(a) if a.columns.is_empty() => ast::TableAlias { columns, ..a },
                Some(a) => a,
                None => ast::TableAlias { explicit: true, name: ast::Ident::new("pg_options_to_table"), columns, at: None },
            };
            return Some(ast::TableFactor::UNNEST { alias: Some(alias), array_exprs: vec![option("name"), option("value")], with_offset: false, with_offset_alias: None, with_ordinality });
        }
    }
    if !changed {
        return None;
    }
    let mut out = f.clone();
    match &mut out {
        ast::TableFactor::Table { name: n, args: Some(a), .. } => {
            *n = name;
            a.args = args;
        }
        ast::TableFactor::Function { name: n, args: a, .. } => {
            *n = name;
            *a = args;
        }
        _ => {}
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionConfig;

    async fn one(sql: &str) -> String {
        let ctx = SessionContext::new();
        register(&ctx);
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
    }

    #[tokio::test]
    async fn postgres_functions_clients_send() {
        assert!(one("SELECT count(*) AS n FROM generate_series(CAST(1 AS INT), CAST(3 AS INT))").await.contains("| 3 |"));
        assert!(one("SELECT count(*) AS n FROM generate_series(1, CAST(NULL AS INT))").await.contains("| 0 |"));
        let b = one("SELECT array_lower(make_array(4, 5, 6), 1) AS l, array_upper(make_array(4, 5, 6), 1) AS u, array_upper(make_array(make_array(1, 2)), 2) AS d, array_upper(make_array(1), 3) AS x").await;
        assert!(b.contains("| 1 | 3 | 2 |   |"), "{b}");
        let n = one("SELECT count(*) AS n FROM generate_series(array_lower(string_to_array('a,b', ','), 1), array_upper(string_to_array('a,b', ','), 1))").await;
        assert!(n.contains("| 2 |"), "{n}");
        let f = one("SELECT format('%I.%I', 'crm', 'Sales') AS f, quote_ident('Sales') AS q, quote_nullable(CAST(NULL AS TEXT)) AS n, quote_literal('it''s') AS l").await;
        assert!(f.contains(r#"| crm."Sales" | "Sales" | NULL | 'it''s' |"#), "{f}");
        let c = one("SELECT to_char(TIMESTAMP '2024-03-05 14:07:09', 'YYYY-MM-DD HH24:MI:SS') AS a, to_char(TIMESTAMP '2024-03-05 14:07:09', '%Y') AS b, to_date('05 Mar 2024', 'DD Mon YYYY') AS d").await;
        assert!(c.contains("| 2024-03-05 14:07:09 | 2024 | 2024-03-05 |"), "{c}");
    }

    /// `pg_sleep` waits each row's seconds (their sum) and answers Postgres's empty `void`; NULL waits nothing and answers
    /// NULL, a negative or NaN waits nothing; text that isn't a number is refused; a stopped statement stops its wait. On
    /// paused time, so the waits are counted, not taken.
    #[tokio::test(start_paused = true)]
    async fn pg_sleep_waits_each_rows_seconds_as_postgres_does() {
        let waited = |sql: &'static str| async move {
            let at = tokio::time::Instant::now();
            let answer = one(sql).await;
            (answer, at.elapsed().as_millis())
        };
        let near = |ms: u128, want: u128| (want..want + 10).contains(&ms); // (a paused clock's timers land on whole milliseconds)
        let (a, ms) = waited("SELECT length(pg_sleep(1.5)) AS s, 1 AS x").await;
        assert!(a.contains("| 0 | 1 |") && near(ms, 1500), "{a} {ms}"); // (an empty text, not NULL)
        let (a, ms) = waited("SELECT length(pg_sleep(x)) AS s FROM (VALUES (0.25), (CAST(NULL AS DOUBLE)), (-3), (CAST('NaN' AS DOUBLE)), (1)) AS v(x)").await;
        assert!(near(ms, 1250) && a.matches("| 0 |").count() == 4 && a.matches("|   |").count() == 1, "{a} {ms}");
        let (a, ms) = waited("SELECT pg_sleep('0.5') AS t, pg_sleep(1) IS NULL AS n").await;
        assert!(a.contains("| false |") && near(ms, 1500), "{a} {ms}");
        let ctx = SessionContext::new();
        register(&ctx);
        let refused = ctx.sql("SELECT pg_sleep('soon')").await.unwrap().collect().await.unwrap_err().to_string();
        assert!(refused.contains("soon"), "{refused}");
        // (a statement stopped mid-wait, here by a timeout as statement_timeout stops one, ends its wait with it)
        let long = ctx.sql("SELECT pg_sleep(1e300)").await.unwrap().collect(); // (past what a Duration holds)
        assert!(tokio::time::timeout(std::time::Duration::from_secs(3600), long).await.is_err());
    }

    #[tokio::test]
    async fn a_timestamp_of_another_unit_is_a_nanosecond_one_in_a_series() {
        // (Pondra's TIMESTAMP is microseconds, DataFusion's series want nanoseconds: 2024-01-01 to 2024-01-02 every 12 hours)
        let ctx = SessionContext::new();
        let series = ctx.table_function("generate_series").unwrap().function().clone();
        let state = ctx.state();
        let day = 1_704_067_200_000_000i64;
        let step = ScalarValue::IntervalMonthDayNano(Some(datafusion::arrow::datatypes::IntervalMonthDayNano::new(0, 0, 12 * 3_600_000_000_000)));
        let exprs = [
            Expr::Literal(ScalarValue::TimestampMicrosecond(Some(day), None), None),
            Expr::Literal(ScalarValue::TimestampMicrosecond(Some(day + 86_400_000_000), None), None),
            Expr::Literal(step, None),
        ];
        let rows = Series { name: "generate_series", inner: series }.call_with_args(TableFunctionArgs::new(&exprs, &state)).unwrap();
        ctx.register_table("s", rows).unwrap();
        let batches = ctx.sql("SELECT count(*) AS n FROM s").await.unwrap().collect().await.unwrap();
        let b = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        assert!(b.contains("| 3 |"), "{b}");
    }

    #[tokio::test]
    async fn a_number_or_a_format_that_isnt_text_is_datafusions_call() {
        // (sqllogictest's timestamps.slt and dates.slt: a float's format is ignored, an integer format refused)
        let t = one("SELECT to_timestamp(123.5, 'foo') AS t").await;
        assert!(t.contains("1970-01-01T00:02:03.500"), "{t}");
        let ctx = SessionContext::new();
        register(&ctx);
        let refused = async { ctx.sql("SELECT to_date(CAST(NULL AS VARCHAR), 12345)").await?.collect().await };
        assert!(refused.await.is_err());
    }

    /// The statement after `from_calls`, as text, and whether it changed.
    fn from_sql(sql: &str) -> (String, bool) {
        let mut st = crate::parsed::read(sql).unwrap().remove(0);
        let changed = from_calls(&mut st);
        (st.to_string(), changed)
    }

    #[test]
    fn from_calls_writes_the_calls_a_statement_makes() {
        assert_eq!(from_sql("SELECT * FROM pg_catalog.generate_series(1, 3)"), ("SELECT * FROM generate_series(1, 3)".to_string(), true));
        assert_eq!(from_sql("SELECT * FROM pg_catalog.pg_class"), ("SELECT * FROM pg_catalog.pg_class".to_string(), false));
        assert_eq!(from_sql("SELECT * FROM pg_catalog.files()"), ("SELECT * FROM pg_catalog.files()".to_string(), false));
        let (s, changed) = from_sql("SELECT * FROM pg_catalog.unnest(ARRAY[1, 2]) AS u(x)");
        assert!(changed && s.contains("FROM UNNEST(ARRAY[1, 2]) AS u (x)"), "{s}");
        let (s, changed) = from_sql("SELECT * FROM pg_options_to_table(ARRAY['a=1']) AS o");
        assert!(changed && s.contains("FROM UNNEST(pondra_options(ARRAY['a=1'], 'name'), pondra_options(ARRAY['a=1'], 'value')) AS o (option_name, option_value)"), "{s}");
        // (the places of a list's elements; another dimension's, or in another order, isn't one of these)
        let (s, changed) = from_sql("SELECT k FROM t, LATERAL pg_catalog.generate_subscripts(t.xs, 1) AS k");
        assert!(changed && s.contains("UNNEST(generate_series(1, CAST(array_length(t.xs, 1) AS BIGINT))) AS k (k)"), "{s}");
        assert!(from_sql("SELECT * FROM generate_subscripts(ARRAY[4, 5], 1)").0.ends_with("AS BIGINT))) AS generate_subscripts (generate_subscripts)"));
        assert!(!from_sql("SELECT * FROM generate_subscripts(t.xs, 2)").1 && !from_sql("SELECT * FROM generate_subscripts(t.xs, 1, true)").1);
        assert_eq!(from_sql("SELECT * FROM pg_catalog.pg_partition_tree(c.oid) AS t"), ("SELECT * FROM pg_partition_tree() AS t".to_string(), true));
        let (s, changed) = from_sql("SELECT * FROM t LEFT JOIN LATERAL pg_catalog.pg_options_to_table(t.opts) AS o ON true");
        assert!(changed && s.contains("LEFT JOIN UNNEST(pondra_options(t.opts, 'name'), pondra_options(t.opts, 'value')) AS o (option_name, option_value) ON true"), "{s}");
        let (s, changed) = from_sql("SELECT * FROM pg_options_to_table(ARRAY['a=1']) WITH ORDINALITY");
        assert!(changed && s.contains("pondra_options(ARRAY['a=1'], 'value')) WITH ORDINALITY AS pg_options_to_table (option_name, option_value)"), "{s}");
        assert_eq!(from_sql("SELECT m[1] FROM t, pg_catalog.regexp_matches(t.s, '(a)', 'g') AS m"), ("SELECT m[1] FROM t, regexp_matches(t.s, '(a)', 'g') AS m".to_string(), true));
    }

    /// In a lambda, DuckDB's, `regexp_matches` is DuckDB's: a condition. Its body takes the ANDs after it, which come beside it.
    #[test]
    fn a_lambdas_regexp_matches_is_a_condition() {
        assert_eq!(from_sql("SELECT min(COLUMNS(c -> regexp_matches(c, 'a') AND NOT regexp_matches(c, 'b'))) FROM t").0, "SELECT min(COLUMNS(c -> regexp_like(c, 'a') AND NOT regexp_like(c, 'b'))) FROM t");
        assert_eq!(from_sql("SELECT regexp_matches(s, 'a'), list_filter(l, x -> regexp_matches(x, s)) FROM t").0, "SELECT regexp_matches(s, 'a'), list_filter(l, x -> regexp_like(x, s)) FROM t");
        assert!(!from_sql("SELECT upper(regexp_matches(s, 'a')), doc -> 'a' FROM t").1);
    }

    #[tokio::test]
    async fn partition_tree_has_no_rows_and_its_columns() {
        assert!(one("SELECT count(*) AS n FROM pg_partition_tree()").await.contains("| 0 |"));
        let ctx = SessionContext::new();
        register(&ctx);
        let df = ctx.sql("SELECT * FROM pg_partition_tree()").await.unwrap();
        let names: Vec<&str> = df.schema().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["relid", "parentrelid", "isleaf", "level"]);
    }

    #[tokio::test]
    async fn options_split_each_element_at_its_first_equals() {
        let names = one("SELECT pondra_options(make_array('fillfactor=70', 'a=b=c', 'noeq'), 'name') AS n").await;
        assert!(names.contains("[fillfactor, a, noeq]"), "{names}");
        // (the value of 'noeq' is NULL: the third element of the list is NULL)
        let values = one("SELECT pondra_options(make_array('fillfactor=70', 'a=b=c', 'noeq'), 'value')[3] IS NULL AS z, pondra_options(make_array('fillfactor=70', 'a=b=c', 'noeq'), 'value')[2] AS v").await;
        assert!(values.contains("| true | b=c |"), "{values}");
        let pairs = one("SELECT count(*) AS n FROM unnest(pondra_options(make_array('fillfactor=70', 'noeq'), 'name'), pondra_options(make_array('fillfactor=70', 'noeq'), 'value')) AS o(option_name, option_value)").await;
        assert!(pairs.contains("| 2 |"), "{pairs}");
        let null = one("SELECT pondra_options(CAST(NULL AS TEXT[]), 'name') AS n").await;
        assert!(null.contains("|   |"), "{null}");
    }

    #[tokio::test]
    async fn the_options_lateral_form_answers_through_the_lateral_rule() {
        // (the client's form: a set function of a column, LEFT JOINed LATERAL; if DataFusion or `lateral::functions` refuses
        // it, that refusal is the answer to report, not a case to work around here)
        let sql = "SELECT ft.id, o.option_name, o.option_value FROM ft LEFT JOIN LATERAL pg_catalog.pg_options_to_table(ft.opts) AS o ON true ORDER BY ft.id, o.option_name";
        let (_, rows) = options_rows(sql).await;
        assert_eq!(rows, vec!["1,fillfactor,70", "1,noeq,NULL", "2,NULL,NULL"]);
    }

    /// `WITH ORDINALITY` numbers the options from 1, in a column named `ordinality` unless the alias names it, as Postgres 16
    /// does: over a constant list, and over a column's (a NULL list has no rows).
    #[tokio::test]
    async fn the_options_with_ordinality_are_numbered_as_postgres_numbers_them() {
        let (names, rows) = options_rows("SELECT * FROM pg_options_to_table(make_array('fillfactor=70', 'autovacuum_enabled=off')) WITH ORDINALITY ORDER BY ordinality").await;
        assert_eq!(names, vec!["option_name", "option_value", "ordinality"]);
        assert_eq!(rows, vec!["fillfactor,70,1", "autovacuum_enabled,off,2"]);
        let (_, rows) = options_rows("SELECT ft.id, o.n, o.i FROM ft, pg_options_to_table(ft.opts) WITH ORDINALITY AS o(n, v, i) ORDER BY ft.id, o.i").await;
        assert_eq!(rows, vec!["1,fillfactor,1", "1,noeq,2"]);
        // (an alias that names the two option columns only: the number keeps its own name, as Postgres's does)
        let (names, rows) = options_rows("SELECT * FROM pg_options_to_table(make_array('fillfactor=70')) WITH ORDINALITY AS o(n, v)").await;
        assert_eq!(names, vec!["n", "v", "ordinality"]);
        assert_eq!(rows, vec!["fillfactor,70,1"]);
    }

    /// The columns' names and the rows (each a line of its values, NULL by name) of `sql` after `from_calls` and
    /// `lateral::functions`, over `ft(id, opts)`: (1, ['fillfactor=70', 'noeq']) and (2, NULL).
    async fn options_rows(sql: &str) -> (Vec<String>, Vec<String>) {
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new()))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .build();
        let ctx = SessionContext::new_with_state(state);
        register(&ctx);
        let ft = ctx.sql("SELECT * FROM (VALUES (CAST(1 AS INT), make_array('fillfactor=70', 'noeq')), (CAST(2 AS INT), CAST(NULL AS TEXT[]))) AS ft(id, opts)").await.unwrap();
        ctx.register_table("ft", ft.into_view()).unwrap();
        let mut st = crate::parsed::read(sql).unwrap().remove(0);
        from_calls(&mut st);
        crate::lateral::functions(&mut st).unwrap();
        let text = st.to_string();
        let df = ctx.sql(&text).await.unwrap_or_else(|e| panic!("{text}: {e}"));
        let names = df.schema().fields().iter().map(|f| f.name().clone()).collect();
        let batches = df.collect().await.unwrap_or_else(|e| panic!("{text}: {e}"));
        let mut rows = vec![];
        for b in &batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c| if c.is_null(r) { "NULL".to_string() } else { datafusion::arrow::util::display::array_value_to_string(c, r).unwrap_or_default() })
                    .collect();
                rows.push(cells.join(","));
            }
        }
        (names, rows)
    }
}

#[cfg(test)]
mod numbers_and_intervals {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s first row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    #[tokio::test]
    async fn width_bucket_answers_as_postgres_does() {
        assert_eq!(row("SELECT width_bucket(5.35, 0.024, 10.06, 5), width_bucket(-1, 0, 10, 5), width_bucket(11, 0, 10, 5), width_bucket(2, 10, 0, 5)").await.unwrap(), ["3", "0", "6", "5"]);
        assert_eq!(row("SELECT width_bucket(0, -1e100, 1, 10), width_bucket(CAST('inf' AS DOUBLE), 0, 10, 5), width_bucket(CAST('-inf' AS DOUBLE), 0, 10, 5), width_bucket(CAST('inf' AS DOUBLE), 10, 0, 5)").await.unwrap(), ["10", "6", "0", "0"]);
        assert_eq!(row("SELECT width_bucket(NULL, 0, 10, 5), width_bucket(1, 0, 10, NULL)").await.unwrap(), ["NULL", "NULL"]);
        // (to the digit where a DECIMAL is among the three and no DOUBLE: 0.29's DOUBLE is under 0.29, and 29 of 100 in DOUBLEs too)
        let sql = "SELECT width_bucket(CAST(0.29 AS DECIMAL(9, 2)), 0, 1, 100) AS a, width_bucket(CAST(0.29 AS DOUBLE), 0, 1, 100) AS b, width_bucket(29, 0, 100, 100) AS c, width_bucket(CAST(29 AS DECIMAL(9, 1)), 0, 100, 100) AS d, width_bucket(CAST(0.35 AS DECIMAL(9, 2)), 1, 0, 100) AS e";
        assert_eq!(row(sql).await.unwrap(), ["30", "29", "29", "30", "66"]);
    }

    #[tokio::test]
    async fn width_bucket_refuses_what_postgres_refuses() {
        assert!(row("SELECT width_bucket(1, 0, 10, 0)").await.unwrap_err().contains("count must be greater than zero"));
        assert!(row("SELECT width_bucket(1, 2, 2, 5)").await.unwrap_err().contains("lower bound cannot equal upper bound"));
        assert!(row("SELECT width_bucket(CAST('NaN' AS DOUBLE), 0, 10, 5)").await.unwrap_err().contains("cannot be NaN"));
        assert!(row("SELECT width_bucket(1, CAST('-inf' AS DOUBLE), 10, 5)").await.unwrap_err().contains("must be finite"));
        assert!(row("SELECT width_bucket(11, 0, 10, 2147483647)").await.unwrap_err().contains("integer out of range"));
        assert!(row("SELECT width_bucket(1, 0, 10, 3000000000)").await.unwrap_err().contains("integer out of range"));
        for args in ["1, 0, 10, 2.5", "true, 0, 10, 5", "DATE '2024-01-01', 0, 10, 5"] {
            assert!(row(&format!("SELECT width_bucket({args})")).await.unwrap_err().contains("does not exist"), "{args}");
        }
    }

    #[tokio::test]
    async fn an_interval_out_of_range_is_refused_and_the_try_form_keeps_null() {
        assert!(row("SELECT make_interval(0, 0, 0, 0, 0, 0, 7e12)").await.unwrap_err().contains("interval out of range"));
        assert_eq!(row("SELECT pondra_try_make_interval(0, 0, 0, 0, 0, 0, 7e12), pondra_try_make_interval(0, 0, 0, 0, 0, 0, NULL)").await.unwrap(), ["NULL", "NULL"]);
    }

    #[tokio::test]
    async fn concat_writes_a_boolean_as_t_or_f() {
        assert_eq!(row("SELECT concat(1, true, false), concat_ws('-', 1, true), concat_ws('-', CAST(NULL AS BOOLEAN), 1), concat(1, true::VARCHAR)").await.unwrap(), ["1tf", "1-t", "1", "1true"]);
    }
}
