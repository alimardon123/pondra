//! DuckDB's answers where a list is given to a function Pondra's SQL had for text only, which read the list as its text:
//! `length(l)`, `char_length(l)` and `character_length(l)` count a list's items (`length([1, 2, 3])` was 9, the length
//! of `[1, 2, 3]`), and `concat(l, …)` answers Postgres's text (`concat(ARRAY[1, 2], NULL, ARRAY[3])` is `{1,2}{3}`: each
//! argument's text, a list's as its array text, NULLs left out). Text, bytea and anything
//! else stays the wrapped function's. And `list_distinct(l)` leaves NULL out, as DuckDB's does (`array_distinct` stays
//! DataFusion's, which keeps one NULL, as Spark's does). `list_has_all` and `list_has_any` (and their `array_` names) give
//! NULL for a NULL list and pass over NULL items; `list_intersect` and `list_resize` do the same, and a NULL size is 0
//! (`arrays_overlap` and `array_intersect` stay DataFusion's). Their positions and lengths are INTEGER and BIGINT,
//! `array_extract` of a text is its n-th character, `contains` and `repeat` take lists (and `repeat` bytes), and `to_hex`
//! of a text or bytes is its bytes as uppercase hex. `generate_series` and `range` take a text or a NULL as the type
//! Postgres gives it beside the others (`series_types`), numerics (`numbers`), and dates and times by the calendar (`moments`).
//!
//! A session built from another (`SessionStateBuilder::new_from_existing`) registers each function again under all its
//! names, in no set order, so a function under a name another took from it would take it back in some sessions: here
//! `array_distinct` is made again without its alias `list_distinct`, and `character_length` is made under each of its
//! names, so none is left to DataFusion's (`pg_bytea` makes `length` again, Postgres's). A test checks that every name
//! is one function's; `alone` makes a function again under one of its names only.
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{make_array, new_null_array, Array, ArrayData, ArrayRef, AsArray, BinaryArray, BooleanArray, BooleanBufferBuilder, Decimal128Array, Int64Array, ListArray, MutableArrayData, PrimitiveArray, StringArray, UInt32Array};
use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, filter, interleave, is_not_null, take};
use datafusion::arrow::datatypes::{i256, ArrowNativeType, ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Field, FieldRef, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimestampMicrosecondType, TimestampNanosecondType, TimeUnit};
use datafusion::common::{exec_err, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr, RawFieldAccessExpr};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use crate::united::united;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::functions_nested::expr_fn::{array_append, array_empty, array_prepend};
use datafusion::logical_expr::{
    lit, when, ColumnarValue, Documentation, Expr, ExprSchemable, GetFieldAccess, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress,
    ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, ValueOrLambda,
};
use crate::codes::refused;
use crate::column_types::own;
use pondra_base::columnar;
use pondra_base::pg_arrays::{normal, too_large, MOST};
use std::sync::Arc;

/// The functions of this module, in a session. `pg_bytea` makes `length` again (Postgres's, over bytea too) after this
/// one, through `or_items`.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let chars = datafusion::functions::unicode::character_length();
    ctx.register_udf(named(chars.clone(), Kind::Items, "character_length", vec!["char_length".into()]));
    ctx.register_udf(named(chars, Kind::Items, "length", vec![]));
    ctx.register_udf(wrapped(datafusion::functions::string::concat().as_ref().clone(), Kind::Joined));
    ctx.register_udf(wrapped(datafusion::functions::string::concat_ws().as_ref().clone(), Kind::Written));
    let distinct = datafusion::functions_nested::set_ops::array_distinct_udf();
    ctx.register_udf(named(distinct.clone(), Kind::Same, "array_distinct", vec![]));
    ctx.register_udf(named(distinct, Kind::NoNulls, "list_distinct", vec![]));
    let has_all = datafusion::functions_nested::array_has::array_has_all_udf();
    ctx.register_udf(named(has_all, Kind::HasAll, "array_has_all", vec!["list_has_all".into()]));
    ctx.register_udf(holds());
    let has_any = datafusion::functions_nested::array_has::array_has_any_udf();
    ctx.register_udf(named(has_any.clone(), Kind::HasAny, "array_has_any", vec!["list_has_any".into()]));
    ctx.register_udf(alone(has_any, "arrays_overlap"));
    ctx.register_udf(wrapped(datafusion::functions_nested::array_has::array_has_udf().as_ref().clone(), Kind::Has));
    let intersect = datafusion::functions_nested::set_ops::array_intersect_udf();
    ctx.register_udf(named(intersect.clone(), Kind::Shared, "list_intersect", vec![]));
    ctx.register_udf(alone(intersect, "array_intersect"));
    ctx.register_udf(named(datafusion::functions_nested::resize::array_resize_udf(), Kind::Resized, "array_resize", vec!["list_resize".into()]));
    ctx.register_udf(wrapped(datafusion::functions_nested::cardinality::cardinality_udf().as_ref().clone(), Kind::Int));
    ctx.register_udf(wrapped(datafusion::functions_nested::length::array_length_udf().as_ref().clone(), Kind::Big));
    ctx.register_udf(element());
    ctx.register_udf(slice());
    ctx.register_udf(concat());
    ctx.register_udf(named(datafusion::functions::string::contains(), Kind::Contains, "contains", vec![]));
    ctx.register_udf(wrapped(datafusion::functions::string::repeat().as_ref().clone(), Kind::Repeated));
    ctx.register_udf(wrapped(datafusion::functions::unicode::reverse().as_ref().clone(), Kind::Turned));
    ctx.register_udf(wrapped(datafusion::functions_nested::empty::array_empty_udf().as_ref().clone(), Kind::Empty));
    ctx.register_udf(wrapped(datafusion::functions::string::to_hex().as_ref().clone(), Kind::Hex));
    let unicode = [datafusion::functions::unicode::lpad(), datafusion::functions::unicode::rpad()];
    unicode.into_iter().chain([datafusion::functions_nested::repeat::array_repeat_udf()]).for_each(|f| { ctx.register_udf(wrapped(f.as_ref().clone(), Kind::Sized)); });
    let series = [datafusion::functions_nested::range::range_udf(), datafusion::functions_nested::range::gen_series_udf()];
    series.into_iter().for_each(|f| { ctx.register_udf(wrapped(f.as_ref().clone(), Kind::Series)); });
    ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(Transformed(datafusion::functions_nested::array_transform::array_transform_higher_order_function()))));
}

/// What `f` answers as, where it is only another name for it (`Kind::Same`: `with_aliases`, `alone`); else `f`.
pub(crate) fn plain(f: &ScalarUDF) -> &ScalarUDF { f.inner().downcast_ref::<Lists>().filter(|l| l.kind == Kind::Same).map_or(f, |l| &l.inner) }

/// Whether `f` is `contains` as this module registers it (`Kind::Contains`): its own type, so no other `contains` is one.
pub(crate) fn is_contains(f: &ScalarUDF) -> bool { f.inner().downcast_ref::<Lists>().is_some_and(|l| l.kind == Kind::Contains) }

/// Postgres's `a @> b` over lists, `pondra_holds(a, b)`.
fn holds() -> ScalarUDF { named(datafusion::functions_nested::array_has::array_has_all_udf(), Kind::Holds, "pondra_holds", vec![]) }

/// A list of a row's values, `[a, b]`: `make_array`, and DuckDB's `array_value`.
pub(crate) fn made() -> ScalarUDF { named(datafusion::functions_nested::make_array::make_array_udf(), Kind::Made, "make_array", vec!["make_list".into(), "array_value".into()]) }

fn concat() -> ScalarUDF { wrapped(datafusion::functions_nested::concat::array_concat_udf().as_ref().clone(), Kind::Cat) }

/// What `@>`, `<@`, `&&` and `||` mean where a side is a list: this module's functions, and Postgres's `array_append` and
/// `array_prepend`. DataFusion's planner calls its own by their code, not by the names a session has: `'{1}' @> NULL` was true,
/// `&&` and `ARRAY[1, 2] || 3.5` were refused.
#[derive(Debug)]
pub struct Operators {
    holds: ScalarUDF,
    shares: ScalarUDF,
    append: ScalarUDF,
    prepend: ScalarUDF,
    concat: ScalarUDF,
}

pub fn operators() -> Operators {
    let of = |name| pondra_base::pg_arrays::functions().into_iter().find(|f| f.name() == name).expect("a function of pg_arrays");
    let shares = named(datafusion::functions_nested::array_has::array_has_any_udf(), Kind::HasAny, "array_has_any", vec!["list_has_any".into()]);
    Operators { holds: holds(), shares, append: of("array_append"), prepend: of("array_prepend"), concat: concat() }
}

impl ExprPlanner for Operators {
    fn plan_binary_op(&self, e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        use datafusion::sql::sqlparser::ast::BinaryOperator as B;
        if !matches!(e.op, B::AtArrow | B::ArrowAt | B::PGOverlap | B::StringConcat) {
            return Ok(PlannerResult::Original(e));
        }
        let (a, b) = (e.left.get_type(schema)?, e.right.get_type(schema)?);
        // (a list of single values: a list of lists takes a list as its item, DataFusion's `||` as it is)
        let flat = |t: &DataType| item(t).is_some_and(|f| !listed(f.data_type()));
        let either = listed(&a) && (listed(&b) || b.is_null()) || a.is_null() && listed(&b);
        Ok(PlannerResult::Planned(match e.op {
            B::AtArrow if either => self.holds.call(vec![e.left, e.right]),
            B::ArrowAt if either => self.holds.call(vec![e.right, e.left]),
            B::PGOverlap if either => self.shares.call(vec![e.left, e.right]),
            // (`tags || $1`, `$1 || tags` with no value yet: a list as the other side is, as Postgres describes it)
            B::StringConcat if either && [&e.left, &e.right].into_iter().any(|e| matches!(e, Expr::Placeholder(_))) => self.concat.call(vec![e.left, e.right]),
            // (an untyped NULL is a list's, as Postgres reads it, and adds nothing: DuckDB's answer is NULL)
            B::StringConcat if either && b.is_null() => e.left,
            B::StringConcat if either && a.is_null() => e.right,
            B::StringConcat if flat(&a) && !listed(&b) => self.append.call(vec![e.left, e.right]),
            B::StringConcat if flat(&b) && !listed(&a) => self.prepend.call(vec![e.left, e.right]),
            // (a flat list beside a list of lists takes the flat one as an item, and an empty or NULL one adds nothing: DataFusion's
            // planner by the dimensions made `ARRAY[]::int[] || ARRAY[[1, 2]]` the list `[[], [1, 2]]`. Named as the call was.)
            B::StringConcat if flat(&a) && item(&b).is_some_and(|f| flat(f.data_type())) => {
                let name = array_prepend(e.left.clone(), e.right.clone()).schema_name().to_string();
                when(array_empty(e.left.clone()).is_not_false(), e.right.clone()).otherwise(array_prepend(e.left, e.right))?.alias(name)
            }
            B::StringConcat if flat(&b) && item(&a).is_some_and(|f| flat(f.data_type())) => {
                let name = array_append(e.left.clone(), e.right.clone()).schema_name().to_string();
                when(array_empty(e.right.clone()).is_not_false(), e.left.clone()).otherwise(array_append(e.left, e.right))?.alias(name)
            }
            // (`ip || ' is up'`: an address beside a text is its text)
            B::StringConcat if own(&a).is_some() && texted(&b) || own(&b).is_some() && texted(&a) => {
                let (left, right) = (crate::column_sql::own_as_text(e.left, &a), crate::column_sql::own_as_text(e.right, &b));
                return Ok(PlannerResult::Original(RawBinaryExpr { op: e.op, left, right }));
            }
            _ => return Ok(PlannerResult::Original(e)),
        }))
    }
}

/// `array_transform` with items that can be NULL whatever its lambda answers. DataFusion's marks them as its lambda is
/// (`x -> 7`: never NULL), and a CASE or a UNION of that list with one that holds NULLs then took the mark for both: `IS NOT
/// NULL` over its items was true, and building the list failed.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Transformed(Arc<HigherOrderUDF>);

impl HigherOrderUDFImpl for Transformed {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &HigherOrderSignature { self.0.signature() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn coerce_value_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.0.coerce_value_types(types) }
    fn lambda_parameters(&self, step: usize, fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>]) -> Result<LambdaParametersProgress> { self.0.lambda_parameters(step, fields) }
    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> { self.0.invoke_with_args(args) } // (it builds the list with the field below)
    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let field = self.0.return_field_from_args(args)?;
        let list = match field.data_type() {
            DataType::LargeList(_) => DataType::LargeList(item(field.data_type()).expect("a list")),
            t => item(t).map_or_else(|| t.clone(), DataType::List),
        };
        Ok(Arc::new(field.as_ref().clone().with_data_type(list)))
    }
}

pub(crate) fn element() -> ScalarUDF { wrapped(datafusion::functions_nested::extract::array_element_udf().as_ref().clone(), Kind::Element) }

fn slice() -> ScalarUDF { wrapped(datafusion::functions_nested::extract::array_slice_udf().as_ref().clone(), Kind::Slice) }

/// A list's subscripts where DataFusion's planner, which calls its own functions, would refuse them: a text is the number it
/// spells, as Postgres reads an untyped one (`a['2']`), and a place that isn't a literal of 4 bytes goes through `element` and
/// `slice` here (`near`). And `array_agg(x)[2]` is DataFusion's `nth_value(x, 2)`, which keeps no list, but reads a literal
/// place alone and takes no notice of a DISTINCT (`(array_agg(DISTINCT x ORDER BY x))[2]` was the second of all, 12-22): those
/// are the list's items. `(array_agg(x ORDER BY y))[1]` is `first_value(x ORDER BY y)`, which holds one row a group, and `[-1]`
/// the last (`end_of`).
pub fn subscript(e: RawFieldAccessExpr) -> PlannerResult<RawFieldAccessExpr> {
    let RawFieldAccessExpr { expr, field_access } = e;
    let number = |k: Expr| crate::pg_regex::text_of(&k).and_then(|t| t.trim().parse::<i64>().ok()).map_or(k, lit);
    let is_near = |k: &Expr| matches!(k, Expr::Literal(v, _) if v.is_null() || matches!(v.cast_to(&DataType::Int64), Ok(ScalarValue::Int64(Some(n))) if i32::try_from(n).is_ok()));
    let field_access = match field_access {
        GetFieldAccess::NamedStructField { name } => match number(Expr::Literal(name.clone(), None)) {
            k @ Expr::Literal(ScalarValue::Int64(_), _) => GetFieldAccess::ListIndex { key: Box::new(k) },
            _ => GetFieldAccess::NamedStructField { name },
        },
        GetFieldAccess::ListIndex { key } => GetFieldAccess::ListIndex { key: Box::new(number(*key)) },
        GetFieldAccess::ListRange { start, stop, stride } => GetFieldAccess::ListRange { start: Box::new(number(*start)), stop: Box::new(number(*stop)), stride },
    };
    let nth = |k: &Expr| match &expr {
        Expr::AggregateFunction(f) => !f.params.distinct && !matches!(k, Expr::Literal(v, _) if v.is_null() || matches!(v.cast_to(&DataType::Int64), Ok(ScalarValue::Int64(Some(0))))),
        _ => true,
    };
    match field_access {
        GetFieldAccess::ListIndex { key } if !(is_near(&key) && nth(&key)) => PlannerResult::Planned(element().call(vec![expr, *key])),
        GetFieldAccess::ListIndex { key } => match end_of(&expr, &key) {
            Some(end) => PlannerResult::Planned(end),
            None => PlannerResult::Original(RawFieldAccessExpr { expr, field_access: GetFieldAccess::ListIndex { key } }),
        },
        GetFieldAccess::ListRange { start, stop, stride } if !(is_near(&start) && is_near(&stop)) => PlannerResult::Planned(slice().call(vec![expr, *start, *stop, *stride])),
        field_access => PlannerResult::Original(RawFieldAccessExpr { expr, field_access }),
    }
}

/// The first or the last item of a list that says its order, by the aggregate that keeps that row alone. It has the name of
/// DataFusion's `nth_value`, by which a view made before 12-24 has its column.
fn end_of(list: &Expr, place: &Expr) -> Option<Expr> {
    let Expr::AggregateFunction(f) = list else { return None };
    let Expr::Literal(at, _) = place else { return None };
    let end = match at.cast_to(&DataType::Int64) {
        Ok(ScalarValue::Int64(Some(1))) => crate::first_values::first(),
        Ok(ScalarValue::Int64(Some(-1))) => crate::first_values::last(),
        _ => return None,
    };
    if f.func.name() != "array_agg" || f.params.order_by.is_empty() {
        return None;
    }
    let mut nth = f.clone();
    nth.func = datafusion::functions_aggregate::nth_value::nth_value_udaf();
    nth.params.args.push(place.clone());
    let end = AggregateFunction { func: Arc::new(end), params: f.params.clone() };
    Some(Expr::AggregateFunction(end).alias(Expr::AggregateFunction(nth).schema_name().to_string()))
}

/// `inner` under `name` alone, answering as it does.
pub fn alone(inner: Arc<ScalarUDF>, name: &str) -> ScalarUDF { named(inner, Kind::Same, name, vec![]) }

/// `inner` under `name` and `aliases`, answering as it does (strpos under `position`, without `instr`).
pub fn with_aliases(inner: Arc<ScalarUDF>, name: &str, aliases: Vec<String>) -> ScalarUDF { named(inner, Kind::Same, name, aliases) }

/// `inner`'s answer as a BIGINT, under `name` alone (DuckDB's `instr`, over strpos).
pub fn bigint(inner: Arc<ScalarUDF>, name: &str) -> ScalarUDF { named(inner, Kind::Big, name, vec![]) }

/// `inner`, under its own names, refused past `MOST` before it builds its answer (Spark's `space` and `array_repeat`, `fits`).
#[cfg(feature = "spark")]
pub(crate) fn sized(inner: ScalarUDF) -> ScalarUDF { wrapped(inner, Kind::Sized) }

/// `inner`, under its own names, counting a list's items where it is given one.
pub fn or_items(inner: ScalarUDF) -> ScalarUDF { wrapped(inner, Kind::Items) }

fn wrapped(inner: ScalarUDF, kind: Kind) -> ScalarUDF {
    let (name, aliases) = (inner.name().to_string(), inner.aliases().to_vec());
    named(Arc::new(inner), kind, &name, aliases)
}

fn named(inner: Arc<ScalarUDF>, kind: Kind, name: &str, aliases: Vec<String>) -> ScalarUDF {
    let signature = Signature::user_defined(inner.signature().volatility);
    ScalarUDF::new_from_impl(Lists { inner, kind, signature, name: name.to_string(), aliases })
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Kind {
    /// A list's number of items, a BIGINT.
    Items,
    /// Postgres's concat when a list is an argument: each argument's text joined in order, a list's as its array text
    /// (`{1,2}`), a NULL argument left out; never NULL itself.
    Joined,
    /// `inner`'s answer over the texts of what it is given (`concat_ws`; `casts::joined` writes them before type coercion).
    Written,
    /// `inner`'s answer without its NULL items.
    NoNulls,
    /// `inner`'s answer.
    Same,
    /// Whether the first list holds every item of the second, NULL where either list is NULL.
    HasAll,
    /// `HasAll`, and false where the second list holds a NULL item, which no item is.
    Holds,
    /// Whether the list holds the item, its NULL items passed over (`inner`'s); a constant list answers as a column's does.
    Has,
    /// Whether the two lists share an item, NULL where either list is NULL; a NULL item never matches.
    HasAny,
    /// The items both lists hold, each once and without NULL items; NULL for a NULL first list, empty for a NULL second.
    Shared,
    /// `inner`'s answer, a list of each row's values, its columns laid a whole column at a time (`laid`).
    Made,
    /// The first list resized to the size given, a NULL size as 0.
    Resized,
    /// `inner`'s answer as an INTEGER (how many items a list has, its lists' too).
    Int,
    /// `inner`'s answer as a BIGINT (a list's length).
    Big,
    /// A text's n-th character, from 1 (-1 the last), '' at 0 or past its end; a list's item otherwise (`near`).
    Element,
    /// `inner`'s answer, for bounds of any size (`near`).
    Slice,
    /// `inner`'s answer, an untyped NULL being a NULL list of the others' type.
    Cat,
    /// Whether the first list holds the item, NULL where the list or the item is NULL; a text's `inner`.
    Contains,
    /// The list (or the bytes) given n times, empty for n of 0 or less, NULL where either is NULL; a text's `inner`.
    Repeated,
    /// The list's items, the last first (Spark's `reverse`; it was the list's text, turned round); a text's `inner`.
    Turned,
    /// `inner`'s answer, NULL for an untyped NULL.
    Empty,
    /// Each byte of a text (as UTF-8) or of bytes as two uppercase hex digits; an INTEGER's 32 bits or a BIGINT's 64 as
    /// Postgres writes them (`pg_numbers::hex`).
    Hex,
    /// `inner`'s answer, refused past `MOST` before it is built (`fits`).
    Sized,
    /// `Sized`, for a series: its arguments of the types Postgres gives them (`series_types`), and a numeric one's numbers,
    /// which `inner` knows nothing of (`numbers`).
    Series,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Lists {
    inner: Arc<ScalarUDF>,
    kind: Kind,
    signature: Signature,
    name: String,
    aliases: Vec<String>,
}

fn listed(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) }

fn texted(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }

/// `udf`'s argument types for these types.
pub(crate) fn coerced(udf: &ScalarUDF, types: &[DataType]) -> Result<Vec<DataType>> {
    let fields: Vec<_> = types.iter().map(|t| Arc::new(Field::new("a", t.clone(), true))).collect();
    Ok(fields_with_udf(&fields, udf)?.iter().map(|f| f.data_type().clone()).collect())
}

/// A list type's items' field, nullable.
fn item(t: &DataType) -> Option<FieldRef> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(Arc::new(Field::new_list_field(f.data_type().clone(), true))),
        _ => None,
    }
}

/// A list of integers' type, for an untyped NULL list.
fn int_list() -> DataType { DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))) }

impl Lists {
    /// Whether this call is over lists, where this module answers rather than `inner`.
    fn ours(&self, types: &[DataType]) -> bool {
        match self.kind {
            _ if types.is_empty() => false, // (a call of nothing: `inner` says what it takes)
            Kind::Items | Kind::Joined => types.iter().any(listed),
            Kind::HasAll | Kind::Holds | Kind::HasAny | Kind::Shared | Kind::Resized | Kind::Int | Kind::Big => true,
            Kind::Element => types.first().is_some_and(texted),
            Kind::Contains | Kind::Turned => types.first().is_some_and(listed),
            Kind::Empty => types[0].is_null(),
            Kind::Repeated => types.first().is_some_and(|t| listed(t) || matches!(t, DataType::Binary)),
            Kind::Hex => types.first().is_some_and(|t| texted(t) || t.is_integer() || matches!(t, DataType::Binary)),
            Kind::Cat => types.iter().any(|t| t.is_null()) && types.iter().any(listed),
            Kind::Series => types.iter().any(DataType::is_decimal) || types.len() == 3 && matches!(types[0], DataType::Date32 | DataType::Timestamp(..)),
            Kind::NoNulls | Kind::Same | Kind::Written | Kind::Sized | Kind::Has | Kind::Slice | Kind::Made => false,
        }
    }
    /// `inner`'s argument types for these types: where it looks for an item or for another list's (`Has`, `HasAll`,
    /// `HasAny`), both of the type they unite as (`united::listed`), as in Postgres and DuckDB: `0.5` in a DOUBLE[].
    fn inner_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        // (an INET stays one: it is written as its text before the types are settled (`casts::joined`), as DataFusion finds no way to)
        if matches!(self.kind, Kind::Joined | Kind::Written) && types.iter().any(|t| own(t).is_some()) {
            let written: Vec<DataType> = types.iter().map(|t| if own(t).is_some() { DataType::Utf8 } else { t.clone() }).collect();
            let met = coerced(self.inner.as_ref(), &written)?;
            return Ok(types.iter().zip(met).map(|(t, met)| if own(t).is_some() { t.clone() } else { met }).collect());
        }
        let met = match (self.kind, types) {
            (Kind::Has, [list, item]) if !item.is_null() => crate::united::listed(list, item).map(|t| t.to_vec()),
            (Kind::HasAll | Kind::Holds | Kind::HasAny, [a, b]) => united(types).filter(|_| listed(a) && listed(b)).map(|t| vec![t; 2]),
            _ => None,
        };
        coerced(self.inner.as_ref(), met.as_deref().unwrap_or(types))
    }
    /// The items' field of the one list type that the given (not NULL) lists all have, or the refusal.
    fn one_list(&self, types: &[DataType]) -> Result<FieldRef> {
        let given: Vec<DataType> = types.iter().filter(|t| !t.is_null()).cloned().collect();
        let one = match given.iter().all(listed) {
            true => united(&given).and_then(|t| item(&t)),
            false => None,
        };
        one.ok_or_else(|| {
            let written = given.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
            refused("42804", format!("{} joins lists of one type, not {written}", self.name))
        })
    }
    /// `inner`'s answer for each row's two lists, with the second's NULL items left out and NULL where either list is NULL.
    fn has(&self, args: ScalarFunctionArgs) -> Result<ArrayRef> {
        let n = args.number_rows;
        let [a, b] = &args.args[..] else { return exec_err!("{} takes two lists", self.name) };
        let (a, b) = (a.to_array(n)?, b.to_array(n)?);
        if a.data_type().is_null() || b.data_type().is_null() {
            return Ok(new_null_array(&DataType::Boolean, n));
        }
        let (given, b) = (b.clone(), without_nulls(&b, None)?);
        let fields = vec![Arc::new(Field::new("a", a.data_type().clone(), true)), Arc::new(Field::new("b", b.data_type().clone(), true))];
        let inner_args = ScalarFunctionArgs { args: vec![ColumnarValue::Array(a.clone()), ColumnarValue::Array(b.clone())], arg_fields: fields, ..args };
        let res = self.inner.invoke_with_args(inner_args)?.into_array(n)?;
        let res = res.as_boolean();
        let whole = |i: usize| self.kind != Kind::Holds || items_of(&given, i).null_count() == 0;
        let out: BooleanArray = (0..n).map(|i| if a.is_null(i) || b.is_null(i) { None } else { res.is_valid(i).then(|| res.value(i) && whole(i)) }).collect();
        Ok(Arc::new(out))
    }
    /// The first list's items that the second also holds, each once, in the first's order, without NULL items; NULL where
    /// the first list is NULL, and empty where only the second is.
    fn shared(&self, args: ScalarFunctionArgs) -> Result<ArrayRef> {
        let n = args.number_rows;
        let [a, b] = &args.args[..] else { return exec_err!("{} takes two lists", self.name) };
        let (a, b) = (without_nulls(&a.to_array(n)?, None)?, without_nulls(&b.to_array(n)?, None)?);
        let fields = vec![Arc::new(Field::new("a", a.data_type().clone(), true)), Arc::new(Field::new("b", b.data_type().clone(), true))];
        let inner_args = ScalarFunctionArgs { args: vec![ColumnarValue::Array(a.clone()), ColumnarValue::Array(b.clone())], arg_fields: fields, ..args };
        let res = self.inner.invoke_with_args(inner_args)?.into_array(n)?;
        let res = res.as_list::<i32>();
        let data = res.values().to_data();
        let mut out = MutableArrayData::new(vec![&data], true, 0);
        let mut offsets = vec![0i32];
        for i in 0..n {
            if a.is_valid(i) && b.is_valid(i) {
                out.try_extend(0, res.value_offsets()[i] as usize, res.value_offsets()[i + 1] as usize)?;
            }
            offsets.push(out.len() as i32);
        }
        let valid: Vec<bool> = (0..n).map(|i| a.is_valid(i)).collect();
        let field = item(res.data_type()).expect("a list");
        Ok(Arc::new(ListArray::try_new(field, OffsetBuffer::new(offsets.into()), make_array(out.freeze()), Some(NullBuffer::from(valid)))?))
    }
    /// `inner` with a NULL size replaced by 0, so each such list comes out empty.
    fn resized(&self, args: ScalarFunctionArgs) -> Result<ArrayRef> {
        let n = args.number_rows;
        let mut args = args;
        let Some(size) = args.args.get(1) else { return exec_err!("{} takes a list and a size", self.name) };
        let size = cast(&size.to_array(n)?, &DataType::Int64)?;
        let size = size.as_primitive::<Int64Type>();
        let sizes: Int64Array = (0..n).map(|i| Some(if size.is_valid(i) { size.value(i) } else { 0 })).collect();
        if sizes.values().iter().any(|&s| s < 0) {
            return Err(refused("22003", format!("{}: a size must not be negative", self.name)));
        }
        args.args[1] = ColumnarValue::Array(Arc::new(sizes));
        fits(&self.name, &args.args, n)?;
        self.inner.invoke_with_args(args)?.into_array(n)
    }
    /// `inner`'s answer as the type given (a length, DuckDB's BIGINT or Postgres's INTEGER). `inner` is asked for its
    /// own type (its UInt64), not this one's: a debug build checks that an answer is of the type its call was told.
    fn narrowed(&self, mut args: ScalarFunctionArgs, to: DataType) -> Result<ArrayRef> {
        let n = args.number_rows;
        let scalars: Vec<Option<&ScalarValue>> = args.args.iter().map(|a| match a { ColumnarValue::Scalar(s) => Some(s), ColumnarValue::Array(_) => None }).collect();
        let own = self.inner.return_field_from_args(ReturnFieldArgs { arg_fields: &args.arg_fields, scalar_arguments: &scalars })?;
        args.return_field = own;
        Ok(cast(&self.inner.invoke_with_args(args)?.into_array(n)?, &to)?)
    }
    /// Whether the list holds the item, NULL where the list or the item is NULL (an untyped NULL one is NULL throughout).
    fn contains(&self, args: ScalarFunctionArgs) -> Result<ArrayRef> {
        let n = args.number_rows;
        let [l, x] = &args.args[..] else { return exec_err!("{} takes a list and an item", self.name) };
        let (l, x) = (l.to_array(n)?, x.to_array(n)?);
        if l.data_type().is_null() || x.data_type().is_null() {
            return Ok(new_null_array(&DataType::Boolean, n));
        }
        let fields = vec![Arc::new(Field::new("a", l.data_type().clone(), true)), Arc::new(Field::new("b", x.data_type().clone(), true))];
        let has = datafusion::functions_nested::array_has::array_has_udf();
        let inner_args = ScalarFunctionArgs { args: vec![ColumnarValue::Array(l.clone()), ColumnarValue::Array(x.clone())], arg_fields: fields, ..args };
        let res = has.invoke_with_args(inner_args)?.into_array(n)?;
        let res = res.as_boolean();
        let out: BooleanArray = (0..n).map(|i| if l.is_null(i) || x.is_null(i) { None } else { res.is_valid(i).then(|| res.value(i)) }).collect();
        Ok(Arc::new(out))
    }
    /// The list (or the bytes) given `k` times for each row, empty for a count of 0 or less, NULL where either is NULL. What
    /// all the rows' answers would take is worked out first and refused past `MOST` (54000), before anything is built: one
    /// call builds it, which the memory watch can't stop (12-07 audit H2).
    fn repeated(&self, args: &[ColumnarValue], n: usize, t: &DataType) -> Result<ArrayRef> {
        let [a, k] = args else { return exec_err!("{} takes a value and a count", self.name) };
        let (a, k) = (a.to_array(n)?, cast(&k.to_array(n)?, &DataType::Int64)?);
        let k = k.as_primitive::<Int64Type>();
        let times = |i: usize| k.is_valid(i).then(|| k.value(i).max(0) as u64);
        let mut total = 0u64; // (bytes, or for a list its items' bytes, all the rows' answers would take)
        let mut take = |size: usize, m: u64| -> Result<()> {
            total = (size as u64).checked_mul(m).and_then(|b| total.checked_add(b)).filter(|&b| b <= MOST).ok_or_else(|| too_large(&self.name))?;
            Ok(())
        };
        if let DataType::Binary = t {
            let a = a.as_binary::<i32>();
            for i in (0..n).filter(|&i| a.is_valid(i)) {
                take(a.value(i).len(), times(i).unwrap_or(0))?;
            }
            let out: BinaryArray = (0..n).map(|i| match (a.is_valid(i), times(i)) { (true, Some(m)) => Some(a.value(i).repeat(m as usize)), _ => None }).collect();
            return Ok(Arc::new(out));
        }
        let l = cast(&a, &DataType::List(item(t).expect("a list")))?;
        let l = l.as_list::<i32>();
        let data = l.values().to_data();
        for i in (0..n).filter(|&i| l.is_valid(i)) {
            take(crate::answer::values_size(&l.value(i)), times(i).unwrap_or(0))?;
        }
        let mut out = MutableArrayData::new(vec![&data], true, 0);
        let mut offsets = vec![0i32];
        let mut valid = Vec::with_capacity(n);
        for i in 0..n {
            let (s, e) = (l.value_offsets()[i] as usize, l.value_offsets()[i + 1] as usize);
            let m = if l.is_valid(i) { times(i) } else { None };
            for _ in 0..m.filter(|_| e > s).unwrap_or(0) {
                out.try_extend(0, s, e)?;
            }
            offsets.push(out.len() as i32);
            valid.push(m.is_some());
        }
        let field = item(t).expect("a list");
        Ok(Arc::new(ListArray::try_new(field, OffsetBuffer::new(offsets.into()), make_array(out.freeze()), Some(NullBuffer::from(valid)))?))
    }
}

/// The types Postgres gives the arguments of `generate_series(start, stop[, step])` (and of `range`) where one is a text or a
/// NULL of no type of its own, or their types differ. Beside a numeric every one is numeric: the start and the step of the
/// finer scale of the two, which the series has, and the stop of its own. Beside whole numbers a text is one. Beside a time a
/// text or a DATE is a TIMESTAMPTZ if either end is one, else a TIMESTAMP if either is, else a DATE; and the step is an
/// INTERVAL. None where nothing says a type (`'1', '5'`), and where DataFusion's own signature reads or refuses them. (A
/// text's own type is lost here, so a column of texts is read as a bare one is: Postgres refuses it.)
pub(crate) fn series_types(types: &[DataType]) -> Option<Vec<DataType>> {
    let (start, stop, step) = match types {
        [start, stop] => (start, stop, None),
        [start, stop, step] => (start, stop, Some(step)),
        _ => return None,
    };
    let open = |t: &DataType| texted(t) || t.is_null();
    if types.iter().all(|t| open(t) || t.is_integer() || t.is_decimal()) {
        if !types.iter().any(DataType::is_decimal) {
            let read = types.iter().any(texted) && types.iter().any(DataType::is_integer);
            return read.then(|| vec![DataType::Int64; types.len()]);
        }
        if texted(start) || step.is_some_and(texted) {
            return None; // (its own scale is the series', and only its text says it)
        }
        let places = |t: &DataType| match t {
            DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => (*s).max(0),
            t if texted(t) => 18,
            _ => 0,
        };
        let series = DataType::Decimal128(38, places(start).max(step.map_or(0, places)));
        return Some([series.clone(), DataType::Decimal128(38, places(stop))].into_iter().chain(step.map(|_| series)).collect());
    }
    let dated = |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64);
    let timed = |t: &DataType| dated(t) || matches!(t, DataType::Timestamp(..));
    let ends = [start, stop];
    let stepped = step.is_some_and(|s| open(s) || matches!(s, DataType::Interval(_)));
    if !stepped || !ends.iter().all(|t| open(t) || timed(t)) || !ends.iter().any(|t| timed(t)) {
        return None;
    }
    let zoned = ends.iter().find_map(|t| match t { DataType::Timestamp(_, Some(z)) => Some(z.clone()), _ => None });
    let stamped = zoned.is_some() || ends.iter().any(|t| matches!(t, DataType::Timestamp(..)));
    let end = |t: &DataType| match t {
        DataType::Timestamp(_, z) if z.is_some() == zoned.is_some() => t.clone(),
        _ if stamped => DataType::Timestamp(TimeUnit::Nanosecond, zoned.clone()),
        t if dated(t) => t.clone(),
        _ => DataType::Date32,
    };
    Some(vec![end(start), end(stop), DataType::Interval(IntervalUnit::MonthDayNano)])
}

/// The dates or the times, `of` that type, of a `generate_series` (or `range`, which ends before its stop) for each row, each a
/// step after the one before by the calendar, as Postgres and DuckDB take them. DataFusion's `range` of dates ended a step before
/// the stop, so one of months could lack its last (`range(DATE '2024-01-15', DATE '2024-05-01', INTERVAL 1 MONTH)` had no
/// April), it left a step's hours out over dates, and a time past 2262 made the list NULL.
fn moments(name: &str, args: &[ColumnarValue], n: usize, of: &DataType) -> Result<ArrayRef> {
    let n = if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) { 1 } else { n }; // (built once for them all)
    let arrays = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let day = 86_400_000_000i64;
    match of {
        DataType::Date32 => stepped::<Date32Type>(name, &arrays, of, |at, by| Date32Type::add_month_day_nano_opt(at, by)),
        DataType::Timestamp(unit, zone) => {
            let tz: Tz = zone.as_deref().unwrap_or("+00:00").parse()?;
            // (a step of a set length, a day too where no zone's clock changes, is a sum)
            let even = |by: IntervalMonthDayNano| (by.months == 0 && (by.days == 0 || zone.is_none())).then_some((i64::from(by.days) * day, by.nanoseconds));
            match unit {
                TimeUnit::Nanosecond => stepped::<TimestampNanosecondType>(name, &arrays, of, |at, by| match even(by) {
                    Some((micros, nanos)) => at.checked_add(micros.checked_mul(1000)?)?.checked_add(nanos),
                    None => TimestampNanosecondType::add_month_day_nano(at, by, tz),
                }),
                _ => stepped::<TimestampMicrosecondType>(name, &arrays, of, |at, by| match even(by) {
                    Some((micros, nanos)) => at.checked_add(micros)?.checked_add(nanos / 1000),
                    None => TimestampMicrosecondType::add_month_day_nano(at, by, tz),
                }),
            }
        }
        t => exec_err!("{name} takes dates or times, not {t}"),
    }
}

/// `moments`, `next` the one a step after another (None: past what the type holds, so past every stop). A step that goes both
/// ways is refused before (`steps`).
fn stepped<T: ArrowPrimitiveType>(name: &str, a: &[ArrayRef], of: &DataType, next: impl Fn(T::Native, IntervalMonthDayNano) -> Option<T::Native>) -> Result<ArrayRef> {
    // (a time is an instant whatever zone it is shown in)
    let typed = |x: &ArrayRef| match (of, x.data_type()) {
        (DataType::Timestamp(unit, _), DataType::Timestamp(_, zone)) => cast(x, &DataType::Timestamp(*unit, zone.clone())),
        _ => cast(x, of),
    };
    let (start, stop, by) = (typed(&a[0])?, typed(&a[1])?, cast(&a[2], &DataType::Interval(IntervalUnit::MonthDayNano))?);
    let (start, stop, by) = (start.as_primitive::<T>(), stop.as_primitive::<T>(), by.as_primitive::<IntervalMonthDayNanoType>());
    let (mut values, mut offsets, mut valid) = (Vec::<T::Native>::new(), vec![0i32], Vec::with_capacity(start.len()));
    for row in 0..start.len() {
        let live = start.is_valid(row) && stop.is_valid(row) && by.is_valid(row);
        if live {
            let (mut at, stop, by) = (start.value(row), stop.value(row), by.value(row));
            if *of == DataType::Date32 && by.nanoseconds != 0 {
                return Err(refused("22023", format!("{name} of dates by a step of hours that a column gives: cast the first date to TIMESTAMP")));
            }
            let day = 86_400_000_000_000i128;
            let far = i128::from(by.months) * 30 * day + i128::from(by.days) * day + i128::from(by.nanoseconds);
            if far == 0 {
                return Err(no_step());
            }
            let back = far < 0;
            while at == stop && name != "range" || at != stop && (at < stop) != back {
                values.push(at);
                match next(at, by) {
                    Some(then) if then == at => return Err(no_step()), // (less than its type can tell)
                    Some(then) => at = then,
                    None => break,
                }
            }
        }
        offsets.push(values.len() as i32);
        valid.push(live);
    }
    let items = PrimitiveArray::<T>::from_iter_values(values).with_data_type(of.clone());
    Ok(Arc::new(ListArray::try_new(Arc::new(Field::new_list_field(of.clone(), true)), OffsetBuffer::new(offsets.into()), Arc::new(items), Some(valid.into()))?))
}

/// The numbers of a numeric `generate_series` (or `range`, which ends before its stop) for each row, a list of them with the
/// places of the start and the step, as Postgres's have (`1.1, 2.4, 3.7`): NULL where an argument is, refused for a step of 0,
/// and for more than `MOST` bytes in all, before any is built.
fn numbers(name: &str, args: &[ColumnarValue], n: usize) -> Result<ArrayRef> {
    let n = if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) { 1 } else { n }; // (built once for them all)
    let arrays = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let (DataType::Decimal128(precision, places), DataType::Decimal128(_, stops)) = (arrays[0].data_type(), arrays[1].data_type()) else {
        return exec_err!("{name} takes numerics, not {} and {}", arrays[0].data_type(), arrays[1].data_type());
    };
    let of: Vec<_> = arrays.iter().map(|a| a.as_primitive::<Decimal128Type>()).collect();
    // (the stop may have more places than the series: how many steps reach it is counted at the finer of the two)
    let unit = |places: i8| 10i128.pow(places.unsigned_abs().into());
    let (finer, coarser) = (unit((stops - places).max(0)), unit((places - stops).max(0)));
    let (mut values, mut offsets, mut valid) = (Vec::<i128>::new(), vec![0i32], Vec::with_capacity(n));
    for row in 0..n {
        let live = of.iter().all(|a| a.is_valid(row));
        if live {
            let (start, step) = (of[0].value(row), of.get(2).map_or_else(|| unit(*places), |s| s.value(row)));
            if step == 0 {
                return Err(no_step());
            }
            let span = of[1].value(row).saturating_mul(coarser).saturating_sub(start.saturating_mul(finer));
            let by = step.saturating_mul(finer);
            let (far, each) = (span.unsigned_abs(), by.unsigned_abs());
            let count = match (span.signum() * by.signum() < 0, name) {
                (true, _) => 0, // (it steps away from the stop)
                (_, "range") => far.div_ceil(each),
                _ => far / each + 1,
            };
            if (values.len() as u128).saturating_add(count).saturating_mul(16) > u128::from(MOST) {
                return Err(too_large(name));
            }
            values.extend((0..count as i128).map(|k| start + k * step));
        }
        offsets.push(values.len() as i32);
        valid.push(live);
    }
    let values = Decimal128Array::from(values).with_precision_and_scale(*precision, *places)?;
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Ok(Arc::new(ListArray::try_new(field, OffsetBuffer::new(offsets.into()), Arc::new(values), Some(NullBuffer::from(valid)))?))
}

/// A series' step of nothing, in Postgres's words.
pub(crate) fn no_step() -> DataFusionError { refused("22023", "step size cannot equal zero") }

/// Refused (54000) where what `name` would build for these arguments comes to more than `MOST` bytes, all its rows
/// together, worked out before anything is built: each answer is built whole in one call, which the memory watch can't
/// stop (12-07 and 12-08 audits H2). A pad's text counts the bytes its characters take (the widest of its text's and its
/// fill's, an ASCII one 1 byte), and one value of more than 1 GB at 4 bytes a character is refused whatever else the batch
/// holds, as Postgres refuses it (12-09 audit M4: counting 4 bytes for every row refused what Postgres answers, by the batch's
/// size). A row with a NULL argument builds nothing. A function this doesn't know passes.
pub(crate) fn fits(name: &str, args: &[ColumnarValue], n: usize) -> Result<()> {
    let n = if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) { 1 } else { n }; // (built once for them all)
    let a = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let int = |i: usize| -> Result<Vec<i64>> { Ok(cast(&a[i], &DataType::Int64)?.as_primitive::<Int64Type>().iter().map(|v| v.unwrap_or(0).max(0)).collect()) };
    let live = |r: &usize| a.iter().all(|x| !x.data_type().is_null() && x.is_valid(*r));
    let sizes: Vec<u64> = match name {
        "lpad" | "rpad" | "spark_lpad" | "spark_rpad" => {
            let k = int(1)?;
            if matches!(a[0].data_type(), DataType::Binary | DataType::LargeBinary | DataType::BinaryView) {
                k.into_iter().map(|k| k as u64).collect()
            } else {
                if (0..n).filter(live).any(|r| (k[r] as u64).saturating_mul(4) > MOST) {
                    return Err(too_large(name));
                }
                let (text, fill) = (widths(&a[0])?, a.get(2).map(widths).transpose()?);
                k.into_iter().enumerate().map(|(r, k)| (k as u64).saturating_mul(text[r].max(fill.as_ref().map_or(1, |f| f[r])))).collect()
            }
        }
        "space" => int(0)?.into_iter().map(|k| k as u64).collect(),
        "repeat" if !listed(a[0].data_type()) => {
            let bytes = cast(&datafusion::arrow::compute::kernels::length::length(&a[0])?, &DataType::Int64)?;
            bytes.as_primitive::<Int64Type>().iter().zip(int(1)?).map(|(b, k)| (b.unwrap_or(0) as u64).saturating_mul(k as u64)).collect()
        }
        "array_repeat" | "spark_array_repeat" => int(1)?.into_iter().enumerate().map(|(i, k)| (crate::answer::values_size(&a[0].slice(i, 1)) as u64 + 8).saturating_mul(k as u64)).collect(), // (and an index of 8 bytes each, as it builds them)
        "array_resize" => {
            let width = item(a[0].data_type()).and_then(|f| f.data_type().primitive_width()).unwrap_or(8) as u64;
            int(1)?.into_iter().map(|k| (k as u64).saturating_mul(width)).collect()
        }
        "range" | "generate_series" => steps(&a)?.into_iter().map(|k| k.saturating_mul(8)).collect(),
        _ => return Ok(()),
    };
    let mut total = 0u64;
    for r in (0..n).filter(live) {
        total = total.checked_add(sizes[r]).filter(|&t| t <= MOST).ok_or_else(|| too_large(name))?;
    }
    Ok(())
}

/// The bytes the widest character of each row's text takes in UTF-8 (1 for ASCII and for NULL), read off its bytes' leads.
fn widths(x: &ArrayRef) -> Result<Vec<u64>> {
    let text = cast(x, &DataType::Utf8)?;
    let widest = |b: &[u8]| b.iter().map(|&c| match c { 0xF0.. => 4, 0xE0.. => 3, 0xC0.. => 2, _ => 1 }).max().unwrap_or(1);
    Ok(text.as_string::<i32>().iter().map(|v| v.map_or(1, |v| widest(v.as_bytes()))).collect())
}

/// How many items each row's `range` or `generate_series` would give, at most: its span over its step, counting a step by
/// an interval at its shortest (a month as 28 days, a day of a TIMESTAMPTZ as 23 hours, `1 day -01:00` as 22); none where the
/// step is 0 or a whole number pointing away from the stop. A step by an interval that may go forward or back, or nowhere
/// (`1 mon -30 days`), is refused: it may never reach the stop.
fn steps(a: &[ArrayRef]) -> Result<Vec<u64>> {
    let (start, stop) = match a { [stop] => (None, stop), [start, stop, ..] => (Some(start), stop), [] => return Ok(vec![]) };
    let hour = 3_600_000_000_000i128;
    // (a day at its shortest and at its longest, in nanoseconds, as each time is counted)
    let day = match stop.data_type() {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => (24 * hour, 24 * hour),
        DataType::Timestamp(..) => (23 * hour, 25 * hour),
        _ => (0, 0),
    };
    let units = |x: &ArrayRef| -> Result<Vec<i128>> {
        let (x, unit) = match x.data_type() {
            DataType::Date32 | DataType::Date64 => (cast(x, &DataType::Date32)?, 24 * hour),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => (x.clone(), 1),
            DataType::Timestamp(_, zone) => (cast(x, &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))?, 1000),
            _ => (x.clone(), 1),
        };
        Ok(cast(&x, &DataType::Int64)?.as_primitive::<Int64Type>().iter().map(|v| i128::from(v.unwrap_or(0)) * unit).collect())
    };
    let (from, to) = (start.map_or_else(|| Ok(vec![0; stop.len()]), units)?, units(stop)?);
    let (step, signed) = match a.get(2) {
        None => (vec![1; stop.len()], true),
        Some(s) if matches!(s.data_type(), DataType::Interval(_)) => {
            let s = cast(s, &DataType::Interval(IntervalUnit::MonthDayNano))?;
            let shortest = |v: IntervalMonthDayNano| {
                // (each part's least and most: a part that goes back is least at its longest)
                let part = |n: i32, (short, long): (i128, i128)| if n < 0 { (i128::from(n) * long, i128::from(n) * short) } else { (i128::from(n) * short, i128::from(n) * long) };
                let (months, days) = (part(v.months, (28 * day.0, 31 * day.1)), part(v.days, day));
                let time = i128::from(v.nanoseconds);
                let (least, most) = (months.0 + days.0 + time, months.1 + days.1 + time);
                match (least, most) {
                    (0, 0) => Ok(0),
                    _ if least > 0 => Ok(least),
                    _ if most < 0 => Ok(-most),
                    _ => Err(refused("22023", "a step that may go forward or back is not one a series can take")),
                }
            };
            (s.as_primitive::<IntervalMonthDayNanoType>().iter().map(|v| v.map_or(Ok(0), shortest)).collect::<Result<Vec<i128>>>()?, false)
        }
        Some(s) => (units(s)?, true),
    };
    let count = |((f, t), s): ((i128, i128), i128)| match s {
        0 => 0,
        _ if signed && (t - f).signum() * s.signum() < 0 => 0,
        _ => u64::try_from((t - f).abs() / s.abs() + 1).unwrap_or(u64::MAX),
    };
    Ok(from.into_iter().zip(to).zip(step).map(count).collect())
}

/// `text`'s n-th character for each row, counted from 1 (a negative n from the end, -1 the last): '' where n is 0 or past
/// the text's end, NULL where either is NULL.
fn text_at(args: &[ColumnarValue], n: usize) -> Result<ArrayRef> {
    let [s, k] = args else { return exec_err!("array_extract takes a text and a position") };
    let (s, k) = (cast(&s.to_array(n)?, &DataType::Utf8)?, cast(&k.to_array(n)?, &DataType::Int64)?);
    let (s, k) = (s.as_string::<i32>(), k.as_primitive::<Int64Type>());
    let out: StringArray = (0..n)
        .map(|i| {
            if !(s.is_valid(i) && k.is_valid(i)) {
                return None;
            }
            let text = s.value(i);
            let at = match k.value(i) {
                p if p > 0 => p - 1,
                p if p < 0 => text.chars().count() as i64 + p,
                _ => -1,
            };
            let ch = usize::try_from(at).ok().and_then(|at| text.chars().nth(at));
            Some(ch.map(String::from).unwrap_or_default())
        })
        .collect();
    Ok(Arc::new(out))
}

/// Each byte of `a` (a text's as UTF-8) as two uppercase hex digits, NULL where it is NULL.
fn hex(a: &ArrayRef) -> Result<ArrayRef> {
    let a = cast(a, &DataType::Binary)?;
    let out: StringArray = a.as_binary::<i32>().iter().map(|b| b.map(|b| b.iter().map(|c| format!("{c:02X}")).collect::<String>())).collect();
    Ok(Arc::new(out))
}

impl ScalarUDFImpl for Lists {
    fn name(&self) -> &str { &self.name }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
    // (an item goes by its subscript, `a[1]`, whichever way it was written: DataFusion's array_element does)
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        match self.kind {
            Kind::Element => self.inner.schema_name(args),
            _ => Ok(format!("{}({})", self.name, args.iter().map(|a| a.schema_name().to_string()).collect::<Vec<_>>().join(","))),
        }
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if self.kind == Kind::Series {
            let met = series_types(types).map_or_else(|| self.inner_types(types), Ok)?;
            // (DataFusion's takes every time as one of nanoseconds, which end in 2262)
            let fine = types.iter().any(|t| matches!(t, DataType::Timestamp(TimeUnit::Nanosecond, _)));
            return Ok(met.into_iter().map(|t| match t {
                DataType::Timestamp(TimeUnit::Nanosecond, zone) if !fine => DataType::Timestamp(TimeUnit::Microsecond, zone),
                t => t,
            }).collect());
        }
        if !self.ours(types) {
            return self.inner_types(types);
        }
        match self.kind {
            Kind::Items | Kind::Joined => Ok(types.to_vec()),
            Kind::Int | Kind::Big => self.inner_types(types),
            Kind::Cat => {
                let list = types.iter().find(|t| listed(t)).expect("a list, by `ours`");
                self.inner_types(&types.iter().map(|t| if t.is_null() { list.clone() } else { t.clone() }).collect::<Vec<_>>())
            }
            Kind::Element => Ok(vec![DataType::Utf8, DataType::Int64]),
            Kind::Hex => Ok(vec![match &types[0] {
                t @ (DataType::Int64 | DataType::UInt64) => t.clone(),
                DataType::UInt32 => DataType::Int64,
                t if t.is_integer() => DataType::Int32,
                _ => DataType::Binary,
            }]),
            Kind::Contains => coerced(datafusion::functions_nested::array_has::array_has_udf().as_ref(), types),
            Kind::Repeated => Ok(vec![match item(&types[0]) { Some(f) => DataType::List(f), None => types[0].clone() }, DataType::Int64]),
            Kind::Turned => coerced(datafusion::functions_nested::reverse::array_reverse_udf().as_ref(), types),
            Kind::Empty => self.inner_types(&[int_list()]),
            // (an untyped NULL list takes the other list's type, and two of them take a list of integers)
            Kind::HasAll | Kind::Holds | Kind::HasAny => {
                let [a, b] = types else { return Err(DataFusionError::Plan(format!("{} takes two lists", self.name))) };
                let (a, b) = match (a.is_null(), b.is_null()) {
                    (true, true) => (int_list(), int_list()),
                    (true, false) => (b.clone(), b.clone()),
                    (false, true) => (a.clone(), a.clone()),
                    (false, false) => (a.clone(), b.clone()),
                };
                self.inner_types(&[a, b])
            }
            // (an untyped NULL list takes a list of integers, an untyped NULL size a BIGINT)
            Kind::Resized => {
                let mut types = types.to_vec();
                if let Some(t) = types.first_mut().filter(|t| t.is_null()) {
                    *t = int_list();
                }
                if let Some(t) = types.get_mut(1).filter(|t| t.is_null()) {
                    *t = DataType::Int64;
                }
                self.inner_types(&types)
            }
            // (every list as one List type, NULLs too; text beside a list is refused, as DuckDB refuses it)
            Kind::Shared => {
                let one = match types.iter().all(|t| t.is_null()) {
                    true => Arc::new(Field::new_list_field(DataType::Int64, true)),
                    false => self.one_list(types)?,
                };
                Ok(vec![DataType::List(one); types.len()])
            }
            _ => Ok(vec![DataType::List(self.one_list(types)?); types.len()]),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match self.kind {
            Kind::Items if self.ours(types) => Ok(DataType::Int64),
            Kind::Joined if self.ours(types) => Ok(DataType::Utf8),
            Kind::Int => Ok(DataType::Int32),
            Kind::Big => Ok(DataType::Int64),
            Kind::Element if self.ours(types) => Ok(DataType::Utf8),
            Kind::Hex if self.ours(types) => Ok(DataType::Utf8),
            Kind::Repeated if self.ours(types) => Ok(types[0].clone()),
            Kind::Turned if self.ours(types) => datafusion::functions_nested::reverse::array_reverse_udf().return_type(types),
            Kind::Contains | Kind::HasAll | Kind::Holds | Kind::HasAny => Ok(DataType::Boolean),
            Kind::Shared | Kind::Resized => Ok(types[0].clone()),
            Kind::Series if self.ours(types) => Ok(DataType::List(Arc::new(Field::new_list_field(types[0].clone(), true)))),
            _ => self.inner.return_type(types),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let mut types: Vec<DataType> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        // (dates by a step of hours are times)
        let hours = matches!(args.scalar_arguments.get(2), Some(Some(ScalarValue::IntervalMonthDayNano(Some(v)))) if v.nanoseconds != 0);
        if self.kind == Kind::Series && hours && types[0] == DataType::Date32 {
            types[0] = DataType::Timestamp(TimeUnit::Microsecond, None);
        }
        match self.ours(&types) {
            true => Ok(Arc::new(Field::new(self.name(), self.return_type(&types)?, true))),
            false => self.inner.return_field_from_args(args),
        }
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // (a type it can't tell here leaves the call as written)
        let Ok(types) = args.iter().map(|a| info.get_data_type(a)).collect::<Result<Vec<_>>>() else { return Ok(ExprSimplifyResult::Original(args)) };
        match self.ours(&types) || self.kind == Kind::NoNulls {
            true => Ok(ExprSimplifyResult::Original(args)),
            // (`inner` writes a constant list as `x IN (…)`, where a NULL item makes the answer NULL: DuckDB's is false)
            false if self.kind == Kind::Has => match &args[..] {
                [Expr::Literal(ScalarValue::List(l), _), _] if !l.is_empty() && l.is_valid(0) => {
                    let l: ArrayRef = l.clone();
                    let list = Expr::Literal(ScalarValue::try_from_array(&without_nulls(&l, None)?, 0)?, None);
                    self.inner.simplify(vec![list, args[1].clone()], info)
                }
                [Expr::ScalarFunction(_), _] => Ok(ExprSimplifyResult::Original(args)), // (`make_array(a, b)` of columns, which can be NULL)
                _ => self.inner.simplify(args, info),
            },
            false => self.inner.simplify(args, info),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let types: Vec<DataType> = args.args.iter().map(|a| a.data_type()).collect();
            let out: ArrayRef = match self.kind {
                Kind::NoNulls => {
                    let args = alike(args, true)?;
                    // (its items' field as the argument's, which `return_type` promised: a DuckDB file calls it `element`)
                    let (n, field) = (args.number_rows, match args.return_field.data_type() { DataType::List(f) => Some(f.clone()), _ => None });
                    without_nulls(&self.inner.invoke_with_args(args)?.into_array(n)?, field)?
                }
                Kind::HasAll | Kind::Holds | Kind::HasAny => self.has(alike(args, false)?)?,
                Kind::Shared => self.shared(alike(args, true)?)?,
                Kind::Resized => self.resized(args)?,
                Kind::Int => self.narrowed(args, DataType::Int32)?,
                Kind::Big => self.narrowed(args, DataType::Int64)?,
                Kind::Element if self.ours(&types) => text_at(&args.args, args.number_rows)?,
                Kind::Contains if self.ours(&types) => self.contains(alike(args, false)?)?,
                Kind::Repeated if self.ours(&types) => self.repeated(&args.args, args.number_rows, &types[0])?,
                Kind::Turned if self.ours(&types) => {
                    let n = args.number_rows;
                    datafusion::functions_nested::reverse::array_reverse_udf().invoke_with_args(args)?.into_array(n)?
                }
                Kind::Hex if types[0].is_signed_integer() => pondra_base::pg_numbers::hex(&args.args[0].to_array(args.number_rows)?)?,
                Kind::Hex if texted(&types[0]) || types[0] == DataType::Binary => hex(&args.args[0].to_array(args.number_rows)?)?,
                Kind::Items if self.ours(&types) => {
                    let [l] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
                    let l = l.to_array(args.number_rows)?;
                    let l = cast(&l, &DataType::List(item(l.data_type()).expect("a list")))?;
                    let l = l.as_list::<i32>();
                    Arc::new((0..l.len()).map(|i| l.is_valid(i).then(|| l.value_length(i) as i64)).collect::<Int64Array>())
                }
                Kind::Joined if self.ours(&types) => joined(&args.args, args.number_rows)?,
                Kind::Series if self.ours(&types) && !types.iter().any(DataType::is_decimal) => {
                    fits(&self.name, &args.args, args.number_rows)?;
                    moments(&self.name, &args.args, args.number_rows, item(args.return_field.data_type()).expect("a list").data_type())?
                }
                Kind::Series if self.ours(&types) => numbers(&self.name, &args.args, args.number_rows)?,
                Kind::Sized | Kind::Repeated | Kind::Series => {
                    fits(&self.name, &args.args, args.number_rows)?;
                    let n = args.number_rows;
                    self.inner.invoke_with_args(padded(&self.name, args))?.into_array(n)?
                }
                Kind::Made if types.iter().all(|t| *t == types[0] && !t.is_null()) && !types.is_empty() => {
                    let columns = args.args.iter().map(|a| a.to_array(args.number_rows)).collect::<Result<Vec<_>>>()?;
                    let items = laid(&columns)?;
                    Arc::new(ListArray::try_new(Arc::new(Field::new_list_field(types[0].clone(), true)), OffsetBuffer::from_repeated_length(columns.len(), args.number_rows), items, None)?)
                }
                kind => {
                    let args = match kind { Kind::Has => alike(args, false)?, Kind::Element | Kind::Slice => near(args), _ => args };
                    let n = args.number_rows;
                    self.inner.invoke_with_args(args)?.into_array(n)?
                }
            };
            Ok(out)
        })
    }
}

/// The values of `columns`, all of one type and length, row by row: each row's first, its second and so on. DataFusion's
/// `make_array` copies them one at a time through a call by pointer, which was most of what `[a, b, c]` and the function over it
/// took (12-24).
fn laid(columns: &[ArrayRef]) -> Result<ArrayRef> {
    let (rows, wide, of) = (columns[0].len(), columns.len(), columns[0].data_type());
    // (an interval's fields need not lie where a number of its size has to)
    let items = match of.primitive_width().filter(|_| rows > 0 && !matches!(of, DataType::Interval(_))) {
        Some(1) => numbers_laid::<i8>(columns),
        Some(2) => numbers_laid::<i16>(columns),
        Some(4) => numbers_laid::<i32>(columns),
        Some(8) => numbers_laid::<i64>(columns),
        Some(16) => numbers_laid::<i128>(columns),
        Some(32) => numbers_laid::<i256>(columns),
        _ if matches!(of, DataType::Utf8View | DataType::BinaryView) => {
            let all = datafusion::arrow::compute::concat(&columns.iter().map(|c| c.as_ref()).collect::<Vec<_>>())?; // (their views alone: no text is copied)
            let places = (0..rows).flat_map(|row| (0..wide).map(move |c| (c * rows + row) as u32));
            return Ok(take(&all, &UInt32Array::from_iter_values(places), None)?);
        }
        _ => {
            let places: Vec<(usize, usize)> = (0..rows).flat_map(|row| (0..wide).map(move |c| (c, row))).collect();
            return Ok(interleave(&columns.iter().map(|c| c.as_ref()).collect::<Vec<_>>(), &places)?);
        }
    };
    let nulls = columns.iter().any(|c| c.null_count() > 0).then(|| {
        let mut valid = BooleanBufferBuilder::new(rows * wide);
        valid.append_n(rows * wide, true);
        for (c, column) in columns.iter().enumerate() {
            let missing = column.nulls().filter(|n| n.null_count() > 0).map(|n| !n.inner());
            missing.iter().flat_map(|m| m.set_indices()).for_each(|row| valid.set_bit(row * wide + c, false));
        }
        NullBuffer::new(valid.finish())
    });
    Ok(make_array(ArrayData::builder(of.clone()).len(rows * wide).add_buffer(items).nulls(nulls).build()?))
}

/// `laid`'s numbers, each of the bytes an `N` has.
fn numbers_laid<N: ArrowNativeType>(columns: &[ArrayRef]) -> Buffer {
    let mut items = vec![N::default(); columns[0].len() * columns.len()];
    for (c, column) in columns.iter().enumerate() {
        let data = column.to_data();
        items[c..].iter_mut().step_by(columns.len()).zip(data.buffer::<N>(0)).for_each(|(to, from)| *to = *from);
    }
    Buffer::from_vec(items)
}

/// `lpad`'s and `rpad`'s arguments, a length below 0 as 0: both give the empty text (Postgres's). DataFusion's adds up a column's
/// lengths as they are to make room for its answer, and one below 0 made it ask for more than there is: a panic.
fn padded(name: &str, mut args: ScalarFunctionArgs) -> ScalarFunctionArgs {
    if !matches!(name, "lpad" | "rpad" | "spark_lpad" | "spark_rpad") {
        return args;
    }
    match args.args.get_mut(1) {
        Some(ColumnarValue::Scalar(ScalarValue::Int64(Some(n)))) => *n = (*n).max(0),
        Some(ColumnarValue::Array(a)) => {
            if let Some(n) = a.as_primitive_opt::<Int64Type>().filter(|n| n.iter().flatten().any(|n| n < 0)) {
                *a = Arc::new(n.unary::<_, Int64Type>(|n| n.max(0)));
            }
        }
        _ => {}
    }
    args
}

/// The arguments as a search compares them (`pg_arrays::normal`: -0.0 is 0, and 24 hours are a day). Where the answer shows
/// their items (`shown`), items the comparison would give another type, intervals, stay as they are.
fn alike(mut args: ScalarFunctionArgs, shown: bool) -> Result<ScalarFunctionArgs> {
    for (arg, field) in args.args.iter_mut().zip(args.arg_fields.iter_mut()) {
        let made = match &*arg {
            ColumnarValue::Array(a) => ColumnarValue::Array(normal(a)),
            ColumnarValue::Scalar(s) => ColumnarValue::Scalar(ScalarValue::try_from_array(&normal(&s.to_array()?), 0)?),
        };
        if made.data_type() != arg.data_type() {
            if shown {
                continue;
            }
            *field = Arc::new(field.as_ref().clone().with_data_type(made.data_type()));
        }
        *arg = made;
    }
    Ok(args)
}

/// A place in a list (or a slice's two bounds) cut to what 4 bytes hold, which is past every list's end: DataFusion refuses one
/// past it, where DuckDB answers as for any other place outside the list.
fn near(mut args: ScalarFunctionArgs) -> ScalarFunctionArgs {
    let cut = |k: i64| k.clamp(-i64::from(i32::MAX), i64::from(i32::MAX));
    for arg in args.args.iter_mut().skip(1).take(2) {
        match arg {
            ColumnarValue::Scalar(ScalarValue::Int64(Some(k))) => *k = cut(*k),
            ColumnarValue::Array(a) if a.data_type() == &DataType::Int64 => *a = Arc::new(a.as_primitive::<Int64Type>().unary::<_, Int64Type>(cut)),
            _ => {}
        }
    }
    args
}

/// Postgres's concat over a row's arguments, as text and joined in order, a NULL one left out. A list is its array text
/// (`{1,2}`, by `casts::array_out`), a boolean is `t` or `f` as Postgres writes one, a timestamp, a time, a float or an
/// interval as a cast to text writes it (`casts::leaf_texts`: `2024-01-02 03:04:05.5`, `1.5e+20`), and anything else is
/// its text.
fn joined(args: &[ColumnarValue], n: usize) -> Result<ArrayRef> {
    let arrays = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let texts = arrays
        .iter()
        .map(|a| match a.data_type() {
            t if listed(t) => Ok(a.clone()),
            t if crate::casts::leaf_written(t) => crate::casts::leaf_texts(a),
            DataType::Boolean => Ok(Arc::new(a.as_boolean().iter().map(|b| b.map(|b| if b { "t" } else { "f" })).collect::<StringArray>()) as ArrayRef),
            _ => Ok(cast(a, &DataType::Utf8)?),
        })
        .collect::<Result<Vec<_>>>()?;
    let rows = (0..n)
        .map(|row| -> Result<Option<String>> {
            let mut out = String::new();
            for (a, text) in arrays.iter().zip(&texts) {
                if a.data_type().is_null() || a.is_null(row) {
                    continue;
                }
                if listed(a.data_type()) {
                    out.push_str(&crate::casts::array_out(&items_of(a, row))?);
                } else {
                    out.push_str(text.as_string::<i32>().value(row));
                }
            }
            Ok(Some(out))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StringArray::from(rows)))
}

/// A list array without its NULL items (a NULL list stays NULL), its items' field `field`, or a nullable `item`. The rows of
/// a sliced array hold a part of its values: only that part is read.
fn without_nulls(a: &ArrayRef, field: Option<FieldRef>) -> Result<ArrayRef> {
    let l = cast(a, &DataType::List(item(a.data_type()).ok_or_else(|| DataFusionError::Execution(format!("a list, not {}", a.data_type())))?))?;
    let l = l.as_list::<i32>();
    let first = l.value_offsets()[0];
    let held = l.values().slice(first as usize, (l.value_offsets()[l.len()] - first) as usize);
    let keep = is_not_null(&held)?;
    let kept = l.offsets().lengths().scan(0, |at, n| {
        *at += n;
        Some(keep.slice(*at - n, n).true_count())
    });
    let offsets = OffsetBuffer::from_lengths(kept);
    let field = field.unwrap_or_else(|| item(l.data_type()).expect("a list"));
    Ok(Arc::new(ListArray::try_new(field, offsets, filter(&held, &keep)?, l.nulls().cloned())?))
}

// ---- Arrays out: a list row's items, which `casts::array_out` writes as Postgres's array_out does (`concat`; `duck_json`'s `json_object` reads lists so too) ----

/// The items of row `row` of a list column (a List, LargeList or FixedSizeList), as an array of their values.
pub(crate) fn items_of(list: &ArrayRef, row: usize) -> ArrayRef {
    match list.data_type() {
        DataType::LargeList(_) => list.as_list::<i64>().value(row),
        DataType::FixedSizeList(..) => list.as_fixed_size_list().value(row),
        _ => list.as_list::<i32>().value(row),
    }
}

#[cfg(test)]
mod tests {
    use super::laid;
    use crate::casts::array_out;
    use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, Int64Array, ListArray, PrimitiveArray, StringArray, StructArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::compute::{cast, filter, is_not_null};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Int32Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, DECIMAL128_MAX_PRECISION};

    #[test]
    fn array_out_writes_items_as_postgres_does() {
        // (psql: {"a b","","NULL","x\"y","p\\q",NULL,"c,d"}, {t,f}, {1.5}, {1,-2})
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("a b"), Some(""), Some("NULL"), Some("x\"y"), Some("p\\q"), None, Some("c,d")]));
        assert_eq!(array_out(&strings).unwrap(), r#"{"a b","","NULL","x\"y","p\\q",NULL,"c,d"}"#);
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false]));
        assert_eq!(array_out(&flags).unwrap(), "{t,f}");
        let reals: ArrayRef = Arc::new(Float64Array::from(vec![1.5]));
        assert_eq!(array_out(&reals).unwrap(), "{1.5}");
        // (psql: a whole float has no point, a bytea its \x, which array_out quotes: {1,-2} and {"\\xfe"})
        let whole: ArrayRef = Arc::new(Float64Array::from(vec![1.0, -2.0]));
        assert_eq!(array_out(&whole).unwrap(), "{1,-2}");
        let bytes: ArrayRef = Arc::new(datafusion::arrow::array::BinaryArray::from(vec![&[0xfe_u8][..]]));
        assert_eq!(array_out(&bytes).unwrap(), r#"{"\\xfe"}"#);
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, -2]));
        assert_eq!(array_out(&ints).unwrap(), "{1,-2}");
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        assert_eq!(array_out(&empty).unwrap(), "{}");
        // (12-08 audit M7: a leaf as Postgres writes it, quoted as array_out quotes; psql 16:
        // {1.5e+20,NaN,Infinity} and {"2024-01-02 03:04:05.5"}, where Arrow's text was 150000000000000000000, inf and a T)
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.5e20, f64::NAN, f64::INFINITY]));
        assert_eq!(array_out(&floats).unwrap(), "{1.5e+20,NaN,Infinity}");
        let stamps: ArrayRef = Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(vec![1_704_164_645_500_000]));
        assert_eq!(array_out(&stamps).unwrap(), r#"{"2024-01-02 03:04:05.5"}"#);
    }

    #[test]
    fn array_out_writes_a_nested_list_unquoted() {
        // (psql: {{1,2},{3,4}})
        let inner = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), Some(2)]), Some(vec![Some(3), Some(4)])]);
        let outer = ListArray::new(Arc::new(Field::new_list_field(inner.data_type().clone(), true)), OffsetBuffer::from_lengths([2]), Arc::new(inner), None);
        assert_eq!(array_out(&outer.value(0)).unwrap(), "{{1,2},{3,4}}");
    }

    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    fn ok(s: &[&str]) -> Vec<String> { s.iter().map(|x| x.to_string()).collect() }

    /// A list made of columns is DataFusion's `make_array`'s, of every type, with NULLs and without, whole columns and pieces.
    #[test]
    fn a_list_of_columns_is_the_rows_values() {
        let whole: ArrayRef = Arc::new(Int64Array::from_iter((0..300).map(|i| (i % 7 != 3).then_some(i * 37 % 101))));
        let texts = cast(&whole, &DataType::Utf8).unwrap();
        let pair = Fields::from(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)]);
        let list = Arc::new(Field::new_list_field(DataType::Int64, true));
        let types = [
            DataType::Int8, DataType::UInt8, DataType::Int16, DataType::Int32, DataType::UInt32, DataType::Int64, DataType::UInt64, DataType::Float32, DataType::Float64, DataType::Boolean, DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8,
            DataType::Binary, DataType::Date32, DataType::Time64(TimeUnit::Microsecond), DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), DataType::Decimal128(DECIMAL128_MAX_PRECISION, 2), DataType::Decimal256(60, 3),
            DataType::Interval(IntervalUnit::MonthDayNano), DataType::Struct(pair.clone()), DataType::List(list.clone()),
        ];
        for t in types {
            let column: ArrayRef = match &t {
                DataType::Binary => cast(&texts, &t).unwrap(),
                DataType::Interval(_) => Arc::new(PrimitiveArray::<IntervalMonthDayNanoType>::from_iter(whole.as_primitive::<Int64Type>().iter().map(|v| v.map(|v| IntervalMonthDayNano::new(1, v as i32, v))))),
                DataType::Struct(_) => Arc::new(StructArray::new(pair.clone(), vec![whole.clone(), texts.clone()], whole.nulls().cloned())),
                DataType::List(_) => Arc::new(ListArray::new(list.clone(), OffsetBuffer::from_lengths((0..300).map(|i| i % 2)), whole.clone(), whole.nulls().cloned())),
                DataType::Date32 => cast(&cast(&whole, &DataType::Int32).unwrap(), &t).unwrap(),
                _ => cast(&whole, &t).unwrap(),
            };
            let held = filter(&column, &is_not_null(&column).unwrap()).unwrap();
            for columns in [vec![column.slice(0, 100), column.slice(101, 100), held.slice(3, 100)], vec![held.slice(0, 5), held.slice(90, 5)], vec![column.slice(9, 40)], vec![column.slice(0, 0), column.slice(7, 0)]] {
                let theirs = datafusion::functions_nested::make_array::array_array::<i32>(&columns, t.clone(), "item").unwrap();
                let ours = laid(&columns).unwrap();
                assert_eq!(&ours, theirs.as_list::<i32>().values(), "{t}");
            }
        }
    }

    #[tokio::test]
    async fn a_lists_length_is_its_number_of_items() {
        // (DuckDB 2.0's: 3, 2 (a list of lists counts its lists), 0, NULL, BIGINT; text keeps its count of characters)
        let sql = "SELECT length(make_array(1, 2, 3)), char_length(make_array(make_array(1, 2), make_array(3))), character_length(CAST(make_array() AS INT[])), length(CAST(NULL AS INT[])), arrow_typeof(length(make_array(1))), length('héllo'), arrow_typeof(length('x'))";
        assert_eq!(row(sql).await.unwrap(), ok(&["3", "2", "0", "NULL", "Int64", "5", "Int32"]));
    }

    #[tokio::test]
    async fn concat_of_a_list_is_postgres_text() {
        // (psql: {1,2}{3}, '' for two NULL lists, {1}{2.5}, {1}a, a{1,2}3, t{1} for a boolean, ab1 for text only)
        let sql = "SELECT concat(make_array(1, 2), NULL, make_array(3)), concat(CAST(NULL AS INT[]), CAST(NULL AS INT[])), concat(make_array(1), make_array(2.5)), concat(make_array(1), 'a'), concat('a', make_array(1, 2), 3), concat(true, make_array(1)), concat('a', NULL, 'b', 1)";
        assert_eq!(row(sql).await.unwrap(), ok(&["{1,2}{3}", "", "{1}{2.5}", "{1}a", "a{1,2}3", "t{1}", "ab1"]));
    }

    /// A sliced array's rows hold a part of its values, from the middle of them: each list keeps its own items.
    #[test]
    fn a_sliced_list_loses_its_own_nulls_only() {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]), Some(vec![None, Some(2), Some(3)]), None, Some(vec![Some(4)]), Some(vec![Some(5), None, Some(6)]),
        ]);
        let of = |a: ListArray| -> Vec<Option<Vec<Option<i32>>>> {
            let out = super::without_nulls(&(Arc::new(a) as ArrayRef), None).unwrap();
            out.as_list::<i32>().iter().map(|l| l.map(|l| l.as_primitive::<Int32Type>().iter().collect())).collect()
        };
        let whole = vec![Some(vec![Some(1)]), Some(vec![Some(2), Some(3)]), None, Some(vec![Some(4)]), Some(vec![Some(5), Some(6)])];
        assert_eq!(of(lists.clone()), whole);
        for (from, n) in [(1, 4), (1, 2), (3, 2), (4, 1), (2, 0)] {
            assert_eq!(of(lists.slice(from, n)), whole[from..from + n], "{n} rows from {from}");
        }
    }

    #[tokio::test]
    async fn list_distinct_leaves_null_out() {
        // (DuckDB 2.0's: [1, -3, 5] in some order, [] for [NULL], NULL for a NULL list; array_distinct keeps its NULL)
        let sql = "SELECT array_sort(list_distinct(make_array(1, 1, NULL, -3, 1, 5))), list_distinct(make_array(NULL, NULL)), list_distinct(CAST(NULL AS INT[])), cardinality(array_distinct(make_array(1, NULL)))";
        assert_eq!(row(sql).await.unwrap(), ok(&["[-3, 1, 5]", "[]", "NULL", "2"]));
    }

    #[tokio::test]
    async fn list_has_all_is_null_for_a_null_list_and_passes_over_null_items() {
        // (DuckDB 2.0's: NULL for a NULL list, typed or untyped; true for [1] over [1, NULL] and for an empty list)
        let sql = "SELECT list_has_all(make_array(1, 2), NULL), list_has_all(CAST(NULL AS INT[]), make_array(1)), list_has_all(NULL, make_array(1)), list_has_all(make_array(1), make_array(1, NULL)), list_has_all(make_array(1, 2), CAST(make_array() AS INT[])), array_has_all(make_array(1), make_array(2))";
        assert_eq!(row(sql).await.unwrap(), ok(&["NULL", "NULL", "NULL", "true", "true", "false"]));
    }

    #[tokio::test]
    async fn list_has_any_is_null_for_a_null_list_and_never_matches_null_items() {
        // (DuckDB 2.0's: NULL for a NULL list, typed or untyped; false when only NULL items would match; true for a shared item)
        let sql = "SELECT list_has_any(NULL, make_array(1)), list_has_any(make_array(1), CAST(NULL AS INT[])), list_has_any(make_array(1, NULL), make_array(NULL)), list_has_any(make_array(1, NULL), make_array(2, NULL)), list_has_any(make_array(1, 2), make_array(2, NULL))";
        assert_eq!(row(sql).await.unwrap(), ok(&["NULL", "NULL", "false", "false", "true"]));
    }

    #[tokio::test]
    async fn list_intersect_is_empty_for_a_null_second_list_and_leaves_out_null_items() {
        // (DuckDB 2.0's: NULL for a NULL first list, [] for a NULL second, [3, 2] with the NULL items left out)
        let sql = "SELECT list_intersect(CAST(NULL AS INT[]), make_array(1)), list_intersect(NULL, NULL), list_intersect(make_array(3, 1, 2), NULL), list_intersect(make_array(3, 1, 2, 2, NULL), make_array(2, 2, NULL, 3))";
        assert_eq!(row(sql).await.unwrap(), ok(&["NULL", "NULL", "[]", "[3, 2]"]));
    }

    #[tokio::test]
    async fn list_resize_takes_a_null_size_as_zero() {
        // (DuckDB 2.0's: [] for a NULL size, typed or untyped, NULL for a NULL list, [3, 1] for a size of 2)
        let sql = "SELECT list_resize(make_array(3, 1, 2), NULL), list_resize(make_array(3, 1, 2), NULL, 9), list_resize(make_array(3, 1, 2), CAST(NULL AS INT), 9), list_resize(NULL, 2), list_resize(make_array(3, 1, 2), 2, 9), cardinality(list_resize(make_array(3, 1, 2), 5, NULL)), array_resize(make_array(3, 1, 2), NULL)";
        assert_eq!(row(sql).await.unwrap(), ok(&["[]", "[]", "[]", "NULL", "[3, 1]", "5", "[]"]));
    }

    #[tokio::test]
    async fn arrays_overlap_and_array_intersect_stay_datafusions() {
        // (DataFusion's answers, as before: they do not error over NULL items; array_intersect keeps its NULL)
        row("SELECT arrays_overlap(make_array(1, NULL), make_array(NULL))").await.unwrap();
        let sql = "SELECT cardinality(array_intersect(make_array(1, NULL), make_array(NULL)))";
        assert_eq!(row(sql).await.unwrap(), ok(&["1"]));
    }

    #[tokio::test]
    async fn positions_and_lengths_are_integers() {
        // (DuckDB 2.0's: 2 as an INTEGER, NULL where no item is or the list is NULL; a list's length a BIGINT)
        let sql = "SELECT array_position(make_array(1, 2, 3), 2), arrow_typeof(array_position(make_array(1, 2, 3), 2)), array_position(make_array(1, 2, 3), 5), array_position(CAST(NULL AS INT[]), 2), list_indexof(make_array(1, 2), 1), arrow_typeof(array_length(make_array(1, 2, 3))), array_length(make_array(1, 2, 3), 1), array_length(CAST(NULL AS INT[]))";
        assert_eq!(row(sql).await.unwrap(), ok(&["2", "Int32", "NULL", "NULL", "1", "Int64", "3", "NULL"]));
        // (Postgres's, of a dimension: an empty array has none)
        let sql = "SELECT array_length(CAST(make_array() AS INT[]), 1), array_length(CAST(make_array() AS INT[])), array_length(make_array(make_array(1, 2)), 2)";
        assert_eq!(row(sql).await.unwrap(), ok(&["NULL", "0", "2"]));
    }

    #[tokio::test]
    async fn array_extract_of_text_is_its_character() {
        // (DuckDB 2.0's: 'a', 'c' for -1, '' at 0 and past the end, 'é' for list_element('héllo', 2); a list's item as it was)
        let sql = "SELECT array_extract('abc', 1), array_extract('abc', -1), array_extract('abc', 0), array_extract('abc', 5), list_element('héllo', 2), list_extract('héllo', -2), array_extract(make_array(1, 2, 3), -1), arrow_typeof(array_extract('abc', 1))";
        assert_eq!(row(sql).await.unwrap(), ok(&["a", "c", "", "", "é", "l", "3", "Utf8"]));
    }

    #[tokio::test]
    async fn contains_of_a_list_is_whether_it_holds_the_item() {
        // (DuckDB 2.0's: false for a missing item, NULL for a NULL item or list, true past a NULL item; text as before)
        let sql = "SELECT contains(make_array(1, 2), 3), contains(make_array(1, 2, NULL), CAST(NULL AS INT)), contains(make_array(1, NULL), 1), contains(CAST(make_array() AS INT[]), 1), contains(make_array(1, 2), CAST(NULL AS INT)), contains(CAST(NULL AS INT[]), 1), contains('abc', 'b')";
        assert_eq!(row(sql).await.unwrap(), ok(&["false", "NULL", "true", "false", "NULL", "NULL", "true"]));
    }

    #[tokio::test]
    async fn repeat_of_a_list_and_of_bytes() {
        // (DuckDB 2.0's: [1, 2, 1, 2] for 2 times, [] for 0 or less, NULL for a NULL count; the bytes 2 times, a BLOB)
        let sql = "SELECT cardinality(repeat(make_array(1, 2), 2)), cardinality(repeat(make_array(1, 2), 0)), cardinality(repeat(make_array(1, 2), -1)), repeat(CAST(NULL AS INT[]), 2) IS NULL, repeat(make_array(1, 2), CAST(NULL AS INT)) IS NULL, octet_length(repeat(X'0102', 2)), arrow_typeof(repeat(X'0102', 2)), repeat('ab', 2)";
        assert_eq!(row(sql).await.unwrap(), ok(&["4", "0", "0", "true", "true", "4", "Binary", "abab"]));
    }

    #[tokio::test]
    async fn what_is_built_from_a_number_is_refused_past_1_gb_before_it_is_built() {
        // (1 GB all a call's rows together, as Postgres refuses lpad and repeat past it, 54000: a text pad counts 4 bytes a
        // character; the 2,000 rows of 1 MB each are one call's)
        // (one part, so the 2,000 rows below are one batch, one call: more parts would split them under the line; a count
        // that is each row's own, as `g % 1` was folded to one 1 MB value built once)
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(1), Arc::new(RuntimeEnv::default()));
        for sql in [
            "SELECT lpad('x', 300000000)",
            "SELECT rpad('x', 5000000000000000000, 'ab')",
            "SELECT repeat('ab', 600000000)",
            "SELECT max(length(repeat('x', 1000000 + g))) FROM generate_series(1, 2000) AS s(g)",
            "SELECT cardinality(repeat(make_array(1, 2), 100000000))",
            "SELECT cardinality(array_repeat(1, 200000000))",
            "SELECT cardinality(list_resize(make_array(1), 300000000))",
            "SELECT cardinality(range(2000000000))",
            "SELECT cardinality(generate_series(1, 2000000000, 1))",
            "SELECT cardinality(range(TIMESTAMP '2000-01-01', TIMESTAMP '2001-01-01', INTERVAL '100 milliseconds'))",
            "SELECT cardinality(generate_series(0.5, 2000000000))",
            "SELECT cardinality(range(0.5, 99999999999999999999999999999999999999, 0.0000000001))",
        ] {
            let e = match crate::engine::sql(&ctx, sql).await { Ok(df) => df.collect().await.map(|_| ()).map_err(anyhow::Error::from), Err(e) => Err(e) };
            let e = e.expect_err(sql);
            assert_eq!(crate::codes::of(&e), "54000", "{sql}: {e:#}");
            assert!(format!("{e:#}").contains("more than 1 GB"), "{sql}: {e:#}");
        }
        // (under it, the answers as before; a range pointing away from its stop is empty, whatever its span)
        let sql = "SELECT lpad('x', 5, '*'), repeat('ab', 3), cardinality(array_repeat(1, 3)), cardinality(range(5)), cardinality(generate_series(1, 5)), cardinality(range(DATE '2024-01-01', DATE '2024-03-01', INTERVAL '1 month')), cardinality(range(0, -2000000000)), cardinality(list_resize(make_array(1), 3))";
        assert_eq!(row(sql).await.unwrap(), ok(&["****x", "ababab", "3", "5", "5", "2", "0", "3"]));
    }

    #[test]
    fn a_pad_counts_the_bytes_its_characters_take() {
        // (12-09 audit M4: 8,192 rows of 33,000 ASCII characters are 270 MB, which Postgres answers; counted at 4 bytes a
        // character they came to 1.08 GB and were refused, by the batch's size. Worked out only: nothing is built here)
        use super::fits;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        let texts = ColumnarValue::Array(Arc::new(StringArray::from(vec!["x"; 8192])));
        let to = |k: i64| ColumnarValue::Scalar(ScalarValue::Int64(Some(k)));
        let text = |f: &str| ColumnarValue::Scalar(ScalarValue::Utf8(Some(f.into())));
        assert!(fits("rpad", &[texts.clone(), to(33_000)], 8192).is_ok());
        assert!(fits("spark_rpad", &[texts.clone(), to(33_000), text("é")], 8192).is_ok(), "(540 MB: 2 bytes a character)");
        assert!(fits("rpad", &[texts.clone(), to(100_000), text("é")], 8192).is_err(), "(1.6 GB)");
        assert!(fits("lpad", &[texts, to(150_000)], 8192).is_err(), "(1.2 GB)");
        // (one value past 1 GB at 4 bytes a character, refused alone, as Postgres refuses it)
        assert!(fits("lpad", &[text("x"), to(300_000_000)], 1).is_err());
        assert!(fits("lpad", &[text("x"), to(200_000_000)], 1).is_ok());
    }

    /// What each argument of a series is read as beside the others (Postgres's choice among its own functions: \df
    /// generate_series), or that DataFusion's own signature says.
    #[test]
    fn a_series_arguments_take_each_others_types() {
        use datafusion::arrow::datatypes::DataType::{self, Date32, Float64, Int32, Int64, Null, Utf8, Utf8View};
        use datafusion::arrow::datatypes::{IntervalUnit, TimeUnit};
        let (number, stamp) = (DataType::Decimal128, |zone: Option<&str>| DataType::Timestamp(TimeUnit::Nanosecond, zone.map(Into::into)));
        let (plain, zoned, span) = (stamp(None), stamp(Some("+00:00")), DataType::Interval(IntervalUnit::MonthDayNano));
        for (given, read) in [
            (vec![Int64, Utf8], Some(vec![Int64, Int64])),
            (vec![Utf8, Int32, Null], Some(vec![Int64, Int64, Int64])),
            (vec![number(2, 1), Int64, number(3, 2)], Some(vec![number(38, 2), number(38, 0), number(38, 2)])),
            (vec![Int64, number(2, 1)], Some(vec![number(38, 0), number(38, 1)])),
            (vec![number(2, 1), Utf8], Some(vec![number(38, 1), number(38, 18)])),
            (vec![plain.clone(), Utf8, Utf8], Some(vec![plain.clone(), plain.clone(), span.clone()])),
            (vec![Utf8View, zoned.clone(), span.clone()], Some(vec![zoned.clone(), zoned.clone(), span.clone()])),
            (vec![Date32, zoned.clone(), Null], Some(vec![zoned.clone(), zoned.clone(), span.clone()])),
            (vec![plain.clone(), zoned.clone(), span.clone()], Some(vec![zoned.clone(), zoned.clone(), span.clone()])),
            (vec![Date32, Utf8, Utf8], Some(vec![Date32, Date32, span.clone()])),
            // (nothing says a type, or none that goes with the others)
            (vec![Int64, Int64], None),
            (vec![Utf8, Utf8], None),
            (vec![Utf8, number(2, 1)], None),
            (vec![Utf8, Utf8, span.clone()], None),
            (vec![Date32, Int64, span.clone()], None),
            (vec![Date32, Date32], None),
            (vec![Float64, Int64], None),
            (vec![Int64], None),
        ] {
            assert_eq!(super::series_types(&given), read, "{given:?}");
        }
    }

    #[tokio::test]
    async fn a_series_is_of_its_arguments_types_and_places() {
        for (sql, wanted) in [
            // (Postgres 16.15's numbers and times, in DuckDB's list)
            ("generate_series(1.1, 4, 1.3)", "[1.1, 2.4, 3.7]"),
            ("generate_series(1, 2.5)", "[1, 2]"),
            ("generate_series(5.0, 1, -1.5)", "[5.0, 3.5, 2.0]"),
            ("generate_series(1.5, 4.49, 1.00)", "[1.50, 2.50, 3.50]"), // (Postgres writes the first as the start is, `1.5`: a column here is of one scale)
            ("generate_series(4.0, 1)", "[]"),
            ("generate_series(1, '3')", "[1, 2, 3]"),
            ("generate_series('2024-01-01 10:00'::timestamp, '2024-01-01 11:30', '1 hour')", "['2024-01-01 10:00:00', '2024-01-01 11:00:00']"),
            // (DuckDB's range ends before its stop)
            ("range(1.1, 3.7, 1.3)", "[1.1, 2.4]"),
            ("range(1.1, 3.71, 1.3)", "[1.1, 2.4, 3.7]"),
            ("generate_series(1.5, NULL)", "NULL"),
            // (dates and times by the calendar, DuckDB's: a month's last too, a step both forward and back in its parts, hours over
            // dates, and past the years a time of nanoseconds holds)
            ("range(DATE '2024-01-15', DATE '2024-05-01', INTERVAL '1 month')", "[2024-01-15, 2024-02-15, 2024-03-15, 2024-04-15]"),
            ("range(DATE '2024-01-31', DATE '2024-05-01', INTERVAL '1 month')", "[2024-01-31, 2024-02-29, 2024-03-29, 2024-04-29]"),
            ("range(DATE '2024-05-31', DATE '2024-01-01', INTERVAL '-1 month')", "[2024-05-31, 2024-04-30, 2024-03-30, 2024-02-29, 2024-01-29]"),
            ("range(DATE '2024-01-01', DATE '2024-01-05', INTERVAL '2 days')", "[2024-01-01, 2024-01-03]"),
            ("generate_series(DATE '2024-01-01', DATE '2024-01-05', INTERVAL '2 days')", "[2024-01-01, 2024-01-03, 2024-01-05]"),
            ("generate_series(DATE '2024-01-01', DATE '2024-03-01', INTERVAL '1 month -1 day')", "[2024-01-01, 2024-01-31, 2024-02-28]"),
            ("range(DATE '2024-01-05', DATE '2024-01-01', INTERVAL '1 day')", "[]"),
            ("range(DATE '2024-01-01', DATE '2024-01-02', INTERVAL '12 hours')", "['2024-01-01 00:00:00', '2024-01-01 12:00:00']"),
            ("range('2300-01-01'::TIMESTAMP(6), '2300-01-03'::TIMESTAMP(6), INTERVAL '1 day')", "['2300-01-01 00:00:00', '2300-01-02 00:00:00']"),
            ("range('1500-01-31'::TIMESTAMP(6), '1500-03-01'::TIMESTAMP(6), INTERVAL '1 month')", "['1500-01-31 00:00:00', '1500-02-28 00:00:00']"),
        ] {
            assert_eq!(row(&format!("SELECT CAST({sql} AS VARCHAR)")).await.unwrap_or_else(|e| panic!("{sql}: {e}")), ok(&[wanted]), "{sql}");
        }
        // (each row's own; and a step no one can say how far goes is refused before it is walked)
        assert_eq!(row("SELECT CAST(array_agg(CAST(generate_series(n, 3, 1.5) AS VARCHAR) ORDER BY n) AS VARCHAR) FROM (VALUES (0.0), (2.5), (3.5)) AS v(n)").await.unwrap(), ok(&["['[0.0, 1.5, 3.0]', '[2.5]', '[]']"]));
        for (sql, said) in [
            ("generate_series(1.5, 4, 0)", "step size cannot equal zero"),
            ("range(DATE '2024-01-01', DATE '2023-02-01', INTERVAL '0 days')", "step size cannot equal zero"),
            ("generate_series(DATE '2024-01-01', DATE '2024-02-01', INTERVAL '1 month -30 days')", "forward or back"),
        ] {
            assert!(row(&format!("SELECT {sql}")).await.is_err_and(|e| e.contains(said)), "{sql}");
        }
    }

    #[tokio::test]
    async fn to_hex_of_text_and_bytes_is_uppercase_hex() {
        // (DuckDB 2.0's: C3A9 for 'é' (its UTF-8 bytes), 0A61 for the bytes, NULL for NULL; a number stays Postgres's ff,
        // where DuckDB 2.0 writes FF)
        let sql = "SELECT to_hex('é'), to_hex(X'0a61'), to_hex(255), to_hex(CAST(NULL AS VARCHAR))";
        assert_eq!(row(sql).await.unwrap(), ok(&["C3A9", "0A61", "ff", "NULL"]));
    }

    #[test]
    fn every_name_is_one_functions() {
        // (each name a session's registry has, under one function that has it among its own names, so a session built
        // again from it, which registers each function under all its names in no set order, has the same functions)
        use std::collections::HashMap;
        fn taken<T>(m: &HashMap<String, Arc<T>>, names: fn(&T) -> (&str, &[String])) -> Vec<String> {
            let ours = |f: &Arc<T>, n: &str| m.get(n).is_some_and(|g| Arc::ptr_eq(f, g));
            let lost = m.iter().filter(|(k, f)| !ours(f, k) || { let (n, a) = names(f); n != k.as_str() && !a.contains(k) });
            let mut all: Vec<String> = lost.map(|(k, f)| format!("{k} ({}'s)", names(f).0)).collect();
            for f in m.values() {
                let (n, a) = names(f);
                all.extend(std::iter::once(n).chain(a.iter().map(String::as_str)).filter(|k| !ours(f, k)).map(|k| format!("{k} ({n}'s, taken)")));
            }
            all
        }
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let s = ctx.state();
        let mut all = taken(s.scalar_functions(), |f| (f.name(), f.aliases()));
        all.extend(taken(s.aggregate_functions(), |f| (f.name(), f.aliases())));
        all.extend(taken(s.window_functions(), |f| (f.name(), f.aliases())));
        all.sort();
        all.dedup();
        assert!(all.is_empty(), "names that are not one function's: {all:?}");
    }
}
