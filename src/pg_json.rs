//! Postgres's JSON operators on JSON text (round 35): `->` (a value as JSON text), `#>` and `#>>` (a path), `@>` and
//! `<@` (containment), `?`, `?|` and `?&` (existence). datafusion-functions-json reads a path as one key and plans none
//! of the others, so they are planned here, ahead of its planner (`engine::session`), when the left side is text. `->>` and
//! every operator on another type keep the planning they have. The answers follow Postgres 16: a document's text is
//! kept as written (`types.rs`), so `->` and `#>` answer the value's text as the document has it. Text that isn't JSON
//! answers NULL where a walk meets it; `@>` and `<@` read the whole document and refuse it (22P02), and `?`, `?|` and `?&`
//! read the top level only as far as their answer needs, refusing text that isn't JSON where they read it.
//! `grouping::text` groups the operators the way Postgres does, where SQL comes in (`path::door`).
use crate::pg_functions::{follows_json, function, marked, text_arg, texts_out, MARK};
use crate::pg_json_make::{self, as_text, depth_check, fail, is_null_at, jsonb_text, parse, refuse, same_in_every_row, text_at, Node};
use crate::friendly::{json_steps, PathStep};
use crate::pg_text::array_literal;
use datafusion::arrow::array::{Array, ArrayAccessor, ArrayRef, AsArray, BooleanArray, Int32Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::common::{Column, DFSchema, Result, ScalarValue, TableReference};
use datafusion::logical_expr::expr::{Alias, GetFieldAccess, ScalarFunction};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr, RawFieldAccessExpr};
use datafusion::logical_expr::{lit, ColumnarValue, Expr, ExprSchemable, ExpressionPlacement, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use jiter::{Jiter, Peek};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

/// The engine's session (`engine::session`) with Postgres's JSON in every session: its operators (`#>`, `#>>`,
/// `@>`, `?|`, …) planned ahead of the engine's planners, functions-json's among them; a text cast's JSON mark taken off
/// after type coercion (`pg_json_make::AsText`); and the functions they call.
pub fn planned(ctx: SessionContext) -> SessionContext {
    let mut state = SessionStateBuilder::new_from_existing(ctx.state());
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, planner());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.add_analyzer_rule(Arc::new(crate::pg_json_make::AsText));
    register(&ctx);
    ctx
}

pub fn planner() -> Arc<dyn ExprPlanner> { Arc::new(Operators) }

#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(&self, mut e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        // (`doc ->> 0::int`, SQLAlchemy's index: functions-json's `->>` takes a bigint one only)
        if matches!(e.op, BinaryOperator::LongArrow) && e.right.get_type(schema).is_ok_and(|t| t.is_integer() && t != DataType::Int64) {
            e.right = e.right.cast_to(&DataType::Int64, schema)?;
        }
        let element = element_of(&e, schema);
        let Some((name, both_text)) = element.map(|name| (name, false)).or_else(|| operator(&e.op)) else { return Ok(PlannerResult::Original(e)) };
        let text = |x: &Expr| x.get_type(schema).is_ok_and(|t| is_text(&t));
        let planned = match e.op {
            _ if element.is_some() => true, // (a jsonb document's element: its left side is jsonb already)
            BinaryOperator::Minus | BinaryOperator::HashMinus => deletes(&e, schema)?,
            _ => text(&e.left) && (!both_text || text(&e.right)), // (an array's @> stays DataFusion's, a JSON union's -> stays functions-json's)
        };
        if !planned {
            return Ok(PlannerResult::Original(e));
        }
        // (its name says the column's table: two tables' `j ->> 'k'` are two keys of a GROUP BY, or two aggregates, which were refused as one
        // name twice. A select list's column is named by its own words, `headings.rs`)
        let alias = format!("{} {} {}", as_title(&e.left), e.op, as_title(&e.right));
        let call = Expr::ScalarFunction(ScalarFunction::new_udf(named(name), vec![e.left, e.right]));
        Ok(PlannerResult::Planned(Expr::Alias(Alias::new(call, None::<&str>, alias))))
    }

    /// A document's `doc['k']` and `doc[0]` (E2, one path spelling): `->`'s step, so a path reads on JSON as it reads on a
    /// STRUCT, a MAP or a LIST, whose steps stay DataFusion's. An index counts as its kind's home counts: JSON's from 0
    /// (Postgres's jsonb subscripts and `->`), a LIST's from 1. A slice is refused, as jsonb's subscripts refuse one.
    fn plan_field_access(&self, e: RawFieldAccessExpr, schema: &DFSchema) -> Result<PlannerResult<RawFieldAccessExpr>> {
        let Ok((_, field)) = e.expr.to_field(schema) else { return Ok(PlannerResult::Original(e)) };
        let Some(mark) = json_mark(&field) else { return Ok(PlannerResult::Original(e)) };
        let key = match e.field_access {
            GetFieldAccess::NamedStructField { name } => lit(name),
            GetFieldAccess::ListIndex { key } => *key,
            GetFieldAccess::ListRange { .. } => return Err(refuse("42804", "jsonb subscript does not support slices")),
        };
        // (jsonb's subscript reads a text as an index or a key, `pondra_jsonb_subscript`; json's stays `->`)
        if mark == "jsonb" {
            return Ok(PlannerResult::Planned(Expr::ScalarFunction(ScalarFunction::new_udf(named("pondra_jsonb_subscript"), vec![e.expr, key]))));
        }
        Ok(PlannerResult::Planned(step(e.expr, key)))
    }

    /// A document's `doc.k.j` (E2), where `doc` is a JSON column: each name a step, as `doc['k']['j']` is.
    fn plan_compound_identifier(&self, field: &Field, qualifier: Option<&TableReference>, names: &[String]) -> Result<PlannerResult<Vec<Expr>>> {
        if json_mark(field).is_none() {
            return Ok(PlannerResult::Original(vec![]));
        }
        let doc = Expr::Column(Column::from((qualifier, field)));
        Ok(PlannerResult::Planned(names.iter().fold(doc, |doc, name| step(doc, lit(name.as_str())))))
    }
}

/// One step into a document, `->`'s: a key of an object, or an index of an array. Its answer is JSON as its document is.
fn step(doc: Expr, key: Expr) -> Expr { Expr::ScalarFunction(ScalarFunction::new_udf(named("json_object_field"), vec![doc, key])) }

/// The function an operator calls, and whether both sides must be text. `->` takes a text key or an integer index,
/// so only its left side must be text. `-` and `#-` are planned by `deletes`, which asks for the same two.
fn operator(op: &BinaryOperator) -> Option<(&'static str, bool)> {
    Some(match op {
        BinaryOperator::Arrow => ("json_object_field", false),
        BinaryOperator::LongArrow => ("json_as_text", false), // (functions-json's own)
        BinaryOperator::HashArrow => ("pondra_json_path", false),
        BinaryOperator::HashLongArrow => ("pondra_json_path_text", false),
        BinaryOperator::AtArrow => ("jsonb_contains", true),
        BinaryOperator::ArrowAt => ("jsonb_contained", true),
        BinaryOperator::Question => ("jsonb_exists", false),
        BinaryOperator::QuestionPipe => ("jsonb_exists_any", false),
        BinaryOperator::QuestionAnd => ("jsonb_exists_all", false),
        BinaryOperator::Minus => ("jsonb_delete", false),
        BinaryOperator::HashMinus => ("jsonb_delete_path", false),
        _ => return None,
    })
}

/// The element function `->` and `->>` call when a jsonb document takes an integer index: Postgres reads a jsonb scalar there
/// as an array of one item, which 0 and -1 reach. An index written as another number reaches none, so it stays the operator's
/// own, as json's and a text's do.
fn element_of(e: &RawBinaryExpr, schema: &DFSchema) -> Option<&'static str> {
    if !matches!(e.op, BinaryOperator::Arrow | BinaryOperator::LongArrow) || !e.right.get_type(schema).is_ok_and(|t| is_integer(&t)) {
        return None;
    }
    if matches!(&e.right, Expr::Literal(v, _) if !matches!(v.cast_to(&DataType::Int64), Ok(ScalarValue::Int64(Some(0 | -1))))) {
        return None;
    }
    if !e.left.to_field(schema).is_ok_and(|(_, f)| json_mark(&f) == Some("jsonb")) {
        return None;
    }
    Some(if matches!(e.op, BinaryOperator::Arrow) { "jsonb_array_element" } else { "jsonb_array_element_text" })
}

/// Text in any of DataFusion's string types: what the JSON functions read as a document's text, from a column or a literal.
pub(crate) fn is_text(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) }

/// `s` is JSON as a `json` column takes it (`pg_json_make::refused`), and nothing is built.
pub fn is_json(s: &str) -> bool { crate::pg_json_make::refused(s).is_none() }

/// Postgres's words for a value that isn't JSON, which it quotes as far as 60 characters (jsonb's
/// refusals say `type json` too).
pub(crate) fn json_refusal(s: &str) -> String {
    let head: String = s.chars().take(60).collect();
    format!("invalid input syntax for type json: \"{head}\"")
}

/// Nothing where `s` is JSON as a `json` column takes it, else Postgres's refusal: 54001 past `MAX_DEPTH` levels, 22P02
/// for text that isn't JSON.
pub(crate) fn checked(s: &str) -> anyhow::Result<()> {
    match crate::pg_json_make::refused(s) {
        None => Ok(()),
        Some("54001") => Err(crate::codes::coded("54001", "stack depth limit exceeded")),
        Some(code) => Err(crate::codes::coded(code, json_refusal(s))),
    }
}

/// `s` as JSON text the lake keeps: itself when it is JSON, else Postgres's refusal (`checked`).
pub fn json_of(s: &str) -> anyhow::Result<String> { checked(s).map(|()| s.to_string()) }

fn is_list(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_)) }

/// The JSON type a field is marked with (`json` or `jsonb`), if it is.
fn json_mark(f: &Field) -> Option<&str> { f.metadata().get(MARK).map(String::as_str).filter(|m| matches!(*m, "json" | "jsonb")) }

/// Whether `-` or `#-` deletes from a document here (`jsonb_delete`, `jsonb_delete_path`), else DataFusion keeps the
/// operator it has. A document takes `-` a key, an integer or a list of keys, and `#-` a path (text or a list): what
/// Postgres's jsonb operators take. A bare literal's `-` stays DataFusion's, since Postgres has no `unknown - unknown`.
/// json has neither operator, and a right side jsonb has none for is refused by name (42883), as Postgres refuses it.
fn deletes(e: &RawBinaryExpr, schema: &DFSchema) -> Result<bool> {
    let (left, right) = (e.left.to_field(schema)?.1, e.right.to_field(schema)?.1);
    let minus = matches!(e.op, BinaryOperator::Minus);
    if !is_text(left.data_type()) || (minus && matches!(e.left, Expr::Literal(..))) {
        return Ok(false);
    }
    // (a NULL on the right is a NULL text or path, as Postgres reads an unknown there)
    let keys = is_text(right.data_type()) || matches!(right.data_type(), DataType::Null) || is_list(right.data_type());
    let fits = keys || (minus && is_integer(right.data_type()));
    let refused = json_mark(&left) == Some("json") || json_mark(&right).is_some() || (!fits && (!minus || json_mark(&left).is_some()));
    if refused {
        let message = format!("operator does not exist: {} {} {}", type_name(&e.left, &left), e.op, type_name(&e.right, &right));
        return Err(refuse("42883", message));
    }
    Ok(fits)
}

/// The name Postgres gives an operand's type in its message about an operator (`jsonb - integer`).
fn type_name(e: &Expr, f: &Field) -> &'static str {
    if let Some(mark) = json_mark(f) {
        return if mark == "json" { "json" } else { "jsonb" };
    }
    // (a text literal is Postgres's `unknown`, not `text`)
    if is_text(f.data_type()) && matches!(e, Expr::Literal(..)) {
        return "unknown";
    }
    type_word(f.data_type())
}

/// The name Postgres gives a type in its messages (`integer`, `text[]`, `bytea`), as a refusal of a function names it.
pub(crate) fn type_word(t: &DataType) -> &'static str {
    match t {
        DataType::Null => "unknown",
        t if is_text(t) => "text",
        t if is_list(t) => "text[]",
        t if is_integer(t) => "integer",
        DataType::Float16 | DataType::Float32 => "real",
        DataType::Float64 => "double precision",
        DataType::Decimal128(..) | DataType::Decimal256(..) => "numeric",
        t if crate::engine::bytes(t) => "bytea",
        _ => "unknown",
    }
}

/// An operand as an operator's name has it: a column by its table and name, a string in quotes.
fn as_title(e: &Expr) -> String {
    match e {
        Expr::Column(c) => c.flat_name(),
        Expr::Alias(a) => a.name.clone(),
        Expr::Cast(c) => as_title(&c.expr),
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => format!("'{s}'"),
        Expr::Literal(v, _) => v.to_string(),
        _ => e.to_string(),
    }
}

/// The functions the operators call, by Postgres's names where Postgres has them (`jsonb_contains`, `json_object_field`
/// and its aliases); the path ones keep `pondra_` names, as `pondra_json` does. `register` adds them to every session.
static FUNCTIONS: LazyLock<Vec<Arc<ScalarUDF>>> = LazyLock::new(|| {
    let two = || Signature::any(2, Volatility::Immutable);
    let one = || Signature::any(1, Volatility::Immutable);
    // (a path's keys are any number of text arguments: `json_extract_path(doc, 'a', 'b')`; zero keys are refused in `extract`)
    let any = || Signature::variadic_any(Volatility::Immutable);
    vec![
        Arc::new(follows_json("json_object_field", two(), |_| DataType::Utf8, |a, n| field(a, n, Via::Arrow).map_err(fail)).with_aliases(["jsonb_object_field", "json_array_element"])),
        Arc::new(follows_json("jsonb_array_element", two(), |_| DataType::Utf8, |a, n| field(a, n, Via::Element).map_err(fail))),
        Arc::new(ScalarUDF::new_from_impl(ElementText { found: datafusion_functions_json::udfs::json_as_text_udf(), signature: two() })),
        Arc::new(follows_json("pondra_jsonb_subscript", two(), |_| DataType::Utf8, |a, n| field(a, n, Via::Subscript).map_err(fail))),
        Arc::new(follows_json("pondra_json_path", two(), |_| DataType::Utf8, |a, n| path(a, n, false).map_err(fail))),
        Arc::new(function("pondra_json_path_text", two(), |_| DataType::Utf8, |a, n| path(a, n, true).map_err(fail))),
        Arc::new(marked("pondra_json_at", two(), |_| DataType::Utf8, Some("json"), |a, n| json_at(a, n, |raw| answer(raw, false, false)).map_err(fail))),
        Arc::new(function("pondra_json_at_text", two(), |_| DataType::Utf8, |a, n| json_at(a, n, |raw| answer(raw, true, false)).map_err(fail))),
        Arc::new(function("pondra_json_value", two(), |_| DataType::Utf8, |a, n| json_at(a, n, scalar_text).map_err(fail))),
        Arc::new(function("jsonb_contains", two(), |_| DataType::Boolean, |a, n| contains_all(a, n).map_err(fail))),
        Arc::new(function("jsonb_contained", two(), |_| DataType::Boolean, |a, n| contained(a, n).map_err(fail))),
        Arc::new(function("jsonb_exists", two(), |_| DataType::Boolean, |a, n| exists(a, n).map_err(fail))),
        Arc::new(function("jsonb_exists_any", two(), |_| DataType::Boolean, |a, n| any_all(a, n, false).map_err(fail))),
        Arc::new(function("jsonb_exists_all", two(), |_| DataType::Boolean, |a, n| any_all(a, n, true).map_err(fail))),
        Arc::new(function("json_typeof", one(), |_| DataType::Utf8, |a, n| type_of(a, n).map_err(fail))),
        Arc::new(function("jsonb_typeof", one(), |_| DataType::Utf8, |a, n| type_of(a, n).map_err(fail))),
        Arc::new(function("json_array_length", one(), |_| DataType::Int32, |a, n| array_length(a, n).map_err(fail))),
        Arc::new(function("jsonb_array_length", one(), |_| DataType::Int32, |a, n| array_length(a, n).map_err(fail))),
        Arc::new(marked("json_extract_path", any(), |_| DataType::Utf8, Some("json"), |a, n| extract("json_extract_path", a, n, false, false).map_err(fail))),
        Arc::new(marked("jsonb_extract_path", any(), |_| DataType::Utf8, Some("jsonb"), |a, n| extract("jsonb_extract_path", a, n, false, true).map_err(fail))),
        Arc::new(function("json_extract_path_text", any(), |_| DataType::Utf8, |a, n| extract("json_extract_path_text", a, n, true, false).map_err(fail))),
        Arc::new(function("jsonb_extract_path_text", any(), |_| DataType::Utf8, |a, n| extract("jsonb_extract_path_text", a, n, true, true).map_err(fail))),
    ]
});

/// The function called `name` (one of the ones above, or an alias of one).
fn named(name: &str) -> Arc<ScalarUDF> {
    if name == "json_as_text" {
        return datafusion_functions_json::udfs::json_as_text_udf();
    }
    FUNCTIONS.iter().chain(crate::pg_json_edit::FUNCTIONS.iter()).find(|f| f.name() == name).cloned().expect("pg_json.rs calls only the functions it makes")
}

/// Adds the functions to a session, so `json_object_field(…)`, `jsonb_contains(…)` and the rest can be called by name.
pub fn register(ctx: &SessionContext) {
    for f in FUNCTIONS.iter() {
        ctx.register_udf(f.as_ref().clone());
    }
    crate::pg_json_make::register(ctx);
    crate::pg_json_edit::register(ctx);
    crate::pg_json_sets::register(ctx);
    crate::duck_json::register(ctx); // (DuckDB's JSON names, read and written as these read and write a document)
}

/// A path or a list of keys, one per row: a text-array literal (`'{b,0}'`) or a list (`ARRAY['b', '0']`). None where
/// the argument is NULL, and a NULL element is None inside the list.
pub(crate) fn lists(a: &ArrayRef) -> anyhow::Result<Vec<Option<Vec<Option<String>>>>> {
    if !matches!(a.data_type(), DataType::List(_) | DataType::LargeList(_)) {
        return text_arg(a)?.into_iter().map(|t| t.map(|s| array_literal(&s)).transpose()).collect();
    }
    let items = cast(a, &DataType::new_list(DataType::Utf8, true))?;
    let items = items.as_list::<i32>();
    let rows = (0..items.len()).map(|i| {
        (!items.is_null(i)).then(|| items.value(i).as_string::<i32>().iter().map(|s| s.map(str::to_string)).collect::<Vec<_>>())
    });
    Ok(rows.collect())
}

/// A path or a list of keys, for each row, read as `lists` reads a batch. A literal (a text that is the same in every row,
/// as `'{name}'` is, or a list that is) is read once: `lists` over the batch copied and read it a row at a time, a sixth of
/// jsonb_set's time.
pub(crate) struct Lists {
    once: Option<Option<Vec<Option<String>>>>,
    rows: Vec<Option<Vec<Option<String>>>>,
}

impl Lists {
    /// The lists of the `n` rows of `a`, read once when `a` is the same in every row (`same_in_every_row`).
    pub(crate) fn of(a: &ArrayRef, n: usize) -> Result<Lists> {
        if same_in_every_row(a, n) {
            let once = lists(&a.slice(0, 1)).map_err(fail)?;
            return Ok(Lists { once: once.into_iter().next(), rows: Vec::new() });
        }
        Ok(Lists { once: None, rows: lists(a).map_err(fail)? })
    }

    /// The path or the keys of row `i`: None where the argument is NULL.
    pub(crate) fn at(&self, i: usize) -> &Option<Vec<Option<String>>> {
        match &self.once {
            Some(once) => once,
            None => &self.rows[i],
        }
    }
}

pub(crate) const JSON_SPACE: &[char] = &[' ', '\t', '\n', '\r'];

/// One step of a path, as an operator takes it. `->` takes a text key (`Key`, an object's member only) or an integer
/// (`Index`, an array's element, negative from the end); `#>` takes each element as text (`Path`): a key of an object,
/// or an index of an array when it spells one.
#[derive(Clone, Copy)]
enum Step<'a> {
    Key(&'a str),
    Index(i64),
    Path(&'a str),
    /// A pointer's digit part: an object's member, or an array's element when the digits spell an index (`pointer_index`).
    Digits(&'a str),
    /// `Path` of a whole number: an array's element, or the member of an object the number is written as.
    Number(i64),
    /// jsonb's `jsonb_array_element`: an array's element, or a scalar as a one-element array (index 0 or -1 reaches it).
    Item(i64),
    /// `Item` of a scalar alone: an array has nothing there.
    Scalar(i64),
}

/// `#>` (`text` false) and `#>>` (true): what the path reaches in each document, NULL where it reaches nothing.
fn path(a: &[ArrayRef], n: usize, text: bool) -> anyhow::Result<ArrayRef> {
    let (docs, paths) = (as_text(&a[0])?, Lists::of(&a[1], n)?);
    reached(&docs, &paths, n, text, false)
}

/// What each row's path reaches in its document: `paths.at(i)` holds the path's steps (None where it is NULL, and a NULL
/// step makes the answer NULL). `text` and `jsonb` answer as `answer` says.
fn reached(docs: &ArrayRef, paths: &Lists, n: usize, text: bool, jsonb: bool) -> anyhow::Result<ArrayRef> {
    let out = (0..n).map(|i| -> anyhow::Result<Option<String>> {
        if is_null_at(docs, i) {
            return Ok(None);
        }
        let Some(elements) = paths.at(i) else { return Ok(None) };
        let Some(steps) = elements.iter().map(|e| e.as_deref().map(Step::Path)).collect::<Option<Vec<_>>>() else { return Ok(None) };
        match find(text_at(docs, i), &steps) {
            Some(raw) => answer(raw, text, jsonb),
            None => Ok(None),
        }
    });
    Ok(texts_out(out.collect::<anyhow::Result<Vec<_>>>()?))
}

/// A value a path reached, as the function answers it. As written, unless `text` (`#>>`'s text: `text_of`); `jsonb`
/// answers as jsonb prints it.
pub(crate) fn answer(raw: &str, text: bool, jsonb: bool) -> anyhow::Result<Option<String>> {
    if text {
        return text_of(raw, jsonb);
    }
    Ok(Some(if jsonb { jsonb_text(raw)? } else { raw.to_string() }))
}

/// `#>>`'s text for a value: a JSON string's content (unescaped), NULL for a JSON null, and anything else as written,
/// or as jsonb prints it (`jsonb`). Shared with the functions that expand a document (`pg_json_sets`).
pub(crate) fn text_of(raw: &str, jsonb: bool) -> anyhow::Result<Option<String>> {
    if raw == "null" || raw.starts_with('"') {
        return Ok(unquoted(raw));
    }
    Ok(Some(if jsonb { jsonb_text(raw)? } else { raw.to_string() }))
}

/// The JSON type of a document's one value, as Postgres names it (`object`, `array`, `string`, `number`, `boolean`,
/// `null`). Text that isn't one JSON value is refused as a `json` column refuses it (`checked`), at any depth it takes.
pub(crate) fn kind(doc: &str) -> anyhow::Result<&'static str> {
    checked(doc)?;
    let peek = Jiter::new(doc.as_bytes()).peek().map_err(|_| crate::codes::coded("22P02", json_refusal(doc)))?;
    Ok(match peek {
        Peek::Null => "null",
        Peek::True | Peek::False => "boolean",
        Peek::String => "string",
        Peek::Array => "array",
        Peek::Object => "object",
        _ => "number",
    })
}

/// `json_typeof` and `jsonb_typeof`: the type of each document's value. NULL where the document is.
fn type_of(a: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let docs = cast(&a[0], &DataType::Utf8)?;
    let docs = docs.as_string::<i32>();
    let kinds = (0..n).map(|i| docs.is_valid(i).then(|| kind(docs.value(i))).transpose()).collect::<anyhow::Result<Vec<_>>>()?;
    Ok(Arc::new(StringArray::from(kinds)))
}

/// `json_array_length` and `jsonb_array_length`: how many elements each document's array has. A document that isn't an
/// array is 22023, as Postgres words it; NULL where the document is.
pub(crate) fn array_length(a: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let docs = cast(&a[0], &DataType::Utf8)?;
    let docs = docs.as_string::<i32>();
    let lengths = (0..n).map(|i| docs.is_valid(i).then(|| length_of(docs.value(i))).transpose()).collect::<anyhow::Result<Vec<_>>>()?;
    Ok(Arc::new(Int32Array::from(lengths)))
}

fn length_of(doc: &str) -> anyhow::Result<i32> {
    match kind(doc)? {
        "array" => array_len(doc).map(|n| n as i32).ok_or_else(|| crate::codes::coded("22P02", json_refusal(doc))),
        "object" => Err(crate::codes::coded("22023", "cannot get array length of a non-array")),
        _ => Err(crate::codes::coded("22023", "cannot get array length of a scalar")),
    }
}

/// `json_extract_path` and kin: `#>` (`#>>` when `text`) with each argument after the document as one step of the path.
/// `jsonb` answers as jsonb prints. Zero keys are refused as Postgres refuses them (42883).
fn extract(name: &str, a: &[ArrayRef], n: usize, text: bool, jsonb: bool) -> anyhow::Result<ArrayRef> {
    if a.len() < 2 {
        return Err(crate::codes::coded("42883", format!("function {name}(unknown) does not exist")));
    }
    let docs = as_text(&a[0])?;
    reached(&docs, &keys_path(&a[1..], n)?, n, text, jsonb)
}

/// The keys of `json_extract_path` and kin, as the path of each row. Read once when every key is the same text in every
/// row; else a path per row, where a NULL key is a NULL step.
fn keys_path(keys: &[ArrayRef], n: usize) -> anyhow::Result<Lists> {
    if keys.iter().all(|key| is_text(key.data_type()) && same_in_every_row(key, n)) {
        let path = keys.iter().map(|key| Some(text_at(key, 0).to_string())).collect();
        return Ok(Lists { once: Some(Some(path)), rows: Vec::new() });
    }
    let keys = keys.iter().map(as_text).collect::<datafusion::common::Result<Vec<_>>>()?;
    let rows = (0..n).map(|i| Some(keys.iter().map(|key| (!is_null_at(key, i)).then(|| text_at(key, i).to_string())).collect())).collect();
    Ok(Lists { once: None, rows })
}

/// Which step `field` makes of its key. `->` (`Arrow`) takes an object's text key or an array's integer index;
/// `jsonb_array_element` (`Element`) takes an integer index only, and reaches a scalar as a one-element array;
/// a jsonb subscript (`Subscript`) takes a text or an integer for either: an index of an array, a member of an object.
#[derive(Clone, Copy)]
enum Via {
    Arrow,
    Element,
    Subscript,
}

/// `->`, `jsonb_array_element`, a jsonb subscript and their kin: the value a step reaches in each document, as JSON text.
/// Each row reads its own document; NULL where a key is NULL or the document has nothing there.
fn field(a: &[ArrayRef], n: usize, via: Via) -> anyhow::Result<ArrayRef> {
    // A table's text is a string view, and a batch of one is read where it lies: a copy of every document per batch
    // cost `->` half its speed on a million rows.
    if a[0].data_type() == &DataType::Utf8View {
        return field_of(a[0].as_string_view(), &a[1], n, via);
    }
    let docs = cast(&a[0], &DataType::Utf8)?;
    field_of(docs.as_string::<i32>(), &a[1], n, via)
}

/// `field` over a column of documents, whichever string array holds them.
fn field_of<'a, D>(docs: D, key: &ArrayRef, n: usize, via: Via) -> anyhow::Result<ArrayRef>
where
    D: ArrayAccessor<Item = &'a str> + Array + Copy,
{
    // (`jsonb_array_element` takes its index as an integer, a text one as Postgres's unknown literal reads as one)
    if matches!(via, Via::Element) || is_integer(key.data_type()) {
        let keys = cast(key, &DataType::Int64)?;
        let keys = keys.as_primitive::<Int64Type>();
        let step = |at| match via {
            Via::Arrow => Step::Index(at),
            Via::Element => Step::Item(at),
            Via::Subscript => Step::Number(at),
        };
        return Ok(each_row(docs, n, |i| keys.is_valid(i).then(|| step(keys.value(i)))));
    }
    let keys = cast(key, &DataType::Utf8)?;
    let keys = keys.as_string::<i32>();
    let step = |key| if matches!(via, Via::Subscript) { Step::Path(key) } else { Step::Key(key) };
    Ok(each_row(docs, n, |i| keys.is_valid(i).then(|| step(keys.value(i)))))
}

/// One step per row over a column of documents, as text. `step(i)` is row `i`'s step, None where its key is NULL.
fn each_row<'a, 's, D>(docs: D, n: usize, step: impl Fn(usize) -> Option<Step<'s>>) -> ArrayRef
where
    D: ArrayAccessor<Item = &'a str> + Array + Copy,
{
    let out = (0..n).map(|i| if docs.is_null(i) { None } else { step(i).and_then(|s| find(docs.value(i), &[s])) });
    Arc::new(StringArray::from_iter(out))
}

/// `jsonb_array_element_text`, jsonb's `->>` of an index: `found`, functions-json's `->>`, with its speed and its place in a
/// plan, and where that finds nothing at 0 or -1, a scalar document's own text.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementText {
    found: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for ElementText {
    fn name(&self) -> &str { "jsonb_array_element_text" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement { self.found.placement(args) }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // (an untyped NULL, which functions-json refuses, and no rows, which it can't take beside a constant document)
        if args.args[0].data_type().is_null() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
        }
        if args.number_rows == 0 && args.args.iter().any(|a| matches!(a, ColumnarValue::Array(_))) {
            return Ok(ColumnarValue::Array(datafusion::arrow::array::new_empty_array(&DataType::Utf8)));
        }
        args.args[1] = args.args[1].cast_to(&DataType::Int64, None)?;
        let (doc, index, n) = (args.args[0].clone(), args.args[1].clone(), args.number_rows);
        let found = self.found.invoke_with_args(args)?.cast_to(&DataType::Utf8, None)?;
        let none_missing = match &found {
            ColumnarValue::Array(a) => a.null_count() == 0,
            ColumnarValue::Scalar(v) => !v.is_null(),
        };
        if none_missing {
            return Ok(found);
        }
        let one = matches!(found, ColumnarValue::Scalar(_));
        let n = if one { 1 } else { n }; // (constants are read once, for no rows too)
        let (doc, index, found) = (as_text(&doc.into_array(n)?)?, index.into_array(n)?, found.into_array(n)?);
        let (index, found) = (index.as_primitive::<Int64Type>(), found.as_string::<i32>());
        let scalar = |i: usize| (!is_null_at(&doc, i) && index.is_valid(i)).then(|| child(text_at(&doc, i), Step::Scalar(index.value(i)))).flatten();
        let out: ArrayRef = Arc::new(StringArray::from_iter((0..n).map(|i| match found.is_valid(i) {
            true => Some(Cow::Borrowed(found.value(i))),
            false => scalar(i).and_then(unquoted).map(Cow::Owned),
        })));
        Ok(if one { ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?) } else { ColumnarValue::Array(out) })
    }
}

/// `json_contains(doc, key…)`, functions-json's, worked out where it is written. It says false of a NULL document, so it is none of the
/// fields DataFusion may move beside the scan, below an outer join (`placement`): a row with no match had NULL for it then, and
/// `WHERE NOT json_contains(b.doc, 'k')` left that row out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Contains(Arc<ScalarUDF>);

/// The engine's own `json_contains` (`engine::own`), over functions-json's.
pub(crate) fn json_contains() -> ScalarUDF { ScalarUDF::new_from_impl(Contains(datafusion_functions_json::udfs::json_contains_udf())) }

impl ScalarUDFImpl for Contains {
    fn name(&self) -> &str { self.0.name() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { self.0.return_type(args) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { self.0.invoke_with_args(args) }
}

pub(crate) fn is_integer(d: &DataType) -> bool {
    matches!(d, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64)
}

/// `json_value`'s answer for what a path reached: a scalar's text, NULL for an object or an array.
fn scalar_text(raw: &str) -> anyhow::Result<Option<String>> {
    match raw.starts_with(['{', '[']) {
        true => Ok(None),
        false => text_of(raw, false),
    }
}

/// `pondra_json_at(doc, path)`, `pondra_json_at_text` and `pondra_json_value`: what a JSON path reaches in each document, as
/// `json_extract`, `json_extract_string` and `json_value` answer it (DuckDB's grammar, `friendly::json_steps`; `answered`
/// writes the value). The path is a text, or an integer (an index).
fn json_at(a: &[ArrayRef], n: usize, answered: impl Fn(&str) -> anyhow::Result<Option<String>>) -> anyhow::Result<ArrayRef> {
    let docs = as_text(&a[0])?;
    let (paths, rows) = path_rows(&a[1], n)?;
    let paths: Vec<Vec<Step>> = paths.iter().map(|p| p.iter().map(walk_step).collect()).collect();
    let out = (0..n).map(|i| -> anyhow::Result<Option<String>> {
        if is_null_at(&docs, i) {
            return Ok(None);
        }
        let Some(at) = rows[i] else { return Ok(None) };
        match find(text_at(&docs, i), &paths[at]) {
            Some(raw) => answered(raw),
            None => Ok(None),
        }
    });
    Ok(texts_out(out.collect::<anyhow::Result<Vec<_>>>()?))
}

/// Each row's path, for `json_at` and `duck_json`: `paths[rows[i]]` is its steps, None where the path is NULL. A text path is
/// parsed once for each distinct text; an integer path is an index.
pub(crate) fn path_rows(a: &ArrayRef, n: usize) -> anyhow::Result<(Vec<Vec<PathStep>>, Vec<Option<usize>>)> {
    let mut paths = Vec::new();
    if matches!(a.data_type(), DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) {
        return Err(crate::codes::coded("0A000", "a JSON path is one text: give a list of paths as a list of texts, json_extract(j, ['$.a', '$.b'])"));
    }
    if is_integer(a.data_type()) {
        let ints = cast(a, &DataType::Int64)?;
        let ints = ints.as_primitive::<Int64Type>();
        let rows: Vec<Option<usize>> = (0..n)
            .map(|i| {
                ints.is_valid(i).then(|| {
                    paths.push(vec![PathStep::Index(ints.value(i))]);
                    paths.len() - 1
                })
            })
            .collect();
        return Ok((paths, rows));
    }
    let texts = as_text(a)?;
    let mut seen: HashMap<&str, usize> = HashMap::new();
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        if is_null_at(&texts, i) {
            rows.push(None);
            continue;
        }
        let path = text_at(&texts, i);
        let at = match seen.get(path) {
            Some(&at) => at,
            None => {
                paths.push(json_steps(path, true)?);
                seen.insert(path, paths.len() - 1);
                paths.len() - 1
            }
        };
        rows.push(Some(at));
    }
    Ok((paths, rows))
}

/// A path step as the walker reads it.
fn walk_step(s: &PathStep) -> Step<'_> {
    match s {
        PathStep::Key(k) => Step::Key(k.as_str()),
        PathStep::Index(n) => Step::Index(*n),
        PathStep::Digits(d) => Step::Digits(d.as_str()),
        PathStep::End => Step::Index(i64::MAX), // (no array has an element there)
    }
}

/// The index a JSON pointer's digit part spells: `0`, or digits with no leading zero (`01` and `+1` spell none).
pub(crate) fn pointer_index(text: &str) -> Option<i64> {
    let spelled = text == "0" || (text.starts_with(|c: char| ('1'..='9').contains(&c)) && text.bytes().all(|b| b.is_ascii_digit()));
    if spelled {
        text.parse::<i64>().ok()
    } else {
        None
    }
}

/// The value a path reaches in `doc`, as written. An empty path is the document itself, which must be JSON; any other
/// path is read a step at a time, and text that isn't JSON where a step looks answers None without being validated.
fn find<'a>(doc: &'a str, steps: &[Step]) -> Option<&'a str> {
    if steps.is_empty() {
        return is_json(doc).then(|| doc.trim_matches(JSON_SPACE));
    }
    walk(doc, steps)
}

/// The value at `steps` in `doc`. Each step's value is a slice of the document before it, so the answer is the
/// document's own text.
fn walk<'a>(doc: &'a str, steps: &[Step]) -> Option<&'a str> {
    match steps.split_first() {
        None => Some(doc.trim_matches(JSON_SPACE)),
        Some((step, rest)) => walk(child(doc, *step)?, rest),
    }
}

/// The value one step reaches in `doc`, as written, or None.
fn child<'a>(doc: &'a str, step: Step) -> Option<&'a str> {
    match step {
        Step::Key(key) => member(doc, key),
        Step::Index(at) => element(doc, at),
        Step::Path(text) => match doc.trim_start_matches(JSON_SPACE).as_bytes().first()? {
            b'{' => member(doc, text),
            b'[' => element(doc, index_of(text)?),
            _ => None,
        },
        Step::Digits(text) => match doc.trim_start_matches(JSON_SPACE).as_bytes().first()? {
            b'{' => member(doc, text),
            b'[' => element(doc, pointer_index(text)?),
            _ => None,
        },
        Step::Number(at) => element(doc, at).or_else(|| member(doc, &at.to_string())),
        Step::Item(at) => element(doc, at).or_else(|| child(doc, Step::Scalar(at))),
        // (`'5'::jsonb -> 0` and `-> -1` are 5, and no other index reaches it)
        Step::Scalar(at) => {
            let doc = doc.trim_matches(JSON_SPACE);
            ((at == 0 || at == -1) && !doc.is_empty() && !doc.starts_with(['[', '{'])).then_some(doc)
        }
    }
}

/// The value of the object `doc`'s last member named `key`, as written: Postgres takes a duplicate key's last, so the
/// whole object is read. Values it skips are not built into anything.
fn member<'a>(doc: &'a str, key: &str) -> Option<&'a str> {
    let mut jiter = Jiter::new(doc.as_bytes());
    if jiter.peek().ok()? != Peek::Object {
        return None;
    }
    let mut found = None;
    // (each key is compared as it is read, so the borrow of jiter's text ends before the next read)
    let mut next = jiter.known_object().ok()?.map(|name| name == key);
    while let Some(is_key) = next {
        let peek = jiter.peek().ok()?;
        let start = jiter.current_index();
        skip(&mut jiter, peek).ok()?;
        if is_key {
            found = Some((start, jiter.current_index()));
        }
        next = jiter.next_key().ok()?.map(|name| name == key);
    }
    let (start, end) = found?;
    doc.get(start..end).map(|value| value.trim_matches(JSON_SPACE))
}

/// The element `at` of the array `doc`, as written; a negative index counts from the end, and an index past the array
/// is None.
fn element<'a>(doc: &'a str, at: i64) -> Option<&'a str> {
    let mut jiter = Jiter::new(doc.as_bytes());
    if jiter.peek().ok()? != Peek::Array {
        return None;
    }
    let at = if at < 0 { array_len(doc)? as i64 + at } else { at };
    if at < 0 {
        return None;
    }
    let mut peek = jiter.known_array().ok()??;
    for _ in 0..at {
        skip(&mut jiter, peek).ok()?;
        peek = jiter.array_step().ok()??;
    }
    let start = jiter.current_index();
    skip(&mut jiter, peek).ok()?;
    doc.get(start..jiter.current_index()).map(|value| value.trim_matches(JSON_SPACE))
}

/// A reader of `doc` standing at its container, for the functions that take an array's or an object's items in order.
/// `known_array` and `known_object` read the bracket where the reader stands, so JSON's spaces in front of it (` [1,2]`)
/// are passed over first, by `peek`; the reader's offsets stay offsets into `doc`. None unless the document is what
/// `want` says (`Peek::Array` or `Peek::Object`).
pub(crate) fn opened(doc: &str, want: Peek) -> Option<Jiter<'_>> {
    let mut jiter = Jiter::new(doc.as_bytes());
    (jiter.peek().ok()? == want).then_some(jiter)
}

/// Passes over the value `peek` starts, as jiter's `known_skip` does, as deep as the document goes: jiter's own skip
/// stops at 200 levels, and a column takes documents to `MAX_DEPTH`. Each open container's kind is a bit (an object's
/// is 1), so nothing is allocated for a value nested less than 64 levels deep.
pub(crate) fn skip(jiter: &mut Jiter, peek: Peek) -> jiter::JiterResult<()> {
    let (mut bits, mut deeper, mut depth) = (0u64, Vec::<bool>::new(), 0usize);
    let mut next = Some(peek);
    loop {
        if let Some(p) = next.take() {
            let opened = match p {
                Peek::Array => jiter.known_array()?.map(|p| (false, p)),
                Peek::Object => match jiter.known_object()? {
                    Some(_) => Some((true, jiter.peek()?)),
                    None => None,
                },
                p => {
                    jiter.known_skip(p)?;
                    None
                }
            };
            if let Some((object, p)) = opened {
                if depth < 64 {
                    bits = (bits & !(1 << depth)) | (u64::from(object) << depth);
                } else {
                    deeper.push(object);
                }
                depth += 1;
                next = Some(p);
                continue;
            }
        }
        // (the value is read: the next one in its container, each container that ends closed)
        while next.is_none() {
            if depth == 0 {
                return Ok(());
            }
            let object = if depth <= 64 { (bits >> (depth - 1)) & 1 == 1 } else { deeper[depth - 65] };
            next = if object {
                match jiter.next_key()? {
                    Some(_) => Some(jiter.peek()?),
                    None => None,
                }
            } else {
                jiter.array_step()?
            };
            if next.is_none() {
                depth -= 1;
                if depth >= 64 {
                    deeper.pop();
                }
            }
        }
    }
}

/// The number of elements of the array `doc`, read through once more (a negative index counts from the end, as
/// functions-json does). `Jiter` can't be copied, so the count reads its own reader.
fn array_len(doc: &str) -> Option<usize> {
    let mut jiter = opened(doc, Peek::Array)?;
    let mut peek = jiter.known_array().ok()?;
    let mut len = 0;
    while let Some(p) = peek {
        skip(&mut jiter, p).ok()?;
        len += 1;
        peek = jiter.array_step().ok()?;
    }
    Some(len)
}

/// An array index as `#>` reads a path element: an optional sign, then digits (`+1`, `01`, `-0` and `-1` as Postgres
/// reads them). None when it isn't a whole number.
pub(crate) fn index_of(text: &str) -> Option<i64> {
    let (sign, digits) = match text.as_bytes().first()? {
        b'-' => (-1, &text[1..]),
        b'+' => (1, &text[1..]),
        _ => (1, text),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<i64>().ok().map(|n| sign * n)
}

/// `#>>`'s text for a value's text: a JSON string's content, unescaped by jiter; a JSON null is NULL; anything else
/// as written.
fn unquoted(raw: &str) -> Option<String> {
    if raw == "null" {
        return None;
    }
    if raw.starts_with('"') {
        let mut jiter = Jiter::new(raw.as_bytes());
        return jiter.known_str().ok().map(str::to_string);
    }
    Some(raw.to_string())
}

/// `@>` and `<@`: does the left document contain the right? A side the same in every row is read once, by the first row
/// that has both sides, and each row borrows it; the other side is read row by row. The left side is read first in every
/// row, so a row where both are bad quotes the left, as it always has.
fn contains_all(a: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let (lefts, rights) = (as_text(&a[0])?, as_text(&a[1])?);
    let (once_left, once_right) = (same_in_every_row(&lefts, n), same_in_every_row(&rights, n));
    let (mut kept_left, mut kept_right): (Option<Node>, Option<Node>) = (None, None);
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        if is_null_at(&lefts, i) || is_null_at(&rights, i) {
            out.push(None);
            continue;
        }
        let left = document_at(&lefts, i, once_left, &mut kept_left)?;
        let right = document_at(&rights, i, once_right, &mut kept_right)?;
        out.push(Some(contains(&left, &right, true)?));
    }
    Ok(Arc::new(BooleanArray::from(out)))
}

/// Row `i` of a column of documents, read as JSON. When the column is `once` (the same in every row), the document is read
/// the first time a row asks for it, into `kept`, and every row borrows it.
fn document_at<'d, 'k>(docs: &'d ArrayRef, i: usize, once: bool, kept: &'k mut Option<Node<'d>>) -> anyhow::Result<Cow<'k, Node<'d>>> {
    if !once {
        return Ok(Cow::Owned(parse(text_at(docs, i))?));
    }
    if kept.is_none() {
        *kept = Some(parse(text_at(docs, i))?);
    }
    Ok(Cow::Borrowed(kept.as_ref().expect("read just above")))
}

/// `<@`, which is `@>` with its sides swapped (`jsonb_contained(a, b)` is `jsonb_contains(b, a)`).
fn contained(a: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> { contains_all(&[a[1].clone(), a[0].clone()], n) }

/// Does `have` contain `want`? Objects by their keys, arrays by each element of `want` lying in some element of
/// `have`. Only at the top does an array also contain a scalar equal to one of its elements.
fn contains(have: &Node, want: &Node, top: bool) -> anyhow::Result<bool> {
    match (have, want) {
        (Node::Object(h), Node::Object(w)) => {
            for (key, wv) in w {
                match pg_json_make::find(h, key) {
                    Ok(at) if contains(&h[at].1, wv, false)? => {}
                    _ => return Ok(false),
                }
            }
            Ok(true)
        }
        (Node::List(h), Node::List(w)) => {
            for wv in w {
                if !any_item(h, |hv| contains(hv, wv, false))? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Node::List(h), w) if top && is_scalar(w) => any_item(h, |hv| same_scalar(hv, w)),
        _ => same_scalar(have, want),
    }
}

/// Whether `test` holds for one of `items`.
fn any_item<T>(items: &[T], mut test: impl FnMut(&T) -> anyhow::Result<bool>) -> anyhow::Result<bool> {
    for item in items {
        if test(item)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_scalar(v: &Node) -> bool { !matches!(v, Node::List(_) | Node::Object(_)) }

/// Two scalars are the same: numbers as numbers (`1` is `1.0`), strings, booleans and null by value.
fn same_scalar(a: &Node, b: &Node) -> anyhow::Result<bool> {
    Ok(match (a, b) {
        (Node::Number(x), Node::Number(y)) => same_number(x, y)?,
        (Node::Text(x), Node::Text(y)) => x == y,
        (Node::Bool(x), Node::Bool(y)) => x == y,
        (Node::Null, Node::Null) => true,
        _ => false,
    })
}

/// Two numbers, as their text, are the same as Postgres's `numeric` compares them: exactly (`9007199254740993` is not
/// `9007199254740992`, `0.1000000000000000001` is not `0.1`, `1` is `1.0`). Two integers are compared as i64; two
/// numbers a float tells apart differ, since equal numbers make the same float. Only numbers a float can't tell apart,
/// or can't hold (`1e400`), are compared as `numeric` writes them.
fn same_number(x: &str, y: &str) -> anyhow::Result<bool> {
    if x == y {
        return Ok(true);
    }
    if let (Ok(a), Ok(b)) = (x.parse::<i64>(), y.parse::<i64>()) {
        return Ok(a == b);
    }
    match (x.parse::<f64>(), y.parse::<f64>()) {
        (Ok(a), Ok(b)) if a.is_finite() && b.is_finite() && a != b => Ok(false),
        _ => Ok(exact(x)? == exact(y)?),
    }
}

/// A number as `numeric` writes it, its zeros after the point and the point taken off, so the same number is the same
/// text. A number past numeric's range is refused, as Postgres refuses it.
fn exact(number: &str) -> anyhow::Result<String> {
    let text = pg_json_make::numeric(number).ok_or_else(|| crate::codes::coded("22003", "value overflows numeric format"))?;
    Ok(if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.').to_string() } else { text })
}

/// Whether `doc` holds any (`all` false) or all (`all` true) of `keys` at its top level. A key is held as an object's
/// key, as a string element of an array, or as the document itself when it is a string (Postgres treats a scalar string
/// as an array of one element); any other scalar holds none. The top level is read once, member by member or element by
/// element, each value the reader doesn't compare passed over by `skip`, and the reading stops after the member or element
/// that makes the answer known: one key found for `?|`, every key for `?&`. Text that isn't JSON is refused where it is
/// read, as `parse` refuses it. With no keys, nothing is read.
fn holds(doc: &str, keys: &[&str], all: bool) -> anyhow::Result<bool> {
    if keys.is_empty() {
        return Ok(all);
    }
    depth_check(doc)?;
    let refused = || crate::codes::coded("22P02", json_refusal(doc));
    let answered = |hits: usize| if all { hits == keys.len() } else { hits > 0 };
    let mut seen = vec![false; keys.len()];
    let mut hits = 0;
    let mut jiter = Jiter::new(doc.as_bytes());
    match jiter.peek().map_err(|_| refused())? {
        Peek::String => {
            hits += mark(jiter.known_str().map_err(|_| refused())?, keys, &mut seen);
            if answered(hits) {
                return Ok(true);
            }
        }
        Peek::Object => {
            let mut next = jiter.known_object().map_err(|_| refused())?.map(|name| mark(name, keys, &mut seen));
            while let Some(found) = next {
                hits += found;
                let peek = jiter.peek().map_err(|_| refused())?;
                skip(&mut jiter, peek).map_err(|_| refused())?;
                if answered(hits) {
                    return Ok(true);
                }
                next = jiter.next_key().map_err(|_| refused())?.map(|name| mark(name, keys, &mut seen));
            }
        }
        Peek::Array => {
            let mut next = jiter.known_array().map_err(|_| refused())?;
            while let Some(peek) = next {
                if peek == Peek::String {
                    hits += mark(jiter.known_str().map_err(|_| refused())?, keys, &mut seen);
                    if answered(hits) {
                        return Ok(true);
                    }
                } else {
                    skip(&mut jiter, peek).map_err(|_| refused())?;
                }
                next = jiter.array_step().map_err(|_| refused())?;
            }
        }
        peek => skip(&mut jiter, peek).map_err(|_| refused())?,
    }
    jiter.finish().map_err(|_| refused())?;
    Ok(false)
}

/// Marks each of `keys` that is `name` as seen, and returns how many were not seen before (a key given twice is found
/// twice).
fn mark(name: &str, keys: &[&str], seen: &mut [bool]) -> usize {
    let mut found = 0;
    for (key, done) in keys.iter().zip(seen.iter_mut()) {
        if !*done && *key == name {
            *done = true;
            found += 1;
        }
    }
    found
}

/// `?`, one key.
fn exists(a: &[ArrayRef], n: usize) -> anyhow::Result<ArrayRef> {
    let (docs, keys) = (as_text(&a[0])?, as_text(&a[1])?);
    let out = (0..n).map(|i| -> anyhow::Result<Option<bool>> {
        if is_null_at(&docs, i) || is_null_at(&keys, i) {
            return Ok(None);
        }
        Ok(Some(holds(text_at(&docs, i), &[text_at(&keys, i)], false)?))
    });
    Ok(Arc::new(BooleanArray::from(out.collect::<anyhow::Result<Vec<_>>>()?)))
}

/// `?|` (`all` false) and `?&` (`all` true): any or all of a list of keys. A NULL key is left out, as Postgres
/// leaves it out: `?|` of no keys is false and `?&` of none is true.
fn any_all(a: &[ArrayRef], n: usize, all: bool) -> anyhow::Result<ArrayRef> {
    let (docs, keys) = (as_text(&a[0])?, Lists::of(&a[1], n)?);
    let out = (0..n).map(|i| -> anyhow::Result<Option<bool>> {
        if is_null_at(&docs, i) {
            return Ok(None);
        }
        let Some(row) = keys.at(i) else { return Ok(None) };
        let row: Vec<&str> = row.iter().flatten().map(String::as_str).collect();
        Ok(Some(holds(text_at(&docs, i), &row, all)?))
    });
    Ok(Arc::new(BooleanArray::from(out.collect::<anyhow::Result<Vec<_>>>()?)))
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::codes::Coded;
    use datafusion::common::DataFusionError;

    fn elements(v: &[&str]) -> Vec<Option<String>> { v.iter().map(|s| Some(s.to_string())).collect() }

    /// The steps of a path literal (`{b,0}`), as `#>` takes them.
    fn steps_of(path: &str) -> Vec<Option<String>> { array_literal(path).unwrap() }

    /// `#>` (or `#>>`) of a document at a path literal, as the functions answer it.
    fn at(doc: &str, path: &str, text: bool) -> Option<String> {
        let elements = steps_of(path);
        let steps: Option<Vec<Step>> = elements.iter().map(|e| e.as_deref().map(Step::Path)).collect();
        let raw = find(doc, &steps?)?;
        if text { unquoted(raw) } else { Some(raw.to_string()) }
    }

    /// `->` with one step of the given kind.
    fn arrow(doc: &str, step: Step) -> Option<String> { find(doc, &[step]).map(str::to_string) }

    /// The statement `sql` reads as after `text`.
    #[test]
    fn path_literals_read_as_postgres_reads_them() {
        assert_eq!(array_literal("{b,0}").unwrap(), elements(&["b", "0"]));
        assert_eq!(array_literal("{}").unwrap(), Vec::<Option<String>>::new());
        assert_eq!(array_literal("{ a , b c }").unwrap(), elements(&["a", "b c"]));
        assert_eq!(array_literal(r#"{"a,b","c\"d","e\\f"}"#).unwrap(), elements(&["a,b", "c\"d", "e\\f"]));
        assert_eq!(array_literal(r#"{ "a" , b }"#).unwrap(), elements(&["a", "b"]));
        assert_eq!(array_literal("{NULL,\"NULL\"}").unwrap(), vec![None, Some("NULL".to_string())]);
        assert_eq!(array_literal(r"{a\,b}").unwrap(), elements(&["a,b"]));
        for bad in ["{a,}", "{,a}", "{a,,b}", "a,b", r#"{"a"b}"#, "{\"a"] {
            assert!(array_literal(bad).is_err(), "{bad} is a malformed literal");
        }
    }

    #[test]
    fn path_walks_objects_and_arrays_as_postgres_does() {
        let doc = r#"{"a":"x","b":[1,2,3],"c":{"d":null},"e,f":1,"g\"h":2}"#;
        assert_eq!(at(doc, "{b,-1}", false).as_deref(), Some("3"));
        assert_eq!(at(doc, "{b,-3}", false).as_deref(), Some("1"));
        assert_eq!(at(doc, "{b,-4}", false), None, "out of range from the end");
        assert_eq!(at(doc, "{b,3}", false), None, "out of range");
        assert_eq!(at(doc, "{b,x}", false), None, "not an integer on an array");
        assert_eq!(at(doc, "{b,1.0}", false), None, "a decimal on an array");
        assert_eq!(at(doc, "{b,a}", false), None, "a key on an array");
        assert_eq!(at(doc, "{a,b}", false), None, "a path into a scalar");
        assert_eq!(at(doc, "{c,d}", false).as_deref(), Some("null"), "a JSON null is found");
        assert_eq!(at(doc, "{a,NULL}", false), None, "a NULL step");
        assert_eq!(at(doc, "{\"e,f\"}", false).as_deref(), Some("1"), "a quoted step with a comma");
        assert_eq!(at(doc, r#"{"g\"h"}"#, false).as_deref(), Some("2"), "a quoted step with a quote");
        assert_eq!(at(r#"{"a":1,"a":2}"#, "{a}", false).as_deref(), Some("2"), "a duplicate key: the last wins");
        assert_eq!(at("[1,2,3]", "{+1}", false).as_deref(), Some("2"), "a plus sign is an index");
        assert_eq!(at("[1,2,3]", "{01}", false).as_deref(), Some("2"), "a leading zero is an index");
        assert_eq!(at("[1,2,3]", "{-0}", false).as_deref(), Some("1"), "minus zero is the first");
        assert_eq!(at("[1,2,3]", "{ 1 }", false).as_deref(), Some("2"), "an element's spaces are trimmed");
        assert_eq!(at(r#"{"1":"one"}"#, "{1}", false).as_deref(), Some(r#""one""#), "a number step names a key too");
        assert_eq!(at(r#"{"a":1}"#, "{5}", false), None, "an index on an object");
        assert_eq!(at("5", "{0}", false), None, "a scalar has no steps");
        assert_eq!(at("null", "{a}", false), None, "a null has no steps");
    }

    #[test]
    fn arrow_takes_a_duplicate_keys_last_value() {
        assert_eq!(arrow(r#"{"a":1,"b":2,"a":3}"#, Step::Key("a")).as_deref(), Some("3"));
        assert_eq!(arrow(r#"{"a": [1, {"x": 2}], "a": {"y": 3}}"#, Step::Key("a")).as_deref(), Some(r#"{"y": 3}"#));
        assert_eq!(arrow(r#"{ "a" : 1 }"#, Step::Key("a")).as_deref(), Some("1"), "a value after spaces starts at its first character");
    }

    /// `->>` takes an index of any integer type, as `->` does.
    #[tokio::test]
    async fn arrow_text_takes_an_index_of_any_integer_type() {
        let ctx = crate::engine::session(Default::default(), Default::default());
        for index in ["1", "CAST(1 AS INT)", "CAST(1 AS SMALLINT)", "CAST(1 AS BIGINT)"] {
            let sql = format!("SELECT '[7,8]' ->> {index}");
            let rows = ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(rows[0].column(0), 0).unwrap(), "8", "{sql}");
        }
    }

    #[test]
    fn arrow_text_key_on_an_array_is_null() {
        assert_eq!(arrow("[1,2]", Step::Key("0")), None, "a text key never reaches an array (Postgres: NULL even for '0')");
        assert_eq!(arrow("[1,2]", Step::Path("0")).as_deref(), Some("1"), "a path element does reach one");
        assert_eq!(arrow(r#"{"0":"zero"}"#, Step::Key("0")).as_deref(), Some(r#""zero""#), "a text key names an object's member");
    }

    /// `jsonb_array_element` on a scalar: the scalar is a one-element array, so index 0 and -1 reach it, and nothing else does.
    #[test]
    fn an_item_reaches_a_scalar_as_a_one_element_array() {
        let item = |doc: &str, at: i64| find(doc, &[Step::Item(at)]).map(str::to_string);
        assert_eq!(item("5", 0).as_deref(), Some("5"));
        assert_eq!(item("5", -1).as_deref(), Some("5"));
        assert_eq!(item("5", 1), None);
        assert_eq!(item("5", -2), None);
        assert_eq!(item("null", 0).as_deref(), Some("null"), "a JSON null is a value, which `->>` reads as NULL");
        assert_eq!(item(r#"{"a":5}"#, 0), None, "an object has no index");
        assert_eq!(item("[1,2]", 1).as_deref(), Some("2"));
        assert_eq!(item("[1,2]", -2).as_deref(), Some("1"));
        assert_eq!(find(r#"{"a":5}"#, &[Step::Key("a"), Step::Item(0)]), Some("5"));
        assert_eq!(text_of(r#""s""#, false).unwrap().as_deref(), Some("s"));
        assert_eq!(text_of("true", false).unwrap().as_deref(), Some("true"));
    }

    /// A jsonb subscript's text: an index where the array spells one (`-1` counts from the end), a key of an object.
    #[test]
    fn a_path_element_spells_an_index_or_a_key() {
        assert_eq!(find(r#"[1,"2"]"#, &[Step::Path("1")]), Some(r#""2""#));
        assert_eq!(find(r#"[1,"2"]"#, &[Step::Path("-1")]), Some(r#""2""#));
        assert_eq!(find(r#"[1,"2"]"#, &[Step::Path("a")]), None);
        assert_eq!(find("[[1,2],3]", &[Step::Path("0"), Step::Path("1")]), Some("2"));
        assert_eq!(find(r#"{"1":5}"#, &[Step::Path("1")]), Some("5"));
        assert_eq!(find("5", &[Step::Path("0")]), None, "a scalar has no path element");
    }

    #[test]
    fn arrow_integer_on_an_object_is_null() {
        assert_eq!(arrow(r#"{"1":"one"}"#, Step::Index(1)), None, "an integer never names an object's member");
        assert_eq!(arrow("[10,20,30]", Step::Index(1)).as_deref(), Some("20"));
        assert_eq!(arrow("[10,20,30]", Step::Index(3)), None, "past the end");
    }

    #[test]
    fn arrow_negative_index_counts_from_the_end() {
        let doc = r#"{"b":[1,{"k":"v"},[3]]}"#;
        assert_eq!(find(doc, &[Step::Key("b"), Step::Index(-1)]), Some("[3]"));
        assert_eq!(find(doc, &[Step::Key("b"), Step::Index(-2)]), Some(r#"{"k":"v"}"#));
        assert_eq!(find(doc, &[Step::Key("b"), Step::Index(-3)]), Some("1"));
        assert_eq!(find(doc, &[Step::Key("b"), Step::Index(-4)]), None);
        assert_eq!(find("[]", &[Step::Index(-1)]), None, "an empty array has no last element");
    }

    #[test]
    fn text_that_is_not_json_is_null() {
        assert_eq!(arrow("not json", Step::Key("a")), None);
        assert_eq!(arrow("{", Step::Key("a")), None);
        assert_eq!(arrow("[1,", Step::Index(0)).as_deref(), Some("1"), "a value read before the text goes wrong still answers");
        assert_eq!(at("not json", "{a}", false), None);
        assert_eq!(at("not json", "{a}", true), None);
        assert_eq!(find("not json", &[]), None, "the empty path refuses a document that isn't JSON");
    }

    #[test]
    fn containment_compares_integers_exactly() {
        let c = |have: &str, want: &str| contains(&parse(have).unwrap(), &parse(want).unwrap(), true).unwrap();
        assert!(!c(r#"{"x": 9007199254740993}"#, r#"{"x": 9007199254740992}"#), "exact integers differ past 2^53");
        assert!(c(r#"{"x": 9007199254740993}"#, r#"{"x": 9007199254740993}"#));
        assert!(c("1", "1.0"), "an integer and a float with the same value");
        assert!(!c("-1", "18446744073709551615"), "a negative and a big positive integer");
        assert!(c("[1, 2.0]", "[2]"), "a float 2.0 contains the integer 2");
        assert!(!c("[1e400]", "[1e401]"), "numbers no float holds are compared as numeric writes them");
        assert!(c("[1e400]", "[1e400]"));
        assert!(c("[1.50e400]", "[1.5e400]"), "the zeros after a point don't change a number");
        assert!(!c("[1e-400]", "[0]"), "a number too small for a float is still no zero");
        assert!(!c("[0.1000000000000000001]", "[0.1]"), "decimals one float holds are told apart");
        assert!(!c("[123456789012345678901234567890]", "[123456789012345678901234567891]"));
        assert!(c("[100]", "[1e2]") && c("[-0]", "[0]") && c("[0.50]", "[0.5]"));
    }

    #[test]
    fn path_answers_are_the_text_as_written() {
        let doc = r#"  {"a": 1.0 , "b" :  {"x" : 1 }, "s": "a\"b", "u": "aéb", "n": null}  "#;
        assert_eq!(at(doc, "{}", false).as_deref(), Some(r#"{"a": 1.0 , "b" :  {"x" : 1 }, "s": "a\"b", "u": "aéb", "n": null}"#), "the empty path, spaces at the ends trimmed");
        assert_eq!(at(doc, "{a}", false).as_deref(), Some("1.0"), "a number keeps its digits");
        assert_eq!(at(doc, "{a}", true).as_deref(), Some("1.0"));
        assert_eq!(at(doc, "{b}", false).as_deref(), Some(r#"{"x" : 1 }"#), "an object keeps its spaces");
        assert_eq!(at(doc, "{b}", true).as_deref(), Some(r#"{"x" : 1 }"#));
        assert_eq!(at(doc, "{s}", false).as_deref(), Some(r#""a\"b""#), "#> keeps the escapes");
        assert_eq!(at(doc, "{s}", true).as_deref(), Some("a\"b"), "#>> unescapes a string");
        assert_eq!(at(doc, "{u}", true).as_deref(), Some("a\u{e9}b"), "#>> unescapes a unicode escape");
        assert_eq!(at(doc, "{n}", false).as_deref(), Some("null"), "#> answers a JSON null as null");
        assert_eq!(at(doc, "{n}", true), None, "#>> answers a JSON null as SQL NULL");
        assert_eq!(at(r#""a\"b""#, "{}", true).as_deref(), Some("a\"b"));
    }

    #[test]
    fn containment_as_postgres() {
        let c = |have: &str, want: &str| contains(&parse(have).unwrap(), &parse(want).unwrap(), true).unwrap();
        let doc = r#"{"a":"x","b":[1,2],"c":{"d":null}}"#;
        assert!(c(doc, r#"{"a":"x"}"#));
        assert!(c(doc, r#"{"c":{"d":null}}"#));
        assert!(c(doc, r#"{"b":[2]}"#));
        assert!(!c(doc, r#"{"b":[2,3]}"#));
        assert!(c(r#"{"a":{"b":{"c":1}}}"#, r#"{"a":{"b":{}}}"#), "nested objects, the right one smaller");
        assert!(!c(r#"{"a":{"b":{}}}"#, r#"{"a":{"b":{"c":1}}}"#), "nested objects, the right one bigger");
        assert!(c(r#"[1,2,[3,4]]"#, "[[4]]"), "an array inside an array");
        assert!(c(r#"[1,2,[3,4]]"#, "[2,[3]]"));
        assert!(c(r#"["a", "b"]"#, r#""a""#), "an array contains a top-level scalar");
        assert!(!c(r#"[["a"]]"#, r#""a""#), "not one nested in an array");
        assert!(!c(r#"[["a"]]"#, r#"["a"]"#), "an element that is an array isn't a scalar");
        assert!(c(r#"[1, [2]]"#, "[[2]]"));
        assert!(!c(r#"{"a":[1]}"#, r#"{"a":1}"#), "an array never contains a scalar that isn't top-level");
        assert!(!c(r#"[{"a":1}]"#, r#"{"a":1}"#), "an array never contains an object");
        assert!(!c(r#"{"a":1}"#, r#"[{"a":1}]"#), "an object never contains an array");
        assert!(c(r#"{"a": 1.0}"#, r#"{"a": 1}"#));
        assert!(c("{}", "{}"), "empty objects");
        assert!(c("[]", "[]"), "empty arrays");
        assert!(!c("{}", r#"{"a":1}"#));
        assert!(!c("[]", "[1]"));
        assert!(c("[1]", "[]"));
        assert!(c(r#"{"a":null}"#, r#"{"a":null}"#), "null is null");
        assert!(!c(r#"{"a":null}"#, r#"{"a":1}"#));
        assert!(!c(r#"{"a":"1"}"#, r#"{"a":1}"#), "a string is no number");
        assert!(c("[1,1]", "[1,1,1]"), "repeated elements");
        assert!(c(r#"{"a":1,"a":2}"#, r#"{"a":2}"#), "a duplicate key's last value");
        assert!(!c(r#"{"a":1,"a":2}"#, r#"{"a":1}"#), "the duplicate's first value is gone");
        assert!(c(r#""x""#, r#""x""#));
        assert!(!c(r#""a""#, r#"["a"]"#), "a scalar contains no array");
    }

    #[test]
    fn existence_as_postgres() {
        let e = |doc: &str, key: &str| holds(doc, &[key], false).unwrap();
        assert!(e(r#"{"a":1,"a":2}"#, "a"), "a duplicate key still exists");
        assert!(e(r#"["foo", "bar"]"#, "foo"));
        assert!(!e(r#"["foo", ["bar"]]"#, "bar"), "not in a nested array");
        assert!(e(r#"[1, "1"]"#, "1"), "a string element, not a number");
        assert!(!e("[1]", "1"));
        assert!(!e(r#"[{"a":1}]"#, "a"), "not a key of an object in an array");
        assert!(e(r#"{"a":1}"#, "a"));
        assert!(e(r#"{"a":null}"#, "a"), "a key whose value is null");
        assert!(!e(r#"{"a":1}"#, "b"));
        assert!(e(r#""foo""#, "foo"), "a scalar string is an array of one element");
        assert!(!e("5", "5"), "a scalar number holds no key");
        assert!(!e(r#"{"b":{"a":1}}"#, "a"), "a key only in a nested object");
        assert!(e(r#"{"a\"b":1}"#, "a\"b"), "an escaped key is read as its text");
        assert!(e(r#"{"a":1}"#, "a"));
        assert!(e(r#"["a\nb"]"#, "a\nb"), "a string element with an escape");
        // ?| and ?& over lists: an empty list, and NULL keys, left out
        let any_all = |doc: &str, keys: &[Option<&str>], all: bool| {
            let keys: Vec<&str> = keys.iter().flatten().copied().collect();
            holds(doc, &keys, all).unwrap()
        };
        assert!(!any_all(r#"{"a":1}"#, &[], false), "?| of no keys is false");
        assert!(any_all(r#"{"a":1}"#, &[], true), "?& of no keys is true");
        assert!(any_all(r#"{"a":1}"#, &[Some("x"), Some("a")], false));
        assert!(!any_all(r#"{"a":1}"#, &[Some("x"), None], false), "a NULL key is left out");
        assert!(any_all(r#"{"a":1}"#, &[Some("a"), None], true), "a NULL key is left out of ?&");
        assert!(!any_all(r#"{"a":1}"#, &[Some("a"), Some("x")], true));
        assert!(!any_all(r#"{"a":1}"#, &[None], false));
        assert!(any_all(r#"{"a":1}"#, &[None], true));
        // (a found key answers ?| at once, and ?& only when every key is found: a missing last key makes it false)
        assert!(any_all(r#"{"a":1,"b":2}"#, &[Some("a"), Some("x")], false));
        assert!(!any_all(r#"{"a":1,"b":2}"#, &[Some("a"), Some("b"), Some("x")], true), "?& with the last key missing");
        assert!(any_all(r#"{"a":1,"b":2}"#, &[Some("b"), Some("a")], true));
        // (with no keys nothing is read, so text that isn't JSON answers)
        assert!(!holds("[1,", &[], false).unwrap());
        assert!(holds("[1,", &[], true).unwrap());
        // (text that isn't JSON is refused as parse refuses it, where it is read)
        let refusal = holds(r#"{"a":"#, &["a"], false).unwrap_err();
        assert_eq!(code(&refusal), "22P02");
        assert_eq!(refusal.to_string(), json_refusal(r#"{"a":"#));
        assert_eq!(code(&holds(r#"{"b":1,"a":"#, &["a"], false).unwrap_err()), "22P02");
    }

    /// `@>` over one row of two documents, as the function answers it (the answer, or its refusal).
    fn contains_one(left: &str, right: &str) -> anyhow::Result<Option<bool>> {
        let docs: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![left])), Arc::new(StringArray::from(vec![right]))];
        Ok(contains_all(&docs, 1)?.as_boolean().iter().next().flatten())
    }

    /// `?` over one row, as the function answers it (the answer, or its refusal).
    fn exists_one(doc: &str, key: &str) -> anyhow::Result<Option<bool>> {
        let cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![doc])), Arc::new(StringArray::from(vec![key]))];
        Ok(exists(&cols, 1)?.as_boolean().iter().next().flatten())
    }

    #[test]
    fn containment_and_existence_read_documents_nested_past_128_levels() {
        // (serde's Value stopped at 128 levels, and a column takes 10,000)
        let nested = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
        let deep = format!(r#"{{"a": {}, "b": 2}}"#, nested(300));
        assert_eq!(contains_one(&deep, &format!(r#"{{"a": {}}}"#, nested(300))).unwrap(), Some(true), "a 300-level value contains itself");
        assert_eq!(contains_one(&deep, r#"{"b": 2}"#).unwrap(), Some(true));
        assert_eq!(contains_one(&deep, r#"{"a": [1]}"#).unwrap(), Some(false), "not the value it holds");
        assert_eq!(exists_one(&deep, "a").unwrap(), Some(true));
        assert_eq!(exists_one(&deep, "c").unwrap(), Some(false));
        assert!(!holds(&nested(300), &["a"], false).unwrap(), "an array of arrays holds no key");
    }

    #[test]
    fn containment_and_existence_refuse_what_is_not_json_as_postgres_does() {
        let too_deep = format!("{}{}", "[".repeat(crate::pg_json_make::MAX_DEPTH + 1), "]".repeat(crate::pg_json_make::MAX_DEPTH + 1));
        assert_eq!(code(&contains_one("[1,", "[1]").unwrap_err()), "22P02");
        assert_eq!(code(&contains_one("[1]", "[1,").unwrap_err()), "22P02", "the right side is read too");
        assert_eq!(code(&contains_one(&too_deep, "[1]").unwrap_err()), "54001");
        assert_eq!(code(&contains_one("[1]", &too_deep).unwrap_err()), "54001");
        assert_eq!(code(&exists_one("[1,", "a").unwrap_err()), "22P02");
        assert_eq!(code(&exists_one(&too_deep, "a").unwrap_err()), "54001");
        // (a lone surrogate's escape is refused as jsonb refuses it, in a document and in a text the key is read from)
        assert_eq!(code(&contains_one(r#"["\ud800"]"#, "[1]").unwrap_err()), "22P02");
        assert_eq!(code(&exists_one(r#"["\ud800"]"#, "a").unwrap_err()), "22P02");
        // (a row where both sides are bad quotes the left, as Postgres reads the left first)
        assert!(contains_one("[1,", "{").unwrap_err().to_string().contains(r#"type json: "[1,""#));
        // (a batch of NULLs answers NULL, and a bad constant is never read)
        let nulls: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![None::<&str>, None])), Arc::new(StringArray::from(vec!["[1,", "[1,"]))];
        assert_eq!(contains_all(&nulls, 2).unwrap().as_boolean().iter().collect::<Vec<_>>(), vec![None, None]);
    }

    /// The answers of a query's one boolean column (NULL as None).
    async fn flags(sql: &str) -> Vec<Option<bool>> {
        let ctx = SessionContext::new();
        register(&ctx);
        let mut out = vec![];
        for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            out.extend(batch.column(0).as_boolean().iter());
        }
        out
    }

    /// The SQLSTATE of the error `sql` is refused with.
    async fn refused_with(sql: &str) -> &'static str {
        let ctx = SessionContext::new();
        register(&ctx);
        let e = match ctx.sql(sql).await {
            Err(e) => e,
            Ok(df) => df.collect().await.err().expect("should be refused"),
        };
        crate::codes::of(&anyhow::Error::new(e))
    }

    #[tokio::test]
    async fn a_constant_side_answers_as_a_column_side_does() {
        // (a constant is the same in every row, so it is read once; a column whose rows differ is read row by row)
        let docs = r#"(VALUES ('{"tag": "t3"}'), ('{"tag": "t4"}'), (CAST(NULL AS VARCHAR))) AS t(d)"#;
        let constant = flags(&format!(r#"SELECT jsonb_contains(d, '{{"tag": "t3"}}') FROM {docs}"#)).await;
        assert_eq!(constant, vec![Some(true), Some(false), None]);
        let column = flags(r#"SELECT jsonb_contains(d, k) FROM (VALUES ('{"tag": "t3"}', '{"tag": "t3"}'), ('{"tag": "t4"}', '{"tag":"t3"}'), (CAST(NULL AS VARCHAR), '{ "tag": "t3" }')) AS t(d, k)"#).await;
        assert_eq!(column, constant);
        let contained = flags(&format!(r#"SELECT jsonb_contained('{{"tag": "t3"}}', d) FROM {docs}"#)).await;
        assert_eq!(contained, constant, "`<@` with a constant on its left");
        // ?| and ?& with a list the same in every row, and with one that differs from row to row
        let rows = r#"(VALUES ('{"tag": 1}'), ('{"x": 1, "tag": 2}'), (CAST(NULL AS VARCHAR))) AS t(d)"#;
        assert_eq!(flags(&format!("SELECT jsonb_exists_any(d, ARRAY['x', 'tag']) FROM {rows}")).await, vec![Some(true), Some(true), None]);
        assert_eq!(flags(&format!("SELECT jsonb_exists_all(d, ARRAY['x', 'tag']) FROM {rows}")).await, vec![Some(false), Some(true), None]);
        let per_row = r#"(VALUES ('{"tag": 1}', 'tag'), ('{"x": 1, "tag": 2}', 'tag'), (CAST(NULL AS VARCHAR), 'x')) AS t(d, k)"#;
        assert_eq!(flags(&format!("SELECT jsonb_exists_any(d, make_array('x', k)) FROM {per_row}")).await, vec![Some(true), Some(true), None]);
        assert_eq!(flags(&format!("SELECT jsonb_exists_all(d, make_array('x', k)) FROM {per_row}")).await, vec![Some(false), Some(true), None]);
        // (a lone surrogate's escape, as the SQL text has it: one backslash)
        assert_eq!(refused_with(r#"SELECT jsonb_exists('["\ud800"]', 'a')"#).await, "22P02");
    }

    #[test]
    fn index_of_takes_signs_and_digits() {
        assert_eq!(index_of("1"), Some(1));
        assert_eq!(index_of("-1"), Some(-1));
        assert_eq!(index_of("+1"), Some(1));
        assert_eq!(index_of("01"), Some(1));
        assert_eq!(index_of("-0"), Some(0));
        assert_eq!(index_of(""), None);
        assert_eq!(index_of("-"), None);
        assert_eq!(index_of("1e2"), None);
        assert_eq!(index_of("1.0"), None);
        assert_eq!(index_of("99999999999999999999"), None, "too big for an index");
    }

    /// The SQLSTATE of a refusal a planner raised (`refuse`), if it raised one.
    fn refused_as(r: Result<bool>) -> Option<&'static str> {
        match r {
            Err(DataFusionError::External(e)) => e.downcast_ref::<Coded>().map(|c| c.0),
            _ => None,
        }
    }

    #[test]
    fn deletes_are_planned_where_postgres_has_the_operator() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::logical_expr::{col, lit};
        use std::collections::HashMap;
        let marked = |m: &str| HashMap::from([(MARK.to_string(), m.to_string())]);
        let schema = DFSchema::try_from(Schema::new(vec![
            Field::new("doc", DataType::Utf8, true).with_metadata(marked("jsonb")),
            Field::new("js", DataType::Utf8, true).with_metadata(marked("json")),
            Field::new("name", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
            Field::new("tags", DataType::new_list(DataType::Utf8, true), true),
        ]))
        .unwrap();
        let plan = |op: BinaryOperator, left: Expr, right: Expr| deletes(&RawBinaryExpr { op, left, right }, &schema);
        let (minus, hash) = (|| BinaryOperator::Minus, || BinaryOperator::HashMinus);
        let null = || Expr::Literal(ScalarValue::Null, None);
        // `-` and `#-` on a document: the operators Postgres has (a key, an index, a list of keys, a path)
        assert!(plan(minus(), col("doc"), lit("a")).unwrap(), "doc - 'a'");
        assert!(plan(minus(), col("doc"), lit(1i64)).unwrap(), "doc - 1");
        assert!(plan(minus(), col("doc"), col("tags")).unwrap(), "doc - a text[] column");
        assert!(plan(minus(), col("doc"), null()).unwrap(), "doc - NULL");
        assert!(plan(hash(), col("doc"), lit("{a}")).unwrap(), "doc #- a path literal");
        // Not these: a bare literal's `-`, a number, and text with no document in it
        assert!(!plan(minus(), lit("[]"), lit("a")).unwrap(), "a bare literal's minus stays DataFusion's");
        assert!(!plan(minus(), col("n"), lit(1i64)).unwrap(), "an integer column's `-` is arithmetic");
        assert!(!plan(minus(), col("name"), lit(1.5f64)).unwrap(), "text - a decimal is not a document's");
        // Refused by name, as Postgres refuses them: json has no `-`, jsonb has no `-` for a decimal or a jsonb right side
        assert_eq!(refused_as(plan(minus(), col("js"), lit("a"))), Some("42883"), "json - text");
        assert_eq!(refused_as(plan(minus(), col("doc"), lit(1.5f64))), Some("42883"), "jsonb - numeric");
        assert_eq!(refused_as(plan(minus(), col("doc"), col("doc"))), Some("42883"), "jsonb - jsonb");
        assert_eq!(refused_as(plan(hash(), col("doc"), lit(1i64))), Some("42883"), "jsonb #- integer");
    }

    /// The SQLSTATE of an error from a reading function (`codes::of`).
    fn code(e: &anyhow::Error) -> &'static str { crate::codes::of(e) }

    /// `json(b)_extract_path(_text)` over one document and its keys, as the SQL function gets them: one column per
    /// argument, one row.
    fn extract_of(name: &str, doc: Option<&str>, keys: &[Option<&str>], text: bool, jsonb: bool) -> anyhow::Result<Option<String>> {
        let mut args: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![doc]))];
        args.extend(keys.iter().map(|k| Arc::new(StringArray::from(vec![*k])) as ArrayRef));
        let out = extract(name, &args, 1, text, jsonb)?;
        Ok(out.as_string::<i32>().iter().next().flatten().map(str::to_string))
    }

    #[test]
    fn values_nested_past_jiters_200_levels_are_read() {
        // (arrays and objects in turn, so each level's kind is read back, below 64 levels and past them)
        let deep = |n: usize| {
            let mut s: String = (0..n).map(|i| if i % 2 == 0 { "[" } else { r#"{"k":"# }).collect();
            s.push('1');
            s.extend((0..n).rev().map(|i| if i % 2 == 0 { ']' } else { '}' }));
            s
        };
        for n in [1, 2, 63, 64, 65, 66, 300, crate::pg_json_make::MAX_DEPTH - 1] {
            let v = deep(n);
            let doc = format!(r#"{{"a": {v}, "b": 2}}"#);
            assert_eq!(member(&doc, "a"), Some(v.as_str()), "{n} levels");
            assert_eq!(member(&doc, "b"), Some("2"), "{n} levels");
            let list = format!("[{v}, 3]");
            assert_eq!((element(&list, 1), element(&list, -2), array_len(&list)), (Some("3"), Some(v.as_str()), Some(2)), "{n} levels");
            assert_eq!(kind(&doc).unwrap(), "object", "{n} levels");
        }
        assert_eq!(member(r#"{"a": [[1], "b": 2}"#, "b"), None, "text that isn't JSON where a value is passed over");
    }

    #[test]
    fn json_kinds_are_postgres_type_names() {
        assert_eq!(kind("{}").unwrap(), "object");
        assert_eq!(kind("[]").unwrap(), "array");
        assert_eq!(kind(r#""s""#).unwrap(), "string");
        assert_eq!(kind("1.5").unwrap(), "number");
        assert_eq!(kind("-2e3").unwrap(), "number");
        assert_eq!(kind("true").unwrap(), "boolean");
        assert_eq!(kind("false").unwrap(), "boolean");
        assert_eq!(kind("null").unwrap(), "null");
        assert_eq!(kind(" [1] ").unwrap(), "array", "spaces around the one value are fine (Postgres: array)");
        for bad in ["", "[1,", "1 2", "not json"] {
            assert_eq!(code(&kind(bad).unwrap_err()), "22P02", "{bad:?} is not one JSON value");
        }
    }

    #[test]
    fn array_length_counts_elements_and_refuses_the_rest_as_postgres_does() {
        assert_eq!(length_of("[]").unwrap(), 0);
        assert_eq!(length_of("[1,[2,3]]").unwrap(), 2, "a nested array is one element");
        assert_eq!(length_of(" [1, 2] ").unwrap(), 2);
        let object = length_of(r#"{"a":1}"#).unwrap_err();
        assert_eq!(code(&object), "22023");
        assert_eq!(object.to_string(), "cannot get array length of a non-array");
        let scalar = length_of("null").unwrap_err();
        assert_eq!(code(&scalar), "22023");
        assert_eq!(scalar.to_string(), "cannot get array length of a scalar", "a JSON null is a scalar");
        assert_eq!(code(&length_of("[").unwrap_err()), "22P02", "text that isn't JSON is refused as JSON text");
    }

    /// JSON's four spaces in front of a document, or after it, change no answer: the count, the kind and the walks
    /// are those of the document without them (`opened` passes over the spaces before the bracket).
    #[test]
    fn spaces_around_a_document_change_no_answer() {
        for doc in [" [1, 2]", "\t[1, 2]", "\n[1, 2]", "\r\n \t[1, 2]", "[1, 2] ", " [1, 2]\n\t\r "] {
            assert_eq!(length_of(doc).unwrap(), 2, "{doc:?}");
            assert_eq!(array_len(doc), Some(2), "{doc:?}");
            assert_eq!(kind(doc).unwrap(), "array", "{doc:?}");
        }
        assert_eq!(length_of(" []").unwrap(), 0);
        assert_eq!(length_of(" [[1], {\"a\": [2]}]").unwrap(), 2);
        assert_eq!(array_len(" {}"), None, "an object is no array");
        assert_eq!(kind(" \t{\"a\":1}\n").unwrap(), "object");
    }

    #[test]
    fn opened_stands_at_the_container_past_spaces_or_says_none() {
        assert!(opened(" [1]", Peek::Array).is_some());
        assert!(opened("\n\t{}", Peek::Object).is_some());
        assert!(opened(" {}", Peek::Array).is_none(), "an object is not the array asked for");
        assert!(opened("1", Peek::Array).is_none());
        assert!(opened("  ", Peek::Object).is_none(), "spaces are no document");
    }

    /// `->` and `#>` (and their `_text` forms, `->>` and `#>>`) walk a document with JSON's spaces around it, and answer
    /// each value as written, as they do without the spaces.
    #[test]
    fn the_walks_pass_over_spaces_around_the_document() {
        let bare = r#"{"a": {"b": [1, "x"]}}"#;
        for doc in [" {\"a\": {\"b\": [1, \"x\"]}}", "\t{\"a\": {\"b\": [1, \"x\"]}}\n", "\r\n{\"a\": {\"b\": [1, \"x\"]}} "] {
            assert_eq!(find(doc, &[Step::Key("a")]), find(bare, &[Step::Key("a")]), "{doc:?}");
            assert_eq!(find(doc, &[Step::Key("a"), Step::Key("b"), Step::Index(1)]), Some("\"x\""), "{doc:?}");
            assert_eq!(find(doc, &[Step::Key("a"), Step::Key("b"), Step::Index(-2)]), Some("1"), "{doc:?}");
            assert_eq!(find(doc, &[Step::Key("a"), Step::Path("b"), Step::Path("0")]), Some("1"), "{doc:?}");
        }
        assert_eq!(find(" [1, [2, 3]]", &[Step::Index(1), Step::Index(0)]), Some("2"));
        assert_eq!(find(" [1, [2, 3]]", &[Step::Index(7)]), None, "past the end is NULL");
        assert_eq!(extract_of("json_extract_path", Some("\t[1, [2, 3]]"), &[Some("1"), Some("0")], false, false).unwrap().as_deref(), Some("2"));
        assert_eq!(extract_of("json_extract_path_text", Some(" {\"a\": \"x\"}\n"), &[Some("a")], true, false).unwrap().as_deref(), Some("x"));
        assert_eq!(extract_of("json_extract_path", Some(" {\"a\": \"x\"}\n"), &[Some("a")], false, false).unwrap().as_deref(), Some("\"x\""));
        assert_eq!(extract_of("jsonb_extract_path", Some("\n{\"b\":1,\"a\":{\"y\":2,\"x\":1}}"), &[Some("a")], false, true).unwrap().as_deref(), Some(r#"{"x": 1, "y": 2}"#));
    }

    #[test]
    fn typeof_and_array_length_answer_null_for_a_null_document() {
        let docs: ArrayRef = Arc::new(StringArray::from(vec![Some("[1]"), None]));
        let kinds = type_of(&[docs.clone()], 2).unwrap();
        assert_eq!(kinds.as_string::<i32>().iter().collect::<Vec<_>>(), vec![Some("array"), None]);
        let lengths = array_length(&[docs], 2).unwrap();
        let lengths = lengths.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(lengths.iter().collect::<Vec<_>>(), vec![Some(1), None]);
    }

    #[test]
    fn extract_path_walks_keys_and_indexes_as_postgres_does() {
        let doc = r#"{"a":{"b":[1,2]}}"#;
        assert_eq!(extract_of("json_extract_path", Some(doc), &[Some("a"), Some("b")], false, false).unwrap().as_deref(), Some("[1,2]"));
        assert_eq!(extract_of("jsonb_extract_path", Some(doc), &[Some("a"), Some("b"), Some("1")], false, true).unwrap().as_deref(), Some("2"));
        assert_eq!(extract_of("jsonb_extract_path", Some(r#"{"a":[1,2]}"#), &[Some("a"), Some("-1")], false, true).unwrap().as_deref(), Some("2"), "a negative index counts from the end");
        assert_eq!(extract_of("json_extract_path", Some(r#"{"a":1}"#), &[Some("z")], false, false).unwrap(), None, "a missing path is NULL");
        assert_eq!(extract_of("json_extract_path", Some(r#"{"a":1}"#), &[Some("a"), Some("b")], false, false).unwrap(), None, "a path into a scalar is NULL");
        assert_eq!(extract_of("json_extract_path", Some("[\"a\"]"), &[Some("0")], false, false).unwrap().as_deref(), Some(r#""a""#));
        assert_eq!(extract_of("json_extract_path", Some(doc), &[Some("a"), None], false, false).unwrap(), None, "a NULL key makes the answer NULL");
        assert_eq!(extract_of("json_extract_path", None, &[Some("a")], false, false).unwrap(), None, "a NULL document is NULL");
    }

    #[test]
    fn extract_path_answers_json_as_written_and_jsonb_as_jsonb_prints_it() {
        let loose = r#"{"a": 1.0 , "b" :  {"x" : 1 }}"#;
        assert_eq!(extract_of("json_extract_path", Some(loose), &[Some("b")], false, false).unwrap().as_deref(), Some(r#"{"x" : 1 }"#));
        let docb = r#"{"b":1,"a":{"y":2,"x":1}}"#;
        assert_eq!(extract_of("jsonb_extract_path", Some(docb), &[Some("a")], false, true).unwrap().as_deref(), Some(r#"{"x": 1, "y": 2}"#));
        assert_eq!(extract_of("jsonb_extract_path", Some(r#"{"a":"é"}"#), &[Some("a")], false, true).unwrap().as_deref(), Some("\"é\""));
        assert_eq!(extract_of("json_extract_path", Some(r#"{"a":"é"}"#), &[Some("a")], false, false).unwrap().as_deref(), Some(r#""é""#));
        assert_eq!(extract_of("jsonb_extract_path", Some(r#"{"a":1,"a":2}"#), &[Some("a")], false, true).unwrap().as_deref(), Some("2"), "a duplicate key: the last wins");
    }

    #[test]
    fn extract_path_text_unquotes_strings_and_keeps_numbers_as_written() {
        assert_eq!(extract_of("json_extract_path_text", Some(r#"{"a":"x\"y"}"#), &[Some("a")], true, false).unwrap().as_deref(), Some("x\"y"));
        assert_eq!(extract_of("json_extract_path_text", Some(r#"{"a":null}"#), &[Some("a")], true, false).unwrap(), None, "a JSON null is NULL");
        assert_eq!(extract_of("json_extract_path_text", Some(r#"{"a":1.0}"#), &[Some("a")], true, false).unwrap().as_deref(), Some("1.0"));
        assert_eq!(extract_of("jsonb_extract_path_text", Some(r#"{"a":1.50}"#), &[Some("a")], true, true).unwrap().as_deref(), Some("1.50"));
        assert_eq!(extract_of("jsonb_extract_path_text", Some(r#"{"a":""}"#), &[Some("a")], true, true).unwrap().as_deref(), Some(""), "an empty string is not NULL");
        assert_eq!(extract_of("jsonb_extract_path_text", Some(r#"{"a":{"b":true}}"#), &[Some("a"), Some("b")], true, true).unwrap().as_deref(), Some("true"));
        assert_eq!(extract_of("jsonb_extract_path_text", Some(r#"{"a":{"b":[1]}}"#), &[Some("a")], true, true).unwrap().as_deref(), Some(r#"{"b": [1]}"#));
    }

    #[test]
    fn extract_path_with_no_keys_is_refused_as_postgres_refuses_it() {
        let e = extract_of("json_extract_path", Some("{}"), &[], false, false).unwrap_err();
        assert_eq!(code(&e), "42883");
        assert_eq!(e.to_string(), "function json_extract_path(unknown) does not exist");
        let t = extract_of("jsonb_extract_path_text", Some("{}"), &[], true, true).unwrap_err();
        assert_eq!(code(&t), "42883");
        assert_eq!(t.to_string(), "function jsonb_extract_path_text(unknown) does not exist");
    }

    #[test]
    fn text_of_a_value_is_unquoted_or_as_written_or_as_jsonb_prints_it() {
        assert_eq!(text_of("null", false).unwrap(), None);
        assert_eq!(text_of(r#""x\"y""#, false).unwrap(), Some("x\"y".to_string()));
        assert_eq!(text_of("1.0", false).unwrap(), Some("1.0".to_string()));
        assert_eq!(text_of(r#"{"b":1,"a":2}"#, true).unwrap(), Some(r#"{"a": 2, "b": 1}"#.to_string()));
        assert_eq!(text_of(r#"{"b":1,"a":2}"#, false).unwrap(), Some(r#"{"b":1,"a":2}"#.to_string()));
    }

    /// E2, one path spelling: a document's `doc['k']`, `doc[0]` and `doc.k.j` are `->`'s steps, so a path reads on JSON
    /// as it does on a STRUCT, a MAP and a LIST, whose steps stay DataFusion's. JSON counts an index from 0 (jsonb's
    /// subscripts, `->`), a LIST from 1 (Postgres's arrays, DuckDB's lists).
    #[tokio::test]
    async fn one_path_spelling_reads_every_kind() {
        let ctx = planned(SessionContext::new());
        let from = r#"FROM (SELECT pondra_as_json('{"k": {"j": [1, 2]}, "a": 5}') AS j, pondra_as_jsonb('{"k": 7}') AS v,
            named_struct('k', named_struct('j', [1, 2]), 'a', 5) AS s, map(['a'], [5]) AS m, [10, 20] AS l,
            '{"a": 5}' AS x) AS t"#;
        let answer = |path: &str| {
            let (ctx, sql) = (ctx.clone(), format!("SELECT {path} {from}"));
            async move {
                let df = ctx.sql(&sql).await.map_err(|e| e.to_string())?;
                let mark = df.schema().field(0).metadata().get(MARK).cloned();
                let batches = df.collect().await.map_err(|e| e.to_string())?;
                let text = datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap();
                Ok::<_, String>((text, mark))
            }
        };
        let json = |s: &str| (s.to_string(), Some("json".to_string()));
        for (path, want) in [("j['a']", "5"), ("j.a", "5"), ("t.j.a", "5"), ("j['k']['j'][0]", "1"), ("j.k.j", "[1, 2]"), ("j.k['j'][1]", "2"), ("j['k']['j'][-1]", "2")] {
            assert_eq!(answer(path).await, Ok(json(want)), "{path}");
        }
        assert_eq!(answer("v['k']").await, Ok(("7".into(), Some("jsonb".into()))), "a jsonb document's step is jsonb");
        assert_eq!(answer("v.k").await, answer("v -> 'k'").await);
        for path in ["j['b']", "j.k.j[2]", "j['k']['0']"] {
            assert_eq!(answer(path).await.map(|(t, _)| t), Ok(String::new()), "{path}: NULL, as `->` answers where nothing is");
        }
        for (path, want) in [("s['a']", "5"), ("s.a", "5"), ("t.s.a", "5"), ("s.k.j[1]", "1"), ("s['k']['j'][2]", "2"), ("m['a']", "5"), ("l[1]", "10"), ("l[2]", "20")] {
            assert_eq!(answer(path).await.map(|(t, m)| (t, m.is_none())), Ok((want.to_string(), true)), "{path}: DataFusion's, typed");
        }
        let slice = answer("j[0:1]").await.unwrap_err();
        assert!(slice.contains("jsonb subscript does not support slices"), "{slice}");
        let text = answer("x['a']").await.unwrap_err();
        assert!(text.contains("is not Struct, Map, or Null"), "text that isn't marked JSON keeps DataFusion's refusal: {text}");
    }
}
