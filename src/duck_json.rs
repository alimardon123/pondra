//! DuckDB's JSON functions under their names: `json`, `json_valid`, `json_type`, `json_exists`, the makers `json_object`,
//! `json_array`, `json_quote` and `array_to_json`, the aggregates `json_group_array` and `json_group_object`, the changes
//! `json_merge_patch`, `json_deep_merge`, `json_normalize`, `json_pretty`, `json_set`, `json_insert`, `json_replace` and
//! `json_remove`, `json_structure`, and `from_json` and `json_transform`, which read a document as a structure's types
//! (their `_strict` forms refuse what the others answer NULL for; `json_group_structure` is `dialect_fns`' rewrite).
//! The text is DuckDB's: compact, a key in the order it has, a NULL in gives a NULL out (`json_array` and
//! `json_group_array` keep a NULL as `null`). A document is read and refused as `pg_json` reads it; a value is written
//! as DuckDB writes it (`column`). Numbers are serde_json's, so a double of very large or very small size is written in
//! another notation than DuckDB's.
use crate::pg_functions::{function, marked, text_arg, texts_out};
use crate::friendly::PathStep;
use crate::pg_json::{checked, is_json, is_text, json_refusal, path_rows, pointer_index};
use crate::duck_lists::items_of;
use crate::pg_text::array_literal;
use crate::pg_json_edit::position;
use crate::pg_json_sets::{list_of, texts_array};
use crate::pg_json_make::{as_text, fail, is_json_field, is_null_at, jsonb_text, make, refuse, text_at, Arg};
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, GenericListArray, Int32Array, OffsetSizeTrait, UInt32Array};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type, TimeUnit, UInt64Type};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::scalar::ScalarStructBuilder;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{lit, Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use serde::Serialize;
use serde_json::{Map, Value};
use std::sync::Arc;

/// The functions and aggregates of this module, in a session (`pg_json::register` calls it, after its own).
pub fn register(ctx: &SessionContext) {
    let one = || Signature::any(1, Volatility::Immutable);
    let two = || Signature::any(2, Volatility::Immutable);
    let three = || Signature::any(3, Volatility::Immutable);
    let any = || Signature::variadic_any(Volatility::Immutable);
    let either = Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable);
    let functions = vec![
        marked("json", one(), utf8, Some("json"), |a, _| each_doc(a, |s| Ok(text(&read(s)?)))),
        function("json_valid", one(), boolean, |a, _| Ok(Arc::new(BooleanArray::from(text_arg(&a[0])?.iter().map(|d| d.as_deref().map(is_json)).collect::<Vec<_>>())))),
        function("json_type", either.clone(), |t| each_path(t, DataType::Utf8), |a, n| over_paths(a, n, type_of)),
        function("json_array_length", either, |t| each_path(t, DataType::Int32), |a, n| over_paths(a, n, length)),
        function("json_exists", two(), |t| each_path(t, DataType::Boolean), |a, n| over_paths(a, n, there)),
        make("json_object", any(), "json", object_of),
        make("jsonb_object", Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable), "jsonb", jsonb_object_of),
        make("json_array", any(), "json", array_of),
        quote(),
        marked("json_merge_patch", any(), utf8, Some("json"), |a, _| fold(a, patch)),
        marked("json_deep_merge", any(), utf8, Some("json"), |a, _| fold(a, deep)),
        marked("json_normalize", one(), utf8, Some("json"), |a, _| each_doc(a, |s| Ok(text(&sorted(read(s)?))))),
        function("json_pretty", one(), utf8, |a, _| each_doc(a, |s| Ok(pretty(&read(s)?)))),
        marked("json_set", three(), utf8, Some("json"), |a, n| edit(a, n, Mode::Set)),
        marked("json_insert", three(), utf8, Some("json"), |a, n| edit(a, n, Mode::Insert)),
        marked("json_replace", three(), utf8, Some("json"), |a, n| edit(a, n, Mode::Replace)),
        marked("json_remove", two(), utf8, Some("json"), |a, n| remove(a, n)),
        marked("json_structure", one(), utf8, Some("json"), |a, _| each_doc(a, |s| Ok(text(&named(&shape(&read(s)?)))))),
    ];
    for f in functions {
        ctx.register_udf(f);
    }
    for (name, strict) in [("from_json", false), ("json_transform", false), ("from_json_strict", true), ("json_transform_strict", true)] {
        ctx.register_udf(ScalarUDF::new_from_impl(Transform { name, strict, signature: two() }));
    }
    ctx.register_udaf(AggregateUDF::new_from_impl(Group { object: false, signature: one() }));
    ctx.register_udaf(AggregateUDF::new_from_impl(Group { object: true, signature: two() }));
}

fn utf8(_: &[DataType]) -> DataType { DataType::Utf8 }

fn boolean(_: &[DataType]) -> DataType { DataType::Boolean }

/// A document as JSON: Postgres's refusal for text that isn't (22P02, or 54001 past its depth), else the value. serde_json
/// reads up to 128 levels, so a deeper document is refused here too.
fn read(s: &str) -> Result<Value> {
    checked(s).map_err(fail)?;
    serde_json::from_str(s).map_err(|_| refuse("22P02", json_refusal(s)))
}

/// A value as compact JSON text, as DuckDB writes it.
fn text(v: &Value) -> String { serde_json::to_string(v).unwrap_or_default() }

/// A value as DuckDB's `json_pretty` writes it: four spaces to a level.
fn pretty(v: &Value) -> String {
    let mut out = Vec::new();
    v.serialize(&mut serde_json::Serializer::with_formatter(&mut out, serde_json::ser::PrettyFormatter::with_indent(b"    "))).ok();
    String::from_utf8(out).unwrap_or_default()
}

/// `f` of each row's document, NULL where the row is.
fn each_doc(a: &[ArrayRef], f: impl Fn(&str) -> Result<String>) -> Result<ArrayRef> {
    let docs = text_arg(&a[0])?;
    Ok(texts_out(docs.iter().map(|d| d.as_deref().map(&f).transpose()).collect::<Result<Vec<_>>>()?))
}

/// A column's values as JSON, each as DuckDB writes it: a DATE as `2020-01-02`, a TIMESTAMP with a space, a DOUBLE with its
/// `.0`, a DECIMAL as the number it is, a struct as an object, a list as an array. A text is read as JSON where `json` says.
fn column(a: &ArrayRef, json: bool) -> Result<Vec<Value>> {
    if json {
        let texts = as_text(a)?;
        return each(a, |i| read(text_at(&texts, i)));
    }
    match a.data_type() {
        DataType::Boolean => each(a, |i| Ok(a.as_boolean().value(i).into())),
        DataType::UInt64 => each(a, |i| Ok(a.as_primitive::<UInt64Type>().value(i).into())),
        DataType::Float32 => each(a, |i| Ok(float(a.as_primitive::<Float32Type>().value(i).to_string().parse().unwrap_or(f64::NAN)))),
        DataType::Float64 => each(a, |i| Ok(float(a.as_primitive::<Float64Type>().value(i)))),
        DataType::Decimal128(..) => each(a, |i| Ok(number_text(&a.as_primitive::<Decimal128Type>().value_as_string(i)))),
        DataType::Date32 | DataType::Timestamp(..) => {
            let plain = if a.data_type() == &DataType::Date32 { a.clone() } else { cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))? };
            each(a, |i| Ok(crate::moment_text::one(&plain, i)?.map_or(Value::Null, Value::String)))
        }
        DataType::List(_) => lists(a.as_list::<i32>()),
        DataType::LargeList(_) => lists(a.as_list::<i64>()),
        DataType::Struct(_) => {
            let s = a.as_struct();
            let cols = s.columns().iter().zip(s.fields().iter()).map(|(c, f)| column(c, is_json_field(f))).collect::<Result<Vec<_>>>()?;
            each(a, |i| Ok(Value::Object(s.fields().iter().zip(&cols).map(|(f, c)| (f.name().clone(), c[i].clone())).collect())))
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => {
            let c = cast(a, &DataType::Int64)?;
            each(a, |i| Ok(c.as_primitive::<Int64Type>().value(i).into()))
        }
        t if is_text(t) => each(a, |i| Ok(Value::String(text_at(a, i).to_string()))),
        _ => each(a, |i| Ok(Value::String(array_value_to_string(a, i)?))),
    }
}

/// `f` of each row of `a`, NULL where the row is.
fn each(a: &ArrayRef, f: impl Fn(usize) -> Result<Value>) -> Result<Vec<Value>> {
    (0..a.len()).map(|i| if is_null_at(a, i) { Ok(Value::Null) } else { f(i) }).collect()
}

/// A list column's rows as arrays of their values.
fn lists<O: OffsetSizeTrait>(l: &GenericListArray<O>) -> Result<Vec<Value>> {
    let json = matches!(l.data_type(), DataType::List(f) | DataType::LargeList(f) if is_json_field(f));
    let items = column(l.values(), json)?;
    let at = l.value_offsets();
    Ok((0..l.len()).map(|i| if l.is_null(i) { Value::Null } else { Value::Array(items[at[i].as_usize()..at[i + 1].as_usize()].to_vec()) }).collect())
}

/// A float as JSON: its digits with a `.0` where it is whole (DuckDB's `2.0`), NaN and the infinities as strings.
fn float(x: f64) -> Value { serde_json::Number::from_f64(x).map_or_else(|| Value::String(x.to_string()), Value::Number) }

/// A DECIMAL's text as the number it is (`1.50` as `1.5`).
fn number_text(s: &str) -> Value { serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string())) }

/// `json_object`: Postgres's forms where it has them (one array, or text that is an array literal, read as pairs; or two
/// arrays of keys and values), else DuckDB's pairs `json_object(k, v, …)` for an even count of arguments.
fn object_of(a: &[Arg], n: usize) -> Result<ArrayRef> {
    match a {
        [one] => one_array(one, n),
        [k, v] if arrayish(k.values.data_type()) && arrayish(v.values.data_type()) => two_arrays(&k.values, &v.values, n),
        _ if a.len() % 2 == 1 => Err(refuse("22023", "json_object() requires an even number of arguments")),
        _ => scalar_pairs(a, n),
    }
}

/// DuckDB's `json_object(k, v, …)`: the pairs as an object, in the order given; a NULL key is refused.
fn scalar_pairs(a: &[Arg], n: usize) -> Result<ArrayRef> {
    let keys = a.chunks(2).map(|p| text_arg(&p[0].values)).collect::<Result<Vec<_>>>()?;
    let values = a.chunks(2).map(|p| column(&p[1].values, p[1].json)).collect::<Result<Vec<_>>>()?;
    let answers = (0..n).map(|i| -> Result<Option<String>> {
        let mut out = Map::new();
        for (k, v) in keys.iter().zip(&values) {
            let key = k[i].clone().ok_or_else(|| refuse("22004", "json_object() keys cannot be NULL"))?;
            out.insert(key, v[i].clone());
        }
        Ok(Some(text(&Value::Object(out))))
    });
    Ok(texts_out(answers.collect::<Result<Vec<_>>>()?))
}

/// A Postgres array's items: one row (`{a,1}`), or a two-dimensional array's rows (`{{a,1},{b,2}}`).
enum Items {
    Flat(Vec<Option<String>>),
    Grid(Vec<Vec<Option<String>>>),
}

/// Whether a type is a list, or the untyped NULL that a list argument may be.
fn arrayish(t: &DataType) -> bool { t.is_null() || is_list(t) }

fn is_list(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) }

/// Postgres's `json_object(array)`: each row's array, a list or text that is an array literal, read as pairs.
fn one_array(arg: &Arg, n: usize) -> Result<ArrayRef> {
    let a = &arg.values;
    let rows: Vec<Option<Items>> = match a.data_type() {
        DataType::Null => (0..n).map(|_| None).collect(),
        t if is_list(t) => (0..n).map(|i| if a.is_null(i) { Ok(None) } else { list_items(a, i).map(Some) }).collect::<Result<_>>()?,
        t if is_text(t) => text_arg(a)?.iter().map(|v| v.as_deref().map(literal_items).transpose()).collect::<Result<_>>()?,
        t => return Err(refuse("42883", format!("json_object() takes an array, not {t}"))),
    };
    let answers = rows.into_iter().map(|r| r.map(|items| -> Result<String> { Ok(object_text(&pairs_of(items)?)) }).transpose()).collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// Postgres's `json_object(keys, values)`: two arrays, each row's keys with its values in order; NULL where either is.
fn two_arrays(keys: &ArrayRef, values: &ArrayRef, n: usize) -> Result<ArrayRef> {
    let answers = (0..n)
        .map(|i| -> Result<Option<String>> {
            if is_null_at(keys, i) || is_null_at(values, i) {
                return Ok(None);
            }
            let (k, v) = (flat_row(keys, i)?, flat_row(values, i)?);
            if k.len() != v.len() {
                return Err(refuse("2202E", "mismatched array dimensions"));
            }
            Ok(Some(object_text(&keyed(k.into_iter().zip(v).collect())?)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// Postgres's `jsonb_object(text[])` and `jsonb_object(keys text[], values text[])`: `json_object`'s readers of the arrays, each
/// answer as jsonb's text (sorted keys, the last of a repeated key). Any other arguments are refused (42883), as Postgres
/// refuses `jsonb_object('a', 1)`.
fn jsonb_object_of(a: &[Arg], n: usize) -> Result<ArrayRef> {
    let objects = match a {
        [one] if arrayish(one.values.data_type()) || is_text(one.values.data_type()) => one_array(one, n)?,
        [k, v] if arrayish(k.values.data_type()) && arrayish(v.values.data_type()) => two_arrays(&k.values, &v.values, n)?,
        _ => {
            let types: Vec<String> = a.iter().map(|x| x.values.data_type().to_string()).collect();
            return Err(refuse("42883", format!("function jsonb_object({}) does not exist", types.join(", "))));
        }
    };
    let answers = text_arg(&objects)?.iter().map(|o| o.as_deref().map(jsonb_text).transpose()).collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// The pairs of an array's items, in order: a flat array's taken two at a time, a two-dimensional one's rows (each two long).
fn pairs_of(items: Items) -> Result<Vec<(String, Option<String>)>> {
    match items {
        Items::Flat(items) => {
            if items.len() % 2 == 1 {
                return Err(refuse("2202E", "array must have even number of elements"));
            }
            keyed(items.chunks_exact(2).map(|p| (p[0].clone(), p[1].clone())).collect())
        }
        Items::Grid(rows) => {
            if rows.iter().any(|r| r.len() != 2) {
                return Err(refuse("2202E", "array must have two columns"));
            }
            keyed(rows.into_iter().map(|r| (r[0].clone(), r[1].clone())).collect())
        }
    }
}

/// Each pair with its key as text, a NULL key refused.
fn keyed(pairs: Vec<(Option<String>, Option<String>)>) -> Result<Vec<(String, Option<String>)>> {
    pairs
        .into_iter()
        .map(|(k, v)| -> Result<(String, Option<String>)> { Ok((k.ok_or_else(|| refuse("22004", "null value not allowed for object key"))?, v)) })
        .collect()
}

/// Postgres's json_object text: `{"a" : "1", "b" : null}`, each key and each value a JSON string, a NULL value `null`.
fn object_text(pairs: &[(String, Option<String>)]) -> String {
    let members: Vec<String> = pairs.iter().map(|(k, v)| format!("{} : {}", quoted(k), v.as_deref().map_or_else(|| "null".to_string(), quoted))).collect();
    format!("{{{}}}", members.join(", "))
}

/// A string as JSON writes it, escaped as Postgres's escape_json does (`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`, other
/// control characters as `\u00XX`, which serde_json writes too).
fn quoted(s: &str) -> String { serde_json::to_string(s).unwrap_or_default() }

/// A list row's items as text: a flat list's, or for a list of lists each inner list's as a row.
fn list_items(a: &ArrayRef, row: usize) -> Result<Items> {
    let items = items_of(a, row);
    if is_list(items.data_type()) {
        Ok(Items::Grid((0..items.len()).map(|j| strings(&items_of(&items, j))).collect::<Result<_>>()?))
    } else {
        Ok(Items::Flat(strings(&items)?))
    }
}

/// One row of an array argument of two arrays: its items as text, a two-dimensional one refused (2202E) as Postgres does.
fn flat_row(a: &ArrayRef, row: usize) -> Result<Vec<Option<String>>> {
    let items = items_of(a, row);
    if is_list(items.data_type()) {
        return Err(refuse("2202E", "wrong number of array subscripts"));
    }
    strings(&items)
}

/// An array's values as text (each cast to Utf8), a NULL value as None.
fn strings(a: &ArrayRef) -> Result<Vec<Option<String>>> {
    let texts = cast(a, &DataType::Utf8)?;
    Ok(texts.as_string::<i32>().iter().map(|s| s.map(String::from)).collect())
}

/// Text that is a Postgres array literal, read as its items: `{a,1,b,2}`, or `{{a,1},{b,2}}` (two-dimensional). A third
/// level is refused (2202E) and any other malformed text is 22P02, as Postgres answers them.
fn literal_items(s: &str) -> Result<Items> {
    let malformed = || refuse("22P02", format!("malformed array literal: \"{s}\""));
    let t = s.trim();
    let inner = t.strip_prefix('{').and_then(|b| b.strip_suffix('}')).ok_or_else(malformed)?.trim();
    if !inner.starts_with('{') {
        return Ok(Items::Flat(array_literal(t).map_err(fail)?));
    }
    let mut grid = Vec::new();
    for row in rows_of(inner).ok_or_else(malformed)? {
        if row[1..row.len() - 1].trim_start().starts_with('{') {
            return Err(refuse("2202E", "wrong number of array subscripts"));
        }
        grid.push(array_literal(row).map_err(fail)?);
    }
    if grid.iter().any(|r| r.len() != grid[0].len()) {
        return Err(malformed());
    }
    Ok(Items::Grid(grid))
}

/// The rows of a two-dimensional array literal's body (`{a,1},{b,2}`), each with its braces; None where they don't come so.
fn rows_of(body: &str) -> Option<Vec<&str>> {
    let mut rows = Vec::new();
    let mut rest = body;
    loop {
        if !rest.starts_with('{') {
            return None;
        }
        let end = close_of(rest)?;
        rows.push(&rest[..end]);
        rest = rest[end..].trim_start();
        if rest.is_empty() {
            return Some(rows);
        }
        rest = rest.strip_prefix(',')?.trim_start();
    }
}

/// The byte just past the `}` that closes the `{` at the start of `s`: a quoted item's braces don't count, and `\` escapes
/// inside quotes.
fn close_of(s: &str) -> Option<usize> {
    let (mut depth, mut in_quote, mut escaped) = (0i32, false, false);
    for (i, c) in s.char_indices() {
        if in_quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_quote = false;
            }
        } else if c == '"' {
            in_quote = true;
        } else if c == '{' {
            depth += 1;
        } else if c == '}' {
            depth -= 1;
            if depth == 0 {
                return Some(i + 1);
            }
        }
    }
    None
}

/// `json_array(…)`: the arguments as an array, in the order given (a NULL is `null`).
fn array_of(a: &[Arg], n: usize) -> Result<ArrayRef> {
    let cols = a.iter().map(|x| column(&x.values, x.json)).collect::<Result<Vec<_>>>()?;
    Ok(texts_out((0..n).map(|i| Some(text(&Value::Array(cols.iter().map(|c| c[i].clone()).collect())))).collect::<Vec<_>>()))
}

/// `json_quote(x)`: the value as JSON text, NULL for a NULL.
pub(crate) fn quote() -> ScalarUDF { make("json_quote", Signature::any(1, Volatility::Immutable), "json", quote_of) }

fn quote_of(a: &[Arg], _: usize) -> Result<ArrayRef> {
    let values = column(&a[0].values, a[0].json)?;
    Ok(texts_out(values.iter().map(|v| (!v.is_null()).then(|| text(v)))))
}

/// The type of a value as `json_type` names it.
fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Object(_) => "OBJECT",
        Value::Array(_) => "ARRAY",
        Value::String(_) => "VARCHAR",
        Value::Bool(_) => "BOOLEAN",
        Value::Null => "NULL",
        Value::Number(n) if n.is_u64() => "UBIGINT",
        Value::Number(n) if n.is_i64() => "BIGINT",
        Value::Number(_) => "DOUBLE",
    }
}

/// The object's key a step names, None for an array's place.
fn member(step: &PathStep) -> Option<&str> {
    match step {
        PathStep::Key(k) | PathStep::Digits(k) => Some(k),
        PathStep::Index(_) | PathStep::End => None,
    }
}

/// The place a step names in an array of `len` elements (negative from its end, `len` for the one past it), None for a key.
fn place(step: &PathStep, len: usize) -> Option<i64> {
    match step {
        PathStep::Index(i) => Some(*i),
        PathStep::End => Some(len as i64),
        PathStep::Digits(d) if d == "-" => Some(len as i64),
        PathStep::Digits(d) => pointer_index(d),
        PathStep::Key(_) => None,
    }
}

/// What the steps reach in `doc`, None where they reach nothing.
fn find<'a>(doc: &'a Value, steps: &[PathStep]) -> Option<&'a Value> {
    steps.iter().try_fold(doc, |cur, step| match cur {
        Value::Object(m) => m.get(member(step)?),
        Value::Array(a) => a.get(position(a.len(), place(step, a.len())?)?),
        _ => None,
    })
}

/// What each row's path reaches in its document (`f` gets it, None where it reaches nothing); None where the row is NULL.
/// With no path it is the document itself.
fn reached<T>(a: &[ArrayRef], n: usize, f: impl Fn(Option<&Value>) -> Option<T>) -> Result<Vec<Option<T>>> {
    let docs = text_arg(&a[0])?;
    let (paths, rows) = match a.get(1) {
        Some(p) => path_rows(p, n).map_err(fail)?,
        None => (vec![vec![]], vec![Some(0); docs.len()]),
    };
    docs.iter()
        .zip(&rows)
        .map(|(doc, path)| -> Result<Option<T>> {
            let (Some(doc), Some(path)) = (doc, path) else { return Ok(None) };
            Ok(f(find(&read(doc)?, &paths[*path])))
        })
        .collect()
}

/// What a function of a document and a path answers: `item`, or a list of it beside a list of paths, as in DuckDB.
pub(crate) fn each_path(types: &[DataType], item: DataType) -> DataType {
    match types.get(1) {
        Some(t) if is_list(t) => DataType::new_list(item, true),
        _ => item,
    }
}

/// `f` over each row's document and path. Beside a list of paths, over each of them: a list of the answers, NULL where the
/// document or the list is.
fn over_paths(a: &[ArrayRef], n: usize, f: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef>) -> Result<ArrayRef> {
    let Some(paths) = a.get(1).filter(|p| is_list(p.data_type())) else { return f(a, n) };
    let paths = cast(paths, &DataType::new_list(DataType::Utf8, true))?;
    let paths = paths.as_list::<i32>();
    let (mut docs, mut items, mut lengths) = (Vec::new(), Vec::new(), Vec::with_capacity(n));
    for (row, ends) in paths.value_offsets().windows(2).enumerate() {
        let there = (paths.is_valid(row) && a[0].is_valid(row)).then_some(ends[0]..ends[1]);
        lengths.push(there.as_ref().map(|r| r.len()));
        for item in there.into_iter().flatten() {
            docs.push(row as u32);
            items.push(item as u32);
        }
    }
    let of = |values: &ArrayRef, rows: Vec<u32>| take(values, &UInt32Array::from(rows), None);
    let rows = docs.len();
    let answers = f(&[of(&a[0], docs)?, of(paths.values(), items)?], rows)?;
    list_of(Field::new_list_field(answers.data_type().clone(), true), answers, &lengths).map_err(fail)
}

/// `json_type(doc [, path])`.
fn type_of(a: &[ArrayRef], n: usize) -> Result<ArrayRef> { Ok(texts_out(reached(a, n, |v| v.map(|v| type_name(v).to_string()))?)) }

/// `json_exists(doc, path)`.
fn there(a: &[ArrayRef], n: usize) -> Result<ArrayRef> { Ok(Arc::new(BooleanArray::from(reached(a, n, |v| Some(v.is_some()))?))) }

/// `json_array_length`. Over a path it is DuckDB's, for which what is no array has no elements; of a document it is Postgres's,
/// which refuses one that isn't an array.
fn length(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    match a {
        [_] => crate::pg_json::array_length(a, n).map_err(fail),
        _ => Ok(Arc::new(Int32Array::from(reached(a, n, |v| v.map(|v| v.as_array().map_or(0, |items| items.len() as i32)))?))),
    }
}

/// `json_keys(doc [, path])`: the object's keys, in the order it has them; no keys for what is no object, NULL where the path
/// reaches nothing.
pub(crate) fn keys(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let of = |v: &Value| v.as_object().map_or_else(Vec::new, |m| m.keys().cloned().map(Some).collect());
    if let [docs] = a {
        // (from its text: a key that is there twice is told twice, as both databases do)
        let docs = text_arg(docs)?;
        let told = |doc: &str| -> Result<Vec<Option<String>>> {
            match crate::pg_json_sets::members(doc, false).filter(|_| is_json(doc)) {
                Some(members) => Ok(members.into_iter().map(|(key, _)| Some(key)).collect()),
                None => read(doc).map(|v| of(&v)), // (no object, or no JSON: refused)
            }
        };
        return texts_array(&docs.iter().map(|doc| doc.as_deref().map(told).transpose()).collect::<Result<Vec<_>>>()?).map_err(fail);
    }
    over_paths(a, n, |a, n| texts_array(&reached(a, n, |v| v.map(of))?).map_err(fail))
}

/// `json_set`, `json_insert` and `json_replace`: the document with the value at the path, as `mode` says.
#[derive(Clone, Copy)]
enum Mode {
    Set,
    Insert,
    Replace,
}

impl Mode {
    /// Whether a key or index that is there is replaced.
    fn replaces(self) -> bool { !matches!(self, Mode::Insert) }

    /// Whether a key or index that isn't there is added.
    fn adds(self) -> bool { !matches!(self, Mode::Replace) }
}

/// What a missing key or index holds: `value`, or for a path past it, the containers it passes through with `value` at its
/// end (None where the path can't be made).
fn made(rest: &[PathStep], value: &Value, mode: Mode) -> Option<Value> {
    let Some(first) = rest.first() else { return Some(value.clone()) };
    let mut child = match member(first) {
        Some(_) => Value::Object(Map::new()),
        None => Value::Array(Vec::new()),
    };
    put(&mut child, rest, value, mode).then_some(child)
}

/// Writes `value` at `steps` in `target` as `mode` says, true if it changed something. Within an object a missing key is
/// added at its end; within an array an index that is one past its end is appended, and any other missing index is left.
fn put(target: &mut Value, steps: &[PathStep], value: &Value, mode: Mode) -> bool {
    let Some((step, rest)) = steps.split_first() else { return false };
    match target {
        Value::Object(m) => {
            let Some(k) = member(step) else { return false };
            if let Some(child) = m.get_mut(k) {
                if !rest.is_empty() {
                    return put(child, rest, value, mode);
                }
                if mode.replaces() {
                    *child = value.clone();
                }
                return mode.replaces();
            }
            if !mode.adds() {
                return false;
            }
            match made(rest, value, mode) {
                Some(child) => {
                    m.insert(k.to_string(), child);
                    true
                }
                None => false,
            }
        }
        Value::Array(a) => {
            let Some(at) = place(step, a.len()) else { return false };
            if let Some(pos) = position(a.len(), at) {
                let child = &mut a[pos];
                if !rest.is_empty() {
                    return put(child, rest, value, mode);
                }
                if mode.replaces() {
                    *child = value.clone();
                }
                return mode.replaces();
            }
            if at != a.len() as i64 || !mode.adds() {
                return false;
            }
            match made(rest, value, mode) {
                Some(child) => {
                    a.push(child);
                    true
                }
                None => false,
            }
        }
        _ => false,
    }
}

/// `put` at the document's root: `$` is the whole document, replaced by `set` and `replace`.
fn put_doc(doc: &mut Value, steps: &[PathStep], value: &Value, mode: Mode) {
    if steps.is_empty() {
        if mode.replaces() {
            *doc = value.clone();
        }
    } else {
        put(doc, steps, value, mode);
    }
}

/// Removes what `steps` reach in `target`, true if something was there.
fn cut(target: &mut Value, steps: &[PathStep]) -> bool {
    let Some((step, rest)) = steps.split_first() else { return false };
    match target {
        Value::Object(m) => match member(step) {
            Some(k) if rest.is_empty() => m.shift_remove(k).is_some(),
            Some(k) => m.get_mut(k).is_some_and(|child| cut(child, rest)),
            None => false,
        },
        Value::Array(a) => match place(step, a.len()).and_then(|i| position(a.len(), i)) {
            Some(pos) if rest.is_empty() => {
                a.remove(pos);
                true
            }
            Some(pos) => cut(&mut a[pos], rest),
            None => false,
        },
        _ => false,
    }
}

/// `json_set`, `json_insert` and `json_replace` over the rows: NULL where the document, path or value is.
fn edit(a: &[ArrayRef], n: usize, mode: Mode) -> Result<ArrayRef> {
    let (docs, (paths, rows), values) = (text_arg(&a[0])?, path_rows(&a[1], n).map_err(fail)?, text_arg(&a[2])?);
    let answers = (0..docs.len())
        .map(|i| -> Result<Option<String>> {
            let (Some(doc), Some(path), Some(value)) = (&docs[i], rows[i], &values[i]) else { return Ok(None) };
            let (mut doc, value) = (read(doc)?, read(value)?);
            put_doc(&mut doc, &paths[path], &value, mode);
            Ok(Some(text(&doc)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// `json_remove(j, path)`: the document without what the path reaches; NULL for the path `$`.
fn remove(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let (docs, (paths, rows)) = (text_arg(&a[0])?, path_rows(&a[1], n).map_err(fail)?);
    let answers = docs
        .iter()
        .zip(&rows)
        .map(|(doc, path)| -> Result<Option<String>> {
            let (Some(doc), Some(path)) = (doc, path) else { return Ok(None) };
            let (mut doc, steps) = (read(doc)?, &paths[*path]);
            if steps.is_empty() {
                return Ok(None);
            }
            cut(&mut doc, steps);
            Ok(Some(text(&doc)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// The documents of each row folded left to right with `step`, as DuckDB folds a merge: a NULL document makes the answer
/// NULL, and a document after one starts the answer over (so `(a, NULL, b)` is `b`).
fn fold(a: &[ArrayRef], step: fn(Value, Value) -> Value) -> Result<ArrayRef> {
    let docs = a.iter().map(text_arg).collect::<Result<Vec<_>>>()?;
    let answers = (0..a[0].len())
        .map(|i| -> Result<Option<String>> {
            let mut acc: Option<Value> = None;
            for doc in &docs {
                acc = match (acc, doc[i].as_deref()) {
                    (None, Some(s)) => Some(read(s)?),
                    (Some(_), None) | (None, None) => None,
                    (Some(old), Some(s)) => Some(step(old, read(s)?)),
                };
            }
            Ok(acc.as_ref().map(text))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// RFC 7396: an object patch sets its members in the target (a NULL removes one), and any other patch replaces it.
fn patch(target: Value, p: Value) -> Value {
    match p {
        Value::Object(members) => {
            let mut out = match target {
                Value::Object(m) => m,
                _ => Map::new(),
            };
            for (k, v) in members {
                if v.is_null() {
                    out.shift_remove(&k);
                    continue;
                }
                let old = out.get(&k).cloned().unwrap_or(Value::Null);
                out.insert(k, patch(old, v));
            }
            Value::Object(out)
        }
        other => other,
    }
}

/// `json_deep_merge`: an object patch's members merge into the target's objects, where a NULL member is skipped; an object
/// that is not in the target yet, or replaces a non-object, is taken as it is. A member that is set moves to the end of its
/// object, and an array or scalar replaces what it was.
fn deep(target: Value, p: Value) -> Value {
    match p {
        Value::Object(members) => {
            let mut out = match target {
                Value::Object(m) => m,
                _ => Map::new(),
            };
            for (k, v) in members {
                if v.is_null() {
                    continue;
                }
                let new = match out.get(&k).cloned() {
                    Some(old) if old.is_object() && v.is_object() => deep(old, v),
                    _ => v,
                };
                out.shift_remove(&k);
                out.insert(k, new);
            }
            Value::Object(out)
        }
        other => other,
    }
}

/// `json_normalize`: every object's keys in byte order, arrays in their order.
fn sorted(v: Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut members: Vec<(String, Value)> = m.into_iter().collect();
            members.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            Value::Object(members.into_iter().map(|(k, v)| (k, sorted(v))).collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sorted).collect()),
        other => other,
    }
}

/// The structure of a value, as `json_structure` names its types: a type per scalar, a list of its items' merged type,
/// an object of its members' (an empty object is `JSON`).
#[derive(Clone)]
enum Ty {
    Null,
    Json,
    Scalar(&'static str),
    List(Box<Ty>),
    Object(Vec<(String, Ty)>),
}

fn shape(v: &Value) -> Ty {
    match v {
        Value::Null => Ty::Null,
        Value::Bool(_) => Ty::Scalar("BOOLEAN"),
        Value::String(_) => Ty::Scalar("VARCHAR"),
        Value::Number(n) if n.is_u64() => Ty::Scalar("UBIGINT"),
        Value::Number(n) if n.is_i64() => Ty::Scalar("BIGINT"),
        Value::Number(_) => Ty::Scalar("DOUBLE"),
        Value::Array(items) => Ty::List(Box::new(items.iter().map(shape).fold(Ty::Null, merge))),
        Value::Object(m) => Ty::Object(m.iter().map(|(k, v)| (k.clone(), shape(v))).collect()),
    }
}

/// Two types as one: a NULL is the other, numbers join (a DOUBLE, or a HUGEINT for signed and unsigned), lists and objects
/// join their parts, and anything else is `JSON`.
fn merge(a: Ty, b: Ty) -> Ty {
    match (a, b) {
        (Ty::Null, b) => b,
        (a, Ty::Null) => a,
        (Ty::Scalar(x), Ty::Scalar(y)) if x == y => Ty::Scalar(x),
        (Ty::Scalar(x), Ty::Scalar(y)) => match (x, y) {
            ("DOUBLE", "UBIGINT" | "BIGINT" | "HUGEINT") | ("UBIGINT" | "BIGINT" | "HUGEINT", "DOUBLE") => Ty::Scalar("DOUBLE"),
            ("UBIGINT" | "BIGINT" | "HUGEINT", "UBIGINT" | "BIGINT" | "HUGEINT") => Ty::Scalar("HUGEINT"),
            _ => Ty::Json,
        },
        (Ty::Json, _) | (_, Ty::Json) => Ty::Json,
        (Ty::List(x), Ty::List(y)) => Ty::List(Box::new(merge(*x, *y))),
        (Ty::Object(x), Ty::Object(y)) => {
            if x.is_empty() {
                return Ty::Object(y);
            }
            if y.is_empty() {
                return Ty::Object(x);
            }
            let mut out = x;
            for (k, t) in y {
                match out.iter().position(|(name, _)| *name == k) {
                    Some(at) => {
                        let old = std::mem::replace(&mut out[at].1, Ty::Null);
                        out[at].1 = merge(old, t);
                    }
                    None => out.push((k, t)),
                }
            }
            Ty::Object(out)
        }
        _ => Ty::Json,
    }
}

/// A type as `json_structure` writes it: a name, `NULL` or `JSON`, a list of one, or an object of its members.
fn named(t: &Ty) -> Value {
    match t {
        Ty::Null => Value::from("NULL"),
        Ty::Json => Value::from("JSON"),
        Ty::Scalar(s) => Value::from(*s),
        Ty::List(item) => Value::Array(vec![named(item)]),
        Ty::Object(members) if members.is_empty() => Value::from("JSON"),
        Ty::Object(members) => Value::Object(members.iter().map(|(k, t)| (k.clone(), named(t))).collect()),
    }
}

/// `json_group_array(x)` and `json_group_object(k, v)`: the rows as one compact array, or object with a member per row (a
/// key given twice is written twice), NULL over no rows.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Group {
    object: bool,
    signature: Signature,
}

/// Whether `f` is `json_group_array` or `json_group_object`, over its different values alone too (`distinct::Apart`).
pub(crate) fn groups(f: &AggregateUDF) -> bool { f.inner().is::<Group>() || crate::distinct::within(f).is_some_and(groups) }

impl AggregateUDFImpl for Group {
    fn name(&self) -> &str { if self.object { "json_group_object" } else { "json_group_array" } }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // (the value's field says whether its text is JSON)
        let json = is_json_field(&*args.exprs[usize::from(self.object)].return_field(args.schema)?);
        Ok(Box::new(Gathered { object: self.object, json, seen: false, items: Vec::new() }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { Ok(vec![Arc::new(Field::new(format!("{}[json]", args.name), DataType::Utf8, true))]) }
}

/// The rows of a `Group`: each one's key (empty for an array) and value, and whether any row came.
#[derive(Debug)]
struct Gathered {
    object: bool,
    json: bool,
    seen: bool,
    items: Vec<(String, Value)>,
}

impl Accumulator for Gathered {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let keys = if self.object { text_arg(&values[0])? } else { Vec::new() };
        let vals = column(&values[usize::from(self.object)], self.json)?; // (what comes after are the keys of an ORDER BY)
        self.seen |= !vals.is_empty();
        for (i, v) in vals.into_iter().enumerate() {
            let key = match self.object {
                true => keys[i].clone().ok_or_else(null_key)?,
                false => String::new(),
            };
            self.items.push((key, v));
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for state in text_arg(&states[0])?.into_iter().flatten() {
            let Value::Array(pairs) = read(&state)? else { continue };
            self.seen = true;
            for pair in pairs {
                let Value::Array(kv) = pair else { continue };
                let mut kv = kv.into_iter();
                let key = kv.next().and_then(|k| k.as_str().map(str::to_string)).unwrap_or_default();
                self.items.push((key, kv.next().unwrap_or(Value::Null)));
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let pairs: Vec<Value> = self.items.iter().map(|(k, v)| Value::Array(vec![Value::String(k.clone()), v.clone()])).collect();
        Ok(vec![ScalarValue::Utf8(self.seen.then(|| text(&Value::Array(pairs))))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Utf8(self.seen.then(|| members(self.object, self.items.iter().map(|(k, v)| (k.as_str(), v))))))
    }

    fn size(&self) -> usize { size_of::<Self>() + self.items.len() * size_of::<(String, Value)>() }
}

/// The text of a `Group`: an object's members, or an array's items, whose keys aren't read.
fn members<'a>(object: bool, items: impl Iterator<Item = (&'a str, &'a Value)>) -> String {
    let mut out = String::from(if object { "{" } else { "[" });
    for (i, (key, value)) in items.enumerate() {
        if i > 0 {
            out.push(',');
        }
        if object {
            out += &text(&Value::from(key));
            out.push(':');
        }
        out += &text(value);
    }
    out.push(if object { '}' } else { ']' });
    out
}

/// What a `Group` of a list's items gives, the list of an object's being of pairs, `k` and `v`: the call's text where it says
/// an order, which its list is made in (`ordered_aggs::OverLists`). `json`: the values are texts of JSON.
pub(crate) fn of_list(list: Expr, object: bool, json: bool) -> Expr {
    let of = move |a: &[ArrayRef], _: usize| {
        let lists = a[0].as_list::<i32>();
        let (keys, values) = match object {
            true => (text_arg(lists.values().as_struct().column(0))?, lists.values().as_struct().column(1)),
            false => (vec![], lists.values()),
        };
        let values = column(values, a[1].as_boolean().iter().any(|json| json == Some(true)))?;
        let texts = (0..lists.len()).map(|i| {
            let rows = lists.value_offsets()[i] as usize..lists.value_offsets()[i + 1] as usize;
            if lists.is_null(i) {
                return Ok(None);
            }
            if keys.get(rows.clone()).is_some_and(|keys| keys.contains(&None)) {
                return Err(null_key());
            }
            let key = |row: usize| keys.get(row).and_then(Option::as_deref).unwrap_or_default();
            Ok(Some(members(object, rows.map(|row| (key(row), &values[row])))))
        });
        Ok(texts_out(texts.collect::<Result<Vec<_>>>()?))
    };
    function(if object { "pondra_json_group_object" } else { "pondra_json_group_array" }, Signature::any(2, Volatility::Immutable), utf8, of).call(vec![list, lit(json)])
}

fn null_key() -> DataFusionError { refuse("22004", "json_group_object key cannot be NULL") }

/// `from_json(j, structure)` and `json_transform(j, structure)`, one impl under both names: each document read as the types
/// its structure names, which is a text literal read at plan time. Their `_strict` forms refuse a document that lacks a
/// key or holds a value that won't cast, where the others answer NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Transform {
    name: &'static str,
    strict: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Transform {
    fn name(&self) -> &str { self.name }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Err(refuse("22023", format!("{} takes its structure as a literal", self.name))) }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(Some(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)))) = args.scalar_arguments.get(1) else {
            return Err(refuse("22023", format!("{}'s structure is a text literal", self.name)));
        };
        let structure = serde_json::from_str::<Value>(s).map_err(|_| refuse("22023", format!("{}'s structure is not JSON", self.name)))?;
        Ok(Arc::new(field_of(self.name, &structure, self.name)?))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let docs = args.args[0].to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(transform(&docs, args.return_field.as_ref(), self.strict.then_some(self.name))?))
    }
}

/// The field a structure names, under `name`: a type name's type (JSON is text marked as JSON), an object's members as a
/// STRUCT in their order, a one-item array's item as a LIST. Any other structure is refused (22023).
fn field_of(name: &str, v: &Value, func: &str) -> Result<Field> {
    let dt = match v {
        Value::String(t) if t.trim().eq_ignore_ascii_case("JSON") => return Ok(crate::column_types::mark(Field::new(name, DataType::Utf8, true), &crate::pg_column_types::JSON)),
        Value::String(t) => type_named(t).ok_or_else(|| refuse("22023", format!("{func} has no type named {}", t.trim())))?,
        Value::Object(m) if !m.is_empty() => DataType::Struct(m.iter().map(|(k, x)| field_of(k, x, func)).collect::<Result<Vec<_>>>()?.into()),
        // (a list's item carries no JSON mark: `scalar_of` builds the list with `new_list_nullable`, whose item has none)
        Value::Array(items) if items.len() == 1 => DataType::List(Arc::new(field_of("item", &items[0], func)?.with_metadata(Default::default()))),
        _ => return Err(refuse("22023", format!("{func}'s structure is a type name, an object of members or a one-item array"))),
    };
    Ok(Field::new(name, dt, true))
}

/// The type a type name names (any case, a space around it aside), None for any other name.
fn type_named(t: &str) -> Option<DataType> {
    let t = t.trim().to_ascii_uppercase();
    if let Some((p, s)) = t.strip_prefix("DECIMAL(").and_then(|r| r.strip_suffix(')')).and_then(|r| r.split_once(',')) {
        let (p, s) = (p.trim().parse::<u8>().ok()?, s.trim().parse::<i8>().ok()?);
        return ((1..=38).contains(&p) && (0..=p as i8).contains(&s)).then_some(DataType::Decimal128(p, s));
    }
    Some(match t.as_str() {
        "BOOLEAN" => DataType::Boolean,
        "TINYINT" => DataType::Int8,
        "SMALLINT" => DataType::Int16,
        "INTEGER" | "INT" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "UTINYINT" => DataType::UInt8,
        "USMALLINT" => DataType::UInt16,
        "UINTEGER" => DataType::UInt32,
        "UBIGINT" => DataType::UInt64,
        "REAL" => DataType::Float32,
        "FLOAT" | "DOUBLE" => DataType::Float64,
        "VARCHAR" | "TEXT" => DataType::Utf8View,
        "DATE" => DataType::Date32,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, None),
        _ => return None,
    })
}

/// A number rounded half to even, as a whole number (None where it isn't finite).
fn rounded(f: f64) -> Option<i128> { f.is_finite().then(|| f.round_ties_even() as i128) }

/// `v` as a whole number, as DuckDB casts it: a number is itself (a fraction rounds half to even), a text parses (a space
/// around it trimmed, a fraction rounding half away from zero: "2.5" is 3, 2.5 is 2), a boolean is 1 or 0. None for
/// anything else.
fn whole(v: &Value) -> Option<i128> {
    match v {
        Value::Bool(b) => Some(i128::from(*b)),
        Value::Number(n) => n.as_i64().map(i128::from).or_else(|| n.as_u64().map(i128::from)).or_else(|| rounded(n.as_f64()?)),
        Value::String(s) => s.trim().parse().ok().or_else(|| s.trim().parse::<f64>().ok().filter(|f| f.is_finite()).map(|f| f.round() as i128)),
        _ => None,
    }
}

/// `v` as a whole number in `lo..=hi` (None past it: DuckDB's NULL, not a wrap).
fn within(v: &Value, lo: i128, hi: i128) -> Option<i128> { whole(v).filter(|x| (lo..=hi).contains(x)) }

/// `v` as a real number (a boolean is 1 or 0, a text parses).
fn real(v: &Value) -> Option<f64> {
    match v {
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// `v` as a truth: a boolean, a number (not 0), or a text DuckDB casts (`true`, `t`, `yes`, `y`, `1` and their false ones,
/// in any case).
fn truth(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::Number(_) => real(v).map(|x| x != 0.0),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "1" => Some(true),
            "false" | "f" | "no" | "n" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// `v` as a DECIMAL(p, s): the text of the number (or of the text) cast by Pondra's cast, which rounds the digits half
/// away from zero as DuckDB does (1.005 is 1.01). None where it won't go in the type.
fn decimal(v: &Value, p: u8, s: i8) -> Option<ScalarValue> {
    let text = match v {
        Value::Number(n) => n.to_string(),
        Value::String(t) => t.trim().to_string(),
        Value::Bool(b) => u8::from(*b).to_string(),
        _ => return None,
    };
    let cast = crate::casts::into(&ScalarValue::Utf8(Some(text)).to_array().ok()?, &DataType::Decimal128(p, s)).ok()?;
    ScalarValue::try_from_array(&cast, 0).ok()
}

/// A text as a DATE or TIMESTAMP, by Arrow's cast of it (a space around it trimmed); None for a value that isn't text or
/// a text that isn't one of them.
fn from_text(v: &Value, t: &DataType) -> Option<ScalarValue> {
    let Value::String(s) = v else { return None };
    ScalarValue::Utf8(Some(s.trim().to_string())).cast_to(t).ok()
}

/// The value of a leaf field (a type that is neither a STRUCT nor a LIST) as `v` casts to it: None where it won't.
fn leaf(v: &Value, f: &Field) -> Option<ScalarValue> {
    let t = f.data_type();
    Some(match t {
        DataType::Boolean => ScalarValue::Boolean(truth(v)),
        DataType::Int8 => ScalarValue::Int8(within(v, i8::MIN.into(), i8::MAX.into()).map(|x| x as i8)),
        DataType::Int16 => ScalarValue::Int16(within(v, i16::MIN.into(), i16::MAX.into()).map(|x| x as i16)),
        DataType::Int32 => ScalarValue::Int32(within(v, i32::MIN.into(), i32::MAX.into()).map(|x| x as i32)),
        DataType::Int64 => ScalarValue::Int64(within(v, i64::MIN.into(), i64::MAX.into()).map(|x| x as i64)),
        DataType::UInt8 => ScalarValue::UInt8(within(v, 0, u8::MAX.into()).map(|x| x as u8)),
        DataType::UInt16 => ScalarValue::UInt16(within(v, 0, u16::MAX.into()).map(|x| x as u16)),
        DataType::UInt32 => ScalarValue::UInt32(within(v, 0, u32::MAX.into()).map(|x| x as u32)),
        DataType::UInt64 => ScalarValue::UInt64(within(v, 0, u64::MAX.into()).map(|x| x as u64)),
        DataType::Float32 => ScalarValue::Float32(real(v).map(|x| x as f32)),
        DataType::Float64 => ScalarValue::Float64(real(v)),
        DataType::Decimal128(p, s) => return decimal(v, *p, *s),
        DataType::Utf8 if is_json_field(f) => ScalarValue::Utf8(match v {
            Value::Null => None,
            _ => Some(text(v)),
        }),
        DataType::Utf8View => ScalarValue::Utf8View(match v {
            Value::String(s) => Some(s.clone()),
            Value::Null => None,
            _ => Some(text(v)),
        }),
        DataType::Date32 | DataType::Timestamp(..) => return from_text(v, t),
        _ => return None,
    })
}

/// `v` as a value of `f`'s type: NULL where `v` is NULL; a STRUCT of its members, each by its key (a value that isn't an
/// object gives a STRUCT of NULLs); a LIST of its items (NULL where it isn't an array); else the leaf, NULL where it won't go.
/// When `strict` (the `_strict` function's name), each of those NULLs is a refusal instead: a key the document lacks or a
/// shape that isn't the structure's (22023), a value that won't cast (22P02).
fn scalar_of(v: &Value, f: &Field, strict: Option<&str>) -> Result<ScalarValue> {
    let null = Value::Null;
    let wrong = |what: &str| match strict {
        Some(func) => Err(refuse("22023", format!("{func}: expected {what}, got {}", text(v)))),
        None => ScalarValue::try_from(f.data_type()),
    };
    match (f.data_type(), v) {
        (_, Value::Null) => ScalarValue::try_from(f.data_type()),
        (DataType::Struct(_), _) if !v.is_object() && strict.is_some() => wrong("an object"),
        (DataType::Struct(fields), _) => {
            let mut row = ScalarStructBuilder::new();
            for child in fields.iter() {
                let x = match (v.as_object().and_then(|m| m.get(child.name())), strict) {
                    (Some(x), _) => x,
                    (None, Some(func)) => return Err(refuse("22023", format!("{func}: {} has no key \"{}\"", text(v), child.name()))),
                    (None, None) => &null,
                };
                row = row.with_scalar(child.clone(), scalar_of(x, child, strict)?);
            }
            row.build()
        }
        (DataType::List(item), Value::Array(xs)) => {
            let items = xs.iter().map(|x| scalar_of(x, item, strict)).collect::<Result<Vec<_>>>()?;
            Ok(ScalarValue::List(ScalarValue::new_list_nullable(&items, item.data_type())))
        }
        (DataType::List(_), _) => wrong("an array"),
        _ => match (leaf(v, f), strict) {
            (Some(s), _) if !s.is_null() => Ok(s),
            (_, Some(func)) => Err(refuse("22P02", format!("{func}: {} doesn't cast to {}", text(v), crate::type_names::name(f.data_type())))),
            (_, None) => ScalarValue::try_from(f.data_type()),
        },
    }
}

/// A column of documents as `f`'s type, a row each (NULL where a document is NULL); `strict` as `scalar_of` takes it.
fn transform(docs: &ArrayRef, f: &Field, strict: Option<&str>) -> Result<ArrayRef> {
    if docs.is_empty() {
        return Ok(new_empty_array(f.data_type()));
    }
    let rows = text_arg(docs)?
        .into_iter()
        .map(|d| -> Result<ScalarValue> {
            match d {
                Some(s) => scalar_of(&read(&s)?, f, strict),
                None => ScalarValue::try_from(f.data_type()),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    ScalarValue::iter_to_array(rows)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use super::register;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    #[tokio::test]
    async fn json_minifies_validates_and_types() {
        // (DuckDB 2.0: {"a":1}; true, false, NULL; OBJECT, ARRAY, VARCHAR, BIGINT, UBIGINT, DOUBLE, BOOLEAN, NULL, NULL)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json('{ \"a\" :  1 }')").await.unwrap(), ok(&["{\"a\":1}"]));
        assert_eq!(row("SELECT json_valid('{}'), json_valid('x'), json_valid(NULL)").await.unwrap(), ok(&["true", "false", "NULL"]));
        assert_eq!(
            row("SELECT json_type('{\"a\":[1]}'), json_type('{\"a\":[1]}', '$.a'), json_type('\"x\"'), json_type('-1'), json_type('1.5'), json_type('true'), json_type('null'), json_type('{\"a\":1}', '$.b')").await.unwrap(),
            ok(&["OBJECT", "ARRAY", "VARCHAR", "BIGINT", "DOUBLE", "BOOLEAN", "NULL", "NULL"])
        );
        assert_eq!(row("SELECT json_exists('{\"a\":1}', '$.a'), json_exists('{\"a\":null}', '$.a'), json_exists('[1]', '$[1]')").await.unwrap(), ok(&["true", "true", "false"]));
    }

    /// The functions that take a path read json_extract's grammar, a list of paths too (each answer as DuckDB 2.0 gives it).
    #[tokio::test]
    async fn json_functions_read_a_path_and_a_list_of_paths_as_json_extract_does() {
        for (sql, answer) in [
            (r#"json_keys('{"a":{"b":1,"c":2}}', '$.a')"#, "[b, c]"),
            (r#"json_keys('{"a":{"b":1,"c":2}}', 'a')"#, "[b, c]"),
            (r#"json_keys('{"a":[{"b":1}]}', '/a/0')"#, "[b]"),
            (r#"json_keys('[{"b":1}]', 0)"#, "[b]"),
            ("json_keys('[1]')", "[]"),
            (r#"json_keys('{"a":1}', '$.b')"#, "NULL"),
            ("json_keys(NULL)", "NULL"),
            (r#"json_keys('{"a":{"b":{"c":1}}}', 'a', 'b')"#, "[c]"),
            (r#"json_keys('{"a":{"x":2}}', ['$.a', '$.b'])"#, "[[x], ]"),
            (r#"json_type('{"a":[1,2]}', ['$.a', '$.b'])"#, "[ARRAY, ]"),
            (r#"json_exists('{"a":[1,2]}', ['$.a', '$.b'])"#, "[true, false]"),
            (r#"json_array_length('{"a":[1,2]}', ['$.a', '$.b'])"#, "[2, ]"),
            (r#"json_exists('{"a":{"0":5}}', '/a/0')"#, "true"),
            (r#"json_exists('{"a-b":1}', '$.a-b')"#, "true"),
            (r#"json_type('{"a":[1,2]}', '$.a[#-1]')"#, "UBIGINT"),
            (r#"json_type('{"a":1}', '')"#, "OBJECT"),
            (r#"pondra_json_at('{"a":[1,2]}', '$.a[#]')"#, "NULL"),
            (r#"pondra_json_value('{"a":[1,2]}', '$.a')"#, "NULL"),
            (r#"pondra_json_value('{"a":[1,"x"]}', '$.a[1]')"#, "x"),
            (r#"json_set('{}', '/a/0', '5')"#, r#"{"a":{"0":5}}"#),
            (r#"json_set('{"a":[1]}', '/a/0', '5')"#, r#"{"a":[5]}"#),
            (r#"json_set('{"a":[1]}', '/a/-', '5')"#, r#"{"a":[1,5]}"#),
            (r#"json_set('{"a":[1]}', '$.a[#]', '5')"#, r#"{"a":[1,5]}"#),
            (r#"json_set('{"a":[1]}', '$.a[#-1]', '5')"#, r#"{"a":[5]}"#),
            (r#"json_remove('{"a":[1]}', '/a/0')"#, r#"{"a":[]}"#),
        ] {
            assert_eq!(row(&format!("SELECT {sql}")).await.unwrap(), [answer], "{sql}");
        }
        assert!(row(r#"SELECT json_exists('{"a":1}', '$.*')"#).await.unwrap_err().contains("a list, which Pondra doesn't read"));
    }

    #[tokio::test]
    async fn json_makers_write_values_as_duckdb_does() {
        // (DuckDB 2.0: {"a":1,"b":"x"}; [1,"x",null,true]; "x"; 1.5; [1,2]; the dates as text, the timestamp with a space)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_object('a', 1, 'b', 'x'), json_array(1, 'x', NULL, true), json_quote('x'), json_quote(1.5), array_to_json([1, 2])").await.unwrap(), ok(&["{\"a\":1,\"b\":\"x\"}", "[1,\"x\",null,true]", "\"x\"", "1.5", "[1,2]"]));
        assert_eq!(row("SELECT json_array(DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05'), json_array(named_struct('x', 1, 'y', 'z')), json_array([1, NULL])").await.unwrap(), ok(&["[\"2020-01-02\",\"2020-01-02 03:04:05\"]", "[{\"x\":1,\"y\":\"z\"}]", "[[1,null]]"]));
        assert_eq!(row("SELECT json_quote(NULL), json_array(NULL)").await.unwrap(), ok(&["NULL", "[null]"]));
    }

    #[tokio::test]
    async fn jsonb_object_takes_postgres_forms_as_jsonb_writes_them() {
        // (psql: the keys sorted by length then bytes, the last of a repeated key kept, a NULL value null, a NULL array NULL)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(
            row("SELECT jsonb_object('{a,1,b,null}'), jsonb_object(make_array('b', 'x', 'a', 'y', 'b', 'z')), jsonb_object('{a,1,a,2}'), jsonb_object('{}')").await.unwrap(),
            ok(&["{\"a\": \"1\", \"b\": null}", "{\"a\": \"y\", \"b\": \"z\"}", "{\"a\": \"2\"}", "{}"])
        );
        assert_eq!(
            row("SELECT jsonb_object(make_array('a', 'b'), make_array('1', NULL)), jsonb_object('{\"é\",1,\"ab\",2,\"ééé\",3,\"zz\",4}'), jsonb_object(NULL)").await.unwrap(),
            ok(&["{\"a\": \"1\", \"b\": null}", "{\"ab\": \"2\", \"zz\": \"4\", \"é\": \"1\", \"ééé\": \"3\"}", "NULL"])
        );
        // (psql: a pair of unknown literals, an odd count, a NULL key and arrays of other lengths are refused)
        for (sql, words) in [
            ("SELECT jsonb_object('a', 1)", "function jsonb_object(Utf8, Int64) does not exist"),
            ("SELECT jsonb_object('{a,1,b}')", "array must have even number of elements"),
            ("SELECT jsonb_object(make_array(NULL, 'a'))", "null value not allowed for object key"),
            ("SELECT jsonb_object(make_array('a', 'b'), make_array('1'))", "mismatched array dimensions"),
        ] {
            let e = row(sql).await.unwrap_err();
            assert!(e.contains(words), "{sql}: {e}");
        }
    }

    #[tokio::test]
    async fn json_object_takes_postgres_forms_too() {
        // (psql: {"a" : "1", "b" : "2"} for a text array literal, flat or two-dimensional, for an array and for two arrays; {}
        // for '{}'; a NULL value null; a NULL array NULL; a quote escaped as JSON does)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(
            row("SELECT json_object('{a,1,b,2}'), json_object(make_array('a', '1', 'b', '2')), json_object('{{a,1},{b,2}}'), json_object('{}')").await.unwrap(),
            ok(&["{\"a\" : \"1\", \"b\" : \"2\"}", "{\"a\" : \"1\", \"b\" : \"2\"}", "{\"a\" : \"1\", \"b\" : \"2\"}", "{}"])
        );
        assert_eq!(
            row("SELECT json_object(make_array('a', 'b'), make_array('1', '2')), json_object(make_array('a', 'b'), make_array('1', NULL)), json_object('{a,\"x\\\"y\"}'), json_object(NULL)").await.unwrap(),
            ok(&["{\"a\" : \"1\", \"b\" : \"2\"}", "{\"a\" : \"1\", \"b\" : null}", "{\"a\" : \"x\\\"y\"}", "NULL"])
        );
        // (psql: an odd count, a NULL key, a two-dimensional array of three columns, and arrays of other lengths are refused)
        for (sql, words) in [
            ("SELECT json_object('{a,1,b}')", "array must have even number of elements"),
            ("SELECT json_object(make_array(NULL, 'a'))", "null value not allowed for object key"),
            ("SELECT json_object('{{a,1,x},{b,2,y}}')", "array must have two columns"),
            ("SELECT json_object(make_array('a', 'b'), make_array('1'))", "mismatched array dimensions"),
            ("SELECT json_object('{{a,1},{b}}')", "malformed array literal"),
            ("SELECT json_object('x')", "malformed array literal"),
        ] {
            let e = row(sql).await.unwrap_err();
            assert!(e.contains(words), "{sql}: {e}");
        }
    }

    #[tokio::test]
    async fn json_aggregates_gather_compactly() {
        // (DuckDB 2.0: [1,null,3]; {"a":1,"b":2}; NULL over no rows)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_group_array(x) FROM (VALUES (1), (NULL), (3)) t(x)").await.unwrap(), ok(&["[1,null,3]"]));
        assert_eq!(row("SELECT json_group_object(k, v) FROM (VALUES ('a', 1), ('b', 2)) t(k, v)").await.unwrap(), ok(&["{\"a\":1,\"b\":2}"]));
        assert_eq!(row("SELECT json_group_array(x) FROM (SELECT 1 AS x WHERE false)").await.unwrap(), ok(&["NULL"]));
        assert!(row("SELECT json_group_object(k, v) FROM (VALUES (NULL, 1)) t(k, v)").await.unwrap_err().contains("cannot be NULL"));
        // (in the order it says, or its subquery does, over the values it names: 12-26 they were the order's, in none)
        let t = "(VALUES ('ann', 30, '{\"a\": 1}'), ('bob', 50, NULL), ('cy', 40, '[2]')) t(k, v, j)";
        let ordered = [
            ("json_group_array(k ORDER BY v DESC)", "[\"bob\",\"cy\",\"ann\"]"),
            ("json_group_array(json(j) ORDER BY v)", "[{\"a\":1},[2],null]"),
            ("json_group_array(v ORDER BY k DESC) FILTER (WHERE v > 30)", "[40,50]"),
            ("json_group_array(k ORDER BY v) FILTER (WHERE v > 90)", "NULL"),
            ("json_group_object(k, v ORDER BY v)", "{\"ann\":30,\"cy\":40,\"bob\":50}"),
            ("json_group_object(k, json(j) ORDER BY v DESC, k)", "{\"bob\":null,\"cy\":[2],\"ann\":{\"a\":1}}"),
        ];
        for (call, want) in ordered {
            assert_eq!(row(&format!("SELECT {call} FROM {t}")).await.unwrap(), ok(&[want]), "{call}");
        }
        assert_eq!(row(&format!("SELECT json_group_array(k), collect_list(k) FROM (SELECT k, j FROM {t} ORDER BY v) q")).await.unwrap(), ok(&["[\"ann\",\"cy\",\"bob\"]", "[ann, cy, bob]"]));
        assert_eq!(row(&format!("SELECT count(*), collect_list(q) FROM (SELECT nullif(k, 'cy') AS q FROM {t} ORDER BY v)")).await.unwrap(), ok(&["3", "[ann, bob]"]));
        assert_eq!(row(&format!("SELECT collect_list(k) FILTER (WHERE v > 90) FROM (SELECT * FROM {t} ORDER BY v)")).await.unwrap(), ok(&["[]"]));
        assert!(row("SELECT json_group_object(k, v ORDER BY v) FROM (VALUES (NULL, 1)) t(k, v)").await.unwrap_err().contains("cannot be NULL"));
    }

    #[tokio::test]
    async fn json_merges_as_duckdb_merges() {
        // (DuckDB 2.0: {"a":1,"c":3}; {"a":{"x":1,"y":2}}; {"a":[3]}; {"b":2,"a":{"y":2,"x":5}}; NULL for a NULL patch)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_merge_patch('{\"a\":1,\"b\":2}', '{\"b\":null,\"c\":3}')").await.unwrap(), ok(&["{\"a\":1,\"c\":3}"]));
        assert_eq!(row("SELECT json_deep_merge('{\"a\":{\"x\":1}}', '{\"a\":{\"y\":2}}'), json_deep_merge('{\"a\":[1,2]}', '{\"a\":[3]}')").await.unwrap(), ok(&["{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":[3]}"]));
        assert_eq!(row("SELECT json_deep_merge('{\"a\":{\"x\":1,\"y\":2},\"b\":2}', '{\"a\":{\"x\":5}}')").await.unwrap(), ok(&["{\"b\":2,\"a\":{\"y\":2,\"x\":5}}"]));
        assert_eq!(row("SELECT json_deep_merge('{\"a\":{\"x\":1}}', '{\"a\":{\"x\":null,\"y\":null}}'), json_deep_merge('{\"a\":1}', '{\"a\":{\"x\":null}}')").await.unwrap(), ok(&["{\"a\":{\"x\":1}}", "{\"a\":{\"x\":null}}"]));
        assert_eq!(row("SELECT json_merge_patch('{\"a\":1}', NULL)").await.unwrap(), ok(&["NULL"]));
        assert_eq!(row("SELECT json_normalize('{\"b\":1,\"a\":2}'), json_normalize('[{\"b\":1,\"a\":2}]')").await.unwrap(), ok(&["{\"a\":2,\"b\":1}", "[{\"a\":2,\"b\":1}]"]));
    }

    #[tokio::test]
    async fn json_pretty_indents_by_four() {
        // (DuckDB 2.0: the object on lines, four spaces to a level; NULL for NULL)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_pretty('{\"a\":1,\"b\":[1,2],\"c\":{}}')").await.unwrap(), ok(&["{\n    \"a\": 1,\n    \"b\": [\n        1,\n        2\n    ],\n    \"c\": {}\n}"]));
        assert_eq!(row("SELECT json_pretty(NULL)").await.unwrap(), ok(&["NULL"]));
    }

    #[tokio::test]
    async fn json_edits_follow_duckdb_paths() {
        // (DuckDB 2.0: {"a":1,"b":2}; {"a":[1,2,9]}; {"a":1}; {"b":2}; {"a":1,"b":{"c":2}}; {"a":[9,2]}; NULL for the path $)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_set('{\"a\":1}', '$.b', '2'), json_insert('{\"a\":[1,2]}', '$.a[#]', '9'), json_replace('{\"a\":1}', '$.b', '2')").await.unwrap(), ok(&["{\"a\":1,\"b\":2}", "{\"a\":[1,2,9]}", "{\"a\":1}"]));
        assert_eq!(row("SELECT json_remove('{\"a\":1,\"b\":2}', '$.a'), json_set('{\"a\":1}', '$.b.c', '2'), json_set('{\"a\":[1,2]}', '$.a[0]', '9')").await.unwrap(), ok(&["{\"b\":2}", "{\"a\":1,\"b\":{\"c\":2}}", "{\"a\":[9,2]}"]));
        assert_eq!(row("SELECT json_remove('{\"a\":1}', '$'), json_set(NULL, '$.a', '1')").await.unwrap(), ok(&["NULL", "NULL"]));
    }

    #[tokio::test]
    async fn json_structure_names_the_types() {
        // (DuckDB 2.0: {"a":["DOUBLE"],"b":"VARCHAR"}; ["JSON"]; ["UBIGINT"]; ["NULL"]; {"a":{"b":["BOOLEAN"]}})
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_structure('{\"a\":[1,2.5],\"b\":\"x\"}'), json_structure('[1,\"a\"]'), json_structure('[1,null]'), json_structure('[]'), json_structure('{\"a\":{\"b\":[true,null]}}')").await.unwrap(), ok(&["{\"a\":[\"DOUBLE\"],\"b\":\"VARCHAR\"}", "[\"JSON\"]", "[\"UBIGINT\"]", "[\"NULL\"]", "{\"a\":{\"b\":[\"BOOLEAN\"]}}"]));
    }

    #[tokio::test]
    async fn json_transform_reads_a_document_as_its_structure() {
        // (DuckDB 2.0: {'a': 1, 'b': 'x'} for both names; {'o': {'p': [1, 2, 3], 'q': True}}; [1, 2, 3, NULL, 4];
        // {'a': None, 'b': 1}; {'a': 1, 'zz': None}; {'a': None, 'c': 2} (1.5 is 2); NULL; {'a': {"x":[1,2]}}; {'a': 2024-01-02})
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT from_json('{\"a\":1,\"b\":\"x\"}', '{\"a\":\"INTEGER\",\"b\":\"VARCHAR\"}'), json_transform('{\"a\":1,\"b\":\"x\"}', '{\"a\":\"INTEGER\",\"b\":\"VARCHAR\"}')").await.unwrap(), ok(&["{a: 1, b: x}", "{a: 1, b: x}"]));
        assert_eq!(row("SELECT from_json('{\"o\":{\"p\":[1,2,3],\"q\":true}}', '{\"o\":{\"p\":[\"BIGINT\"],\"q\":\"BOOLEAN\"}}')").await.unwrap(), ok(&["{o: {p: [1, 2, 3], q: true}}"]));
        assert_eq!(row("SELECT from_json('[1,2,\"3\",null,4.0]', '[\"BIGINT\"]')").await.unwrap(), ok(&["[1, 2, 3, , 4]"]));
        assert_eq!(row("SELECT from_json('{\"b\":1}', '{\"a\":\"INTEGER\",\"b\":\"INTEGER\"}'), from_json('{\"a\":1}', '{\"a\":\"INTEGER\",\"zz\":\"INTEGER\"}')").await.unwrap(), ok(&["{a: , b: 1}", "{a: 1, zz: }"]));
        assert_eq!(row("SELECT from_json('{\"a\":\"x\",\"c\":1.5}', '{\"a\":\"INTEGER\",\"c\":\"INTEGER\"}'), from_json(NULL, '{\"a\":\"INTEGER\"}')").await.unwrap(), ok(&["{a: , c: 2}", "NULL"]));
        assert_eq!(row("SELECT from_json('{\"a\":{\"x\":[1,2]}}', '{\"a\":\"JSON\"}'), from_json('{\"a\":\"2024-01-02\"}', '{\"a\":\"DATE\"}')").await.unwrap(), ok(&["{a: {\"x\":[1,2]}}", "{a: 2024-01-02}"]));
        // (DuckDB 2.0: a number's fraction rounds half to even, a text's half away from zero; a boolean's texts as its cast's)
        assert_eq!(row("SELECT from_json('{\"a\":2.5,\"b\":-2.5,\"c\":\"2.5\",\"d\":true,\"e\":\" 7 \"}', '{\"a\":\"INTEGER\",\"b\":\"INTEGER\",\"c\":\"INTEGER\",\"d\":\"INTEGER\",\"e\":\"INTEGER\"}'), from_json('{\"a\":\"y\",\"b\":\"no\",\"c\":\"on\"}', '{\"a\":\"BOOLEAN\",\"b\":\"BOOLEAN\",\"c\":\"BOOLEAN\"}')").await.unwrap(), ok(&["{a: 2, b: -2, c: 3, d: 1, e: 7}", "{a: true, b: false, c: }"]));
    }

    #[tokio::test]
    async fn json_transform_strict_refuses_what_the_other_answers_null_for() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // (DuckDB 2.0: NULLs, a key the structure lacks and a number's fraction as from_json's; a key the document lacks, a
        // value that won't cast and a shape that isn't the structure's each refused, where from_json answers NULL)
        assert_eq!(row("SELECT from_json_strict('{\"a\":1.5,\"c\":2,\"b\":null}', '{\"a\":\"INTEGER\",\"b\":\"VARCHAR\"}'), json_transform_strict('[1,\"2\",null]', '[\"BIGINT\"]'), from_json_strict(NULL, '\"DATE\"')").await.unwrap(), ok(&["{a: 2, b: }", "[1, 2, ]", "NULL"]));
        let ctx = SessionContext::new();
        register(&ctx);
        for (sql, code, words) in [
            ("SELECT json_transform_strict('{\"a\":1}', '{\"a\":\"INTEGER\",\"b\":\"VARCHAR\"}')", "22023", "no key \"b\""),
            ("SELECT from_json_strict('{\"a\":\"x\"}', '{\"a\":\"INTEGER\"}')", "22P02", "\"x\" doesn't cast to integer"),
            ("SELECT from_json_strict('{\"a\":300}', '{\"a\":\"TINYINT\"}')", "22P02", "300 doesn't cast to tinyint"),
            ("SELECT from_json_strict('5', '{\"a\":\"INTEGER\"}')", "22023", "expected an object, got 5"),
            ("SELECT from_json_strict('{\"a\":5}', '{\"a\":[\"INTEGER\"]}')", "22023", "expected an array, got 5"),
            ("SELECT from_json_strict('5', '\"DATE\"')", "22P02", "5 doesn't cast to date"),
        ] {
            let e = match ctx.sql(sql).await {
                Err(e) => e,
                Ok(df) => df.collect().await.err().expect(sql),
            };
            assert!(e.to_string().contains(words), "{sql}: {e}");
            assert_eq!(crate::codes::of(&anyhow::Error::new(e)), code, "{sql}");
        }
    }

    #[tokio::test]
    async fn json_transform_refuses_a_type_name_it_does_not_know() {
        // (DuckDB 2.0: Catalog Error: Type with name FOO does not exist)
        let ctx = SessionContext::new();
        register(&ctx);
        let e = match ctx.sql("SELECT from_json('{\"a\":1}', '{\"a\":\"FOO\"}')").await {
            Err(e) => e,
            Ok(df) => df.collect().await.err().expect("should be refused"),
        };
        assert!(e.to_string().contains("FOO"));
        assert_eq!(crate::codes::of(&anyhow::Error::new(e)), "22023");
    }
}
