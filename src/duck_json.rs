//! DuckDB's JSON functions under their names: `json`, `json_valid`, `json_type`, `json_exists`, the makers `json_object`,
//! `json_array`, `json_quote` and `array_to_json`, the aggregates `json_group_array` and `json_group_object`, the changes
//! `json_merge_patch`, `json_deep_merge`, `json_normalize`, `json_pretty`, `json_set`, `json_insert`, `json_replace` and
//! `json_remove`, and `json_structure`. The text is DuckDB's: compact, a key in the order it has, a NULL in gives a NULL out
//! (`json_array` and `json_group_array` keep a NULL as `null`). A document is read and refused as `pg_json` reads it; a
//! value is written as DuckDB writes it (`column`). Numbers are serde_json's, so a double of very large or very small size
//! is written in another notation than DuckDB's.
use crate::pg_functions::{function, marked, text_arg, texts_out};
use crate::pg_json::{checked, is_json, is_text, json_refusal};
use crate::pg_json_edit::position;
use crate::pg_json_make::{as_text, fail, is_json_field, is_null_at, make, refuse, text_at, Arg};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, GenericListArray, OffsetSizeTrait};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Date32Type, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType, UInt64Type};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value};
use std::sync::{Arc, LazyLock};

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
        function("json_type", either, utf8, |a, _| Ok(texts_out(reached(a, |v| v.map(|v| type_name(v).to_string()))?))),
        function("json_exists", two(), boolean, |a, _| Ok(Arc::new(BooleanArray::from(reached(a, |v| Some(v.is_some()))?)))),
        make("json_object", any(), "json", object_of),
        make("json_array", any(), "json", array_of),
        make("json_quote", one(), "json", quote_of),
        make("array_to_json", one(), "json", quote_of),
        marked("json_merge_patch", any(), utf8, Some("json"), |a, _| fold(a, patch)),
        marked("json_deep_merge", any(), utf8, Some("json"), |a, _| fold(a, deep)),
        marked("json_normalize", one(), utf8, Some("json"), |a, _| each_doc(a, |s| Ok(text(&sorted(read(s)?))))),
        function("json_pretty", one(), utf8, |a, _| each_doc(a, |s| Ok(pretty(&read(s)?)))),
        marked("json_set", three(), utf8, Some("json"), |a, _| edit(a, Mode::Set)),
        marked("json_insert", three(), utf8, Some("json"), |a, _| edit(a, Mode::Insert)),
        marked("json_replace", three(), utf8, Some("json"), |a, _| edit(a, Mode::Replace)),
        marked("json_remove", two(), utf8, Some("json"), |a, _| remove(a)),
        marked("json_structure", one(), utf8, Some("json"), |a, _| each_doc(a, |s| Ok(text(&named(&shape(&read(s)?)))))),
    ];
    for f in functions {
        ctx.register_udf(f);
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
        DataType::Date32 => each(a, |i| Ok(a.as_primitive::<Date32Type>().value_as_date(i).map_or(Value::Null, |d| Value::String(d.to_string())))),
        DataType::Timestamp(..) => {
            let c = cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            each(a, |i| Ok(c.as_primitive::<TimestampMicrosecondType>().value_as_datetime(i).map_or(Value::Null, |t| Value::String(t.format("%Y-%m-%d %H:%M:%S%.f").to_string()))))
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
    let items = column(l.values(), false)?;
    let at = l.value_offsets();
    Ok((0..l.len()).map(|i| if l.is_null(i) { Value::Null } else { Value::Array(items[at[i].as_usize()..at[i + 1].as_usize()].to_vec()) }).collect())
}

/// A float as JSON: its digits with a `.0` where it is whole (DuckDB's `2.0`), NaN and the infinities as strings.
fn float(x: f64) -> Value { serde_json::Number::from_f64(x).map_or_else(|| Value::String(x.to_string()), Value::Number) }

/// A DECIMAL's text as the number it is (`1.50` as `1.5`).
fn number_text(s: &str) -> Value { serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string())) }

/// `json_object(k, v, …)`: the pairs as an object, in the order given; a NULL key is refused.
fn object_of(a: &[Arg], n: usize) -> Result<ArrayRef> {
    if a.len() % 2 == 1 {
        return Err(refuse("22023", "json_object() requires an even number of arguments"));
    }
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

/// `json_array(…)`: the arguments as an array, in the order given (a NULL is `null`).
fn array_of(a: &[Arg], n: usize) -> Result<ArrayRef> {
    let cols = a.iter().map(|x| column(&x.values, x.json)).collect::<Result<Vec<_>>>()?;
    Ok(texts_out((0..n).map(|i| Some(text(&Value::Array(cols.iter().map(|c| c[i].clone()).collect())))).collect::<Vec<_>>()))
}

/// `json_quote(x)` and `array_to_json(l)`: the value as JSON text, NULL for a NULL.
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

/// One step of a path: an object's key, an array's index (negative from the end), or `[#]`, the place past an array's end.
#[derive(Clone, Copy)]
enum Step<'a> {
    Key(&'a str),
    Index(i64),
    End,
}

/// A path as the steps it names: `$.a."b c"[0][#]`. A path without `$` is one key, as DuckDB reads it.
fn path_of(path: &str) -> Result<Vec<Step<'_>>> {
    static PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"^(?:\.([A-Za-z_][A-Za-z0-9_]*)|\."([^"]*)"|\[(-?\d+)\]|\[(#)\])"#).expect("a regex"));
    let Some(mut rest) = path.strip_prefix('$') else { return Ok(vec![Step::Key(path)]) };
    let mut steps = Vec::new();
    while !rest.is_empty() {
        let m = PART.captures(rest).ok_or_else(|| refuse("22023", format!("a JSON path the json functions take: $.a.b[0] (not {path})")))?;
        steps.push(match (m.get(1).or(m.get(2)), m.get(3)) {
            (Some(k), _) => Step::Key(k.as_str()),
            (None, Some(i)) => Step::Index(i.as_str().parse().map_err(|_| refuse("22003", "a JSON path's index is past 64 bits"))?),
            (None, None) => Step::End,
        });
        rest = &rest[m.get(0).map_or(0, |g| g.end())..];
    }
    Ok(steps)
}

/// What the steps reach in `doc`, None where they reach nothing.
fn find<'a>(doc: &'a Value, steps: &[Step]) -> Option<&'a Value> {
    steps.iter().try_fold(doc, |cur, step| match *step {
        Step::Key(k) => cur.as_object()?.get(k),
        Step::Index(i) => cur.as_array().and_then(|a| a.get(position(a.len(), i)?)),
        Step::End => None,
    })
}

/// What each row's path reaches in its document (`f` gets it, None where it reaches nothing); None where the row is NULL.
fn reached<T>(a: &[ArrayRef], f: impl Fn(Option<&Value>) -> Option<T>) -> Result<Vec<Option<T>>> {
    let docs = text_arg(&a[0])?;
    let paths = match a.get(1) {
        Some(p) => text_arg(p)?,
        None => vec![Some("$".to_string()); docs.len()],
    };
    docs.iter()
        .zip(&paths)
        .map(|(doc, path)| -> Result<Option<T>> {
            let (Some(doc), Some(path)) = (doc, path) else { return Ok(None) };
            let doc = read(doc)?;
            Ok(f(find(&doc, &path_of(path)?)))
        })
        .collect()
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
fn made(rest: &[Step], value: &Value, mode: Mode) -> Option<Value> {
    let Some(first) = rest.first() else { return Some(value.clone()) };
    let mut child = match first {
        Step::Key(_) => Value::Object(Map::new()),
        _ => Value::Array(Vec::new()),
    };
    put(&mut child, rest, value, mode).then_some(child)
}

/// Writes `value` at `steps` in `target` as `mode` says, true if it changed something. Within an object a missing key is
/// added at its end; within an array an index that is one past its end is appended, and any other missing index is left.
fn put(target: &mut Value, steps: &[Step], value: &Value, mode: Mode) -> bool {
    let Some((step, rest)) = steps.split_first() else { return false };
    match (*step, target) {
        (Step::Key(k), Value::Object(m)) => {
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
        (Step::Index(_) | Step::End, Value::Array(a)) => {
            let at = match *step {
                Step::Index(i) => i,
                _ => a.len() as i64,
            };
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
fn put_doc(doc: &mut Value, steps: &[Step], value: &Value, mode: Mode) {
    if steps.is_empty() {
        if mode.replaces() {
            *doc = value.clone();
        }
    } else {
        put(doc, steps, value, mode);
    }
}

/// Removes what `steps` reach in `target`, true if something was there.
fn cut(target: &mut Value, steps: &[Step]) -> bool {
    let Some((step, rest)) = steps.split_first() else { return false };
    match (*step, target) {
        (Step::Key(k), Value::Object(m)) if rest.is_empty() => m.shift_remove(k).is_some(),
        (Step::Key(k), Value::Object(m)) => m.get_mut(k).is_some_and(|child| cut(child, rest)),
        (Step::Index(i), Value::Array(a)) => match position(a.len(), i) {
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
fn edit(a: &[ArrayRef], mode: Mode) -> Result<ArrayRef> {
    let (docs, paths, values) = (text_arg(&a[0])?, text_arg(&a[1])?, text_arg(&a[2])?);
    let answers = (0..docs.len())
        .map(|i| -> Result<Option<String>> {
            let (Some(doc), Some(path), Some(value)) = (&docs[i], &paths[i], &values[i]) else { return Ok(None) };
            let (mut doc, value) = (read(doc)?, read(value)?);
            put_doc(&mut doc, &path_of(path)?, &value, mode);
            Ok(Some(text(&doc)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(texts_out(answers))
}

/// `json_remove(j, path)`: the document without what the path reaches; NULL for the path `$`.
fn remove(a: &[ArrayRef]) -> Result<ArrayRef> {
    let (docs, paths) = (text_arg(&a[0])?, text_arg(&a[1])?);
    let answers = docs
        .iter()
        .zip(&paths)
        .map(|(doc, path)| -> Result<Option<String>> {
            let (Some(doc), Some(path)) = (doc, path) else { return Ok(None) };
            let (mut doc, steps) = (read(doc)?, path_of(path)?);
            if steps.is_empty() {
                return Ok(None);
            }
            cut(&mut doc, &steps);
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

impl AggregateUDFImpl for Group {
    fn name(&self) -> &str { if self.object { "json_group_object" } else { "json_group_array" } }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // (the value's field says whether its text is JSON: the last argument, the value for an object)
        let fields = args.exprs.iter().map(|e| e.return_field(args.schema)).collect::<Result<Vec<_>>>()?;
        let json = fields.last().is_some_and(|f| is_json_field(f));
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
        let vals = column(values.last().expect("an aggregate has a value"), self.json)?;
        self.seen |= !vals.is_empty();
        for (i, v) in vals.into_iter().enumerate() {
            let key = match self.object {
                true => keys[i].clone().ok_or_else(|| refuse("22004", "json_group_object key cannot be NULL"))?,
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
        if !self.seen {
            return Ok(ScalarValue::Utf8(None));
        }
        let body = match self.object {
            true => {
                let members: Vec<String> = self.items.iter().map(|(k, v)| format!("{}:{}", text(&Value::String(k.clone())), text(v))).collect();
                format!("{{{}}}", members.join(","))
            }
            false => text(&Value::Array(self.items.iter().map(|(_, v)| v.clone()).collect())),
        };
        Ok(ScalarValue::Utf8(Some(body)))
    }

    fn size(&self) -> usize { size_of::<Self>() + self.items.len() * size_of::<(String, Value)>() }
}

#[cfg(test)]
mod tests {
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

    #[tokio::test]
    async fn json_makers_write_values_as_duckdb_does() {
        // (DuckDB 2.0: {"a":1,"b":"x"}; [1,"x",null,true]; "x"; 1.5; [1,2]; the dates as text, the timestamp with a space)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_object('a', 1, 'b', 'x'), json_array(1, 'x', NULL, true), json_quote('x'), json_quote(1.5), array_to_json([1, 2])").await.unwrap(), ok(&["{\"a\":1,\"b\":\"x\"}", "[1,\"x\",null,true]", "\"x\"", "1.5", "[1,2]"]));
        assert_eq!(row("SELECT json_array(DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05'), json_array(named_struct('x', 1, 'y', 'z')), json_array([1, NULL])").await.unwrap(), ok(&["[\"2020-01-02\",\"2020-01-02 03:04:05\"]", "[{\"x\":1,\"y\":\"z\"}]", "[[1,null]]"]));
        assert_eq!(row("SELECT json_quote(NULL), json_array(NULL)").await.unwrap(), ok(&["NULL", "[null]"]));
    }

    #[tokio::test]
    async fn json_aggregates_gather_compactly() {
        // (DuckDB 2.0: [1,null,3]; {"a":1,"b":2}; NULL over no rows)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT json_group_array(x) FROM (VALUES (1), (NULL), (3)) t(x)").await.unwrap(), ok(&["[1,null,3]"]));
        assert_eq!(row("SELECT json_group_object(k, v) FROM (VALUES ('a', 1), ('b', 2)) t(k, v)").await.unwrap(), ok(&["{\"a\":1,\"b\":2}"]));
        assert_eq!(row("SELECT json_group_array(x) FROM (SELECT 1 AS x WHERE false)").await.unwrap(), ok(&["NULL"]));
        assert!(row("SELECT json_group_object(k, v) FROM (VALUES (NULL, 1)) t(k, v)").await.unwrap_err().contains("cannot be NULL"));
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
}
