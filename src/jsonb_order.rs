//! JSONB values compared, sorted and grouped as Postgres does it. A jsonb is text to DataFusion, its field marked, so
//! `doc->'n' > '10'` and `ORDER BY doc->'n'` went by the text: 9 came after 18, and 2.0 wasn't 2. `sql_order` puts one of
//! these around such a value wherever it puts its own keys around an interval or a list:
//! - `pondra_jsonb_key(x)`: bytes whose plain order is jsonb's. An object is the greatest, then an array, a boolean, a
//!   number, a string and null; of two objects or two arrays the one with more members is; then member by member, an
//!   object's in the order jsonb keeps them. (An empty array is less than any single value: Postgres's own exception.)
//! - `pondra_jsonb_same(x)`: a text that two values share where jsonb's `=` takes them for one. It is the value's own, but
//!   for a number's last zeros after the point: only a text with a point in it is read.
//!
//! Of a list of jsonb each gives a list of its items' keys (`doc->'n' = ANY(ARRAY[…])`).
//!
//! A CASE, COALESCE or NULLIF of jsonb is one too, which DataFusion gives no mark: `CHOSEN` puts `pondra_is_jsonb(x)` around it,
//! which answers `x` marked, and makes GREATEST and LEAST `pondra_jsonb_greatest` and `pondra_jsonb_least`, by the first key.
//! And a JSON number cast to a whole one is read as a number, not as an integer's text: `INTEGERS`.

use crate::casts::CastReader;
use crate::column_types::{mark, named};
use crate::order_keys::best_by;
use crate::pg_functions::MARK;
use crate::pg_json_make::{as_text, is_json_field, jsonb_text, parse, text_at, write, Node};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, ListArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use pondra_base::columnar::{function, with_field};
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

/// Whether a column or a value is a jsonb. (`doc::int` keeps the mark of what it casts, and is none: `casts::plain_text`.)
pub fn is(f: &Field) -> bool { f.data_type().is_string() && f.metadata().get(MARK).is_some_and(|m| m == "jsonb") }

/// A quoted text beside a jsonb, read as one (22P02 where it isn't), or a NULL; None for anything else.
pub fn quoted(e: &Expr) -> Option<Result<Expr>> {
    match e {
        Expr::Literal(v, _) if v.is_null() => Some(Ok(Expr::Literal(ScalarValue::Utf8(None), None))),
        Expr::Literal(v, _) => v.try_as_str().flatten().map(|s| Ok(Expr::Literal(ScalarValue::Utf8(Some(jsonb_text(s)?)), None))),
        Expr::Cast(c) if c.field.data_type().is_string() => quoted(&c.expr),
        _ => None,
    }
}

/// A CASE, or a call that answers with one of its arguments, whose values are jsonb: one itself, a quoted text among the values read
/// as one. In `TextCasts`' walk, from the inside out.
pub const CHOSEN: CastReader = CastReader { takes: chooses, read: chosen };

/// `CHOSEN`'s functions, `pondra_is_jsonb` first: `x` as it is, marked.
static CHOICES: LazyLock<[Arc<ScalarUDF>; 3]> = LazyLock::new(|| {
    let marked = |f: Field| named("jsonb").map_or(f.clone(), |t| mark(f, t));
    let best = |name, greatest| {
        with_field(name, Signature::variadic_any(Volatility::Immutable), |_| DataType::Utf8, move |f, _| marked(f), move |columns, rows| {
            best_by(keys, &columns.iter().map(|c| Ok(cast(c, &DataType::Utf8)?)).collect::<Result<Vec<_>>>()?, rows, greatest) // (a table's are views, a constant's not)
        })
    };
    let one = with_field("pondra_is_jsonb", Signature::any(1, Volatility::Immutable), |t| t[0].clone(), move |f, _| marked(f), |x, _| Ok(x[0].clone()));
    [one, best("pondra_jsonb_greatest", true), best("pondra_jsonb_least", false)].map(Arc::new)
});

/// What the two readers write, for a session: a cluster's members read a plan's functions by name.
pub fn written() -> impl Iterator<Item = &'static Arc<ScalarUDF>> { CHOICES.iter().chain(std::iter::once(&*INTEGER)) }

/// `(doc->'n')::int`: a number with a point in it rounded as Postgres rounds a numeric, `2.0` being 2. In `TextCasts`' walk.
pub const INTEGERS: CastReader = CastReader { takes: |e| to_integer(e).is_some(), read: integer };

/// `pondra_json_integer(x)`: a JSON number's text as a whole number's; any other text as it is.
static INTEGER: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(function("pondra_json_integer", Signature::any(1, Volatility::Immutable), |_| DataType::Utf8, |x, _| pointed(&as_text(&x[0])?, |s| Ok(whole(s)))))
});

fn to_integer(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Cast(c) if c.field.data_type().is_integer() => Some(&c.expr),
        Expr::TryCast(c) if c.field.data_type().is_integer() => Some(&c.expr),
        _ => None,
    }
}

fn integer(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !to_integer(&e).is_some_and(|x| x.to_field(schema).is_ok_and(|(_, f)| f.data_type().is_string() && is_json_field(&f))) {
        return Ok(Transformed::no(e));
    }
    crate::optimize::expr_children(e, &mut |x| Ok(Transformed::yes(INTEGER.call(vec![x]))))
}

fn whole(text: &str) -> Cow<'_, str> {
    let Some((n, fraction)) = text.split_once('.') else { return Cow::Borrowed(text) };
    let digits = n.strip_prefix('-').unwrap_or(n);
    if digits.is_empty() || !digits.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return Cow::Borrowed(text); // (a string or a list with a point in it)
    }
    if fraction.as_bytes().first() < Some(&b'5') {
        return Cow::Borrowed(n);
    }
    let mut up = format!("0{digits}").into_bytes();
    let last = up.iter().rposition(|d| *d != b'9').unwrap_or(0);
    up[last] += 1;
    up[last + 1..].fill(b'0');
    let (sign, up) = (if n.starts_with('-') { "-" } else { "" }, String::from_utf8_lossy(&up));
    Cow::Owned(format!("{sign}{}", up.strip_prefix('0').unwrap_or(&up)))
}

fn chooses(e: &Expr) -> bool {
    match e {
        Expr::Case(_) => true,
        Expr::ScalarFunction(f) => matches!(f.func.name(), "coalesce" | "nullif" | "greatest" | "least"),
        _ => false,
    }
}

fn chosen(mut e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !chooses(&e) {
        return Ok(Transformed::no(e));
    }
    // (a CASE among the values that is a jsonb is marked by now, so none is asked its type)
    let one = |e: &Expr| !matches!(e, Expr::Case(_)) && e.to_field(schema).is_ok_and(|(_, f)| is(&f));
    let text = |e: &Expr| matches!(e, Expr::Literal(v, None) if v.is_null() || v.data_type().is_string());
    let mut values = crate::quoted::alike(&mut e).pop().unwrap_or_default(); // (a CASE's answers come last)
    if values.iter().all(|v| text(v)) || !values.iter().all(|v| text(v) || one(v)) {
        return Ok(Transformed::no(e));
    }
    for v in values.iter_mut().filter(|v| text(v)) {
        if let Some(read) = quoted(v) {
            **v = read?;
        }
    }
    Ok(Transformed::yes(match e {
        Expr::ScalarFunction(f) if f.func.name() == "greatest" => CHOICES[1].call(f.args),
        Expr::ScalarFunction(f) if f.func.name() == "least" => CHOICES[2].call(f.args),
        e => CHOICES[0].call(vec![e]),
    }))
}

/// A jsonb key's text as the column stores it (`rules::typed::as_held`): `v` as jsonb writes it, its numbers' last zeros cut.
/// None for a text that is no JSON.
pub(crate) fn key_text(v: &str) -> Option<String> { same(&jsonb_text(v).ok()?).ok().map(Cow::into_owned) }

/// `pondra_jsonb_key` and `pondra_jsonb_same` (the module's doc).
pub fn functions() -> [ScalarUDF; 2] {
    [("pondra_jsonb_key", true), ("pondra_jsonb_same", false)].map(|(name, orders)| ScalarUDF::new_from_impl(OfJsonb { name, orders, signature: Signature::any(1, Volatility::Immutable) }))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct OfJsonb {
    name: &'static str,
    orders: bool,
    signature: Signature,
}

impl ScalarUDFImpl for OfJsonb {
    fn name(&self) -> &str { self.name }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, of: &[DataType]) -> Result<DataType> {
        let one = if self.orders { DataType::Binary } else { DataType::Utf8 };
        Ok(if matches!(of[0], DataType::List(_)) { DataType::new_list(one, true) } else { one })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let once = matches!(args.args[0], ColumnarValue::Scalar(_));
        let of = |texts: &ArrayRef| if self.orders { keys(texts) } else { sames(&as_text(texts)?) };
        let x = args.args[0].to_array(1)?;
        let made = match x.as_list_opt::<i32>() {
            // (a list of them, whose items have no mark)
            Some(l) => {
                let items = of(l.values())?;
                Arc::new(ListArray::new(Arc::new(Field::new_list_field(items.data_type().clone(), true)), l.offsets().clone(), items, l.nulls().cloned()))
            }
            None => of(&x)?,
        };
        Ok(if once { ColumnarValue::Scalar(ScalarValue::try_from_array(&made, 0)?) } else { ColumnarValue::Array(made) })
    }
}

/// Each of `texts`, a jsonb's, as the bytes whose plain order is jsonb's, NULL for NULL.
pub(crate) fn keys(texts: &ArrayRef) -> Result<ArrayRef> {
    let (texts, mut out, mut key) = (&as_text(texts)?, BinaryBuilder::new(), vec![]);
    for i in 0..texts.len() {
        if texts.is_null(i) {
            out.append_null();
            continue;
        }
        key.clear();
        match parse(text_at(texts, i))? {
            Node::List(items) if items.is_empty() => key.push(0),
            node => key_into(&mut key, &node),
        }
        out.append_value(&key);
    }
    Ok(Arc::new(out.finish()))
}

/// The key of `node`, written after what `out` holds: no key is the start of another's, so keys one after another compare as
/// their values do, one after another.
fn key_into(out: &mut Vec<u8>, node: &Node) {
    let count = |out: &mut Vec<u8>, tag: u8, n: usize| {
        out.push(tag);
        out.extend((n as u32).to_be_bytes());
    };
    match node {
        Node::Null => out.push(1),
        Node::Text(s) => {
            out.push(2);
            text_into(out, s);
        }
        Node::Number(n) => {
            out.push(3);
            number_into(out, n);
        }
        Node::Bool(b) => out.extend([4, *b as u8]),
        Node::List(items) => {
            count(out, 5, items.len());
            items.iter().for_each(|item| key_into(out, item));
        }
        Node::Object(members) => {
            count(out, 6, members.len());
            for (name, item) in members {
                text_into(out, name);
                key_into(out, item);
            }
        }
    }
}

/// A text's bytes and an end that comes before any of them.
fn text_into(out: &mut Vec<u8>, s: &str) {
    for b in s.bytes() {
        out.push(b);
        if b == 0 {
            out.push(0xff);
        }
    }
    out.extend([0, 0]);
}

/// A number as its sign, the place of its first digit that isn't 0, and its digits from there to the last that isn't 0; a
/// negative one's bytes turned over, so the greater comes first.
fn number_into(out: &mut Vec<u8>, n: &str) {
    let (less, n) = n.strip_prefix('-').map_or((false, n), |n| (true, n));
    let (mantissa, exponent) = n.split_once(['e', 'E']).unwrap_or((n, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits: Vec<u8> = whole.bytes().chain(fraction.bytes()).collect();
    let Some(first) = digits.iter().position(|d| *d != b'0') else { return out.push(1) };
    let last = digits.iter().rposition(|d| *d != b'0').unwrap_or(first);
    // (an exponent past an i32's is past any number jsonb holds)
    let place = exponent.parse::<i32>().unwrap_or(0).saturating_add(whole.len() as i32 - first as i32);
    let from = out.len() + 1;
    out.push(if less { 0 } else { 2 });
    out.extend(((place as u32) ^ (1 << 31)).to_be_bytes());
    out.extend(&digits[first..=last]);
    out.push(0);
    if less {
        out[from..].iter_mut().for_each(|b| *b = !*b);
    }
}

pub(crate) fn sames(texts: &ArrayRef) -> Result<ArrayRef> { pointed(texts, same) }

/// Each of `texts` with a point in it as `read` has it, the others as they are.
fn pointed(texts: &ArrayRef, read: fn(&str) -> Result<Cow<'_, str>>) -> Result<ArrayRef> {
    if (0..texts.len()).all(|i| texts.is_null(i) || !text_at(texts, i).contains('.')) {
        return Ok(cast(texts, &DataType::Utf8)?); // (the type it says: its texts may be views)
    }
    let mut out = StringBuilder::new();
    for i in 0..texts.len() {
        out.append_option((!texts.is_null(i)).then(|| match text_at(texts, i) {
            s if s.contains('.') => read(s),
            s => Ok(Cow::Borrowed(s)),
        }).transpose()?);
    }
    Ok(Arc::new(out.finish()))
}

pub(crate) fn same(text: &str) -> Result<Cow<'_, str>> {
    let (mut node, mut out) = (parse(text)?, String::new());
    trimmed(&mut node);
    Ok(match write(&mut out, &node) {
        Some(()) => Cow::Owned(out),
        None => Cow::Borrowed(text), // (a number past what jsonb holds, which none has)
    })
}

/// Each number of `node` without the zeros that end it after the point (jsonb writes none with an exponent).
fn trimmed(node: &mut Node) {
    match node {
        Node::Number(n) if n.contains('.') && !n.contains(['e', 'E']) => *n = n.trim_end_matches('0').trim_end_matches('.'),
        Node::List(items) => items.iter_mut().for_each(trimmed),
        Node::Object(members) => members.iter_mut().for_each(|(_, item)| trimmed(item)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, StringArray};

    /// Values from the least to the greatest, as Postgres 16 sorts them, those it takes for equal on one line.
    const RISING: &[&[&str]] = &[
        &["[]"],
        &["null"],
        &[r#""""#],
        &[r#""10""#],
        &[r#""9""#],
        &[r#""a""#],
        &[r#""a\u0001""#],
        &[r#""ab""#],
        &["-1e3", "-1000", "-1000.0"],
        &["-10.5", "-10.50"],
        &["-10"],
        &["-9"],
        &["-0.05"],
        &["-0.005"],
        &["0", "-0", "0.00", "0e5"],
        &["0.0012"],
        &["0.012"],
        &["2", "2.0", "0.2e1"],
        &["2.01"],
        &["9"],
        &["10"],
        &["18"],
        &["123456789012345678901234567890"],
        &["123456789012345678901234567890.5"],
        &["false"],
        &["true"],
        &["[null]"],
        &["[1]", "[1.0]"],
        &["[10]"],
        &["[[]]"],
        &["[1, 2]"],
        &["[1, 10]"],
        &["[2, 1]"],
        &["{}"],
        &[r#"{"a": 2}"#, r#"{"a": 2.00}"#],
        &[r#"{"a": 10}"#],
        &[r#"{"b": 1}"#],
        &[r#"{"a": 1, "b": 1}"#, r#"{"b": 1, "a": 5, "a": 1}"#],
        &[r#"{"b": 1, "aa": 1}"#],
    ];

    #[test]
    fn keys_are_in_jsonbs_order_and_equal_where_it_is() {
        let all: Vec<(usize, &str)> = RISING.iter().enumerate().flat_map(|(at, same)| same.iter().map(move |s| (at, *s))).collect();
        let texts: ArrayRef = Arc::new(StringArray::from_iter_values(all.iter().map(|(_, s)| jsonb_text(s).unwrap())));
        let (keys, sames) = (keys(&texts).unwrap(), sames(&texts).unwrap());
        let (keys, sames) = (keys.as_binary::<i32>(), sames.as_string::<i32>());
        for (i, (a, x)) in all.iter().enumerate() {
            for (j, (b, y)) in all.iter().enumerate() {
                assert_eq!(keys.value(i).cmp(keys.value(j)), a.cmp(b), "{x} beside {y}");
                assert_eq!(sames.value(i) == sames.value(j), a == b, "{x} beside {y}");
            }
        }
    }

    #[test]
    fn a_json_number_is_rounded_as_a_numeric_is() {
        for (text, as_integer) in [("2", "2"), ("2.0", "2"), ("2.49", "2"), ("2.5", "3"), ("-2.5", "-3"), ("0.5", "1"), ("9.9", "10"), ("-0.4", "-0"), ("99.5", "100"), (r#""2.5""#, r#""2.5""#), ("[1.5]", "[1.5]")] {
            assert_eq!(whole(text), as_integer);
        }
    }

    #[test]
    fn a_key_is_of_the_type_it_says_whatever_its_texts_are() {
        for (texts, orders) in [([Some("1"), None], true), ([Some("1"), None], false), ([Some("1.0"), None], false)] {
            let texts: ArrayRef = Arc::new(datafusion::arrow::array::StringViewArray::from(texts.to_vec()));
            let made = if orders { super::keys(&texts) } else { super::sames(&texts) }.unwrap();
            assert_eq!((made.data_type(), made.is_null(0), made.is_null(1)), (if orders { &DataType::Binary } else { &DataType::Utf8 }, false, true));
        }
        assert!(matches!(quoted(&Expr::Literal(ScalarValue::Null, None)), Some(Ok(Expr::Literal(ScalarValue::Utf8(None), None)))));
    }
}
