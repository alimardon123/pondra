//! Spark's `from_xml`, `schema_of_xml` and `to_xml`, as `spark_from_xml`, `spark_schema_of_xml` and `spark_to_xml`
//! (Pondra's own SQL keeps the names free). Spark SQL's calls and pondra.spark's `F.from_xml`, … are these, through
//! `Spark::names`. The XML is read as the xpath functions read it (`xpath::Doc`).
//!
//! As Spark's `XmlInferSchema`, `StaxXmlParser` and `StaxXmlGenerator` do, with their default options:
//! - `schema_of_xml` infers the root element's fields, sorted by name.
//!   - An attribute is a field named `_` and its name, and text beside attributes or elements is `_VALUE`.
//!   - A repeated element is an ARRAY, and an empty one a STRING.
//!   - A text is a BIGINT, DOUBLE, BOOLEAN, DATE, TIMESTAMP or STRING, tried in that order.
//!   - `excludeAttribute` leaves the attributes out.
//! - `from_xml` reads the root element's fields as the schema says (a DDL string, a literal). A field that is missing or
//!   doesn't read as its type is NULL, and text that isn't XML gives NULL fields.
//! - `to_xml` writes a struct as a `ROW` element (`rowTag` names it), a field a line indented by four spaces. Its `_name`
//!   fields are attributes, and its NULLs are left out.
//!
//! `from_xml(x, schema_of_xml('…'))` takes its schema from a literal, as Spark's does: `fold` writes the schema in its
//! place before the query is planned, so `spark_from_xml` sees a DDL string.
use pondra_base::sorts::Sorts;
use super::xpath::{Doc, Fallible, Kind};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit, TimestampMicrosecondType};
use datafusion::common::scalar::ScalarStructBuilder;
use datafusion::common::{exec_datafusion_err, exec_err, internal_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments};
use std::ops::ControlFlow;
use std::sync::Arc;

/// The options of Spark's XML functions this reads, defaulted as Spark's `XmlOptions` defaults them. Any other is
/// refused by name, since Spark's would change the answer.
#[derive(Debug, Clone)]
struct Options {
    prefix: String,
    value_tag: String,
    exclude_attributes: bool,
    trim: bool,
    infer: bool,
    row_tag: String,
    /// The `timeZone` option: wall-clock text and TIMESTAMPs are read and written in it (None: UTC).
    zone: Option<Tz>,
    /// The `timestampFormat` option, a chrono pattern: a TIMESTAMP is read and written in it.
    pattern: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Options { prefix: "_".into(), value_tag: "_VALUE".into(), exclude_attributes: false, trim: true, infer: true, row_tag: "ROW".into(), zone: None, pattern: None }
    }
}

impl Options {
    /// Spark's options by name, in any case.
    fn of(pairs: &[(String, String)]) -> Fallible<Options> {
        let mut o = Options::default();
        for (k, v) in pairs {
            let flag = || match v.to_ascii_lowercase().as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(format!("the option {k} is true or false, not {v}")),
            };
            match k.to_ascii_lowercase().as_str() {
                "attributeprefix" => o.prefix = v.clone(),
                "valuetag" => o.value_tag = v.clone(),
                "excludeattribute" => o.exclude_attributes = flag()?,
                "ignoresurroundingspaces" => o.trim = flag()?,
                "inferschema" => o.infer = flag()?,
                "rowtag" => o.row_tag = v.clone(),
                "timezone" => o.zone = Some(super::zones::zone(v).map_err(|_| format!("the option timeZone is a zone, not {v}"))?),
                "timestampformat" => o.pattern = Some(crate::dialect_fns::java_format(v).map_err(|e| format!("the option timestampFormat: {e}"))?),
                _ => return Err(format!("the option {k} isn't read here (attributePrefix, valueTag, excludeAttribute, ignoreSurroundingSpaces, inferSchema, rowTag, timestampFormat and timeZone are)")),
            }
        }
        Ok(o)
    }

    /// A text as Spark reads it: trimmed, as `ignoreSurroundingSpaces` says (Java's trim).
    fn text<'t>(&self, s: &'t str) -> &'t str {
        if self.trim { s.trim_matches(|c: char| c <= ' ') } else { s }
    }

    /// A field named for an attribute: `_` and its name.
    fn attribute(&self, name: &str) -> String {
        format!("{}{}", self.prefix, name)
    }
}

/// The options argument: a literal map of text to text (`map('rowTag', 'person')`, or F's).
fn options(arg: Option<&ColumnarValue>, name: &str) -> Result<Options> {
    let pairs = match arg {
        None => vec![],
        Some(ColumnarValue::Scalar(ScalarValue::Map(m))) => pairs_of(m)?,
        Some(ColumnarValue::Scalar(s)) if s.is_null() => vec![],
        Some(_) => return exec_err!("{name}: the options are a literal map, as Spark's"),
    };
    Options::of(&pairs).map_err(|e| exec_datafusion_err!("{name}: {e}"))
}

pub(super) fn pairs_of(m: &MapArray) -> Result<Vec<(String, String)>> {
    if m.is_empty() || m.is_null(0) {
        return Ok(vec![]);
    }
    let entries = m.value(0);
    let text = |a: &ArrayRef| datafusion::arrow::compute::cast(a, &DataType::Utf8);
    let (k, v) = (text(entries.column(0))?, text(entries.column(1))?);
    let (k, v) = (k.as_string::<i32>(), v.as_string::<i32>());
    Ok((0..k.len()).filter(|&i| !k.is_null(i)).map(|i| (k.value(i).to_string(), if v.is_null(i) { String::new() } else { v.value(i).to_string() })).collect())
}

fn root_element(doc: &Doc) -> usize {
    *doc.nodes[0].children.iter().find(|&&c| doc.nodes[c].kind == Kind::Element).expect("a document has its element")
}

/// XML's white space alone: no text, as Spark's `isWhiteSpace` says.
fn blank(s: &str) -> bool {
    s.chars().all(|c| matches!(c, ' ' | '\t' | '\r' | '\n'))
}

/// A type as Spark's inference finds it (`NullType` is a field with no text yet: a STRING in the end).
#[derive(Debug, Clone, PartialEq)]
enum Inferred {
    Null,
    Long,
    Double,
    Boolean,
    Date,
    Timestamp,
    Text,
    Array(Box<Inferred>),
    Struct(Vec<(String, Inferred)>),
}

impl Inferred {
    fn primitive(&self) -> bool {
        !matches!(self, Inferred::Array(_) | Inferred::Struct(_))
    }
}

fn unsigned(v: &str) -> &str {
    v.strip_prefix(['+', '-']).unwrap_or(v)
}

fn is_long(v: &str) -> bool {
    let d = unsigned(v);
    !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()) && d.parse::<i64>().is_ok()
}

/// Java's `toDouble`, less a `d` or `f` at the end (Spark's `isDouble`).
fn is_double(v: &str) -> bool {
    let d = unsigned(v);
    d == "NaN" || d == "Infinity" || (d.bytes().any(|b| b.is_ascii_digit()) && d.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) && d.parse::<f64>().is_ok())
}

/// `yyyy-MM-dd`.
pub(super) fn is_date(v: &str) -> bool {
    v.len() == 10 && v.as_bytes()[4] == b'-' && v.as_bytes()[7] == b'-' && chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_ok()
}

/// `yyyy-MM-dd'T'HH:mm:ss`, with a fraction and a zone (`Z`, `+01:00`) or not; a space for the `T` too.
pub(super) fn is_timestamp(v: &str) -> bool {
    let (Some(date), Some(rest)) = (v.get(..10), v.get(11..)) else { return false };
    if !is_date(date) || !matches!(v.as_bytes()[10], b'T' | b' ') {
        return false;
    }
    let zone = rest.find(['Z', '+', '-']).unwrap_or(rest.len());
    let (time, z) = rest.split_at(zone);
    let offset = || {
        let digits: String = z[1..].chars().filter(|&c| c != ':').collect();
        digits.len() == 4 && digits.bytes().all(|b| b.is_ascii_digit())
    };
    (z.is_empty() || z == "Z" || offset()) && chrono::NaiveTime::parse_from_str(time, "%H:%M:%S%.f").is_ok()
}

/// Spark's `inferFrom`: the first of BIGINT, DOUBLE, BOOLEAN, DATE, TIMESTAMP that the text is, else STRING; no text is
/// none yet (NULL).
fn infer_text(o: &Options, v: &str) -> Inferred {
    let v = o.text(v);
    if !o.infer {
        Inferred::Text
    } else if v.is_empty() {
        Inferred::Null
    } else if is_long(v) {
        Inferred::Long
    } else if is_double(v) {
        Inferred::Double
    } else if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") {
        Inferred::Boolean
    } else if is_date(v) {
        Inferred::Date
    } else if is_timestamp(v) {
        Inferred::Timestamp
    } else {
        Inferred::Text
    }
}

/// A field met again: an ARRAY of the two types joined (Spark's `addOrUpdateType`). Names are one in any case, as
/// Spark's are where its SQL isn't case-sensitive.
fn add(o: &Options, fields: &mut Vec<(String, Inferred)>, name: &str, t: Inferred) {
    match fields.iter_mut().find(|(n, _)| n.eq_ignore_ascii_case(name)) {
        None => fields.push((name.to_string(), t)),
        Some((_, old)) => {
            let was = std::mem::replace(old, Inferred::Null);
            *old = match was {
                Inferred::Array(_) => join(o, was, t),
                was => Inferred::Array(Box::new(join(o, was, t))),
            };
        }
    }
}

/// Spark's `compatibleType`: the narrowest type of both, else STRING.
fn join(o: &Options, a: Inferred, b: Inferred) -> Inferred {
    use Inferred::*;
    match (a, b) {
        (a, b) if a == b => a,
        (Null, x) | (x, Null) => x,
        (Long, Double) | (Double, Long) => Double,
        (Date, Timestamp) | (Timestamp, Date) => Timestamp,
        (Struct(mut x), Struct(y)) => {
            for (n, t) in y {
                match x.iter_mut().find(|(m, _)| m.eq_ignore_ascii_case(&n)) {
                    Some((_, old)) => *old = join(o, std::mem::replace(old, Null), t),
                    None => x.push((n, t)),
                }
            }
            x.order_by(|a, b| a.0.cmp(&b.0));
            Struct(x)
        }
        (Array(x), Array(y)) => Array(Box::new(join(o, *x, *y))),
        (Array(x), y) | (y, Array(x)) => Array(Box::new(join(o, *x, y))),
        (Struct(mut f), p) | (p, Struct(mut f)) if p.primitive() && f.iter().any(|(n, _)| *n == o.value_tag) => {
            // (with a value tag, a struct and a text's type are the struct, its _VALUE of both)
            let (_, v) = f.iter_mut().find(|(n, _)| *n == o.value_tag).expect("found");
            *v = join(o, std::mem::replace(v, Null), p);
            Struct(f)
        }
        _ => Text,
    }
}

/// An element's type: its text's alone, or a struct of its elements, attributes and `_VALUE` (the root's is a struct).
fn infer_element(o: &Options, doc: &Doc, n: usize, root: bool) -> Inferred {
    let node = &doc.nodes[n];
    let mut fields = vec![];
    for &c in &node.children {
        let child = &doc.nodes[c];
        match child.kind {
            Kind::Element => add(o, &mut fields, &child.name, infer_element(o, doc, c, false)),
            Kind::Text if !blank(&child.value) => add(o, &mut fields, &o.value_tag.clone(), infer_text(o, &child.value)),
            _ => {}
        }
    }
    let attributes = if o.exclude_attributes { &[][..] } else { &node.attrs[..] };
    if !root && attributes.is_empty() {
        match fields.as_slice() {
            [] => return Inferred::Null,
            [(name, t)] if *name == o.value_tag && t.primitive() => return t.clone(),
            _ => {}
        }
    }
    if !root && fields.is_empty() {
        // (an empty element with attributes keeps a NULL `_VALUE`, as Spark's `inferObject` gives it)
        fields.push((o.value_tag.clone(), Inferred::Null));
    }
    for &a in attributes {
        let a = &doc.nodes[a];
        add(o, &mut fields, &o.attribute(&a.name), infer_text(o, &a.value));
    }
    fields.order_by(|a, b| a.0.cmp(&b.0));
    Inferred::Struct(fields)
}

/// Spark's `canonicalizeType`: NULL is a STRING, and a struct with no fields is left out.
fn canonical(t: Inferred) -> Option<Inferred> {
    match t {
        Inferred::Null => Some(Inferred::Text),
        Inferred::Array(e) => canonical(*e).map(|e| Inferred::Array(Box::new(e))),
        Inferred::Struct(f) => {
            let f: Vec<_> = f.into_iter().filter(|(n, _)| !n.is_empty()).filter_map(|(n, t)| canonical(t).map(|t| (n, t))).collect();
            (!f.is_empty()).then_some(Inferred::Struct(f))
        }
        t => Some(t),
    }
}

/// A name as Spark's DDL writes it: in backquotes unless it is letters, digits and `_` (and not digits alone).
pub(super) fn quoted(n: &str) -> String {
    let plain = !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') && !n.bytes().all(|b| b.is_ascii_digit());
    if plain { n.to_string() } else { format!("`{}`", n.replace('`', "``")) }
}

/// Spark's `DataType.sql`.
fn ddl(t: &Inferred) -> String {
    match t {
        Inferred::Null | Inferred::Text => "STRING".into(),
        Inferred::Long => "BIGINT".into(),
        Inferred::Double => "DOUBLE".into(),
        Inferred::Boolean => "BOOLEAN".into(),
        Inferred::Date => "DATE".into(),
        Inferred::Timestamp => "TIMESTAMP".into(),
        Inferred::Array(e) => format!("ARRAY<{}>", ddl(e)),
        Inferred::Struct(f) => format!("STRUCT<{}>", f.iter().map(|(n, t)| format!("{}: {}", quoted(n), ddl(t))).collect::<Vec<_>>().join(", ")),
    }
}

/// Spark's `schema_of_xml`: the DDL of the root element's fields.
fn schema_of(xml: &str, o: &Options, cap: usize) -> Fallible<String> {
    let doc = Doc::read(xml, cap).map_err(|e| if super::xpath::is_limit(&e) { e } else { format!("Invalid XML: {e}") })?;
    let t = infer_element(o, &doc, root_element(&doc), true);
    Ok(ddl(&canonical(t).unwrap_or(Inferred::Struct(vec![]))))
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    Quoted(String),
    Sym(char),
    Number(u8),
    Text,
}

fn ddl_tokens(text: &str) -> Fallible<Vec<Tok>> {
    let cs: Vec<char> = text.chars().collect();
    let (mut i, mut out) = (0, vec![]);
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
        } else if c.is_ascii_digit() {
            let start = i;
            while i < cs.len() && cs[i].is_ascii_digit() {
                i += 1
            }
            let n: String = cs[start..i].iter().collect();
            out.push(Tok::Number(n.parse().map_err(|_| format!("{n} is too large here"))?));
        } else if c.is_alphanumeric() || c == '_' {
            let start = i;
            while i < cs.len() && (cs[i].is_alphanumeric() || cs[i] == '_') {
                i += 1
            }
            out.push(Tok::Word(cs[start..i].iter().collect()));
        } else if c == '`' {
            let mut name = String::new();
            i += 1;
            loop {
                match (cs.get(i), cs.get(i + 1)) {
                    (Some('`'), Some('`')) => {
                        name.push('`');
                        i += 2
                    }
                    (Some('`'), _) => break,
                    (Some(&c), _) => {
                        name.push(c);
                        i += 1
                    }
                    (None, _) => return Err("a `name` isn't closed".into()),
                }
            }
            i += 1;
            out.push(Tok::Quoted(name));
        } else if c == '\'' || c == '"' {
            let end = cs[i + 1..].iter().position(|&d| d == c).ok_or("a comment's text isn't closed")?;
            i += end + 2;
            out.push(Tok::Text);
        } else if "<>(),:".contains(c) {
            out.push(Tok::Sym(c));
            i += 1;
        } else {
            return Err(format!("{c} isn't read in a schema"));
        }
    }
    Ok(out)
}

/// Spark's DDL: `STRUCT<a: BIGINT, …>`, or its fields alone (`a BIGINT, b ARRAY<STRING>`), as the schema of `from_xml`.
pub(super) struct Ddl {
    toks: Vec<Tok>,
    at: usize,
    /// How many ARRAYs and STRUCTs the parser is inside: at most `DEEPEST_TYPE`.
    depth: usize,
}

/// How deep a schema's types may nest. Parsing it, reading a text as it and writing it (`to_xml`) recurse once a level,
/// and an overflowed stack aborts the node (12-04 audit H5). Twice a document's elements (`xpath::DEEPEST`): an
/// element's type is an ARRAY of a STRUCT at most, so what `schema_of_xml` infers is always read back.
const DEEPEST_TYPE: usize = 2 * super::xpath::DEEPEST;

impl Ddl {
    pub(super) fn parse(text: &str) -> Fallible<Fields> {
        let mut p = Ddl { toks: ddl_tokens(text)?, at: 0, depth: 0 };
        let whole_struct = matches!((p.toks.first(), p.toks.get(1)), (Some(Tok::Word(w)), Some(Tok::Sym('<'))) if w.eq_ignore_ascii_case("struct"));
        let fields = if whole_struct {
            match p.data_type()? {
                DataType::Struct(f) => f,
                _ => unreachable!("a struct"),
            }
        } else {
            p.fields(None)?.into()
        };
        if p.at < p.toks.len() {
            return Err(format!("the schema goes on past its end: {text}"));
        }
        if fields.is_empty() {
            return Err("the schema has no fields".into());
        }
        Ok(fields)
    }

    /// A whole schema as `from_json` takes it: a MAP<K, V> or an ARRAY<T>, or else a struct's fields (or STRUCT<…>). A MAP's
    /// key is typed as any other (the caller refuses a key that isn't STRING); a MAP inside is refused as `data_type` refuses it.
    pub(super) fn top(text: &str) -> Fallible<DataType> {
        let mut p = Ddl { toks: ddl_tokens(text)?, at: 0, depth: 0 };
        let opens = |p: &Ddl, w: &str| matches!(p.toks.get(p.at), Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w)) && p.toks.get(p.at + 1) == Some(&Tok::Sym('<'));
        let t = if opens(&p, "map") {
            p.next();
            p.expect('<')?;
            let key = p.data_type()?;
            p.expect(',')?;
            let value = p.data_type()?;
            p.expect('>')?;
            let entry = Field::new("entries", DataType::Struct(vec![Field::new("key", key, false), Field::new("value", value, true)].into()), false);
            DataType::Map(Arc::new(entry), false)
        } else if opens(&p, "array") {
            p.data_type()?
        } else {
            return Ok(DataType::Struct(Self::parse(text)?));
        };
        if p.at < p.toks.len() {
            return Err(format!("the schema goes on past its end: {text}"));
        }
        Ok(t)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn eat(&mut self, t: &Tok) -> bool {
        let here = self.toks.get(self.at) == Some(t);
        self.at += here as usize;
        here
    }

    fn eat_word(&mut self, w: &str) -> bool {
        let here = matches!(self.toks.get(self.at), Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w));
        self.at += here as usize;
        here
    }

    fn expect(&mut self, c: char) -> Fallible<()> {
        if self.eat(&Tok::Sym(c)) { Ok(()) } else { Err(format!("{c} was expected in the schema")) }
    }

    fn number(&mut self) -> Fallible<u8> {
        match self.next() {
            Some(Tok::Number(n)) => Ok(n),
            _ => Err("a number was expected in the schema".into()),
        }
    }

    /// `f`, one ARRAY or STRUCT deeper: an error past `DEEPEST_TYPE`.
    fn deeper<T>(&mut self, f: impl FnOnce(&mut Self) -> Fallible<T>) -> Fallible<T> {
        if self.depth == DEEPEST_TYPE {
            return Err(format!("the schema nests more than {DEEPEST_TYPE} types deep"));
        }
        self.depth += 1;
        let t = f(self);
        self.depth -= 1;
        t
    }

    fn fields(&mut self, close: Option<char>) -> Fallible<Vec<Field>> {
        let mut fields = vec![];
        if close.is_some_and(|c| self.toks.get(self.at) == Some(&Tok::Sym(c))) {
            return Ok(fields);
        }
        loop {
            let name = match self.next() {
                Some(Tok::Word(w) | Tok::Quoted(w)) => w,
                _ => return Err("a field's name was expected in the schema".into()),
            };
            self.eat(&Tok::Sym(':'));
            let t = self.data_type()?;
            if self.eat_word("not") && !self.eat_word("null") {
                return Err("NOT NULL was expected in the schema".into());
            }
            if self.eat_word("comment") && !self.eat(&Tok::Text) {
                return Err("a comment's text was expected in the schema".into());
            }
            fields.push(Field::new(name, t, true));
            if !self.eat(&Tok::Sym(',')) {
                return Ok(fields);
            }
        }
    }

    fn data_type(&mut self) -> Fallible<DataType> {
        let name = match self.next() {
            Some(Tok::Word(w)) => w.to_ascii_uppercase(),
            _ => return Err("a type was expected in the schema".into()),
        };
        Ok(match name.as_str() {
            "BOOLEAN" => DataType::Boolean,
            "TINYINT" | "BYTE" => DataType::Int8,
            "SMALLINT" | "SHORT" => DataType::Int16,
            "INT" | "INTEGER" => DataType::Int32,
            "BIGINT" | "LONG" => DataType::Int64,
            "FLOAT" | "REAL" => DataType::Float32,
            "DOUBLE" => DataType::Float64,
            "STRING" => DataType::Utf8,
            "DATE" => DataType::Date32,
            "TIMESTAMP" | "TIMESTAMP_LTZ" | "TIMESTAMP_NTZ" => DataType::Timestamp(TimeUnit::Microsecond, None),
            "VARCHAR" | "CHAR" => {
                self.expect('(')?;
                self.number()?;
                self.expect(')')?;
                DataType::Utf8
            }
            "DECIMAL" | "DEC" | "NUMERIC" => {
                let (mut p, mut s) = (10, 0);
                if self.eat(&Tok::Sym('(')) {
                    p = self.number()?;
                    if self.eat(&Tok::Sym(',')) {
                        s = self.number()?;
                    }
                    self.expect(')')?;
                }
                if p == 0 || p > 38 || s > p {
                    return Err(format!("DECIMAL({p}, {s}) isn't a decimal Spark has"));
                }
                DataType::Decimal128(p, s as i8)
            }
            "ARRAY" => {
                self.expect('<')?;
                let e = self.deeper(|p| p.data_type())?;
                self.expect('>')?;
                DataType::List(Arc::new(Field::new_list_field(e, true)))
            }
            "STRUCT" => {
                self.expect('<')?;
                let f = self.deeper(|p| p.fields(Some('>')))?;
                self.expect('>')?;
                DataType::Struct(f.into())
            }
            "MAP" => return Err("a MAP isn't read from text here: read its entries as a STRUCT".into()),
            "BINARY" => return Err("BINARY isn't read from text here".into()),
            other => return Err(format!("{other} isn't a type of Spark's")),
        })
    }
}

pub(super) fn typed_null(t: &DataType) -> ScalarValue {
    ScalarValue::try_from(t).unwrap_or(ScalarValue::Null)
}

/// A text as a value of `t`, NULL where it is empty or isn't one (Spark's PERMISSIVE mode).
fn value_of(o: &Options, text: &str, t: &DataType) -> ScalarValue {
    let v = o.text(text);
    if let (DataType::Timestamp(..), true) = (t, o.zone.is_some() || o.pattern.is_some()) {
        return super::zones::field_timestamp(v, &o.zone.unwrap_or_else(super::zones::utc), o.pattern.as_deref()).unwrap_or_else(|| typed_null(t));
    }
    match t {
        _ if v.is_empty() => typed_null(t),
        DataType::Utf8 => ScalarValue::Utf8(Some(v.to_string())),
        DataType::Boolean => match v.to_ascii_lowercase().as_str() {
            "true" => ScalarValue::Boolean(Some(true)),
            "false" => ScalarValue::Boolean(Some(false)),
            _ => typed_null(t),
        },
        _ => ScalarValue::Utf8(Some(v.to_string())).cast_to(t).unwrap_or_else(|_| typed_null(t)),
    }
}

/// An element's own text (not its elements').
fn own_text(doc: &Doc, n: usize) -> String {
    doc.nodes[n].children.iter().map(|&c| &doc.nodes[c]).filter(|c| c.kind == Kind::Text).map(|c| c.value.as_str()).collect()
}

/// An element read as `t`.
fn read_value(o: &Options, doc: &Doc, n: usize, t: &DataType) -> Result<ScalarValue> {
    Ok(match t {
        DataType::Struct(fields) => read_struct(o, Some((doc, n)), fields)?,
        DataType::List(e) => ScalarValue::List(ScalarValue::new_list_nullable(&[read_value(o, doc, n, e.data_type())?], e.data_type())),
        _ => value_of(o, &own_text(doc, n), t),
    })
}

/// An element read as a struct of `fields`: its attributes (`_name`), its elements by name (each one an element of an
/// ARRAY field, the last one otherwise) and its text (`_VALUE`). None: text that isn't XML, every field NULL.
fn read_struct(o: &Options, at_node: Option<(&Doc, usize)>, fields: &Fields) -> Result<ScalarValue> {
    enum Slot {
        Missing,
        One(ScalarValue),
        Many(Vec<ScalarValue>),
    }
    // (an ARRAY field gathers its elements; any other keeps the last)
    let mut slots: Vec<Slot> = fields.iter().map(|f| if matches!(f.data_type(), DataType::List(_)) { Slot::Many(vec![]) } else { Slot::Missing }).collect();
    let mut seen = vec![false; fields.len()];
    if let Some((doc, n)) = at_node {
        let at = |name: &str| fields.iter().position(|f| f.name() == name);
        let mut put = |slots: &mut Vec<Slot>, i: usize, v: ScalarValue| {
            seen[i] = true;
            match &mut slots[i] {
                Slot::Many(vs) => vs.push(v),
                s => *s = Slot::One(v),
            }
        };
        let node = &doc.nodes[n];
        if !o.exclude_attributes {
            for &a in &node.attrs {
                let a = &doc.nodes[a];
                if let Some(i) = at(&o.attribute(&a.name)) {
                    let v = value_of(o, &a.value, element_type(fields[i].data_type()));
                    put(&mut slots, i, v)
                }
            }
        }
        for &c in &node.children {
            let child = &doc.nodes[c];
            let (i, v) = match child.kind {
                Kind::Element => match at(&child.name) {
                    Some(i) => (i, read_value(o, doc, c, element_type(fields[i].data_type()))?),
                    None => continue,
                },
                Kind::Text if !blank(&child.value) => match at(&o.value_tag) {
                    Some(i) => (i, value_of(o, &child.value, element_type(fields[i].data_type()))),
                    None => continue,
                },
                _ => continue,
            };
            put(&mut slots, i, v)
        }
    }
    let mut b = ScalarStructBuilder::new();
    for ((f, s), seen) in fields.iter().zip(slots).zip(seen) {
        let v = match s {
            _ if !seen => typed_null(f.data_type()),
            Slot::Missing => typed_null(f.data_type()),
            Slot::One(v) => v,
            Slot::Many(vs) => ScalarValue::List(ScalarValue::new_list_nullable(&vs, element_type(f.data_type()))),
        };
        b = b.with_scalar(f.clone(), v);
    }
    b.build()
}

/// An ARRAY field's element type (what each of its elements is read as), any other field's own.
fn element_type(t: &DataType) -> &DataType {
    match t {
        DataType::List(e) => e.data_type(),
        t => t,
    }
}

/// Spark's `from_xml` of one text.
fn from_one(o: &Options, xml: &str, fields: &Fields, cap: usize) -> Result<ScalarValue> {
    match Doc::read(xml, cap) {
        Ok(doc) => read_struct(o, Some((&doc, root_element(&doc))), fields),
        Err(e) if super::xpath::is_limit(&e) => exec_err!("{e}"), // (past its memory or nested too deep: the query stops, never a row of NULLs)
        Err(_) => read_struct(o, None, fields),
    }
}

/// XML's escapes of a text (and, in an attribute, of a quote).
fn escaped(s: &str, attribute: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' if attribute => out.push_str("&quot;"),
            c => out.push(c),
        }
    }
    out
}

/// A value's text in XML, as Spark writes it.
fn text_of(o: &Options, a: &ArrayRef, r: usize) -> Result<String> {
    if let (DataType::Timestamp(..), Some(pattern)) = (a.data_type(), &o.pattern) {
        let micros = datafusion::arrow::compute::cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
        let micros = micros.as_primitive::<TimestampMicrosecondType>().value(r);
        return super::zones::pattern_text(micros, &o.zone.unwrap_or_else(super::zones::utc), pattern).ok_or_else(|| exec_datafusion_err!("to_xml: {micros} microseconds since 1970 is no timestamp"));
    }
    if let DataType::Timestamp(TimeUnit::Microsecond, None) = a.data_type() {
        return timestamp_text(a.as_primitive::<TimestampMicrosecondType>().value(r), o.zone.as_ref());
    }
    Ok(match a.data_type() {
        DataType::Float64 => super::csv::java(a.as_primitive::<datafusion::arrow::datatypes::Float64Type>().value(r)),
        DataType::Float32 => super::csv::java(a.as_primitive::<datafusion::arrow::datatypes::Float32Type>().value(r)), // (Java's Float.toString: a FLOAT's own shortest digits)
        _ => datafusion::arrow::util::display::array_value_to_string(a, r)?,
    })
}

/// A TIMESTAMP's text as Spark's XML writes it, `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`: its wall-clock time in the zone (UTC where
/// there is none) and the zone's offset there, `Z` where it is UTC's.
pub(super) fn timestamp_text(micros: i64, zone: Option<&Tz>) -> Result<String> {
    use chrono::Offset;
    let utc = chrono::DateTime::from_timestamp_micros(micros).ok_or_else(|| exec_datafusion_err!("to_xml: {micros} microseconds since 1970 is no timestamp"))?;
    let tz = zone.copied().unwrap_or_else(super::zones::utc);
    let local = utc.with_timezone(&tz);
    let off = local.offset().fix().local_minus_utc();
    let xxx = match off {
        0 => "Z".to_string(),
        _ => format!("{}{:02}:{:02}", if off < 0 { '-' } else { '+' }, off.abs() / 3600, off.abs() % 3600 / 60),
    };
    Ok(format!("{}{xxx}", local.naive_local().format("%Y-%m-%dT%H:%M:%S%.3f")))
}

/// Spark's `to_xml` of one struct: `tag` and its fields, a line each, indented by four spaces a level.
fn write_struct(o: &Options, out: &mut String, tag: &str, s: &StructArray, r: usize, depth: usize) -> Result<()> {
    let indent = "    ".repeat(depth);
    out.push('<');
    out.push_str(tag);
    let mut value = None;
    let mut inner = vec![];
    for (f, col) in s.fields().iter().zip(s.columns()) {
        if col.is_null(r) {
            continue;
        }
        if *f.name() == o.value_tag {
            value = Some(text_of(o, col, r)?);
        } else if let Some(name) = f.name().strip_prefix(o.prefix.as_str()).filter(|_| !o.prefix.is_empty()) {
            out.push_str(&format!(" {name}=\"{}\"", escaped(&text_of(o, col, r)?, true)));
        } else {
            inner.push((f.name().as_str(), col));
        }
    }
    out.push('>');
    if let Some(v) = value {
        out.push_str(&escaped(&v, false));
    }
    for (name, col) in &inner {
        write_field(o, out, name, col, r, depth + 1)?;
    }
    if !inner.is_empty() {
        out.push('\n');
        out.push_str(&indent);
    }
    out.push_str(&format!("</{tag}>"));
    Ok(())
}

fn write_field(o: &Options, out: &mut String, name: &str, col: &ArrayRef, r: usize, depth: usize) -> Result<()> {
    let indent = "    ".repeat(depth);
    match col.data_type() {
        DataType::List(_) | DataType::LargeList(_) => {
            let items = match col.data_type() {
                DataType::List(_) => col.as_list::<i32>().value(r),
                _ => col.as_list::<i64>().value(r),
            };
            for i in (0..items.len()).filter(|&i| !items.is_null(i)) {
                write_field(o, out, name, &items, i, depth)?;
            }
        }
        DataType::Struct(_) => {
            out.push('\n');
            out.push_str(&indent);
            write_struct(o, out, name, col.as_struct(), r, depth)?;
        }
        DataType::Map(..) => {
            let entries = col.as_map().value(r);
            let (k, v) = (entries.column(0).clone(), entries.column(1).clone());
            out.push_str(&format!("\n{indent}<{name}>"));
            for i in (0..k.len()).filter(|&i| !v.is_null(i)) {
                write_field(o, out, &text_of(o, &k, i)?, &v, i, depth + 1)?;
            }
            out.push_str(&format!("\n{indent}</{name}>"));
        }
        _ => out.push_str(&format!("\n{indent}<{name}>{}</{name}>", escaped(&text_of(o, col, r)?, false))),
    }
    Ok(())
}

pub(super) fn signature() -> Signature {
    Signature::user_defined(Volatility::Immutable)
}

pub(super) fn text(t: &DataType) -> bool {
    matches!(t, DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// The options' types as they are: a map (or NULL).
pub(super) fn options_type(name: &str, t: &DataType) -> Result<DataType> {
    match t {
        DataType::Map(..) | DataType::Null => Ok(t.clone()),
        _ => plan_err!("{name}: the options are a map of text to text, not {}", super::functions::spark_type(t)),
    }
}

/// Spark's `schema_of_xml(xml[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSchemaOfXml {
    signature: Signature,
    /// A document's bytes at most (`Doc::read`).
    cap: usize,
}

impl SparkSchemaOfXml {
    pub(super) fn new(cap: usize) -> Self {
        SparkSchemaOfXml { signature: signature(), cap }
    }
}

impl ScalarUDFImpl for SparkSchemaOfXml {
    fn name(&self) -> &str {
        "spark_schema_of_xml"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] if text(x) => Ok(vec![DataType::Utf8]),
            [x, m] if text(x) => Ok(vec![DataType::Utf8, options_type("schema_of_xml", m)?]),
            [x, ..] if types.len() <= 2 => plan_err!("schema_of_xml(xml): xml is a string, not {}", super::functions::spark_type(x)),
            _ => plan_err!("schema_of_xml takes one or two arguments: schema_of_xml(xml[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let o = options(args.args.get(1), "schema_of_xml")?;
        let xml = match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Utf8(x)) => x.clone(),
            ColumnarValue::Scalar(_) => None,
            ColumnarValue::Array(_) => return exec_err!("schema_of_xml(xml): the xml is a literal, as Spark's"),
        };
        let ddl = match xml {
            Some(x) => Some(schema_of(&x, &o, self.cap).map_err(|e| exec_datafusion_err!("schema_of_xml: {e}"))?),
            None => None,
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(ddl)))
    }
}

/// Spark's `from_xml(xml, schema[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkFromXml {
    signature: Signature,
    /// A document's bytes at most (`Doc::read`).
    cap: usize,
}

impl SparkFromXml {
    pub(super) fn new(cap: usize) -> Self {
        SparkFromXml { signature: signature(), cap }
    }
}

impl ScalarUDFImpl for SparkFromXml {
    fn name(&self) -> &str {
        "spark_from_xml"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x, s] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [x, s, m] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8, options_type("from_xml", m)?]),
            [x, s, ..] if types.len() <= 3 => plan_err!("from_xml(xml, schema): xml and schema are strings, not {} and {}", super::functions::spark_type(x), super::functions::spark_type(s)),
            _ => plan_err!("from_xml takes two or three arguments: from_xml(xml, schema[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("from_xml's type is its schema's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ddl = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)))) => s,
            _ => return plan_err!("from_xml(xml, schema): the schema is a literal, as Spark's: a DDL string (STRUCT<a: BIGINT>, or a BIGINT), or schema_of_xml of a literal"),
        };
        let fields = Ddl::parse(ddl).map_err(|e| datafusion::error::DataFusionError::Plan(format!("from_xml(xml, schema): {e}")))?;
        Ok(Arc::new(Field::new(self.name(), DataType::Struct(fields), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Struct(fields) = args.return_field.data_type().clone() else { return internal_err!("from_xml gives a struct") };
        let o = options(args.args.get(2), "from_xml")?;
        let n = args.number_rows;
        let xml = args.args[0].to_array(n)?;
        let xml = xml.as_string::<i32>();
        let rows = (0..n)
            .map(|r| if xml.is_null(r) { Ok(ScalarStructBuilder::new_null(fields.clone())) } else { from_one(&o, xml.value(r), &fields, self.cap) })
            .collect::<Result<Vec<_>>>()?;
        Ok(ColumnarValue::Array(ScalarValue::iter_to_array(rows)?))
    }
}

/// Spark's `to_xml(struct[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToXml {
    signature: Signature,
}

impl SparkToXml {
    pub(super) fn new() -> Self {
        SparkToXml { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkToXml {
    fn name(&self) -> &str {
        "spark_to_xml"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [s @ DataType::Struct(_)] => Ok(vec![s.clone()]),
            [s @ DataType::Struct(_), m] => Ok(vec![s.clone(), options_type("to_xml", m)?]),
            [t, ..] if types.len() <= 2 => plan_err!("to_xml(struct): the value is a struct, not {}", super::functions::spark_type(t)),
            _ => plan_err!("to_xml takes one or two arguments: to_xml(struct[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let o = options(args.args.get(1), "to_xml")?;
        let n = args.number_rows;
        let s = args.args[0].to_array(n)?;
        let s = s.as_struct();
        let out = (0..n)
            .map(|r| {
                if s.is_null(r) {
                    return Ok(None);
                }
                let mut out = String::new();
                write_struct(&o, &mut out, &o.row_tag, s, r, 0)?;
                Ok(Some(out))
            })
            .collect::<Result<StringArray>>()?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// A literal's text: `'…'`.
fn literal(e: &FunctionArg) -> Option<String> {
    match e {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => match &v.value {
            ast::Value::SingleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn arguments(f: &ast::Function) -> Option<&[FunctionArg]> {
    match &f.args {
        FunctionArguments::List(l) if f.over.is_none() && f.filter.is_none() && l.clauses.is_empty() => Some(&l.args),
        _ => None,
    }
}

/// A literal map's pairs: `map(make_array('k', …), make_array('v', …))`, as F writes it, or `map('k', 'v', …)`.
pub(super) fn literal_map(e: &FunctionArg) -> Option<Vec<(String, String)>> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(f))) = e else { return None };
    let args = arguments(f)?;
    if crate::text::object(&f.name) != "map" {
        return None;
    }
    let texts = |a: &FunctionArg| -> Option<Vec<String>> {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(g))) = a else { return None };
        (crate::text::object(&g.name) == "make_array").then(|| arguments(g)?.iter().map(literal).collect::<Option<Vec<_>>>()).flatten()
    };
    match args {
        [k, v] if texts(k).is_some() => Some(texts(k)?.into_iter().zip(texts(v)?).collect()),
        _ if args.len() % 2 == 0 => args.chunks(2).map(|kv| Some((literal(&kv[0])?, literal(&kv[1])?))).collect(),
        _ => None,
    }
}

/// The functions whose schema of a literal is folded (`fold`): each name, and its answer of a text and its options.
type Infers = fn(&str, &[(String, String)]) -> Fallible<String>;
/// (An XML literal is read as the statement is planned: held to the process's share, no session's at hand.)
const SCHEMAS: [(&str, Infers); 2] = [
    ("spark_schema_of_xml", |x, pairs| Options::of(pairs).and_then(|o| schema_of(x, &o, crate::string_agg::cap(&Default::default())))),
    ("spark_schema_of_csv", super::csv::schema_text),
];

/// `spark_schema_of_xml('…'[, options])` (and `spark_schema_of_csv`'s) of literals, written as its answer: a schema
/// `spark_from_xml` (`spark_from_csv`) reads when its query is planned, as Spark's `from_xml` folds its schema. Anything
/// else is left to the function (which says why).
pub(super) fn fold(stmts: &mut [ast::Statement]) -> anyhow::Result<bool> {
    let mut changed = false;
    for s in stmts.iter_mut() {
        if let ControlFlow::Break(e) = crate::walk::visit_expressions_mut(s, |e: &mut Expr| {
            let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
            let name = crate::text::object(&f.name);
            let Some(&(_, infer)) = SCHEMAS.iter().find(|(n, _)| *n == name) else { return ControlFlow::Continue(()) };
            let (xml, pairs) = match arguments(f) {
                Some([x]) => (literal(x), Some(vec![])),
                Some([x, m]) => (literal(x), literal_map(m)),
                _ => (None, None),
            };
            let (Some(xml), Some(pairs)) = (xml, pairs) else { return ControlFlow::Continue(()) };
            match infer(&xml, &pairs) {
                Ok(schema) => match super::expr(&format!("'{}'", schema.replace('\'', "''"))) {
                    Ok(x) => {
                        *e = x;
                        changed = true;
                        ControlFlow::Continue(())
                    }
                    Err(err) => ControlFlow::Break(err),
                },
                Err(m) => ControlFlow::Break(anyhow::anyhow!("{}: {m}", name.trim_start_matches("spark_"))),
            }
        }) {
            return Err(e);
        }
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(xml: &str, pairs: &[(&str, &str)]) -> String {
        let pairs: Vec<_> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        schema_of(xml, &Options::of(&pairs).unwrap(), usize::MAX).unwrap()
    }

    #[test]
    fn schema_of_xml_as_spark_infers_it() {
        // (PySpark's docstrings)
        assert_eq!(schema("<p><a>1</a></p>", &[]), "STRUCT<a: BIGINT>");
        assert_eq!(schema("<p><a>1</a><a>2</a></p>", &[]), "STRUCT<a: ARRAY<BIGINT>>");
        assert_eq!(schema("<p><a attr=\"2\">1</a></p>", &[("excludeAttribute", "true")]), "STRUCT<a: BIGINT>");
        assert_eq!(schema("<root><person><name>Alice</name><age>30</age></person></root>", &[]), "STRUCT<person: STRUCT<age: BIGINT, name: STRING>>");
        assert_eq!(schema("<data><values><value>1</value><value>2</value></values></data>", &[]), "STRUCT<values: STRUCT<value: ARRAY<BIGINT>>>");
        // (attributes, the value tag, joined types, an empty element, dates and booleans)
        assert_eq!(schema("<p id='7'><a attr=\"2\">1</a><b>1.5</b><b>2</b><c/><d>true</d><e>2020-01-31</e><f>2020-01-31T10:00:00Z</f><g>x y</g></p>", &[]),
                   "STRUCT<_id: BIGINT, a: STRUCT<_VALUE: BIGINT, _attr: BIGINT>, b: ARRAY<DOUBLE>, c: STRING, d: BOOLEAN, e: DATE, f: TIMESTAMP, g: STRING>");
        assert_eq!(schema("<p><a>1</a><a>x</a><b x='1'/><b>2</b><my-c>3</my-c></p>", &[]), "STRUCT<a: ARRAY<STRING>, b: ARRAY<STRUCT<_VALUE: BIGINT, _x: BIGINT>>, `my-c`: BIGINT>");
        assert!(schema_of("<p>", &Options::default(), usize::MAX).is_err());
    }

    #[test]
    fn spark_s_ddl_reads_as_its_types() {
        let f = Ddl::parse("STRUCT<a: BIGINT, `b c`: ARRAY<STRUCT<d: DECIMAL(5, 2), e: STRING NOT NULL COMMENT 'x'>>>").unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[1].name(), "b c");
        assert_eq!(Ddl::parse("a INT, b: timestamp").unwrap()[1].data_type(), &DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(Ddl::parse("struct<a:bigint,b:array<string>>").unwrap().len(), 2);
        for bad in ["", "STRUCT<>", "a MAP<STRING, INT>", "a BIGINT,", "STRUCT<a: BIGINT> x", "a WHAT"] {
            assert!(Ddl::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn from_xml_reads_the_schema_s_fields() {
        let o = Options::default();
        let fields = Ddl::parse("a ARRAY<BIGINT>, b STRUCT<_x: INT, _VALUE: STRING>, c DOUBLE, d BOOLEAN").unwrap();
        let cells = |v: ScalarValue| match v {
            ScalarValue::Struct(s) => (0..s.num_columns()).map(|i| datafusion::arrow::util::display::array_value_to_string(s.column(i), 0).unwrap()).collect::<Vec<_>>(),
            _ => unreachable!(),
        };
        let v = from_one(&o, "<p><a>1</a><a> 2 </a><b x='3'>t</b><c>oops</c><d>TRUE</d></p>", &fields, usize::MAX).unwrap();
        assert_eq!(cells(v), ["[1, 2]", "{_x: 3, _VALUE: t}", "", "true"]);
        assert_eq!(cells(from_one(&o, "<p>", &fields, usize::MAX).unwrap()), ["", "", "", ""]); // (text that isn't XML: NULL fields)
        assert_eq!(cells(from_one(&o, "<p/>", &fields, usize::MAX).unwrap()), ["", "", "", ""]);
        // (past its share of memory the query stops, as Spark's would run out: never a row of NULLs, 12-02 audit M8)
        let e = from_one(&o, "<p><a>1</a><a>2</a></p>", &fields, 100).unwrap_err().to_string();
        assert!(e.contains("out of memory: an XML document's nodes"), "{e}");
    }

    #[test]
    fn from_xml_and_to_xml_read_a_timestamp_in_the_time_zone_option() {
        let opts = |pairs: &[(&str, &str)]| Options::of(&pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>()).unwrap();
        let micros = |s: &str| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros();
        let fields = Ddl::parse("t TIMESTAMP").unwrap();
        let read = |o: &Options| match from_one(o, "<a><t>2024-01-01 10:00:00</t></a>", &fields, usize::MAX).unwrap() {
            ScalarValue::Struct(s) => ScalarValue::try_from_array(s.column(0), 0).unwrap(),
            _ => unreachable!("a struct"),
        };
        let ts = |us: i64| ScalarValue::TimestampMicrosecond(Some(us), None);
        assert_eq!(read(&opts(&[("timeZone", "America/Los_Angeles")])), ts(micros("2024-01-01 18:00:00"))); // (PST, -08:00)
        assert_eq!(read(&opts(&[])), ts(micros("2024-01-01 10:00:00")));
        assert!(Options::of(&[("timeZone".into(), "Mars/Olympus".into())]).unwrap_err().contains("the option timeZone is a zone, not Mars/Olympus"));
        // (to_xml writes the instant's wall-clock time in the zone, as its text)
        let s = StructArray::from(vec![(Arc::new(Field::new("t", DataType::Timestamp(TimeUnit::Microsecond, None), true)), Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(vec![micros("2024-01-01 18:00:00")])) as ArrayRef)]);
        let written = |o: &Options| {
            let mut out = String::new();
            write_struct(o, &mut out, &o.row_tag, &s, 0, 0).unwrap();
            out
        };
        // (as Spark 4.0.1 writes it under America/Los_Angeles, and under UTC)
        assert_eq!(written(&opts(&[("timeZone", "America/Los_Angeles")])), "<ROW>\n    <t>2024-01-01T10:00:00.000-08:00</t>\n</ROW>");
        // (a timestampFormat reads and writes the pattern: from_xml's `26/08/2015` is 2015-08-26, to_xml writes it back)
        let dated = Ddl::parse("t TIMESTAMP").unwrap();
        let day = match from_one(&opts(&[("timestampFormat", "dd/MM/yyyy")]), "<a><t>26/08/2015</t></a>", &dated, usize::MAX).unwrap() {
            ScalarValue::Struct(s) => ScalarValue::try_from_array(s.column(0), 0).unwrap(),
            _ => unreachable!("a struct"),
        };
        assert_eq!(day, ts(micros("2015-08-26 00:00:00")));
        let sum = StructArray::from(vec![(Arc::new(Field::new("t", DataType::Timestamp(TimeUnit::Microsecond, None), true)), Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(vec![micros("2015-08-26 00:00:00")])) as ArrayRef)]);
        let mut out = String::new();
        write_struct(&opts(&[("timestampFormat", "dd/MM/yyyy")]), &mut out, "ROW", &sum, 0, 0).unwrap();
        assert_eq!(out, "<ROW>\n    <t>26/08/2015</t>\n</ROW>"); // (to_xml(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), map('timestampFormat', 'dd/MM/yyyy')))
        assert_eq!(written(&opts(&[])), "<ROW>\n    <t>2024-01-01T18:00:00.000Z</t>\n</ROW>");
    }

    #[test]
    fn a_document_or_schema_nested_too_deep_is_refused_not_overflowed() {
        use super::super::xpath::DEEPEST;
        // (on a thread with 4 MiB of stack, half of a query worker's, as `xpath.rs`'s deep tests)
        let run = std::thread::Builder::new().stack_size(4 << 20).spawn(move || {
            let o = Options::default();
            let fields = Ddl::parse("a STRING").unwrap();
            let deep = format!("{}{}", "<a>".repeat(100_000), "</a>".repeat(100_000));
            let e = schema_of(&deep, &o, usize::MAX).err().unwrap_or_default();
            assert!(e.starts_with("an XML document nests"), "{e}");
            assert!(from_one(&o, &deep, &fields, usize::MAX).is_err());
            for k in [DEEPEST_TYPE + 1, 100_000] {
                let arrays = format!("a {}INT{}", "ARRAY<".repeat(k), ">".repeat(k));
                assert_eq!(Ddl::parse(&arrays).err(), Some(format!("the schema nests more than {DEEPEST_TYPE} types deep")), "{k}");
                let structs = format!("{}{}", "STRUCT<a: ".repeat(k), ">".repeat(k));
                assert_eq!(Ddl::parse(&structs).err(), Some(format!("the schema nests more than {DEEPEST_TYPE} types deep")), "{k}");
            }
            assert!(Ddl::parse(&format!("a {}INT{}", "ARRAY<".repeat(DEEPEST_TYPE), ">".repeat(DEEPEST_TYPE))).is_ok());
            let doc = format!("<r>{}1{}</r>", "<a>".repeat(DEEPEST - 1), "</a>".repeat(DEEPEST - 1));
            assert!(Ddl::parse(&schema_of(&doc, &o, usize::MAX).unwrap()).is_ok());
        });
        run.unwrap().join().unwrap();
    }

    #[test]
    fn to_xml_writes_as_spark_does() {
        let s = StructArray::from(vec![
            (Arc::new(Field::new("age", DataType::Int64, true)), Arc::new(datafusion::arrow::array::Int64Array::from(vec![2])) as ArrayRef),
            (Arc::new(Field::new("name", DataType::Utf8, true)), Arc::new(StringArray::from(vec!["Al<ice"])) as ArrayRef),
            (Arc::new(Field::new("_id", DataType::Float64, true)), Arc::new(datafusion::arrow::array::Float64Array::from(vec![1e20])) as ArrayRef),
        ]);
        let mut out = String::new();
        let o = Options::of(&[("rowTag".into(), "person".into())]).unwrap();
        write_struct(&o, &mut out, &o.row_tag, &s, 0, 0).unwrap();
        assert_eq!(out, "<person id=\"1.0E20\">\n    <age>2</age>\n    <name>Al&lt;ice</name>\n</person>");
    }
}
