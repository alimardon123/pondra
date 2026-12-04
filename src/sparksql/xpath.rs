//! Spark's `xpath`, `xpath_boolean`, `xpath_double`, `xpath_number`, `xpath_float`, `xpath_int`, `xpath_long`,
//! `xpath_short` and `xpath_string`, as `spark_xpath`, … (Pondra's own SQL keeps the names free). Spark SQL's calls and
//! pondra.spark's `F.xpath`, … are these, through `Spark::names`.
//!
//! As Spark's `UDFXPathUtil`, which is the JDK's XPath 1.0 on a namespace-aware DOM that refuses a DOCTYPE:
//! - the text is read as XML, an error where it isn't, and the path is evaluated at the document;
//! - an empty text or path is NULL, and the path is a literal;
//! - the answer is cast as Java casts a double: `xpath_int` of NaN is 0 and of 1e10 is 2147483647, and `xpath_short` is
//!   that int's low 16 bits;
//! - `xpath` gives each node's value: a text's, an attribute's, a comment's, and NULL for an element.
//!
//! A name in a path matches only an element in no namespace, as the JDK's does without a namespace context (which Spark
//! doesn't set), so a prefix in a path is an error.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{exec_datafusion_err, exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use quick_xml::events::{BytesRef, BytesStart, Event};
use std::sync::Arc;

pub(super) type Fallible<T> = std::result::Result<T, String>;

const XML_NS: &str = "http://www.w3.org/XML/1998/namespace";

/// XML's white space.
fn space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

fn utf8(b: &[u8]) -> Fallible<String> {
    std::str::from_utf8(b).map(str::to_string).map_err(|e| e.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Root,
    Element,
    Attribute,
    Text,
    Comment,
    Pi,
}

/// A node of the document. Nodes are kept in document order (an element, its attributes, then its children), so a
/// node's index is its place in that order and its subtree is the run up to `end`.
#[derive(Debug)]
pub(super) struct Node {
    pub(super) kind: Kind,
    parent: usize,
    end: usize,
    /// An element's or attribute's name as written (`p:a`), a processing instruction's target.
    pub(super) name: String,
    /// The URI of its namespace, "" for none.
    ns: String,
    /// A text's, attribute's, comment's or processing instruction's.
    pub(super) value: String,
    pub(super) children: Vec<usize>,
    pub(super) attrs: Vec<usize>,
}

impl Node {
    fn new(kind: Kind, parent: usize, at: usize, name: String, ns: String, value: String) -> Node {
        Node { kind, parent, end: at, name, ns, value, children: vec![], attrs: vec![] }
    }

    fn local(&self) -> &str {
        self.name.split_once(':').map_or(self.name.as_str(), |(_, l)| l)
    }
}

pub(super) struct Doc {
    pub(super) nodes: Vec<Node>,
    /// The bytes its nodes hold, about: each node, its place in its parent's list, and its texts.
    bytes: usize,
}

/// What a document past its share of memory answers (`Doc::read`'s `cap`): "out of memory", 53200 at every door.
pub(super) fn too_big(cap: usize) -> String {
    format!(
        "out of memory: an XML document's nodes pass {} MB, an eighth of a partition's share of this node's memory for queries: {}",
        cap >> 20,
        crate::env::raise_memory()
    )
}

/// What a document nested deeper than `DEEPEST` elements answers: reading it, inferring its schema and reading it as one
/// recurse once a level, and an overflowed stack aborts the node, not the query (12-04 audit H5).
fn too_deep_doc() -> String {
    format!("an XML document nests more than {DEEPEST} elements deep")
}

/// Whether `Doc::read`'s error is one of its limits (`too_big`'s or `too_deep_doc`'s), which no caller reads as text
/// that isn't XML: the query stops, never a row of NULLs.
pub(super) fn is_limit(e: &str) -> bool {
    e.starts_with("out of memory: an XML document") || e.starts_with("an XML document nests more than")
}

/// The namespaces declared on each open element, innermost last.
type Scopes = Vec<Vec<(String, String)>>;

impl Doc {
    /// The document of `xml`, or why it isn't one (the JDK's words where it has them). Its nodes are held to `cap` bytes,
    /// a share of the session's query memory (`string_agg::cap`): they are built whole, outside the pool, and a node
    /// takes about 40 times the bytes of `<a/>` (12-02 audit M8).
    pub(super) fn read(xml: &str, cap: usize) -> Fallible<Doc> {
        let mut doc = Doc { nodes: vec![Node::new(Kind::Root, 0, 0, String::new(), String::new(), String::new())], bytes: 0 };
        let mut reader = quick_xml::Reader::from_str(xml);
        let (mut open, mut text, mut roots) = (vec![0usize], String::new(), 0);
        let mut scopes: Scopes = vec![vec![("xml".into(), XML_NS.into())]];
        loop {
            if doc.bytes.saturating_add(text.len()) > cap {
                return Err(too_big(cap));
            }
            let top = *open.last().expect("the document is open");
            let inside = open.len() > 1;
            match reader.read_event().map_err(|e| e.to_string())? {
                Event::Text(t) => {
                    let t = t.xml10_content().map_err(|e| e.to_string())?;
                    if inside {
                        text.push_str(&t)
                    } else if !t.chars().all(space) {
                        return Err(format!("Content is not allowed in {}.", if roots == 0 { "prolog" } else { "trailing section" }));
                    }
                }
                Event::CData(t) if inside => text.push_str(&t.xml10_content().map_err(|e| e.to_string())?),
                Event::GeneralRef(r) if inside => text.push_str(&entity(&r)?),
                Event::CData(_) | Event::GeneralRef(_) => return Err("Content is not allowed outside the root element.".into()),
                Event::Start(_) | Event::Empty(_) if open.len() > DEEPEST => return Err(too_deep_doc()),
                Event::Start(e) => open.push(doc.element(top, &e, &mut scopes, &mut text, &mut roots)?),
                Event::Empty(e) => {
                    let id = doc.element(top, &e, &mut scopes, &mut text, &mut roots)?;
                    doc.close(id, &mut scopes)
                }
                Event::End(_) if inside => {
                    doc.flush(top, &mut text);
                    doc.close(top, &mut scopes);
                    open.pop();
                }
                Event::End(_) => return Err("The markup in the document following the root element must be well-formed.".into()),
                Event::Comment(c) => {
                    doc.flush(top, &mut text);
                    let c = c.decode().map_err(|e| e.to_string())?.into_owned();
                    doc.push(top, Kind::Comment, String::new(), String::new(), c);
                }
                Event::PI(p) => {
                    doc.flush(top, &mut text);
                    let data = utf8(p.content())?.trim_start_matches(space).to_string();
                    doc.push(top, Kind::Pi, utf8(p.target())?, String::new(), data);
                }
                Event::Decl(_) => {}
                Event::DocType(_) => return Err("DOCTYPE is disallowed when the feature \"http://apache.org/xml/features/disallow-doctype-decl\" set to true.".into()),
                Event::Eof => break,
            }
        }
        if open.len() > 1 {
            return Err("XML document structures must start and end within the same entity.".into());
        }
        if roots == 0 {
            return Err("Premature end of file.".into());
        }
        doc.nodes[0].end = doc.nodes.len() - 1;
        Ok(doc)
    }

    fn push(&mut self, parent: usize, kind: Kind, name: String, ns: String, value: String) -> usize {
        let id = self.nodes.len();
        self.bytes += std::mem::size_of::<Node>() + std::mem::size_of::<usize>() + name.len() + ns.len() + value.len();
        self.nodes.push(Node::new(kind, parent, id, name, ns, value));
        let p = &mut self.nodes[parent];
        if kind == Kind::Attribute { p.attrs.push(id) } else { p.children.push(id) }
        id
    }

    /// The text read since the last node, as one text node (adjacent text, CDATA and references are one, as in XPath).
    fn flush(&mut self, parent: usize, text: &mut String) {
        if !text.is_empty() {
            let t = std::mem::take(text);
            self.push(parent, Kind::Text, String::new(), String::new(), t);
        }
    }

    fn element(&mut self, parent: usize, e: &BytesStart, scopes: &mut Scopes, text: &mut String, roots: &mut usize) -> Fallible<usize> {
        self.flush(parent, text);
        if parent == 0 {
            *roots += 1;
            if *roots > 1 {
                return Err("The markup in the document following the root element must be well-formed.".into());
            }
        }
        let name = utf8(e.name().as_ref())?;
        let (mut declared, mut attrs) = (vec![], vec![]);
        for a in e.attributes() {
            let a = a.map_err(|e| e.to_string())?;
            let value = a.normalized_value(quick_xml::XmlVersion::Implicit1_0).map_err(|e| e.to_string())?.into_owned();
            let key = utf8(a.key.as_ref())?;
            match key.strip_prefix("xmlns") {
                Some("") => declared.push((String::new(), value)),
                Some(p) if p.starts_with(':') => declared.push((p[1..].to_string(), value)),
                _ => attrs.push((key, value)),
            }
        }
        scopes.push(declared);
        let ns = bound(scopes, &name, "element")?;
        let id = self.push(parent, Kind::Element, name, ns, String::new());
        for (key, value) in attrs {
            let ns = if key.contains(':') { bound(scopes, &key, "attribute")? } else { String::new() };
            self.push(id, Kind::Attribute, key, ns, value);
        }
        Ok(id)
    }

    fn close(&mut self, id: usize, scopes: &mut Scopes) {
        self.nodes[id].end = self.nodes.len() - 1;
        scopes.pop();
    }

    /// XPath's string-value: an element's (or the document's) text, every text node under it joined.
    pub(super) fn string_value(&self, n: usize) -> String {
        let node = &self.nodes[n];
        match node.kind {
            Kind::Root | Kind::Element => (n + 1..=node.end).map(|m| &self.nodes[m]).filter(|m| m.kind == Kind::Text).map(|m| m.value.as_str()).collect(),
            _ => node.value.clone(),
        }
    }

    /// The DOM's `getNodeValue`, which Spark's `xpath` gives: NULL for an element.
    fn node_value(&self, n: usize) -> Option<String> {
        let node = &self.nodes[n];
        (!matches!(node.kind, Kind::Root | Kind::Element)).then(|| node.value.clone())
    }
}

/// The namespace URI of `name`'s prefix.
fn bound(scopes: &Scopes, name: &str, what: &str) -> Fallible<String> {
    let prefix = name.split_once(':').map_or("", |(p, _)| p);
    match scopes.iter().rev().flat_map(|s| s.iter().rev()).find(|(p, _)| p == prefix) {
        Some((_, uri)) => Ok(uri.clone()),
        None if prefix.is_empty() => Ok(String::new()),
        None => Err(format!("The prefix \"{prefix}\" for {what} \"{name}\" is not bound.")),
    }
}

/// A reference's text: a character's, or one of XML's five entities (there is no DTD to declare more).
fn entity(r: &BytesRef) -> Fallible<String> {
    if let Some(c) = r.resolve_char_ref().map_err(|e| e.to_string())? {
        return Ok(c.to_string());
    }
    let name = r.decode().map_err(|e| e.to_string())?;
    quick_xml::escape::resolve_predefined_entity(&name).map(str::to_string).ok_or_else(|| format!("The entity \"{name}\" was referenced, but not declared."))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Axis {
    Ancestor,
    AncestorOrSelf,
    Attribute,
    Child,
    Descendant,
    DescendantOrSelf,
    Following,
    FollowingSibling,
    Namespace,
    Parent,
    Preceding,
    PrecedingSibling,
    Myself,
}

const AXES: [(&str, Axis); 13] = [
    ("ancestor", Axis::Ancestor),
    ("ancestor-or-self", Axis::AncestorOrSelf),
    ("attribute", Axis::Attribute),
    ("child", Axis::Child),
    ("descendant", Axis::Descendant),
    ("descendant-or-self", Axis::DescendantOrSelf),
    ("following", Axis::Following),
    ("following-sibling", Axis::FollowingSibling),
    ("namespace", Axis::Namespace),
    ("parent", Axis::Parent),
    ("preceding", Axis::Preceding),
    ("preceding-sibling", Axis::PrecedingSibling),
    ("self", Axis::Myself),
];

/// XPath 1.0's functions: each one's name and its fewest and most arguments.
const FUNCTIONS: [(&str, usize, usize); 27] = [
    ("last", 0, 0),
    ("position", 0, 0),
    ("count", 1, 1),
    ("id", 1, 1),
    ("local-name", 0, 1),
    ("namespace-uri", 0, 1),
    ("name", 0, 1),
    ("string", 0, 1),
    ("concat", 2, usize::MAX),
    ("starts-with", 2, 2),
    ("contains", 2, 2),
    ("substring-before", 2, 2),
    ("substring-after", 2, 2),
    ("substring", 2, 3),
    ("string-length", 0, 1),
    ("normalize-space", 0, 1),
    ("translate", 3, 3),
    ("boolean", 1, 1),
    ("not", 1, 1),
    ("true", 0, 0),
    ("false", 0, 0),
    ("lang", 1, 1),
    ("number", 0, 1),
    ("sum", 1, 1),
    ("floor", 1, 1),
    ("ceiling", 1, 1),
    ("round", 1, 1),
];

#[derive(Debug, Clone, PartialEq)]
enum Test {
    Name(String),
    Any,
    Node,
    Text,
    Comment,
    Pi(Option<String>),
}

#[derive(Debug, Clone, PartialEq)]
struct Step {
    axis: Axis,
    test: Test,
    preds: Vec<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Union,
}

#[derive(Debug, Clone, PartialEq)]
enum Start {
    Root,
    Context,
    Of(Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Binary(Op, Box<Expr>, Box<Expr>),
    Neg(Box<Expr>),
    Text(String),
    Number(f64),
    Call(String, Vec<Expr>),
    Filter(Box<Expr>, Vec<Expr>),
    Path(Start, Vec<Step>),
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Open,
    Close,
    OpenBracket,
    CloseBracket,
    Dot,
    DotDot,
    At,
    Comma,
    Slash,
    DoubleSlash,
    Op(Op),
    Star,
    Axis(Axis),
    Name(String),
    NodeType(String),
    Func(String),
    Literal(String),
    Number(f64),
    Var(String),
}

fn name_start(c: char) -> bool {
    c.is_alphabetic() || c == '_' || (!c.is_ascii() && !space(c))
}

fn ncname(cs: &[char], i: &mut usize) -> Fallible<String> {
    let start = *i;
    if !cs.get(start).is_some_and(|&c| name_start(c)) {
        return Err("a name was expected".into());
    }
    while *i < cs.len() && (name_start(cs[*i]) || cs[*i].is_ascii_digit() || matches!(cs[*i], '-' | '.')) {
        *i += 1
    }
    Ok(cs[start..*i].iter().collect())
}

/// XPath 1.0's tokens, with its rule for `*` and names: after a token that ends an operand they are operators.
fn lex(path: &str) -> Fallible<Vec<Tok>> {
    let cs: Vec<char> = path.chars().collect();
    let (mut i, mut out) = (0, Vec::<Tok>::new());
    while i < cs.len() {
        let (c, next) = (cs[i], cs.get(i + 1).copied());
        if space(c) {
            i += 1;
            continue;
        }
        let operator = matches!(out.last(), Some(t) if !matches!(t, Tok::At | Tok::Axis(_) | Tok::Open | Tok::OpenBracket | Tok::Comma | Tok::Op(_) | Tok::Slash | Tok::DoubleSlash));
        let (tok, len) = match (c, next) {
            ('(', _) => (Tok::Open, 1),
            (')', _) => (Tok::Close, 1),
            ('[', _) => (Tok::OpenBracket, 1),
            (']', _) => (Tok::CloseBracket, 1),
            ('@', _) => (Tok::At, 1),
            (',', _) => (Tok::Comma, 1),
            ('|', _) => (Tok::Op(Op::Union), 1),
            ('+', _) => (Tok::Op(Op::Add), 1),
            ('-', _) => (Tok::Op(Op::Sub), 1),
            ('=', _) => (Tok::Op(Op::Eq), 1),
            ('!', Some('=')) => (Tok::Op(Op::Ne), 2),
            ('<', Some('=')) => (Tok::Op(Op::Le), 2),
            ('<', _) => (Tok::Op(Op::Lt), 1),
            ('>', Some('=')) => (Tok::Op(Op::Ge), 2),
            ('>', _) => (Tok::Op(Op::Gt), 1),
            ('/', Some('/')) => (Tok::DoubleSlash, 2),
            ('/', _) => (Tok::Slash, 1),
            ('.', Some('.')) => (Tok::DotDot, 2),
            ('*', _) => (if operator { Tok::Op(Op::Mul) } else { Tok::Star }, 1),
            ('.', d) if !d.is_some_and(|d| d.is_ascii_digit()) => (Tok::Dot, 1),
            ('0'..='9' | '.', _) => {
                let start = i;
                while i < cs.len() && cs[i].is_ascii_digit() {
                    i += 1
                }
                if i < cs.len() && cs[i] == '.' {
                    i += 1;
                    while i < cs.len() && cs[i].is_ascii_digit() {
                        i += 1
                    }
                }
                let s: String = cs[start..i].iter().collect();
                (Tok::Number(s.parse().map_err(|_| format!("{s} isn't a number"))?), 0)
            }
            ('"' | '\'', _) => {
                let end = cs[i + 1..].iter().position(|&d| d == c).ok_or("a string isn't closed")?;
                let s = cs[i + 1..i + 1 + end].iter().collect();
                i += end + 2;
                (Tok::Literal(s), 0)
            }
            ('$', _) => {
                i += 1;
                (Tok::Var(ncname(&cs, &mut i)?), 0)
            }
            _ if name_start(c) => {
                let mut name = ncname(&cs, &mut i)?;
                if operator {
                    let op = match name.as_str() {
                        "and" => Op::And,
                        "or" => Op::Or,
                        "mod" => Op::Mod,
                        "div" => Op::Div,
                        _ => return Err(format!("{name} where an operator was expected")),
                    };
                    (Tok::Op(op), 0)
                } else {
                    if cs.get(i) == Some(&':') && cs.get(i + 1) != Some(&':') {
                        i += 1;
                        name.push(':');
                        if cs.get(i) == Some(&'*') {
                            i += 1;
                            name.push('*')
                        } else {
                            name.push_str(&ncname(&cs, &mut i)?)
                        }
                    }
                    let mut j = i;
                    while j < cs.len() && space(cs[j]) {
                        j += 1
                    }
                    match (cs.get(j), cs.get(j + 1)) {
                        (Some('('), _) if ["comment", "text", "processing-instruction", "node"].contains(&name.as_str()) => (Tok::NodeType(name), 0),
                        (Some('('), _) => (Tok::Func(name), 0),
                        (Some(':'), Some(':')) => {
                            i = j + 2;
                            let axis = AXES.iter().find(|(a, _)| *a == name).map(|&(_, a)| a).ok_or_else(|| format!("{name} isn't an axis"))?;
                            (Tok::Axis(axis), 0)
                        }
                        _ => (Tok::Name(name), 0),
                    }
                }
            }
            _ => return Err(format!("{c} isn't expected here")),
        };
        i += len;
        out.push(tok);
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
    /// How many expressions (in brackets, arguments and predicates) and minuses the parser is inside.
    depth: usize,
}

/// How deep a path, or a document's elements, may nest. The parser, `eval` and an `Expr`'s drop each recurse once a
/// level, and an overflowed stack aborts the node, not the query; so a path nested deeper is refused (as `((…1…))` with
/// 10,000 brackets, or `1 + 1 + …` with 10,000 terms), and so is a document (`Doc::read`; `xml.rs` recurses once an
/// element, and finding a namespace's prefix looks through every open element).
pub(super) const DEEPEST: usize = 256;

fn too_deep() -> String {
    format!("the path nests more than {DEEPEST} deep")
}

/// `e`, if it nests no deeper than `DEEPEST`. (Its parts were each checked as they were built, so this recursion is
/// bounded too.)
fn bounded(e: Expr) -> Fallible<Expr> {
    fn height(e: &Expr) -> usize {
        let most = |es: &mut dyn Iterator<Item = &Expr>| es.map(height).max().unwrap_or(0);
        1 + match e {
            Expr::Text(_) | Expr::Number(_) => 0,
            Expr::Neg(e) => height(e),
            Expr::Binary(_, l, r) => height(l).max(height(r)),
            Expr::Call(_, args) => most(&mut args.iter()),
            Expr::Filter(e, preds) => height(e).max(most(&mut preds.iter())),
            Expr::Path(start, steps) => {
                let of = if let Start::Of(e) = start { height(e) } else { 0 };
                of.max(most(&mut steps.iter().flat_map(|s| &s.preds)))
            }
        }
    }
    if height(&e) > DEEPEST { Err(too_deep()) } else { Ok(e) }
}

/// The binary operators by precedence, loosest first (`|` binds tighter still, under unary minus).
const LEVELS: [&[Op]; 6] = [&[Op::Or], &[Op::And], &[Op::Eq, Op::Ne], &[Op::Lt, Op::Le, Op::Gt, Op::Ge], &[Op::Add, Op::Sub], &[Op::Mul, Op::Div, Op::Mod]];

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn eat(&mut self, t: &Tok) -> bool {
        let here = self.peek() == Some(t);
        self.at += here as usize;
        here
    }

    fn expect(&mut self, t: &Tok, what: &str) -> Fallible<()> {
        if self.eat(t) { Ok(()) } else { Err(format!("{what} was expected")) }
    }

    fn op(&mut self, ops: &[Op]) -> Option<Op> {
        match self.peek() {
            Some(Tok::Op(o)) if ops.contains(o) => {
                let o = *o;
                self.at += 1;
                Some(o)
            }
            _ => None,
        }
    }

    /// `f`, one level deeper: an error past `DEEPEST`.
    fn deeper<T>(&mut self, f: impl FnOnce(&mut Self) -> Fallible<T>) -> Fallible<T> {
        if self.depth == DEEPEST {
            return Err(too_deep());
        }
        self.depth += 1;
        let t = f(self);
        self.depth -= 1;
        t
    }

    /// An expression: the whole path, or one in brackets, arguments or a predicate.
    fn expr(&mut self) -> Fallible<Expr> {
        self.deeper(|p| p.binary(0))
    }

    fn binary(&mut self, level: usize) -> Fallible<Expr> {
        if level == LEVELS.len() {
            return self.unary();
        }
        let mut l = self.binary(level + 1)?;
        while let Some(o) = self.op(LEVELS[level]) {
            l = bounded(Expr::Binary(o, Box::new(l), Box::new(self.binary(level + 1)?)))?
        }
        Ok(l)
    }

    fn unary(&mut self) -> Fallible<Expr> {
        if self.op(&[Op::Sub]).is_some() {
            return bounded(Expr::Neg(Box::new(self.deeper(Self::unary)?)));
        }
        let mut l = self.path()?;
        while self.op(&[Op::Union]).is_some() {
            l = bounded(Expr::Binary(Op::Union, Box::new(l), Box::new(self.path()?)))?
        }
        Ok(l)
    }

    fn path(&mut self) -> Fallible<Expr> {
        match self.peek() {
            Some(Tok::Literal(_) | Tok::Number(_) | Tok::Open | Tok::Var(_) | Tok::Func(_)) => {
                let primary = self.primary()?;
                let preds = self.predicates()?;
                let base = if preds.is_empty() { primary } else { bounded(Expr::Filter(Box::new(primary), preds))? };
                if !matches!(self.peek(), Some(Tok::Slash | Tok::DoubleSlash)) {
                    return Ok(base);
                }
                let mut steps = vec![];
                self.more(&mut steps)?;
                bounded(Expr::Path(Start::Of(Box::new(base)), steps))
            }
            Some(Tok::Slash) => {
                self.at += 1;
                let starts = matches!(self.peek(), Some(Tok::Dot | Tok::DotDot | Tok::At | Tok::Axis(_) | Tok::Star | Tok::Name(_) | Tok::NodeType(_)));
                bounded(Expr::Path(Start::Root, if starts { self.steps()? } else { vec![] }))
            }
            Some(Tok::DoubleSlash) => {
                self.at += 1;
                let mut steps = vec![any_descendant()];
                steps.extend(self.steps()?);
                bounded(Expr::Path(Start::Root, steps))
            }
            _ => bounded(Expr::Path(Start::Context, self.steps()?)),
        }
    }

    fn steps(&mut self) -> Fallible<Vec<Step>> {
        let mut steps = vec![self.step()?];
        self.more(&mut steps)?;
        Ok(steps)
    }

    fn more(&mut self, steps: &mut Vec<Step>) -> Fallible<()> {
        loop {
            if self.eat(&Tok::Slash) {
                steps.push(self.step()?)
            } else if self.eat(&Tok::DoubleSlash) {
                steps.push(any_descendant());
                steps.push(self.step()?)
            } else {
                return Ok(());
            }
        }
    }

    fn step(&mut self) -> Fallible<Step> {
        let axis = match self.peek() {
            Some(Tok::Dot | Tok::DotDot) => {
                let axis = if self.next() == Some(Tok::Dot) { Axis::Myself } else { Axis::Parent };
                return Ok(Step { axis, test: Test::Node, preds: vec![] });
            }
            Some(Tok::At) => Axis::Attribute,
            Some(Tok::Axis(a)) => *a,
            _ => Axis::Child,
        };
        if axis != Axis::Child || self.peek() == Some(&Tok::Axis(Axis::Child)) {
            self.at += 1;
        }
        let test = match self.next() {
            Some(Tok::Star) => Test::Any,
            Some(Tok::Name(n)) => match n.split_once(':') {
                Some((p, _)) => return Err(format!("Prefix must resolve to a namespace: {p}")),
                None => Test::Name(n),
            },
            Some(Tok::NodeType(t)) => {
                self.expect(&Tok::Open, "(")?;
                let test = match t.as_str() {
                    "node" => Test::Node,
                    "text" => Test::Text,
                    "comment" => Test::Comment,
                    _ => Test::Pi(match self.peek() {
                        Some(Tok::Literal(l)) => {
                            let l = l.clone();
                            self.at += 1;
                            Some(l)
                        }
                        _ => None,
                    }),
                };
                self.expect(&Tok::Close, ")")?;
                test
            }
            _ => return Err("a step was expected".into()),
        };
        Ok(Step { axis, test, preds: self.predicates()? })
    }

    fn predicates(&mut self) -> Fallible<Vec<Expr>> {
        let mut preds = vec![];
        while self.eat(&Tok::OpenBracket) {
            preds.push(self.expr()?);
            self.expect(&Tok::CloseBracket, "]")?
        }
        Ok(preds)
    }

    fn primary(&mut self) -> Fallible<Expr> {
        match self.next() {
            Some(Tok::Literal(s)) => Ok(Expr::Text(s)),
            Some(Tok::Number(n)) => Ok(Expr::Number(n)),
            Some(Tok::Open) => {
                let e = self.expr()?;
                self.expect(&Tok::Close, ")")?;
                Ok(e)
            }
            Some(Tok::Var(v)) => Err(format!("${v}: a path has no variables")),
            Some(Tok::Func(f)) => {
                self.expect(&Tok::Open, "(")?;
                let mut args = vec![];
                if !self.eat(&Tok::Close) {
                    loop {
                        args.push(self.expr()?);
                        if self.eat(&Tok::Close) {
                            break;
                        }
                        self.expect(&Tok::Comma, ", or )")?
                    }
                }
                match FUNCTIONS.iter().find(|(n, ..)| *n == f) {
                    None => Err(format!("Could not find function: {f}")),
                    Some(&(_, lo, hi)) if args.len() < lo || args.len() > hi => {
                        let takes = if lo == hi { lo.to_string() } else if hi == usize::MAX { format!("{lo} or more") } else { format!("{lo} or {hi}") };
                        Err(format!("{f}() takes {takes} arguments, not {}", args.len()))
                    }
                    Some(_) => bounded(Expr::Call(f, args)),
                }
            }
            _ => Err("an expression was expected".into()),
        }
    }
}

/// `//`: `/descendant-or-self::node()/`.
fn any_descendant() -> Step {
    Step { axis: Axis::DescendantOrSelf, test: Test::Node, preds: vec![] }
}

/// A path, compiled: an error where it isn't XPath 1.0.
fn compile(path: &str) -> Fallible<Expr> {
    let mut p = Parser { toks: lex(path)?, at: 0, depth: 0 };
    let e = p.expr()?;
    match p.peek() {
        None => Ok(e),
        Some(_) => Err("Extra illegal tokens".into()),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Value {
    Nodes(Vec<usize>),
    Number(f64),
    Text(String),
    Bool(bool),
}

/// The context: a node, and its place among the nodes a step or predicate is on.
#[derive(Debug, Clone, Copy)]
struct At {
    node: usize,
    position: usize,
    size: usize,
}

/// XPath's `number()` of a text: an optional minus, digits and one optional point, in white space; NaN otherwise.
fn number_of(s: &str) -> f64 {
    let t = s.trim_matches(space);
    let digits = t.strip_prefix('-').unwrap_or(t);
    let plain = digits.chars().any(|c| c.is_ascii_digit()) && digits.chars().all(|c| c.is_ascii_digit() || c == '.') && digits.matches('.').count() <= 1;
    if plain { t.parse().unwrap_or(f64::NAN) } else { f64::NAN }
}

/// XPath's `string()` of a number: no exponent, no `.0` on a whole number.
fn number_text(x: f64) -> String {
    if x.is_nan() {
        "NaN".into()
    } else if x.is_infinite() {
        (if x > 0.0 { "Infinity" } else { "-Infinity" }).into()
    } else if x == 0.0 {
        "0".into()
    } else {
        format!("{x}")
    }
}

/// XPath's `round()`: the nearest whole number, a half up (and -0 for -0.5 up to 0).
fn round(x: f64) -> f64 {
    if !x.is_finite() || x == 0.0 {
        x
    } else if (-0.5..0.0).contains(&x) {
        -0.0
    } else {
        (x + 0.5).floor()
    }
}

impl Doc {
    fn boolean(&self, v: &Value) -> bool {
        match v {
            Value::Nodes(n) => !n.is_empty(),
            Value::Number(x) => *x != 0.0 && !x.is_nan(),
            Value::Text(s) => !s.is_empty(),
            Value::Bool(b) => *b,
        }
    }

    fn number(&self, v: &Value) -> f64 {
        match v {
            Value::Number(x) => *x,
            Value::Bool(b) => *b as u8 as f64,
            _ => number_of(&self.string(v)),
        }
    }

    /// A node-set's text is its first node's.
    fn string(&self, v: &Value) -> String {
        match v {
            Value::Nodes(n) => n.first().map_or(String::new(), |&m| self.string_value(m)),
            Value::Number(x) => number_text(*x),
            Value::Text(s) => s.clone(),
            Value::Bool(b) => b.to_string(),
        }
    }

    /// The nodes on `axis` from `n`, in the axis's order (a reverse axis nearest first, as its positions count).
    fn axis(&self, n: usize, axis: Axis) -> Vec<usize> {
        let node = &self.nodes[n];
        let not_attribute = |m: &usize| self.nodes[*m].kind != Kind::Attribute;
        match axis {
            Axis::Child => node.children.clone(),
            Axis::Attribute => node.attrs.clone(),
            Axis::Myself => vec![n],
            Axis::Namespace => vec![],
            Axis::Parent => if n == 0 { vec![] } else { vec![node.parent] },
            Axis::Ancestor | Axis::AncestorOrSelf => {
                let mut up = if axis == Axis::AncestorOrSelf { vec![n] } else { vec![] };
                let mut m = n;
                while m != 0 {
                    m = self.nodes[m].parent;
                    up.push(m)
                }
                up
            }
            Axis::Descendant | Axis::DescendantOrSelf => {
                let first = if axis == Axis::DescendantOrSelf { n } else { n + 1 };
                (first..=node.end).filter(|m| *m == n || not_attribute(m)).collect()
            }
            Axis::FollowingSibling | Axis::PrecedingSibling if n == 0 || node.kind == Kind::Attribute => vec![],
            Axis::FollowingSibling | Axis::PrecedingSibling => {
                let siblings = &self.nodes[node.parent].children;
                let at = siblings.iter().position(|&m| m == n).expect("a child of its parent");
                if axis == Axis::FollowingSibling { siblings[at + 1..].to_vec() } else { siblings[..at].iter().rev().copied().collect() }
            }
            Axis::Following => (node.end + 1..self.nodes.len()).filter(not_attribute).collect(),
            Axis::Preceding => {
                let up = self.axis(n, Axis::Ancestor);
                (0..n).rev().filter(|m| not_attribute(m) && !up.contains(m)).collect()
            }
        }
    }

    fn test(&self, m: usize, axis: Axis, test: &Test) -> bool {
        let node = &self.nodes[m];
        let principal = if axis == Axis::Attribute { Kind::Attribute } else { Kind::Element };
        match test {
            Test::Any => node.kind == principal,
            Test::Name(n) => node.kind == principal && node.ns.is_empty() && node.local() == n,
            Test::Node => true,
            Test::Text => node.kind == Kind::Text,
            Test::Comment => node.kind == Kind::Comment,
            Test::Pi(target) => node.kind == Kind::Pi && target.as_ref().is_none_or(|t| *t == node.name),
        }
    }

    fn nodes_of(&self, e: &Expr, at: At) -> Fallible<Vec<usize>> {
        match self.eval(e, at)? {
            Value::Nodes(n) => Ok(n),
            _ => Err("a node-set was expected".into()),
        }
    }

    /// The nodes a predicate keeps: a number is a position, anything else is a boolean.
    fn filter(&self, nodes: Vec<usize>, pred: &Expr) -> Fallible<Vec<usize>> {
        let size = nodes.len();
        let mut kept = vec![];
        for (i, &n) in nodes.iter().enumerate() {
            let keep = match self.eval(pred, At { node: n, position: i + 1, size })? {
                Value::Number(x) => x == (i + 1) as f64,
                v => self.boolean(&v),
            };
            if keep {
                kept.push(n)
            }
        }
        Ok(kept)
    }

    /// The nodes a step finds from each of `nodes`, once each, in document order. (Each node is kept once as it is found,
    /// not after: `//*//*` on a document nested 20,000 deep would otherwise hold 200 million before removing duplicates.)
    fn step(&self, nodes: &[usize], s: &Step) -> Fallible<Vec<usize>> {
        let (mut out, mut kept) = (vec![], vec![false; self.nodes.len()]);
        // (a descendant step with no predicate finds nothing new under a node it already went under)
        let whole = s.preds.is_empty() && matches!(s.axis, Axis::Descendant | Axis::DescendantOrSelf);
        let mut under: Option<usize> = None;
        for &n in nodes {
            let inside = under.is_some_and(|u| u < n && n <= self.nodes[u].end);
            if whole && inside && self.nodes[n].kind != Kind::Attribute {
                continue;
            }
            if !inside {
                under = Some(n)
            }
            let mut found: Vec<usize> = self.axis(n, s.axis).into_iter().filter(|&m| self.test(m, s.axis, &s.test)).collect();
            for p in &s.preds {
                found = self.filter(found, p)?
            }
            out.extend(found.into_iter().filter(|&m| !std::mem::replace(&mut kept[m], true)));
        }
        out.sort_unstable();
        Ok(out)
    }

    /// XPath 1.0's comparisons: with a node-set, true where any of its nodes compares so.
    fn compare(&self, op: Op, l: &Value, r: &Value) -> bool {
        let text = |n: &usize| Value::Text(self.string_value(*n));
        match (l, r) {
            (Value::Nodes(a), Value::Nodes(b)) => {
                let bs: Vec<Value> = b.iter().map(text).collect();
                a.iter().any(|x| {
                    let x = text(x);
                    bs.iter().any(|y| self.atoms(op, &x, y))
                })
            }
            (Value::Nodes(_), Value::Bool(_)) | (Value::Bool(_), Value::Nodes(_)) => self.atoms(op, &Value::Bool(self.boolean(l)), &Value::Bool(self.boolean(r))),
            (Value::Nodes(a), other) => a.iter().any(|x| self.atoms(op, &text(x), other)),
            (other, Value::Nodes(b)) => b.iter().any(|y| self.atoms(op, other, &text(y))),
            _ => self.atoms(op, l, r),
        }
    }

    fn atoms(&self, op: Op, l: &Value, r: &Value) -> bool {
        let (a, b) = (self.number(l), self.number(r));
        match op {
            Op::Eq | Op::Ne => {
                let equal = match (l, r) {
                    (Value::Bool(_), _) | (_, Value::Bool(_)) => self.boolean(l) == self.boolean(r),
                    (Value::Number(_), _) | (_, Value::Number(_)) => a == b,
                    _ => self.string(l) == self.string(r),
                };
                equal == (op == Op::Eq)
            }
            Op::Lt => a < b,
            Op::Le => a <= b,
            Op::Gt => a > b,
            _ => a >= b,
        }
    }

    fn eval(&self, e: &Expr, at: At) -> Fallible<Value> {
        Ok(match e {
            Expr::Text(s) => Value::Text(s.clone()),
            Expr::Number(x) => Value::Number(*x),
            Expr::Neg(e) => Value::Number(-self.number(&self.eval(e, at)?)),
            Expr::Binary(Op::Or, l, r) => Value::Bool(self.boolean(&self.eval(l, at)?) || self.boolean(&self.eval(r, at)?)),
            Expr::Binary(Op::And, l, r) => Value::Bool(self.boolean(&self.eval(l, at)?) && self.boolean(&self.eval(r, at)?)),
            Expr::Binary(Op::Union, l, r) => {
                let mut nodes = self.nodes_of(l, at)?;
                nodes.extend(self.nodes_of(r, at)?);
                nodes.sort_unstable();
                nodes.dedup();
                Value::Nodes(nodes)
            }
            Expr::Binary(op @ (Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge), l, r) => Value::Bool(self.compare(*op, &self.eval(l, at)?, &self.eval(r, at)?)),
            Expr::Binary(op, l, r) => {
                let (a, b) = (self.number(&self.eval(l, at)?), self.number(&self.eval(r, at)?));
                Value::Number(match op {
                    Op::Add => a + b,
                    Op::Sub => a - b,
                    Op::Mul => a * b,
                    Op::Div => a / b,
                    _ => a % b,
                })
            }
            Expr::Call(f, args) => self.call(f, args, at)?,
            Expr::Filter(e, preds) => {
                let mut nodes = self.nodes_of(e, at)?;
                for p in preds {
                    nodes = self.filter(nodes, p)?
                }
                Value::Nodes(nodes)
            }
            Expr::Path(start, steps) => {
                let mut nodes = match start {
                    Start::Root => vec![0],
                    Start::Context => vec![at.node],
                    Start::Of(e) => self.nodes_of(e, at)?,
                };
                for s in steps {
                    nodes = self.step(&nodes, s)?
                }
                Value::Nodes(nodes)
            }
        })
    }

    fn call(&self, f: &str, args: &[Expr], at: At) -> Fallible<Value> {
        let arg = |i: usize| self.eval(&args[i], at);
        let text = |i: usize| -> Fallible<String> { Ok(self.string(&arg(i)?)) };
        let num = |i: usize| -> Fallible<f64> { Ok(self.number(&arg(i)?)) };
        // (the context node's text, where the argument is left out)
        let text_or_here = || if args.is_empty() { Ok(self.string_value(at.node)) } else { text(0) };
        Ok(match f {
            "last" => Value::Number(at.size as f64),
            "position" => Value::Number(at.position as f64),
            "count" => Value::Number(self.nodes_of(&args[0], at)?.len() as f64),
            "id" => Value::Nodes(vec![]), // (IDs are declared in a DTD, which a document here has none of)
            "local-name" | "name" | "namespace-uri" => {
                let n = if args.is_empty() { Some(at.node) } else { self.nodes_of(&args[0], at)?.first().copied() };
                Value::Text(n.map_or(String::new(), |n| {
                    let node = &self.nodes[n];
                    match (f, node.kind) {
                        (_, Kind::Root | Kind::Text | Kind::Comment) => String::new(),
                        ("namespace-uri", _) => node.ns.clone(),
                        ("name", _) => node.name.clone(),
                        _ => node.local().to_string(),
                    }
                }))
            }
            "string" => Value::Text(text_or_here()?),
            "concat" => Value::Text((0..args.len()).map(&text).collect::<Fallible<String>>()?),
            "starts-with" => Value::Bool(text(0)?.starts_with(&text(1)?)),
            "contains" => Value::Bool(text(0)?.contains(&text(1)?)),
            "substring-before" | "substring-after" => {
                let (s, t) = (text(0)?, text(1)?);
                Value::Text(s.find(&t).map_or(String::new(), |i| if f == "substring-before" { s[..i].to_string() } else { s[i + t.len()..].to_string() }))
            }
            "substring" => {
                // (positions count UTF-16 units, as Java's strings do)
                let start = round(num(1)?);
                let end = if args.len() == 3 { start + round(num(2)?) } else { f64::INFINITY };
                let units: Vec<u16> = text(0)?.encode_utf16().enumerate().filter(|(i, _)| (start..end).contains(&((i + 1) as f64))).map(|(_, u)| u).collect();
                Value::Text(String::from_utf16_lossy(&units))
            }
            "string-length" => Value::Number(text_or_here()?.encode_utf16().count() as f64),
            "normalize-space" => Value::Text(text_or_here()?.split(space).filter(|w| !w.is_empty()).collect::<Vec<_>>().join(" ")),
            "translate" => {
                let (s, from, to) = (text(0)?, text(1)?.chars().collect::<Vec<_>>(), text(2)?.chars().collect::<Vec<_>>());
                Value::Text(s.chars().filter_map(|c| from.iter().position(|&f| f == c).map_or(Some(c), |i| to.get(i).copied())).collect())
            }
            "boolean" => Value::Bool(self.boolean(&arg(0)?)),
            "not" => Value::Bool(!self.boolean(&arg(0)?)),
            "true" | "false" => Value::Bool(f == "true"),
            "lang" => {
                let want = text(0)?.to_lowercase();
                let lang = self.axis(at.node, Axis::AncestorOrSelf).into_iter().find_map(|n| {
                    self.nodes[n].attrs.iter().map(|&a| &self.nodes[a]).find(|a| a.ns == XML_NS && a.local() == "lang").map(|a| a.value.to_lowercase())
                });
                Value::Bool(lang.is_some_and(|l| l == want || l.starts_with(&format!("{want}-"))))
            }
            "number" => Value::Number(if args.is_empty() { number_of(&self.string_value(at.node)) } else { num(0)? }),
            "sum" => Value::Number(self.nodes_of(&args[0], at)?.iter().fold(0.0, |s, &n| s + number_of(&self.string_value(n)))),
            "floor" => Value::Number(num(0)?.floor()),
            "ceiling" => Value::Number(num(0)?.ceil()),
            "round" => Value::Number(round(num(0)?)),
            _ => return Err(format!("Could not find function: {f}")),
        })
    }

    /// The path's answer at the document.
    fn answer(&self, path: &Expr) -> Fallible<Value> {
        self.eval(path, At { node: 0, position: 1, size: 1 })
    }
}

/// What a function of Spark's gives of the path's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Answer {
    Nodes,
    Boolean,
    Double,
    Float,
    Int,
    Long,
    Short,
    Text,
}

/// Spark's names for `SparkXPath`.
pub(super) const XPATHS: [(&str, Answer); 9] = [
    ("xpath", Answer::Nodes),
    ("xpath_boolean", Answer::Boolean),
    ("xpath_double", Answer::Double),
    ("xpath_number", Answer::Double),
    ("xpath_float", Answer::Float),
    ("xpath_int", Answer::Int),
    ("xpath_long", Answer::Long),
    ("xpath_short", Answer::Short),
    ("xpath_string", Answer::Text),
];

/// One row's answer, before it is cast.
enum Got {
    Nodes(Vec<Option<String>>),
    Text(String),
    Bool(bool),
    Number(f64),
}

fn got(xml: &str, path: &Expr, answer: Answer, cap: usize) -> Fallible<Got> {
    let doc = Doc::read(xml, cap).map_err(|e| if is_limit(&e) { e } else { format!("Invalid XML document: {e}\n{xml}") })?;
    let v = doc.answer(path)?;
    Ok(match (answer, v) {
        (Answer::Nodes, Value::Nodes(n)) => Got::Nodes(n.iter().map(|&n| doc.node_value(n)).collect()),
        (Answer::Nodes, v) => {
            let kind = match v {
                Value::Number(_) => "NUMBER",
                Value::Text(_) => "STRING",
                _ => "BOOLEAN",
            };
            return Err(format!("Can not convert #{kind} to a NodeList!"));
        }
        (Answer::Text, v) => Got::Text(doc.string(&v)),
        (Answer::Boolean, v) => Got::Bool(doc.boolean(&v)),
        (_, v) => Got::Number(doc.number(&v)),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkXPath {
    name: String,
    answer: Answer,
    signature: Signature,
    /// A document's bytes at most (`Doc::read`).
    cap: usize,
}

impl SparkXPath {
    pub(super) fn new(spark: &str, answer: Answer, cap: usize) -> Self {
        SparkXPath { name: format!("spark_{spark}"), answer, signature: Signature::user_defined(Volatility::Immutable), cap }
    }
}

impl ScalarUDFImpl for SparkXPath {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let short = &self.name["spark_".len()..];
        let text = |t: &DataType| matches!(t, DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        match types {
            [x, p] if text(x) && text(p) => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [x, p] => plan_err!("{short}(xml, path): xml and path are strings, not {} and {}", super::functions::spark_type(x), super::functions::spark_type(p)),
            _ => plan_err!("{short} takes two arguments: {short}(xml, path)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.answer {
            Answer::Nodes => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            Answer::Boolean => DataType::Boolean,
            Answer::Double => DataType::Float64,
            Answer::Float => DataType::Float32,
            Answer::Int => DataType::Int32,
            Answer::Long => DataType::Int64,
            Answer::Short => DataType::Int16,
            Answer::Text => DataType::Utf8,
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let short = &self.name["spark_".len()..];
        let n = args.number_rows;
        let path = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(p) | ScalarValue::LargeUtf8(p) | ScalarValue::Utf8View(p)) => p.clone(),
            ColumnarValue::Scalar(_) => None,
            ColumnarValue::Array(_) => return exec_err!("{short}(xml, path): the path is a string literal, as Spark's"),
        };
        // (an empty path is NULL, as Spark's)
        let path = match path.as_deref() {
            None | Some("") => None,
            Some(p) => Some(compile(p).map_err(|e| exec_datafusion_err!("Invalid XPath '{p}': {e}"))?),
        };
        let xml = args.args[0].to_array(n)?;
        let xml = xml.as_string::<i32>();
        let rows = (0..n)
            .map(|r| match &path {
                Some(path) if !xml.is_null(r) && !xml.value(r).is_empty() => got(xml.value(r), path, self.answer, self.cap).map(Some).map_err(|e| exec_datafusion_err!("{e}")),
                _ => Ok(None),
            })
            .collect::<Result<Vec<_>>>()?;
        let numbers = || rows.iter().map(|g| match g {
            Some(Got::Number(x)) => Some(*x),
            _ => None,
        });
        // (Java's casts of a double: an int saturates and NaN is 0, as Rust's `as`; a short is the int's low 16 bits)
        let array: ArrayRef = match self.answer {
            Answer::Nodes => {
                let mut b = ListBuilder::new(StringBuilder::new());
                for g in &rows {
                    if let Some(Got::Nodes(values)) = g {
                        values.iter().for_each(|v| b.values().append_option(v.as_deref()));
                    }
                    b.append(g.is_some())
                }
                Arc::new(b.finish())
            }
            Answer::Text => Arc::new(rows.iter().map(|g| match g {
                Some(Got::Text(s)) => Some(s.as_str()),
                _ => None,
            }).collect::<StringArray>()),
            Answer::Boolean => Arc::new(rows.iter().map(|g| match g {
                Some(Got::Bool(b)) => Some(*b),
                _ => None,
            }).collect::<BooleanArray>()),
            Answer::Double => Arc::new(numbers().collect::<Float64Array>()),
            Answer::Float => Arc::new(numbers().map(|x| x.map(|x| x as f32)).collect::<Float32Array>()),
            Answer::Int => Arc::new(numbers().map(|x| x.map(|x| x as i32)).collect::<Int32Array>()),
            Answer::Long => Arc::new(numbers().map(|x| x.map(|x| x as i64)).collect::<Int64Array>()),
            Answer::Short => Arc::new(numbers().map(|x| x.map(|x| x as i32 as i16)).collect::<Int16Array>()),
        };
        Ok(ColumnarValue::Array(array))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(xml: &str, path: &str) -> Fallible<(Doc, Value)> {
        let doc = Doc::read(xml, usize::MAX)?;
        let v = doc.answer(&compile(path)?)?;
        Ok((doc, v))
    }

    fn text(xml: &str, path: &str) -> String {
        let (doc, v) = at(xml, path).unwrap();
        doc.string(&v)
    }

    fn values(xml: &str, path: &str) -> Vec<Option<String>> {
        match got(xml, &compile(path).unwrap(), Answer::Nodes, usize::MAX).unwrap() {
            Got::Nodes(v) => v,
            _ => unreachable!(),
        }
    }

    #[test]
    fn xpath_answers_as_spark_s() {
        let abc = "<a><b>b1</b><b>b2</b><b>b3</b><c>c1</c><c>c2</c></a>";
        let some = |v: &[&str]| v.iter().map(|s| Some(s.to_string())).collect::<Vec<_>>();
        assert_eq!(values(abc, "a/b/text()"), some(&["b1", "b2", "b3"])); // (PySpark's docstrings)
        assert_eq!(values(abc, "a/b"), vec![None, None, None]); // (an element's value is NULL)
        assert_eq!(text("<a><b>1</b><b>2</b></a>", "sum(a/b)"), "3");
        assert_eq!(text("<a><b>b</b><c>cc</c></a>", "a/c"), "cc");
        assert_eq!(text(abc, "a/b[2]"), "b2");
        assert_eq!(text(abc, "a/b[last()]"), "b3");
        assert_eq!(text(abc, "count(//b[. != 'b2'])"), "2");
        assert_eq!(text(abc, "name(//c[1]/preceding-sibling::*[1])"), "b");
        assert_eq!(text(abc, "string(/a)"), "b1b2b3c1c2");
        assert_eq!(values("<a id='1'><b id=\"2\"/><!--n--><?p  q r?></a>", "//@id | //comment() | //processing-instruction('p')"), some(&["1", "2", "n", "q r"]));
        assert_eq!(text("<a>x &amp; &#65;<![CDATA[<y>]]></a>", "a"), "x & A<y>");
        assert_eq!(text("<a/>", "substring('12345', 1.5, 2.6)"), "234"); // (XPath 1.0's own examples)
        assert_eq!(text("<a/>", "substring('12345', 0, 3)"), "12");
        assert_eq!(text("<a/>", "substring('12345', -42, 1 div 0)"), "12345");
        assert_eq!(text("<a/>", "concat(1 div 0, ' ', 0 div 0, ' ', -1 div 3, ' ', 4 * 2 mod 3)"), "Infinity NaN -0.3333333333333333 2");
        assert_eq!(text("<a/>", "round(-0.5) = 0 and round(2.5) = 3 and number(' 12 ') = 12 and number('1e3') != number('1e3')"), "true");
        assert_eq!(text("<a/>", "translate('bar', 'abc', 'AB') = 'BAr' and normalize-space('  x  y ') = 'x y'"), "true");
        // (a name matches an element in no namespace, as the JDK's without a namespace context)
        assert_eq!(text("<a xmlns='u'><b>1</b></a>", "count(a) = 0 and count(*) = 1 and local-name(*) = 'a' and namespace-uri(*) = 'u'"), "true");
        assert_eq!(text("<p:a xmlns:p='u' xml:lang='en-GB'><b/></p:a>", "name(*) = 'p:a' and not(lang('en')) and *[lang('en')] and *[local-name() = 'a']/b[lang('en-gb')]"), "true");
    }

    #[test]
    fn xpath_casts_as_java_does() {
        let cast = |xml: &str, path: &str, a: Answer| {
            let udf = SparkXPath::new("xpath_any", a, usize::MAX);
            let field = Arc::new(Field::new("x", DataType::Utf8, true));
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(StringArray::from(vec![Some(xml), None, Some("")]))), ColumnarValue::Scalar(ScalarValue::Utf8(Some(path.into())))],
                arg_fields: vec![field.clone(), field],
                number_rows: 3,
                return_field: Arc::new(Field::new("r", udf.return_type(&[]).unwrap(), true)),
                config_options: Arc::new(Default::default()),
            };
            match udf.invoke_with_args(args).unwrap() {
                ColumnarValue::Array(a) => a,
                _ => unreachable!(),
            }
        };
        let ints = cast("<a>10000000000</a>", "a", Answer::Int);
        assert_eq!(ints.as_primitive::<datafusion::arrow::datatypes::Int32Type>().iter().collect::<Vec<_>>(), vec![Some(i32::MAX), None, None]);
        let shorts = cast("<a>70000</a>", "a", Answer::Short);
        assert_eq!(shorts.as_primitive::<datafusion::arrow::datatypes::Int16Type>().value(0), 4464);
        let nan = cast("<a>x</a>", "a", Answer::Long);
        assert_eq!(nan.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 0);
        let none = cast("<a/>", "b", Answer::Text);
        assert_eq!(none.as_string::<i32>().value(0), "");
    }

    #[test]
    fn bad_xml_and_bad_paths_are_errors() {
        for xml in ["<a>", "<a></b>", "<a/><b/>", "x<a/>", "<a/>x", "<!DOCTYPE a><a/>", "<p:a/>", "<a>&nbsp;</a>", "<a x='1' x='2'/>", ""] {
            assert!(Doc::read(xml, usize::MAX).is_err(), "{xml}");
        }
        for path in ["a[", "p:a", "$x", "foo()", "count()", "a/", "1 +", "'a"] {
            assert!(compile(path).is_err(), "{path}");
        }
        assert!(got("<a/>", &compile("1 + 1").unwrap(), Answer::Nodes, usize::MAX).is_err());
    }

    #[test]
    fn a_path_nested_too_deep_is_refused_not_overflowed() {
        let shapes: [fn(usize) -> String; 5] = [
            |k| format!("{}1{}", "(".repeat(k), ")".repeat(k)),
            |k| format!("{}1", "-".repeat(k)),
            |k| format!("1{}", " + 1".repeat(k)),
            |k| format!("{}a{}", "a[".repeat(k), "]".repeat(k)),
            |k| format!("{}1{}", "floor(".repeat(k), ")".repeat(k)),
        ];
        // (on a thread with 4 MiB of stack, half of a query worker's (`spawns.rs`): a path as deep as allowed answers there
        // with room for a build's bigger frames, as a local incremental build's; 1 MiB was too few there, 12-02)
        let run = std::thread::Builder::new().stack_size(4 << 20).spawn(move || {
            for shape in shapes {
                for k in [DEEPEST, 10_000, 100_000] {
                    assert_eq!(compile(&shape(k)), Err(too_deep()), "{}", &shape(k)[..20]);
                }
                let path = compile(&shape(DEEPEST - 1)).unwrap();
                got("<a><a>1</a></a>", &path, Answer::Text, usize::MAX).unwrap();
            }
        });
        run.unwrap().join().unwrap();
    }

    #[test]
    fn a_step_keeps_each_node_once_in_document_order() {
        let deep = format!("{}{}", "<a>".repeat(DEEPEST), "</a>".repeat(DEEPEST));
        assert_eq!(text(&deep, "count(//*//*)"), (DEEPEST - 1).to_string());
        assert_eq!(text(&deep, "count(//a/descendant::a[1])"), (DEEPEST - 1).to_string());
        // (an attribute is no descendant of its element, so a step from it isn't skipped as one already gone under)
        assert_eq!(values("<r><a x='1'><b/></a><c/></r>", "(//a | //a/@x)/descendant-or-self::node()"), [None, Some("1".to_string()), None]);
        assert_eq!(values("<r><b>1</b><a><b>2</b></a><b>3</b></r>", "//b/text() | //a//b/text()"), ["1", "2", "3"].map(|v| Some(v.to_string())));
    }

    #[test]
    fn a_document_nested_too_deep_is_refused_not_overflowed() {
        // (on a thread with 4 MiB of stack, half of a query worker's, as `a_path_nested_too_deep_is_refused_not_overflowed`)
        let run = std::thread::Builder::new().stack_size(4 << 20).spawn(move || {
            let nested = |k: usize| format!("{}{}", "<a>".repeat(k), "</a>".repeat(k));
            for k in [DEEPEST + 1, 100_000] {
                let e = Doc::read(&nested(k), usize::MAX).err().unwrap_or_default();
                assert!(is_limit(&e) && e == too_deep_doc(), "{k}: {e}");
            }
            // (the empty element is one level more than the open `<a>`s)
            let xml = format!("{}<b/>{}", "<a>".repeat(DEEPEST), "</a>".repeat(DEEPEST));
            let e = Doc::read(&xml, usize::MAX).err().unwrap_or_default();
            assert!(is_limit(&e) && e == too_deep_doc(), "{e}");
            assert!(Doc::read(&nested(DEEPEST), usize::MAX).is_ok());
            assert_eq!(crate::codes::of(&anyhow::anyhow!(too_deep_doc())), "54001");
            let said = got(&nested(100_000), &compile("count(//a)").unwrap(), Answer::Double, usize::MAX).err().unwrap_or_default();
            assert!(said.starts_with("an XML document nests"), "{said}");
        });
        run.unwrap().join().unwrap();
    }

    #[test]
    fn a_document_is_held_to_its_share_of_memory() {
        // (counted as it is read: 1,000 elements pass 10 KB, and the query stops by name, at every door 53200)
        let xml = format!("<a>{}</a>", "<b/>".repeat(1000));
        assert!(Doc::read(&xml, 1 << 20).is_ok());
        let e = Doc::read(&xml, 10_000).err().unwrap_or_default();
        assert!(is_limit(&e) && e.contains("out of memory: an XML document's nodes pass 0 MB"), "{e}");
        assert_eq!(crate::codes::of(&anyhow::anyhow!(e.clone())), "53200");
        let path = compile("count(//b)").unwrap();
        let said = got(&xml, &path, Answer::Double, 10_000).err().unwrap_or_default();
        assert!(said.starts_with("out of memory") && !said.contains("<b/>"), "not 'Invalid XML document' with the text: {said}");
    }
}
