//! Apache Ossie (incubating) out (semantic layer S1-8b): `SHOW CREATE SCHEMA s WITH (format = 'ossie')` writes the schema
//! as one Ossie semantic model, a YAML document of the core spec (`version: 0.3.0.dev0`, one model at its root); `SHOW
//! CREATE VIEW v WITH (format = 'ossie')` writes one view's. Read from the same model the diagram is (`publish::model`), so
//! only what the caller may see is written.
//!
//! - The model is the schema: its comment its `description`, what it means and its questions its `ai_context`.
//! - A dataset per table and view, its key facts its `primary_key` and `unique_keys`, each column that isn't a measure a
//!   field with its `datatype`.
//! - A view with measures over one table is written over that table, as Ossie means a model (its `mapping`): `source`
//!   the table (with the view's WHERE, a query), each field its dimension's expression and each measure a metric of the
//!   dataset with its aggregate, the table's columns written `source.c` and a measure it names written out. Any other
//!   view with measures (a join) is its own `source`, each measure `AGG(source.m)`: the spec's measure relation.
//! - Links inside the schema are its `relationships`, one to one where the link's columns are a key of their own.
//! - Each dataset carries the statements that make it again (`objects::script`) under `nonportable_extensions`, vendor
//!   `PONDRA`, so a model read back in (S1-8c) is made exactly again, labels, formats, tags and questions too.
//!
//! What Ossie can't hold is said in comments at the document's head, never left out unsaid (a link to another schema's
//! table, a link to a table with no key, a semi-additive measure, a measure at a changed context or naming one).

use crate::measure_views::Definition;
use crate::publish::{Entity, Model};
use crate::store::About;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, Expr, Ident, TableFactor};
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
use serde_yaml::{Mapping, Value as Y};
use std::ops::ControlFlow;

/// The spec version written: its draft, which the spec's own repository holds today (the 0.1.1 release has a
/// `semantic_model` array and `custom_extensions`).
pub const VERSION: &str = "0.3.0.dev0";

/// The vendor name of what only Pondra reads back.
pub const VENDOR: &str = "PONDRA";

/// The model as an Ossie document: its head (comments: what it says it left out), then the YAML.
pub fn ossie(m: &Model) -> Result<String> {
    if m.entities.is_empty() {
        return Err(crate::codes::coded("0A000", format!("SHOW CREATE … WITH (format = 'ossie'): an Ossie model holds a dataset or more, and {} has no table or view you may see", m.schema)));
    }
    let mut said = vec![];
    let mut doc = Mapping::new();
    put(&mut doc, "version", text(VERSION));
    put(&mut doc, "name", text(&m.schema));
    if let Some(c) = &m.comment {
        put(&mut doc, "description", text(c));
    }
    if let Some(a) = ai_context(m.about.as_ref(), &m.questions) {
        put(&mut doc, "ai_context", a);
    }
    let datasets: Vec<Y> = m.entities.iter().map(|e| dataset(m, e, &mut said)).collect::<Result<_>>()?;
    put(&mut doc, "datasets", Y::Sequence(datasets));
    let relationships = relationships(m, &mut said);
    if !relationships.is_empty() {
        put(&mut doc, "relationships", Y::Sequence(relationships));
    }
    // (a comment line each: a name or a note with a line break in it is said on one line, so nothing writes past the `#`)
    let line = |s: &str| s.replace(['\r', '\n'], " ");
    let mut out = format!("# Apache Ossie {VERSION}: schema {} of database {}, written by Pondra\n", line(&m.schema), line(&m.lake));
    for s in &said {
        out.push_str(&format!("# left out: {}\n", line(s)));
    }
    out.push_str(&serde_yaml::to_string(&Y::Mapping(doc))?);
    Ok(out)
}

fn put(m: &mut Mapping, k: &str, v: Y) { m.insert(text(k), v); }

fn text(s: &str) -> Y { Y::String(s.to_string()) }

fn texts<'a>(s: impl IntoIterator<Item = &'a String>) -> Y { Y::Sequence(s.into_iter().map(|s| text(s)).collect()) }

/// What a thing means, as Ossie's `ai_context`: its instructions, synonyms and example questions. None when it says none.
fn ai_context(about: Option<&About>, examples: &[String]) -> Option<Y> {
    let mut a = Mapping::new();
    if let Some(i) = about.and_then(|a| a.get("instructions")).and_then(|v| v.as_str()) {
        put(&mut a, "instructions", text(i));
    }
    let synonyms: Vec<String> = about.and_then(|a| a.get("synonyms")).and_then(|v| v.as_array()).into_iter().flatten().filter_map(|v| v.as_str().map(String::from)).collect();
    if !synonyms.is_empty() {
        put(&mut a, "synonyms", texts(&synonyms));
    }
    if !examples.is_empty() {
        put(&mut a, "examples", texts(examples));
    }
    (!a.is_empty()).then_some(Y::Mapping(a))
}

/// A table's or view's dataset.
fn dataset(m: &Model, e: &Entity, said: &mut Vec<String>) -> Result<Y> {
    let mut d = Mapping::new();
    put(&mut d, "name", text(&e.name));
    let own = format!("{}.{}.{}", crate::measure_query::ident(&m.lake), crate::measure_query::ident(&m.schema), crate::measure_query::ident(&e.name));
    let definition = e.sql.as_deref().map(Definition::parse).transpose().ok().flatten().flatten();
    let over = definition.as_ref().and_then(|d| over_one_table(d, m));
    put(&mut d, "source", text(over.as_ref().map_or(&own, |o| &o.source)));
    if !e.key.is_empty() {
        put(&mut d, "primary_key", texts(&e.key));
    }
    if !e.unique.is_empty() {
        put(&mut d, "unique_keys", Y::Sequence(e.unique.iter().map(texts).collect()));
    }
    if let Some(c) = &e.comment {
        put(&mut d, "description", text(c));
    }
    if let Some(a) = ai_context(e.about.as_ref(), &e.questions) {
        put(&mut d, "ai_context", a);
    }
    let mut fields = vec![];
    let mut metrics = vec![];
    for c in &e.columns {
        // A semi-additive measure (its value at the last time, not a sum over every row) is no metric Ossie can say: only
        // the PONDRA extension's statements make it again, and the head says so.
        if let Some(how) = c.about.as_ref().and_then(|a| a.get("over_time")).and_then(|v| v.as_str()).filter(|_| c.is_measure) {
            said.push(format!("measure {} of {}: its value over time is the one at a group's {} (over_time = '{how}'), which an Ossie metric can't say; the {VENDOR} extension makes it again",
                c.name, e.name, match how { "first" => "first time", "avg" => "times, averaged", _ => "last time" }));
            continue;
        }
        // So is a measure at a changed context (`AT (…)`), or one naming such a measure or a semi-additive one: it is worked
        // out over other rows than its group's
        if c.is_measure && definition.as_ref().is_some_and(|d| crate::at::measure_holds_at(d, &c.name)) {
            said.push(format!("measure {} of {}: it is worked out over other rows than its group's (AT, or a measure over time), which an Ossie metric can't say; the {VENDOR} extension makes it again",
                c.name, e.name));
            continue;
        }
        let mut f = Mapping::new();
        put(&mut f, "name", text(&c.name));
        let expression = match (c.is_measure, &over, &definition) {
            (false, Some(o), Some(d)) => d.dimensions.iter().find(|(n, _)| n.eq_ignore_ascii_case(&c.name)).map(|(_, x)| crate::text::print(&plain(x, &o.qualifiers))),
            (false, _, _) => None,
            (true, Some(_), Some(d)) => Some(crate::text::print(&written_out(d, &c.name)?)),
            (true, _, _) => Some(format!("AGG(source.{})", crate::measure_query::ident(&c.name))),
        };
        let expression = expression.unwrap_or_else(|| crate::measure_query::ident(&c.name));
        put(&mut f, "expression", Y::Mapping([(text("sql"), text(&expression))].into_iter().collect()));
        let ty = c.ty.as_deref().map(datatype);
        if let Some((t, _)) = ty {
            put(&mut f, "datatype", text(t));
        }
        if let Some(x) = &c.comment {
            put(&mut f, "description", text(x));
        }
        if let Some(a) = ai_context(c.about.as_ref(), &[]) {
            put(&mut f, "ai_context", a);
        }
        if let (Some(("Opaque", _)), Some(t)) = (ty, &c.ty) {
            put(&mut f, "nonportable_extensions", extension(&[("type", t)])); // (the type Ossie has no name for)
        }
        match c.is_measure {
            true => metrics.push(Y::Mapping(f)),
            false => fields.push(Y::Mapping(f)),
        }
    }
    put(&mut d, "fields", Y::Sequence(fields));
    if !metrics.is_empty() {
        put(&mut d, "metrics", Y::Sequence(metrics));
    }
    if e.links.iter().any(|l| !l.inside) {
        said.extend(e.links.iter().filter(|l| !l.inside).map(|l| format!("link {} of {} to {}: a table of another schema, and a relationship joins two datasets of one model", l.name, e.name, l.to)));
    }
    if let Some(s) = &e.script {
        put(&mut d, "nonportable_extensions", extension(&[("sql", s)]));
    }
    Ok(Y::Mapping(d))
}

/// One `nonportable_extensions` entry of ours.
fn extension(data: &[(&str, &String)]) -> Y {
    let mut x = Mapping::new();
    put(&mut x, "vendor_name", text(VENDOR));
    put(&mut x, "data", Y::Mapping(data.iter().map(|(k, v)| (text(k), text(v))).collect()));
    Y::Sequence(vec![Y::Mapping(x)])
}

/// The links between two datasets of the model.
fn relationships(m: &Model, said: &mut Vec<String>) -> Vec<Y> {
    let mut out = vec![];
    for e in &m.entities {
        for l in e.links.iter().filter(|l| l.inside) {
            let Some(to) = m.entities.iter().find(|t| t.name == l.to) else {
                said.push(format!("link {} of {} to {}: not in this model, which is one view's", l.name, e.name, l.to));
                continue;
            };
            let to_columns = if l.to_columns.is_empty() { &to.key } else { &l.to_columns };
            if to_columns.len() != l.columns.len() {
                said.push(format!("link {} of {} to {}: it names no columns, and {} has no key", l.name, e.name, l.to, l.to));
                continue;
            }
            let mut r = Mapping::new();
            put(&mut r, "name", text(&l.name));
            put(&mut r, "from", text(&e.name));
            put(&mut r, "to", text(&l.to));
            put(&mut r, "from_columns", texts(&l.columns));
            put(&mut r, "to_columns", texts(to_columns));
            let key = |k: &[String]| !k.is_empty() && k.len() == l.columns.len() && l.columns.iter().all(|c| k.contains(c));
            if key(&e.key) || e.unique.iter().any(|u| key(u)) {
                put(&mut r, "cardinality", text("OneToOne")); // (ManyToOne, the default, goes unsaid)
            }
            out.push(Y::Mapping(r));
        }
    }
    out
}

/// A view with measures over one table, as Ossie writes it: the table (with the view's WHERE, a query), and the names
/// its columns are qualified by in the view.
struct Over {
    source: String,
    qualifiers: Vec<String>,
}

fn over_one_table(d: &Definition, m: &Model) -> Option<Over> {
    let [from] = d.select.from.as_slice() else { return None };
    let TableFactor::Table { name, alias, args: None, .. } = &from.relation else { return None };
    if !from.joins.is_empty() {
        return None;
    }
    let parts: Vec<String> = name.0.iter().filter_map(|p| p.as_ident()).map(crate::text::ident).collect();
    let full = match parts.as_slice() {
        [t] => vec![m.lake.clone(), crate::text::PUBLIC.to_string(), t.clone()],
        [s, t] => vec![m.lake.clone(), s.clone(), t.clone()],
        [l, s, t] => vec![l.clone(), s.clone(), t.clone()],
        _ => return None,
    };
    let full = full.iter().map(|p| crate::measure_query::ident(p)).collect::<Vec<_>>().join(".");
    let mut qualifiers: Vec<String> = parts.last().into_iter().cloned().collect();
    qualifiers.extend(alias.as_ref().map(|a| crate::text::ident(&a.name)));
    let source = match &d.select.selection {
        None => full,
        Some(w) => format!("SELECT * FROM {full}{} WHERE {}", alias.as_ref().map_or(String::new(), |a| format!(" AS {}", crate::text::print_name(&a.name))), crate::text::print(&plain(w, &qualifiers))),
    };
    Some(Over { source, qualifiers })
}

/// An expression with its columns' table qualifiers taken off (`o.region` is `region`).
fn plain(e: &Expr, qualifiers: &[String]) -> Expr {
    let mut out = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut out, |x: &mut Expr| {
        if let Expr::CompoundIdentifier(p) = x {
            if p.len() == 2 && qualifiers.contains(&crate::text::ident(&p[0])) {
                *x = Expr::Identifier(p[1].clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// A measure as an Ossie metric of its dataset: each measure it names written out (in parentheses), then each column it
/// reads written `source.c`.
fn written_out(d: &Definition, name: &str) -> Result<Expr> {
    let e = inlined(d, name, &mut vec![])?;
    let mut out = e;
    let _ = crate::walk::visit_expressions_mut(&mut out, |x: &mut Expr| {
        let column = match x {
            Expr::Identifier(i) => Some(i.clone()),
            Expr::CompoundIdentifier(p) => p.last().cloned(),
            _ => None,
        };
        if let Some(c) = column {
            *x = Expr::CompoundIdentifier(vec![Ident::new("source"), c]);
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(out)
}

/// A measure's expression with each measure it names (outside its aggregates) written in its place; `path` refuses a loop.
fn inlined(d: &Definition, name: &str, path: &mut Vec<String>) -> Result<Expr> {
    if path.iter().any(|p| p == name) {
        return Err(crate::codes::coded("42P17", format!("measures {} and {name} refer to each other", path.last().map_or(name, String::as_str))));
    }
    let Some((_, expr)) = d.measures.iter().find(|(n, _)| n == name) else { return Err(crate::codes::coded("42703", format!("no measure named {name}"))) };
    path.push(name.to_string());
    // its aggregates set aside (a column inside one is never a measure), the measures it names written out, then put back
    let mut aggregates = vec![];
    let mut e = expr.clone();
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if matches!(x, Expr::Function(f) if crate::measure_views::aggregate(&f.name)) {
            aggregates.push(std::mem::replace(x, Expr::Identifier(Ident::new(format!("\u{1}{}", aggregates.len())))));
        }
        ControlFlow::<()>::Continue(())
    });
    let mut failed = None;
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if let Expr::Identifier(i) = x {
            if let Some(n) = i.value.strip_prefix('\u{1}').and_then(|n| n.parse::<usize>().ok()) {
                *x = aggregates[n].clone();
            } else {
                let inner = crate::text::ident(i);
                if d.measures.iter().any(|(n, _)| *n == inner) {
                    match inlined(d, &inner, path) {
                        Ok(y) => *x = Expr::Nested(Box::new(y)),
                        Err(err) => failed = Some(err),
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    path.pop();
    match failed {
        Some(err) => Err(err),
        None => Ok(e),
    }
}

/// A SQL type as Ossie's `datatype`, and whether Ossie has a name for it (`Opaque` when not).
fn datatype(ty: &str) -> (&'static str, bool) {
    let t = ty.to_uppercase();
    let head = t.split(['(', ' ', '<', '[']).next().unwrap_or_default();
    let named = match head {
        "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT" | "HUGEINT" | "UTINYINT" | "USMALLINT" | "UINTEGER" | "UBIGINT" | "INT2" | "INT4" | "INT8" => "Integer",
        "DECIMAL" | "NUMERIC" => "Decimal",
        "DOUBLE" | "FLOAT" | "REAL" | "FLOAT4" | "FLOAT8" => "Float",
        "BOOLEAN" | "BOOL" => "Boolean",
        "DATE" => "Date",
        "TIME" if !t.contains("ZONE") => "Time",
        "TIMESTAMP" if t.contains("WITH TIME ZONE") => "DateTimeTz",
        "TIMESTAMP" => "DateTime",
        "TIMESTAMPTZ" => "DateTimeTz",
        "VARCHAR" | "TEXT" | "CHAR" | "STRING" | "CHARACTER" | "BPCHAR" => "String",
        _ => "Opaque",
    };
    (named, named != "Opaque")
}

// ---------------------------------------------------------------- Ossie in (S1-8c)

/// One row of `pondra.from_ossie`: what became of one thing the document holds, and the statement that makes it (none
/// when it is left out, or is made by another row's).
#[derive(Debug, PartialEq)]
pub struct Row {
    pub kind: &'static str,
    pub item: String,
    pub outcome: &'static str,
    pub reason: String,
    pub statement: Option<String>,
}

/// The call's form, said when it is written wrong.
pub const FROM: &str = "pondra.from_ossie('<an Ossie document, YAML or JSON>' [, into => 'schema'])";

/// `pondra.from_ossie(…)`'s arguments: the document, and the schema it goes into.
pub fn of_call(args: &[ast::FunctionArg]) -> Result<(String, Option<String>)> {
    use datafusion::sql::sqlparser::ast::{DollarQuotedString, Value as V};
    let a = crate::text::args("pondra.from_ossie", args).map_err(|e| coded("42601", format!("{e:#}: {FROM}")))?;
    let text = |what: &str, e: &Expr| match e {
        Expr::Value(v) => match &v.value {
            V::SingleQuotedString(s) | V::DollarQuotedString(DollarQuotedString { value: s, .. }) => Ok(s.clone()),
            _ => Err(coded("22023", format!("pondra.from_ossie: {what}, not {e}: {FROM}"))),
        },
        _ => Err(coded("22023", format!("pondra.from_ossie: {what}, not {e}: {FROM}"))),
    };
    let [doc] = a.given[..] else { return Err(coded("42601", format!("pondra.from_ossie takes one document, then into => by name: {FROM}"))) };
    let mut into = None;
    for (n, e) in &a.named {
        match n.as_str() {
            "into" => into = Some(text("into => is a schema's name, in quotes", e)?),
            other => return Err(coded("42883", format!("pondra.from_ossie has no argument {other}: {FROM}"))),
        }
    }
    Ok((text("the document is text (in quotes, or between $$ and $$)", doc)?, into))
}

/// The rows as a query, as the call's place in a FROM takes it.
pub fn sql(rows: &[Row]) -> String {
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let values = rows.iter().map(|r| {
        let statement = r.statement.as_deref().map_or_else(|| "CAST(NULL AS VARCHAR)".to_string(), lit);
        format!("({}, {}, {}, {}, {statement})", lit(r.kind), lit(&r.item), lit(r.outcome), lit(&r.reason))
    });
    format!("SELECT * FROM (VALUES {}) AS t(kind, item, outcome, reason, statement)", values.collect::<Vec<_>>().join(", "))
}

/// The statements that make an Ossie document's models in this lake, one row for each thing it holds, with what became
/// of it: kept, changed or dropped, and why. Nothing is run: the rows are a draft a person reads and runs (ontology rule
/// 1). Reads a model at the document's root (0.3), or each of a `semantic_model` list (0.1.1), `custom_extensions` and
/// `dialects` too.
pub fn read(doc: &str, into: Option<&str>) -> Result<Vec<Row>> {
    let y: Y = serde_yaml::from_str(doc).map_err(|e| coded("22P02", format!("pondra.from_ossie: the document is neither YAML nor JSON: {e}")))?;
    let models: Vec<&Y> = match y.get("semantic_model") {
        Some(Y::Sequence(list)) => list.iter().collect(),
        Some(_) => return Err(coded("22P02", "pondra.from_ossie: semantic_model is a list of models")),
        None if y.is_mapping() => vec![&y],
        None => return Err(coded("22P02", "pondra.from_ossie: an Ossie document is a model: version, name and datasets")),
    };
    if models.is_empty() {
        return Err(coded("22023", "pondra.from_ossie: the document holds no model"));
    }
    if models.len() > 1 && into.is_some() {
        return Err(coded("22023", format!("pondra.from_ossie: into => names one schema, and the document holds {} models (each goes into a schema of its own name)", models.len())));
    }
    let mut out = vec![];
    for m in models {
        model_rows(m, into, &mut out)?;
    }
    Ok(out)
}

fn coded(code: &'static str, message: impl Into<String>) -> anyhow::Error { crate::codes::coded(code, message) }

fn str_of<'a>(y: &'a Y, key: &str) -> Option<&'a str> { y.get(key).and_then(Y::as_str) }

fn seq<'a>(y: &'a Y, key: &str) -> &'a [Y] { y.get(key).and_then(Y::as_sequence).map_or(&[], Vec::as_slice) }

fn names(y: Option<&Y>) -> Vec<String> { y.and_then(Y::as_sequence).into_iter().flatten().filter_map(|v| v.as_str().map(String::from)).collect() }

fn quote(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }

fn list_sql(names: &[String]) -> String { names.iter().map(|n| crate::measure_query::ident(n)).collect::<Vec<_>>().join(", ") }

fn row(kind: &'static str, item: &str, outcome: &'static str, reason: impl Into<String>, statement: Option<String>) -> Row {
    Row { kind, item: item.to_string(), outcome, reason: reason.into(), statement }
}

fn model_rows(m: &Y, into: Option<&str>, out: &mut Vec<Row>) -> Result<()> {
    let name = str_of(m, "name").ok_or_else(|| coded("22023", "pondra.from_ossie: a model has a name"))?;
    let schema = into.unwrap_or(name);
    let s = crate::measure_query::ident(schema);
    let version = str_of(m, "version").map_or(String::new(), |v| format!(", Ossie {v}"));
    out.push(row("schema", schema, "kept", format!("model {name}{version}"), Some(format!("CREATE SCHEMA IF NOT EXISTS {s}"))));
    if let Some(d) = str_of(m, "description") {
        out.push(row("schema", schema, "kept", "its description", Some(format!("COMMENT ON SCHEMA {s} IS {}", quote(d)))));
    }
    about_rows("schema", schema, &format!("ALTER SCHEMA {s}"), m.get("ai_context"), None, out);
    // a model's metric of one dataset is made that dataset's measure; one across datasets can't be one view's
    let datasets = seq(m, "datasets");
    let mut moved: Vec<(String, &Y, String)> = vec![];
    for metric in seq(m, "metrics") {
        let item = format!("{schema}.{}", str_of(metric, "name").unwrap_or("?"));
        let Some((x, _)) = expression(metric.get("expression")) else {
            out.push(row("metric", &item, "dropped", "it has no expression", None));
            continue;
        };
        match model_metric(&x, datasets) {
            Ok((d, sql)) => moved.push((d, metric, sql)),
            Err(why) => out.push(row("metric", &item, "dropped", why, None)),
        }
    }
    let ours = into.is_none_or(|i| i == name); // (the statements Pondra wrote name their own schema)
    let mut made_ours = vec![];
    for d in datasets {
        if let Some(n) = dataset_rows(d, schema, ours, &moved, out) {
            made_ours.push(n);
        }
    }
    for r in seq(m, "relationships") {
        relationship_rows(r, schema, datasets, &made_ours, out);
    }
    extension_rows("schema", schema, m, out);
    Ok(())
}

/// What a thing means, from its `ai_context` (and a field's `label`), as `SET (…)` after `head`; what no option says is
/// dropped, by name.
fn about_rows(kind: &'static str, item: &str, head: &str, ai: Option<&Y>, label: Option<&str>, out: &mut Vec<Row>) {
    let mut set = vec![];
    let mut changed = None;
    if let Some(l) = label {
        set.push(format!("label = {}", quote(l)));
    }
    match ai {
        None | Some(Y::Null) => {}
        Some(Y::String(t)) => {
            set.push(format!("instructions = {}", quote(t)));
            changed = Some("its ai_context, text, kept as its instructions");
        }
        Some(Y::Mapping(a)) => {
            for (k, v) in a {
                match (k.as_str(), v) {
                    (Some("instructions"), Y::String(t)) => set.push(format!("instructions = {}", quote(t))),
                    (Some("synonyms"), Y::Sequence(_)) => set.push(format!("synonyms = [{}]", names(Some(v)).iter().map(|s| quote(s)).collect::<Vec<_>>().join(", "))),
                    (Some("examples"), _) => out.push(row(kind, item, "dropped", "ai_context's examples: a question here is its words and the query that answers it (ALTER … ADD QUESTION name 'words' AS SELECT …)", None)),
                    (k, _) => out.push(row(kind, item, "dropped", format!("ai_context's {}: no option says it", k.unwrap_or("?")), None)),
                }
            }
        }
        Some(_) => out.push(row(kind, item, "dropped", "ai_context is text or a mapping", None)),
    }
    if !set.is_empty() {
        let (outcome, reason) = changed.map_or(("kept", "what it means"), |c| ("changed", c));
        out.push(row(kind, item, outcome, reason, Some(format!("{head} SET ({})", set.join(", ")))));
    }
}

/// Other vendors' `nonportable_extensions` (or `custom_extensions`) of a thing: dropped, each by its vendor's name.
fn extension_rows(kind: &'static str, item: &str, y: &Y, out: &mut Vec<Row>) {
    for x in seq(y, "nonportable_extensions").iter().chain(seq(y, "custom_extensions")) {
        let vendor = str_of(x, "vendor_name").unwrap_or("?");
        if vendor != VENDOR {
            out.push(row(kind, item, "dropped", format!("{vendor}'s nonportable_extensions, which Pondra doesn't read"), None));
        }
    }
}

/// An expression object's SQL: its `sql`, else its OSSIE_SQL_2026 or ANSI_SQL dialect's (`nonportable_dialects`, or
/// `dialects` before 0.3), else its first dialect's, with a note that it is kept as written.
fn expression(x: Option<&Y>) -> Option<(String, Option<String>)> {
    let x = x?;
    if let Some(s) = x.as_str() {
        return Some((s.to_string(), None));
    }
    if let Some(s) = str_of(x, "sql") {
        return Some((s.to_string(), None));
    }
    let list = x.get("nonportable_dialects").or_else(|| x.get("dialects"))?.as_sequence()?;
    let dialect = |e: &Y| str_of(e, "dialect").unwrap_or("?").to_string();
    for want in ["OSSIE_SQL_2026", "ANSI_SQL"] {
        if let Some(e) = list.iter().find(|e| dialect(e).eq_ignore_ascii_case(want)) {
            return Some((str_of(e, "expression")?.to_string(), None));
        }
    }
    let first = list.first()?;
    Some((str_of(first, "expression")?.to_string(), Some(format!("written in {}, kept as written", dialect(first)))))
}

fn parsed(x: &str) -> std::result::Result<Expr, String> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(x).map_err(|e| format!("its expression isn't SQL Pondra reads: {e}"))?;
    let e = crate::parsed::next_expression(&mut p).map_err(|e| format!("its expression isn't SQL Pondra reads: {e}"))?;
    match p.peek_token().token {
        datafusion::sql::sqlparser::tokenizer::Token::EOF => Ok(e),
        t => Err(format!("its expression isn't one expression ({t} after it)")),
    }
}

fn is_agg(name: &ast::ObjectName) -> bool { crate::text::object(name).eq_ignore_ascii_case("agg") }

/// A model's metric as one dataset's measure: the dataset it reads, and its SQL with `d.field` written `field` and
/// `AGG(d.metric)` written `metric`. Refused (its reason) when it reads more than one dataset.
fn model_metric(x: &str, datasets: &[Y]) -> std::result::Result<(String, String), String> {
    let mut e = parsed(x)?;
    let dataset_names: Vec<&str> = datasets.iter().filter_map(|d| str_of(d, "name")).collect();
    let mut read: Vec<String> = vec![];
    let _ = crate::walk::visit_expressions(&e, |x: &Expr| {
        if let Expr::CompoundIdentifier(p) = x {
            if p.len() == 2 {
                let d = crate::text::ident(&p[0]);
                if let Some(found) = dataset_names.iter().find(|n| n.eq_ignore_ascii_case(&d)) {
                    if !read.iter().any(|r| r == found) {
                        read.push(found.to_string());
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    let [d] = read.as_slice() else {
        return Err(match read.len() {
            0 => "it names no dataset's field (dataset.field)".to_string(),
            _ => format!("it reads {}: a measure is one view's, so join them in a view, or ask each with pondra.measures", read.join(" and ")),
        });
    };
    // AGG(d.metric) first (its argument is seen before it), then each d.field
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if let Expr::Function(f) = x {
            if let (true, ast::FunctionArguments::List(l)) = (is_agg(&f.name), &f.args) {
                if let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Expr::CompoundIdentifier(p)))] = l.args.as_slice() {
                    if p.len() == 2 {
                        *x = Expr::Identifier(p[1].clone()); // (the measure of that name)
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if let Expr::CompoundIdentifier(p) = x {
            if p.len() == 2 && crate::text::ident(&p[0]).eq_ignore_ascii_case(d) {
                *x = Expr::Identifier(p[1].clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
    Ok((d.clone(), crate::text::print(&e)))
}

/// A dataset-scoped metric's SQL as a measure of the view the dataset becomes: each field it names written as the
/// field's expression, `source.c` read from the view's FROM (named `source`). `AGG(…)` evaluates a measure of the
/// source: refused (its reason).
fn measure_sql(x: &str, fields: &[(String, String)]) -> std::result::Result<String, String> {
    let mut e = parsed(x)?;
    let mut agg = false;
    let _ = crate::walk::visit_expressions(&e, |x: &Expr| {
        agg |= matches!(x, Expr::Function(f) if is_agg(&f.name));
        ControlFlow::<()>::Continue(())
    });
    if agg {
        return Err("AGG(…) evaluates a measure of its source: write the measure out over the source's own columns".into());
    }
    let mut failed = None;
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if let Expr::Identifier(i) = x {
            let n = crate::text::ident(i);
            if let Some((_, f)) = fields.iter().find(|(name, _)| name.eq_ignore_ascii_case(&n)) {
                match parsed(f) {
                    Ok(f) => *x = Expr::Nested(Box::new(f)),
                    Err(why) => failed = Some(why),
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    match failed {
        Some(why) => Err(why),
        None => Ok(crate::text::print(&e)),
    }
}

/// The source as a view's FROM, written back from its parse: a table's name, or one query that writes nothing, in
/// parentheses; named `source`. Anything else (a second statement, a write, words after the name) is no source, and
/// its dataset is dropped: a document from elsewhere puts no statement of its own under a row that says "kept" (12-02
/// audit H1).
fn from_source(source: &str) -> std::result::Result<String, String> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let no = || "its source is neither a table's name nor one query that only reads".to_string();
    if let Ok(mut p) = Parser::new(&GenericDialect {}).try_with_sql(source) {
        if let (Ok(name), Token::EOF) = (p.parse_object_name(false), p.peek_token().token) {
            // (each part as `print` writes a name: sqlparser's own print of one holding `""` or `\"` reads back as another)
            let name = name.0.iter().map(|p| p.as_ident().map_or_else(|| p.to_string(), crate::text::print_name)).collect::<Vec<_>>().join(".");
            return Ok(format!("{name} AS source"));
        }
    }
    let Ok(stmts) = crate::parsed::once(source) else { return Err(no()) };
    let [ast::Statement::Query(q)] = &stmts[..] else { return Err(no()) };
    struct Writes;
    impl ast::Visitor for Writes {
        type Break = ();
        fn pre_visit_statement(&mut self, _: &ast::Statement) -> ControlFlow<()> { ControlFlow::Break(()) } // (a statement inside a query: a write in its WITH)
    }
    match crate::walk::visit(q.as_ref(), &mut Writes) {
        ControlFlow::Break(()) => Err(no()),
        ControlFlow::Continue(()) => Ok(format!("({}) AS source", crate::text::print(q.as_ref()))),
    }
}

/// A PONDRA extension's `sql` for dataset `full` (as SQL names it), if each of its statements is one `SHOW CREATE` writes
/// for that dataset: its CREATE TABLE, VIEW or MATERIALIZED VIEW, a COMMENT ON it or its columns, and an ALTER of it
/// that says what it or a column means (SET (…), SET TAG, ADD QUESTION). Else why not: a document from elsewhere may say
/// it is ours (12-02 audit H1).
fn our_statements(sql: &str, full: &str) -> std::result::Result<String, String> {
    use std::sync::LazyLock;
    const NAME: &str = r#"((?:"(?:[^"]|"")*"|\w+)(?:\s*\.\s*(?:"(?:[^"]|"")*"|\w+))*)"#;
    const KIND: &str = r"(?:TABLE|VIEW|MATERIALIZED\s+VIEW)";
    static OURS: LazyLock<[regex::Regex; 4]> = LazyLock::new(|| [
        format!(r"(?is)^CREATE\s+{KIND}\s+(?:IF\s+NOT\s+EXISTS\s+)?{NAME}[\s(]"), // (never OR REPLACE, which SHOW CREATE doesn't write: run, it would replace a table's rows, 12-04 audit L3)
        format!(r"(?is)^COMMENT\s+ON\s+{KIND}\s+{NAME}\s+IS\s"),
        format!(r#"(?is)^COMMENT\s+ON\s+COLUMN\s+{NAME}\s*\.\s*(?:"(?:[^"]|"")*"|\w+)\s+IS\s"#),
        format!(r#"(?is)^ALTER\s+{KIND}\s+{NAME}\s+(?:ALTER\s+(?:COLUMN\s+)?(?:"(?:[^"]|"")*"|\w+)\s+)?(?:SET\s*\(|SET\s+TAG\s|ADD\s+QUESTION\s)"#),
    ].map(|r| regex::Regex::new(&r).expect("a regex")));
    let want = crate::text::object_of(full);
    let mut kept = vec![];
    for one in crate::routines::split(sql) {
        let text = crate::text::first_word(&one).trim_end().trim_end_matches(';').trim_end();
        if text.is_empty() {
            continue;
        }
        let named = OURS.iter().find_map(|r| r.captures(text)).map(|c| crate::text::object_of(&c[1]));
        if named.as_deref() != Some(want.as_str()) {
            let head: String = text.split_whitespace().take(4).collect::<Vec<_>>().join(" ");
            return Err(format!("its PONDRA statements hold one that isn't one SHOW CREATE writes for {full} ({head} …)"));
        }
        kept.push(text.to_string());
    }
    match kept.is_empty() {
        true => Err("its PONDRA statements are empty".into()),
        false => Ok(kept.join(";\n")),
    }
}

/// A dataset's rows: the view it becomes, its comments and what it means; Some(its name) when it is made from the
/// statements Pondra wrote (its own nonportable extension), which hold its links too.
fn dataset_rows(d: &Y, schema: &str, ours: bool, moved: &[(String, &Y, String)], out: &mut Vec<Row>) -> Option<String> {
    let Some(name) = str_of(d, "name") else {
        out.push(row("dataset", schema, "dropped", "a dataset with no name", None));
        return None;
    };
    let item = format!("{schema}.{name}");
    let full = format!("{}.{}", crate::measure_query::ident(schema), crate::measure_query::ident(name));
    let pondra = seq(d, "nonportable_extensions").iter().chain(seq(d, "custom_extensions")).find(|x| str_of(x, "vendor_name") == Some(VENDOR));
    if let (true, Some(sql)) = (ours, pondra.and_then(|x| x.get("data")).and_then(|data| str_of(data, "sql"))) {
        match our_statements(sql, &full) {
            Ok(sql) => {
                out.push(row("dataset", &item, "kept", "the statements Pondra wrote it from (nonportable_extensions, PONDRA)", Some(sql)));
                return Some(name.to_string());
            }
            Err(why) => out.push(row("dataset", &item, "dropped", format!("{why}: read from its portable parts instead"), None)),
        }
    }
    let Some(source) = str_of(d, "source") else {
        out.push(row("dataset", &item, "dropped", "it has no source", None));
        return None;
    };
    let source = match from_source(source) {
        Ok(s) => s,
        Err(why) => {
            out.push(row("dataset", &item, "dropped", why, None));
            return None;
        }
    };
    let mut select = vec![];
    let mut fields: Vec<(String, String)> = vec![];
    let mut later = vec![]; // (its parts' rows, after the view's own)
    for f in seq(d, "fields") {
        let Some(fname) = str_of(f, "name") else { continue };
        let fitem = format!("{item}.{fname}");
        let Some((x, note)) = expression(f.get("expression")) else {
            later.push(row("field", &fitem, "dropped", "it has no expression", None));
            continue;
        };
        let x = match parsed(&x) {
            Ok(e) => crate::text::print(&e),
            Err(why) => {
                later.push(row("field", &fitem, "dropped", why, None));
                continue;
            }
        };
        let named = crate::measure_query::ident(fname);
        select.push(if x.trim() == named { named } else { format!("{x} AS {named}") }); // (a column read as it is named: `id`, not `id AS id`)
        fields.push((fname.to_string(), x));
        later.push(row("field", &fitem, if note.is_some() { "changed" } else { "kept" }, note.unwrap_or_else(|| "a column of the view".into()), None));
        let is_time = f.get("dimension").and_then(|x| x.get("is_time")).and_then(Y::as_bool);
        let temporal = str_of(f, "datatype").is_some_and(|t| matches!(t, "Date" | "Time" | "DateTime" | "DateTimeTz"));
        if is_time == Some(true) && !temporal {
            later.push(row("field", &fitem, "dropped", "is_time on a field of no time type: the time option that says it comes with S3", None));
        }
        comment_rows("field", &fitem, &format!("COMMENT ON COLUMN {full}.{}", crate::measure_query::ident(fname)), f, &mut later);
        about_rows("field", &fitem, &format!("ALTER VIEW {full} ALTER COLUMN {}", crate::measure_query::ident(fname)), f.get("ai_context"), str_of(f, "label"), &mut later);
        extension_rows("field", &fitem, f, &mut later);
    }
    let own: Vec<(&Y, Option<String>)> = seq(d, "metrics").iter().map(|m| (m, None)).collect();
    let model: Vec<(&Y, Option<String>)> = moved.iter().filter(|(n, _, _)| n.eq_ignore_ascii_case(name)).map(|(_, m, sql)| (*m, Some(sql.clone()))).collect();
    for (m, given) in own.into_iter().chain(model) {
        let Some(mname) = str_of(m, "name") else { continue };
        let mitem = format!("{item}.{mname}");
        let from_model = given.is_some();
        let x = match given.or_else(|| expression(m.get("expression")).map(|(x, _)| x)) {
            Some(x) => x,
            None => {
                later.push(row("metric", &mitem, "dropped", "it has no expression", None));
                continue;
            }
        };
        match measure_sql(&x, &fields) {
            Ok(sql) => {
                select.push(format!("{sql} AS MEASURE {}", crate::measure_query::ident(mname)));
                let (outcome, reason) = match from_model {
                    true => ("changed", format!("a model's metric of {name} alone, made a measure of its view")),
                    false => ("kept", "a measure of the view".to_string()),
                };
                later.push(row("metric", &mitem, outcome, reason, None));
            }
            Err(why) => {
                later.push(row("metric", &mitem, "dropped", why, None));
                continue;
            }
        }
        comment_rows("metric", &mitem, &format!("COMMENT ON COLUMN {full}.{}", crate::measure_query::ident(mname)), m, &mut later);
        about_rows("metric", &mitem, &format!("ALTER VIEW {full} ALTER COLUMN {}", crate::measure_query::ident(mname)), m.get("ai_context"), None, &mut later);
        extension_rows("metric", &mitem, m, &mut later);
    }
    // its keys, as the view's key facts: each names its fields
    let mut keys = vec![];
    let field_named = |n: &String| fields.iter().any(|(f, _)| f.eq_ignore_ascii_case(n));
    let key = names(d.get("primary_key"));
    if !key.is_empty() {
        match key.iter().all(field_named) {
            true => keys.push(format!("PRIMARY KEY ({}) NOT ENFORCED", list_sql(&key))),
            false => later.push(row("key", &item, "dropped", format!("primary_key ({}) names a column that isn't one of its fields", key.join(", ")), None)),
        }
    }
    for u in seq(d, "unique_keys") {
        let u = names(Some(u));
        match !u.is_empty() && u.iter().all(field_named) {
            true => keys.push(format!("UNIQUE ({}) NOT ENFORCED", list_sql(&u))),
            false => later.push(row("key", &item, "dropped", format!("unique key ({}) names a column that isn't one of its fields", u.join(", ")), None)),
        }
    }
    let (outcome, reason, columns) = match select.is_empty() {
        true => ("changed", "it names no field, so its view reads every column of its source", "*".to_string()),
        false => ("kept", "a view over its source", select.join(", ")),
    };
    let facts = if keys.is_empty() { String::new() } else { format!(" ({})", keys.join(", ")) };
    out.push(row("dataset", &item, outcome, reason, Some(format!("CREATE VIEW {full}{facts} AS SELECT {columns} FROM {source}"))));
    comment_rows("dataset", &item, &format!("COMMENT ON VIEW {full}"), d, out);
    about_rows("dataset", &item, &format!("ALTER VIEW {full}"), d.get("ai_context"), None, out);
    extension_rows("dataset", &item, d, out);
    out.extend(later);
    None
}

/// A thing's `description` as `COMMENT ON … IS '…'` after `head`.
fn comment_rows(kind: &'static str, item: &str, head: &str, y: &Y, out: &mut Vec<Row>) {
    if let Some(c) = str_of(y, "description") {
        out.push(row(kind, item, "kept", "its description", Some(format!("{head} IS {}", quote(c)))));
    }
}

/// A relationship as a link of its many side's view: `ALTER VIEW from ADD CONSTRAINT name FOREIGN KEY (…) REFERENCES to
/// (…) NOT ENFORCED`. Made already when its dataset came from Pondra's statements.
fn relationship_rows(r: &Y, schema: &str, datasets: &[Y], made_ours: &[String], out: &mut Vec<Row>) {
    let name = str_of(r, "name").unwrap_or("?");
    let item = format!("{schema}.{name}");
    let (Some(from), Some(to)) = (str_of(r, "from"), str_of(r, "to")) else {
        out.push(row("relationship", &item, "dropped", "it names no from and to dataset", None));
        return;
    };
    let known = |n: &str| datasets.iter().any(|d| str_of(d, "name") == Some(n));
    if !known(from) || !known(to) {
        out.push(row("relationship", &item, "dropped", format!("{} isn't a dataset of the model", if known(from) { to } else { from }), None));
        return;
    }
    let (fc, tc) = (names(r.get("from_columns")), names(r.get("to_columns")));
    if fc.is_empty() || fc.len() != tc.len() {
        out.push(row("relationship", &item, "dropped", "from_columns and to_columns name as many fields each", None));
        return;
    }
    let (many, one, mc, oc, outcome, reason) = match str_of(r, "cardinality") {
        None | Some("ManyToOne") | Some("OneToOne") => (from, to, &fc, &tc, "kept", format!("a link of {from} to {to}")),
        Some("OneToMany") => (to, from, &tc, &fc, "changed", format!("OneToMany: a link of {to}, its many side, to {from}")),
        Some(c) => {
            out.push(row("relationship", &item, "dropped", format!("cardinality {c}: Ossie's are ManyToOne, OneToMany and OneToOne"), None));
            return;
        }
    };
    if made_ours.iter().any(|m| m == many) {
        out.push(row("relationship", &item, "kept", format!("in {many}'s own statements"), None));
        return;
    }
    let view = |n: &str| format!("{}.{}", crate::measure_query::ident(schema), crate::measure_query::ident(n));
    out.push(row("relationship", &item, outcome, reason, Some(format!(
        "ALTER VIEW {} ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}) NOT ENFORCED", view(many), crate::measure_query::ident(name), list_sql(mc), view(one), list_sql(oc)))));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish::{Column, Link};

    fn column(name: &str, ty: &str) -> Column { Column { name: name.into(), ty: Some(ty.into()), ..Column::default() } }
    fn measure(name: &str, ty: &str, x: &str) -> Column { Column { is_measure: true, measure: Some(x.into()), ..column(name, ty) } }
    fn stored(sql: &str) -> String { sql.replace(" AS MEASURE ", " AS \"pondra_measure:").replace('@', "\"") }

    fn shop() -> Model {
        let about = |pairs: serde_json::Value| -> Option<About> { serde_json::from_value(pairs).ok() };
        Model {
            lake: "lake".into(),
            schema: "shop".into(),
            comment: Some("The web shop".into()),
            about: about(serde_json::json!({"instructions": "Only paid orders count"})),
            questions: vec!["Which regions sell most?".into()],
            entities: vec![
                Entity {
                    name: "customers".into(), kind: "table".into(), key: vec!["id".into()], unique: vec![vec!["email".into()]],
                    columns: vec![column("id", "BIGINT"), column("email", "VARCHAR"), column("seen", "UUID")],
                    about: about(serde_json::json!({"synonyms": ["clients", "buyers"]})),
                    script: Some("CREATE TABLE shop.customers (…);".into()),
                    ..Entity::default()
                },
                Entity {
                    name: "orders".into(), kind: "table".into(), key: vec!["id".into()],
                    columns: vec![column("id", "BIGINT"), column("customer_id", "BIGINT"), column("amount", "DECIMAL(10,2)"), column("status", "VARCHAR"), column("day", "DATE")],
                    links: vec![
                        Link { name: "orders_customer_id_fkey".into(), columns: vec!["customer_id".into()], to: "customers".into(), inside: true, to_columns: vec![] },
                        Link { name: "orders_store_fkey".into(), columns: vec!["id".into()], to: "other.stores".into(), inside: false, to_columns: vec![] },
                    ],
                    ..Entity::default()
                },
                Entity {
                    name: "sales".into(), kind: "view".into(), comment: Some("Paid sales".into()),
                    columns: vec![column("region", "VARCHAR"), column("day", "DATE"), measure("revenue", "DECIMAL(20,2)", "sum(o.amount)"),
                                  measure("orders_n", "BIGINT", "count(*)"), measure("per_order", "DECIMAL(38,10)", "revenue / orders_n")],
                    sql: Some(stored("SELECT upper(o.status) AS region, o.day, sum(o.amount) AS MEASURE revenue@, count(*) AS MEASURE orders_n@, revenue / orders_n AS MEASURE per_order@ FROM shop.orders AS o WHERE o.status <> 'void'")),
                    ..Entity::default()
                },
                Entity {
                    name: "joined".into(), kind: "view".into(),
                    columns: vec![column("email", "VARCHAR"), measure("spent", "DECIMAL(20,2)", "sum(o.amount)")],
                    sql: Some(stored("SELECT c.email, sum(o.amount) AS MEASURE spent@ FROM shop.orders o JOIN shop.customers c ON o.customer_id = c.id")),
                    ..Entity::default()
                },
            ],
        }
    }

    #[test]
    fn a_schema_as_an_ossie_model() {
        let doc = ossie(&shop()).unwrap();
        let head = "# Apache Ossie 0.3.0.dev0: schema shop of database lake, written by Pondra\n\
                    # left out: link orders_store_fkey of orders to other.stores: a table of another schema, and a relationship joins two datasets of one model\n";
        assert!(doc.starts_with(head), "{doc}");
        let y: serde_yaml::Value = serde_yaml::from_str(&doc).unwrap();
        assert_eq!(y["version"], text("0.3.0.dev0"));
        assert_eq!(y["name"], text("shop"));
        assert_eq!(y["description"], text("The web shop"));
        assert_eq!(y["ai_context"]["instructions"], text("Only paid orders count"));
        assert_eq!(y["ai_context"]["examples"][0], text("Which regions sell most?"));
        let customers = &y["datasets"][0];
        assert_eq!((&customers["source"], &customers["primary_key"][0], &customers["unique_keys"][0][0]), (&text("lake.shop.customers"), &text("id"), &text("email")));
        assert_eq!(customers["ai_context"]["synonyms"], texts(&["clients".to_string(), "buyers".to_string()]));
        assert_eq!(customers["fields"][2]["datatype"], text("Opaque"));
        assert_eq!(customers["fields"][2]["nonportable_extensions"][0]["data"]["type"], text("UUID"));
        assert_eq!(customers["nonportable_extensions"][0]["vendor_name"], text("PONDRA"));
        assert_eq!(customers["nonportable_extensions"][0]["data"]["sql"], text("CREATE TABLE shop.customers (…);"));
        assert_eq!(y["datasets"][1]["fields"][2]["datatype"], text("Decimal"));
        assert_eq!(y["relationships"][0], serde_yaml::from_str::<Y>("{name: orders_customer_id_fkey, from: orders, to: customers, from_columns: [customer_id], to_columns: [id]}").unwrap());
        assert_eq!(y["relationships"].as_sequence().map(Vec::len), Some(1));
    }

    #[test]
    fn a_measure_view_over_one_table_is_written_over_the_table() {
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&shop()).unwrap()).unwrap();
        let sales = &y["datasets"][2];
        assert_eq!(sales["source"], text("SELECT * FROM lake.shop.orders AS o WHERE status <> 'void'"));
        assert_eq!(sales["description"], text("Paid sales"));
        assert_eq!(sales["fields"][0]["expression"]["sql"], text("upper(status)"));
        assert_eq!(sales["fields"][1]["expression"]["sql"], text("day"));
        assert_eq!(sales["fields"][1]["datatype"], text("Date"));
        assert_eq!(sales["metrics"][0]["expression"]["sql"], text("sum(source.amount)"));
        assert_eq!(sales["metrics"][1]["expression"]["sql"], text("count(*)"));
        assert_eq!(sales["metrics"][2]["expression"]["sql"], text("(sum(source.amount)) / (count(*))"));
    }

    /// What a document's SQL holds is read again (`from_ossie`), so a string in it is the view's: one with two quotes in a
    /// row, as one after a backslash, isn't as sqlparser prints it (invariant 495).
    #[test]
    fn a_views_strings_are_the_documents() {
        let mut m = shop();
        m.entities[2].sql = Some(stored(r"SELECT CASE WHEN o.status = 'a''''b' THEN 1 END AS region, o.day, sum(o.amount) FILTER (WHERE o.status = 'c\''d') AS MEASURE revenue@, count(*) AS MEASURE orders_n@, revenue / orders_n AS MEASURE per_order@ FROM shop.orders AS o WHERE o.status <> 'e''''f'"));
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&m).unwrap()).unwrap();
        let sales = &y["datasets"][2];
        assert_eq!(sales["source"], text("SELECT * FROM lake.shop.orders AS o WHERE status <> 'e''''f'"));
        assert_eq!(sales["fields"][0]["expression"]["sql"], text("CASE WHEN status = 'a''''b' THEN 1 END"));
        assert_eq!(sales["metrics"][0]["expression"]["sql"], text(r"sum(source.amount) FILTER (WHERE source.status = 'c\''d')"));
    }

    #[test]
    fn a_measure_view_of_a_join_is_its_own_source() {
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&shop()).unwrap()).unwrap();
        let joined = &y["datasets"][3];
        assert_eq!(joined["source"], text("lake.shop.joined"));
        assert_eq!(joined["fields"][0]["expression"]["sql"], text("email"));
        assert_eq!(joined["metrics"][0]["expression"]["sql"], text("AGG(source.spent)"));
    }

    #[test]
    fn a_measure_at_a_changed_context_is_no_metric_and_the_head_says_so() {
        let mut m = shop();
        m.entities[2].columns.extend([measure("day_total", "DECIMAL(20,2)", "revenue AT (ALL region)"), measure("share", "DECIMAL(38,10)", "revenue / day_total")]);
        m.entities[2].sql = Some(stored("SELECT upper(o.status) AS region, o.day, sum(o.amount) AS MEASURE revenue@, count(*) AS MEASURE orders_n@, \
            revenue / orders_n AS MEASURE per_order@, pondra_at(revenue, pondra_all(region)) AS MEASURE day_total@, revenue / day_total AS MEASURE share@ \
            FROM shop.orders AS o WHERE o.status <> 'void'"));
        let doc = ossie(&m).unwrap();
        for name in ["day_total", "share"] {
            assert!(doc.contains(&format!("# left out: measure {name} of sales: it is worked out over other rows than its group's (AT")), "{doc}");
        }
        let y: serde_yaml::Value = serde_yaml::from_str(&doc).unwrap();
        let metrics: Vec<&str> = y["datasets"][2]["metrics"].as_sequence().unwrap().iter().filter_map(|m| m["name"].as_str()).collect();
        assert_eq!(metrics, ["revenue", "orders_n", "per_order"]);
    }

    #[test]
    fn what_a_caller_may_not_see_is_its_own_source() {
        let mut m = shop();
        m.entities[2].sql = None; // (a caller who may not see code: no definition to write it over its table)
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&m).unwrap()).unwrap();
        assert_eq!(y["datasets"][2]["source"], text("lake.shop.sales"));
        assert_eq!(y["datasets"][2]["metrics"][2]["expression"]["sql"], text("AGG(source.per_order)"));
    }

    fn statements(rows: &[Row]) -> Vec<&str> { rows.iter().filter_map(|r| r.statement.as_deref()).collect() }
    fn outcome<'a>(rows: &'a [Row], kind: &str, item: &str) -> Vec<(&'a str, &'a str)> {
        rows.iter().filter(|r| r.kind == kind && r.item == item).map(|r| (r.outcome, r.reason.as_str())).collect()
    }

    #[test]
    fn a_model_read_back_into_another_schema() {
        let rows = read(&ossie(&shop()).unwrap(), Some("shop2")).unwrap();
        let all = statements(&rows);
        for s in [
            "CREATE SCHEMA IF NOT EXISTS shop2",
            "COMMENT ON SCHEMA shop2 IS 'The web shop'",
            "ALTER SCHEMA shop2 SET (instructions = 'Only paid orders count')",
            "CREATE VIEW shop2.customers (PRIMARY KEY (id) NOT ENFORCED, UNIQUE (email) NOT ENFORCED) AS SELECT id, email, seen FROM lake.shop.customers AS source",
            "ALTER VIEW shop2.customers SET (synonyms = ['clients', 'buyers'])",
            "ALTER VIEW shop2.orders ADD CONSTRAINT orders_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES shop2.customers (id) NOT ENFORCED",
            "COMMENT ON VIEW shop2.sales IS 'Paid sales'",
        ] {
            assert!(all.contains(&s), "{s} in {all:#?}");
        }
        let sales = all.iter().find(|s| s.starts_with("CREATE VIEW shop2.sales")).unwrap();
        assert!(sales.contains("upper(status) AS region") && sales.contains("sum(source.amount) AS MEASURE revenue") && sales.contains("count(*) AS MEASURE orders_n")
            && sales.contains("(sum(source.amount)) / (count(*)) AS MEASURE per_order") && sales.ends_with("FROM (SELECT * FROM lake.shop.orders AS o WHERE status <> 'void') AS source"), "{sales}");
        let joined = all.iter().find(|s| s.starts_with("CREATE VIEW shop2.joined")).unwrap();
        assert!(!joined.contains("MEASURE"), "{joined}");
        assert_eq!(outcome(&rows, "metric", "shop2.joined.spent"), [("dropped", "AGG(…) evaluates a measure of its source: write the measure out over the source's own columns")]);
        assert!(outcome(&rows, "schema", "shop2").iter().any(|o| o.0 == "dropped" && o.1.starts_with("ai_context's examples")), "its example question has no query: {rows:#?}");
    }

    #[test]
    fn a_model_read_back_as_pondra_wrote_it() {
        let rows = read(&ossie(&shop()).unwrap(), None).unwrap();
        assert_eq!(rows.iter().find(|r| r.kind == "dataset" && r.item == "shop.customers").and_then(|r| r.statement.as_deref()), Some("CREATE TABLE shop.customers (…)"));
        assert!(statements(&rows).iter().any(|s| s.starts_with("CREATE VIEW shop.orders")), "orders carries no statements of its own here");
    }

    /// 12-02 audit H1: a source is written back from its parse, so a statement after it drops its dataset; PONDRA's
    /// statements are taken only when each is one SHOW CREATE writes for its own dataset, else read from its portable parts.
    #[test]
    fn a_document_carries_no_statement_of_its_own() {
        let doc = |source: &str, ours: &str| format!(
            "version: \"0.1.1\"\nsemantic_model:\n  - name: shop\n    datasets:\n      - name: orders\n        source: {}\n        fields:\n          - {{name: id, expression: id}}\n        nonportable_extensions:\n          - vendor_name: PONDRA\n            data: {{sql: {}}}\n",
            serde_json::to_string(source).unwrap(), serde_json::to_string(ours).unwrap());
        let statements = |rows: &[Row]| rows.iter().filter_map(|r| r.statement.clone()).filter(|s| !s.starts_with("CREATE SCHEMA")).collect::<Vec<_>>();
        let mine = "CREATE VIEW shop.orders AS SELECT id FROM t;\nCOMMENT ON VIEW shop.orders IS 'a; b';\nALTER VIEW shop.orders ALTER COLUMN id SET (label = 'Id');";
        let rows = read(&doc("t", mine), None).unwrap();
        assert_eq!(statements(&rows), ["CREATE VIEW shop.orders AS SELECT id FROM t;\nCOMMENT ON VIEW shop.orders IS 'a; b';\nALTER VIEW shop.orders ALTER COLUMN id SET (label = 'Id')"], "{rows:#?}");
        let replaced = ["CREATE OR REPLACE TABLE shop.orders AS SELECT 1 AS id".to_string(), "CREATE OR REPLACE VIEW shop.orders AS SELECT id FROM t".into()]; // (12-04 audit L3)
        for smuggled in [format!("{mine}\nDROP TABLE customers;"), "CREATE VIEW shop.other AS SELECT 1".into(), "GRANT ALL ON shop.orders TO bob".into(), "ALTER TABLE shop.orders DROP COLUMN id".into()].into_iter().chain(replaced) {
            let rows = read(&doc("t", &smuggled), None).unwrap();
            assert_eq!(statements(&rows), ["CREATE VIEW shop.orders AS SELECT id FROM t AS source"], "{smuggled}: {rows:#?}");
            assert!(outcome(&rows, "dataset", "shop.orders")[0].1.starts_with("its PONDRA statements hold one that isn't one SHOW CREATE writes for shop.orders"), "{rows:#?}");
        }
        for (source, from) in [("sales.public.orders", "sales.public.orders AS source"), ("SELECT id FROM t WHERE x > 1", "(SELECT id FROM t WHERE x > 1) AS source"), ("\"Odd Name\"", "\"Odd Name\" AS source"),
            (r#"s."a\""b""#, r#"s."a\""b" AS source"#), (r#""a""""b""#, r#""a""""b" AS source"#)] {
            assert_eq!(statements(&read(&doc(source, "GRANT x"), None).unwrap()), [format!("CREATE VIEW shop.orders AS SELECT id FROM {from}")], "{source}");
        }
        for source in ["orders AS source; DROP TABLE customers; --", "SELECT 1; DROP TABLE customers", "orders WHERE true", "WITH gone AS (DELETE FROM customers RETURNING *) SELECT * FROM gone"] {
            let rows = read(&doc(source, "GRANT x"), None).unwrap();
            assert!(statements(&rows).iter().all(|s| !s.contains("customers") && !s.contains("CREATE VIEW")), "{source}: {rows:#?}");
            assert!(outcome(&rows, "dataset", "shop.orders").iter().any(|o| o.0 == "dropped" && o.1.starts_with("its source is neither")), "{source}: {rows:#?}");
        }
        // (a literal that holds a `;` is printed with its quotes doubled, so each statement it lands in is still one: audit 12-19 M7)
        // (a field's expression is drafted as its parse prints it, so a line comment can't swallow the field after it: L1's review of #1854)
        let doc_fields = |fields: &[(&str, &str)]| format!(
            "version: \"0.1.1\"\nsemantic_model:\n  - name: shop\n    datasets:\n      - name: orders\n        source: t\n        fields:\n{}",
            fields.iter().map(|(name, expression)| format!("          - {{name: {name}, expression: {}}}\n", serde_json::to_string(expression).unwrap())).collect::<String>());
        for (what, text) in [
            (r"SELECT 'x\'' ; DROP TABLE customers; --'", doc(r"SELECT 'x\'' ; DROP TABLE customers; --'", "GRANT x")),
            (r"SELECT id FROM t WHERE name = 'a\'' ; DROP TABLE customers; --'", doc(r"SELECT id FROM t WHERE name = 'a\'' ; DROP TABLE customers; --'", "GRANT x")),
            (r"field expression 'a\'' ; DROP TABLE customers; --'", doc_fields(&[("id", r"'a\'' ; DROP TABLE customers; --'")])),
            ("a line comment in one field, a newline in a literal in the next", doc_fields(&[("a", "1 --"), ("b", "'x\n; DROP TABLE customers; --'")])),
        ] {
            let rows = read(&text, None).unwrap();
            assert!(statements(&rows).iter().any(|s| s.starts_with("CREATE VIEW shop.orders")), "{what}: the dataset is kept, as its draft: {rows:#?}");
            for s in statements(&rows) {
                let n = Parser::parse_sql(&GenericDialect {}, &s).map_or(0, |v| v.len());
                assert_eq!(n, 1, "{what}: a statement that isn't exactly one: {s}\n{rows:#?}");
            }
        }
        let mut odd = shop();
        odd.schema = "shop\nversion: 9".into();
        assert!(ossie(&odd).unwrap().lines().next().unwrap().contains("schema shop version: 9 of"), "a name's line break stays in its comment (12-02 audit L12)");
    }

    #[test]
    fn another_tools_model_with_what_it_lost() {
        let doc = r#"
version: "0.1.1"
semantic_model:
  - name: sales_analytics
    ai_context: Use it for sales
    datasets:
      - name: orders
        source: sales.public.orders
        primary_key: [order_id]
        fields:
          - name: order_id
            expression: {dialects: [{dialect: ANSI_SQL, expression: order_id}]}
          - name: customer_id
            expression: {dialects: [{dialect: SNOWFLAKE, expression: "customer_id::VARCHAR"}]}
            label: Customer
        custom_extensions:
          - vendor_name: DBT
            data: '{"materialized": "table"}'
      - name: customers
        source: sales.public.customers
        primary_key: [id]
        fields:
          - name: id
            expression: {dialects: [{dialect: ANSI_SQL, expression: id}]}
    relationships:
      - {name: orders_to_customers, from: orders, to: customers, from_columns: [customer_id], to_columns: [id], cardinality: OneToMany}
    metrics:
      - name: total_revenue
        expression: {dialects: [{dialect: ANSI_SQL, expression: SUM(orders.amount)}]}
      - name: per_customer
        expression: {dialects: [{dialect: ANSI_SQL, expression: SUM(orders.amount) / COUNT(DISTINCT customers.id)}]}
"#;
        let rows = read(doc, None).unwrap();
        let all = statements(&rows);
        assert!(all.contains(&"ALTER SCHEMA sales_analytics SET (instructions = 'Use it for sales')"), "{all:#?}");
        assert!(all.contains(&"CREATE VIEW sales_analytics.orders (PRIMARY KEY (order_id) NOT ENFORCED) AS SELECT order_id, customer_id::VARCHAR AS customer_id, SUM(amount) AS MEASURE total_revenue FROM sales.public.orders AS source"), "{all:#?}");
        assert!(all.contains(&"ALTER VIEW sales_analytics.orders ALTER COLUMN customer_id SET (label = 'Customer')"), "{all:#?}");
        assert!(all.contains(&"ALTER VIEW sales_analytics.customers ADD CONSTRAINT orders_to_customers FOREIGN KEY (id) REFERENCES sales_analytics.orders (customer_id) NOT ENFORCED"), "{all:#?}");
        assert_eq!(outcome(&rows, "schema", "sales_analytics")[1].0, "changed");
        assert_eq!(outcome(&rows, "field", "sales_analytics.orders.customer_id")[0], ("changed", "written in SNOWFLAKE, kept as written"));
        assert_eq!(outcome(&rows, "dataset", "sales_analytics.orders").last().map(|o| o.0), Some("dropped"), "DBT's extension: {rows:#?}");
        assert_eq!(outcome(&rows, "metric", "sales_analytics.total_revenue"), []);
        assert_eq!(outcome(&rows, "metric", "sales_analytics.orders.total_revenue")[0].0, "changed");
        assert!(outcome(&rows, "metric", "sales_analytics.per_customer")[0].1.starts_with("it reads orders and customers"), "{rows:#?}");
        assert_eq!(outcome(&rows, "relationship", "sales_analytics.orders_to_customers")[0].0, "changed");
    }

    #[test]
    fn a_document_that_isnt_one_is_refused() {
        let code = |doc: &str, into: Option<&str>| crate::codes::of(&read(doc, into).unwrap_err());
        assert_eq!(code("[1, 2", None), "22P02");
        assert_eq!(code("- a\n- b", None), "22P02");
        assert_eq!(code("semantic_model: []", None), "22023");
        assert_eq!(code("semantic_model: [{name: a, datasets: []}, {name: b, datasets: []}]", Some("x")), "22023");
        assert_eq!(code("version: 0.3.0.dev0\ndatasets: []", None), "22023", "a model has a name");
    }

    #[test]
    fn the_call_and_its_rows() {
        let args = |sql: &str| match Parser::new(&GenericDialect {}).try_with_sql(sql).unwrap().parse_select_item().unwrap() {
            ast::SelectItem::UnnamedExpr(Expr::Function(f)) => match f.args {
                ast::FunctionArguments::List(l) => l.args,
                _ => vec![],
            },
            other => panic!("{other}"),
        };
        assert_eq!(of_call(&args("f('name: a', into => 'b')")).unwrap(), ("name: a".to_string(), Some("b".to_string())));
        assert_eq!(of_call(&args("f($$name: 'a'$$)")).unwrap(), ("name: 'a'".to_string(), None));
        assert_eq!(crate::codes::of(&of_call(&args("f('a', 'b')")).unwrap_err()), "42601");
        assert_eq!(crate::codes::of(&of_call(&args("f('a', colour => 'b')")).unwrap_err()), "42883");
        assert_eq!(crate::codes::of(&of_call(&args("f(1)")).unwrap_err()), "22023");
        let rows = [row("schema", "s", "kept", "it's", Some("CREATE SCHEMA s".into())), row("metric", "s.m", "dropped", "why", None)];
        assert_eq!(sql(&rows), "SELECT * FROM (VALUES ('schema', 's', 'kept', 'it''s', 'CREATE SCHEMA s'), ('metric', 's.m', 'dropped', 'why', CAST(NULL AS VARCHAR))) AS t(kind, item, outcome, reason, statement)");
    }

    #[test]
    fn an_empty_schema_is_refused() {
        let m = Model { lake: "lake".into(), schema: "empty".into(), ..Model::default() };
        assert_eq!(crate::codes::of(&ossie(&m).unwrap_err()), "0A000");
    }
}
