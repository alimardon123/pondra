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
//! table, a link to a table with no key).

use crate::measures::Definition;
use crate::publish::{Entity, Model};
use crate::store::About;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{Expr, Ident, TableFactor};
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
    let mut out = format!("# Apache Ossie {VERSION}: schema {} of database {}, written by Pondra\n", m.schema, m.lake);
    for s in &said {
        out.push_str(&format!("# left out: {s}\n"));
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
        let mut f = Mapping::new();
        put(&mut f, "name", text(&c.name));
        let expression = match (c.is_measure, &over, &definition) {
            (false, Some(o), Some(d)) => d.dimensions.iter().find(|(n, _)| n.eq_ignore_ascii_case(&c.name)).map(|(_, x)| plain(x, &o.qualifiers).to_string()),
            (false, _, _) => None,
            (true, Some(_), Some(d)) => Some(written_out(d, &c.name)?.to_string()),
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
        Some(w) => format!("SELECT * FROM {full}{} WHERE {}", alias.as_ref().map_or(String::new(), |a| format!(" AS {}", a.name)), plain(w, &qualifiers)),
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
        if matches!(x, Expr::Function(f) if crate::measures::aggregate(&f.name)) {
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

    #[test]
    fn a_measure_view_of_a_join_is_its_own_source() {
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&shop()).unwrap()).unwrap();
        let joined = &y["datasets"][3];
        assert_eq!(joined["source"], text("lake.shop.joined"));
        assert_eq!(joined["fields"][0]["expression"]["sql"], text("email"));
        assert_eq!(joined["metrics"][0]["expression"]["sql"], text("AGG(source.spent)"));
    }

    #[test]
    fn what_a_caller_may_not_see_is_its_own_source() {
        let mut m = shop();
        m.entities[2].sql = None; // (a caller who may not see code: no definition to write it over its table)
        let y: serde_yaml::Value = serde_yaml::from_str(&ossie(&m).unwrap()).unwrap();
        assert_eq!(y["datasets"][2]["source"], text("lake.shop.sales"));
        assert_eq!(y["datasets"][2]["metrics"][2]["expression"]["sql"], text("AGG(source.per_order)"));
    }

    #[test]
    fn an_empty_schema_is_refused() {
        let m = Model { lake: "lake".into(), schema: "empty".into(), ..Model::default() };
        assert_eq!(crate::codes::of(&ossie(&m).unwrap_err()), "0A000");
    }
}
