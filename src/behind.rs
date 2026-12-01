//! The rows behind a number (semantic layer S1-9; review li1201b R1): the rows one cell of a measure is made of, written
//! on ask from the view's definition, with nothing stored. `pondra.rows_behind('sales', 'revenue', cell => {'region':
//! 'north'})` becomes
//!
//! `SELECT * FROM (SELECT 'revenue' AS _measure, <the view's dimensions>, <the columns the measure reads>, 'orders' AS
//! _table, o._row_id AS _row_id, o._version AS _version FROM <the view's FROM> WHERE <the view's WHERE> [AND <the
//! measure's FILTER>]) AS behind WHERE region = 'north' [AND (<where>)] [LIMIT n]`
//!
//! Each row carries its table, its `_row_id` and its `_version` (the commit that wrote it), so it can be read again as it
//! was: `SELECT * FROM orders AT (VERSION => v) WHERE _row_id = r`. A measure of measures (a ratio) gives the rows behind
//! each aggregate it is made of, a set of rows for each FILTER, `_measure` naming the measures that read it: an aggregate
//! of one set is the measure. The caller reads the view's tables as any query does, so its rights there hold.
//!
//! What a query can't take apart is refused by name: a measure of more than one table's rows, or of a FROM item that is
//! not a table (a view, a subquery), has no one `_version` to carry.

use crate::codes::coded;
use crate::measure_query::{ident, Behind};
use crate::measures::Definition;
use crate::text;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, Expr, TableFactor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::HashMap;
use std::ops::ControlFlow;

/// Names a row behind carries besides the view's columns.
const OWN: [&str; 4] = ["_measure", "_table", "_row_id", "_version"];

/// The query for the rows behind `a`'s cell of a measure of `d`. `columns` holds each table the view reads, by its name
/// (`text::object`), with its columns: a FROM item not in it is no table of this lake.
pub fn sql(d: &Definition, a: &Behind, columns: &HashMap<String, Vec<String>>) -> Result<String> {
    let measure = d.measures.iter().map(|(n, _)| n).find(|n| **n == a.measure).or_else(|| d.measures.iter().map(|(n, _)| n).find(|n| n.eq_ignore_ascii_case(&a.measure)));
    let Some(measure) = measure else {
        let names = d.measures.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
        return Err(coded("42703", format!("pondra.rows_behind: {} has no measure {} (its measures: {names})", a.view, a.measure)));
    };
    let mut parts = vec![];
    aggregates(d, measure, &mut vec![], &mut parts)?;
    let items = items(&d.select);
    let item = &items[table_of(measure, &parts, &items, columns)?];
    if !item.table || !columns.contains_key(&item.name) {
        return Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads {}, which is not a table of this lake: rows behind are a table's rows, each with its _version", item.written)));
    }
    // the columns: the measure's name, the view's dimensions, then the columns it reads, then where each row is
    let mut named: Vec<String> = OWN.iter().map(|s| s.to_string()).collect();
    let mut select = vec![];
    for (name, expr) in &d.dimensions {
        named.push(name.to_lowercase());
        select.push(format!("{expr} AS {}", ident(name)));
    }
    let mut seen = vec![];
    for read in parts.iter().flat_map(|p| &p.reads) {
        let written = read.to_string();
        if seen.contains(&written) {
            continue;
        }
        seen.push(written.clone());
        let last = match read {
            Expr::CompoundIdentifier(p) => p.last().map(text::ident).unwrap_or_else(|| written.clone()),
            Expr::Identifier(i) => text::ident(i),
            _ => written.clone(),
        };
        let Some(name) = [last, written.clone()].into_iter().find(|n| !named.contains(&n.to_lowercase())) else { continue };
        named.push(name.to_lowercase());
        select.push(format!("{read} AS {}", ident(&name)));
    }
    let table = format!("'{}'", item.written.replace('\'', "''"));
    // one SELECT for each set of rows the aggregates read (each FILTER), the measures reading it named together: each
    // set is exactly the rows its measures aggregate, so a ratio gives its numerator's rows and its denominator's
    let mut sets: Vec<(Option<String>, Vec<&str>)> = vec![];
    for p in &parts {
        let key = p.filter.as_ref().map(|f| f.to_string());
        match sets.iter_mut().find(|(k, _)| *k == key) {
            Some((_, names)) if names.contains(&p.measure.as_str()) => {}
            Some((_, names)) => names.push(p.measure.as_str()),
            None => sets.push((key, vec![p.measure.as_str()])),
        }
    }
    let from = &d.select.from[0];
    let selects = sets.iter().map(|(filter, names)| {
        let conditions = d.select.selection.iter().map(|w| format!("({w})")).chain(filter.iter().map(|f| format!("({f})"))).collect::<Vec<_>>();
        let measures = format!("'{}'", names.join(", ").replace('\'', "''"));
        let mut q = format!("SELECT {measures} AS _measure, {}{table} AS _table, {r}._row_id AS _row_id, {r}._version AS _version FROM {from}", select.iter().map(|s| format!("{s}, ")).collect::<String>(), r = item.refer);
        if !conditions.is_empty() {
            q.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
        }
        q
    });
    let mut out = format!("SELECT * FROM ({}) AS behind", selects.collect::<Vec<_>>().join(" UNION ALL "));
    // the cell: each dimension's value, by its name; then the condition, on the view's columns
    let mut conditions = vec![];
    for (key, value) in &a.cell {
        let dimension = d.dimensions.iter().map(|(n, _)| n).find(|n| *n == key).or_else(|| d.dimensions.iter().map(|(n, _)| n).find(|n| n.eq_ignore_ascii_case(key)));
        let Some(dimension) = dimension else {
            let names = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
            return Err(coded("42703", format!("pondra.rows_behind: a cell names the view's columns, and {} has no column {key} (its columns: {names})", a.view)));
        };
        conditions.push(match value {
            Some(v) => format!("{} = {v}", ident(dimension)),
            None => format!("{} IS NULL", ident(dimension)),
        });
    }
    if let Some(w) = a.filter.as_deref().map(str::trim).filter(|w| !w.is_empty()) {
        conditions.push(format!("({})", condition(w)?));
    }
    if !conditions.is_empty() {
        out.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
    }
    match a.limit {
        Some(n) if n < 1 => return Err(coded("22023", format!("pondra.rows_behind: limit is 1 or more, not {n}"))),
        Some(n) => out.push_str(&format!(" LIMIT {n}")),
        None => {}
    }
    Ok(out)
}

/// A condition, read whole: one expression, nothing after it.
fn condition(w: &str) -> Result<Expr> {
    let refused = |e: &dyn std::fmt::Display| coded("42601", format!("pondra.rows_behind: where => is one condition on the view's columns, as SQL ({e})"));
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(w).map_err(|e| refused(&e))?;
    let expr = parser.parse_expr().map_err(|e| refused(&e))?;
    match parser.peek_token().token {
        datafusion::sql::sqlparser::tokenizer::Token::EOF => Ok(expr),
        t => Err(refused(&format!("{t} after it"))),
    }
}

/// One aggregate a measure is made of: the measure whose expression holds it, the columns it and its FILTER read, its
/// FILTER.
struct Part {
    measure: String,
    reads: Vec<Expr>,
    filter: Option<Expr>,
}

/// The aggregates of `name`, and of each measure it names, in order; `path` refuses a loop.
fn aggregates(d: &Definition, name: &str, path: &mut Vec<String>, out: &mut Vec<Part>) -> Result<()> {
    if path.iter().any(|p| p == name) {
        return Err(coded("42P17", format!("pondra.rows_behind: measures {} and {name} refer to each other", path.last().map_or(name, String::as_str))));
    }
    let Some((_, expr)) = d.measures.iter().find(|(n, _)| n == name) else { return Err(coded("42703", format!("pondra.rows_behind: no measure named {name}"))) };
    path.push(name.to_string());
    let _ = crate::walk::visit_expressions(expr, |x: &Expr| {
        if let Expr::Function(f) = x {
            if crate::measures::aggregate(&f.name) {
                let mut plain = f.clone();
                plain.filter = None;
                let mut reads = columns_in(&Expr::Function(plain));
                for c in f.filter.as_deref().map(columns_in).unwrap_or_default() {
                    if !reads.contains(&c) {
                        reads.push(c); // (what its FILTER reads too: why a row is in)
                    }
                }
                out.push(Part { measure: name.to_string(), reads, filter: f.filter.as_deref().cloned() });
            }
        }
        ControlFlow::<()>::Continue(())
    });
    // the measures it names, outside its aggregates
    let mut rest = expr.clone();
    let _ = crate::walk::visit_expressions_mut(&mut rest, |x: &mut Expr| {
        if matches!(x, Expr::Function(f) if crate::measures::aggregate(&f.name)) {
            *x = Expr::value(ast::Value::Null);
        }
        ControlFlow::<()>::Continue(())
    });
    let mut named = vec![];
    let _ = crate::walk::visit_expressions(&rest, |x: &Expr| {
        if let Expr::Identifier(i) = x {
            let inner = text::ident(i);
            if d.measures.iter().any(|(n, _)| *n == inner) && !named.contains(&inner) {
                named.push(inner);
            }
        }
        ControlFlow::<()>::Continue(())
    });
    for inner in named {
        aggregates(d, &inner, path, out)?;
    }
    path.pop();
    Ok(())
}

/// The columns an expression reads, as written (`o.amount`, `amount`), each once.
fn columns_in(e: &Expr) -> Vec<Expr> {
    let mut out: Vec<Expr> = vec![];
    let _ = crate::walk::visit_expressions(e, |x: &Expr| {
        let column = match x {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Some(x.clone()),
            // (`e.user`: a word that is also a function of no arguments, read as a call of it: the column, as SQL plans it)
            Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && f.name.0.len() > 1 && f.over.is_none() => {
                f.name.0.iter().map(|p| p.as_ident().cloned()).collect::<Option<Vec<_>>>().map(Expr::CompoundIdentifier)
            }
            _ => None,
        };
        if let Some(c) = column.filter(|c| !out.contains(c)) {
            out.push(c);
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// A FROM item of the view: its name (`text::object`, empty when not a table), as written, how its columns are named
/// (its alias, else its name), and whether it is a table's name at all.
struct Item {
    name: String,
    written: String,
    refer: String,
    qualifier: String,
    table: bool,
}

/// The view's FROM item and each it joins, in order.
fn items(s: &ast::Select) -> Vec<Item> {
    let Some(from) = s.from.first() else { return vec![] };
    std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)).map(|r| match r {
        TableFactor::Table { name, alias, args: None, .. } => {
            let last = name.0.last().and_then(|p| p.as_ident()).map(text::ident).unwrap_or_default();
            Item {
                name: text::object(name),
                written: name.to_string(),
                refer: alias.as_ref().map_or_else(|| name.to_string(), |a| a.name.to_string()),
                qualifier: alias.as_ref().map_or(last, |a| text::ident(&a.name)),
                table: true,
            }
        }
        other => {
            let alias = match other {
                TableFactor::Derived { alias, .. } | TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } => alias.as_ref(),
                _ => None,
            };
            let refer = alias.map_or_else(|| other.to_string(), |a| a.name.to_string());
            Item { name: String::new(), written: refer.clone(), refer, qualifier: alias.map(|a| text::ident(&a.name)).unwrap_or_default(), table: false }
        }
    }).collect()
}

/// Which FROM item the measure's rows are: the one whose columns its aggregates read (the first, for `count(*)` alone).
fn table_of(measure: &str, parts: &[Part], items: &[Item], columns: &HashMap<String, Vec<String>>) -> Result<usize> {
    let mut found: Vec<usize> = vec![];
    for read in parts.iter().flat_map(|p| &p.reads) {
        let at = match read {
            Expr::CompoundIdentifier(p) if p.len() > 1 => {
                let q = p[..p.len() - 1].iter().map(text::ident).collect::<Vec<_>>().join(".");
                items.iter().position(|i| i.qualifier == q || (i.table && i.name == q))
            }
            Expr::Identifier(_) if items.len() == 1 => Some(0),
            Expr::Identifier(c) => {
                let c = text::ident(c);
                let holding: Vec<usize> = (0..items.len()).filter(|&n| columns.get(&items[n].name).is_some_and(|cols| cols.iter().any(|x| x.eq_ignore_ascii_case(&c)))).collect();
                match holding[..] {
                    [one] => Some(one),
                    _ => return Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads {c}: write it with its table's name in the view (o.{c}), so the rows behind it are one table's"))),
                }
            }
            _ => None,
        };
        if let Some(at) = at.filter(|at| !found.contains(at)) {
            found.push(at);
        }
    }
    match found[..] {
        [] if !items.is_empty() => Ok(0),
        [one] => Ok(one),
        [] => Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads no table"))),
        _ => {
            let names = found.iter().map(|&n| items[n].written.as_str()).collect::<Vec<_>>().join(" and ");
            Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads the rows of {names}: rows behind are given for a measure of one table's rows")))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(sql: &str) -> Definition {
        let stored = sql.replace(" AS MEASURE ", " AS \"pondra_measure:").replace("@", "\"");
        Definition::parse(&stored).expect("parses").expect("has measures")
    }

    fn tables() -> HashMap<String, Vec<String>> {
        HashMap::from([
            ("orders".to_string(), vec!["id".into(), "customer_id".into(), "amount".into(), "status".into(), "day".into()]),
            ("customers".to_string(), vec!["id".into(), "region".into()]),
        ])
    }

    fn ask(measure: &str, cell: &[(&str, Option<&str>)]) -> Behind {
        Behind { view: "sales".into(), measure: measure.into(), cell: cell.iter().map(|(k, v)| (k.to_string(), v.map(str::to_string))).collect(), ..Behind::default() }
    }

    /// The measure's rows: the view's FROM and WHERE, its columns and the measure's, its table, `_row_id` and `_version`;
    /// the cell and the condition on the view's columns.
    #[test]
    fn the_rows_behind_a_cell() {
        let d = view("SELECT c.region, o.day, sum(o.amount) AS MEASURE revenue@ FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status <> 'void'");
        let mut a = ask("revenue", &[("region", Some("'north'")), ("day", None)]);
        a.filter = Some("day > DATE '2026-11-01'".into());
        a.limit = Some(5);
        assert_eq!(sql(&d, &a, &tables()).unwrap(),
            "SELECT * FROM (SELECT 'revenue' AS _measure, c.region AS region, o.day AS day, o.amount AS amount, 'orders' AS _table, o._row_id AS _row_id, \
             o._version AS _version FROM orders o JOIN customers c ON o.customer_id = c.id WHERE (o.status <> 'void')) AS behind \
             WHERE region = 'north' AND day IS NULL AND (day > DATE '2026-11-01') LIMIT 5");
    }

    /// A ratio gives the rows behind each measure it names: a set of rows for each FILTER, the measures reading the same
    /// rows named together.
    #[test]
    fn a_ratio_and_a_filter() {
        let d = view("SELECT region, sum(amount) AS MEASURE revenue@, sum(amount) FILTER (WHERE status = 'paid') AS MEASURE paid@, paid / revenue AS MEASURE share@ FROM orders");
        let tables = HashMap::from([("orders".to_string(), vec!["region".into(), "amount".into(), "status".into()])]);
        let paid = sql(&d, &ask("paid", &[]), &tables).unwrap();
        assert!(paid.starts_with("SELECT * FROM (SELECT 'paid' AS _measure, region AS region, amount AS amount, status AS status, 'orders' AS _table, orders._row_id AS _row_id") && paid.ends_with("FROM orders WHERE (status = 'paid')) AS behind"), "{paid}");
        let share = sql(&d, &ask("share", &[]), &tables).unwrap();
        assert!(share.starts_with("SELECT * FROM (SELECT 'paid' AS _measure,") && share.contains("WHERE (status = 'paid') UNION ALL SELECT 'revenue' AS _measure,") && share.ends_with("FROM orders) AS behind"), "{share}");
        let d = view("SELECT region, sum(amount) AS MEASURE revenue@, count(*) AS MEASURE n@, revenue / n AS MEASURE per_order@ FROM orders");
        let per_order = sql(&d, &ask("per_order", &[]), &tables).unwrap();
        assert!(per_order.starts_with("SELECT * FROM (SELECT 'revenue, n' AS _measure,") && !per_order.contains("UNION ALL"), "{per_order}");
        let d = view("SELECT region, sum(amount) FILTER (WHERE status = 'paid') AS MEASURE paid@, count(*) FILTER (WHERE status = 'void') AS MEASURE void@, void / paid AS MEASURE odd@ FROM orders");
        let odd = sql(&d, &ask("odd", &[]), &tables).unwrap();
        assert!(odd.contains("SELECT 'void' AS _measure") && odd.contains(" UNION ALL SELECT 'paid' AS _measure") && odd.contains("WHERE (status = 'void')"), "{odd}");
    }

    /// Refused by name: no such measure or column, two tables' rows, a FROM item that is no table, a bad condition.
    #[test]
    fn refused_by_name() {
        let d = view("SELECT c.region, sum(o.amount * c.id) AS MEASURE odd@, count(*) AS MEASURE n@, sum(o.amount) AS MEASURE revenue@ FROM orders o JOIN customers c ON o.customer_id = c.id");
        let err = |a: Behind| sql(&d, &a, &tables()).unwrap_err().to_string();
        assert!(err(ask("nope", &[])).contains("sales has no measure nope (its measures: odd, n, revenue)"));
        assert!(err(ask("revenue", &[("nope", Some("1"))])).contains("has no column nope (its columns: region)"));
        assert!(err(ask("odd", &[])).contains("reads the rows of orders and customers"));
        assert!(err(Behind { filter: Some("region = 'x' UNION SELECT 1".into()), ..ask("revenue", &[]) }).contains("where => is one condition"));
        assert!(err(Behind { limit: Some(0), ..ask("revenue", &[]) }).contains("limit is 1 or more"));
        let without = HashMap::from([("customers".to_string(), vec!["id".into(), "region".into()])]);
        assert!(sql(&d, &ask("n", &[]), &without).unwrap_err().to_string().contains("reads orders, which is not a table of this lake"));
    }
}
